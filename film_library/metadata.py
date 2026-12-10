"""Synchronize TMDB metadata into the film library's own SQLite file."""
import argparse
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path

import requests

from . import DATA, ROOTS
from .catalog import normalized, scan


@contextmanager
def database():
    DATA.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DATA / 'library.sqlite3')
    try:
        with db:
            db.execute('''CREATE TABLE IF NOT EXISTS metadata (
                work_id TEXT PRIMARY KEY, details TEXT NOT NULL, poster BLOB
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS scrape_issue (
                work_id TEXT PRIMARY KEY, message TEXT NOT NULL
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS playback_position (
                work_id TEXT NOT NULL, asset TEXT NOT NULL, seconds REAL NOT NULL,
                duration REAL NOT NULL, finished INTEGER NOT NULL, updated_ns INTEGER NOT NULL,
                PRIMARY KEY (work_id, asset)
            )''')
            yield db
    finally:
        db.close()


def enrich(works):
    with database() as db:
        for work_id, details in db.execute('SELECT work_id, details FROM metadata'):
            if work_id in works and not works[work_id].skip_scrape:
                work = works[work_id]
                work.metadata = json.loads(details)
                work.collection = work.collection or work.metadata.get('collection', '')


def read_token():
    token = os.environ.get('FILM_LIBRARY_TMDB_TOKEN', '').strip()
    if not token:
        try:
            token = (Path.home() / '.ssh/tmdb.api.key').read_text().strip()
        except (OSError, UnicodeError):
            return ''
    return token.removeprefix('Bearer ').strip()


def api(session, endpoint, **params):
    response = session.get(f'https://api.themoviedb.org/3/{endpoint}', params=params, timeout=20)
    response.raise_for_status()
    return response.json()


def match(session, work):
    kind = 'movie' if work.kind == 'movie' else 'tv'
    if work.imdb:
        results = api(session, f'find/{work.imdb}', external_source='imdb_id')[f'{kind}_results']
        return results[0]['id'] if len(results) == 1 else None
    title_key = 'title' if kind == 'movie' else 'name'
    date_key = 'release_date' if kind == 'movie' else 'first_air_date'
    year_key = 'year' if kind == 'movie' else 'first_air_date_year'
    titles = {normalized(title) for title in (work.title, work.original) if title}
    candidates = set()
    for title in dict.fromkeys(filter(None, (work.title, work.original))):
        # Get both localized and original names so localized files match across releases.
        params = {year_key: work.year} if work.year else {}
        response = api(session, f'search/{kind}', query=title, language='zh-CN', **params)
        for item in response['results']:
            if work.year and (item.get(date_key) or '')[:4] != work.year:
                continue
            if titles.intersection(normalized(item.get(key) or '') for key in (title_key, f'original_{title_key}')):
                candidates.add(item['id'])
    return next(iter(candidates)) if len(candidates) == 1 else None


def fetch(session, work, tmdb_id):
    kind = 'movie' if work.kind == 'movie' else 'tv'
    credits = 'credits' if kind == 'movie' else 'aggregate_credits'
    title_key = 'title' if kind == 'movie' else 'name'
    date_key = 'release_date' if kind == 'movie' else 'first_air_date'
    info = api(session, f'{kind}/{tmdb_id}', language='zh-CN',
               append_to_response=f'{credits},images,external_ids', include_image_language='zh,en,null')
    images = info.get('images', {}).get('posters', [])
    original_language = info.get('original_language')
    poster_path = next((p['file_path'] for language in dict.fromkeys(('zh', original_language, 'en', None))
                        for p in images if p.get('iso_639_1') == language), info.get('poster_path'))
    poster = None
    if poster_path and re.fullmatch(r'/[a-zA-Z0-9_.-]+[.]jpg', poster_path):
        # The CDN does not need or receive the API token.
        response = requests.get(f'https://image.tmdb.org/t/p/w500{poster_path}', timeout=20)
        response.raise_for_status()
        poster = response.content
    cast = []
    seen = set()
    for person in info.get(credits, {}).get('cast', []):
        if person['id'] in seen:
            continue
        seen.add(person['id'])
        roles = [entry['character'] for entry in person.get('roles', []) if entry.get('character')]
        cast.append({'id': person['id'], 'name': person['name'],
                     'role': person.get('character') or ' / '.join(roles)})
    return {
        'tmdb_id': tmdb_id, 'title': info.get(title_key), 'original': info.get(f'original_{title_key}'),
        'year': (info.get(date_key) or '')[:4], 'overview': info.get('overview'),
        'genres': [g['name'] for g in info.get('genres', [])], 'cast': cast,
        'collection': (info.get('belongs_to_collection') or {}).get('name', ''),
        'imdb': info.get('external_ids', {}).get('imdb_id') or work.imdb,
        'poster': poster is not None,
    }, poster


def sync_work(session, work, tmdb_id=None):
    if work.skip_scrape:
        return 'ignored', '片名只有数字，请确认片名并重命名文件。', None
    try:
        tmdb_id = tmdb_id or work.metadata.get('tmdb_id') or match(session, work)
        if tmdb_id:
            details, poster = fetch(session, work, tmdb_id)
            with database() as db:
                db.execute('INSERT OR REPLACE INTO metadata VALUES (?, ?, ?)',
                           (work.id, json.dumps(details, ensure_ascii=False), poster))
                db.execute('DELETE FROM scrape_issue WHERE work_id = ?', (work.id,))
            return 'updated', f'已同步 TMDB {tmdb_id}', None
        status, message, code = 'pending', '片名或年份无法唯一匹配，可指定 TMDB 编号。', None
    except requests.RequestException as exc:
        code = exc.response.status_code if exc.response is not None else None
        status, message = 'failed', f'TMDB 返回 HTTP {code}' if code else '连接 TMDB 失败'
    with database() as db:
        db.execute('INSERT OR REPLACE INTO scrape_issue VALUES (?, ?)', (work.id, message))
    return status, message, code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--list', action='store_true', help='列出本地作品与编号')
    parser.add_argument('--work', help='仅同步指定的本地作品编号')
    parser.add_argument('--tmdb-id', type=int, help='指定该作品的 TMDB 编号')
    parser.add_argument('--refresh', action='store_true', help='重新下载已匹配作品的资料')
    args = parser.parse_args()
    if args.tmdb_id is not None and (not args.work or args.tmdb_id < 1):
        parser.error('--tmdb-id 需要搭配 --work，并且必须为正整数')
    token = '' if args.list else read_token()
    if not args.list and not token:
        parser.error('请设置 FILM_LIBRARY_TMDB_TOKEN 或将令牌保存到 ~/.ssh/tmdb.api.key')
    works = scan(ROOTS)
    if args.work and args.work not in works:
        parser.error('找不到此作品，请使用 --list 查看编号')
    if not works:
        parser.error('找不到本地片源，请检查 8TB 是否已挂载')
    if args.work:
        works = {args.work: works[args.work]}
    enrich(works)
    counts = dict(updated=0, ignored=0, pending=0, failed=0, cached=0)
    with requests.Session() as session:
        session.headers['Authorization'] = f'Bearer {token}'
        for work in works.values():
            label = f'{work.id}  {work.title}'
            if args.list:
                print(f'{label}  {work.year}  {work.kind}  {work.metadata.get("tmdb_id", "")}')
                continue
            if work.metadata and not (args.refresh or args.tmdb_id):
                counts['cached'] += 1
                continue
            status, message, code = sync_work(session, work, args.tmdb_id)
            counts[status] += 1
            print(f'{label}  {message}')
            if status == 'failed' and (code in (401, 403, 429) or code is None):
                break
    if not args.list:
        print('，'.join(f'{label} {counts[key]}' for key, label in (
            ('updated', '已同步'), ('cached', '已缓存'), ('ignored', '已忽略'),
            ('pending', '待确认'), ('failed', '失败'))))
    return int(bool(counts['failed']))


if __name__ == '__main__':
    raise SystemExit(main())
