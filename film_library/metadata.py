"""Synchronize TMDB metadata into the film library's own SQLite file."""
import argparse
import json
import os
import re
import sqlite3
from contextlib import contextmanager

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
            yield db
    finally:
        db.close()


def enrich(works):
    with database() as db:
        for work_id, details in db.execute('SELECT work_id, details FROM metadata'):
            if work_id in works:
                works[work_id].metadata = json.loads(details)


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
        'imdb': info.get('external_ids', {}).get('imdb_id') or work.imdb,
        'poster': poster is not None,
    }, poster


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--list', action='store_true', help='列出本地作品与编号')
    parser.add_argument('--work', help='仅同步指定的本地作品编号')
    parser.add_argument('--tmdb-id', type=int, help='指定该作品的 TMDB 编号')
    parser.add_argument('--refresh', action='store_true', help='重新下载已匹配作品的资料')
    args = parser.parse_args()
    if args.tmdb_id is not None and (not args.work or args.tmdb_id < 1):
        parser.error('--tmdb-id 需要搭配 --work，并且必须为正整数')
    token = os.environ.get('FILM_LIBRARY_TMDB_TOKEN')
    if not args.list and not token:
        parser.error('请通过环境变量 FILM_LIBRARY_TMDB_TOKEN 设置 TMDB API Read Access Token')
    works = scan(ROOTS)
    if args.work and args.work not in works:
        parser.error('找不到此作品，请使用 --list 查看编号')
    if not works:
        parser.error('找不到本地片源，请检查 8TB 是否已挂载')
    if args.work:
        works = {args.work: works[args.work]}
    enrich(works)
    pending = failures = updated = skipped = 0
    with requests.Session() as session:
        session.headers['Authorization'] = f'Bearer {token}'
        for work in works.values():
            label = f'{work.id}  {work.title}'
            if args.list:
                print(f'{label}  {work.year}  {work.kind}  {work.metadata.get("tmdb_id", "")}')
                continue
            if work.metadata and not (args.refresh or args.tmdb_id):
                skipped += 1
                continue
            try:
                tmdb_id = args.tmdb_id or work.metadata.get('tmdb_id') or match(session, work)
                if not tmdb_id:
                    pending += 1
                    print(f'待确认  {label}')
                    continue
                details, poster = fetch(session, work, tmdb_id)
                with database() as db:
                    db.execute('INSERT OR REPLACE INTO metadata VALUES (?, ?, ?)',
                               (work.id, json.dumps(details, ensure_ascii=False), poster))
                updated += 1
                print(f'已同步  {label}  TMDB {tmdb_id}')
            except requests.RequestException as exc:
                failures += 1
                code = exc.response.status_code if exc.response is not None else None
                print(f'同步失败  {label}  {f"HTTP {code}" if code else "连接失败"}')
                if code in (401, 403, 429) or code is None:
                    break
    if not args.list:
        print(f'已同步 {updated}，已缓存 {skipped}，待确认 {pending}，失败 {failures}')
    return int(bool(failures))


if __name__ == '__main__':
    raise SystemExit(main())
