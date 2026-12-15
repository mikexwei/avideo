"""Synchronize TMDB metadata into the film library's own SQLite file."""
import argparse
import json
import os
import sqlite3
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

import requests

from . import DATA, ROOTS
from .catalog import Source, Work, normalized, scan
from .localization import mainland_poster, simplified


@contextmanager
def database():
    DATA.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DATA / 'library.sqlite3')
    try:
        with db:
            db.execute('''CREATE TABLE IF NOT EXISTS metadata (
                work_id TEXT PRIMARY KEY, details TEXT NOT NULL, poster BLOB
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS tmdb_collection (
                id INTEGER PRIMARY KEY, name TEXT NOT NULL, members TEXT NOT NULL
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS movie_location (
                path TEXT PRIMARY KEY, work_id TEXT NOT NULL, asset TEXT NOT NULL, local_collection TEXT NOT NULL
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS movie_alias (
                old_path TEXT PRIMARY KEY, path TEXT NOT NULL
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS scrape_issue (
                work_id TEXT PRIMARY KEY, message TEXT NOT NULL
            )''')
            db.execute('''CREATE TABLE IF NOT EXISTS playback_position (
                work_id TEXT NOT NULL, asset TEXT NOT NULL, seconds REAL NOT NULL,
                duration REAL NOT NULL, finished INTEGER NOT NULL, updated_ns INTEGER NOT NULL,
                PRIMARY KEY (work_id, asset)
            )''')
            db.execute('CREATE TABLE IF NOT EXISTS catalogue (work_id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS catalogue_state (id INTEGER PRIMARY KEY CHECK(id=1))')
            db.execute('''CREATE TABLE IF NOT EXISTS recent_click (
                work_id TEXT NOT NULL, asset TEXT NOT NULL, action TEXT NOT NULL, updated_ns INTEGER NOT NULL,
                PRIMARY KEY (work_id, asset)
            )''')
            yield db
    finally:
        db.close()


def enrich(works):
    with database() as db:
        numbers = {collection_id: {member['id']: number for number, member in enumerate(json.loads(members), 1)}
                   for collection_id, members in db.execute('SELECT id, members FROM tmdb_collection')}
        for work_id, details in db.execute('SELECT work_id, details FROM metadata'):
            if work_id in works:
                work = works[work_id]
                work.metadata = json.loads(details)
                collection_id = work.metadata.get('collection_id')
                work.metadata['collection_number'] = numbers.get(collection_id, {}).get(work.metadata.get('tmdb_id'))


def movie_locations():
    with database() as db:
        return {path: (work_id, asset, collection) for path, work_id, asset, collection in
                db.execute('SELECT path, work_id, asset, local_collection FROM movie_location')}


def scan_library():
    return scan(ROOTS, movie_locations())


def refresh_catalogue():
    works = scan_library()
    rows = []
    for work in works.values():
        payload = {name: getattr(work, name) for name in
                   ('id', 'kind', 'title', 'original', 'year', 'imdb', 'collection', 'poster')}
        def source_data(source):
            return dict(path=str(source.path), subtitles=[str(path) for path in source.subtitles],
                        saved_asset=source.saved_asset)
        payload['episodes'] = [[*key, [source_data(source) for source in sources]]
                               for key, sources in work.episodes.items()]
        payload['extras'] = [source_data(source) for source in work.extras]
        rows.append((work.id, json.dumps(payload, ensure_ascii=False, default=str)))
    with database() as db:
        db.execute('BEGIN IMMEDIATE')
        db.execute('DELETE FROM catalogue')
        db.executemany('INSERT INTO catalogue VALUES (?, ?)', rows)
        db.execute('INSERT OR IGNORE INTO catalogue_state VALUES (1)')
    return works


def read_catalogue():
    with database() as db:
        initialized = db.execute('SELECT 1 FROM catalogue_state').fetchone()
        rows = db.execute('SELECT payload FROM catalogue').fetchall()
    if not initialized:
        return refresh_catalogue()
    works = {}
    def source_value(value):
        return Source(Path(value['path']), [Path(path) for path in value['subtitles']], value['saved_asset'])
    for (payload,) in rows:
        value = json.loads(payload)
        value['poster'] = Path(value['poster']) if value['poster'] else None
        value['episodes'] = {(season, episode): [source_value(source) for source in sources]
                             for season, episode, sources in value['episodes']}
        value['extras'] = [source_value(source) for source in value['extras']]
        work = Work(**value)
        works[work.id] = work
    return works


def collection_members(collection_id):
    with database() as db:
        row = db.execute('SELECT members FROM tmdb_collection WHERE id=?', (collection_id,)).fetchone()
    return json.loads(row[0]) if row else None


def sync_collection(session, collection_id, refresh=False):
    if not refresh and (members := collection_members(collection_id)) is not None:
        return members
    info = api(session, f'collection/{collection_id}', language='zh-CN')
    parts = {part['id']: {'id': part['id'], 'title': simplified(part.get('title') or part.get('name') or ''),
                         'date': part.get('release_date') or ''} for part in info.get('parts', [])}
    members = sorted((part for part in parts.values() if part['date']), key=lambda part: (part['date'], part['id']))
    with database() as db:
        db.execute('INSERT OR REPLACE INTO tmdb_collection VALUES (?, ?, ?)',
                   (collection_id, simplified(info.get('name') or ''), json.dumps(members, ensure_ascii=False)))
    return members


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


def collection_fields(info):
    collection = info.get('belongs_to_collection') or {}
    return {'collection_id': collection.get('id'), 'collection': simplified(collection.get('name') or '')}


def fetch(session, work, tmdb_id):
    kind = 'movie' if work.kind == 'movie' else 'tv'
    credits = 'credits' if kind == 'movie' else 'aggregate_credits'
    title_key = 'title' if kind == 'movie' else 'name'
    date_key = 'release_date' if kind == 'movie' else 'first_air_date'
    info = api(session, f'{kind}/{tmdb_id}', language='zh-CN',
               append_to_response=f'{credits},images,external_ids,translations', include_image_language='zh,en,null')
    mainland = next((entry['data'] for entry in info.get('translations', {}).get('translations', [])
                     if entry.get('iso_639_1') == 'zh' and entry.get('iso_3166_1') == 'CN'), {})
    title = simplified(mainland.get(title_key) or info.get(title_key) or work.title)
    posters = info.get('images', {}).get('posters', [])
    regional_posters = []
    if mainland.get(title_key) and any(p['file_path'] == info.get('poster_path') and p.get('iso_639_1') == 'zh'
                                      for p in posters):
        regional_posters = [api(session, f'{kind}/{tmdb_id}', language=region).get('poster_path')
                            for region in ('zh-TW', 'zh-HK')]
    poster, poster_locale = mainland_poster(info, regional_posters)
    cast = []
    seen = set()
    for person in info.get(credits, {}).get('cast', []):
        if person['id'] in seen:
            continue
        seen.add(person['id'])
        roles = [entry['character'] for entry in person.get('roles', []) if entry.get('character')]
        cast.append({'id': person['id'], 'name': simplified(person['name']),
                     'role': simplified(person.get('character') or ' / '.join(roles))})
    return {
        'tmdb_id': tmdb_id, 'title': title, 'original': info.get(f'original_{title_key}'),
        'year': (info.get(date_key) or '')[:4], 'release_date': info.get(date_key) or '',
        'overview': simplified(mainland.get('overview') or info.get('overview')),
        'genres': [simplified(g['name']) for g in info.get('genres', [])], 'cast': cast,
        **collection_fields(info),
        'imdb': info.get('external_ids', {}).get('imdb_id') or work.imdb,
        'poster': poster is not None, 'poster_locale': poster_locale,
        'poster_version': sha256(poster).hexdigest()[:12] if poster else None,
    }, poster


def sync_work(session, work, tmdb_id=None):
    if work.skip_scrape and not tmdb_id:
        message = '片名只有数字，请指定 TMDB 编号后刮削。'
        with database() as db:
            db.execute('INSERT OR REPLACE INTO scrape_issue VALUES (?, ?)', (work.id, message))
        return 'pending', message, None
    try:
        tmdb_id = tmdb_id or work.metadata.get('tmdb_id') or match(session, work)
        if tmdb_id:
            details, poster = fetch(session, work, tmdb_id)
            if details['collection_id']:
                members = sync_collection(session, details['collection_id'])
                if not any(member['id'] == tmdb_id for member in members):
                    sync_collection(session, details['collection_id'], refresh=True)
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


def backfill_collections(session, works):
    by_id = {}
    checked = grouped = failed = 0
    for work in works.values():
        tmdb_id = work.metadata.get('tmdb_id')
        if work.kind != 'movie' or not tmdb_id or 'collection_id' in work.metadata:
            continue
        try:
            if tmdb_id not in by_id:
                info = api(session, f'movie/{tmdb_id}', language='zh-CN')
                by_id[tmdb_id] = collection_fields(info)
        except requests.RequestException as exc:
            code = exc.response.status_code if exc.response is not None else None
            print(f'{work.title}  合集查询失败（{f"HTTP {code}" if code else "连接失败"}）', flush=True)
            failed += 1
            if code is None or code in (401, 403, 429):
                break
            continue
        fields = by_id[tmdb_id]
        with database() as db:
            result = db.execute('''UPDATE metadata SET details=json_set(details, '$.collection_id', ?, '$.collection', ?)
                                   WHERE work_id=? AND json_extract(details, '$.tmdb_id')=?
                                   AND json_type(details, '$.collection_id') IS NULL''',
                                (fields['collection_id'], fields['collection'], work.id, tmdb_id))
            checked += result.rowcount
            grouped += result.rowcount if fields['collection_id'] else 0
    print(f'已核对 {checked} 部电影，{grouped} 部有 TMDB 合集，失败 {failed} 部。')
    return int(bool(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--list', action='store_true', help='列出本地作品与编号')
    parser.add_argument('--work', help='仅同步指定的本地作品编号')
    parser.add_argument('--tmdb-id', type=int, help='指定该作品的 TMDB 编号')
    mode.add_argument('--refresh', action='store_true', help='重新下载已匹配作品的资料')
    mode.add_argument('--collections', action='store_true', help='补齐旧缓存缺少的 TMDB 合集信息')
    parser.add_argument('--metadata-only', action='store_true', help='刮削时保留源文件当前路径')
    args = parser.parse_args()
    if args.tmdb_id is not None and (not args.work or args.tmdb_id < 1):
        parser.error('--tmdb-id 需要搭配 --work，并且必须为正整数')
    if args.collections and args.tmdb_id is not None:
        parser.error('--collections 使用已匹配的 TMDB 编号')
    token = '' if args.list else read_token()
    if not args.list and not token:
        parser.error('请设置 FILM_LIBRARY_TMDB_TOKEN 或将令牌保存到 ~/.ssh/tmdb.api.key')
    works = scan_library()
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
        if args.collections:
            result = backfill_collections(session, works)
            enrich(works)
            for collection_id in sorted({w.metadata['collection_id'] for w in works.values()
                                         if w.metadata.get('collection_id')}):
                sync_collection(session, collection_id, refresh=True)
            return result
        for work in works.values():
            label = f'{work.id}  {work.title}'
            if args.list:
                print(f'{label}  {work.year}  {work.kind}  {work.metadata.get("tmdb_id", "")}')
                continue
            if work.metadata and not (args.refresh or args.tmdb_id):
                counts['cached'] += 1
                continue
            status, message, code = sync_work(session, work, args.tmdb_id)
            if status == 'updated' and work.kind == 'movie' and not args.metadata_only:
                from .organize import organize_work
                try:
                    moved = organize_work(work)
                    if moved:
                        message += f'，已整理 {moved} 个文件'
                except (OSError, ValueError) as exc:
                    status, message = 'failed', f'{message}，文件未整理：{exc}'
            counts[status] += 1
            print(f'{label}  {message}')
            if status == 'failed' and (code in (401, 403, 429) or message == '连接 TMDB 失败'):
                break
    if not args.list:
        print('，'.join(f'{label} {counts[key]}' for key, label in (
            ('updated', '已同步'), ('cached', '已缓存'), ('ignored', '已忽略'),
            ('pending', '待确认'), ('failed', '失败'))))
    return int(bool(counts['failed']))


if __name__ == '__main__':
    raise SystemExit(main())
