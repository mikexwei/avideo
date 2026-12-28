"""Independent playback and catalogue management for the film library."""
import json
import math
import secrets
import shutil
import subprocess
import tempfile
from collections import defaultdict
from datetime import date
from fractions import Fraction
from io import BytesIO
from pathlib import Path
from threading import Lock
from time import monotonic, time_ns
from urllib.parse import quote

import requests
from flask import Flask, Response, abort, g, jsonify, redirect, render_template, request, send_file, url_for
from itsdangerous import BadSignature, URLSafeSerializer

from core import entry_gate

from . import DATA, ROOTS
from .catalog import IMAGE, SUBTITLE, VIDEO, identifier, normalized, numbered_title
from .localization import simplified
from .metadata import api, collection_members, database, enrich, read_catalogue, refresh_catalogue, read_token, sync_work
from .organize import organize_work
from .topics import add_entry, change_order, create_topic, movie_topics, read_topic, topic_list

app = Flask(__name__)
ADMIN_TOKEN = secrets.token_urlsafe(32)
PLAYBACK_TOKENS = URLSafeSerializer(ADMIN_TOKEN, salt='film-library-playback')
MEDIA_WRITE_LOCK = Lock()
CATALOGUE_LOCK = Lock()
ENTRY_LOCK = Lock()
ENTRY_FAILURES = {'count': 0, 'until': 0.0}
TEXT_CODECS = {'subrip', 'ass', 'ssa', 'webvtt', 'text', 'mov_text'}
IMAGE_CODECS = {'hdmv_pgs_subtitle', 'dvd_subtitle', 'dvb_subtitle'}
SUBTITLE_WINDOW = 120
LANGUAGES = {'chi': '中文', 'zho': '中文', 'cmn': '中文', 'eng': '英语', 'jpn': '日语'}


def media_path(kind, name, extensions):
    root = ROOTS.get(kind)
    relative = Path(name)
    if (root is None or relative.is_absolute() or any(p.startswith('.') for p in relative.parts)
            or relative.suffix.lower() not in extensions):
        abort(404)
    path = root / relative
    if kind == 'movie' and not path.exists():
        with database() as db:
            alias = db.execute('SELECT path FROM movie_alias WHERE old_path=?', (relative.as_posix(),)).fetchone()
        if alias:
            path = root / alias[0]
    if path.resolve() != path or not path.is_file():
        abort(404)
    return path


def catalogue():
    if 'works' not in g:
        with CATALOGUE_LOCK:
            g.works = read_catalogue()
        enrich(g.works)
    return g.works


def rescan_catalogue():
    with CATALOGUE_LOCK:
        refresh_catalogue()
    g.pop('works', None)


@app.post('/dashboard/scan')
def scan_catalogue():
    with MEDIA_WRITE_LOCK:
        if not all(root.is_dir() for root in ROOTS.values()):
            abort(503, '媒体盘不可用，请连接后再扫描。')
        rescan_catalogue()
    return redirect(url_for('dashboard'), code=303)


def lookup(work_id):
    work = catalogue().get(work_id)
    if work is None:
        abort(404)
    return work


def art_url(work):
    if work.metadata.get('poster_locale') and work.metadata.get('poster'):
        return url_for('cached_poster', work_id=work.id, v=work.metadata.get('poster_version') or work.metadata['poster_locale'])
    if work.poster:
        return url_for('artwork', kind=work.kind, name=work.poster)
    if work.metadata.get('poster'):
        return url_for('cached_poster', work_id=work.id)
    return ''


def playback_url(work, key, source=0, resume=False, topic=None):
    return url_for('play', work_id=work.id, season=key[0], episode=key[1], source=source or None,
                   resume=1 if resume else None, topic=topic)


def episode_label(work, key):
    if work.kind == 'movie':
        return '正片'
    if key[0] == 0:
        return work.episodes[key][0].path.stem
    return f'第 {key[0]} 季 · 第 {key[1]} 集'


def stream_url(work, source, seconds=0):
    url = url_for('stream', kind=work.kind, name=source.path)
    return f'{url}#t={seconds:.1f}' if seconds >= 1 else url


def playback_time(seconds):
    minutes, seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f'{hours}:{minutes:02d}:{seconds:02d}' if hours else f'{minutes}:{seconds:02d}'


def recent_playback(works, limit=4):
    sources = {(work.id, source.asset): (work, key, index, source)
               for work in works.values() for key, variants in work.episodes.items()
               for index, source in enumerate(variants)}
    seen = set()
    entries = []
    with database() as db:
        rows = db.execute('''SELECT c.work_id, c.asset, COALESCE(p.seconds, 0), COALESCE(p.duration, 0),
                             COALESCE(p.finished, 0), c.action
                             FROM recent_click c LEFT JOIN playback_position p
                             ON p.work_id=c.work_id AND p.asset=c.asset ORDER BY c.updated_ns DESC''')
        for work_id, asset, seconds, duration, finished, action in rows:
            item = sources.get((work_id, asset))
            if not item:
                continue
            work, key, index, source = item
            if (work_id, key) in seen:
                continue
            seen.add((work_id, key))
            entries.append(dict(work=work, label=episode_label(work, key), seconds=seconds,
                                duration=duration, finished=finished, action=action,
                                url=playback_url(work, key, index, resume=True),
                                direct=stream_url(work, source, 0 if finished else seconds),
                                token=PLAYBACK_TOKENS.dumps((work.id, source.asset))))
            if len(entries) == limit:
                break
    return entries


def record_click(work_id, asset, action):
    with database() as db:
        db.execute('''INSERT INTO recent_click VALUES (?, ?, ?, ?)
                      ON CONFLICT(work_id, asset) DO UPDATE SET action=excluded.action,
                      updated_ns=excluded.updated_ns''', (work_id, asset, action, time_ns()))


@app.post('/playback/click')
def click():
    payload = playback_json()
    if not isinstance(payload, dict) or not isinstance(payload.get('token'), str):
        abort(400)
    try:
        work_id, asset = PLAYBACK_TOKENS.loads(payload['token'])
    except BadSignature:
        abort(403)
    action = payload.get('action')
    if action not in ('直连', '复制链接', 'IINA'):
        abort(400)
    work = lookup(work_id)
    if not any(source.asset == asset for sources in work.episodes.values() for source in sources):
        abort(404)
    record_click(work_id, asset, action)
    return '', 204


def playback_json():
    request.max_content_length = 16 * 1024
    return request.get_json()


def valid_seconds(value):
    return type(value) in (int, float) and 0 <= value <= 7 * 86400 and math.isfinite(value)


@app.get('/playback/iina')
def iina_position():
    kind = request.args.get('kind', '')
    name = request.args.get('name', '')
    path = media_path(kind, name, VIDEO).relative_to(ROOTS[kind])
    match = next(((work, source) for work in catalogue().values() if work.kind == kind
                  for variants in work.episodes.values() for source in variants if source.path == path), None)
    if not match:
        abort(404)
    work, source = match
    asset = source.asset
    start = saved_start(work.id, asset)
    response = jsonify(token=PLAYBACK_TOKENS.dumps((work.id, asset)), seconds=start,
                       report=url_for('save_position'))
    response.cache_control.no_store = True
    return response


@app.post('/playback/position')
def save_position():
    if request.mimetype == 'application/x-www-form-urlencoded' and request.headers.get('X-Film-Playback') == 'iina':
        request.max_content_length = 16 * 1024
        finished = request.form.get('finished')
        payload = dict(token=request.form.get('token'), seconds=request.form.get('seconds', type=float),
                       duration=request.form.get('duration', type=float),
                       finished=finished == '1' if finished in ('0', '1') else None)
    else:
        payload = playback_json()
    if not isinstance(payload, dict) or not isinstance(payload.get('token'), str):
        abort(400)
    try:
        work_id, asset = PLAYBACK_TOKENS.loads(payload['token'])
    except BadSignature:
        abort(403)
    seconds, duration, finished = (payload.get(key) for key in ('seconds', 'duration', 'finished'))
    if not (valid_seconds(seconds) and valid_seconds(duration) and 0 < duration and seconds <= duration
            and type(finished) is bool):
        abort(400)
    with database() as db:
        db.execute('''INSERT INTO playback_position VALUES (?, ?, ?, ?, ?, ?)
                      ON CONFLICT(work_id, asset) DO UPDATE SET seconds=excluded.seconds,
                      duration=excluded.duration, finished=excluded.finished, updated_ns=excluded.updated_ns
                      WHERE excluded.updated_ns >= playback_position.updated_ns''',
                   (work_id, asset, duration if finished else seconds, duration, finished, time_ns()))
    return '', 204


@app.post('/playback/import')
def import_positions():
    payload = playback_json()
    if not isinstance(payload, list) or len(payload) > 30:
        abort(400)
    works = catalogue()
    imported = []
    for index, entry in enumerate(payload):
        if not isinstance(entry, dict) or not isinstance(entry.get('work'), str):
            continue
        work = works.get(entry['work'])
        episode, source, seconds = (entry.get(key) for key in ('episode', 'source', 'seconds'))
        if not work or type(source) is not int or source < 0 or not valid_seconds(seconds) or seconds < 2:
            continue
        variants = next((items for key, items in work.episodes.items() if f'{key[0]}-{key[1]}' == episode), [])
        if source < len(variants):
            asset = variants[source].asset
            imported.append((work.id, asset, seconds, 0, 0, len(payload) - index))
    with database() as db:
        db.executemany('INSERT OR IGNORE INTO playback_position VALUES (?, ?, ?, ?, ?, ?)', imported)
    return '', 204


def local_admin():
    return request.remote_addr == '127.0.0.1' and request.host in ('127.0.0.1:8001', 'localhost:8001')


@app.before_request
def protect_admin():
    if not request.path.startswith('/dashboard'):
        return
    if not local_admin():
        abort(403, '请在运行片库的 Mac 上通过 http://127.0.0.1:8001/dashboard 管理。')
    if request.method == 'POST':
        token = request.headers.get('X-Film-CSRF', '') if request.endpoint == 'upload' else request.form.get('csrf', '')
        if not secrets.compare_digest(token.encode(), ADMIN_TOKEN.encode()):
            abort(403)


app.jinja_env.globals.update(art_url=art_url, playback_url=playback_url, episode_label=episode_label,
                             local_admin=local_admin, admin_token=ADMIN_TOKEN, playback_time=playback_time)


@app.post('/avideo-entry')
def avideo_entry():
    now = monotonic()
    with ENTRY_LOCK:
        if now < ENTRY_FAILURES['until']:
            return jsonify(error='尝试次数过多，请稍后再试'), 429
        if not entry_gate.matches(request.form.get('code', '')):
            ENTRY_FAILURES['count'] += 1
            if ENTRY_FAILURES['count'] >= 5:
                ENTRY_FAILURES.update(count=0, until=now + 60)
            return jsonify(error='数字不正确'), 403
        ENTRY_FAILURES['count'] = 0
    host = request.host.rpartition(':')[0] or request.host
    video = request.form.get('video', '').strip()
    target = f'&video={quote(video, safe="")}' if video else ''
    return jsonify(url=f'{request.scheme}://{host}:8000/enter?token={entry_gate.issue_token()}{target}')


@app.get('/avideo/<path:code>')
def avideo_video(code):
    """Link target for the browser plugin: ask for the digits, then open that AVideo page."""
    return render_template('about.html', entry_video=code)


@app.get('/', endpoint='home')
@app.get('/movies', defaults={'kind': 'movie'}, endpoint='movies')
@app.get('/series', defaults={'kind': 'series'}, endpoint='series')
@app.get('/search', endpoint='search')
def browse(kind=None):
    query = request.args.get('q', '').strip()
    collection = request.args.get('collection', '')
    works = sorted(catalogue().values(), key=lambda work: (normalized(work.name), work.id))
    movies = [w for w in works if w.kind == 'movie']
    series = [w for w in works if w.kind == 'series']
    offline = []
    if request.path == '/':
        # Start with local artwork when available, then preserve catalogue order.
        featured = sorted(movies, key=lambda work: not bool(art_url(work)))[:6]
        return render_template('browse.html', home=True, movies=featured, series=series,
                               resume=recent_playback(catalogue(), limit=6), offline=offline, movie_count=len(movies))
    results = movies if kind == 'movie' else series if kind == 'series' else works
    by_collection = defaultdict(list)
    local_collections = defaultdict(list)
    for work in movies:
        if work.collection_key:
            by_collection[work.collection_key].append(work)
        if work.collection:
            local_collections[work.collection].append(work)
    labels = {key: titles[0].collection_name for key, titles in by_collection.items()
              if titles[0].metadata.get('collection_id')}
    series_labels = defaultdict(list)
    for key, label in labels.items():
        series_labels[normalized(label).removesuffix('系列')].append(key)
    aliases = {name: keys[0] for name in local_collections
               if len(keys := series_labels.get(normalized(name).removesuffix('系列'), [])) == 1}
    local_filters = sorted((name for name in local_collections if name not in aliases), key=normalized)
    if kind == 'movie' and collection in aliases:
        return redirect(url_for('movies', collection=aliases[collection], q=query or None))
    if collection:
        results = [work for work in results if work.collection_key == collection or
                   work.collection == collection or work.collection_name == collection]
        results.sort(key=lambda work: (work.metadata.get('collection_number') or 9999,
                                      work.metadata.get('year') or work.year or '9999', normalized(work.title)))
    if query:
        needle = normalized(query)
        results = [work for work in results if needle and any(needle in normalized(value) for value in
                   (work.name, work.title, work.original, work.collection, work.collection_name, work.metadata.get('original') or '',
                    *(p['name'] for p in work.metadata.get('cast', []))))]
    heading = f'搜索「{query}」' if request.path == '/search' and query else labels.get(collection, collection) or {
        'movie': '电影', 'series': '剧集', None: '搜索',
    }[kind]
    groups = []
    missing = None
    related = []
    if kind == 'movie' and collection.startswith('tmdb-') and collection in by_collection:
        related = [work for name, titles in local_collections.items() if aliases.get(name) == collection
                   for work in titles if work.collection_key != collection]
        members = collection_members(int(collection.removeprefix('tmdb-')))
        if members is not None:
            available = {work.metadata.get('tmdb_id') for work in movies}
            today = date.today().isoformat()
            missing = [(numbered_title(member['title'], heading, number), member['date'])
                       for number, member in enumerate(members, 1)
                       if member['id'] not in available and member['date'] <= today]
    if kind == 'movie' and not collection and not query:
        for key, name in sorted(labels.items(), key=lambda item: normalized(item[1])):
            titles = by_collection[key]
            cover = next((work for work in titles if art_url(work)), titles[0])
            groups.append((key, name, titles, cover))
        grouped = {work.id for _, _, titles, _ in groups for work in titles}
        results = [work for work in results if work.id not in grouped]
    return render_template('browse.html', heading=heading, results=results, kind=kind, groups=groups,
                           local_filters=local_filters if kind == 'movie' else [], movie_page=kind == 'movie',
                           collection=collection, query=query, offline=offline,
                           total=len(movies) if groups else len(results), missing=missing, related=related)


@app.get('/actor/<int:person_id>')
def actor(person_id):
    results = []
    name = ''
    for work in catalogue().values():
        for person in work.metadata.get('cast', []):
            if person['id'] == person_id:
                name = person['name']
                results.append(work)
                break
    if not name:
        abort(404)
    results.sort(key=lambda work: (work.metadata.get('year') or work.year, work.name), reverse=True)
    return render_template('browse.html', heading=name, results=results, actor_filter=True)


@app.get('/dashboard')
def dashboard():
    works = sorted(catalogue().values(), key=lambda work: normalized(work.name))
    with database() as db:
        issues = dict(db.execute('SELECT work_id, message FROM scrape_issue'))
    pending = [work for work in works if not work.metadata or work.id in issues]
    return render_template('dashboard.html', works=works, pending=pending, issues=issues,
                           synced=sum(bool(work.metadata) for work in works), resume=recent_playback(catalogue()))


@app.get('/topics')
def topics_index():
    return render_template('topics.html', topics=topic_list(), message=request.args.get('message', ''))


def lookup_topic(slug):
    topic = read_topic(slug, catalogue())
    if topic is None:
        abort(404)
    return topic


@app.get('/topics/<slug>')
def topic_detail(slug):
    return render_template('topic_detail.html', topic=lookup_topic(slug))


@app.post('/dashboard/topics')
def topic_create():
    name = request.form.get('name', '').strip()
    if not name or len(name) > 80:
        abort(400, '请输入不超过 80 个字符的专题名称。')
    slug = create_topic(name)
    if slug is None:
        return redirect(url_for('topics_index', message='这个专题名称已存在。'), code=303)
    return redirect(url_for('topic_manage', slug=slug), code=303)


@app.get('/dashboard/topics/<slug>')
def topic_manage(slug):
    topic = lookup_topic(slug)
    members = {entry['work'].id for entry in topic['entries'] if entry['work']}
    movies = sorted((work for work in catalogue().values() if work.kind == 'movie' and work.id not in members),
                    key=lambda work: normalized(work.name))
    return render_template('topic_manage.html', topic=topic, movies=movies, message=request.args.get('message', ''))


@app.post('/dashboard/topics/<slug>/entries')
def topic_add(slug):
    lookup_topic(slug)
    work_id = request.form.get('work_id')
    if work_id:
        work = lookup(work_id)
        if work.kind != 'movie':
            abort(400)
        tmdb_id = work.metadata.get('tmdb_id')
        title = work.name
        release = work.metadata.get('release_date') or work.metadata.get('year') or work.year
    else:
        raw_id = request.form.get('tmdb_id', '').strip()
        if not raw_id.isascii() or not raw_id.isdecimal() or len(raw_id) > 12 or not int(raw_id):
            abort(400, '请输入有效的 TMDB 电影编号。')
        tmdb_id, title, release = int(raw_id), '', ''
    if tmdb_id and len(release or '') < 10:
        token = read_token()
        if not token and not work_id:
            return redirect(url_for('topic_manage', slug=slug, message='无法读取 TMDB 令牌。'), code=303)
        if token:
            try:
                with requests.Session() as session:
                    session.headers['Authorization'] = f'Bearer {token}'
                    info = api(session, f'movie/{tmdb_id}', language='zh-CN')
            except requests.RequestException:
                if not work_id:
                    return redirect(url_for('topic_manage', slug=slug, message='无法获取电影资料，请核对 TMDB 编号。'), code=303)
            else:
                title = simplified(info['title'])
                release = info.get('release_date') or release
    added = add_entry(slug, tmdb_id, work_id, title, release or '')
    return redirect(url_for('topic_manage', slug=slug, message='已加入专题。' if added else '这部电影已在专题中。'), code=303)


@app.post('/dashboard/topics/<slug>/order')
def topic_order(slug):
    lookup_topic(slug)
    action = request.form.get('action')
    entry_id = request.form.get('entry', type=int)
    if action not in ('release', 'up', 'down', 'remove') or (action != 'release' and entry_id is None):
        abort(400)
    change_order(slug, entry_id, action)
    anchor = f'entry-{entry_id}' if action in ('up', 'down') else None
    return redirect(url_for('topic_manage', slug=slug, _anchor=anchor), code=303)


def topic_playback(work):
    slug = request.args.get('topic')
    if not slug or work.kind != 'movie':
        return None
    topic = read_topic(slug, catalogue())
    if not topic:
        return None
    for index, entry in enumerate(topic['entries']):
        if entry['work'] and entry['work'].id == work.id:
            following = next((item for item in topic['entries'][index + 1:] if item['work']), None)
            skipped = (following['number'] - entry['number'] - 1 if following else len(topic['entries']) - index - 1)
            return dict(slug=slug, name=topic['name'], title=entry['title'], number=entry['number'],
                        following=following, skipped=skipped)
    return None


@app.get('/dashboard/work/<work_id>')
def manage(work_id):
    work = lookup(work_id)
    files = [source.path for sources in work.episodes.values() for source in sources]
    files.extend(source.path for source in work.extras)
    return render_template('manage.html', work=work, files=files, message=request.args.get('message', ''))


@app.post('/dashboard/work/<work_id>/scrape')
def scrape(work_id):
    work = lookup(work_id)
    raw_id = request.form.get('tmdb_id', '').strip()
    if raw_id and (not raw_id.isascii() or not raw_id.isdecimal() or len(raw_id) > 12 or int(raw_id) < 1):
        abort(400, '请输入有效的 TMDB 数字编号。')
    token = read_token()
    if not token:
        return redirect(url_for('manage', work_id=work.id, message='无法读取 TMDB 令牌。'), code=303)
    with requests.Session() as session:
        session.headers['Authorization'] = f'Bearer {token}'
        status, message, _ = sync_work(session, work, int(raw_id) if raw_id else None)
    if status == 'updated' and work.kind == 'movie':
        try:
            with MEDIA_WRITE_LOCK:
                moved = organize_work(work)
            if moved:
                message += f'，已整理 {moved} 个文件'
        except (OSError, ValueError) as exc:
            message += f'，文件未整理：{exc}'
    rescan_catalogue()
    return redirect(url_for('manage', work_id=work.id, message=message), code=303)


def valid_component(name):
    return bool(name and not name.startswith('.') and len(name.encode()) <= 255
                and not any(char in '/\\<>:"|?*' or ord(char) < 32 for char in name))


@app.post('/dashboard/upload')
def upload():
    kind = request.args.get('kind', '')
    name = request.args.get('name', '')
    group = request.args.get('group', '').strip()
    root = ROOTS.get(kind)
    if (root is None or not valid_component(name) or Path(name).suffix.lower() not in VIDEO
            or (group and not valid_component(group)) or (kind == 'series' and not group)):
        return jsonify(error='请输入有效的影片文件名。上传剧集时需要填写剧名。'), 400
    if request.mimetype != 'application/octet-stream' or not request.content_length:
        return jsonify(error='请选择要上传的视频文件。'), 400
    if not root.is_dir() or root.resolve() != root:
        return jsonify(error='媒体目录不可用，请检查 8TB 硬盘。'), 503
    if kind == 'movie' and group and group != '周星驰':
        group = f'({group})'
    folder = root / group
    if folder.resolve() != folder:
        return jsonify(error='目标文件夹不可用。'), 409
    destination = folder / name
    try:
        with tempfile.TemporaryDirectory(dir=root, prefix='.upload-') as directory:
            temporary = Path(directory) / 'video'
            with temporary.open('wb') as output:
                shutil.copyfileobj(request.stream, output, length=1024 * 1024)
                if output.tell() != request.content_length:
                    return jsonify(error='上传未完成。'), 400
            with MEDIA_WRITE_LOCK:
                folder.mkdir(exist_ok=True)
                if destination.exists() or destination.is_symlink():
                    return jsonify(error='已有同名文件。'), 409
                temporary.rename(destination)
    except OSError:
        return jsonify(error='无法将视频保存到 8TB，请检查权限或剩余空间。'), 507
    rescan_catalogue()
    relative = destination.relative_to(root)
    work = next((work for work in catalogue().values() if work.kind == kind and any(source.path == relative
                 for sources in work.episodes.values() for source in sources)), None)
    message = '上传完成。'
    if work:
        token = read_token()
        if token:
            with requests.Session() as session:
                session.headers['Authorization'] = f'Bearer {token}'
                status, message, _ = sync_work(session, work)
            if status == 'updated' and work.kind == 'movie':
                try:
                    with MEDIA_WRITE_LOCK:
                        organize_work(work)
                except (OSError, ValueError) as exc:
                    message += f'，文件整理需要处理：{exc}'
        else:
            message += '无法读取 TMDB 令牌，请在详情中重试刮削。'
        rescan_catalogue()
    return jsonify(url=url_for('manage', work_id=work.id, message=message) if work else url_for('dashboard'))


@app.post('/dashboard/work/<work_id>/delete')
def delete_work(work_id):
    if request.form.get('confirm') != 'yes':
        abort(400, '请确认移到回收目录。')
    with MEDIA_WRITE_LOCK:
        work = lookup(work_id)
        paths = {source.path for sources in work.episodes.values() for source in sources}
        paths.update(source.path for source in work.extras)
        root = ROOTS[work.kind]
        trash = root / '.film-library-trash'
        if trash.is_symlink():
            abort(409, '回收目录不可用。')
        verified = [media_path(work.kind, path, VIDEO) for path in sorted(paths)]
        moved = []
        try:
            trash.mkdir(exist_ok=True)
            batch = Path(tempfile.mkdtemp(prefix=f'{work.id}-', dir=trash))
            for path in verified:
                destination = batch / path.relative_to(root)
                destination.parent.mkdir(parents=True, exist_ok=True)
                path.rename(destination)
                moved.append((path, destination))
        except OSError:
            for path, destination in reversed(moved):
                destination.rename(path)
            abort(507, '无法移动片源，请检查硬盘。')
    rescan_catalogue()
    return redirect(url_for('dashboard'), code=303)


@app.get('/title/<work_id>')
def title(work_id):
    work = lookup(work_id)
    key = work.first
    if work.kind == 'series' and 'season' in request.args:
        season = request.args.get('season', type=int)
        key = next((item for item in work.episodes if item[0] == season), None)
        if key is None:
            abort(404)
    preview = work.episodes[key][0]
    if work.kind == 'movie':  # A series page is not a click on its first episode.
        record_click(work.id, preview.asset, '详情页')
    return render_template('detail.html', work=work, key=key, resume=recent_playback({work.id: work}),
                           direct_url=stream_url(work, preview, saved_start(work.id, preview.asset) or 0),
                           playback_token=PLAYBACK_TOKENS.dumps((work.id, preview.asset)),
                           memberships=movie_topics(work), viewing_topic=topic_playback(work))


@app.get('/title/<work_id>/<int:season>/<int:episode>')
def play(work_id, season, episode):
    work = lookup(work_id)
    key = (season, episode)
    return player(work, key, work.episodes.get(key))


@app.get('/title/<work_id>/extra/<int:index>')
def extra(work_id, index):
    work = lookup(work_id)
    if index >= len(work.extras):
        abort(404)
    return player(work, work.first, [work.extras[index]], extra_title=work.extras[index].path.stem)


def saved_start(work_id, asset):
    with database() as db:
        progress = db.execute('SELECT seconds, finished FROM playback_position WHERE work_id=? AND asset=?',
                              (work_id, asset)).fetchone()
    return (0 if progress[1] else progress[0]) if progress else None


def player(work, key, sources, extra_title=None):
    source_index = request.args.get('source', 0, type=int)
    if not sources or not 0 <= source_index < len(sources):
        abort(404)
    source = sources[source_index]
    asset = source.asset
    if not extra_title:
        record_click(work.id, asset, '播放页')
    start = None if extra_title else saved_start(work.id, asset)
    keys = [item for season in work.seasons for item in work.episodes if item[0] == season]
    position = keys.index(key)
    return render_template('detail.html', work=work, key=key, sources=sources, source=source,
                           source_index=source_index, extra_title=extra_title,
                           previous=keys[position - 1] if position else None,
                           following=keys[position + 1] if position + 1 < len(keys) else None,
                           media_url=stream_url(work, source), direct_url=stream_url(work, source, start or 0),
                           asset=asset, start=start, viewing_topic=None if extra_title else topic_playback(work),
                           playback_token=None if extra_title else PLAYBACK_TOKENS.dumps((work.id, asset)))


@app.get('/media/<kind>/<path:name>')
def stream(kind, name):
    path = media_path(kind, name, VIDEO)
    if request.args.get('audio') == 'aac':
        start = request.args.get('start', type=float) if 'start' in request.args else 0
        if not valid_seconds(start):
            abort(400)
        if request.args.get('probe') == '1':
            return jsonify(start=keyframe_start(path, start), duration=media_duration(path))
        return compatible_stream(path, start)
    return send_file(path, mimetype=VIDEO[path.suffix.lower()], conditional=True)


def media_duration(path):
    result = subprocess.run(['ffprobe', '-v', 'error', '-show_entries', 'format=duration', '-of', 'json', str(path)],
                            capture_output=True)
    if result.returncode:
        abort(422)
    return float(json.loads(result.stdout)['format'].get('duration', 0))


def keyframe_start(path, start):
    # Seek exactly like compatible_stream, which copies video from the preceding keyframe.
    try:
        result = subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-ss', str(start), '-noaccurate_seek', '-copyts',
                                 '-i', str(path), '-map', '0:v:0', '-c', 'copy', '-frames:v', '1', '-f', 'framecrc', '-'],
                                check=True, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        abort(422)
    lines = result.stdout.splitlines()
    timebase = next((line.split(': ')[1] for line in lines if line.startswith('#tb')), None)
    packet = next((line.split(',') for line in lines if not line.startswith('#')), None)
    if not timebase or not packet:
        abort(422)
    return max(0, float(int(packet[2]) * Fraction(timebase)))


def compatible_stream(path, start):
    if request.method == 'HEAD':
        return Response(mimetype='video/mp4')
    probe = subprocess.run(['ffprobe', '-v', 'error', '-show_entries',
                            'stream=index,codec_type,codec_name:stream_disposition=default:stream_tags=language',
                            '-of', 'json', str(path)], capture_output=True)
    if probe.returncode:
        abort(422)
    streams = json.loads(probe.stdout)['streams']
    video = next((s for s in streams if s['codec_type'] == 'video'), None)
    tracks = [s for s in streams if s['codec_type'] == 'audio']
    if not video or not tracks:
        abort(422)
    audio = max(tracks, key=lambda s: (s['disposition']['default'], s.get('tags', {}).get('language') == 'eng'))
    tag = ['-tag:v', 'hvc1'] if video['codec_name'] == 'hevc' else []
    command = ['ffmpeg', '-nostdin', '-v', 'error', '-ss', str(start), '-noaccurate_seek', '-i', str(path),
               '-map', '0:v:0', '-map', f"0:{audio['index']}", '-c:v', 'copy', *tag,
               '-c:a', 'aac', '-ac', '2', '-ar', '48000', '-b:a', '160k',
               '-map_chapters', '-1', '-movflags', '+empty_moov+default_base_moof+frag_keyframe', '-frag_duration', '2000000',
               '-f', 'mp4', 'pipe:1']

    def chunks():
        with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
            try:
                while chunk := process.stdout.read(65536):
                    yield chunk
            finally:
                if process.poll() is None:
                    process.kill()

    return Response(chunks(), mimetype='video/mp4', headers={'Cache-Control': 'no-store'})


@app.get('/art/<kind>/<path:name>')
def artwork(kind, name):
    return send_file(media_path(kind, name, IMAGE), conditional=True)


@app.get('/poster/<work_id>.jpg')
def cached_poster(work_id):
    with database() as db:
        row = db.execute('SELECT poster FROM metadata WHERE work_id = ?', (work_id,)).fetchone()
    if not row or not row[0]:
        abort(404)
    return send_file(BytesIO(row[0]), mimetype='image/jpeg', max_age=3600)


@app.get('/subtitle/<kind>/<path:name>')
def subtitle(kind, name):
    path = media_path(kind, name, SUBTITLE)
    if request.args.get('download') == '1':
        return send_file(path, as_attachment=True)
    if path.suffix.lower() == '.vtt':
        return send_file(path, mimetype='text/vtt')
    data = path.read_bytes()
    for encoding in ('utf-8-sig', 'utf-16', 'gb18030', 'big5'):
        if encoding == 'utf-16' and not data.startswith((b'\xff\xfe', b'\xfe\xff')):
            continue
        try:
            data = data.decode(encoding).encode()
            break
        except UnicodeError:
            continue
    return converted_subtitle(['-f', path.suffix.lower().lstrip('.').replace('ssa', 'ass'),
                               '-i', 'pipe:0'], data=data)


@app.get('/embedded/<kind>/<path:name>')
def embedded_tracks(kind, name):
    path = media_path(kind, name, VIDEO)
    try:
        result = subprocess.run(['ffprobe', '-v', 'error', '-select_streams', 's',
                                 '-show_entries', 'stream=index,codec_name:stream_tags=language,title',
                                 '-of', 'json', str(path)], check=True, capture_output=True, timeout=15)
    except (OSError, subprocess.SubprocessError):
        return jsonify(error='无法读取内嵌字幕，可尝试用 IINA 播放。'), 422
    tracks = []
    images = 0
    for stream_info in json.loads(result.stdout).get('streams', []):
        if stream_info.get('codec_name') not in TEXT_CODECS:
            images += stream_info.get('codec_name') in IMAGE_CODECS
            continue
        tags = stream_info.get('tags', {})
        language = tags.get('language', 'und').lower()
        tracks.append({'label': tags.get('title') or LANGUAGES.get(language, f'内嵌字幕 {stream_info["index"]}'),
                       'url': url_for('embedded_track', kind=kind, name=name, index=stream_info['index'])})
    return jsonify(tracks=tracks, images=images, window=SUBTITLE_WINDOW)


@app.get('/embedded-track/<kind>/<int:index>/<path:name>')
def embedded_track(kind, index, name):
    path = media_path(kind, name, VIDEO)
    start = request.args.get('start', type=float) if 'start' in request.args else 0
    if not valid_seconds(start):
        abort(400)
    # Subtitles are interleaved through the whole file, so read only the part about to play.
    # FFmpeg cannot tell from sparse subtitles where that part ends. The video, dropped by tee, marks the end.
    return converted_subtitle(['-ss', str(start), '-t', str(SUBTITLE_WINDOW), '-copyts', '-i', str(path),
                               '-map', '0:v:0', '-map', f'0:{index}', '-c:v', 'copy', '-shortest'],
                              output=['-f', 'tee', '[select=s:f=webvtt]pipe:1'], timeout=60)


def converted_subtitle(inputs, data=None, output=('-f', 'webvtt', 'pipe:1'), timeout=15):
    try:
        result = subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', *inputs,
                                 '-c:s', 'webvtt', *output],
                                input=data, check=True, capture_output=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError):
        abort(422, '无法转换此字幕，可使用外部播放器。')
    return Response(result.stdout, mimetype='text/vtt')


@app.get('/about')
def about():
    return render_template('about.html')


@app.errorhandler(404)
def not_found(_error):
    return render_template('browse.html', heading='找不到此页面或片源', results=[]), 404
