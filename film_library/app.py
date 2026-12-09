"""Independent, read-only playback service for the film library."""
import json
import subprocess
import tempfile
from io import BytesIO
from pathlib import Path

from flask import Flask, Response, abort, g, jsonify, render_template, request, send_file, url_for

from . import DATA, ROOTS
from .catalog import IMAGE, SUBTITLE, VIDEO, identifier, normalized, scan
from .metadata import database, enrich

app = Flask(__name__)
TEXT_CODECS = {'subrip', 'ass', 'ssa', 'webvtt', 'text', 'mov_text'}
LANGUAGES = {'chi': '中文', 'zho': '中文', 'cmn': '中文', 'eng': '英语', 'jpn': '日语'}


def media_path(kind, name, extensions):
    root = ROOTS.get(kind)
    relative = Path(name)
    if (root is None or relative.is_absolute() or any(p.startswith('.') for p in relative.parts)
            or relative.suffix.lower() not in extensions):
        abort(404)
    path = root / relative
    if path.resolve() != path or not path.is_file():
        abort(404)
    return path


def catalogue():
    if 'works' not in g:
        g.works = scan(ROOTS)
        enrich(g.works)
    return g.works


def lookup(work_id):
    work = catalogue().get(work_id)
    if work is None:
        abort(404)
    return work


def art_url(work):
    if work.poster:
        return url_for('artwork', kind=work.kind, name=work.poster)
    if work.metadata.get('poster'):
        return url_for('cached_poster', work_id=work.id)
    return ''


def playback_url(work, key, source=0):
    return url_for('play', work_id=work.id, season=key[0], episode=key[1], source=source or None)


def episode_label(work, key):
    if work.kind == 'movie':
        return '正片'
    if key[0] == 0:
        return work.episodes[key][0].path.stem
    return f'第 {key[0]} 季 · 第 {key[1]} 集'


app.jinja_env.globals.update(art_url=art_url, playback_url=playback_url, episode_label=episode_label)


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
    collections = sorted({work.collection for work in movies if work.collection})
    offline = [str(root) for root in ROOTS.values() if not root.is_dir()]
    if request.path == '/':
        resume = {work.id: {'title': work.name, 'art': art_url(work),
                            'episodes': {f'{key[0]}-{key[1]}': {
                                'label': episode_label(work, key),
                                'sources': [playback_url(work, key, i) for i in range(len(sources))],
                            } for key, sources in work.episodes.items()}}
                  for work in works}
        # Start with local artwork when available, then preserve catalogue order.
        featured = sorted(movies, key=lambda work: not bool(art_url(work)))[:6]
        return render_template('browse.html', home=True, movies=featured, series=series,
                               resume=resume, offline=offline, movie_count=len(movies))
    results = movies if kind == 'movie' else series if kind == 'series' else works
    if collection:
        results = [work for work in results if work.collection == collection]
    if query:
        needle = normalized(query)
        results = [work for work in results if needle and any(needle in normalized(value) for value in
                   (work.name, work.title, work.original, work.collection, work.metadata.get('original') or '',
                    *(p['name'] for p in work.metadata.get('cast', []))))]
    heading = f'搜索「{query}」' if request.path == '/search' and query else collection or {
        'movie': '电影', 'series': '剧集', None: '搜索',
    }[kind]
    return render_template('browse.html', heading=heading, results=results, kind=kind,
                           collections=collections if kind == 'movie' else [], collection=collection,
                           query=query, offline=offline)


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


@app.get('/title/<work_id>')
def title(work_id):
    work = lookup(work_id)
    key = work.first
    if work.kind == 'series' and 'season' in request.args:
        season = request.args.get('season', type=int)
        key = next((item for item in work.episodes if item[0] == season), None)
        if key is None:
            abort(404)
    return render_template('detail.html', work=work, key=key)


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


def player(work, key, sources, extra_title=None):
    source_index = request.args.get('source', 0, type=int)
    if not sources or not 0 <= source_index < len(sources):
        abort(404)
    source = sources[source_index]
    keys = [item for season in work.seasons for item in work.episodes if item[0] == season]
    position = keys.index(key)
    return render_template('detail.html', work=work, key=key, sources=sources, source=source,
                           source_index=source_index, extra_title=extra_title,
                           previous=keys[position - 1] if position else None,
                           following=keys[position + 1] if position + 1 < len(keys) else None,
                           media_url=url_for('stream', kind=work.kind, name=source.path),
                           asset=identifier(source.path.as_posix()))


@app.get('/media/<kind>/<path:name>')
def stream(kind, name):
    path = media_path(kind, name, VIDEO)
    return send_file(path, mimetype=VIDEO[path.suffix.lower()], conditional=True)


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
    for stream_info in json.loads(result.stdout).get('streams', []):
        if stream_info.get('codec_name') not in TEXT_CODECS:
            continue
        tags = stream_info.get('tags', {})
        language = tags.get('language', 'und').lower()
        tracks.append({'label': tags.get('title') or LANGUAGES.get(language, f'内嵌字幕 {stream_info["index"]}'),
                       'url': url_for('embedded_track', kind=kind, name=name, index=stream_info['index'])})
    return jsonify(tracks=tracks)


@app.get('/embedded-track/<kind>/<int:index>/<path:name>')
def embedded_track(kind, index, name):
    path = media_path(kind, name, VIDEO)
    info = path.stat()
    key = identifier(f'{path}/{info.st_ino}/{info.st_size}/{info.st_mtime_ns}/{index}')
    cache = DATA / 'subtitles' / f'{key}.vtt'
    if cache.is_file():
        return send_file(cache, mimetype='text/vtt', max_age=3600)
    return converted_subtitle(['-i', str(path), '-map', f'0:{index}'], cache=cache)


def converted_subtitle(inputs, data=None, cache=None):
    try:
        result = subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', *inputs,
                                 '-c:s', 'webvtt', '-f', 'webvtt', 'pipe:1'],
                                input=data, check=True, capture_output=True, timeout=120 if cache else 15)
    except (OSError, subprocess.SubprocessError):
        abort(422, '无法转换此字幕，可使用外部播放器。')
    if cache is not None:
        cache.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=cache.parent, delete=False) as temporary:
            temporary.write(result.stdout)
        Path(temporary.name).replace(cache)
    return Response(result.stdout, mimetype='text/vtt')


@app.get('/about')
def about():
    return render_template('about.html')


@app.errorhandler(404)
def not_found(_error):
    return render_template('browse.html', heading='找不到此页面或片源', results=[]), 404
