"""Build a read-only catalogue from the two media directories."""
import hashlib
import os
import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

VIDEO = {
    '.mp4': 'video/mp4', '.m4v': 'video/mp4', '.mkv': 'video/x-matroska',
    '.avi': 'video/x-msvideo', '.mov': 'video/quicktime', '.rmvb': 'application/vnd.rn-realmedia-vbr',
    '.ts': 'video/mp2t', '.m2ts': 'video/mp2t', '.webm': 'video/webm',
    '.mp41': 'video/mp4', '.mkv1': 'video/x-matroska', '.mkv2': 'video/x-matroska',
}
SUBTITLE = {'.srt', '.ass', '.ssa', '.vtt'}
IMAGE = {'.jpg', '.jpeg', '.png', '.webp'}
EPISODE = re.compile(r'(?<![a-z])s(\d{1,2})[ ._-]*e(\d{1,3})(?!\d)', re.I)
YEAR = re.compile(r'(?<!\d)(19\d{2}|20\d{2})(?!\d)')
RELEASE = re.compile(r'\b(?:2160p|1080[pi]|720p|480p|4k|bdrip|bluray|web[ .-]?dl|hdtv|remux)\b', re.I)
BRACKETS = re.compile(r'\[([^\]]+)\]|【([^】]+)】')
IMDB = re.compile(r'\btt\d{7,}\b', re.I)


def identifier(value):
    return hashlib.sha256(value.encode()).hexdigest()[:20]


def normalized(value):
    return ''.join(c for c in unicodedata.normalize('NFKC', value).casefold() if c.isalnum())


@dataclass
class Source:
    path: Path
    subtitles: list[Path]
    saved_asset: str = ''

    @property
    def asset(self):
        return self.saved_asset or identifier(self.path.as_posix())


@dataclass
class Work:
    id: str
    kind: str
    title: str
    original: str = ''
    year: str = ''
    imdb: str = ''
    collection: str = ''
    poster: Path | None = None
    episodes: dict = field(default_factory=dict)
    extras: list[Source] = field(default_factory=list)
    metadata: dict = field(default_factory=dict)

    @property
    def name(self):
        return self.metadata.get('title') or self.title

    @property
    def numbered_name(self):
        return numbered_title(self.name, self.collection_name, self.metadata.get('collection_number'))

    @property
    def collection_name(self):
        if self.metadata.get('collection_id'):
            return self.metadata.get('collection') or self.collection
        return self.collection or self.metadata.get('collection', '')

    @property
    def collection_key(self):
        tmdb_id = self.metadata.get('collection_id')
        return f'tmdb-{tmdb_id}' if tmdb_id else self.collection_name

    @property
    def skip_scrape(self):
        return self.kind == 'movie' and self.title.strip().isdecimal() and not self.original and not self.metadata.get('tmdb_id')

    @property
    def seasons(self):
        return sorted({season for season, _ in self.episodes}, key=lambda season: (season == 0, season))

    @property
    def first(self):
        return min(self.episodes, key=lambda key: (key[0] == 0, key[0], key[1]))


def directory_stamp(path):
    try:
        info = path.stat()
    except OSError:
        return None
    return info.st_dev, info.st_ino, info.st_mode, info.st_mtime_ns, info.st_ctime_ns


def files(root, directories=None):
    if directories is not None:
        directories[root] = directory_stamp(root)
    for directory, folders, names in os.walk(root):
        parent = Path(directory)
        folders[:] = sorted(name for name in folders if not name.startswith('.') and not (parent / name).is_symlink())
        if directories is not None:
            for name in folders:
                child = parent / name
                directories[child] = directory_stamp(child)
        for name in sorted(names):
            path = parent / name
            if not name.startswith('.') and path.suffix.lower() in VIDEO.keys() | SUBTITLE | IMAGE and not path.is_symlink():
                yield path.relative_to(root)


def movie_name(value):
    bracket = BRACKETS.search(value)
    latin = RELEASE.split(value[bracket.end():] if bracket else value, maxsplit=1)[0]
    latin = re.sub(r'^\s*\d{4}\.\d{2}\.\d{2}[. _-]*', '', IMDB.sub('', latin))
    year = list(YEAR.finditer(latin))
    if year:
        latin = latin[:year[-1].start()]
    latin = re.sub(r'^\s*(?:\d{1,2}[. _-]+|完整版[. _-]*)', '', latin)
    title = next((group for group in bracket.groups() if group), '') if bracket else ''
    mixed = re.match(r'^([\u3400-\u9fff]+)[._ ]+([a-z].*)', latin, re.I)
    if not title and mixed:
        title, latin = mixed.groups()
    latin = re.sub(r'[._]+', ' ', latin).strip(' -')
    return title or latin or value, latin if title else '', year[-1][0] if year else ''


def poster(images, video, folder):
    matches = {normalized(video.stem), normalized(folder.name)} if video else set()
    local = [image for image in images if image.parent == folder]
    named = next((image for image in local if normalized(image.stem) in matches | {'poster', 'cover', 'folder'}
                  or image.stem.lower().endswith(('-poster', '.poster'))), None)
    if named or not video:
        return named
    candidates = [image for image in local if not re.search(r'截图|screenshot|sample|thumb|fanart|backdrop',
                                                           image.stem, re.I)]
    return candidates[0] if len(candidates) == 1 else None


def movie_sources(root, locations, directories=None):
    groups = defaultdict(list)
    for path in files(root, directories):
        groups[path.parts[0]].append(path)
    for top, paths in groups.items():
        collection = top.strip('()') if top.startswith('(') or top == '周星驰' else ''
        videos = [p for p in paths if p.suffix.lower() in VIDEO]
        images = [p for p in paths if p.suffix.lower() in IMAGE]
        subs = [p for p in paths if p.suffix.lower() in SUBTITLE]

        def is_extra(path):
            return any(re.search(r'extras?|featurettes?|samples?|花絮', part, re.I)
                       for part in path.parts[1:-1])

        mains = [p for p in videos if not is_extra(p)]
        works = {}
        for path in mains:
            location = locations.get(path.as_posix())
            folder_mains = [p for p in mains if p.parent == path.parent]
            use_folder = len(folder_mains) == 1 and path.parent.name not in ('周星驰', '') and not path.parent.name.startswith('(')
            name = path.parent.name if use_folder else path.stem
            title, original, year = movie_name(name)
            if use_folder and not year:
                _, _, year = movie_name(path.stem)
            match = IMDB.search(f'{name} {path.stem}')
            work_id = location[0] if location else identifier(f'movie/{path.parent}/{normalized(title) or path.stem}/{year}')
            key = path.parent, work_id
            if key not in works:
                artwork = poster(images, path, path.parent) if len(folder_mains) == 1 or location else None
                works[key] = Work(work_id,
                                  'movie', title, original, year, match[0].lower() if match else '',
                                  location[2] if location else (collection or franchise(title)), artwork, {(1, 1): []})
            tracks = [s for s in subs if s.parent == path.parent and
                      (len(folder_mains) == 1 or normalized(s.stem).startswith(normalized(path.stem)))]
            works[key].episodes[(1, 1)].append(Source(path, tracks, location[1] if location else ''))
        for (parent, _), work in works.items():
            work.extras = [Source(p, []) for p in videos if is_extra(p) and
                           (len(works) == 1 or p.is_relative_to(parent / 'Extras')) and
                           not any('sample' in part.casefold() for part in p.parts[1:-1])]
        yield from works.values()


def franchise(title):
    families = (
        ('速度与激情', r'^速度与激情'), ('谍影重重', r'^谍影重重'),
        ('生化危机', r'^生化危机'), ('无间道', r'^无间道'),
        ('倩女幽魂', r'^倩女幽魂'), ('大话西游', r'^大话西游'),
        ('蝙蝠侠：黑暗骑士三部曲', r'^蝙蝠侠[123]'), ('笑傲江湖', r'^笑傲江湖'),
    )
    return next((name for name, pattern in families if re.search(pattern, title)), '')


def numbered_title(title, collection, number):
    if not number:
        return title
    base = re.sub(r'\s*[（(]系列[）)]$', '', collection)
    if base:
        title = re.sub(rf'^{re.escape(base)}\s*[\dⅠⅡⅢⅣⅤⅥⅦⅧⅨⅩ]+\s*[：:]\s*', base, title)
    return f'{number:02d}.{title}'


def episode_number(path):
    match = EPISODE.search(path.stem)
    if match:
        return tuple(map(int, match.groups()))
    if path.stem.isdecimal():
        return (1, int(path.stem))
    return None


def subtitle_number(path):
    number = episode_number(path)
    if number or path.parts[0] != '权力的游戏':
        return number
    season = re.fullmatch(r'Season\.(\d{2})', path.parts[1], re.I) if len(path.parts) > 2 else None
    episode = re.match(r'Ep\.\s*(\d+)', path.stem, re.I)
    if season and episode and 1 <= int(season[1]) <= 6:
        return (int(season[1]), int(episode[1]) - 10 * (int(season[1]) - 1))
    return None


def series_sources(root, directories=None):
    groups = defaultdict(list)
    for path in files(root, directories):
        if len(path.parts) > 1:
            groups[path.parts[0]].append(path)
    for folder, paths in groups.items():
        known, specials, tracks = defaultdict(list), [], defaultdict(list)
        images = [p for p in paths if p.suffix.lower() in IMAGE]
        for path in paths:
            if path.suffix.lower() in VIDEO:
                number = episode_number(path)
                if number:
                    known[number].append(path)
                else:
                    specials.append(path)
            elif path.suffix.lower() in SUBTITLE:
                tracks[subtitle_number(path)].append(path)
        title = re.sub(r'\s*(?:\([^)]*\)|（[^）]*）|\d{3,4}[pP])$', '', folder)
        original = {'老友记': 'Friends', '行星地球I': 'Planet Earth',
                    '行星地球II': 'Planet Earth II'}.get(title, '')
        suffix = re.search(r'[（(]([^）)]+)[）)]$', folder)
        if suffix:
            original = suffix[1]
        artwork = poster(images, None, Path(folder))
        work = Work(identifier(f'series/{folder}'), 'series', title, original, poster=artwork)
        groups_by_episode = dict(known)
        groups_by_episode.update({(0, index): [path] for index, path in enumerate(specials, 1)})
        for key, sources in sorted(groups_by_episode.items()):
            work.episodes[key] = []
            for path in sources:
                same_name = [s for s in tracks[None] if s.parent == path.parent
                             and normalized(s.stem).startswith(normalized(path.stem))]
                matching = tracks[key] + same_name
                matching.sort(key=lambda s: (s.parent != path.parent, not s.stem.startswith(path.stem), s))
                work.episodes[key].append(Source(path, matching))
        if work.episodes:
            yield work


def scan(roots, locations=None, directories=None):
    return {work.id: work for work in (*movie_sources(roots['movie'], locations or {}, directories),
                                      *series_sources(roots['series'], directories))}
