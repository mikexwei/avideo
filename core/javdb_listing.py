"""Durable JavDB list collection and local-library comparison."""
import json
import re
from collections import Counter
from datetime import datetime
from threading import Lock
from urllib.parse import parse_qs, urlencode, urlsplit

from core.browser_queue import BROWSER_TIMEZONE
from core.subtitle_policy import VERSION_SUFFIX, stored_subtitle

KIND = 'javdb_listing'
DETAIL_KIND = 'javdb_listing_detail'
BACKFILL_KIND = 'javdb_listing_backfill'
ACTIVE = ('PREPARING', 'PENDING', 'RUNNING', 'WAITING')
TERMINAL = ('DONE', 'FAILED', 'SKIPPED', 'CANCELLED', 'SUSPENDED')
SCHEDULE = 'javdb_listing_schedule'
FILTER_COLUMNS = ('code', 'code_prefix', 'in_db', 'subtitle', 'uncensored', 'actor', 'title', 'tag', 'release_date', 'series')


def active_task(conn):
    return conn.execute("""SELECT id FROM scrape_tasks WHERE kind=? AND deleted=0 AND cancel_requested=0
        AND status IN (?, ?, ?, ?) LIMIT 1""", (KIND, *ACTIVE)).fetchone()


def active_detail(conn, kind=DETAIL_KIND):
    return conn.execute("""SELECT * FROM scrape_tasks WHERE kind=? AND deleted=0 AND cancel_requested=0
        AND status IN (?, ?, ?, ?) LIMIT 1""", (kind, *ACTIVE)).fetchone()


def submit(runtime, conn, trigger):
    return runtime.submit(KIND, payload={'trigger': trigger}, priority=-100, connection=conn)


def schedule_times(settings):
    return settings['times'] if 'times' in settings else [settings['time']]


def save_schedule(runtime, enabled, times, saved_at):
    with runtime.connect(write=True) as conn:
        settings = json.loads(conn.execute('SELECT value_json FROM scrape_settings WHERE key=?',
                                           (SCHEDULE,)).fetchone()[0])
        if settings.get('last_day') and 'completed_times' not in settings:
            settings['completed_times'] = schedule_times(settings)[:1]
        settings.update(enabled=enabled, times=times, time=times[0], saved_at=saved_at)
        conn.execute('UPDATE scrape_settings SET value_json=? WHERE key=?', (json.dumps(settings), SCHEDULE))
    return settings


def schedule_due(runtime, now=None):
    now = now or datetime.now(BROWSER_TIMEZONE)
    day = now.date().isoformat()

    def completed_times(settings):
        if settings.get('last_day') != day:
            return []
        # The old single-time scheduler recorded only the date.
        return settings.get('completed_times', schedule_times(settings)[:1])

    def due_time(settings):
        if not settings['enabled']:
            return None
        completed = completed_times(settings)
        for slot in schedule_times(settings):
            if slot in completed:
                continue
            hour, minute = map(int, slot.split(':'))
            target = now.replace(hour=hour, minute=minute, second=0, microsecond=0, fold=0)
            if now >= target and target.timestamp() >= settings.get('saved_at', 0):
                return slot
        return None

    if due_time(runtime.settings(SCHEDULE)) is None:
        return False
    with runtime.connect(write=True) as conn:
        settings = json.loads(conn.execute('SELECT value_json FROM scrape_settings WHERE key=?',
                                           (SCHEDULE,)).fetchone()[0])
        slot = due_time(settings)
        if slot is None or active_task(conn):
            return False
        submit(runtime, conn, 'scheduled')
        conn.execute("""UPDATE scrape_settings SET value_json=json_set(
            value_json, '$.last_day', ?, '$.completed_times', json(?)) WHERE key=?""",
                     (day, json.dumps([*completed_times(settings), slot]), SCHEDULE))
        return True


def list_url(number):
    return 'https://javdb.com/?' + urlencode({'page': number, 'vft': 6, 'vst': 2})


def base_code(code):
    return VERSION_SUFFIX.sub('', code.strip()).upper()


def valid_url(url, *, detail=False):
    parsed = urlsplit(url)
    return (parsed.scheme == 'https' and parsed.netloc in ('javdb.com', 'www.javdb.com')
            and (parsed.path.startswith('/v/') if detail else parsed.path == '/'))


def read_page(page, number):
    """Read a loaded listing. Ambiguous layouts fail rather than ending the run."""
    if not valid_url(page.url) or any(parse_qs(urlsplit(page.url).query).get(key) != [value]
                                       for key, value in {'vft': '6', 'vst': '2'}.items()):
        raise ValueError('JavDB 跳转到了其他页面')
    if parse_qs(urlsplit(page.url).query).get('page', ['1']) != [str(number)]:
        raise ValueError('JavDB 返回了不同的页码')
    parsed = page.evaluate("""() => {
      const lists = [...document.querySelectorAll('.movie-list')].filter(list =>
        list.querySelector('.video-title strong'));
      const weekly = /每[週周]推薦|每[週周]推荐|本[週周](?:推薦|推荐)|weekly/i;
      const eligible = lists.filter(list => {
        if (list.closest('[class*="weekly"], [id*="weekly"], .recommendations, .weekly-recommend')) return false;
        for (let node = list; node && node !== document.body; node = node.parentElement) {
          // Shared containers can have a recommendation heading above the main grid.
          if (node !== list && (node.querySelector('.toolbar') ||
              lists.some(other => other !== list && node.contains(other)))) break;
          const heading = node.previousElementSibling;
          if (heading?.matches('h1, h2, h3, h4, .title, .section-title')
              && weekly.test(heading.textContent.trim())) return false;
          if (weekly.test(node.querySelector(':scope > h2, :scope > h3, :scope > .title')?.textContent || '')) return false;
        }
        return true;
      });
      const navigation = [...document.querySelectorAll('.pagination, nav[aria-label="pagination"]')];
      const paginated = new Set();
      for (const nav of navigation) {
        for (let node = nav; node && node !== document.body; node = node.parentElement) {
          const candidates = eligible.filter(list => node.contains(list));
          if (!candidates.length) continue;
          if (candidates.length === 1) paginated.add(candidates[0]);
          break;
        }
      }
      const grids = eligible.filter(list => list.matches('.movie-list.h.cols-4.vcols-8'));
      const toolbarLists = grids.filter(list => list.previousElementSibling?.matches('.toolbar'));
      const main = toolbarLists.length === 1 ? toolbarLists : grids.length === 1 ? grids :
        eligible.length === 1 ? eligible : [...paginated];
      const cards = main.length === 1 ? [...main[0].querySelectorAll('.video-title strong')] : [];
      const entries = cards.map(code => {
        const item = code.closest('.item') || code.closest('a[href]');
        if (!item || code.closest('.movie-list') !== main[0]) return null;
        const title = item.querySelector('.video-title')?.cloneNode(true);
        title?.querySelector('strong')?.remove();
        const link = item.matches('a[href]') ? item : item.querySelector('a[href*="/v/"]');
        return {code: code.textContent.trim(), title: link?.getAttribute('title')?.trim() || title?.textContent.trim() || '',
          actors: [...item.querySelectorAll('a[href^="/actors/"]')].map(a => a.textContent.trim()).filter(Boolean),
          url: link?.href};
      }).filter(Boolean);
      const next = [...document.querySelectorAll('.pagination-next, a[rel="next"]')];
      const enabled = next.filter(el => !el.matches('[disabled], [aria-disabled="true"], .is-disabled') && el.href);
      const current = navigation.map(nav => nav.querySelector('.is-current, [aria-current="page"]')?.textContent.trim());
      return {lists: main.length, grids: lists.length, candidates: eligible.length, cards: cards.length, entries, next: enabled[0]?.href || null,
        ambiguousNext: next.some(el => !el.href && !el.matches('[disabled], [aria-disabled="true"], .is-disabled')),
        pagination: navigation.length, current};
    }""")
    if parsed['lists'] != 1 or not parsed['entries'] or any(
        not entry.get('code') or not valid_url(entry.get('url') or '', detail=True)
        for entry in parsed['entries']
    ):
        raise ValueError(f"无法识别 JavDB 主列表（第 {number} 页，含番号的列表 {parsed.get('grids', 0)}，候选列表 {parsed.get('candidates', 0)}，"
                         f"番号卡片 {parsed.get('cards', 0)}，分页区 {parsed['pagination']}）")
    next_url = parsed['next']
    if next_url:
        query = parse_qs(urlsplit(next_url).query)
        if not valid_url(next_url) or query.get('page') != [str(number + 1)] or any(
            query.get(key) != [value] for key, value in {'vft': '6', 'vst': '2'}.items()
        ):
            raise ValueError('JavDB 下一页链接与当前筛选不一致')
    elif not parsed['pagination'] or parsed['ambiguousNext'] or str(number) not in parsed['current']:
        raise ValueError('无法确认 JavDB 已到末页')
    return {'items': parsed['entries'], 'has_next': bool(next_url)}


def save_page(conn, task_id, number, result):
    added = 0
    history = bool(result['items'])
    for entry in result['items']:
        code = base_code(entry['code'])
        previous = conn.execute("""SELECT 1 FROM javdb_listing_items i JOIN scrape_tasks t ON t.id=i.task_id
            WHERE i.code=? AND t.kind=? AND t.status='DONE' AND t.id<>? LIMIT 1""", (code, KIND, task_id)).fetchone()
        if previous:
            continue
        history = False
        metadata = conn.execute("""SELECT actors_json, tags_json, metadata_json FROM javdb_listing_items
            WHERE code=? AND tags_json IS NOT NULL LIMIT 1""", (code,)).fetchone()
        actors, tags, full = tuple(metadata) if metadata else (json.dumps(entry['actors'], ensure_ascii=False), None, None)
        added += conn.execute("""INSERT OR IGNORE INTO javdb_listing_items(task_id,code,page,title,actors_json,url,tags_json,metadata_json)
            VALUES (?,?,?,?,?,?,?,?)""", (task_id, code, number, entry['title'], actors, entry['url'], tags, full)).rowcount
    return added, 'history' if history else None if result['has_next'] else 'last_page'


def read_detail(page, url):
    from core.scraper.video_scraper import browser_operation, parse_detail_page

    if not valid_url(page.url, detail=True) or urlsplit(page.url).path != urlsplit(url).path:
        raise ValueError('JavDB 跳转到了其他详情页')
    code = None
    for block in page.locator('.movie-panel-info .panel-block').all():
        label = re.split(r'[:：]', block.inner_text(), maxsplit=1)[0].strip()
        if label in ('番號', '番号'):
            code = block.locator('span.value').inner_text().strip()
            break
    if not code:
        raise ValueError('无法识别 JavDB 详情页')
    with browser_operation():
        data = parse_detail_page(page, code, strict=True)
    if not data['title_jp']:
        raise ValueError('JavDB 详情页缺少标题')
    return {'actors': list(filter(None, data['actors'].split(','))),
            'tags': list(filter(None, data['categories'].split(','))), 'metadata': data}


def local_codes(conn):
    return {base_code(row[0]) for row in conn.execute('SELECT DISTINCT code FROM videos WHERE deleted=0')}


def pending_detail(conn, source_id, failed=(), *, max_rowid=None):
    local = local_codes(conn)
    rows = conn.execute("""SELECT i.code, i.url FROM javdb_listing_items i JOIN scrape_tasks t ON t.id=i.task_id
        WHERE i.metadata_json IS NULL AND t.status IN (?, ?, ?, ?, ?)
        AND (? IS NULL OR i.task_id=?) AND (? IS NULL OR i.rowid<=?)
        ORDER BY i.task_id=? DESC, i.rowid""", (*TERMINAL, source_id or None, source_id, max_rowid, max_rowid, source_id))
    excluded = local.union(failed)
    return next((row for row in rows if row['code'] not in excluded), None)


def enqueue_details(runtime, conn, source_id, paused=False):
    existing = conn.execute("""SELECT 1 FROM scrape_tasks WHERE kind=? AND deleted=0
        AND cancel_requested=0 AND status IN (?, ?, ?, ?)
        AND json_extract(payload_json,'$.source_id')=?""", (DETAIL_KIND, *ACTIVE, source_id)).fetchone()
    if existing or not pending_detail(conn, source_id):
        return
    task_id = runtime.submit(DETAIL_KIND, payload={'source_id': source_id}, priority=-100,
                             connection=conn)
    if paused:
        conn.execute('UPDATE scrape_tasks SET paused=1 WHERE id=?', (task_id,))


def enqueue_legacy_details(runtime):
    """Split the old mixed queue once, preserving its durable continuation."""
    key = 'javdb_listing_split_backfill_v2'
    with runtime.connect(write=True) as conn:
        if conn.execute('SELECT 1 FROM scrape_settings WHERE key=?', (key,)).fetchone():
            return
        if active_task(conn):
            return
        cutoff = conn.execute('SELECT COALESCE(MAX(rowid),0) FROM javdb_listing_items').fetchone()[0]
        mixed = conn.execute("""SELECT * FROM scrape_tasks WHERE kind=? AND deleted=0
            AND cancel_requested=0 AND status IN (?, ?, ?, ?)""", (DETAIL_KIND, *ACTIVE)).fetchall()
        for task in mixed:
            payload = json.loads(task['payload_json'])
            source_id = payload.get('source_id')
            payload.update(source_id=None, max_rowid=cutoff)
            conn.execute('UPDATE scrape_tasks SET kind=?,payload_json=?,priority=-200 WHERE id=?',
                         (BACKFILL_KIND, json.dumps(payload), task['id']))
            conn.execute("""UPDATE dependency_commands SET kind=?,priority=-200
                WHERE task_id=? AND kind=? AND status IN ('PENDING','RUNNING')""",
                         (BACKFILL_KIND, task['id'], DETAIL_KIND))
            if source_id:
                enqueue_details(runtime, conn, source_id, task['paused'])
        if not active_detail(conn, BACKFILL_KIND) and pending_detail(conn, None, max_rowid=cutoff):
            runtime.submit(BACKFILL_KIND, payload={'max_rowid': cutoff}, priority=-200, connection=conn)
        conn.execute('INSERT INTO scrape_settings(key,value_json) VALUES (?,?)', (key, 'true'))


def save_detail(conn, code, result):
    conn.execute("""UPDATE javdb_listing_items SET actors_json=?, tags_json=?, metadata_json=? WHERE code=?""",
                 (json.dumps(result['actors'], ensure_ascii=False), json.dumps(result['tags'], ensure_ascii=False),
                  json.dumps(result['metadata'], ensure_ascii=False) if result.get('metadata') else None, code))


def local_versions(conn, codes):
    from dal.db_manager import _to_simplified

    versions = {}
    for row in conn.execute('SELECT * FROM videos WHERE deleted=0 ORDER BY id'):
        key = base_code(row['code'])
        if key not in codes:
            continue
        version = versions.setdefault(key, {}).setdefault(row['code'], {
            'code': row['code'], 'title_zh': row['title_zh'], 'title_jp': row['title_jp'], 'tags': set(), 'actors': set(), 'names': set(),
        })
        fields = ('title_jp', 'title_zh', 'release_date', 'duration', 'maker', 'publisher', 'series', 'score', 'cover_path')
        metadata = version.setdefault('metadata', {'code': row['code']})
        values = dict(row)
        for field in fields:
            metadata[field] = metadata.get(field) or values.get(field) or (0.0 if field == 'score' else '')
        version['title_zh'] = version['title_zh'] or row['title_zh']
        version['title_jp'] = version['title_jp'] or row['title_jp']
    for code, tag in conn.execute("""SELECT DISTINCT v.code,t.name FROM videos v
        JOIN video_tag_link l ON l.video_id=v.id JOIN tags t ON t.id=l.tag_id WHERE v.deleted=0"""):
        key = base_code(code)
        if key in versions:
            versions[key][code]['tags'].add(tag)
    for code, name, zh in conn.execute("""SELECT DISTINCT v.code,a.name,a.name_zh FROM videos v
        JOIN video_actor_link l ON l.video_id=v.id JOIN actors a ON a.id=l.actor_id WHERE v.deleted=0 AND a.is_ignored=0"""):
        key = base_code(code)
        if key in versions:
            versions[key][code]['actors'].add(_to_simplified(zh.strip()) if zh and zh.strip() else name)
            versions[key][code]['names'].update(n for n in (name, zh) if n)
    for group in versions.values():
        for item in group.values():
            tags = item['tags']
            normalized_tags = {t.replace('無碼', '无码').replace('原裝', '原装') for t in tags}
            item['subtitle'] = stored_subtitle(tags) or '未分类'
            item['uncensored'] = sorted(t for t in normalized_tags if any(marker in t for marker in ('无码破解', '无码流出', '原装无码'))) or (['仅番号带 U'] if item['code'].upper().endswith(('-U', '-UC')) else ['无无码标记'])
            item['actors'] = sorted(item['actors'])
            item['names'] = sorted(item['names'])
            item['tags'] = sorted(tags)
            item['metadata'].update(actors=','.join(item['actors']), categories=','.join(item['tags']))
    return versions


def _release_year(date):
    year = (date or '')[:4]
    return year if re.fullmatch(r'[0-9]{4}', year) else ''


def _prepare_rows(conn, task_id):
    if task_id is None:
        items = list(conn.execute("""SELECT i.* FROM javdb_listing_items i JOIN scrape_tasks t ON t.id=i.task_id
            WHERE i.rowid IN (SELECT MAX(rowid) FROM javdb_listing_items GROUP BY code)
            ORDER BY t.created_at DESC, i.rowid"""))
    else:
        items = list(conn.execute('SELECT * FROM javdb_listing_items WHERE task_id=? ORDER BY rowid', (task_id,)))
    local = local_versions(conn, {item['code'] for item in items}) if items else {}
    from dal.db_manager import _actor_name_key, _to_simplified

    translations = {}
    tag_names = {}
    if items:
        for name, zh in conn.execute("""SELECT name,name_zh FROM actors
            WHERE is_ignored=0 AND name_zh IS NOT NULL AND name_zh<>'' ORDER BY id"""):
            translated = _to_simplified(zh.strip())
            if translated:
                for alias in (name, zh):
                    translations.setdefault(_actor_name_key(alias), translated)
        for name, in conn.execute('SELECT name FROM tags ORDER BY id'):
            simplified = _to_simplified(name.strip())
            tag_names.setdefault(simplified, simplified)

    prepared = []
    for item in items:
        versions = list(local.get(item['code'], {}).values())
        if versions:
            originals = [name for v in versions for name in v['names']]
            names = sorted({name for v in versions for name in v['actors']})
            tags = sorted({tag for v in versions for tag in v['tags']})
        else:
            originals = json.loads(item['actors_json'])
            names = list(dict.fromkeys(translations.get(_actor_name_key(name), name) for name in originals))
            tags = json.loads(item['tags_json'] or '[]')
        original_tags = tags
        tags = list(dict.fromkeys(tag_names.get(_to_simplified(tag.strip()), tag) for tag in original_tags))
        title = next((v['title_zh'] for v in versions if v['title_zh']), None) or (
            next((v['title_jp'] for v in versions if v['title_jp']), None) or item['title']
        )
        metadata = versions[0]['metadata'] if versions else (json.loads(item['metadata_json']) if item['metadata_json'] else {})
        release_date = metadata.get('release_date') or ''
        series = metadata.get('series') or ''
        row = dict(code=item['code'], url=item['url'], page=item['page'], in_db=bool(versions), title=title,
                   actors=names, tags=tags, release_date=release_date, series=series,
                   metadata_pending=not versions and item['metadata_json'] is None, metadata=metadata or None,
                   versions=[{k: v for k, v in version.items() if k not in ('names', 'tags', 'title_zh', 'title_jp', 'metadata')}
                             for version in versions])
        prepared.append((row, item['title'], originals, original_tags))
    return prepared


def _filter_rows(prepared, filters, ignore=None):
    terms = {}
    for key in (*FILTER_COLUMNS, 'q'):
        values = filters.getlist(key) if hasattr(filters, 'getlist') else [filters.get(key, '')]
        terms[key] = set() if key == ignore else {value.strip().casefold() for value in values if value.strip()}
    terms['in_db'].intersection_update(('yes', 'no'))
    excluded = {key for key in terms if filters.get('exclude_' + key) == '1'}
    exact_columns = {key for key in FILTER_COLUMNS if filters.get('exact_' + key) == '1'}

    def matches(key, values):
        if not terms[key]:
            return True
        normalized = {value.casefold() for value in values}
        if key in exact_columns or key in ('code_prefix', 'in_db', 'subtitle', 'uncensored', 'release_date'):
            found = not terms[key].isdisjoint(normalized)
        else:
            found = any(term in value for term in terms[key] for value in normalized)
        return found != (key in excluded)

    paired = terms['subtitle'] and terms['uncensored'] and not excluded.intersection(('subtitle', 'uncensored'))
    output = []
    for row, original_title, originals, original_tags in prepared:
        versions = row['versions']
        if not matches('code_prefix', [row['code'].split('-', 1)[0]]):
            continue
        if not matches('in_db', ['yes' if versions else 'no']):
            continue
        if terms['subtitle'] and not matches('subtitle', [v['subtitle'] for v in versions]):
            continue
        if terms['uncensored'] and not matches('uncensored', [tag for v in versions for tag in v['uncensored']]):
            continue
        if paired and not any(matches('subtitle', [v['subtitle']]) and matches('uncensored', v['uncensored']) for v in versions):
            continue
        if terms['actor'] and not matches('actor', row['actors'] + originals):
            continue
        if terms['tag'] and not matches('tag', row['tags'] + original_tags):
            continue
        if not (matches('q', [row['code'], row['title'], original_title]) and matches('code', [row['code']])
                and matches('title', [row['title'], original_title]) and matches('series', [row['series']])):
            continue
        if terms['release_date'] and not matches('release_date', [_release_year(row['release_date'])]):
            continue
        # Subtitle and uncensored selections must match the same local version.
        if ignore == 'subtitle' and terms['uncensored'] and 'uncensored' not in excluded:
            row = dict(row, versions=[v for v in versions if matches('uncensored', v['uncensored'])])
        elif ignore == 'uncensored' and terms['subtitle'] and 'subtitle' not in excluded:
            row = dict(row, versions=[v for v in versions if matches('subtitle', [v['subtitle']])])
        output.append(row)
    if not ignore and filters.get('sort') == 'release_date':
        dated = [item for item in output if item['release_date']]
        undated = [item for item in output if not item['release_date']]
        dated.sort(key=lambda item: item['release_date'], reverse=filters.get('order') != 'asc')
        output = dated + undated
    return output


def _filter_values(item, key):
    if key == 'in_db':
        return {'yes' if item['in_db'] else 'no'}
    if key == 'subtitle':
        return {v['subtitle'] for v in item['versions']}
    if key == 'uncensored':
        return {tag for v in item['versions'] for tag in v['uncensored']}
    if key in ('actor', 'tag'):
        return set(item['actors' if key == 'actor' else 'tags'])
    if key == 'code_prefix':
        return {item['code'].split('-', 1)[0]}
    if key == 'release_date':
        year = _release_year(item['release_date'])
        return {year} if year else set()
    return {item[key]} if item[key] else set()


def results(conn, task_id, filters):
    return _filter_rows(_prepare_rows(conn, task_id), filters)


class ListingCache:
    """Keep the latest listing scope and its recent filter counts in the web process."""
    def __init__(self):
        self.lock = Lock()
        self.scope = None
        self.counts = {}

    def query(self, conn, task_id, filters):
        key = filters.get('filter_options')
        if key is not None and key not in FILTER_COLUMNS:
            raise ValueError('未知的筛选列')
        with self.lock:
            revision = conn.execute("SELECT value_json FROM scrape_settings WHERE key='listing_revision'").fetchone()
            path = conn.execute('PRAGMA database_list').fetchone()[2]
            scope = (path, task_id, revision[0] if revision else None)
            if self.scope != scope or not revision or not path:
                self.rows = _prepare_rows(conn, task_id)
                self.scope = scope
                self.counts.clear()
            if key is None:
                return _filter_rows(self.rows, filters)
            ignored = {key, 'exact_' + key, 'exclude_' + key, 'sort', 'order', 'offset', 'limit'}
            signature = tuple(sorted((k, v) for k, v in filters.items(multi=True) if k not in ignored))
            if signature not in self.counts:
                counts = Counter()
                for item in _filter_rows(self.rows, filters, ignore=key):
                    counts.update(_filter_values(item, key))
                if len(self.counts) >= 32:
                    self.counts.clear()
                self.counts[signature] = dict(options=sorted(counts, key=str.casefold), counts=counts)
            return self.counts[signature]
