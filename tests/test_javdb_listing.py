import json
import sqlite3
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from core.browser_queue import BROWSER_TIMEZONE, RuntimeStore
from core.browser_consumer import BrowserConsumer
from core.event_consumer import Consumer
from core.javdb_listing import BACKFILL_KIND, DETAIL_KIND, KIND, SCHEDULE, list_url, read_page, save_page, schedule_due
from tests.test_add_video_api import _init_full_schema
from web.backend.app import app


def entry(code):
    return {'code': code, 'title': 'JavDB ' + code, 'actors': [], 'url': 'https://javdb.com/v/' + code}


def test_read_page_distinguishes_last_page_from_parse_failure():
    page = MagicMock(url=list_url(1))
    parsed = {'lists': 1, 'entries': [entry('ABC-001')], 'next': list_url(2),
              'pagination': 1, 'current': ['1'], 'ambiguousNext': False}
    page.evaluate.return_value = parsed
    assert read_page(page, 1)['has_next']
    parsed['next'] = None
    assert not read_page(page, 1)['has_next']
    parsed['pagination'] = 0
    with pytest.raises(ValueError, match='无法确认'):
        read_page(page, 1)
    page.url = 'https://javdb.com/login'
    with pytest.raises(ValueError, match='跳转'):
        read_page(page, 1)


def test_collection_stops_only_when_whole_page_is_in_successful_history(tmp_path):
    runtime = RuntimeStore(tmp_path / 'whole-page.db')
    with runtime.connect(write=True) as conn:
        runtime.submit(KIND, task_id='old', connection=conn)
        save_page(conn, 'old', 1, {'items': [entry('OLD-001'), entry('OLD-002')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE',deleted=1 WHERE id='old'")
        runtime.submit(KIND, task_id='failed', connection=conn)
        save_page(conn, 'failed', 1, {'items': [entry('FAILED-001')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='FAILED' WHERE id='failed'")
        runtime.submit(KIND, task_id='new', connection=conn)
        mixed = [entry(code) for code in ('OLD-001', 'NEW-001', 'OLD-002', 'NEW-002', 'NEW-002')]
        assert save_page(conn, 'new', 1, {'items': mixed, 'has_next': True}) == (2, None)
        assert save_page(conn, 'new', 1, {'items': mixed, 'has_next': True}) == (0, None)
        assert save_page(conn, 'new', 2, {'items': [entry('NEW-001')], 'has_next': True}) == (0, None)
        assert save_page(conn, 'new', 3, {'items': [entry('OLD-001-C'), entry('OLD-002')], 'has_next': True}) == (0, 'history')
        assert save_page(conn, 'new', 4, {
            'items': [entry('OLD-001'), entry('FAILED-001')], 'has_next': True,
        }) == (1, None)
        assert save_page(conn, 'new', 5, {
            'items': [entry('OLD-001'), entry('NEW-003')], 'has_next': False,
        }) == (1, 'last_page')
        assert [row[0] for row in conn.execute(
            "SELECT code FROM javdb_listing_items WHERE task_id='new' ORDER BY rowid"
        )] == ['NEW-001', 'NEW-002', 'FAILED-001', 'NEW-003']


def test_localized_names_apply_to_history_filters_and_local_refresh(tmp_path):
    path = tmp_path / 'listing-names.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
        conn.executescript("""
            INSERT INTO actors(name,name_zh) VALUES
                ('羽生アリサ','羽生亞梨沙'), ('櫻美雪','櫻美雪'), ('原名のみ','');
            INSERT INTO tags(name) VALUES ('单体作品'), ('已婚妇女');
        """)
    runtime = RuntimeStore(path)
    with runtime.connect(write=True) as conn:
        runtime.submit(KIND, task_id='names', connection=conn)
        save_page(conn, 'names', 1, {'items': [entry('TEST-001')], 'has_next': False})
        conn.execute("""UPDATE javdb_listing_items SET actors_json=?,tags_json=?""", (
            json.dumps(['羽生アリサ', '羽生亞梨沙', '樱美雪', '原名のみ', '未知の女優']),
            json.dumps(['單體作品', '单体作品', '已婚婦女', '未登録タグ']),
        ))
    client = app.test_client()
    with patch('web.backend.admin_api.store', return_value=runtime):
        for endpoint in ('/api/tasks/names', '/api/tasks/javdb-listing/results'):
            row = client.get(endpoint).get_json()['items'][0]
            assert row['actors'] == ['羽生亚梨沙', '樱美雪', '原名のみ', '未知の女優']
            assert row['tags'] == ['单体作品', '已婚妇女', '未登録タグ']
            assert set(client.get(endpoint, query_string={'filter_options': 'tag'}).get_json()['options']) == set(row['tags'])
            for filters in (
                {'actor': '羽生亚梨沙', 'exact_actor': '1'},
                {'actor': '羽生アリサ'},
                {'tag': '单体作品', 'exact_tag': '1'},
                {'tag': '單體作品'},
            ):
                assert client.get(endpoint, query_string=filters).get_json()['result_total'] == 1
            assert client.get(endpoint, query_string={
                'tag': '单体作品', 'exact_tag': '1', 'exclude_tag': '1',
            }).get_json()['result_total'] == 0
        with runtime.connect(write=True) as conn:
            conn.execute("UPDATE actors SET name_zh='羽生新译名' WHERE name='羽生アリサ'")
        assert client.get('/api/tasks/names').get_json()['items'][0]['actors'][0] == '羽生新译名'


def test_listing_filters_by_code_prefix(tmp_path):
    path = tmp_path / 'listing-prefixes.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    runtime = RuntimeStore(path)
    codes = ['ABC-001', 'ABC-002', 'ABCD-001', 'XYZ-001', 'NOHYPHEN']
    with runtime.connect(write=True) as conn:
        runtime.submit(KIND, task_id='prefixes', connection=conn)
        save_page(conn, 'prefixes', 1, {'items': [entry(code) for code in codes], 'has_next': False})

    client = app.test_client()
    selected = [('code_prefix', 'abc'), ('code_prefix', 'XYZ')]
    with patch('web.backend.admin_api.store', return_value=runtime):
        for endpoint in ('/api/tasks/prefixes', '/api/tasks/javdb-listing/results'):
            assert client.get(endpoint, query_string={'filter_options': 'code_prefix'}).get_json() == {
                'options': ['ABC', 'ABCD', 'NOHYPHEN', 'XYZ'],
                'counts': {'ABC':2, 'ABCD':1, 'NOHYPHEN':1, 'XYZ':1},
            }
            matched = client.get(endpoint, query_string=selected).get_json()
            assert [row['code'] for row in matched['items']] == ['ABC-001', 'ABC-002', 'XYZ-001']
            inverted = client.get(endpoint, query_string=selected + [('exclude_code_prefix', '1')]).get_json()
            assert [row['code'] for row in inverted['items']] == ['ABCD-001', 'NOHYPHEN']


def test_collection_checkpoints_history_and_local_refresh(tmp_path):
    path = tmp_path / 'listing.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
        conn.executescript("""
            INSERT INTO videos(id,code,original_file_path,title_zh) VALUES
                (1,'ABC-001-C','one.mp4','本地标题'), (2,'ABC-001-UC','two.mp4','其他版本');
            INSERT INTO tags(id,name) VALUES (1,'硬字幕'), (2,'外挂 OCR 字幕'), (3,'LTX 无码破解');
            INSERT INTO video_tag_link VALUES (1,1), (2,2), (2,3);
            INSERT INTO actors(id,name,name_zh) VALUES (1,'演员原名','演员译名');
            INSERT INTO video_actor_link VALUES (1,1);
        """)
    store = RuntimeStore(path)
    with store.connect(write=True) as conn:
        for task_id, code, status in [('done','ABC-003','DONE'), ('failed','ABC-002','FAILED')]:
            store.submit(KIND, task_id=task_id, connection=conn)
            save_page(conn, task_id, 1, {'items': [entry(code)], 'has_next': False})
            conn.execute('UPDATE scrape_tasks SET status=? WHERE id=?', (status, task_id))
    browser = MagicMock()
    browser.session_status.return_value = (True, True)
    browser.collect_listing_page.side_effect = [
        {'items': [entry('ABC-001'), entry('ABC-001'), entry('ABC-002')], 'has_next': True},
        {'items': [entry('ABC-004'), entry('ABC-003'), entry('ABC-004')], 'has_next': True},
        {'items': [entry('ABC-003')], 'has_next': True},
    ]
    browser.collect_listing_detail.return_value = {'actors': ['演员原名', '未知演员'], 'tags': ['类别 A', '类别 B'], 'metadata': {'title_jp': '完整标题'}}
    service = BrowserConsumer(store, browser)
    client = app.test_client()
    with patch('web.backend.admin_api.store', return_value=store), patch('web.backend.admin_api.ensure_worker'), \
         patch.object(store, 'reserve_browser_access', return_value=None):
        task = client.post('/api/tasks/javdb-listing').get_json()['id']
        url = '/api/tasks/' + task
        consumer = Consumer(store)
        assert consumer.tick()
        assert service.tick()
        assert consumer.tick()
        assert client.get(url).get_json()['collected'] == 2
        assert client.post(url + '/pause').status_code == 200
        assert not consumer.tick()
        assert client.post(url + '/resume').status_code == 200
        consumer.pool.shutdown()
        consumer = Consumer(store)
        assert consumer.tick()
        assert service.tick()
        assert consumer.tick()
        assert not service.tick()
        assert consumer.tick()
        assert store.get(task)['status'] == 'WAITING'
        assert service.tick()
        assert consumer.tick()
        assert consumer.tick()
        assert store.get(task)['status'] == 'DONE'
        browser.collect_listing_detail.assert_not_called()
        consumer.next_listing_schedule_check = 0
        for _ in range(40):
            consumer.tick()
            service.tick()
            detail = client.get('/api/tasks').get_json()['detail']
            if detail['status'] == 'DONE' and client.get('/api/tasks').get_json()['backfill']['status'] == 'DONE':
                break
        consumer.pool.shutdown()
        assert [call.args for call in browser.collect_listing_page.call_args_list] == [(1,), (2,), (3,)]
        result = client.get(url).get_json()
        assert (result['status'], result['pages'], result['stop_reason']) == ('DONE', 3, 'history')
        assert [r['code'] for r in result['items']] == ['ABC-001', 'ABC-002', 'ABC-004']
        assert result['items'][0]['title'] == '本地标题'
        assert not result['items'][0]['metadata_pending']
        assert result['items'][0]['metadata']['title_zh'] == '本地标题'
        assert result['items'][0]['actors'] == ['演员译名']
        assert set(result['items'][0]['tags']) == {'硬字幕', '外挂 OCR 字幕', 'LTX 无码破解'}
        assert result['items'][1]['actors'] == ['演员译名', '未知演员']
        assert result['items'][1]['tags'] == ['类别 A', '类别 B']
        assert [call.args[0].split('/')[-1] for call in browser.collect_listing_detail.call_args_list] == [
            'ABC-002', 'ABC-004', 'ABC-003',
        ]
        assert client.get(url, query_string={'actor': '演员原名', 'in_db': 'yes'}).get_json()['result_total'] == 1
        assert client.get(url, query_string={'subtitle': '硬字幕', 'uncensored': 'LTX 无码破解'}).get_json()['result_total'] == 0
        assert client.get(url, query_string={'subtitle': '外挂 OCR 字幕', 'uncensored': 'LTX 无码破解'}).get_json()['result_total'] == 1
        subtitles = client.get(url, query_string={'filter_options':'subtitle', 'uncensored':'LTX 无码破解'})
        assert subtitles.get_json()['counts'] == {'外挂 OCR 字幕': 1}
        uncensored = client.get(url, query_string={'filter_options':'uncensored', 'subtitle':'硬字幕'})
        assert 'LTX 无码破解' not in uncensored.get_json()['counts']
        results_url = '/api/tasks/javdb-listing/results'
        selected_codes = [('code', 'ABC-001'), ('code', 'ABC-004'), ('exact_code', '1')]
        for endpoint in (url, results_url):
            assert client.get(endpoint, query_string={'filter_options': 'actor'}).get_json()['options'] == ['未知演员', '演员译名']
            assert [r['code'] for r in client.get(endpoint, query_string=selected_codes).get_json()['items']] == [
                'ABC-001', 'ABC-004',
            ]
        inverted = client.get(url, query_string=selected_codes + [
            ('exclude_code', '1'), ('tag', '类别 A'), ('tag', '其他标签'), ('exact_tag', '1'),
        ]).get_json()
        assert [r['code'] for r in inverted['items']] == ['ABC-002']
        assert client.get(url, query_string=[
            ('subtitle', '硬字幕'), ('subtitle', '无字幕'), ('uncensored', 'LTX 无码破解'),
        ]).get_json()['result_total'] == 0
        assert client.get(url, query_string=[
            ('subtitle', '硬字幕'), ('subtitle', '外挂 OCR 字幕'), ('uncensored', 'LTX 无码破解'),
        ]).get_json()['result_total'] == 1
        with store.connect(write=True) as conn:
            conn.execute("UPDATE videos SET title_zh='更新标题' WHERE id=1")
        assert client.get(url, query_string={'q': '更新'}).get_json()['result_total'] == 1
        assert browser.collect_listing_page.call_count == 3
        assert client.get('/api/tasks/javdb-listing/results', query_string={
            'tag': '类别 A', 'exclude_tag': '1', 'actor': '演员原名',
        }).get_json()['result_total'] == 1
        assert client.delete(url, json={'keep_data': True}).status_code == 200
        assert client.get(url).status_code == 404
        assert client.get('/api/tasks/javdb-listing/results').get_json()['result_total'] == 4
        assert client.delete('/api/tasks/done', json={'keep_data': False}).status_code == 200
        assert client.get('/api/tasks/javdb-listing/results').get_json()['result_total'] == 3
        with store.connect(write=True) as conn:
            store.submit(KIND, task_id='next', connection=conn)
            assert save_page(conn, 'next', 1, {'items': [entry('ABC-001')], 'has_next': True}) == (0, 'history')


def test_listing_schedule(tmp_path):
    store = RuntimeStore(tmp_path / 'schedule.db')
    client = app.test_client()
    url = '/api/tasks/javdb-listing/schedule'
    now = datetime(2026, 11, 13, 8, 15, tzinfo=BROWSER_TIMEZONE)
    with patch('web.backend.admin_api.store', return_value=store), patch('web.backend.admin_api.ensure_worker'), \
         patch('web.backend.admin_api.time.time', return_value=now.replace(hour=7).timestamp()):
        assert client.get(url).get_json()['enabled'] is False
        assert client.post(url, json={'enabled': True, 'time': '25:00'}).status_code == 400
        assert client.post(url, json={'enabled': True, 'time': '08:15'}).status_code == 200
    assert not schedule_due(store, now.replace(minute=14))
    assert schedule_due(store, now)
    with patch('web.backend.admin_api.store', return_value=store):
        result = client.get('/api/tasks').get_json()
        assert result['latest']['trigger'] == 'scheduled'
        assert client.delete('/api/tasks/' + result['active_id'], json={'keep_data': False}).status_code == 409
    store.cancel_task(result['active_id'])
    assert not schedule_due(store, now.replace(minute=16))
    assert schedule_due(store, now.replace(day=14))
    assert store.settings(SCHEDULE)['last_day'] == '2026-11-14'


def test_listing_schedule_runs_each_daily_time(tmp_path):
    store = RuntimeStore(tmp_path / 'schedule.db')
    client = app.test_client()
    url = '/api/tasks/javdb-listing/schedule'
    now = datetime(2026, 11, 13, 8, 15, tzinfo=BROWSER_TIMEZONE)
    # The old scheduler already ran at 07:15, recorded without a per-time marker.
    store.set_settings(SCHEDULE, {'enabled': True, 'time': '07:15', 'last_day': now.date().isoformat()})
    with patch('web.backend.admin_api.store', return_value=store), patch('web.backend.admin_api.ensure_worker'), \
         patch('web.backend.admin_api.time.time', return_value=now.replace(hour=7).timestamp()):
        assert client.get(url).get_json()['times'] == ['07:15']
        for invalid in (None, [], '08:15', ['08:15', '08:15'], ['08:15', '24:00'], ['08:15', 930]):
            assert client.post(url, json={'enabled': True, 'times': invalid}).status_code == 400
        response = client.post(url, json={'enabled': True, 'times': ['12:15', '07:15', '08:15', '06:15']})
        assert response.status_code == 200
        assert response.get_json()['times'] == ['06:15', '07:15', '08:15', '12:15']
        assert client.get(url).get_json() == response.get_json()

    assert not schedule_due(store, now.replace(minute=14))
    assert schedule_due(store, now)
    noon = now.replace(hour=12)
    assert not schedule_due(store, noon)
    with store.connect(write=True) as conn:
        assert conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE kind=?", (KIND,)).rowcount == 1
    assert schedule_due(store, noon)
    with store.connect(write=True) as conn:
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE kind=?", (KIND,))
    assert not schedule_due(store, noon)
    assert store.settings(SCHEDULE)['completed_times'] == ['07:15', '08:15', '12:15']
    assert schedule_due(store, now.replace(day=14, hour=6))
    assert store.settings(SCHEDULE)['completed_times'] == ['06:15']


def test_schedule_takes_next_quota_slot_and_backfill_resumes_after_other_work(tmp_path):
    path = tmp_path / 'listing-priority.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    store = RuntimeStore(path)
    browser = MagicMock()
    browser.session_status.return_value = (True, True)
    browser.collect_listing_page.side_effect = [
        {'items': [entry('NEW-002'), entry('NEW-002')], 'has_next': True},
        {'items': [entry('OLD-001')], 'has_next': True},
    ]
    browser.collect_listing_detail.return_value = {'actors': ['女优'], 'tags': ['类型'], 'metadata': {'title_jp': '完整标题'}}
    browser.actor.return_value = {}
    consumer = Consumer(store)
    service = BrowserConsumer(store, browser)
    now = datetime(2026, 11, 15, 22, 58, tzinfo=BROWSER_TIMEZONE)
    hour = now.replace(minute=0).timestamp()

    with patch('time.time', return_value=now.timestamp()) as clock:
        with store.connect(write=True) as conn:
            store.submit(KIND, task_id='legacy', connection=conn)
            save_page(conn, 'legacy', 1, {'items': [entry('OLD-001')], 'has_next': False})
            conn.execute("INSERT INTO browser_quota VALUES (?,?)", (hour, json.dumps({'limits': [1, *([10] * 21), 1, 10]})))
            conn.execute("INSERT INTO browser_access(accessed_at,kind) VALUES (?,?)", (hour + 1, 'video'))
        task = store.claim_workflow('legacy')
        legacy_command = store.dispatch(task, '2:detail', 'browser', DETAIL_KIND,
                                        {'url': entry('OLD-001')['url'], 'code': 'OLD-001'},
                                        {'phase': 'detail', 'pages': 1, 'collected': 1,
                                         'stop_reason': 'last_page', 'current_code': 'OLD-001'})
        consumer.tick()
        assert store.get('legacy')['status'] == 'DONE'
        assert store.command(legacy_command)['status'] == 'CANCELLED'
        with store.connect() as conn:
            queued = conn.execute('SELECT id,status FROM scrape_tasks WHERE kind=?', (DETAIL_KIND,)).fetchone()
        assert queued['status'] == 'WAITING'
        assert not service.tick()

        store.set_settings(SCHEDULE, {'enabled': True, 'time': '22:58'})
        assert schedule_due(store, now)
        clock.return_value = hour + 3600
        assert not service.tick()  # Listing workflow exists before its first request is dispatched.
        assert consumer.tick()
        assert service.tick()
        browser.collect_listing_page.assert_called_once_with(1)
        browser.collect_listing_detail.assert_not_called()
        clock.return_value += 110
        assert not service.tick()  # First page result awaits Consumer acknowledgement.
        assert consumer.tick()
        assert consumer.tick()
        assert service.tick()
        assert consumer.tick()
        assert consumer.tick()
        assert browser.collect_listing_page.call_count == 2

        actor_id = store.submit('actor', '演员')
        assert consumer.tick()
        clock.return_value += 110
        assert service.tick()
        browser.actor.assert_called_once_with('演员')
        browser.collect_listing_detail.assert_not_called()
        assert consumer.tick()
        assert store.get(actor_id)['status'] == 'DONE'

        for _ in range(20):
            clock.return_value += 110
            service.tick()
            consumer.tick()
            with store.connect() as conn:
                if not conn.execute("SELECT 1 FROM scrape_tasks WHERE kind IN (?,?) AND status<>'DONE'", (DETAIL_KIND, BACKFILL_KIND)).fetchone():
                    break
        consumer.pool.shutdown()
        assert store.get(queued['id'])['status'] == 'DONE'
        assert [call.args for call in browser.collect_listing_detail.call_args_list] == [
            (entry('OLD-001')['url'],), (entry('NEW-002')['url'],),
        ]
        with store.connect() as conn:
            assert conn.execute('SELECT COUNT(*) FROM scrape_tasks WHERE kind=?', (DETAIL_KIND,)).fetchone()[0] == 2


def test_legacy_metadata_backfill_is_durable_and_reuses_local_videos(tmp_path):
    from core.javdb_listing import enqueue_legacy_details, pending_detail, save_detail, results

    path = tmp_path / 'legacy.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
        conn.execute("INSERT INTO videos(code,original_file_path) VALUES ('OLD-001-C','local.mp4')")
        conn.execute('''CREATE TABLE javdb_listing_items (
            task_id TEXT NOT NULL, code TEXT NOT NULL, page INTEGER NOT NULL,
            title TEXT NOT NULL, actors_json TEXT NOT NULL, url TEXT NOT NULL,
            tags_json TEXT, PRIMARY KEY(task_id,code))''')
    runtime = RuntimeStore(path)
    with runtime.connect(write=True) as conn:
        runtime.submit(KIND, task_id='old', connection=conn)
        save_page(conn, 'old', 1, {'items': [entry('OLD-001'), entry('OLD-002')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id='old'")
        save_detail(conn, 'OLD-001', {'actors': ['旧演员'], 'tags': ['旧标签']})
    enqueue_legacy_details(runtime)
    enqueue_legacy_details(RuntimeStore(path))
    with runtime.connect(write=True) as conn:
        assert conn.execute('SELECT COUNT(*) FROM scrape_tasks WHERE kind=?', (BACKFILL_KIND,)).fetchone()[0] == 1
        assert pending_detail(conn, '')['code'] == 'OLD-002'
        local = results(conn, 'old', {})[0]
        assert not local['metadata_pending']
        assert local['metadata']['code'] == 'OLD-001-C'
        assert local['metadata']['cover_path'] == ''
        assert json.loads(conn.execute('SELECT tags_json FROM javdb_listing_items').fetchone()[0]) == ['旧标签']
        full = dict(code='OLD-001', title_jp='完整标题', release_date='2026-01-01', duration='120',
                    maker='片商', publisher='发行商', series='系列', score=4.5,
                    categories='标签', actors='演员', cover_url='https://example.com/cover.jpg', cover_path='')
        save_detail(conn, 'OLD-002', {'actors': ['演员'], 'tags': ['标签'], 'metadata': full})
        assert pending_detail(conn, '') is None
        assert results(conn, 'old', {})[1]['metadata'] == full
        assert not results(conn, 'old', {})[0]['metadata_pending']


def test_detail_uses_shared_parser_and_rejects_partial_results():
    from core.javdb_listing import read_detail

    page = MagicMock()
    page.url = 'https://javdb.com/v/test'
    block = MagicMock()
    block.inner_text.return_value = '番号: TEST-001'
    block.locator.return_value.inner_text.return_value = 'TEST-001'
    page.locator.return_value.all.return_value = [block]
    full = dict(title_jp='标题', actors='演员一,演员二', categories='标签一,标签二', score=4.5)
    with patch('core.scraper.video_scraper.parse_detail_page', return_value=full) as parser:
        result = read_detail(page, page.url)
        parser.assert_called_once_with(page, 'TEST-001', strict=True)
        assert result == {'actors': ['演员一', '演员二'], 'tags': ['标签一', '标签二'], 'metadata': full}
    with patch('core.scraper.video_scraper.parse_detail_page', side_effect=ValueError('解析失败')):
        with pytest.raises(ValueError, match='解析失败'):
            read_detail(page, page.url)


def test_strict_detail_parser_does_not_return_partial_metadata():
    from core.scraper.video_scraper import parse_detail_page

    page = MagicMock()
    page.locator.side_effect = ValueError('页面损坏')
    with pytest.raises(ValueError, match='页面损坏'):
        parse_detail_page(page, 'TEST-001', strict=True)


def test_queued_detail_skips_network_if_video_has_been_imported(tmp_path):
    path = tmp_path / 'imported.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    store = RuntimeStore(path)
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='listing', connection=conn)
        save_page(conn, 'listing', 1, {'items': [entry('NEW-001')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id='listing'")
        task_id = store.submit(DETAIL_KIND, connection=conn)
    task = store.claim_workflow('test')
    command = store.dispatch(task, 'detail', 'browser', DETAIL_KIND,
                             {'code': 'NEW-001', 'url': entry('NEW-001')['url']}, {})
    with store.connect(write=True) as conn:
        conn.execute("INSERT INTO videos(code,original_file_path) VALUES ('NEW-001-C','local.mp4')")
    browser = MagicMock()
    browser.session_status.return_value = (True, True)
    service = BrowserConsumer(store, browser)
    with patch.object(store, 'reserve_browser_access') as reserve:
        assert service.tick()
        reserve.assert_not_called()
    browser.collect_listing_detail.assert_not_called()
    assert store.command(command)['status'] == 'DONE'


def test_scraping_precedes_listing_and_detail_in_both_queues(tmp_path):
    store = RuntimeStore(tmp_path / 'order.db')
    ids = {}
    for kind, priority in ((BACKFILL_KIND, 99999), (DETAIL_KIND, 9999), (KIND, 9999), ('video', -1000)):
        ids[kind] = store.submit(kind, priority=priority)
    for kind in ('video', KIND, DETAIL_KIND, BACKFILL_KIND):
        task = store.claim_workflow('test')
        assert task['id'] == ids[kind]
        store.dispatch(task, 'request', 'browser', kind, {}, {})
    for kind in ('video', KIND, DETAIL_KIND, BACKFILL_KIND):
        command = store.claim_command('browser', 'test', kinds=('video', KIND, DETAIL_KIND, BACKFILL_KIND))
        assert command['kind'] == kind
        store.publish(command, 'DONE', {})
        # Allow the next type to run after the result is acknowledged.
        with store.connect(write=True) as conn:
            conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id=?", (command['task_id'],))


@pytest.mark.parametrize('current_kind,next_kind,interrupt', [
    (BACKFILL_KIND, DETAIL_KIND, True), (DETAIL_KIND, BACKFILL_KIND, False),
    (KIND, 'video', True), (DETAIL_KIND, 'video', True),
    (DETAIL_KIND, KIND, True), ('video', KIND, False), (KIND, DETAIL_KIND, False),
])
def test_browser_yields_according_to_task_type(tmp_path, current_kind, next_kind, interrupt):
    from core.scraper.video_scraper import ScrapeInterrupted

    store = RuntimeStore(tmp_path / 'preempt.db')
    commands = []
    for kind in (current_kind, next_kind):
        store.submit(kind)
        task = store.claim_workflow('test')
        command_id = store.dispatch(task, 'request', 'browser', kind, {}, {})
        commands.append(store.command(command_id))
    with store.connect(write=True) as conn:
        conn.execute("UPDATE dependency_commands SET status='RUNNING' WHERE id=?", (commands[0]['id'],))
    service = BrowserConsumer(store, MagicMock())
    service.current = commands[0]
    if interrupt:
        with pytest.raises(ScrapeInterrupted):
            service.checkpoint()
    else:
        service.checkpoint()


def test_listing_without_browser_request_does_not_block_scraping(tmp_path):
    store = RuntimeStore(tmp_path / 'pending-listing.db')
    store.submit('video')
    task = store.claim_workflow('test')
    command_id = store.dispatch(task, 'request', 'browser', 'video', {}, {})
    store.submit(KIND)
    command = store.claim_command('browser', 'test', kinds=('video', KIND, DETAIL_KIND, BACKFILL_KIND))
    assert command['id'] == command_id


def test_split_migration_preserves_continuation_and_limits_each_scope(tmp_path):
    from core.javdb_listing import enqueue_details, enqueue_legacy_details, pending_detail, save_detail

    path = tmp_path / 'split.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    store = RuntimeStore(path)
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='old', connection=conn)
        save_page(conn, 'old', 1, {'items': [entry('OLD-001')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id='old'")
        mixed_id = store.submit(DETAIL_KIND, payload={'source_id': 'old'}, connection=conn)
    mixed = store.claim_workflow('test')
    command_id = store.dispatch(mixed, 'request', 'browser', DETAIL_KIND,
                                {'code': 'OLD-001', 'url': entry('OLD-001')['url']},
                                {'phase': 'detail', 'completed': 7, 'current_code': 'OLD-001'})
    enqueue_legacy_details(store)
    enqueue_legacy_details(store)
    migrated = store.get(mixed_id)
    assert migrated['kind'] == BACKFILL_KIND
    assert json.loads(migrated['checkpoint_json'])['completed'] == 7
    assert store.command(command_id)['kind'] == BACKFILL_KIND
    assert store.command(command_id)['id'] == command_id
    cutoff = json.loads(migrated['payload_json'])['max_rowid']
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='new', connection=conn)
        save_page(conn, 'new', 1, {'items': [entry('NEW-001')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id='new'")
        enqueue_details(store, conn, 'new')
        assert pending_detail(conn, 'new')['code'] == 'NEW-001'
        assert pending_detail(conn, None, max_rowid=cutoff)['code'] == 'OLD-001'
        save_detail(conn, 'OLD-001', {'actors': [], 'tags': [], 'metadata': {'title_jp': '完整'}})
        assert pending_detail(conn, None, max_rowid=cutoff) is None
        assert pending_detail(conn, 'new')['code'] == 'NEW-001'
        assert conn.execute('SELECT COUNT(*) FROM scrape_tasks WHERE kind=?', (BACKFILL_KIND,)).fetchone()[0] == 1
    store.cancel_task(mixed_id)
    with store.connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM scrape_tasks WHERE kind=? AND status='PENDING'", (DETAIL_KIND,)).fetchone()[0] == 2

    assert store.retry_task(mixed_id) == mixed_id
    retried = store.get(mixed_id)
    assert retried['kind'] == BACKFILL_KIND
    assert json.loads(retried['payload_json'])['max_rowid'] == cutoff
    with patch('web.backend.admin_api.store', return_value=store):
        client = app.test_client()
        data = client.get('/api/tasks').get_json()
        assert data['backfill']['id'] == mixed_id
        assert data['detail']['id'] != mixed_id
        assert client.post('/api/tasks/' + mixed_id + '/pause').status_code == 200
        assert store.get(mixed_id)['paused']
        assert not store.get(data['detail']['id'])['paused']


def test_pending_new_detail_workflow_blocks_historical_browser_command(tmp_path):
    store = RuntimeStore(tmp_path / 'new-before-old.db')
    store.submit(BACKFILL_KIND)
    task = store.claim_workflow('test')
    old_command = store.dispatch(task, 'request', 'browser', BACKFILL_KIND, {}, {})
    new_id = store.submit(DETAIL_KIND, priority=-9999)
    assert store.claim_command('browser', 'test', kinds=(DETAIL_KIND, BACKFILL_KIND)) is None
    store.cancel_task(new_id)
    assert store.claim_command('browser', 'test', kinds=(DETAIL_KIND, BACKFILL_KIND))['id'] == old_command


def test_release_date_and_series_use_local_db_and_support_filters(tmp_path):
    from core.javdb_listing import results, save_detail
    path = tmp_path / 'columns.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
        conn.execute('ALTER TABLE videos ADD COLUMN release_date TEXT')
        conn.execute('ALTER TABLE videos ADD COLUMN series TEXT')
        conn.execute("INSERT INTO videos(code,original_file_path,release_date,series) VALUES ('LOCAL-001-C','local.mp4','2026-01-02','本地系列')")
    store = RuntimeStore(path)
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='columns', connection=conn)
        save_page(conn, 'columns', 1, {'items': [entry('LOCAL-001'), entry('REMOTE-001'), entry('EMPTY-001')], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id='columns'")
        for code in ('LOCAL-001', 'REMOTE-001'):
            save_detail(conn, code, {'actors': [], 'tags': [], 'metadata': {'release_date': '2025-12-01', 'series': '来源系列'}})
    client = app.test_client()
    with patch('web.backend.admin_api.store', return_value=store):
        for url in ('/api/tasks/columns', '/api/tasks/javdb-listing/results'):
            rows = client.get(url).get_json()['items']
            assert [(r['release_date'], r['series']) for r in rows] == [('2026-01-02','本地系列'), ('2025-12-01','来源系列'), ('','')]
            assert client.get(url, query_string={'filter_options':'release_date'}).get_json()['options'] == ['2025','2026']
            assert client.get(url, query_string={'filter_options':'series'}).get_json()['options'] == ['本地系列','来源系列']
            for filters in ({'release_date':'2026','exact_release_date':'1'}, {'series':'本地系列','exact_series':'1'}, {'release_date':'2026','series':'本地'}):
                assert client.get(url, query_string=filters).get_json()['items'][0]['code'] == 'LOCAL-001'
            assert client.get(url, query_string={'series':'来源系列','exact_series':'1','exclude_series':'1'}).get_json()['result_total'] == 2
            assert client.get(url, query_string={'release_date':'2025','exact_release_date':'1','series':'本地系列'}).get_json()['result_total'] == 0


def test_release_date_sort_is_global_stable_and_keeps_missing_dates_last(tmp_path):
    from core.javdb_listing import save_detail
    path = tmp_path / 'date-sort.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    store = RuntimeStore(path)
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='sort', connection=conn)
        codes = ['EMPTY-001', 'EARLY-001', 'LATE-001', 'LATE-002']
        save_page(conn, 'sort', 1, {'items': [entry(code) for code in codes], 'has_next': False})
        conn.execute("UPDATE scrape_tasks SET status='DONE' WHERE id='sort'")
        for code, date in [('EARLY-001','2025-01-01'), ('LATE-001','2026-12-01'), ('LATE-002','2026-12-01')]:
            save_detail(conn, code, {'actors': [], 'tags': [], 'metadata': {'release_date':date,'series':'测试系列'}})
    with patch('web.backend.admin_api.store', return_value=store):
        client = app.test_client()
        for url in ('/api/tasks/sort', '/api/tasks/javdb-listing/results'):
            for order, expected in [('desc',['LATE-001','LATE-002','EARLY-001','EMPTY-001']), ('asc',['EARLY-001','LATE-001','LATE-002','EMPTY-001'])]:
                query = {'sort':'release_date','order':order}
                assert [r['code'] for r in client.get(url,query_string=query).get_json()['items']] == expected
                for offset in (0,1):
                    data = client.get(url,query_string={**query,'limit':1,'offset':offset}).get_json()
                    assert data['items'][0]['code'] == expected[offset]
                    assert data['result_total'] == 4
                assert client.get(url,query_string={**query,'series':'测试系列','exact_series':'1'}).get_json()['result_total'] == 3


def test_release_year_filter_groups_dates_and_supports_multiselect_and_exclusion(tmp_path):
    from core.javdb_listing import save_detail
    path = tmp_path / 'year-filter.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    store = RuntimeStore(path)
    dates = ['2026-01-02', '2026-12-31', '2025-05-01', '', '未知']
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='years', connection=conn)
        save_page(conn, 'years', 1, {'items': [entry(f'TEST-{i}') for i in range(5)], 'has_next': False})
        for i, date in enumerate(dates):
            save_detail(conn, f'TEST-{i}', {'actors': [], 'tags': [], 'metadata': {'release_date': date}})
    from werkzeug.datastructures import MultiDict
    with patch('web.backend.admin_api.store', return_value=store):
        client = app.test_client()
        for url in ('/api/tasks/years', '/api/tasks/javdb-listing/results'):
            assert client.get(url,query_string={'filter_options':'release_date'}).get_json()['options'] == ['2025','2026']
            rows = client.get(url,query_string={'release_date':'2026'}).get_json()['items']
            assert [r['release_date'] for r in rows] == dates[:2]
            query = MultiDict([('release_date','2025'),('release_date','2026'),('exact_release_date','1')])
            assert client.get(url,query_string=query).get_json()['result_total'] == 3
            query.add('exclude_release_date','1')
            assert client.get(url,query_string=query).get_json()['result_total'] == 2
            assert client.get(url,query_string={'release_date':'202','exact_release_date':'1'}).get_json()['result_total'] == 0
            rows = client.get(url,query_string={'release_date':'2026','sort':'release_date','order':'desc'}).get_json()['items']
            assert [r['release_date'] for r in rows] == ['2026-12-31','2026-01-02']


def test_filter_counts_ignore_own_column_and_count_each_code_once(tmp_path):
    from core.javdb_listing import save_detail
    path = tmp_path / 'counts.db'
    with sqlite3.connect(path) as conn:
        _init_full_schema(conn)
    store = RuntimeStore(path)
    with store.connect(write=True) as conn:
        store.submit(KIND, task_id='counts', connection=conn)
        save_page(conn, 'counts', 1, {'items':[entry('ABC-001'),entry('ABC-002'),entry('XYZ-001')], 'has_next':False})
        for code,year,series in [('ABC-001','2026','A'),('ABC-002','2025','A'),('XYZ-001','2026','B')]:
            save_detail(conn,code,{'actors':['演员','演员'], 'tags':['标签','标签'], 'metadata':{'release_date':year+'-01-01','series':series}})
    client = app.test_client()
    with patch('web.backend.admin_api.store',return_value=store):
        for url in ('/api/tasks/counts','/api/tasks/javdb-listing/results'):
            def counts(key, **filters):
                return client.get(url,query_string={'filter_options':key,**filters}).get_json()['counts']
            assert counts('release_date') == {'2025':1,'2026':2}
            assert counts('release_date',series='A',exact_series='1') == {'2025':1,'2026':1}
            selected = {'series':'A','exact_series':'1','release_date':'2026','exact_release_date':'1'}
            assert counts('release_date',**selected) == {'2025':1,'2026':1}
            assert counts('release_date',exclude_release_date='1',**selected) == {'2025':1,'2026':1}
            assert counts('series',**selected) == {'A':1,'B':1}
            assert counts('code_prefix',**selected) == {'ABC':1}
            assert counts('actor',**selected) == {'演员':1}
            assert counts('tag') == {'标签':3}
            assert counts('series',release_date='2026',exclude_release_date='1') == {'A':1}
            assert counts('in_db',**selected) == {'no':1}
            assert counts('series',release_date='1900') == {}

            response = client.get(url, query_string={'filter_options':'series','release_date':'1900'})
            assert response.get_json() == {'options': [], 'counts': {}}

        with store.connect(write=True) as conn:
            save_detail(conn,'ABC-001',{'actors':[], 'tags':[], 'metadata':{'release_date':'2024-01-01'}})
        assert counts('release_date') == {'2024':1,'2025':1,'2026':1}
        with store.connect(write=True) as conn:
            conn.execute("INSERT INTO videos(code,original_file_path) VALUES ('ABC-001-C','new.mp4')")
        assert counts('in_db') == {'yes':1,'no':2}
