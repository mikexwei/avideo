import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from web.backend.app import app


class VideoShareTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = root = Path(directory.name)
        self.enterContext(patch('core.entry_gate.DB_PATH', root / 'test.db'))
        self.enterContext(patch('pathlib.Path.home', return_value=root))
        key = root / '.config/avideo/share.key'
        key.parent.mkdir(parents=True)
        key.write_text('test-key\n')
        self.headers = {'X-AVideo-Share-Key': 'test-key'}
        self.client = app.test_client()
        self.job = {'kind': 'pipeline_auto', 'status': 'DONE', 'code': 'ABC-123', 'error': '',
                    'deleted': False, 'result_json': None, 'checkpoint_json': '{}'}
        store = self.enterContext(patch('web.backend.app.scrape_store')).return_value
        store.get.return_value = self.job
        self.enterContext(patch('web.backend.admin_api.store', return_value=store))
        self.events = [{'id': 1, 'event_json': json.dumps({'step': 'done', 'code': 'ABC-123'})}]
        store.events.return_value = self.events
        self.video = self.enterContext(patch('web.backend.app.get_video_by_code'))
        self.video.return_value = {'id': 12, 'code': 'ABC-123', 'title_zh': '测试 <title>',
                                   'parts': [{'part': 'part1'}, {'part': 'part2'}]}

    def result(self, headers):
        with self.client.get('/api/jobs/test/stream', headers=headers) as response:
            return json.loads(response.get_data(as_text=True).split('data: ')[1])

    def test_open_only_shared_video_for_ten_minutes(self):
        with patch('itsdangerous.timed.time.time', return_value=100000):
            url = self.result(self.headers)['share_url']
        with patch('itsdangerous.timed.time.time', return_value=100599):
            response = self.client.get(url)
            self.assertEqual(response.status_code, 200)
            self.assertIn('测试 &lt;title&gt;', response.get_data(as_text=True))
            self.assertIn(b'part=part2', response.data)
            self.assertNotIn('Set-Cookie', response.headers)
            self.assertTrue(response.cache_control.no_store)
            self.assertEqual(self.client.get('/').status_code, 404)
            self.assertEqual(self.client.get(url + 'x').status_code, 404)
            self.assertEqual(self.client.get('/enter?token=' + url.split('/')[-1]).status_code, 404)
        with patch('itsdangerous.timed.time.time', return_value=100600):
            self.assertEqual(self.client.get(url).status_code, 404)

    def test_only_authenticated_upload_completion_issues_links(self):
        self.assertNotIn('share_url', self.result({}))
        self.assertNotIn('share_url', self.result({'X-AVideo-Share-Key': 'wrong'}))
        self.events.clear()
        self.assertIn('share_url', self.result(self.headers))
        self.assertIn('share_url', self.client.get('/api/jobs/test', headers=self.headers).get_json())
        self.job['kind'] = 'pipeline_rescrape'
        self.assertNotIn('share_url', self.result(self.headers))

    def test_manual_upload_links_to_final_code(self):
        self.video.return_value = {'code': 'WEST-001', 'id': 5, 'part': None}
        with patch('web.backend.app.MEDIA_LIBRARIES', [self.root]), \
             patch('web.backend.app.batch_insert_scanned_videos'), \
             patch('web.backend.app.sync_derived_video_tags_for_code'):
            response = self.client.post('/api/videos/add-manual', headers=self.headers, data={
                'volume_path': str(self.root), 'code_type': 'WEST', 'code_number': '1',
                'files[]': (io.BytesIO(b'video'), 'sample.mp4'),
            })
        result = response.get_json()
        self.assertEqual(result['codes'], ['WEST-001'])
        page = self.client.get(result['share_url'])
        self.assertIn(b'/api/videos/WEST-001/stream', page.data)

    def test_deleted_or_reassigned_video_is_not_shared(self):
        url = self.result(self.headers)['share_url']
        self.video.return_value['deleted'] = True
        self.assertEqual(self.client.get(url).status_code, 404)
        self.video.return_value.update(deleted=False, id=13)
        self.assertEqual(self.client.get(url).status_code, 404)
