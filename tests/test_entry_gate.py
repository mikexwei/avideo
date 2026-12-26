import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from core import entry_gate
from film_library import app as film_module
from web.backend.app import app as avideo_app


class EntryGateTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'test.db'
        guard = patch('core.entry_gate.DB_PATH', self.path)
        guard.start()
        self.addCleanup(guard.stop)
        film_module.ENTRY_FAILURES.update(count=0, until=0.0)
        self.avideo = avideo_app.test_client()
        self.film = film_module.app.test_client()

    def enter(self, code='1171'):
        response = self.film.post('/avideo-entry', data={'code': code}, base_url='http://10.0.0.30:8001')
        self.assertEqual(response.status_code, 200)
        url = urlsplit(response.get_json()['url'])
        self.assertEqual(url.netloc, '10.0.0.30:8000')
        return self.avideo.get(url.path + '?' + url.query)

    def test_pages_are_hidden_without_entry(self):
        for path in ('/', '/admin', '/video/ABC-123', '/static/subtitle-review.html', '/enter', '/enter?token=bad'):
            self.assertEqual(self.avideo.get(path).status_code, 404, path)

    def test_api_and_assets_stay_open(self):
        with patch('web.backend.app.get_tag_with_videos', return_value={'id': 1}):
            self.assertEqual(self.avideo.get('/api/tags/1').status_code, 200)
        self.assertEqual(self.avideo.get('/static/admin.js').status_code, 200)

    def test_correct_digits_open_avideo_with_session_cookie(self):
        response = self.enter()
        self.assertEqual(response.status_code, 200)
        self.assertIn("sessionStorage.setItem('avideo-entry'", response.get_data(as_text=True))
        cookie = response.headers['Set-Cookie']
        self.assertIn(entry_gate.COOKIE, cookie)
        self.assertNotIn('Expires', cookie)
        self.assertIn('HttpOnly', cookie)
        self.assertEqual(self.avideo.get('/').status_code, 200)
        self.assertEqual(self.avideo.get('/static/subtitle-review.html').status_code, 200)

    def test_session_expires_after_three_hours(self):
        self.enter()
        cookie = self.avideo.get_cookie(entry_gate.COOKIE).value
        self.assertTrue(entry_gate.valid_session(cookie))
        with patch('itsdangerous.timed.time.time', return_value=__import__('time').time() + 3 * 3600 + 5):
            self.assertEqual(self.avideo.get('/').status_code, 404)

    def test_wrong_digits_are_rejected_and_rate_limited(self):
        for _ in range(5):
            self.assertEqual(self.film.post('/avideo-entry', data={'code': '0000'}).status_code, 403)
        self.assertEqual(self.film.post('/avideo-entry', data={'code': '1171'}).status_code, 429)

    def test_admin_changes_digits_stored_in_database(self):
        self.assertEqual(self.avideo.get('/api/admin/entry-code').status_code, 404)
        self.enter()
        self.assertEqual(self.avideo.get('/api/admin/entry-code').get_json(), {'code': '1171'})
        self.assertEqual(self.avideo.put('/api/admin/entry-code', json={'code': '12ab'}).status_code, 400)
        self.assertEqual(self.avideo.put('/api/admin/entry-code', json={'code': '8642'}).status_code, 200)
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT code FROM entry_gate').fetchone()[0], '8642')
        self.assertEqual(self.film.post('/avideo-entry', data={'code': '1171'}).status_code, 403)
        self.enter('8642')

    def test_direct_database_edit_takes_effect(self):
        entry_gate.code()
        with sqlite3.connect(self.path) as conn:
            conn.execute("UPDATE entry_gate SET code='55'")
        self.enter('55')


    def test_plugin_link_asks_digits_then_opens_the_video(self):
        page = self.film.get('/avideo/ABC-123').get_data(as_text=True)
        self.assertIn('data-entry-auto', page)
        self.assertIn('name="video" value="ABC-123"', page)
        self.assertNotIn('data-entry-auto', self.film.get('/about').get_data(as_text=True))
        self.assertEqual(self.film.post('/avideo-entry', data={'code': '0000', 'video': 'ABC-123'}).status_code, 403)
        response = self.film.post('/avideo-entry', data={'code': '1171', 'video': '</script>'},
                                  base_url='http://10.0.0.30:8001')
        url = urlsplit(response.get_json()['url'])
        page = self.avideo.get(url.path + '?' + url.query).get_data(as_text=True)
        self.assertIn('location.replace("/#/video/%3C%2Fscript%3E")', page)
        self.assertEqual(self.avideo.get('/').status_code, 200)


if __name__ == '__main__':
    unittest.main()
