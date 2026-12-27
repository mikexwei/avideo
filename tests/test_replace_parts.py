import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from tests.test_add_video_api import _init_full_schema
from web.backend.app import app


class ReplacePartsTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.db = self.root / 'test.db'
        with sqlite3.connect(self.db) as conn:
            _init_full_schema(conn)
            for column in ('release_date', 'duration', 'maker', 'publisher', 'series', 'score', 'cover_path'):
                conn.execute(f'ALTER TABLE videos ADD COLUMN {column} TEXT')
            conn.execute("INSERT INTO actors(name) VALUES ('演员')")
            conn.execute("INSERT INTO tags(name) VALUES ('剧情')")
        for target, value in (('web.backend.app.DB_PATH', self.db), ('dal.db_manager.DB_PATH', self.db),
                              ('web.backend.app.MEDIA_LIBRARIES', [self.root])):
            self.enterContext(patch(target, value))
        self.client = app.test_client()

    def add(self, *parts):
        with sqlite3.connect(self.db) as conn:
            for part in parts:
                path = self.root / (f'ABC-123.演员.[标题].{part}.mp4' if part else 'ABC-123.演员.[标题].mp4')
                path.write_bytes(b'old')
                video_id = conn.execute(
                    "INSERT INTO videos(code, part, original_file_path, title_zh, scrape_status) "
                    "VALUES ('ABC-123', ?, ?, '标题', 'SUCCESS')", (part, str(path))).lastrowid
                conn.execute('INSERT INTO video_actor_link VALUES (?, 1)', (video_id,))
                conn.execute('INSERT INTO video_tag_link VALUES (?, 1)', (video_id,))

    def upload(self, *names):
        upload_id = str(uuid.uuid4())
        for name in names:
            response = self.client.post('/api/videos/upload-part', data=name.encode(), headers={
                'X-Upload-Id': upload_id, 'X-Volume-Path': str(self.root), 'X-Dest-Name': name})
            self.assertEqual(response.status_code, 200)
        return {'upload_id': upload_id, 'volume_path': str(self.root)}

    def rows(self):
        with sqlite3.connect(self.db) as conn:
            return conn.execute(
                'SELECT v.code, v.part, v.original_file_path, v.title_zh, '
                '(SELECT COUNT(*) FROM video_actor_link WHERE video_id = v.id), '
                "(SELECT COUNT(*) FROM video_tag_link l JOIN tags t ON t.id = l.tag_id WHERE l.video_id = v.id AND t.name = '剧情') "
                'FROM videos v ORDER BY v.part').fetchall()

    def test_whole_video_becomes_two_parts(self):
        self.add(None)
        body = self.upload('abc-123-1.mp4', 'abc-123-2.mp4')
        response = self.client.post('/api/videos/ABC-123/replace-parts', json=body)
        self.assertEqual(response.status_code, 200, response.get_json())
        self.assertEqual([part['part'] for part in response.get_json()['parts']], ['part1', 'part2'])
        names = [f'ABC-123.演员.[标题].part{n}.mp4' for n in (1, 2)]
        self.assertEqual(self.rows(), [('ABC-123', f'part{n}', str(self.root / name), '标题', 1, 1)
                                       for n, name in enumerate(names, 1)])
        self.assertEqual(sorted(path.name for path in self.root.glob('*.mp4')), names)
        self.assertEqual((self.root / names[1]).read_bytes(), b'abc-123-2.mp4')
        self.assertFalse((self.root / 'ABC-123.演员.[标题].mp4').exists())
        self.assertFalse((self.root / '.upload_tmp' / body['upload_id']).exists())

    def test_two_parts_become_three_and_reuse_names(self):
        self.add('part1', 'part2')
        body = self.upload('a.mkv', 'b.mkv', 'c.mkv')
        body['subtitle_classification'] = '硬字幕'
        response = self.client.post('/api/videos/ABC-123/replace-parts', json=body)
        self.assertEqual(response.status_code, 200, response.get_json())
        self.assertEqual([row[:2] for row in self.rows()], [('ABC-123-C', f'part{n}') for n in (1, 2, 3)])
        self.assertEqual(sorted(path.name for path in self.root.glob('*.mkv')),
                         [f'ABC-123-C.演员.[标题].part{n}.mkv' for n in (1, 2, 3)])
        self.assertFalse(list(self.root.glob('*.mp4')))

    def test_failed_install_keeps_original_video(self):
        self.add(None)
        body = self.upload('a.mp4', 'b.mp4')
        real_replace = Path.replace

        def fail_second(source, target):
            if source.name == 'b.mp4':
                raise OSError('disk full')
            return real_replace(source, target)

        with patch('pathlib.Path.replace', autospec=True, side_effect=fail_second):
            response = self.client.post('/api/videos/ABC-123/replace-parts', json=body)
        self.assertEqual(response.status_code, 500)
        self.assertEqual(self.rows(), [('ABC-123', None, str(self.root / 'ABC-123.演员.[标题].mp4'), '标题', 1, 1)])
        self.assertEqual([path.name for path in self.root.glob('*.mp4')], ['ABC-123.演员.[标题].mp4'])
        self.assertEqual((self.root / 'ABC-123.演员.[标题].mp4').read_bytes(), b'old')

    def test_rejects_bad_requests(self):
        self.add(None)
        route = '/api/videos/ABC-123/replace-parts'
        single = self.upload('a.mp4')
        self.assertEqual(self.client.post(route, json=single).status_code, 400)
        body = self.upload('a.mp4', 'b.mp4')
        self.assertEqual(self.client.post(route, json={**body, 'upload_id': 'x'}).status_code, 400)
        self.assertEqual(self.client.post(route, json={**body, 'volume_path': '/tmp'}).status_code, 400)
        self.assertEqual(self.client.post(route, json={**body, 'subtitle_classification': 'x'}).status_code, 400)
        self.assertEqual(self.client.post('/api/videos/XYZ-999/replace-parts', json=body).status_code, 404)
        (self.root / 'ABC-123.演员.[标题].part2.mp4').write_bytes(b'other')
        self.assertEqual(self.client.post(route, json=body).status_code, 409)
        self.assertEqual(len(self.rows()), 1)
        self.assertEqual((self.root / 'ABC-123.演员.[标题].mp4').read_bytes(), b'old')

if __name__ == '__main__':
    unittest.main()
