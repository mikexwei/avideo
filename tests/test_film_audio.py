import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from film_library import app as film


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'requires FFmpeg')
class FilmAudioTests(unittest.TestCase):
    def test_compatibility_stream_keeps_video_and_converts_surround(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            path = root / 'test.mkv'
            subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'color=size=64x64',
                            '-f', 'lavfi', '-i', 'sine', '-t', '2', '-c:v', 'libx264', '-g', '25',
                            '-ac', '6', '-c:a', 'ac3', str(path)], check=True)
            client = film.app.test_client()
            with patch.dict(film.ROOTS, movie=root):
                url = '/media/movie/test.mkv'
                with client.get(url, headers={'Range': 'bytes=0-9'}) as original:
                    self.assertEqual(original.status_code, 206)
                    self.assertEqual(original.data, path.read_bytes()[:10])
                self.assertEqual(client.get(url + '?audio=aac&start=-1').status_code, 400)
                with client.get(url + '?audio=aac&start=1') as response:
                    self.assertEqual(response.mimetype, 'video/mp4')
                    probe = subprocess.run(['ffprobe', '-v', 'error', '-show_streams', '-of', 'json', '-'],
                                           input=response.data, capture_output=True, check=True)
            video, audio = json.loads(probe.stdout)['streams']
            self.assertEqual(video['codec_name'], 'h264')
            self.assertLess(float(video['duration']), 1.5)
            self.assertEqual((audio['codec_name'], audio['channels'], audio['profile']), ('aac', 2, 'LC'))

    def test_compatibility_stream_reports_the_keyframe_it_starts_from(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'color=size=64x64:rate=25',
                            '-f', 'lavfi', '-i', 'sine', '-t', '12', '-c:v', 'libx264', '-g', '100',
                            '-keyint_min', '100', '-c:a', 'ac3', str(root / 'test.mkv')], check=True)
            with patch.dict(film.ROOTS, movie=root):
                response = film.app.test_client().get('/media/movie/test.mkv?audio=aac&start=7&probe=1')
            self.assertAlmostEqual(response.get_json()['start'], 4, delta=0.1)
            self.assertAlmostEqual(response.get_json()['duration'], 12, delta=0.1)

    def test_embedded_subtitles_cover_one_window_with_absolute_times(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            (root / 'in.srt').write_text('1\n00:00:10,000 --> 00:00:11,000\nearly\n\n'
                                         '2\n00:01:40,000 --> 00:01:41,000\nmiddle\n\n'
                                         '3\n00:04:00,000 --> 00:04:01,000\nlate\n')
            subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'color=size=64x64:rate=25',
                            '-i', str(root / 'in.srt'), '-t', '300', '-c:v', 'libx264', '-g', '50',
                            '-c:s', 'ass', str(root / 'test.mkv')], check=True)
            client = film.app.test_client()
            with patch.dict(film.ROOTS, movie=root):
                payload = client.get('/embedded/movie/test.mkv').get_json()
                url = payload['tracks'][0]['url']
                self.assertEqual(payload['window'], 120)
                self.assertEqual(client.get(url + '?start=-1').status_code, 400)
                text = client.get(url + '?start=60').text
            self.assertIn('01:40.000 --> 01:41.000\nmiddle', text)
            self.assertNotIn('early', text)
            self.assertNotIn('late', text)
