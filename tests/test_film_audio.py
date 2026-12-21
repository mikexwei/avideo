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
