import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from film_library import app as film_module
from film_library.catalog import Source, Work


class RecentClickTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        series = Work('show', 'series', '剧集', episodes={
            (1, number): [Source(Path(f'show/S01E0{number}.mp4'), [])] for number in (1, 2, 3)})
        movie = Work('film', 'movie', '电影', episodes={(1, 1): [Source(Path('film.mp4'), [])]})
        for target, value in (('film_library.metadata.DATA', Path(directory.name)),
                              ('film_library.app.read_catalogue', lambda: {'show': series, 'film': movie})):
            patcher = patch(target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.client = film_module.app.test_client()

    def labels(self, path):
        response = self.client.get(path)
        self.assertEqual(response.status_code, 200)
        return re.findall(r'<small>(第 1 季 · 第 \d 集|正片) ·', response.get_data(as_text=True))

    def test_detail_lists_episodes_by_latest_click(self):
        for number in (1, 3, 2):
            self.assertEqual(self.client.get(f'/title/show/1/{number}').status_code, 200)
        expected = [f'第 1 季 · 第 {number} 集' for number in (2, 3, 1)]
        self.assertEqual(self.labels('/title/show'), expected)
        self.assertEqual(self.labels('/title/show?season=1'), expected)

    def test_opening_movie_detail_is_recorded(self):
        self.assertEqual(self.labels('/title/film'), ['正片'])


if __name__ == '__main__':
    unittest.main()
