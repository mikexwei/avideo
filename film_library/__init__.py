import os
from pathlib import Path

MEDIA_ROOT = Path(os.environ.get('FILM_LIBRARY_MEDIA', '/Volumes/8TB')).resolve()
ROOTS = {'movie': MEDIA_ROOT / 'categorized', 'series': MEDIA_ROOT / 'Series'}
DATA = Path(os.environ.get('FILM_LIBRARY_DATA', Path(__file__).resolve().parents[1] / 'data/film_library'))
