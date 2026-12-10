"""Mainland Chinese text and poster selection."""
import re
import shutil
import subprocess
from functools import cache
from pathlib import Path

import requests

CHINESE = re.compile(r'[\u3400-\u9fff]')
IMAGE_PATH = re.compile(r'/[a-zA-Z0-9_-]+\.jpg')


@cache
def simplified(text):
    if not text or not CHINESE.search(text):
        return text
    uconv = shutil.which('uconv')
    if not uconv:
        uconv = next((str(path) for path in (
            Path('/usr/local/opt/icu4c/bin/uconv'), Path('/opt/homebrew/opt/icu4c/bin/uconv'),
        ) if path.is_file()), None)
    if not uconv:
        return text
    return subprocess.run([uconv, '-x', 'Traditional-Simplified'], input=text, text=True,
                          capture_output=True, check=True, timeout=5).stdout


def poster_bytes(path):
    if path and IMAGE_PATH.fullmatch(path):
        response = requests.get(f'https://image.tmdb.org/t/p/w500{path}', timeout=15)
        if response.status_code not in (404, 410):
            response.raise_for_status()
            return response.content
    return None


def mainland_poster(info, regional_posters):
    posters = info.get('images', {}).get('posters', [])
    default = info.get('poster_path')
    candidates = []
    if regional_posters and default not in regional_posters:
        candidates.append((default, 'zh-CN'))
    original = info.get('original_language')
    languages = (original, 'en', None) if original not in ('zh', 'yue') else ('en', None)
    candidates.extend((p['file_path'], 'original') for language in dict.fromkeys(languages)
                      for p in posters if p.get('iso_639_1') == language)
    # Some films only have a shared Chinese poster, with no regional or textless alternative.
    candidates.append((default, 'shared'))
    candidates.extend((p['file_path'], 'shared') for p in posters)
    seen = set()
    for path, locale in candidates:
        if not path or path in seen:
            continue
        seen.add(path)
        image = poster_bytes(path)
        if image:
            return image, locale
    return None, ''
