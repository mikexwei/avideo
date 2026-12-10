"""Plan and apply same-volume moves without changing work or playback IDs."""
import argparse
import json
import os
import re
import sqlite3
from pathlib import Path

from . import DATA, ROOTS
from .catalog import normalized
from .metadata import database, enrich, scan_library


def component(name):
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', ' ', name)
    name = re.sub(r'\s+', ' ', name).strip(' .')
    return name.encode()[:180].decode(errors='ignore').rstrip(' .')


def plan(work, reserved=None):
    if work.kind != 'movie' or not work.metadata.get('tmdb_id') or work.skip_scrape:
        return {}, {}
    if work.metadata.get('collection_id') and not work.metadata.get('collection_number'):
        raise ValueError('缺少 TMDB 合集顺序，未移动文件')
    name = component(work.numbered_name)
    if not name:
        raise ValueError('片名无法作为文件名')
    root = ROOTS['movie']
    sources = work.episodes[work.first]
    series = component(re.sub(r'\s*[（(]系列[）)]$', '', work.collection_name))
    parent = Path(series) if work.metadata.get('collection_id') and series else Path()
    folder = parent / name
    if (reserved is not None and folder in reserved) or (
            (root / folder).exists() and not any(source.path.parent == folder for source in sources)):
        folder = parent / f'{name}（{work.metadata.get("year") or work.year or "版本"}-{work.id[:6]}）'
    if reserved is not None:
        reserved.add(folder)
    moves = {}
    assets = {}
    for index, source in enumerate(sources, 1):
        stem = name if len(sources) == 1 else f'{name} - 版本{index:02d}'
        target = folder / (stem + source.path.suffix.lower())
        moves[source.path] = target
        assets[target] = source.asset
        used = set()
        for track in source.subtitles:
            if track in moves:
                continue
            language = re.search(r'(?:[._ -])((?:chs|cht|zh-cn|zh-tw|eng|en|简体|繁体)(?:[&._-](?:eng|en))?)$',
                                 track.stem, re.I)
            suffix = f'.{language[1]}' if language else ''
            key = normalized(suffix + track.suffix)
            if key in used:
                suffix += f'.字幕{len(used) + 1}'
            used.add(key)
            moves[track] = folder / (stem + suffix + track.suffix.lower())
    if work.poster:
        moves[work.poster] = folder / ('poster' + work.poster.suffix.lower())
    for extra in work.extras:
        moves[extra.path] = folder / 'Extras' / extra.path.name
    return moves, assets


def validate(moves):
    root = ROOTS['movie']
    if not root.is_dir() or root.resolve() != root:
        raise ValueError('电影根目录不可用')
    changed = {source: target for source, target in moves.items() if source != target}
    if not changed:
        return changed
    if len({str(target).casefold() for target in moves.values()}) != len(moves):
        raise ValueError('目标文件重名')
    for source, target in changed.items():
        source_path, target_path = root / source, root / target
        if (not source_path.is_file() or source_path.resolve() != source_path or
                target_path.resolve() != target_path or target_path.exists()):
            raise ValueError(f'来源不可用或目标已存在：{source} → {target}')
    return changed


def organize(work, moves, assets):
    root = ROOTS['movie']
    changed = validate(moves)
    if not changed:
        return 0

    journal = DATA / 'organize-journal.jsonl'
    DATA.mkdir(parents=True, exist_ok=True)
    done = []
    try:
        with database() as db:
            db.execute('BEGIN IMMEDIATE')
            with journal.open('a') as log:
                log.write(json.dumps({'work_id': work.id,
                                      'moves': [[str(source), str(target)] for source, target in changed.items()]},
                                     ensure_ascii=False) + '\n')
                log.flush()
                os.fsync(log.fileno())
            for source, target in changed.items():
                source_path, target_path = root / source, root / target
                target_path.parent.mkdir(parents=True, exist_ok=True)
                if target_path.exists():
                    raise FileExistsError(target_path)
                source_path.rename(target_path)
                done.append((source_path, target_path))
                db.execute('UPDATE movie_alias SET path=? WHERE path=?', (str(target), str(source)))
                db.execute('INSERT OR REPLACE INTO movie_alias VALUES (?, ?)', (str(source), str(target)))
                db.execute('DELETE FROM movie_location WHERE path=?', (str(source),))
            for target, asset in assets.items():
                db.execute('INSERT OR REPLACE INTO movie_location VALUES (?, ?, ?, ?)',
                           (str(target), work.id, asset, work.collection))
    except BaseException as exc:
        for source, target in reversed(done):
            target.rename(source)
        if isinstance(exc, sqlite3.Error):
            raise ValueError('无法保存文件位置') from exc
        raise
    return len(changed)


def organize_work(work):
    enrich({work.id: work})
    moves, assets = plan(work)
    return organize(work, moves, assets)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', help='在磁盘上执行清单')
    parser.add_argument('--work', help='仅处理一个本地作品 ID')
    args = parser.parse_args()
    works = scan_library()
    enrich(works)
    if args.work and args.work not in works:
        parser.error('找不到作品')
    moved = failed = 0
    reserved = set()
    for work in works.values():
        if args.work and args.work != work.id:
            continue
        try:
            moves, assets = plan(work, reserved)
            if args.apply:
                moved += organize(work, moves, assets) if moves else 0
            elif moves:
                for source, target in validate(moves).items():
                    print(f'{source} → {target}')
        except (OSError, ValueError) as exc:
            failed += 1
            print(f'{work.title} 需要核对：{exc}', flush=True)
    if args.apply:
        print(f'已移动 {moved} 个文件，{failed} 部作品需要核对。')
    return int(bool(failed))


if __name__ == '__main__':
    raise SystemExit(main())
