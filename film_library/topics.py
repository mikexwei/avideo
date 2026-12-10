"""Editable viewing lists with independent entry order."""
import json
import uuid
from contextlib import contextmanager
from pathlib import Path

from .metadata import database


@contextmanager
def topic_database():
    with database() as db:
        db.executescript('''
            CREATE TABLE IF NOT EXISTS topic (
                slug TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
                manual_order INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS topic_entry (
                id INTEGER PRIMARY KEY, topic_slug TEXT NOT NULL,
                tmdb_id INTEGER, work_id TEXT, title TEXT NOT NULL,
                release_date TEXT NOT NULL, position INTEGER NOT NULL,
                CHECK (tmdb_id IS NOT NULL OR work_id IS NOT NULL),
                UNIQUE (topic_slug, tmdb_id), UNIQUE (topic_slug, work_id)
            );
        ''')
        # Seed only once. Edits to either the list or its order survive future page loads.
        if not db.execute("SELECT 1 FROM topic WHERE slug='marvel-release'").fetchone():
            seed = json.loads(Path(__file__).with_name('marvel_release.json').read_text())
            created = db.execute("INSERT OR IGNORE INTO topic VALUES ('marvel-release', '漫威上映顺序', 0)")
            if created.rowcount:
                db.executemany("""INSERT INTO topic_entry
                    (topic_slug, tmdb_id, title, release_date, position)
                    VALUES ('marvel-release', ?, ?, ?, ?)""",
                               [(movie['id'], movie['title'], movie['date'], position)
                                for position, movie in enumerate(seed)])
            db.commit()
        yield db


def topic_list():
    with topic_database() as db:
        return db.execute('''SELECT t.slug, t.name, COUNT(e.id)
                             FROM topic t LEFT JOIN topic_entry e ON e.topic_slug = t.slug
                             GROUP BY t.slug, t.name ORDER BY t.rowid''').fetchall()


def movie_topics(work):
    if work.kind != 'movie':
        return []
    with topic_database() as db:
        return db.execute('''SELECT DISTINCT t.slug, t.name FROM topic t JOIN topic_entry e ON e.topic_slug=t.slug
                             WHERE e.work_id=? OR e.tmdb_id=? ORDER BY t.name''',
                          (work.id, work.metadata.get('tmdb_id'))).fetchall()


def create_topic(name):
    slug = uuid.uuid4().hex[:16]
    with topic_database() as db:
        created = db.execute('INSERT OR IGNORE INTO topic (slug, name) VALUES (?, ?)', (slug, name))
    return slug if created.rowcount else None


def ordered_entries(db, slug, manual):
    ordering = 'position, id' if manual else "release_date = '', release_date, id"
    return db.execute(f'''SELECT id, tmdb_id, work_id, title, release_date
                          FROM topic_entry WHERE topic_slug=? ORDER BY {ordering}''', (slug,)).fetchall()


def read_topic(slug, catalogue):
    with topic_database() as db:
        topic = db.execute('SELECT name, manual_order FROM topic WHERE slug=?', (slug,)).fetchone()
        if topic is None:
            return None
        rows = ordered_entries(db, slug, topic[1])
    movies = {work.id: work for work in catalogue.values() if work.kind == 'movie'}
    by_tmdb = {work.metadata['tmdb_id']: work for work in reversed(list(movies.values()))
               if work.metadata.get('tmdb_id')}
    entries = []
    for number, (entry_id, tmdb_id, work_id, title, release) in enumerate(rows, 1):
        work = movies.get(work_id) or by_tmdb.get(tmdb_id)
        entries.append(dict(id=entry_id, number=number, work=work, title=title, release=release))
    return dict(slug=slug, name=topic[0], manual=topic[1], entries=entries)


def add_entry(slug, tmdb_id, work_id, title, release):
    with topic_database() as db:
        db.execute('BEGIN IMMEDIATE')
        existing = db.execute('SELECT id FROM topic_entry WHERE topic_slug=? AND (tmdb_id=? OR work_id=?)',
                              (slug, tmdb_id, work_id)).fetchone()
        if existing:
            return False
        db.execute('''INSERT INTO topic_entry (topic_slug, tmdb_id, work_id, title, release_date, position)
                      SELECT ?, ?, ?, ?, ?, COALESCE(MAX(position), -1) + 1
                      FROM topic_entry WHERE topic_slug=?''', (slug, tmdb_id, work_id, title, release, slug))
    return True


def change_order(slug, entry_id, action):
    with topic_database() as db:
        db.execute('BEGIN IMMEDIATE')
        if action == 'release':
            db.execute('UPDATE topic SET manual_order=0 WHERE slug=?', (slug,))
        elif action == 'remove':
            db.execute('DELETE FROM topic_entry WHERE topic_slug=? AND id=?', (slug, entry_id))
        else:
            manual = db.execute('SELECT manual_order FROM topic WHERE slug=?', (slug,)).fetchone()[0]
            ids = [entry[0] for entry in ordered_entries(db, slug, manual)]
            if entry_id not in ids:
                return
            index = ids.index(entry_id)
            other = index - 1 if action == 'up' else index + 1
            if 0 <= other < len(ids):
                ids[index], ids[other] = ids[other], ids[index]
                db.executemany('UPDATE topic_entry SET position=? WHERE id=?', enumerate(ids))
                db.execute('UPDATE topic SET manual_order=1 WHERE slug=?', (slug,))
