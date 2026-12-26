"""Hidden entry into AVideo pages through the film library.

The digits live in avideo.db (table entry_gate) and can be edited there directly.
"""
import re
import secrets
import sqlite3

from itsdangerous import BadSignature, URLSafeTimedSerializer

from config import DB_PATH

COOKIE = 'avideo_entry'
SESSION_SECONDS = 3 * 3600
TOKEN_SECONDS = 60
SHARE_SECONDS = 10 * 60
DEFAULT_CODE = '1171'


def _row():
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS entry_gate (
            id INTEGER PRIMARY KEY CHECK (id = 1), code TEXT NOT NULL, secret TEXT NOT NULL)''')
        conn.execute('INSERT OR IGNORE INTO entry_gate VALUES (1, ?, ?)', (DEFAULT_CODE, secrets.token_urlsafe(32)))
        return conn.execute('SELECT code, secret FROM entry_gate WHERE id = 1').fetchone()


def _signer(salt):
    return URLSafeTimedSerializer(_row()[1], salt=salt)


def code():
    return _row()[0]


def set_code(value):
    value = str(value).strip()
    if not re.fullmatch(r'\d{1,32}', value):
        raise ValueError('入口数字只能包含 0-9')
    _row()
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        conn.execute('UPDATE entry_gate SET code = ? WHERE id = 1', (value,))


def matches(value):
    return secrets.compare_digest(str(value).strip().encode(), code().encode())


def issue_token():
    return _signer('entry-token').dumps('enter')


def session_from_token(token):
    """Exchange a fresh entry token for a session cookie value, or None."""
    try:
        _signer('entry-token').loads(token, max_age=TOKEN_SECONDS)
    except BadSignature:
        return None
    return _signer('entry-session').dumps('session')


def valid_session(value):
    try:
        _signer('entry-session').loads(value or '', max_age=SESSION_SECONDS)
    except BadSignature:
        return False
    return True


def issue_video_share(code, video_id):
    return _signer('video-share').dumps([code, video_id])


def read_video_share(token):
    try:
        # TimedSerializer accepts an age equal to max_age.
        return _signer('video-share').loads(token, max_age=SHARE_SECONDS - 1)
    except BadSignature:
        return None
