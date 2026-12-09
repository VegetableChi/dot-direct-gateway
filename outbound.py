"""Metadata-only outbound receipts; never persist prompts or credentials."""
import json
import sqlite3
import time


class Outbound:
    def __init__(self, path):
        self.db = sqlite3.connect(str(path), timeout=3)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('''CREATE TABLE IF NOT EXISTS outbound (
            key TEXT PRIMARY KEY, input_digest TEXT NOT NULL, nonce TEXT NOT NULL,
            owner TEXT NOT NULL, dot TEXT NOT NULL, message_id TEXT, bridge TEXT,
            status TEXT NOT NULL, reply TEXT, updated REAL NOT NULL)''')

    def get(self, key):
        row = self.db.execute('SELECT * FROM outbound WHERE key=?', (key,)).fetchone()
        return dict(row) if row else None

    def reserve(self, key, input_digest, nonce, owner, dot, bridge):
        with self.db:
            self.db.execute('INSERT INTO outbound VALUES (?,?,?,?,?,NULL,?,\'sending\',NULL,?)',
                            (key, input_digest, nonce, owner, dot, bridge, time.time()))

    def update(self, key, message_id=None, reply=None):
        with self.db:
            self.db.execute('''UPDATE outbound SET message_id=COALESCE(?,message_id),
                status=?,reply=COALESCE(?,reply),updated=? WHERE key=?''',
                (message_id, 'done' if reply is not None else 'waiting', reply, time.time(), key))

    def close(self):
        self.db.close()


def envelope(text):
    try:
        frame = json.loads(text.rsplit('\n', 1)[-1])
    except (ValueError, TypeError):
        return None
    if (not isinstance(frame, dict) or not str(frame.get('protocol', '')).startswith('DOT_SESSION_')
            or not all(isinstance(frame.get(k), str) and frame[k] for k in ('session', 'generation', 'input_digest'))
            or type(frame.get('sequence')) is not int or frame['sequence'] < 1):
        return None
    return frame
