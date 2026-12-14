"""Durable idempotency records. Prompts and credentials are never stored here."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
import uuid

RESULT_TTL = 1800
RESULT_LIMIT = 128


class Journal:
    def __init__(self, path=':memory:', scope='default'):
        self.scope = scope
        self.lock = threading.RLock()
        self.owner_file = None
        self.db = None
        if str(path) != ':memory:':
            target = Path(path).expanduser().resolve()
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            # Create the DB with private permissions on POSIX; Windows uses the
            # enclosing user's directory ACL. Never change existing directory ACLs.
            target.touch(mode=0o600, exist_ok=True)
            path = str(target)
            lock_path = str(target) + '.' + hashlib.sha256(scope.encode()).hexdigest()[:16] + '.lock'
            self.owner_file = open(lock_path, 'a+b')
            try:
                if os.name == 'nt':
                    import msvcrt
                    self.owner_file.seek(0, 2)
                    if not self.owner_file.tell():
                        self.owner_file.write(b'0')
                        self.owner_file.flush()
                    self.owner_file.seek(0)
                    msvcrt.locking(self.owner_file.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(self.owner_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                self.owner_file.close()
                self.owner_file = None
                raise OSError('Another gateway owns this request journal scope.') from None
        try:
            self.db = sqlite3.connect(str(path), timeout=3, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('''CREATE TABLE IF NOT EXISTS requests (
                scope TEXT NOT NULL, key_hash TEXT NOT NULL, id TEXT NOT NULL UNIQUE,
                digest TEXT NOT NULL, state TEXT NOT NULL, updated REAL NOT NULL,
                result TEXT, PRIMARY KEY(scope, key_hash))''')
            self.db.execute('''CREATE INDEX IF NOT EXISTS live_results
                ON requests(scope, updated DESC, id DESC) WHERE result IS NOT NULL''')
            # Exclusive scope ownership means no previous handler can still run.
            self.db.execute("UPDATE requests SET state='unknown' WHERE scope=? AND state IN ('sending', 'sent_waiting')", (scope,))
            self.db.execute("UPDATE requests SET state='failed_before_send' WHERE scope=? AND state='prepared'", (scope,))
            self.db.commit()
        except Exception:
            self.close()
            raise

    def owns_legacy_input(self, digest):
        """Only used once when an old session has no persisted scope."""
        with self.lock:
            scopes = self.db.execute("""SELECT DISTINCT scope FROM requests WHERE digest=?
                AND state NOT IN ('prepared', 'failed_before_send') LIMIT 2""",
                                     (digest,)).fetchall()
            return len(scopes) == 1 and scopes[0]['scope'] == self.scope

    def reserve(self, key, digest):
        key_hash = hashlib.sha256(key.encode()).hexdigest()
        with self.lock, self.db:
            # The unique key makes reservation atomic even across processes.
            request_id = uuid.uuid4().hex
            inserted = self.db.execute(
                'INSERT OR IGNORE INTO requests VALUES (?, ?, ?, ?, ?, ?, NULL)',
                (self.scope, key_hash, request_id, digest, 'prepared', time.time())).rowcount
            self._prune()
            row = self.db.execute('SELECT * FROM requests WHERE scope=? AND key_hash=?',
                                  (self.scope, key_hash)).fetchone()
            return dict(row), bool(inserted)

    def _prune(self):
        # Keep lightweight tombstones forever. Expiring a reply must never allow
        # an old key to cause a second send, especially after an uncertain send.
        self.db.execute('UPDATE requests SET result=NULL WHERE scope=? AND result IS NOT NULL AND updated<?',
                        (self.scope, time.time() - RESULT_TTL))
        self.db.execute('''UPDATE requests SET result=NULL WHERE rowid IN
            (SELECT rowid FROM requests WHERE scope=? AND result IS NOT NULL
             ORDER BY updated DESC, id DESC LIMIT -1 OFFSET ?)''',
                        (self.scope, RESULT_LIMIT))

    def update(self, request_id, state, result=None):
        with self.lock, self.db:
            self.db.execute('UPDATE requests SET state=?, updated=?, result=? WHERE scope=? AND id=?',
                            (state, time.time(), json.dumps(result, ensure_ascii=False) if result is not None else None,
                             self.scope, request_id))
            self._prune()

    def get(self, request_id):
        with self.lock:
            row = self.db.execute('SELECT id, state, updated FROM requests WHERE scope=? AND id=?',
                                  (self.scope, request_id)).fetchone()
            return dict(row) if row else None

    def close(self):
        with self.lock:
            if self.db is not None:
                self.db.close()
                self.db = None
            if self.owner_file is not None:
                # Closing releases OS advisory locks, including after crashes.
                self.owner_file.close()
                self.owner_file = None
