"""Versioned scientific quality masks with atomic edits and historical intersections."""
from contextlib import closing, contextmanager
import sqlite3


class Conflict(ValueError):
    pass


class Masks:
    def __init__(self, path, size=256):
        if type(size) is not int or not 1 <= size <= 65536:
            raise ValueError('invalid mask width')
        self.path = path
        self.size = size
        with closing(self.connect()) as db, db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS geometry(id INTEGER PRIMARY KEY CHECK(id=1), width INTEGER);
                CREATE TABLE IF NOT EXISTS masks(name TEXT, version INTEGER, bits BLOB,
                    PRIMARY KEY(name,version));
            ''')
            db.execute('INSERT OR IGNORE INTO geometry VALUES (1,?)', (size,))
            if db.execute('SELECT width FROM geometry').fetchone() != (size,):
                raise ValueError('mask width mismatch')

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def batch(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield Editor(db, self.size)

    def intersection(self, refs):
        if not 1 <= len(refs) <= 32:
            raise ValueError('expected 1–32 mask references')
        with closing(self.connect()) as db, db:
            db.execute('BEGIN')
            bits = (1 << self.size) - 1
            for name, version in refs:
                row = db.execute('SELECT bits FROM masks WHERE name=? AND version=?', (name, version)).fetchone()
                if row is None:
                    raise KeyError((name, version))
                bits &= int.from_bytes(row[0], 'little')
            return tuple(n for n in range(self.size) if bits >> n & 1)


class Editor:
    def __init__(self, db, size):
        self.db, self.size = db, size

    def update(self, name, expected, edits):
        if not isinstance(name, str) or not 1 <= len(name) <= 64 or type(expected) is not int:
            raise ValueError('invalid mask identity')
        if not isinstance(edits, (tuple, list)) or not 1 <= len(edits) <= 128:
            raise ValueError('invalid edit count')
        current = self.db.execute('SELECT version,bits FROM masks WHERE name=? ORDER BY version DESC LIMIT 1', (name,)).fetchone()
        version, bits = (current[0], int.from_bytes(current[1], 'little')) if current else (0, 0)
        if version != expected:
            raise Conflict('stale mask revision')
        for start, end, enabled in edits:
            if type(start) is not int or type(end) is not int or not 0 <= start < end <= self.size or type(enabled) is not bool:
                raise ValueError('invalid half-open mask interval')
            region = ((1 << (end - start)) - 1) << start
            bits = bits | region if enabled else bits & ~region
        self.db.execute('INSERT INTO masks VALUES (?,?,?)', (name, version + 1, bits.to_bytes((self.size + 7) // 8, 'little')))
        return version + 1
