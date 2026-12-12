"""Versioned scientific quality masks with atomic edits, published sets,
claims, streaming audits and online retirement.

A ``publish`` freezes an ordered-by-name set of exact historical mask
versions under a monotonically increasing publish number.  ``claim`` hands
out positions allowed by every mask of each requested group, keeping positions
distinct across the groups of one request and across all requests sharing a
publish number.  Successful claims are recorded by request id so a retried
request (even after reopening the database or after a newer publish) returns
the originally committed result.

``audit`` streams a closed ``[first, last]`` revision range (at most 1024
versions) from one committed view and copies that view into a private spill
file, so a paused auditor is unaffected by later retirement and holds no
SQLite read transaction.  ``retire`` atomically removes queryable revisions
up to ``through`` while always retaining the current head and every version
referenced by a successful publish.
"""
from contextlib import closing, contextmanager
import json
import os
import sqlite3
import struct
import tempfile


class Conflict(ValueError):
    pass


_NAME_MAX = 64
_GROUPS_MAX = 32
_NAMES_PER_GROUP_MAX = 32
_REQUEST_ID_MAX = 64
_AUDIT_VERSIONS_MAX = 1024
# One spill record: unsigned 64-bit version followed by the BLOB length
# (unsigned 32-bit), then the fixed-width little-endian bitmap bytes.
_AUDIT_FRAME_HEADER = struct.Struct('<QI')
_AUDIT_SPILL_BUFFER = 1 << 16


def _valid_name(name):
    return isinstance(name, str) and 1 <= len(name) <= _NAME_MAX


def _canonical_params(groups):
    """Stable request fingerprint.

    Group order is part of the identity; the order of names inside one group
    is not (the intersection of masks is commutative).
    """
    return json.dumps(
        [sorted(names) for names in groups],
        separators=(',', ':'),
        ensure_ascii=True,
    )


def _augment(adjacency, owner, group, seen):
    """One Kuhn augmenting attempt; ``seen`` is a shared position bitmap."""
    while True:
        candidates = adjacency[group] & ~seen
        if not candidates:
            return False, seen
        bit = candidates & -candidates
        seen |= bit
        position = bit.bit_length() - 1
        current = owner.get(position)
        if current is None:
            owner[position] = group
            return True, seen
        ok, seen = _augment(adjacency, owner, current, seen)
        if ok:
            owner[position] = group
            return True, seen


def _suffix_feasible(group_masks, pool):
    """Return True if every group can receive a distinct position in ``pool``.

    Each group mask and ``pool`` are width-sized Python integer bitmaps.
    Kuhn augmenting paths are driven with a bitmap of visited positions so no
    sequence of 65,536 Python ints is ever materialised.  The DFS helper is
    module-level (not a nested closure) so its large bitmap temporaries are
    released by reference counting as soon as each check finishes instead of
    piling up in collectable closure cycles.
    """
    adjacency = [mask & pool for mask in group_masks]
    owner = {}  # position index -> suffix group currently matched to it
    for group in range(len(adjacency)):
        ok, _ = _augment(adjacency, owner, group, 0)
        if not ok:
            return False
    return True


def _lexicographic_assignment(group_masks, occupied, size):
    """Lexicographically smallest distinct position tuple, or ``None``.

    Groups are fixed in input order.  At each group the smallest candidate
    whose tentative choice still leaves a matchable suffix is selected, which
    is the standard greedy characterization of the lexicographically smallest
    completable tuple.
    """
    full = (1 << size) - 1
    pool = full & ~(occupied & full)
    chosen = 0
    assignment = []
    for i, mask in enumerate(group_masks):
        candidates = mask & pool & ~chosen
        picked = 0
        while candidates:
            bit = candidates & -candidates
            candidates ^= bit
            trial_pool = pool & ~(chosen | bit)
            if _suffix_feasible(group_masks[i + 1:], trial_pool):
                picked = bit
                break
        if not picked:
            return None
        chosen |= picked
        assignment.append(picked.bit_length() - 1)
    return tuple(assignment)


class AuditIterator:
    """Streaming, snapshot-pinned iterator over one closed revision range.

    The first ``next()`` selects a single committed view inside one read
    transaction, verifies that every version of ``[first, last]`` is still
    present and queryable, and copies the whole range into a private anonymous
    spill file.  The SQLite connection is released before the first record is
    returned, so a caller that pauses after the first item holds no database
    read mark: retirement, later edits and a zero-wait WAL truncate can all
    proceed in other processes.  Once the first record has been delivered the
    spill is the authoritative view, so later retirement cannot change what
    this audit returns.

    Records are read back one width-sized bitmap at a time; the iterator never
    materialises the range in the Python heap.  The spill is an anonymous
    temporary file (unlinked as soon as created), so ``close``/exhaustion and
    abnormal process exit all release the storage without caller cleanup and
    leave no staging name in the database directory.
    """

    def __init__(self, store, name, first, last):
        self._store = store
        self._db_path = store.path
        self.name = name
        self.first = first
        self.last = last
        self._total = last - first + 1
        self._spill = None
        self._closed = False
        self._delivered = 0

    def __iter__(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def _spill_dir(self):
        directory = os.path.dirname(os.path.abspath(self._db_path))
        return directory or None

    def _materialize(self):
        """Pin one committed view and copy it into the anonymous spill."""
        # isolation_level=None keeps the driver out of transaction control so
        # the explicit BEGIN below is the single read transaction for both
        # the presence check and the byte copy (same WAL snapshot).
        db = sqlite3.connect(self._db_path, timeout=5, isolation_level=None)
        spill = None
        try:
            db.execute('PRAGMA busy_timeout=5000')
            db.execute('BEGIN')
            present = [
                row[0]
                for row in db.execute(
                    'SELECT version FROM masks '
                    'WHERE name=? AND version>=? AND version<=? '
                    'ORDER BY version',
                    (self.name, self.first, self.last),
                )
            ]
            expected = list(range(self.first, self.last + 1))
            if present != expected:
                have = set(present)
                missing = next(
                    (version for version in expected if version not in have),
                    self.first,
                )
                raise KeyError((self.name, missing))

            spill = tempfile.TemporaryFile(
                mode='w+b',
                buffering=_AUDIT_SPILL_BUFFER,
                prefix='.masks-audit-',
                dir=self._spill_dir(),
            )
            for version, bitmap in db.execute(
                'SELECT version, bits FROM masks '
                'WHERE name=? AND version>=? AND version<=? '
                'ORDER BY version',
                (self.name, self.first, self.last),
            ):
                spill.write(_AUDIT_FRAME_HEADER.pack(version, len(bitmap)))
                spill.write(bitmap)
            spill.flush()
            spill.seek(0)
            self._spill = spill
            spill = None  # ownership transferred to the iterator
        finally:
            if spill is not None:
                spill.close()
            db.close()

    def __next__(self):
        if self._closed:
            raise StopIteration
        if self._spill is None:
            # Any KeyError (or database error) leaves this iterator unstarted
            # with all temporary resources released.
            self._materialize()
        header = self._spill.read(_AUDIT_FRAME_HEADER.size)
        if len(header) != _AUDIT_FRAME_HEADER.size:
            self.close()
            raise StopIteration
        version, length = _AUDIT_FRAME_HEADER.unpack(header)
        bitmap = self._spill.read(length)
        if len(bitmap) != length:
            self.close()
            raise RuntimeError('truncated audit spill record')
        self._delivered += 1
        if self._delivered >= self._total:
            # The last bitmap is already an independent bytes object; release
            # the spill before the final tuple reaches the caller.
            self.close()
        return version, bitmap

    def close(self):
        """Release the spill and every resource held by this audit.

        Idempotent; safe to call before the first ``next`` or after
        exhaustion.  The anonymous inode is reclaimed by the kernel even when
        the audit process is killed without calling this.
        """
        if self._closed:
            return
        self._closed = True
        spill = self._spill
        self._spill = None
        if spill is not None:
            spill.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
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
                CREATE TABLE IF NOT EXISTS publishes(
                    publish_no INTEGER PRIMARY KEY,
                    refs TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS requests(
                    request_id TEXT PRIMARY KEY,
                    params TEXT NOT NULL,
                    publish_no INTEGER NOT NULL,
                    positions TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS claim_positions(
                    publish_no INTEGER NOT NULL,
                    position INTEGER NOT NULL,
                    request_id TEXT NOT NULL,
                    group_index INTEGER NOT NULL,
                    PRIMARY KEY(publish_no, position));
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

    def audit(self, name, first, last):
        """Open a streaming audit of versions ``first..last`` of one mask.

        Returns a closeable iterator yielding ``(version, bitmap)`` in
        increasing version order; each ``bitmap`` is the fixed-width
        little-endian unsigned bitmap bytes for this store's width (bit 0 is
        the least significant bit).  The committed view is selected on the
        first ``next()``: if every version in the closed interval is not
        present and queryable then the first ``next()`` raises ``KeyError``.
        Parameter errors raise ``ValueError`` immediately.  At most 1024
        versions may be audited in one call.

        After the first record is delivered the audit keeps its own copied
        view, so pausing or retiring the interval later cannot change the
        bytes still to be delivered.
        """
        if not _valid_name(name):
            raise ValueError('invalid mask name')
        if type(first) is not int or first < 1:
            raise ValueError('invalid audit first version')
        if type(last) is not int or last < 1 or first > last:
            raise ValueError('invalid audit last version')
        if last - first + 1 > _AUDIT_VERSIONS_MAX:
            raise ValueError('audit interval exceeds 1024 versions')
        return AuditIterator(self, name, first, last)

    def retire(self, name, through):
        """Atomically retire queryable revisions of ``name`` up to ``through``.

        The current head revision and every revision referenced by a
        successfully committed publish are always retained.  Retired rows
        disappear from new audits, ``intersection()`` and ``publish()``;
        already-recorded claims keep replaying their stored result and audits
        that have passed their first record keep delivering their pinned
        view.  Returns the number of revisions newly retired by this call.

        Serialised against concurrent publications by the SQLite writer lock:
        a retire that commits first makes the referenced version unpublishable
        (``KeyError``); a publish that commits first pins its reference.
        """
        if not _valid_name(name):
            raise ValueError('invalid mask name')
        if type(through) is not int or through < 1:
            raise ValueError('invalid retire through version')

        with closing(self.connect()) as db, db:
            # One immediate write transaction makes the existence check, the
            # pin computation and the deletes a single atomic commit and
            # serialises us against concurrent publish/edit/retire writers.
            db.execute('BEGIN IMMEDIATE')

            if db.execute(
                'SELECT 1 FROM masks WHERE name=? LIMIT 1', (name,)
            ).fetchone() is None:
                raise KeyError(name)

            head = db.execute(
                'SELECT MAX(version) FROM masks WHERE name=?', (name,)
            ).fetchone()[0]

            # Every successful publish freezes exact references; all of them
            # stay queryable for claims and for the published combinations.
            pinned = set()
            for (refs_json,) in db.execute('SELECT refs FROM publishes'):
                for ref_name, version in json.loads(refs_json):
                    if ref_name == name:
                        pinned.add(version)

            candidates = [
                version
                for (version,) in db.execute(
                    'SELECT version FROM masks '
                    'WHERE name=? AND version<=? ORDER BY version',
                    (name, through),
                )
                if version != head and version not in pinned
            ]
            if candidates:
                db.executemany(
                    'DELETE FROM masks WHERE name=? AND version=?',
                    [(name, version) for version in candidates],
                )
            return len(candidates)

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

    def publish(self, expected, refs):
        """Freeze exact committed ``(name, version)`` refs as a new publish.

        ``expected`` is the publish number the caller last observed (0 before
        the first publish).  Returns the new publish number.  A stale
        ``expected`` or a losing concurrent publication raises ``Conflict``;
        a missing referenced version raises ``KeyError``; bad arguments raise
        ``ValueError``.  No state or publish number is consumed on failure.
        """
        if type(expected) is not int or expected < 0:
            raise ValueError('invalid expected publish number')
        try:
            ref_list = list(refs)
        except TypeError as exc:
            raise ValueError('invalid publish refs') from exc
        if not 1 <= len(ref_list) <= _GROUPS_MAX:
            raise ValueError('expected 1–32 mask references')
        parsed = []
        names = set()
        for item in ref_list:
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise ValueError('invalid mask reference')
            name, version = item
            if not _valid_name(name):
                raise ValueError('invalid mask name')
            if type(version) is not int or version <= 0:
                raise ValueError('invalid mask version')
            if name in names:
                raise ValueError('duplicate mask name in publish')
            names.add(name)
            parsed.append((name, version))
        refs_json = json.dumps(parsed, separators=(',', ':'), ensure_ascii=True)

        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            current = db.execute(
                'SELECT COALESCE(MAX(publish_no), 0) FROM publishes'
            ).fetchone()[0]
            if expected != current:
                raise Conflict('stale publish number')
            for name, version in parsed:
                row = db.execute(
                    'SELECT 1 FROM masks WHERE name=? AND version=?',
                    (name, version),
                ).fetchone()
                if row is None:
                    raise KeyError((name, version))
            publish_no = current + 1
            db.execute(
                'INSERT INTO publishes(publish_no, refs) VALUES (?, ?)',
                (publish_no, refs_json),
            )
            return publish_no

    def claim(self, request_id, groups):
        """Claim one distinct allowed position per group from the latest publish.

        Returns ``(publish_no, (position, ...))`` in group order for the
        lexicographically smallest completable assignment, or ``None`` when
        no complete assignment exists (nothing is occupied or recorded).  A
        successful ``request_id`` is idempotent for the same canonical group
        parameters; reusing it with different parameters raises ``Conflict``.
        """
        if not isinstance(request_id, str) or not 1 <= len(request_id) <= _REQUEST_ID_MAX:
            raise ValueError('invalid request id')

        # Materialise and validate the whole one-shot input before opening a
        # database connection.  While a caller-supplied iterable is paused the
        # claim therefore holds no transaction or lock, letting other
        # processes publish, claim and run a zero-wait WAL checkpoint.
        try:
            raw_groups = list(groups)
        except TypeError as exc:
            raise ValueError('invalid groups') from exc
        if not 1 <= len(raw_groups) <= _GROUPS_MAX:
            raise ValueError('expected 1–32 groups')

        normalized = []
        for group in raw_groups:
            if isinstance(group, (str, bytes)):
                raise ValueError('invalid group')
            try:
                names = list(group)
            except TypeError as exc:
                raise ValueError('invalid group') from exc
            if not 1 <= len(names) <= _NAMES_PER_GROUP_MAX:
                raise ValueError('expected 1–32 names per group')
            seen_names = set()
            for name in names:
                if not _valid_name(name):
                    raise ValueError('invalid mask name')
                if name in seen_names:
                    raise ValueError('duplicate mask name in group')
                seen_names.add(name)
            normalized.append(tuple(names))
        fingerprint = _canonical_params(normalized)

        with closing(self.connect()) as db, db:
            # One write transaction serialises the request check, publish
            # selection, occupancy read, assignment and registration so the
            # claim is atomic against every other claim/publish.
            db.execute('BEGIN IMMEDIATE')

            existing = db.execute(
                'SELECT params, publish_no, positions FROM requests '
                'WHERE request_id = ?',
                (request_id,),
            ).fetchone()
            if existing is not None:
                if existing[0] != fingerprint:
                    raise Conflict('request id reused with different groups')
                return existing[1], tuple(json.loads(existing[2]))

            publish = db.execute(
                'SELECT publish_no, refs FROM publishes ORDER BY publish_no DESC LIMIT 1'
            ).fetchone()
            if publish is None:
                raise KeyError('no published mask set')
            publish_no, refs_json = publish
            versions = dict(json.loads(refs_json))

            full = (1 << self.size) - 1
            name_masks = {}
            group_masks = []
            for names in normalized:
                allowed = full
                for name in names:
                    version = versions.get(name)
                    if version is None:
                        raise KeyError(name)
                    key = (name, version)
                    mask_bits = name_masks.get(key)
                    if mask_bits is None:
                        row = db.execute(
                            'SELECT bits FROM masks WHERE name=? AND version=?', key
                        ).fetchone()
                        if row is None:
                            raise KeyError(key)
                        mask_bits = int.from_bytes(row[0], 'little') & full
                        name_masks[key] = mask_bits
                    allowed &= mask_bits
                group_masks.append(allowed)

            occupied_bytes = bytearray((self.size + 7) // 8)
            for (position,) in db.execute(
                'SELECT position FROM claim_positions WHERE publish_no = ?',
                (publish_no,),
            ):
                occupied_bytes[position >> 3] |= 1 << (position & 7)
            occupied = int.from_bytes(occupied_bytes, 'little')

            assignment = _lexicographic_assignment(group_masks, occupied, self.size)
            if assignment is None:
                # Read-only outcome: rollback/ commit releases the lock and
                # neither occupancy nor a request record is persisted.
                return None

            db.execute(
                'INSERT INTO requests(request_id, params, publish_no, positions) '
                'VALUES (?, ?, ?, ?)',
                (
                    request_id,
                    fingerprint,
                    publish_no,
                    json.dumps(list(assignment), separators=(',', ':')),
                ),
            )
            db.executemany(
                'INSERT INTO claim_positions'
                '(publish_no, position, request_id, group_index) '
                'VALUES (?, ?, ?, ?)',
                [
                    (publish_no, position, request_id, index)
                    for index, position in enumerate(assignment)
                ],
            )
            return publish_no, assignment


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
