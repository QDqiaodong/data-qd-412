# Durable detector quality masks

Scientific clients mark positions usable through interval edits to integer bit masks. SQLite WAL stores every immutable mask version. Updates compare against the last committed revision and a batch can update multiple masks atomically. `intersection()` returns positions common to the requested exact historical revisions from one read transaction. A mask begins with no enabled positions. Versions not explicitly retired remain queryable forever; mask width is immutable and at most 65,536 positions.

Python 3.11 with SQLite. The synthetic example interrupts a child transaction, reopens and commits a different update, preserving the historical intersection `(4,5,6,7)` and returning `(4,7)` for the newer mask.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

## Published mask sets

`publish(expected, refs)` freezes 1–32 distinct `(name, version)` references to exact committed mask versions as the next publish number (starting at 1; the first call uses `expected=0`). `expected` is the publish number the caller last observed; a stale value or a losing concurrent publication raises `Conflict`, a missing referenced version raises `KeyError`, and bad arguments raise `ValueError`. A failed publish changes nothing and consumes no number. Later mask revisions never alter a published combination because claims resolve names through the publish's frozen versions.

```python
store.publish(0, [('wide', 1), ('narrow', 1)])          # -> 1
store.publish(1, [('wide', 1), ('narrow', 2)])          # -> 2
```

## Sampling claims

`claim(request_id, groups)` consumes a finite one-shot iterable of 1–32 groups; each group is a sequence of 1–32 distinct mask names. After all input is collected, one atomic write transaction selects the latest publish and assigns each group the smallest position allowed by every mask in that group, choosing the lexicographically smallest tuple among all completable assignments with no position reused across groups or across requests within the same publish. Occupancy is tracked separately per publish number.

It returns `(publish_no, (position, ...))` in group order, or `None` when no complete assignment exists (nothing is occupied and no request is recorded). A request id (1–64 characters) is idempotent for the same canonical parameters — group order matters, name order inside a group does not — and a replay returns the originally committed result even after reopening the database or a newer publish. Reusing an id with different parameters raises `Conflict`. A publish without a requested name (or no publish at all) raises `KeyError`; malformed input raises `ValueError`.

Input is fully validated and materialised before any database connection is opened, so a paused iterable holds no transaction or lock: other processes can publish, claim and run a zero-wait `PRAGMA wal_checkpoint(TRUNCATE)` while input is still being supplied. The bitmap matching works at width 65,536 with 32 dense groups while keeping the traced Python heap growth of the claim path well under 2 MiB.

## Auditing a revision range

`audit(name, first, last)` returns a closeable iterator over the closed positive-integer interval `[first, last]` (at most 1024 versions). Parameter mistakes raise `ValueError` immediately. The committed view is selected on the first `next()`: if every version in the interval exists and is queryable then iteration starts with `(version, bitmap)` in increasing version order, otherwise the first `next()` raises `KeyError((name, missing_version))`. Each `bitmap` is the exact fixed-length unsigned little-endian blob of this store's width (`ceil(size/8)` bytes; position 0 is the least significant bit).

The first fetch copies the whole verified view into a private anonymous spill file streamed in width-sized records, then closes the database read transaction before yielding the first record. Consequently:

- once the first record is delivered, pausing for any time or retiring the interval later cannot change the bytes still delivered — the audit always reads its original view;
- a paused audit holds no SQLite connection or WAL read mark, so retirement, edits and a zero-wait WAL truncate from another process all proceed;
- Python heap growth for a 65,536-wide, 1024-version audit stays around 150 KiB under `tracemalloc` (limit 768 KiB), because bitmaps are read one at a time and released by the caller;
- `close()` (or exhaustion) releases the spill; the spill is unlinked immediately, so killing the audit process needs no caller cleanup and leaves no staging file in the database directory.

```python
audit = store.audit('signal', 1025, 2048)
with audit:                      # also usable as a context manager
    for version, bitmap in audit:
        verify(version, bitmap)  # bytes of exactly ceil(size/8)
```

## Online retirement

`retire(name, through)` atomically retires (deletes) every queryable revision of `name` with `version <= through` and returns the number newly retired. `through` is a positive integer and name validation matches the other APIs (`ValueError` on bad arguments); an unknown mask name raises `KeyError`. Two classes of revision are always retained:

1. the current head revision (`MAX(version)` of the name, even if `through` reaches it);
2. every revision referenced by any successfully committed `publish`, across all publish numbers.

After a successful retirement, new `audit()` calls, `intersection()` and `publish()` treat retired versions as nonexistent (`KeyError`). Already-recorded claims still replay their stored `(publish_no, positions)` result, and audits that have delivered their first record keep serving the pinned bytes from their spill. Subsequent edits keep advancing from the retained current head, so version numbers never reuse a deleted revision.

Retirement and publication are serialized by the SQLite writer lock and take effect in actual commit order: a retire committed first makes the referenced version unpublishable (`publish` raises `KeyError`); a publish committed first pins its reference so the following retire keeps it.

```python
store.retire('signal', 2048)   # -> 2046 with head v2048 and published v2 kept
store.retire('signal', 2048)  # -> 1 later, after v2049 became head and v2048 is unpinned
```

A recommended compaction sequence after retirement is an independent zero-wait `PRAGMA wal_checkpoint(TRUNCATE)`, then `VACUUM`; only audits still in flight retain their own spilled bytes, and once they close (or their process exits) the space is reclaimed. Existing databases created by earlier versions open unchanged — the schema is only extended with `CREATE TABLE IF NOT EXISTS`, and all previous operations keep working.
