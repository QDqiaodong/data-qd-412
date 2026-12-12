# Durable detector quality masks

Scientific clients mark positions usable through interval edits to integer bit masks. SQLite WAL stores every immutable mask version. Updates compare against the last committed revision and a batch can update multiple masks atomically. `intersection()` returns positions common to the requested exact historical revisions from one read transaction. A mask begins with no enabled positions. History is retained indefinitely; mask width immutable, at most 65,536 positions.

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
