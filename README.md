# Durable detector quality masks

Scientific clients mark positions usable through interval edits to integer bit masks. SQLite WAL stores every immutable mask version. Updates compare against the last committed revision and a batch can update multiple masks atomically. `intersection()` returns positions common to the requested exact historical revisions from one read transaction. A mask begins with no enabled positions. History is retained indefinitely; mask width immutable, at most 65,536 positions.

Python 3.11 with SQLite. The synthetic example interrupts a child transaction, reopens and commits a different update, preserving the historical intersection `(4,5,6,7)` and returning `(4,7)` for the newer mask.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
