import os
import sqlite3
import tempfile
import tracemalloc
import unittest
from pathlib import Path

from masks import Masks


def build_revisions(store, name, count, size, batch=128):
    """Cumulative distinct revisions: revision v enables position v-1."""
    for lo in range(1, count + 1, batch):
        hi = min(lo + batch - 1, count)
        with store.batch() as edit:
            for version in range(lo, hi + 1):
                edit.update(name, version - 1, [(version - 1, version, True)])


def bitmap(version, width):
    return ((1 << version) - 1).to_bytes((width + 7) // 8, 'little')


class AuditTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.db = self.temp / 'masks.sqlite'
        self.store = Masks(self.db, size=256)
        build_revisions(self.store, 'signal', 20, 256)

    def tearDown(self):
        self._temp.cleanup()

    def test_audit_streams_ordered_fixed_width_bitmaps(self):
        audit = self.store.audit('signal', 3, 7)
        self.assertTrue(hasattr(audit, 'close'))
        self.assertIs(iter(audit), audit)
        records = list(audit)
        self.assertEqual([v for v, _ in records], list(range(3, 8)))
        width_bytes = 256 // 8
        for version, data in records:
            self.assertIsInstance(data, bytes)
            self.assertEqual(len(data), width_bytes)
            self.assertEqual(data, bitmap(version, 256))
        # Exhaustion releases the iterator.
        self.assertTrue(audit._closed)
        with self.assertRaises(StopIteration):
            next(audit)
        audit.close()  # idempotent

    def test_audit_validation(self):
        bad = [
            ('', 1, 2), ('x' * 65, 1, 2), (123, 1, 2), (None, 1, 2),
            ('signal', 0, 2), ('signal', -1, 2), ('signal', True, 2),
            ('signal', 1, 0), ('signal', 3, 2), ('signal', 1.0, 4),
            ('signal', 1, 1025),
        ]
        for args in bad:
            with self.subTest(args=args):
                with self.assertRaises(ValueError):
                    self.store.audit(*args)

    def test_missing_version_raises_on_first_next_and_cleans_up(self):
        self.store.retire('signal', 5)  # deletes 1..5 except head/pins
        audit = self.store.audit('signal', 1, 10)
        with self.assertRaises(KeyError) as ctx:
            next(audit)
        self.assertEqual(ctx.exception.args[0], ('signal', 1))
        audit.close()

    def test_audit_view_pinned_after_retirement_and_pause(self):
        audit = self.store.audit('signal', 1, 10)
        version0, first = next(audit)
        self.assertEqual((version0, first), (1, bitmap(1, 256)))
        # Retire the whole range while the audit is paused after its first.
        retired = self.store.retire('signal', 10)
        # head v20 is outside the range; no publishes: 1..10 all deleted.
        self.assertEqual(retired, 10)
        rest = list(audit)
        self.assertEqual([v for v, _ in rest], list(range(2, 11)))
        for version, data in [(1, first), *rest]:
            self.assertEqual(data, bitmap(version, 256))
        self.assertTrue(audit._closed)
        # The retired versions are gone for newcomers.
        with self.assertRaises(KeyError):
            self.store.intersection([('signal', 3)])

    def test_close_during_pause_releases_spill(self):
        audit = self.store.audit('signal', 1, 10)
        next(audit)
        spill = audit._spill
        self.assertIsNotNone(spill)
        audit.close()
        self.assertTrue(spill.closed)
        self.assertIsNone(audit._spill)

    def test_two_overlapping_audits_independent(self):
        a = self.store.audit('signal', 1, 10)
        b = self.store.audit('signal', 5, 15)
        self.assertEqual(next(a)[0], 1)
        self.assertEqual(next(b)[0], 5)
        self.assertEqual([v for v, _ in a], list(range(2, 11)))
        self.assertEqual([v for v, _ in b], list(range(6, 16)))


class RetireTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.db = self.temp / 'masks.sqlite'
        self.store = Masks(self.db, size=64)
        build_revisions(self.store, 'signal', 30, 64)

    def tearDown(self):
        self._temp.cleanup()

    def test_retire_unknown_name_and_bad_args(self):
        with self.assertRaises(KeyError):
            self.store.retire('ghost', 10)
        for through in (0, -3, True, 1.5, '10'):
            with self.assertRaises(ValueError):
                self.store.retire('signal', through)
        with self.assertRaises(ValueError):
            self.store.retire('', 1)
        with self.assertRaises(ValueError):
            self.store.retire('y' * 65, 1)

    def test_retire_keeps_head_and_all_published_refs(self):
        # One publish freezes at most one version per name; pin several
        # historical versions of 'signal' across successive publishes.
        self.store.publish(0, [('signal', 2)])
        self.store.publish(1, [('signal', 7)])
        self.store.publish(2, [('signal', 12)])
        count = self.store.retire('signal', 30)
        # 30 revisions; head v30 always kept; pinned {2,7,12} kept.
        self.assertEqual(count, 30 - 1 - 3)
        remaining = [
            row[0] for row in sqlite3.connect(self.db).execute(
                'SELECT version FROM masks WHERE name=? ORDER BY version',
                ('signal',))
        ]
        self.assertEqual(set(remaining), {2, 7, 12, 30})
        for version in (2, 7, 12, 30):
            self.assertTrue(self.store.intersection([('signal', version)]))
        with self.assertRaises(KeyError):
            self.store.intersection([('signal', 3)])
        # Idempotent re-run retires nothing.
        self.assertEqual(self.store.retire('signal', 30), 0)

    def test_retire_before_publish_blocks_reference(self):
        self.assertEqual(self.store.retire('signal', 5), 5)
        with self.assertRaises(KeyError):
            self.store.publish(0, [('signal', 3)])

    def test_publish_before_retire_pins_reference(self):
        self.store.publish(0, [('signal', 3)])
        self.assertEqual(self.store.retire('signal', 10), 9)
        # v3 pinned; head v30 untouched (through 10); v10 deleted.
        self.assertTrue(self.store.intersection([('signal', 3)]))
        with self.assertRaises(KeyError):
            self.store.intersection([('signal', 10)])

    def test_claim_replay_survives_retirement(self):
        self.store.publish(0, [('signal', 2)])
        first = self.store.claim('request-1', [['signal']])
        self.assertEqual(first, (1, (0,)))
        # 30 revisions: head v30 and publish-pinned v2 survive -> 28 retired.
        self.assertEqual(self.store.retire('signal', 30), 28)
        replay = self.store.claim('request-1', [['signal']])
        self.assertEqual(replay, first)

    def test_zero_wait_truncate_succeeds_without_active_audit(self):
        audit = self.store.audit('signal', 1, 30)
        for _ in audit:
            pass
        conn = sqlite3.connect(str(self.db), timeout=0, isolation_level=None)
        conn.execute('PRAGMA busy_timeout=0')
        busy = conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]
        conn.close()
        self.assertEqual(busy, 0)


class AuditMemoryTests(unittest.TestCase):
    def test_1024_by_65536_heap_growth_under_768_kib(self):
        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / 'big.sqlite'
            store = Masks(db, size=65536)
            build_revisions(store, 'signal', 1024, 65536, batch=256)
            tracemalloc.start(25)
            try:
                base = tracemalloc.get_traced_memory()[0]
                audit = store.audit('signal', 1, 1024)
                checked = 0
                for version, data in audit:
                    self.assertEqual(len(data), 8192)
                    self.assertEqual(data, bitmap(version, 65536))
                    checked += 1
                    del data
                self.assertEqual(checked, 1024)
                _current, peak = tracemalloc.get_traced_memory()
                growth = peak - base
                self.assertLessEqual(growth, 768 * 1024,
                                     f'heap growth {growth} > 768 KiB')
            finally:
                tracemalloc.stop()


if __name__ == '__main__':
    unittest.main()
