from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import unittest
from demo import main
from masks import Conflict, Masks


class MaskTests(unittest.TestCase):
    def test_process_exit_and_historical_intersection(self):
        main()

    def test_one_concurrent_revision_wins(self):
        with tempfile.TemporaryDirectory() as temp:
            store = Masks(Path(temp) / 'mask')
            def write(n):
                try:
                    with store.batch() as edit:
                        edit.update('signal', 0, [(n, n + 1, True)])
                    return n
                except Conflict:
                    return None
            with ThreadPoolExecutor(max_workers=2) as pool:
                result = list(pool.map(write, (4, 7)))
            self.assertEqual(result.count(None), 1)
            self.assertEqual(store.intersection([('signal', 1)]), tuple(n for n in result if n is not None))

    def test_invalid_batch_rolls_back_previous_edit(self):
        with tempfile.TemporaryDirectory() as temp:
            store = Masks(Path(temp) / 'mask', 8)
            with self.assertRaises(ValueError), store.batch() as edit:
                edit.update('signal', 0, [(0, 8, True)])
                edit.update('reference', 0, [(0, 9, True)])
            with self.assertRaises(KeyError):
                store.intersection([('signal', 1)])
