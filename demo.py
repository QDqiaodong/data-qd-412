import os
from pathlib import Path
import subprocess
import sys
import tempfile
from masks import Masks


def main():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / 'quality.sqlite'
        store = Masks(path)
        with store.batch() as edit:
            edit.update('signal', 0, [(0, 8, True)])
            edit.update('reference', 0, [(4, 12, True)])
        child = subprocess.run([sys.executable, '-B', __file__, 'exit', str(path)], timeout=6)
        assert child.returncode == 76
        store = Masks(path)
        assert store.intersection([('signal', 1), ('reference', 1)]) == (4, 5, 6, 7)
        with store.batch() as edit:
            assert edit.update('signal', 1, [(5, 7, False)]) == 2
        assert store.intersection([('signal', 2), ('reference', 1)]) == (4, 7)
        assert store.intersection([('signal', 1), ('reference', 1)]) == (4, 5, 6, 7)
        print('Exit 76 rolled back mask edit; old intersection (4, 5, 6, 7), new (4, 7)')


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'exit':
        with Masks(sys.argv[2]).batch() as edit:
            edit.update('signal', 1, [(0, 8, False)])
            os._exit(76)
    else:
        main()
