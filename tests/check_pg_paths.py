import ctypes
import sys
import tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'runtime'))
from postgres_paths import postgres_root

def drives():
    return ctypes.windll.kernel32.GetLogicalDrives()

before = drives()
with tempfile.TemporaryDirectory(prefix='中文 目录 ') as root:
    try:
        with postgres_root(root) as alias:
            assert str(alias).isascii()
            assert alias.samefile(root)
            (alias / 'marker').write_bytes(b'ok')
            assert (Path(root) / 'marker').read_bytes() == b'ok'
            with postgres_root(alias) as second:
                assert second.samefile(root)
                assert alias.drive != second.drive
            assert alias.samefile(root)
            raise InterruptedError
    except InterruptedError:
        pass
    assert drives() == before
with postgres_root(Path(sys.executable).anchor) as normal:
    assert normal == Path(sys.executable).anchor or str(normal) == Path(sys.executable).anchor
    assert drives() == before
print('PASS unicode, nested isolation, exception cleanup, ASCII passthrough')
