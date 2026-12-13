"""`get_artifact_hash_cached` directory cache invalidation.

The directory hash cache keyed only on the max *file* mtime, so removing a
non-newest file (or adding an older one) left the key unchanged and returned a
stale hash. Reported from nj-crashes: a dir of 21 parquet files plus 21
zero-byte `.tmp` leftovers; deleting the `.tmp` files changed neither the max
file mtime nor the total size, so `status` kept reporting the old 42-entry
manifest. See ``src/dvx/run/status.py``.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest


@pytest.fixture
def status(tmp_path, monkeypatch):
    from dvx.run import status as st

    db = st.ArtifactStatusDB(db_path=tmp_path / "status.db")
    monkeypatch.setattr(st, "_default_db", db)
    return st


def _entry_hash(p: Path) -> str:
    """A hash that depends on the directory's *set* of files, so removing one
    changes it — the property the cache must not mask."""
    names = sorted(q.name for q in p.rglob("*") if q.is_file())
    return "H:" + ",".join(names)


class TestDirHashCacheInvalidation:
    def test_removing_non_newest_file_recomputes(self, status, tmp_path):
        d = tmp_path / "d"
        d.mkdir()
        old = d / "old.tmp"
        old.write_text("")                 # zero-byte, and made oldest below
        new = d / "data.parquet"
        new.write_bytes(b"x" * 100)
        os.utime(old, (1_000_000, 1_000_000))   # never the max file mtime
        os.utime(new, (2_000_000, 2_000_000))

        h1, _s1, cached1 = status.get_artifact_hash_cached(d, _entry_hash)
        assert (h1, cached1) == ("H:data.parquet,old.tmp", False)

        # Remove the oldest, zero-byte file: max *file* mtime and total size are
        # both unchanged — only the directory's own mtime advances.
        old.unlink()

        h2, _s2, cached2 = status.get_artifact_hash_cached(d, _entry_hash)
        assert cached2 is False              # must recompute, not hit the stale key
        assert h2 == "H:data.parquet"

    def test_unchanged_dir_still_hits_cache(self, status, tmp_path):
        d = tmp_path / "d"
        d.mkdir()
        (d / "a.txt").write_bytes(b"a" * 10)
        (d / "b.txt").write_bytes(b"b" * 20)

        _h1, _s1, cached1 = status.get_artifact_hash_cached(d, _entry_hash)
        assert cached1 is False
        _h2, _s2, cached2 = status.get_artifact_hash_cached(d, _entry_hash)
        assert cached2 is True               # nothing changed → cache hit
