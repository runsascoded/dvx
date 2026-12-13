"""`find_dvc_files(None)` scope — prune nested checkouts.

A nested git worktree / repo / submodule is its own DVC project with its own
cache root, so its `.dvc` files are not part of this repo's artifact set. They
must be pruned from the repo-wide scan — otherwise (e.g.) `dvx drop` treats
them as kept artifacts and their content-addressed objects pin this cache. See
``src/dvx/cache.py``.
"""

from __future__ import annotations

from pathlib import Path


def test_find_dvc_files_prunes_nested_worktrees_and_repos(tmp_path, monkeypatch):
    from dvx.cache import find_dvc_files

    root = tmp_path / "repo"
    (root / ".dvc").mkdir(parents=True)
    (root / ".git").mkdir()                      # this repo's .git (a dir)
    (root / "a.dvc").write_text("outs: []\n")
    (root / "sub").mkdir()
    (root / "sub" / "b.dvc").write_text("outs: []\n")

    # Nested git worktree: `.git` is a FILE pointing at the main gitdir.
    wt = root / "wt" / "x"
    wt.mkdir(parents=True)
    (wt / ".git").write_text("gitdir: /elsewhere/.git/worktrees/x\n")
    (wt / "c.dvc").write_text("outs: []\n")

    # Nested repo / submodule: `.git` is a DIR.
    nested = root / "nested"
    nested.mkdir()
    (nested / ".git").mkdir()
    (nested / "d.dvc").write_text("outs: []\n")

    # A `.dvc` under the internal .dvc/ dir must also be skipped.
    (root / ".dvc" / "tmp").mkdir()
    (root / ".dvc" / "tmp" / "e.dvc").write_text("outs: []\n")

    monkeypatch.chdir(root)
    found = {Path(p).name for p in find_dvc_files(None)}
    assert found == {"a.dvc", "b.dvc"}
