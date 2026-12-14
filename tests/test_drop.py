"""Tests for ``dvx drop`` (`dvx.drop`) — free a live artifact's local bytes
once a remote holds every object. See ``specs/drop-verified-local-copies.md``.

Fixtures build a real git repo with a real DVX cache (via ``add_to_cache``, so
object keys and ``.dir`` manifests are genuine) and inject a fake membership
function in place of a live remote, so the safety contract is exercised without
network or credentials.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from dvx.drop import (
    _allocated_size,
    _artifact_outs,
    _cache_path,
    _exclusive_size,
    _expand,
    execute,
    plan,
)


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "t@test")
    _git(repo, "config", "user.name", "T")
    (repo / ".dvc").mkdir()


def _add_file(repo: Path, rel: str, text: str) -> None:
    from dvx.cache import add_to_cache

    p = repo / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)
    add_to_cache(rel)


def _add_dir(repo: Path, rel: str, files: dict[str, str]) -> None:
    from dvx.cache import add_to_cache

    d = repo / rel
    d.mkdir(parents=True)
    for name, text in files.items():
        (d / name).write_text(text)
    add_to_cache(rel)


def _commit_dvc(repo: Path) -> None:
    dvc = [str(p.relative_to(repo)) for p in repo.rglob("*.dvc") if ".dvc/" not in str(p)]
    gi = [str(p.relative_to(repo)) for p in repo.rglob(".gitignore")]
    _git(repo, "add", *dvc, *gi)
    _git(repo, "commit", "-qm", "init")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A committed repo with a clean file artifact and a clean dir artifact."""
    r = tmp_path / "repo"
    _init_repo(r)
    monkeypatch.chdir(r)
    _add_file(r, "foo.txt", "hello foo\n")
    _add_dir(r, "d", {"a.txt": "alpha\n", "b.txt": "beta\n"})
    _commit_dvc(r)
    return r


def _objects(repo: Path, *dvc: str) -> set:
    """Expanded referenced-object set across the named ``.dvc`` files."""
    top = set()
    for f in dvc:
        for o in _artifact_outs(repo / f):
            top.add(o.top_key)
    keys, _unexp = _expand(top, repo, [None])
    return keys


def _membership(present: set):
    """A fake MembershipFn reporting exactly ``present`` as remote-held."""
    present = set(present)

    def fn(needed: set, remote) -> set:
        return set(needed) & present

    return fn


def _membership_by_remote(by_remote: dict):
    """A fake MembershipFn whose answer depends on which remote is queried."""

    def fn(needed: set, remote) -> set:
        return set(needed) & set(by_remote.get(remote, set()))

    return fn


def _pin_remote(repo: Path, dvc: str, name: str) -> None:
    """Set ``outs[0].remote`` on a ``.dvc`` file (as DVC records a pinned remote)."""
    import yaml

    p = repo / dvc
    data = yaml.safe_load(p.read_text())
    data["outs"][0]["remote"] = name
    p.write_text(yaml.safe_dump(data, sort_keys=False))


def _all(repo: Path) -> list[str]:
    return [str(p.relative_to(repo)) for p in repo.rglob("*.dvc") if ".dvc/" not in str(p)]


# ─── clean drop ────────────────────────────────────────────────────────────────

class TestCleanDrop:
    def test_file_and_dir_drop_and_restore_paths(self, repo):
        present = _objects(repo, "foo.txt.dvc", "d.dvc")
        plans = plan(
            ["foo.txt.dvc", "d.dvc"],
            repo_path=repo, override_remotes=[None], membership_fn=_membership(present),
            all_dvc_files=["foo.txt.dvc", "d.dvc"],
        )
        assert [(p.dvc_path, p.verdict) for p in plans] == [
            ("foo.txt.dvc", "drop"),
            ("d.dvc", "drop"),
        ]
        # The dir artifact references its manifest + both inner blobs (3 objects).
        d_plan = next(p for p in plans if p.dvc_path == "d.dvc")
        assert d_plan.total == 3

        execute(plans, repo_path=repo)

        # Workspace outputs gone, .dvc files kept, cache objects gone.
        assert not (repo / "foo.txt").exists()
        assert not (repo / "d").exists()
        assert (repo / "foo.txt.dvc").is_file()
        assert (repo / "d.dvc").is_file()
        assert sorted(_cache_path(repo, k).exists() for k in present) == [False, False, False, False]

    def test_workspace_only_keeps_cache(self, repo):
        present = _objects(repo, "foo.txt.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), workspace_only=True,
            all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert (p.verdict, p.cache_keys) == ("drop", [])
        execute(plans, repo_path=repo, workspace_only=True)
        assert not (repo / "foo.txt").exists()
        # The file's cache blob survives (workspace-only drop).
        (blob,) = present
        assert _cache_path(repo, blob).exists()

    def test_cache_only_keeps_workspace(self, repo):
        present = _objects(repo, "foo.txt.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), cache_only=True,
            all_dvc_files=["foo.txt.dvc"],
        )
        (p,) = plans
        execute(plans, repo_path=repo, cache_only=True)
        assert (repo / "foo.txt").is_file()
        (blob,) = present
        assert not _cache_path(repo, blob).exists()


# ─── fail-closed skips ──────────────────────────────────────────────────────────

class TestSkips:
    def test_missing_object_skips_with_count(self, repo):
        present = _objects(repo, "d.dvc")
        drop_one = sorted(present)[0]
        plans = plan(
            ["d.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present - {drop_one}),
            all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert p.verdict == "skip"
        assert p.reason == "1 object(s) not in <default> (push first)"
        # Nothing removed on a skip.
        execute(plans, repo_path=repo)
        assert (repo / "d").is_dir()

    def test_modified_output_not_in_remote_skips(self, repo):
        present = _objects(repo, "foo.txt.dvc")  # recorded version is backed up
        (repo / "foo.txt").write_text("locally edited, never added\n")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert p.verdict == "skip"
        assert p.reason == (
            "foo.txt modified since last add "
            "(current bytes not in remote; --discard-modified to force)"
        )

    def test_modified_output_older_version_in_remote_is_stale_drop(self, repo):
        from dvx.run.hash import compute_md5

        recorded = _objects(repo, "foo.txt.dvc")
        (repo / "foo.txt").write_text("an older committed version\n")
        current_key = compute_md5(repo / "foo.txt")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(recorded | {current_key}),
            all_dvc_files=["foo.txt.dvc"],
        )
        (p,) = plans
        assert p.verdict == "stale"

    def test_discard_modified_forces_drop(self, repo):
        present = _objects(repo, "foo.txt.dvc")
        (repo / "foo.txt").write_text("edited, nowhere else\n")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), discard_modified=True,
            all_dvc_files=["foo.txt.dvc"],
        )
        (p,) = plans
        assert p.verdict == "stale"

    def test_uncommitted_dvc_skips(self, repo, monkeypatch):
        # Add a third artifact but leave its .dvc untracked (uncommitted).
        _add_file(repo, "bar.txt", "bar\n")
        present = _objects(repo, "bar.txt.dvc")
        plans = plan(
            ["bar.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert p.verdict == "skip"
        assert p.reason == ".dvc uncommitted or modified (--allow-uncommitted to override)"

    def test_allow_uncommitted_overrides(self, repo):
        _add_file(repo, "bar.txt", "bar\n")
        present = _objects(repo, "bar.txt.dvc")
        plans = plan(
            ["bar.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), allow_uncommitted=True,
            all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert p.verdict == "drop"

    def test_git_tracked_output_skips(self, repo):
        # An output committed to git directly (not just its `.dvc`): dropping
        # the workspace copy would register as a git deletion, so skip it.
        _git(repo, "add", "-f", "foo.txt")
        _git(repo, "commit", "-qm", "track foo.txt in git too")
        present = _objects(repo, "foo.txt.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert p.verdict == "skip"
        assert p.reason == "git-tracked output(s): foo.txt"
        # Nothing removed on a skip.
        execute(plans, repo_path=repo)
        assert (repo / "foo.txt").is_file()

    def test_git_tracked_output_cache_only_still_drops(self, repo):
        # `-C` frees only the cache, never the workspace, so a git-tracked
        # output is no obstacle — its committed bytes stay on disk.
        _git(repo, "add", "-f", "foo.txt")
        _git(repo, "commit", "-qm", "track foo.txt in git too")
        present = _objects(repo, "foo.txt.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present), cache_only=True,
            all_dvc_files=["foo.txt.dvc"],
        )
        (p,) = plans
        assert p.verdict == "drop"
        execute(plans, repo_path=repo, cache_only=True)
        assert (repo / "foo.txt").is_file()
        (blob,) = present
        assert not _cache_path(repo, blob).exists()

    def test_unexpandable_manifest_skips(self, repo, monkeypatch):
        # A .dvc whose dir manifest is absent from cache and unfetchable.
        bogus = "deadbeef" * 4  # 32 hex
        (repo / "ghost.dvc").write_text(
            f"outs:\n- md5: {bogus}.dir\n  size: 1\n  nfiles: 1\n  path: ghost\n"
        )
        _git(repo, "add", "ghost.dvc")
        _git(repo, "commit", "-qm", "ghost")
        monkeypatch.setattr("dvx.cache._fetch_blob", lambda *a, **k: False)
        plans = plan(
            ["ghost.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(set()), all_dvc_files=_all(repo),
        )
        (p,) = plans
        assert p.verdict == "skip"
        assert p.reason == f"unexpandable manifest (1): {bogus}.dir"


# ─── shared cache object (clause 4) ─────────────────────────────────────────────

class TestSharedCache:
    def test_blob_shared_with_kept_artifact_survives(self, tmp_path, monkeypatch):
        r = tmp_path / "repo"
        _init_repo(r)
        monkeypatch.chdir(r)
        # d1 and d2 share an identical inner file → identical inner blob.
        _add_dir(r, "d1", {"shared.txt": "SAME\n", "only1.txt": "one\n"})
        _add_dir(r, "d2", {"shared.txt": "SAME\n", "only2.txt": "two\n"})
        _commit_dvc(r)

        shared_blob = _objects(r, "d1.dvc") & _objects(r, "d2.dvc")
        assert len(shared_blob) == 1  # exactly the shared inner file

        present = _objects(r, "d1.dvc")
        plans = plan(
            ["d1.dvc"], repo_path=r, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=_all(r),
        )
        (p,) = plans
        assert p.verdict == "drop"
        # The shared blob is NOT scheduled for cache deletion.
        assert shared_blob.isdisjoint(set(p.cache_keys))

        execute(plans, repo_path=r)
        (shared,) = shared_blob
        assert _cache_path(r, shared).exists()  # kept: d2 still links it
        assert not (r / "d1").exists()
        # d1's unique objects are gone.
        for k in present - shared_blob:
            assert not _cache_path(r, k).exists()

class TestPerOutputRemote:
    """Each output routes to its own pinned `remote:` when no -r override is given."""

    def _repo(self, tmp_path, monkeypatch):
        r = tmp_path / "repo"
        _init_repo(r)
        monkeypatch.chdir(r)
        _add_file(r, "pub.txt", "public data\n")       # default remote
        _add_file(r, "prv.txt", "private data\n")
        _pin_remote(r, "prv.txt.dvc", "private")        # pinned to `private`
        _commit_dvc(r)
        return r

    def test_each_output_checked_against_its_own_remote(self, tmp_path, monkeypatch):
        r = self._repo(tmp_path, monkeypatch)
        pub = _objects(r, "pub.txt.dvc")
        prv = _objects(r, "prv.txt.dvc")
        # `private` holds prv's bytes; the default remote holds pub's.
        fn = _membership_by_remote({None: pub, "private": prv})
        plans = plan(
            ["pub.txt.dvc", "prv.txt.dvc"], repo_path=r,
            override_remotes=None, membership_fn=fn, all_dvc_files=_all(r),
        )
        assert [(p.dvc_path, p.verdict, p.remote_label) for p in plans] == [
            ("pub.txt.dvc", "drop", "<default>"),
            ("prv.txt.dvc", "drop", "private"),
        ]

    def test_pinned_output_skips_when_only_default_holds_it(self, tmp_path, monkeypatch):
        r = self._repo(tmp_path, monkeypatch)
        pub = _objects(r, "pub.txt.dvc")
        prv = _objects(r, "prv.txt.dvc")
        # Everything lives on the default remote; `private` is empty.
        fn = _membership_by_remote({None: pub | prv, "private": set()})
        plans = plan(
            ["pub.txt.dvc", "prv.txt.dvc"], repo_path=r,
            override_remotes=None, membership_fn=fn, all_dvc_files=_all(r),
        )
        verdicts = {p.dvc_path: (p.verdict, p.reason) for p in plans}
        assert verdicts["pub.txt.dvc"] == ("drop", "")
        assert verdicts["prv.txt.dvc"] == ("skip", "1 object(s) not in private (push first)")

    def test_explicit_remote_override_ignores_pin(self, tmp_path, monkeypatch):
        r = self._repo(tmp_path, monkeypatch)
        pub = _objects(r, "pub.txt.dvc")
        prv = _objects(r, "prv.txt.dvc")
        # Override everything to the default remote, which holds both.
        fn = _membership_by_remote({None: pub | prv, "private": set()})
        plans = plan(
            ["prv.txt.dvc"], repo_path=r,
            override_remotes=[None], membership_fn=fn, all_dvc_files=_all(r),
        )
        (p,) = plans
        assert (p.verdict, p.remote_label) == ("drop", "<default>")


class TestKeptCacheClosed:
    def test_kept_unexpandable_fails_cache_closed(self, tmp_path, monkeypatch):
        r = tmp_path / "repo"
        _init_repo(r)
        monkeypatch.chdir(r)
        _add_file(r, "foo.txt", "foo\n")
        # A kept artifact with an unexpandable dir manifest.
        bogus = "abad1dea" * 4
        (r / "ghost.dvc").write_text(
            f"outs:\n- md5: {bogus}.dir\n  size: 1\n  nfiles: 1\n  path: ghost\n"
        )
        _commit_dvc(r)
        monkeypatch.setattr("dvx.cache._fetch_blob", lambda *a, **k: False)

        present = _objects(r, "foo.txt.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=r, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=_all(r),
        )
        (p,) = plans
        assert p.verdict == "drop"
        assert p.cache_keys == []
        assert p.reason == f"cache kept (unexpandable manifest {bogus}.dir in kept ghost.dvc)"


class TestStatusDropped:
    """`dvx status -R` relabels a remote-backed missing output as `dropped`."""

    def _dropped_repo(self, tmp_path, monkeypatch):
        r = tmp_path / "repo"
        _init_repo(r)
        monkeypatch.chdir(r)
        _add_file(r, "foo.txt", "hello\n")
        _commit_dvc(r)
        (r / "foo.txt").unlink()  # simulate a drop: workspace gone, .dvc kept
        return r

    def test_missing_but_remote_backed_becomes_dropped(self, tmp_path, monkeypatch):
        from dvx.cli.status import _reclassify_dropped

        r = self._dropped_repo(tmp_path, monkeypatch)
        present = _objects(r, "foo.txt.dvc")
        monkeypatch.setattr("dvx.drop.default_membership", lambda *a, **k: _membership(present))
        results = [{"path": "foo.txt.dvc", "status": "missing", "reason": "output missing"}]
        _reclassify_dropped(results, r)
        assert results == [{"path": "foo.txt.dvc", "status": "dropped", "reason": "in <default>"}]

    def test_missing_and_not_in_remote_stays_missing(self, tmp_path, monkeypatch):
        from dvx.cli.status import _reclassify_dropped

        r = self._dropped_repo(tmp_path, monkeypatch)
        monkeypatch.setattr("dvx.drop.default_membership", lambda *a, **k: _membership(set()))
        results = [{"path": "foo.txt.dvc", "status": "missing", "reason": "output missing"}]
        _reclassify_dropped(results, r)
        assert results[0]["status"] == "missing"

    def test_present_output_not_reclassified(self, tmp_path, monkeypatch):
        from dvx.cli.status import _reclassify_dropped

        r = self._dropped_repo(tmp_path, monkeypatch)
        (r / "foo.txt").write_text("hello\n")  # restore the workspace copy
        present = _objects(r, "foo.txt.dvc")
        monkeypatch.setattr("dvx.drop.default_membership", lambda *a, **k: _membership(present))
        # A present output would not be "missing" in practice, but guard anyway.
        results = [{"path": "foo.txt.dvc", "status": "missing", "reason": "output missing"}]
        _reclassify_dropped(results, r)
        assert results[0]["status"] == "missing"


# ─── byte accounting (APFS clone-aware) ─────────────────────────────────────────

def _reflink_supported(tmp_path: Path) -> bool:
    a = tmp_path / "_rl_a"
    b = tmp_path / "_rl_b"
    a.write_bytes(b"x" * 4096)
    rc = subprocess.run(
        ["cp", "--reflink=always", str(a), str(b)],
        capture_output=True,
    ).returncode
    a.unlink(missing_ok=True)
    b.unlink(missing_ok=True)
    return rc == 0


_BIG = b"abcd" * 65536  # 256 KiB, large enough to occupy real blocks


class TestByteSizing:
    def test_standalone_file_allocated_equals_exclusive(self, tmp_path):
        """A file sharing blocks with nothing: both measures == its allocation."""
        f = tmp_path / "solo.dat"
        f.write_bytes(_BIG)
        alloc = _allocated_size(f)
        assert alloc >= len(_BIG)
        assert _exclusive_size(f) == alloc

    def test_both_sides_count_a_clone_once(self, tmp_path, monkeypatch):
        """Default drop frees the content once: a cache blob that is a reflink
        clone of its workspace file contributes 0 (no double-count)."""
        if not _reflink_supported(tmp_path):
            pytest.skip("filesystem has no reflink/clone support")
        r = tmp_path / "repo"
        _init_repo(r)
        monkeypatch.chdir(r)
        (r / "big.dat").write_bytes(_BIG)
        from dvx.cache import add_to_cache
        add_to_cache("big.dat")
        _commit_dvc(r)

        key = _artifact_outs(r / "big.dat.dvc")[0].top_key
        blob = _cache_path(r, key)
        # Force the workspace file to share blocks with its cache blob (clone
        # from the read-only blob, which DVC stores 0444).
        (r / "big.dat").unlink()
        subprocess.run(
            ["cp", "--reflink=always", str(blob), str(r / "big.dat")], check=True,
        )

        present = _objects(r, "big.dat.dvc")
        plans = plan(
            ["big.dat.dvc"], repo_path=r, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=["big.dat.dvc"],
        )
        p = plans[0]
        assert p.verdict == "drop"
        assert p.cache_bytes == 0                        # cloned → nothing extra
        assert p.workspace_bytes == _allocated_size(r / "big.dat")
        assert p.workspace_bytes + p.cache_bytes < 2 * len(_BIG)  # not doubled

    def test_cache_only_frees_nothing_while_workspace_clone_kept(self, tmp_path, monkeypatch):
        """`-C` on a clone frees ~0: the kept workspace file still holds the blocks."""
        if not _reflink_supported(tmp_path):
            pytest.skip("filesystem has no reflink/clone support")
        r = tmp_path / "repo"
        _init_repo(r)
        monkeypatch.chdir(r)
        (r / "big.dat").write_bytes(_BIG)
        from dvx.cache import add_to_cache
        add_to_cache("big.dat")
        _commit_dvc(r)

        key = _artifact_outs(r / "big.dat.dvc")[0].top_key
        blob = _cache_path(r, key)
        (r / "big.dat").unlink()
        subprocess.run(
            ["cp", "--reflink=always", str(blob), str(r / "big.dat")], check=True,
        )

        present = _objects(r, "big.dat.dvc")
        plans = plan(
            ["big.dat.dvc"], repo_path=r, override_remotes=[None],
            membership_fn=_membership(present), all_dvc_files=["big.dat.dvc"],
            cache_only=True,
        )
        p = plans[0]
        assert (p.workspace_bytes, p.cache_bytes) == (0, 0)


# ─── kept-set scope (git-ignored exclusion + unexpandable culprit) ──────────────

class TestKeptSetScope:
    def test_without_ignored_filters_ignored_dvc(self, repo):
        """`without_ignored` drops git-ignored `.dvc` paths, keeps the rest."""
        from dvx.cache import without_ignored

        (repo / ".gitignore").write_text("tmp/\n")
        (repo / "tmp").mkdir()
        (repo / "tmp" / "scratch.dvc").write_text("outs: []\n")
        paths = ["foo.txt.dvc", "tmp/scratch.dvc", "d.dvc"]
        assert without_ignored(paths, repo) == ["foo.txt.dvc", "d.dvc"]

    def test_kept_universe_guards_symlink_hardlink_cache(self, repo):
        """Git-ignored `.dvc` are excluded only under reflink/copy; symlink or
        hardlink cache types keep them (scratch workspace shares the object)."""
        from dvx.cache import kept_dvc_files

        (repo / ".gitignore").write_text("tmp/\n")
        (repo / "tmp").mkdir()
        (repo / "tmp" / "scratch.dvc").write_text("outs: []\n")
        found = ["foo.txt.dvc", "tmp/scratch.dvc"]

        # Default (unset) and reflink/copy → exclude the ignored scratch file.
        assert kept_dvc_files(found, repo, []) == ["foo.txt.dvc"]
        assert kept_dvc_files(found, repo, ["reflink", "copy"]) == ["foo.txt.dvc"]
        # symlink / hardlink → keep everything (dropping a shared object would
        # dangle the scratch symlink/hardlink).
        assert kept_dvc_files(found, repo, ["symlink"]) == found
        assert kept_dvc_files(found, repo, ["reflink", "hardlink"]) == found

    def test_unexpandable_kept_manifest_names_culprit(self, repo):
        """A kept `.dvc` with an unexpandable `.dir` keeps the cache closed, and
        the skip reason names the offending `.dvc` and manifest (not a generic
        message)."""
        ghost_key = "0" * 32 + ".dir"
        (repo / "ghost.dvc").write_text(
            f"outs:\n- md5: {ghost_key}\n  size: 1\n  nfiles: 1\n  path: ghost\n"
        )
        present = _objects(repo, "foo.txt.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present),
            all_dvc_files=["foo.txt.dvc", "ghost.dvc"],
        )
        p = plans[0]
        assert p.verdict == "drop"
        assert p.cache_keys == []
        assert p.reason == f"cache kept (unexpandable manifest {ghost_key} in kept ghost.dvc)"

    def test_tracked_kept_manifest_still_protects_shared_cache(self, repo):
        """Sanity: a kept artifact that *is* expandable still constrains the
        cache (clause 4) — the fix narrows the kept-set, it doesn't disable it."""
        # Drop foo only; keep d. d's inner blobs must stay (they're d's), but
        # foo shares none with d, so foo's own blob is freeable.
        present = _objects(repo, "foo.txt.dvc", "d.dvc")
        plans = plan(
            ["foo.txt.dvc"], repo_path=repo, override_remotes=[None],
            membership_fn=_membership(present),
            all_dvc_files=["foo.txt.dvc", "d.dvc"],
        )
        p = plans[0]
        foo_key = next(iter(_objects(repo, "foo.txt.dvc")))
        assert p.verdict == "drop"
        assert p.cache_keys == [foo_key]
