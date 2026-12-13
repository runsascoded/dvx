"""Per-output ``remote:`` routing for transfer paths.

DVC-native ``dvx push``/``pull`` route each output to its pinned
``outs[].remote`` on their own; dvx's custom ``materialize_targets`` (run
auto-pull) must do the same. See ``specs/per-output-remote-routing.md`` and
``specs/drop-verified-local-copies.md``.

The first test exercises the real push/pull machinery against two local-dir
remotes; the rest drive ``materialize_targets`` over a hand-built cache/remote
layout (no network).
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def _dvx(repo: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["dvx", *args], cwd=repo, capture_output=True, text=True)


def _blob_rel(md5: str) -> str:
    return f"files/md5/{md5[:2]}/{md5[2:]}"


@pytest.fixture
def two_remote_repo(tmp_path):
    """A dvx repo with two local-dir remotes (A=default, B) and no data yet."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "t@test")
    _git(repo, "config", "user.name", "T")
    subprocess.run(["dvx", "init", "--no-scm"], cwd=repo, capture_output=True, check=True)
    (repo / "remoteA").mkdir()
    (repo / "remoteB").mkdir()
    subprocess.run(["dvx", "remote", "add", "-d", "A", str(repo / "remoteA")], cwd=repo, capture_output=True, check=True)
    subprocess.run(["dvx", "remote", "add", "B", str(repo / "remoteB")], cwd=repo, capture_output=True, check=True)
    return repo


def _md5(repo: Path, dvc: str) -> str:
    data = yaml.safe_load((repo / dvc).read_text())
    return data["outs"][0]["md5"]


class TestNativePushPull:
    def test_push_and_pull_route_per_output_remote(self, two_remote_repo):
        repo = two_remote_repo
        (repo / "pub.txt").write_text("public bytes\n")
        (repo / "prv.txt").write_text("private bytes\n")
        assert _dvx(repo, "add", "pub.txt").returncode == 0
        assert _dvx(repo, "add", "prv.txt").returncode == 0

        # Pin prv to remote B.
        d = yaml.safe_load((repo / "prv.txt.dvc").read_text())
        d["outs"][0]["remote"] = "B"
        (repo / "prv.txt.dvc").write_text(yaml.safe_dump(d, sort_keys=False))
        _git(repo, "add", "-A")
        _git(repo, "commit", "-qm", "init")

        pub_md5 = _md5(repo, "pub.txt.dvc")
        prv_md5 = _md5(repo, "prv.txt.dvc")

        assert _dvx(repo, "push").returncode == 0
        # pub routed to A, prv routed to B — each remote holds exactly its own.
        assert (repo / "remoteA" / _blob_rel(pub_md5)).is_file()
        assert not (repo / "remoteA" / _blob_rel(prv_md5)).exists()
        assert (repo / "remoteB" / _blob_rel(prv_md5)).is_file()
        assert not (repo / "remoteB" / _blob_rel(pub_md5)).exists()

        # Drop local copies, then pull with no -r: both restore from their pins.
        import shutil
        shutil.rmtree(repo / ".dvc" / "cache")
        (repo / "pub.txt").unlink()
        (repo / "prv.txt").unlink()

        assert _dvx(repo, "pull").returncode == 0
        assert (repo / "pub.txt").read_text() == "public bytes\n"
        assert (repo / "prv.txt").read_text() == "private bytes\n"


class TestMaterializeRouting:
    """``materialize_targets`` fetches a pinned output from its own remote."""

    def _setup(self, repo: Path, pinned_remote: str | None):
        from dvx.run.hash import compute_md5

        (repo / "d.txt").write_text("payload\n")
        md5 = compute_md5(repo / "d.txt")
        # Place the blob ONLY in remote B's store, not the local cache or A.
        blob = repo / "remoteB" / _blob_rel(md5)
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.write_text("payload\n")
        out = {"md5": md5, "size": 8, "path": "d.txt"}
        if pinned_remote:
            out["remote"] = pinned_remote
        (repo / "d.txt.dvc").write_text(yaml.safe_dump({"outs": [out]}, sort_keys=False))
        (repo / "d.txt").unlink()  # force a fetch
        return md5

    def test_pinned_output_materialized_from_its_remote(self, two_remote_repo, monkeypatch):
        repo = two_remote_repo
        self._setup(repo, pinned_remote="B")
        monkeypatch.chdir(repo)
        from dvx.cache import materialize_targets

        # remote=None → the output's pin (B) must be used, not the default (A).
        ok, missing = materialize_targets(["d.txt.dvc"], remote=None)
        assert (ok, missing) == (True, [])
        assert (repo / "d.txt").read_text() == "payload\n"

    def test_unpinned_output_absent_from_default_is_missing(self, two_remote_repo, monkeypatch):
        repo = two_remote_repo
        md5 = self._setup(repo, pinned_remote=None)  # blob only in B, no pin
        monkeypatch.chdir(repo)
        from dvx.cache import materialize_targets

        # No pin, default remote A lacks it → reported missing (not found in B).
        ok, missing = materialize_targets(["d.txt.dvc"], remote=None)
        assert ok is False
        assert missing == [md5]
