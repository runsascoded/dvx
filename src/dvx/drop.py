"""``dvx drop`` — free a live artifact's local bytes once a remote holds every object.

git-annex's ``drop``: verify a remote has every object an artifact references,
then delete the workspace output **and** the artifact's cache objects, keeping
the ``.dvc`` file so ``dvx pull`` restores it. Fail-closed per artifact: an
artifact is dropped only when every safety clause holds, otherwise it is
skipped with a reason and the rest proceed. See
``specs/drop-verified-local-copies.md``.

The planner (:func:`plan`) is pure and ``repo_path``-parameterized, with an
injectable ``membership_fn`` so freshness/HEAD behavior can be faked in tests;
:func:`execute` performs the deletions a plan authorizes.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from dvx.comm import expand_dirs
from dvx.run.dvc_files import read_dvc_file
from dvx.run.hash import compute_file_size, compute_md5

# (needed_keys, remote_name) -> the subset of needed_keys that remote holds.
# ``remote_name`` is ``None`` for the default remote. Membership MUST be fresh
# (a listing taken in this run, or per-object HEADs) — never ``cache comm``'s
# cached ``.dvc/tmp/comm/`` listing (safety clause 3).
MembershipFn = Callable[[set, "str | None"], set]


@dataclass
class Out:
    """One ``outs`` entry of an artifact: a workspace path and its top object."""

    path: Path          # absolute workspace output path
    top_key: str        # cache key: md5, or md5+".dir" for a directory
    is_dir: bool
    recorded_md5: str   # bare md5 (no ".dir" suffix) as recorded in the .dvc
    size: int | None    # recorded size (bytes), if known


@dataclass
class ArtifactPlan:
    """The verdict for one ``.dvc`` file and what dropping it would remove."""

    dvc_path: str                               # repo-relative, for display
    outs: list[Out] = field(default_factory=list)
    verdict: str = "skip"                       # "drop" | "stale" | "skip"
    reason: str = ""                            # why skipped / why stale
    objects: list[str] = field(default_factory=list)      # expanded, sorted
    present: int = 0                            # objects in required remote(s)
    total: int = 0                              # objects required
    unexpandable: list[str] = field(default_factory=list)
    cache_keys: list[str] = field(default_factory=list)   # safe to delete
    workspace_bytes: int = 0
    cache_bytes: int = 0

    @property
    def dropped(self) -> bool:
        return self.verdict in ("drop", "stale")


# ─── object extraction ────────────────────────────────────────────────────────

def _artifact_outs(dvc_file: Path) -> list[Out]:
    """Parse a ``.dvc`` file's committed outputs into :class:`Out` records.

    Returns ``[]`` when the file has no output with a recorded md5 (a
    placeholder / not-yet-produced stage), which the planner treats as nothing
    to drop.
    """
    info = read_dvc_file(dvc_file)
    if info is None or not info.outs:
        return []
    outs: list[Out] = []
    for o in info.outs:
        if not o.md5:
            continue
        outs.append(
            Out(
                path=(dvc_file.parent / o.path).resolve(),
                top_key=f"{o.md5}.dir" if o.is_dir else o.md5,
                is_dir=o.is_dir,
                recorded_md5=o.md5,
                size=o.size,
            )
        )
    return outs


def _expand(top_keys: set, repo_path: Path, remotes: list) -> tuple[set, list]:
    """Expand ``.dir`` manifests among ``top_keys`` into their inner blobs.

    Returns ``(objects, unexpandable)``: the full referenced-object set, and
    any ``.dir`` keys whose manifest couldn't be found (children unknown).
    """
    refset = expand_dirs(dict.fromkeys(top_keys), repo_path, remotes)
    return set(refset.objects), list(refset.unexpandable)


# ─── git / filesystem helpers ──────────────────────────────────────────────────

def _is_committed_clean(dvc_rel: str, repo_path: Path) -> bool:
    """True iff ``dvc_rel`` is tracked by git and has no un/staged modifications."""
    r = subprocess.run(
        ["git", "status", "--porcelain", "--", dvc_rel],
        cwd=repo_path, capture_output=True, text=True, check=False,
    )
    if r.returncode != 0:
        return False
    # Empty porcelain output means tracked and unmodified. An untracked file
    # prints "?? path"; a modified one " M path"; both block a safe drop.
    return r.stdout.strip() == ""


def _cache_path(root: Path, key: str) -> Path:
    """Local cache path for an object key (``.dir`` suffix preserved)."""
    is_dir = key.endswith(".dir")
    h = key[:-4] if is_dir else key
    p = root / ".dvc" / "cache" / "files" / "md5" / h[:2] / h[2:]
    return p.with_name(p.name + ".dir") if is_dir else p


def _logical_size(path: Path) -> int:
    """Logical byte size of a file or directory tree (0 if absent)."""
    if not path.exists():
        return 0
    try:
        return compute_file_size(path)
    except (FileNotFoundError, ValueError):
        return 0


# ─── membership (default, real-remote) ─────────────────────────────────────────

_NON_LISTABLE = ("http", "https", "webdav", "webdavs")


def default_membership(repo_path: Path, fresh: bool = True) -> MembershipFn:
    """Build the real-remote :data:`MembershipFn`.

    Listable remotes (s3/r2/gs/ssh/local) answer from a single fresh recursive
    listing; non-listable ones (http/https) answer by per-object HEAD. Results
    are memoized per remote within the returned closure so one listing serves
    every artifact in the run.
    """
    from dvx.cache import _get_remote_odb, check_remote_cache_batch
    from dvx.comm import remote_objects

    listing_cache: dict = {}

    def membership(needed: set, remote: str | None) -> set:
        if not needed:
            return set()
        try:
            odb = _get_remote_odb(remote)
            protocol = getattr(odb.fs, "protocol", None)
            if isinstance(protocol, (list, tuple)):
                protocol = protocol[0] if protocol else None
        except Exception:
            protocol = None
        if protocol in _NON_LISTABLE:
            got = check_remote_cache_batch(list(needed), remote, progress=False)
            return {k for k, present in got.items() if present}
        if remote not in listing_cache:
            listing_cache[remote] = set(remote_objects(remote, repo_path=repo_path, fresh=fresh))
        return needed & listing_cache[remote]

    return membership


# ─── planner ────────────────────────────────────────────────────────────────

def plan(
    dvc_files: list[str],
    *,
    repo_path: Path,
    remotes: list,
    any_remote: bool = False,
    allow_uncommitted: bool = False,
    discard_modified: bool = False,
    workspace_only: bool = False,
    cache_only: bool = False,
    membership_fn: MembershipFn | None = None,
    all_dvc_files: list[str] | None = None,
) -> list[ArtifactPlan]:
    """Decide, per ``.dvc`` file, whether dropping is safe.

    Args:
        dvc_files: the targeted ``.dvc`` files (repo-relative or absolute).
        repo_path: repo root.
        remotes: required remotes (names; ``None`` = default remote). An object
            counts as backed up if it is in ANY of them (``any_remote``) or in
            ALL of them (otherwise).
        allow_uncommitted: permit dropping even when the ``.dvc`` is
            uncommitted/modified (clause 2).
        discard_modified: drop a modified output whose current bytes exist in
            no remote (clause 1). Dangerous; off by default.
        workspace_only / cache_only: restrict the drop to one side.
        membership_fn: freshness-checked membership (defaults to
            :func:`default_membership`).
        all_dvc_files: every workspace ``.dvc`` (for the shared-cache check,
            clause 4); defaults to ``dvc_files`` (treats only the targets as
            the kept universe — pass the full repo set for a real run).
    """
    repo_path = Path(repo_path).resolve()
    if membership_fn is None:
        membership_fn = default_membership(repo_path)

    plans: list[ArtifactPlan] = []
    for f in dvc_files:
        dvc_abs = Path(f)
        if not dvc_abs.is_absolute():
            dvc_abs = (repo_path / f).resolve()
        dvc_rel = _rel(dvc_abs, repo_path)
        plans.append(_plan_one(
            dvc_abs, dvc_rel, repo_path=repo_path, remotes=remotes,
            any_remote=any_remote, allow_uncommitted=allow_uncommitted,
            discard_modified=discard_modified, membership_fn=membership_fn,
        ))

    # Clause 4: a cache object shared with a kept (non-dropped) artifact must
    # survive. Compute the kept universe's referenced objects, then subtract.
    if not workspace_only:
        _assign_cache_keys(plans, repo_path=repo_path, remotes=remotes,
                           all_dvc_files=all_dvc_files or dvc_files)

    # Size accounting.
    for p in plans:
        if not p.dropped:
            continue
        if not cache_only:
            p.workspace_bytes = sum(_logical_size(o.path) for o in p.outs)
        if not workspace_only:
            p.cache_bytes = sum(
                _cache_path(repo_path, k).stat().st_size
                for k in p.cache_keys
                if _cache_path(repo_path, k).exists()
            )
    return plans


def _rel(path: Path, root: Path) -> str:
    try:
        return str(path.resolve().relative_to(root))
    except ValueError:
        return str(path)


def _plan_one(
    dvc_abs: Path,
    dvc_rel: str,
    *,
    repo_path: Path,
    remotes: list,
    any_remote: bool,
    allow_uncommitted: bool,
    discard_modified: bool,
    membership_fn: MembershipFn,
) -> ArtifactPlan:
    p = ArtifactPlan(dvc_path=dvc_rel)
    if not dvc_abs.exists():
        p.reason = "no such .dvc file"
        return p

    outs = _artifact_outs(dvc_abs)
    if not outs:
        p.reason = "no committed output (placeholder or empty)"
        return p
    p.outs = outs

    # Expand the referenced-object set (clause 3 needs every inner blob).
    objects, unexpandable = _expand({o.top_key for o in outs}, repo_path, remotes)
    p.objects = sorted(objects)
    p.total = len(objects)
    p.unexpandable = unexpandable
    if unexpandable:
        p.reason = f"unexpandable manifest ({len(unexpandable)}): " + ", ".join(unexpandable[:3])
        return p

    # Clause 2: committed & unmodified.
    if not allow_uncommitted and not _is_committed_clean(dvc_rel, repo_path):
        p.reason = ".dvc uncommitted or modified (--allow-uncommitted to override)"
        return p

    # Clause 3: every recorded object present in the required remote(s), fresh.
    present = _present_in_required(objects, remotes, any_remote, membership_fn)
    p.present = len(present)
    missing = objects - present
    if missing:
        where = _remotes_label(remotes)
        p.reason = f"{len(missing)} object(s) not in {where} (push first)"
        return p

    # Clause 1: workspace output matches the committed hash, or is itself backed up.
    stale = False
    for o in outs:
        if not o.path.exists():
            continue  # already freed on the workspace side; nothing to lose
        if compute_md5(o.path) == o.recorded_md5:
            continue  # clean
        # Differs from committed. Its current bytes are safe only if their
        # content hash is itself in the remote (an older committed version).
        cur = _current_content_key(o)
        backed_up = cur in _present_in_required({cur}, remotes, any_remote, membership_fn)
        if backed_up or discard_modified:
            stale = True
            continue
        p.reason = f"{_rel(o.path, repo_path)} modified since last add (current bytes not in remote; --discard-modified to force)"
        return p

    p.verdict = "stale" if stale else "drop"
    return p


def _current_content_key(o: Out) -> str:
    """Content key of the output as it is *now* on disk."""
    h = compute_md5(o.path)
    return f"{h}.dir" if o.path.is_dir() else h


def _present_in_required(
    objects: set, remotes: list, any_remote: bool, membership_fn: MembershipFn,
) -> set:
    """Objects satisfied by the required-remotes rule (ANY vs ALL)."""
    if not objects:
        return set()
    per_remote = [membership_fn(set(objects), r) for r in remotes]
    if any_remote:
        out: set = set()
        for s in per_remote:
            out |= s
        return out
    out = set(objects)
    for s in per_remote:
        out &= s
    return out


def _remotes_label(remotes: list) -> str:
    return ", ".join(r if r else "<default>" for r in remotes)


def _assign_cache_keys(
    plans: list[ArtifactPlan], *, repo_path: Path, remotes: list, all_dvc_files: list[str],
) -> None:
    """Fill each dropped plan's ``cache_keys`` with objects no kept artifact uses."""
    dropped_rel = {p.dvc_path for p in plans if p.dropped}
    kept_top: set = set()
    kept_unexpandable = False
    for f in all_dvc_files:
        dvc_abs = Path(f)
        if not dvc_abs.is_absolute():
            dvc_abs = (repo_path / f).resolve()
        if _rel(dvc_abs, repo_path) in dropped_rel:
            continue
        for o in _artifact_outs(dvc_abs):
            kept_top.add(o.top_key)
    kept_objects, unexp = _expand(kept_top, repo_path, remotes) if kept_top else (set(), [])
    kept_unexpandable = bool(unexp)

    for p in plans:
        if not p.dropped:
            continue
        if kept_unexpandable:
            # A kept manifest's members are unknown — can't prove a candidate
            # blob isn't one of them. Fail closed on the cache side only.
            p.cache_keys = []
            if p.reason:
                p.reason += "; "
            p.reason += "cache kept (a kept dir manifest is unexpandable)"
            continue
        p.cache_keys = sorted(set(p.objects) - kept_objects)


# ─── execution ────────────────────────────────────────────────────────────────

@dataclass
class DropResult:
    dvc_path: str
    workspace_removed: list[str] = field(default_factory=list)
    cache_removed: list[str] = field(default_factory=list)
    freed_bytes: int = 0


def execute(
    plans: list[ArtifactPlan], *, repo_path: Path,
    workspace_only: bool = False, cache_only: bool = False,
) -> list[DropResult]:
    """Perform the deletions each dropped plan authorizes. Leaves ``.dvc`` files
    and git untouched."""
    import shutil

    repo_path = Path(repo_path).resolve()
    results: list[DropResult] = []
    for p in plans:
        if not p.dropped:
            continue
        res = DropResult(dvc_path=p.dvc_path)
        if not cache_only:
            for o in p.outs:
                if o.path.is_dir():
                    shutil.rmtree(o.path)
                    res.workspace_removed.append(_rel(o.path, repo_path))
                elif o.path.exists():
                    o.path.unlink()
                    res.workspace_removed.append(_rel(o.path, repo_path))
            res.freed_bytes += p.workspace_bytes
        if not workspace_only:
            for key in p.cache_keys:
                cp = _cache_path(repo_path, key)
                if cp.exists():
                    cp.unlink()
                    res.cache_removed.append(key)
            res.freed_bytes += p.cache_bytes
        results.append(res)
    return results
