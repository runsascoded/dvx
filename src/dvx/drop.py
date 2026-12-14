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

import os as _os
import subprocess
import sys as _sys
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
    remote: str | None  # this output's pinned `remote:` (None = default remote)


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
    remote_label: str = ""                      # required remote(s), for display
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
                remote=o.remote,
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


def _git_tracked_outs(outs: list[Out], repo_path: Path) -> list[str]:
    """Repo-relative paths of ``outs`` that git also tracks directly.

    A DVX output is normally git-ignored; one that is *also* committed to git
    (its own bytes, not just the ``.dvc``) must not be dropped on the workspace
    side — ``rm``/``rmtree`` would register as a git deletion. ``git ls-files``
    lists tracked files, so a file output appears under its own path and a
    directory output under the tracked files beneath it; either case marks the
    output as git-tracked.
    """
    if not outs:
        return []
    rels = [_rel(o.path, repo_path) for o in outs]
    r = subprocess.run(
        ["git", "ls-files", "-z", "--", *rels],
        cwd=repo_path, capture_output=True, text=True, check=False,
    )
    if r.returncode != 0:
        return []
    tracked = [t for t in r.stdout.split("\0") if t]
    hit: list[str] = []
    for rel in rels:
        prefix = rel.rstrip("/") + "/"
        if any(t == rel or t.startswith(prefix) for t in tracked):
            hit.append(rel)
    return hit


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


# ─── on-disk byte accounting (APFS clone-aware) ─────────────────────────────────
#
# DVX reflinks cache objects and workspace outputs to each other (shared APFS
# blocks), so summing their logical sizes double-counts. Two measures:
#   * allocated: actual blocks a file/tree occupies (st_blocks), shared or not —
#     what is freed when *every* clone of that content is deleted.
#   * exclusive: APFS ATTR_CMNEXT_PRIVATESIZE — blocks referenced by no other
#     file, i.e. what deleting *this path alone* frees (≈0 for a clone whose twin
#     survives).
# Default drop (both sides) frees the content once: workspace allocated + cache
# exclusive (≈0 for clones, full for an independent cache copy). `-W`/`-C` free
# only one side, so each uses that side's exclusive size. See
# specs/drop-verified-local-copies.md.

_ATTR_BIT_MAP_COUNT = 5
_ATTR_CMNEXT_PRIVATESIZE = 0x00000008
_FSOPT_ATTR_CMN_EXTENDED = 0x00000020

if _sys.platform == "darwin":
    import ctypes as _ctypes
    import struct as _struct

    class _attrlist(_ctypes.Structure):
        _fields_ = [
            ("bitmapcount", _ctypes.c_ushort),
            ("reserved", _ctypes.c_uint16),
            ("commonattr", _ctypes.c_uint32),
            ("volattr", _ctypes.c_uint32),
            ("dirattr", _ctypes.c_uint32),
            ("fileattr", _ctypes.c_uint32),
            ("forkattr", _ctypes.c_uint32),
        ]

    try:
        _libc = _ctypes.CDLL("libc.dylib", use_errno=True)
    except OSError:
        _libc = None
else:
    _libc = None


def _private_size_file(path: Path) -> int | None:
    """APFS exclusive (not-shared-with-clones) allocated bytes for a file.

    ``None`` off darwin or on any failure, so callers fall back to allocated
    size.
    """
    if _libc is None:
        return None
    al = _attrlist(_ATTR_BIT_MAP_COUNT, 0, 0, 0, 0, 0, _ATTR_CMNEXT_PRIVATESIZE)
    buf = _ctypes.create_string_buffer(64)
    rc = _libc.getattrlist(
        _ctypes.c_char_p(_os.fspath(path).encode()), _ctypes.byref(al),
        buf, _ctypes.c_size_t(len(buf)), _ctypes.c_ulong(_FSOPT_ATTR_CMN_EXTENDED),
    )
    if rc != 0:
        return None
    return _struct.unpack("<Q", buf.raw[4:12])[0]


def _alloc1(path: Path) -> int:
    """Allocated bytes of a single file (st_blocks·512, else logical)."""
    try:
        st = path.stat()
    except OSError:
        return 0
    blocks = getattr(st, "st_blocks", None)
    return blocks * 512 if blocks is not None else st.st_size


def _allocated_size(path: Path) -> int:
    """Blocks a file or tree occupies (0 if absent); clones counted at full."""
    if not path.exists():
        return 0
    if path.is_dir():
        return sum(_alloc1(p) for p in path.rglob("*") if p.is_file())
    return _alloc1(path)


def _exclusive_size(path: Path) -> int:
    """Bytes freed by deleting this path alone: APFS private size where
    available, else allocated (0 if absent)."""
    if not path.exists():
        return 0
    if path.is_dir():
        return sum(_exclusive_size(p) for p in path.rglob("*") if p.is_file())
    ps = _private_size_file(path)
    return ps if ps is not None else _alloc1(path)


# ─── membership (default, real-remote) ─────────────────────────────────────────

_NON_LISTABLE = ("http", "https", "webdav", "webdavs")


def default_membership(repo_path: Path | None, fresh: bool = True) -> MembershipFn:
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

def _req_remotes(out: Out, override: list | None) -> list:
    """The remote(s) that must hold ``out``'s objects.

    An explicit ``-r/--remote`` / ``--any-remote`` override (``override``)
    applies to every output; otherwise each output requires its own pinned
    ``remote:`` (if set) else the default remote — the same per-output routing
    DVC records in ``outs[].remote``. See safety clause 3.
    """
    if override is not None:
        return override
    return [out.remote] if out.remote else [None]


def plan(
    dvc_files: list[str],
    *,
    repo_path: Path,
    override_remotes: list | None = None,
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
        override_remotes: an explicit required-remote list (names; ``None``
            element = default remote) that overrides every output's pinned
            ``remote:``. ``None`` (the default) routes each output to its own
            pin, else the default remote. An object counts as backed up if it
            is in ANY required remote (``any_remote``) or in ALL of them.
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
            dvc_abs, dvc_rel, repo_path=repo_path, override=override_remotes,
            any_remote=any_remote, allow_uncommitted=allow_uncommitted,
            discard_modified=discard_modified, cache_only=cache_only,
            membership_fn=membership_fn,
        ))

    # Clause 4: a cache object shared with a kept (non-dropped) artifact must
    # survive. Compute the kept universe's referenced objects, then subtract.
    if not workspace_only:
        _assign_cache_keys(plans, repo_path=repo_path, override=override_remotes,
                           all_dvc_files=all_dvc_files or dvc_files)

    # Size accounting (APFS clone-aware; see the byte-accounting helpers above).
    for p in plans:
        if not p.dropped:
            continue
        if not cache_only:
            # Workspace freed: when both sides drop, the content's full
            # allocation (cache blobs are clones of these, freed with them);
            # workspace-only, the exclusive bytes (≈0 if the kept cache is a
            # clone).
            p.workspace_bytes = sum(
                (_exclusive_size(o.path) if workspace_only else _allocated_size(o.path))
                for o in p.outs
            )
        if not workspace_only:
            # Cache freed: exclusive bytes only — a cache blob cloned to a
            # (deleted or kept) workspace file frees nothing extra; an
            # independent copy frees its full size.
            p.cache_bytes = sum(
                _exclusive_size(_cache_path(repo_path, k)) for k in p.cache_keys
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
    override: list | None,
    any_remote: bool,
    allow_uncommitted: bool,
    discard_modified: bool,
    cache_only: bool,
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

    # An output can be committed to git directly (its own bytes, not just the
    # `.dvc`). Dropping the workspace copy would then register as a git
    # deletion, so skip — unless we're only freeing the cache (`-C`), which
    # leaves the workspace untouched.
    if not cache_only:
        tracked = _git_tracked_outs(outs, repo_path)
        if tracked:
            p.reason = "git-tracked output(s): " + ", ".join(tracked[:3])
            return p

    # Expand + check each output against its own required remote(s), since
    # different outputs of one stage can pin different remotes (clause 3).
    objects: set = set()
    present: set = set()
    missing_remotes: set = set()
    all_remotes: set = set()
    for o in outs:
        req = _req_remotes(o, override)
        all_remotes.add(_remotes_label(req))
        o_objs, unexp = _expand({o.top_key}, repo_path, req)
        objects |= o_objs
        p.unexpandable.extend(unexp)
        o_present = _present_in_required(o_objs, req, any_remote, membership_fn)
        present |= o_present
        if o_objs - o_present:
            missing_remotes.add(_remotes_label(req))
    p.objects = sorted(objects)
    p.total = len(objects)
    p.present = len(present)
    p.remote_label = ", ".join(sorted(all_remotes))

    if p.unexpandable:
        p.reason = f"unexpandable manifest ({len(p.unexpandable)}): " + ", ".join(p.unexpandable[:3])
        return p

    # Clause 2: committed & unmodified.
    if not allow_uncommitted and not _is_committed_clean(dvc_rel, repo_path):
        p.reason = ".dvc uncommitted or modified (--allow-uncommitted to override)"
        return p

    # Clause 3: every recorded object present in its required remote(s), fresh.
    missing = objects - present
    if missing:
        where = ", ".join(sorted(missing_remotes))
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
        # content hash is itself in the output's remote (an older version).
        req = _req_remotes(o, override)
        cur = _current_content_key(o)
        backed_up = cur in _present_in_required({cur}, req, any_remote, membership_fn)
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
    plans: list[ArtifactPlan], *, repo_path: Path, override: list | None, all_dvc_files: list[str],
) -> None:
    """Fill each dropped plan's ``cache_keys`` with objects no kept artifact uses."""
    dropped_rel = {p.dvc_path for p in plans if p.dropped}
    kept_objects: set = set()
    unexp_source: tuple[str, str] | None = None   # (kept .dvc rel, unexpandable key)
    for f in all_dvc_files:
        dvc_abs = Path(f)
        if not dvc_abs.is_absolute():
            dvc_abs = (repo_path / f).resolve()
        rel = _rel(dvc_abs, repo_path)
        if rel in dropped_rel:
            continue
        # Expand each kept output against its own remote (manifests usually
        # resolve from the local cache; the remote is the fallback).
        for o in _artifact_outs(dvc_abs):
            o_objs, o_unexp = _expand({o.top_key}, repo_path, _req_remotes(o, override))
            kept_objects |= o_objs
            if o_unexp and unexp_source is None:
                unexp_source = (rel, o_unexp[0])

    for p in plans:
        if not p.dropped:
            continue
        if unexp_source is not None:
            # A kept manifest's members are unknown — can't prove a candidate
            # blob isn't one of them. Fail closed on the cache side only, and
            # name the culprit so it can be investigated (e.g. a stale scratch
            # `.dvc`).
            src, key = unexp_source
            p.cache_keys = []
            note = f"cache kept (unexpandable manifest {key} in kept {src})"
            p.reason = f"{p.reason}; {note}" if p.reason else note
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
