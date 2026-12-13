"""``dvx drop`` — free a live artifact's local bytes once a remote holds every
object, keeping its ``.dvc`` so ``dvx pull`` restores it.

Thin CLI over :mod:`dvx.drop`. Dry by default (prints the plan, touches
nothing); ``-f`` executes. Fail-closed per artifact — see
``specs/drop-verified-local-copies.md``.
"""

from __future__ import annotations

import click

from dvx.gc import cache_link_types, format_size


def _resolve_override(remote: tuple, any_remote: bool) -> list | None:
    """The explicit required-remote override, or ``None`` for per-output routing.

    ``None`` lets each output require its own pinned ``remote:`` (else the
    default remote). ``-r NAME`` (repeatable) or ``--any-remote`` overrides that
    for every output.
    """
    try:
        from dvc.repo import Repo as DVCRepo

        with DVCRepo() as repo:
            names = list(dict(repo.config.get("remote", {})))
            default = repo.config.get("core", {}).get("remote")
    except Exception:
        names, default = [], None

    if remote:
        unknown = [r for r in remote if r not in names]
        if unknown:
            raise click.ClickException(f"unknown remote(s): {', '.join(unknown)}")
        return list(remote)
    if any_remote:
        if not names:
            raise click.ClickException("no remotes configured")
        return list(names)
    # No override: per-output pin, else the default remote. Only a hard error
    # if there's no default AND some output needs it (checked at plan time).
    if default is None and not names:
        raise click.ClickException("no default remote configured (use -r NAME)")
    return None


def _kept_dvc_files(all_found: list[str], root, link_types: list[str]) -> list[str]:
    """The kept-universe for cache safety (artifacts whose cache objects must be
    preserved).

    Excludes git-ignored `.dvc` (scratch under ``tmp/`` etc.) — but only under
    ``reflink``/``copy`` cache types, where a scratch workspace file has its own
    blocks, independent of the cache object. Under ``symlink``/``hardlink`` the
    workspace file *is* the cache object, so an ignored artifact's objects must
    stay kept or dropping a shared object would dangle its scratch copy. An unset
    `cache.type` (``[]``) is DVC's default reflink/copy — safe to exclude.
    """
    if {t.lower() for t in link_types} & {"symlink", "hardlink"}:
        return list(all_found)
    return _without_ignored(all_found, root)


def _without_ignored(paths: list[str], root) -> list[str]:
    """Drop git-ignored paths from ``paths``.

    So a scratch ``.dvc`` under an ignored dir (``tmp/``) isn't treated as a
    kept artifact. Returns ``paths`` unchanged if git can't answer (not a repo,
    git missing). ``git check-ignore`` echoes each ignored input verbatim.
    """
    if not paths:
        return paths
    import subprocess

    try:
        r = subprocess.run(
            ["git", "check-ignore", "--stdin"],
            input="\n".join(paths), cwd=root,
            capture_output=True, text=True, check=False,
        )
    except OSError:
        return paths
    if r.returncode not in (0, 1):  # 128: not a git repo / error — keep all
        return paths
    ignored = {line for line in r.stdout.splitlines() if line}
    return [p for p in paths if p not in ignored]


@click.command("drop")
@click.option("--allow-uncommitted", is_flag=True, help="Drop even when the `.dvc` is uncommitted/modified.")
@click.option("--any-remote", is_flag=True, help="An object is backed up if ANY required remote holds it (default: all).")
@click.option("-C", "--cache-only", is_flag=True, help="Free only the cache objects, keep the workspace output.")
@click.option("--discard-modified", is_flag=True, help="Drop a modified output whose current bytes are in no remote (lossy).")
@click.option("-f", "--force", is_flag=True, help="Execute the drop (default is a dry run).")
@click.option("-j", "--json", "as_json", is_flag=True, help="Machine-readable plan (objects, keys, sizes, skip reasons).")
@click.option("-n", "--dry", is_flag=True, help="Dry run: print the plan and touch nothing (the default without -f).")
@click.option("-r", "--remote", multiple=True, metavar="NAME", help="Remote(s) that must hold each object (repeatable; default: the default remote).")
@click.option("-W", "--workspace-only", is_flag=True, help="Free only the workspace output, keep the cache objects.")
@click.argument("targets", nargs=-1, required=True)
def drop(
    allow_uncommitted: bool,
    any_remote: bool,
    cache_only: bool,
    discard_modified: bool,
    force: bool,
    as_json: bool,
    dry: bool,
    remote: tuple,
    workspace_only: bool,
    targets: tuple,
) -> None:
    """Free TARGETS' local bytes once a remote verifiably holds every object.

    TARGETS are `.dvc` files, tracked output paths, or directories of either.
    Each artifact is checked independently and dropped only if it is committed,
    its workspace output matches the committed hash (or is itself backed up),
    and every object it references is present in the required remote(s). The
    `.dvc` file is left in place so `dvx pull TARGET` restores it.
    """
    from pathlib import Path

    from dvc.repo import Repo as DVCRepo

    from dvx.cache import find_dvc_files
    from dvx.drop import execute, plan

    if workspace_only and cache_only:
        raise click.ClickException("--workspace-only and --cache-only are mutually exclusive")

    try:
        root = Path(DVCRepo.find_root())
    except Exception as e:
        raise click.ClickException(f"not in a dvx/dvc repo: {e}") from e

    override = _resolve_override(remote, any_remote)

    dvc_files = find_dvc_files(list(targets))
    if not dvc_files:
        raise click.ClickException(f"no .dvc files found for: {', '.join(targets)}")
    # The kept-universe (artifacts whose cache objects must be preserved)
    # normally excludes git-ignored `.dvc` files: a stale scratch `.dvc` under
    # an ignored dir (e.g. tmp/) must not pin the whole cache closed — and if
    # its manifest is unexpandable it otherwise blocks every drop. Under a
    # symlink/hardlink cache type the exclusion is unsafe (scratch workspace
    # files share the cache object), so it's skipped. Explicit TARGETS are
    # unaffected (dropping an ignored path is the caller's choice).
    all_dvc_files = _kept_dvc_files(find_dvc_files(None), root, cache_link_types())

    try:
        plans = plan(
            dvc_files,
            repo_path=root,
            override_remotes=override,
            any_remote=any_remote,
            allow_uncommitted=allow_uncommitted,
            discard_modified=discard_modified,
            workspace_only=workspace_only,
            cache_only=cache_only,
            all_dvc_files=all_dvc_files,
        )
    except Exception as e:
        raise click.ClickException(str(e)) from e

    executing = force and not dry
    if executing:
        execute(plans, repo_path=root, workspace_only=workspace_only, cache_only=cache_only)

    if as_json:
        _emit_json(plans, executed=executing)
    else:
        _emit_text(plans, executed=executing)


def _emit_text(plans: list, *, executed: bool) -> None:
    verb_drop = "dropped" if executed else "would drop"
    ws_total = cache_total = 0
    for p in plans:
        if p.dropped:
            n = p.total
            noun = "object" if n == 1 else "objects"
            stale = " [stale]" if p.verdict == "stale" else ""
            click.echo(
                f"{verb_drop:<11} {p.dvc_path:<40} {n} {noun}  "
                f"{format_size(p.workspace_bytes + p.cache_bytes):>10}  "
                f"({p.remote_label} ✓ {p.present}/{p.total}){stale}"
            )
            ws_total += p.workspace_bytes
            cache_total += p.cache_bytes
        else:
            click.echo(f"{'skip':<11} {p.dvc_path:<40} {p.reason}")

    if ws_total or cache_total:
        verb_free = "freed" if executed else "would free"
        click.echo(
            f"{verb_free} {format_size(ws_total + cache_total)} "
            f"(workspace {format_size(ws_total)}, cache {format_size(cache_total)})"
        )
    else:
        click.echo("nothing to drop")


def _emit_json(plans: list, *, executed: bool) -> None:
    import json as _json

    out = {
        "executed": executed,
        "artifacts": [
            {
                "dvc": p.dvc_path,
                "verdict": p.verdict,
                "reason": p.reason,
                "remotes": p.remote_label,
                "outs": [str(o.path) for o in p.outs],
                "objects": p.objects,
                "present": p.present,
                "total": p.total,
                "cache_keys": p.cache_keys,
                "unexpandable": p.unexpandable,
                "workspace_bytes": p.workspace_bytes,
                "cache_bytes": p.cache_bytes,
            }
            for p in plans
        ],
    }
    click.echo(_json.dumps(out, indent=2))


cmd = drop
