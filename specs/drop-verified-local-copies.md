# `dvx drop`: free a live artifact's local bytes once a remote holds every object

> **Status (2026-12-13):** core implemented on branch `drop`.
> - `dvx drop` (`932fdd4d1`): planner + CLI + safety clauses 1–4, 12 tests.
> - Per-output `remote:` routing (`a038c30cd`): each output verified against
>   its own pinned remote, else the default; `-r`/`--any-remote` override.
> - `dvx status -R/--check-remote` (`eac2b5212`): relabels remote-backed
>   `missing` outputs as `dropped` (flag-gated; status stays offline by default).
> - Per-output restore landed (`219552de1`, `specs/per-output-remote-routing.md`):
>   `push`/`pull`/`fetch` route per-output `remote:` (DVC-native), and `dvx run`
>   auto-pull + the dir-gap backfill now honor the pin too — so drop's "pull
>   restores, unchanged" contract holds for pinned outputs without `-r`.
> - APFS-exclusive byte accounting landed: freed bytes use `ATTR_CMNEXT_PRIVATESIZE`
>   so a cache blob that is a reflink clone of its workspace file isn't
>   double-counted (default drop = workspace allocation + cache *exclusive*;
>   `-W`/`-C` report the dropped side's exclusive bytes). Fallback to allocated
>   size off darwin.
> - HTTP membership (`-r` against an http/https remote) now closes its aiohttp
>   session (no more `Unclosed client session` noise on keyless HEAD checks).
> - Kept-set scope fix: git-ignored `.dvc` files (e.g. scratch under `tmp/`) are
>   excluded from the kept-universe, so a stale scratch `.dvc` with an
>   unexpandable manifest no longer pins the whole cache closed; and when the
>   cache *is* kept for an unexpandable kept manifest, the reason names the
>   culprit `.dvc` + manifest. The exclusion is guarded: under a
>   `symlink`/`hardlink` `cache.type` the scratch workspace file *is* the cache
>   object, so ignored `.dvc` stay kept (an unset type is DVC's default
>   reflink/copy — safe to exclude).
> - Nested-checkout pruning: `find_dvc_files(None)` (the repo-wide scan) now
>   skips any subdir with a `.git` file/dir (nested worktree / submodule / repo)
>   — each is its own DVC project with its own cache, so its `.dvc` must not
>   pin this cache. (General fix; also correct for repo-wide push/pull/gc.)
>   Surfaced by ctbk: 11 `wt/` worktrees were pinning 661 shared objects.
> - **Acceptance done (ctbk, live):** `dvx drop -f -r ctbk-ro s3` freed 2.6 GB
>   (workspace 991.5 MB, cache 1.6 GB): 2331 outputs dropped, 3 skips. By `du`,
>   `s3/` 1.0 GB → 10 MB and `.dvc/cache` 3.0 GB → 598 MB; free disk 24 GB → 28 GB.
>   Restore verified: `dvx pull -r ctbk-ro s3/ctbk/stations/meta_hists/in_202504.parquet
>   s3/ctbk/normalized/201406` ("4 file(s) fetched, 3 file(s) added") — file md5
>   matches its `.dvc`, the dir's two files sum to its `.dvc` size (21367020), and
>   `dvx status` reports Fresh: 2, Stale: 0.
> - **Deferred:** the crashes `njdot/data` acceptance run (gated on Ryan's typed
>   go in that session); the `-R ref`/`-m meta-only` cache-fetch helpers still
>   single-remote (noted in the routing spec).

Origin: disky m3 laptop cleanup, 2026-12-12. The laptop is down to ~8 GiB free, and Ryan wants more project data living in the cloud (worked on via Batch / devboxes) rather than on the laptop. Two candidates are DVX-tracked and already pushed:

- crashes `njdot/data`: 1,290 tracked NJDOT zips, 1.27 GiB exclusive. The local DVX cache is only 22 MiB, so the workspace files are the only local copies. Default remote `public` (anonymous HTTP, `crashes-data.hccs.dev`); writes go to `r2`.
- ctbk `s3/` (`s3/ctbk/{aggregated,csvs,normalized,stations}`, `s3/tripdata`: 2,334 `.dvc` files) and `.dvc/cache`: ≤ 3.2 GiB together. The two share 765 MiB of APFS clones, so freeing either alone frees little. Remote `r2` (`s3://ctbk/.dvc`).

## What's missing

`dvx cache comm local <remote> workspace` answers "is every object these artifacts reference in the remote?", and `dvx gc --safe` deletes only *unreferenced* cache blobs. Nothing removes a *live* artifact's local bytes (its workspace output **and** its cache objects) after checking the remote has them, while keeping its `.dvc` file so `dvx pull` restores it. Today that's a hand-rolled script: comm, then `rm` workspace outputs, then `rm` cache blobs, with no check that the workspace copy is the committed version. A modified-but-not-re-added output would be lost.

This is git-annex's `drop`: the remote copy is verified, then the local copy goes.

## CLI

```
dvx drop [OPTIONS] TARGETS...
```

TARGETS are `.dvc` files, tracked output paths, or directories containing either (recursively, with the same stage-scope rules as workspace discovery: no ignored scratch fixtures or nested independent repos; see `live-cache-gc-audit.md`).

Options:
- `-n/--dry` (also the default without `-f`): print the plan and touch nothing.
- `-f/--force`: execute.
- `-r/--remote NAME` (repeatable), `--any-remote`: which remote(s) must hold each object (default: the default remote). For an HTTP remote that can't be listed, per-object HEAD requests.
- `-j/--json`: machine-readable plan: per artifact, every object key, local paths, byte counts, and why anything is skipped.
- `-W/--workspace-only`, `-C/--cache-only`: drop just one side (default both; APFS clones mean only both frees the bytes).

## Safety contract (fail closed per artifact)

Drop an artifact only if all of the following hold. Otherwise skip it, with the reason, and keep going:

1. **Clean, or a known version:** the workspace output matches the `.dvc` file's hash (re-hash, or a trustworthy stat-cache hit). If it doesn't, hash it anyway. If that hash is in the remote (an older committed version, which crashes found for 85 of 87 differing `njdot/data` outputs), the local bytes are backed up: drop it and report it as `stale (older version in remote)`. Content that exists nowhere else is skipped unless `--discard-modified` is passed. That covers crashes' other 2, which are stale regenerations of committed outputs.
2. **Committed:** the `.dvc` file is committed and unmodified, or `--allow-uncommitted` is passed. A drop must leave a state that `git` plus `dvx pull` can rebuild.
3. **Fully remote, checked fresh:** every object is present in the required remote(s): the file's md5, or a `.dir` manifest plus every entry in it. If a manifest is unexpandable, the artifact is skipped (same rule as `gc --safe`). Membership must come from a listing taken in this run or from per-object HEADs, never from `cache comm`'s cached listing under `.dvc/tmp/comm/`. In crashes on 12/12 that cached listing reported 17 objects missing from R2 that a fresh listing showed were there; a stale listing can as easily show objects that have since been deleted. Also, `cache comm -F` fails in the dvx source venv with "s3 is supported, but requires 'dvc-s3' to be installed": the fresh path needs `dvc-s3` among dvx's dependencies (or an extra that installs it).
4. **Not shared with a kept artifact:** don't delete a cache object that another non-dropped, checked-out artifact still links to. Workspace files are separate paths, so only the cache side needs this check.

Executing removes the workspace output (file or tree) and the artifact's cache objects. The `.dvc` file is left as is, and no git changes are made.

## Status and restore

- `dvx status` should report a dropped output as **dropped** (absent, `.dvc` intact, present in a remote) rather than as a deleted/modified output. Otherwise every drop looks like data loss.
- `dvx pull TARGET` restores, unchanged. A crashes restore needs no credentials (public remote).
- Downstream stages whose inputs are dropped: `dvx run` should `pull` missing inputs that are in a remote, or fail with a "dropped; `dvx pull` it" message, never "missing dependency".

## Output

A summary like `cache comm`'s, then per-artifact lines:

```
would drop  njdot/data/2001.dvc        41 files   38.2 MiB  (r2 ✓ 41/41)
skip        njdot/data/2023.dvc        modified since last add
skip        s3/ctbk/stations.dvc       2 objects not in r2 (push first)
would free  1.27 GiB (workspace 1.27 GiB, cache 22 MiB)
```

Bytes freed should be reported as APFS-exclusive where available (`ATTR_CMNEXT_PRIVATESIZE`), since cache ↔ workspace clones make apparent sizes double-count.

## Tests

- A clean pushed file artifact and a `.dir` artifact are dropped, and both the workspace and cache bytes are gone; `dvx pull` restores byte-identical outputs.
- A modified output, an uncommitted `.dvc`, an object missing from the remote, and an unexpandable manifest each skip only that artifact, with their exact reasons.
- A cache object shared with a kept artifact survives.
- `dvx status` reports `dropped` exactly for dropped outputs.
- HTTP remote: membership by HEAD (a mocked server), no listing.

## Acceptance (real data)

Run `dvx drop -n njdot/data` in crashes and `dvx drop -n s3` in ctbk: the plans must show zero unbacked objects before anyone runs `-f`. disky m3 measures the `df` delta after the real runs.
