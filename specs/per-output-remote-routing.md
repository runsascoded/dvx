# Per-output `remote:` routing for `push` / `pull` / `run` auto-pull

Origin: fallout from `dvx drop` (2026-12-13, relayed from crashes/ctbk via the disky-m3 session). `dvx drop` (`a038c30cd`) now honors each output's pinned `outs[].remote` when verifying a remote holds its objects.

> **Status (2026-12-13): primary contract met.** Empirically, dvx's `push`/`pull`/`fetch` delegate to DVC-native transfer (`dvx.Repo.push/pull/fetch` → `self._repo.*`), which **already routes per-output `remote:`** — verified with a two-local-remote repo: `dvx push` sent each output to its pinned remote, `dvx pull` (no `-r`) restored both from their pins (`tests/test_per_output_remote.py::TestNativePushPull`). So the original premise (that dvx transfer ignores the pin) held only for dvx's **custom** paths:
> - `cache.materialize_targets` (`dvx run` auto-pull) — **fixed**: routes each output to `out.remote or remote`.
> - `cache.push_dir_inner_blobs` (dir-gap backfill) — **fixed**: groups blobs by each dir output's pinned remote.
> - **Residual (minor, not drop-critical):** the custom `-R ref` pull-to-cache (`pull_hashes`) and `-m/--meta-only` manifest fetch still use a single remote; a pinned output fetched *to cache at a historical ref* would use the default/`-r`, not the pin. The live-worktree `dvx pull` (DVC-native) is unaffected, so drop's "`dvx pull` restores, unchanged" contract holds. Left as a follow-up.

The original framing (kept for history): dvx's own transfer layer ignores the pin — `push`/`pull` take a single `-r/--remote` and route every object to it. (True only of the custom paths above; the main path is DVC-native and does route.)

## Why it matters

It breaks `drop`'s own contract ("`dvx pull TARGET` restores, unchanged"):

- crashes has 12 `njdot/data/portal/raw/<year>/*.csv.dvc` with `outs[].remote: private` (an S3/R2 bucket, creds in `.dvc/config.local`); the rest of `njdot/data` uses the default remote `public` (anonymous HTTP). After `dvx drop` frees a pinned CSV, a plain `dvx pull njdot/data` fetches from `public`, where those objects are **not** — restore fails. So does `dvx run`'s auto-pull of a dropped input (`executor.py` `_try_materialize_from_remote`).
- The workaround is `dvx pull -r private <file>` remembered per file. Ryan's standing ask is that dvx make this easy; a restore that needs the remote re-specified per file isn't easy.

This is the last blocker for crashes' *real* (non-dry) drop of the pinned CSVs.

## Rule

With no `-r` override, each object is transferred against the remote of the output that references it: its `outs[].remote` if set, else the default remote. `-r NAME` overrides for all objects (today's behavior). Applies to:

1. **`dvx push`** — group objects by their output's pinned remote; push each group to its remote. An output with no pin → default (or `-r`).
2. **`dvx pull`** (worktree and `-R/--ref` modes) and **`dvx fetch`** — same grouping on the fetch side.
3. **`dvx run` auto-pull** — `executor.py`'s `_try_materialize_from_remote` / `materialize_targets` must fetch a dropped/absent dep's objects from that dep's output remote, not the run's single `--remote`.

A `.dir` output's manifest and all its inner blobs route to the dir output's pinned remote (one pin covers the whole tree).

## Touch points

- `cache.py`: `get_transfer_status` / `get_transfer_status_at_ref` / `pull_hashes` / the push counterpart, and `materialize_targets` — currently take one `remote`. Add a per-object remote resolution keyed on the owning output's `outs[].remote` (parsed via `OutputInfo.remote`, already added in `a038c30cd`), with the passed `remote`/default as the fallback and `-r` as the hard override.
- `transfer.py`: unchanged CLI surface; `-r` becomes an override rather than the sole target.
- `executor.py`: thread the dep output's remote into the materialize call.

## Non-goals

- Changing the `.dvc` schema (DVC's `outs[].remote` is the source of truth).
- A new CLI flag — pins are declarative; `-r` already overrides.

## Tests

- `push` with two outputs pinned to different remotes uploads each to its own; a fake multi-remote ODB records which remote got which object.
- `pull` of a mixed target restores the pinned output from its remote and the default output from the default, in one invocation, no `-r`.
- `dvx run` of a stage whose dropped dep is pinned to remote B auto-pulls from B even when the run's `--remote` is A (or unset).
- `-r NAME` still forces every object to NAME regardless of pins.

## Acceptance

In crashes: `dvx drop -f njdot/data/portal/raw/2020` (one pinned CSV), then `dvx pull njdot/data/portal/raw/2020` with no `-r` restores it byte-identical from `private`. Then `dvx run` of a stage consuming it auto-pulls from `private`.
