# Per-output `remote:` routing for `push` / `pull` / `run` auto-pull

Origin: fallout from `dvx drop` (2026-12-13, relayed from crashes/ctbk via the disky-m3 session). `dvx drop` (`a038c30cd`) now honors each output's pinned `outs[].remote` when verifying a remote holds its objects. But dvx's own transfer layer (`src/dvx/cli/transfer.py`, `src/dvx/cache.py`) ignores that pin: `push`/`pull` take a single `-r/--remote` and route *every* object to it (default remote when unset). DVC records the pin; dvx doesn't act on it.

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
