# BUG-0294: an engine knob set in the environment that did not parse was ignored without a word (FIXED)

**Status:** **FIXED 2026-12-10.** Left open by BUG-0290 ("Environment knobs
read through `env_u64` still fall back without a word") and by the
error-handling review's area L; measured on a release binary of branch
`b0291` (public main `e2d236d4` plus BUG-0291's startup check), 2026-12-10.
**Severity:** low. The seven knobs are RocksDB tuning (`FLINT_BG_JOBS`,
`FLINT_SUBCOMPACTIONS`, `FLINT_LEVEL_BASE_MB`, `FLINT_WRITE_BUFFER_MB`,
`FLINT_MANIFEST_MAX_MB`, `FLINT_STATS_DUMP_SEC`, `FLINT_ROCKS_STATS`), set
through `node-env` and documented in `self-hosting.md`. A malformed one left
the engine on its default: no data at risk, but a seat tuned for a write load
ran untuned, and nothing said so.
**Area:** `flint-storage` (`rocks.rs`, `env_u64`) and `flint-server`'s start.

## What happens

- **`env_u64` read each knob as `std::env::var(k).ok().and_then(|v|
  v.parse().ok())`,** the shape BUG-0290 removed from the flags: a value that
  did not parse was the same as no knob.
- **`flint-storage` is a library,** so it should not end the process itself;
  BUG-0290's fix (`flag::<T>()`) did not reach it.

## Measured, 2026-12-10

Release `flint-server`, `--engine rocks`, RocksDB's own `OPTIONS` file read
after the start:

| environment | the seat | `max_background_jobs` | log |
|---|---|---|---|
| `FLINT_BG_JOBS=six` | started | 2 (the default) | nothing about it |
| `FLINT_BG_JOBS=6` | started | 6 | |
| neither | started | 2 | |

## The fix

**The seat checks the knobs before it opens the store.** `flint_storage::rocks::ENV_KNOBS`
lists every knob `env_u64` reads, and `malformed_env_knob()` answers the
first one set to something that is not a whole number. `flint-server`, right
after it refuses unknown flags, exits with status 2 on an answer, naming it:
`` `FLINT_BG_JOBS=six`: the value is not a whole number; nothing was started ``.
`every_env_knob_is_listed` scans `rocks.rs` for every read through `env_u64`
and fails if one is not in the list, and `env_u64` asserts the same in debug
builds, so a new knob cannot skip the check.

**Measured after the fix** by `tools/flag_values_drill.sh`, which now also
starts a seat with `FLINT_BG_JOBS=six` (exit 2, naming it) and, as the
control, with `FLINT_BG_JOBS=6` (started; RocksDB's `max_background_jobs=6`).
On the binary before the fix the drill fails at that step: `FAIL (BUG-0294):
FLINT_BG_JOBS=six started, with RocksDB's max_background_jobs=2`.

## What it does not do

- **A seat whose `node-env` carries such a value now does not start,** where
  it started untuned. The log names the knob.
- **The other `FLINT_*` variables the daemons read are test hooks**
  (`FLINT_TEST_*`, `FLINT_PROBE_*`, `FLINT_NAGLE_TEST`,
  `FLINT_BATCH_COMMIT_FAIL`), left as they are.
