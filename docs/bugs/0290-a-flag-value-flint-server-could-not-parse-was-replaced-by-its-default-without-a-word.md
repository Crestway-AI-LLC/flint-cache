# BUG-0290: a flag value flint-server could not parse was replaced by its default without a word (FIXED)

**Status:** **FIXED 2026-11-19.** Found by the error-handling review's area L
question, "Does a malformed flag value refuse to start, or fall back to the
default without a word?" (`docs/error-handling-review.md`), and measured on a
release binary of branch `b0288` (public main `702bfdd3` plus BUG-0288 and
BUG-0289, neither of which touches flag parsing), 2026-11-13.
**Severity:** medium. A seat started with a value it then ignored, and said
nothing. Among the 25 flags read that way are durability and safety settings:
`--min-replicas-to-write`, `--wal-fsync-ms`, `--lease-ttl-ms`, the disk guard's
thresholds, the write deadline and the replication lag limits. A value
written by hand, or one an inventory renders with a unit (`3s`, `1MB`), was
enough.
**Area:** `flint-server` (`main.rs`, the flags' reads).

## What happens

- **Each flag was read as `arg(name).and_then(|v| v.parse().ok())`,** then
  `unwrap_or(default)` or an `if let`. A value that did not parse was the
  same as no flag.
- **An unknown flag NAME has always been refused** (`reject_unknown_flags`,
  status 2), and so has a bad `--collection-read-mode`. A bad value was not.

## Measured, 2026-11-13

Release `flint-server` of `b0288`, `--engine rocks`, one start per value:

| flag | the seat | FLINTINFO | log |
|---|---|---|---|
| `--wal-fsync-ms 50O` | started | `wal_fsync_ms:500` | nothing about it |
| `--min-replicas-to-write one` | started | `min_replicas_to_write:0` | nothing about it |
| `--disk-min-free-pct ten` | started | | nothing about it |
| `--lease-ttl-ms 3s` | started | | nothing about it |
| `--max-value-bytes 1MB` | started | | nothing about it |

## The fix

**`flag::<T>(name)` reads a flag's value, and a value that does not parse ends
the process with status 2,** naming the flag and the value: `` `--wal-fsync-ms
50O`: the value does not parse; nothing was started ``. All 25 reads use it;
the type each parses to is unchanged. It leaves through `hard_exit`, since
some flags are read after the store has opened.

**Measured after the fix** by `tools/flag_values_drill.sh` (CORE, port 6637):
`--wal-fsync-ms 50O`, `--min-replicas-to-write one`, `--disk-min-free-pct ten`,
`--lag-hard-ms 1s`, `--max-value-bytes 1MB` and `--port six` each exited 2
naming the flag and value; with `--wal-fsync-ms 250 --min-replicas-to-write 1
--disk-min-free-pct 7` the seat started and FLINTINFO reported
`wal_fsync_ms:250` and `min_replicas_to_write:1`. On the binary before the fix
the drill fails at its first value: `` FAIL (BUG-0290): `--wal-fsync-ms 50O`
started, with wal_fsync_ms:500 ``.

## What it does not do

- **A seat whose inventory carries such a value now does not start** where it
  started on the default. That is the point, and the log says which flag.
- **Environment knobs read through `env_u64`** (`FLINT_BG_JOBS=four`) fell
  back without a word too, until [BUG-0294](0294-an-engine-knob-set-in-the-environment-that-did-not-parse-was-ignored-without-a-word.md)
  made the seat check them at its start.
- **The proxy's knobs** (`parse_u64_knob`) panic on a bad value, which also
  refuses to start, less legibly. Unchanged.
