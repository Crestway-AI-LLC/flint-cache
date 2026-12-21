# BUG-0299: an inventory value flintctl could not read was dropped, and reload said it was pushed (FIXED)

**Status:** **FIXED 2026-12-20.** Found by the error-handling review's area N
sweep ("each `.ok()` or `unwrap_or*` on a fallible call: is the failure
logged or counted somewhere, or does it become a default value?",
`docs/error-handling-review.md`). Measured on a release `flintctl` and
`flint-server` of public main `3d0ab8ae`, 2026-12-20.
**Severity:** medium. The same shape as BUG-0290, reached through the
inventory: a durability or safety setting written by hand, with a unit, or
copied with its description from the guide, was the same as no setting, and
the tool said it had applied it. `tls yes` ran the fleet without TLS.
**Area:** `flintctl` (`parse_inventory` in `crates/flint-ctl/src/main.rs`).

## What happens

- **21 numeric keys were read as `val.parse().ok()`,** among them
  `wal-fsync-ms`, `min-replicas`, `lag-soft-ms`, `lag-hard-ms`,
  `lease-ttl-ms`, `widowed-grace-ms`, `capacity` and `backup-keep`. A value
  that did not parse became `None`, which every reader takes as "absent":
  `start` passed no flag, and `reload` pushed nothing for that key.
- **Six on/off keys were read as `val == "on"`:** `tls`, `client-tls`,
  `controller`, `ssh-sudo`, `rebalance-execute` and `disposable`. Any other
  word was off. The other switches already went through `on_or_off`, which
  refuses anything but `on` and `off`.
- **flint-server refuses a malformed flag** (BUG-0290), but flintctl never
  sent one, so that check never saw the value.
- **The guide's tunables table invites it.** `docs/self-hosting.md` lists the
  keys as `min-replicas 1        node  HOT   min-replicas-to-write safety gate
  (default 0)`. A line copied from it had its description in the value, and
  was dropped.

## Measured, 2026-12-20

One release `flint-server` (`--engine rocks`, port 6657), and `flintctl -f
<inventory> reload` with an inventory of `disposable on`, a `cp`, `pair
127.0.0.1:6657` and the line below:

| inventory line | flintctl | the seat's FLINTINFO after |
|---|---|---|
| `min-replicas one` | exit 0, `== reload complete (hot knobs pushed to the running fleet)` | `min_replicas_to_write:0` |
| `min-replicas 1        node  HOT   min-replicas-to-write safety gate (default 0)` | exit 0, the same | `min_replicas_to_write:0` |
| `wal-fsync-ms 50O` | exit 0, the same | `wal_fsync_ms:500` |
| `tls yes` | exit 0, the same; read as TLS off | |
| `min-replicas 1` (control) | `127.0.0.1:6657: min-replicas-to-write=1` | `min_replicas_to_write:1` |
| `wal-fsync-ms 250` (control) | `127.0.0.1:6657: wal-fsync-ms=250` | `wal_fsync_ms:250` |

## The fix

- **`number(key, val)` reads every numeric key.** A value that does not
  parse ends flintctl with status 1 before it does anything, naming the key
  and the value: `` inventory: `min-replicas` takes a number, got
  `min-replicas one` ``. The type each key parses to is unchanged.
- **The six on/off keys go through `on_or_off`**: `` inventory: `tls` takes
  on or off, got `tls yes` ``.
- **`tools/build_read_failure_drill.sh`** had `controller 127.0.0.1:6506` in
  its inventory, which was read as off and is now refused. It says
  `controller off`, which is what the drill has always run with.

**Measured after the fix** by `tools/inventory_values_drill.sh` (CORE, port
6657): `min-replicas one`, `wal-fsync-ms 50O`, `lag-hard-ms 1s`, the line
copied from the guide, `tls yes` and `controller 127.0.0.1:6518` each made
`reload` exit 1 naming the key and the value, and left the seat at
`min_replicas_to_write:0 wal_fsync_ms:500`. The control, `min-replicas 1`,
`wal-fsync-ms 250` and `tls off`, reached the seat as given. On the
`flintctl` before the fix the drill fails at its first case: ``FAIL
(BUG-0299): `min-replicas one`: reload exited 0 (== reload complete (hot
knobs pushed to the running fleet)), seat: min_replicas_to_write:0
wal_fsync_ms:500``.

## What it does not do

- **An inventory that carries such a value now stops every flintctl
  command**, `status` included, where it ran on the default before. That is
  the point, and the message says which line. The ops repo renders a
  fleet's inventory from its `boot.env`, copying each `FLINT_*` value as
  written, so a live fleet whose `boot.env` holds such a value has run on the
  default until now and will stop flintctl at its first command on this
  build. Read the rendered inventory before the roll that brings this fix.
- **String-valued keys are not checked here:** `backup-every`, `evictable-ns`
  and the addresses are passed on as written; this fix does not check them.
- **`node-env` values** are passed to the seat as written; the seat's own
  readers judge them (BUG-0099, BUG-0294).
