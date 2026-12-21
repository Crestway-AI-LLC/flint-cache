# BUG-0300: a journal event that did not land left no trace (FIXED)

**Status:** **FIXED 2026-12-21.** Found by the error-handling review's area M
question "Does the journal count the events it drops?"
(`docs/error-handling-review.md`). Measured on release `flint-server` and
`flint-controlplane` of public main `2d4a91dc`, 2026-12-21.
**Severity:** medium. Nothing is lost from the data, and emission is meant
to be best-effort. But the fleet journal is what an operator, the agent and
`upgrade` read to decide what happened, and a report that did not land read
as the transition never having happened, with nothing anywhere to say
otherwise.
**Area:** the fleet journal's emitter (`emit` in
`crates/flint-journal/src/lib.rs`), used by `flint-server`,
`flint-controller`, `flint-backup` and `flintctl`.

## What happens

`flint_journal::emit` sends one `CPJOURNAL` and swallowed every failure: a
control plane that could not be reached, that did not answer in time, or that
closed the connection. It also read any complete answer as a delivery, so a
control plane that answered `ERR journal append: ..` (a full disk, a journal
path it cannot open) was taken to have appended. Nothing counted these, and
the only line any emitter wrote was `flint-server`'s one-time warning that no
`--journal` target was set. The control plane that refused the append did not
log it either.

## Measured, 2026-12-21

One `flint-server --engine rocks --journal <cp>`, `FLINTDEMOTE 0 5` then
`FLINTPROMOTE 0 7`, which journal `Demoted` and `Promoted`:

| the journal | events journaled | the seat's log | anything counted |
|---|---|---|---|
| a control plane that appends (control) | both | nothing | — |
| a control plane whose journal path is a directory (`CPJOURNAL` by hand answers `ERR journal append: Is a directory (os error 21)`) | **none** | **nothing** | **nothing**; the control plane's log said nothing either |
| no control plane at the address | **none** | **nothing** | **nothing** |

## The fix

**Only an answer that is not an error is a delivery.** `emit` now goes
through `deliver`, which answers `Err` for a failed connection, a failed send,
no answer, a connection closed before an answer, an answer that is not RESP,
and an error answer, with what happened.

**A drop is counted and said.** `flint_journal::events_dropped()` counts
every event this process could not deliver since it started. `flint-server`'s
`FLINTINFO` and `flint-backup`'s status port answer it as
`journal_events_dropped`, which `flint-exporter` exports as
`flint_journal_events_dropped` like any numeric field. Every emitter's log
gets one line a minute at most while drops continue, naming how many, the
total, the last event lost, where it was going, and why:

```
journal: 1 event(s) not delivered since the last such line (journal_events_dropped 1); the last, Demoted for 127.0.0.1:6528, to 127.0.0.1:6527: refused: ERR journal append: Is a directory (os error 21)
```

**Measured after the fix** by `tools/journal_drop_drill.sh` (CORE, ports
6527 and 6528), the same three journals: the control journaled both events
and counted 0; the refusing control plane and the missing one each left
`journal_events_dropped:2` and a log line naming the refusal or the failed
connection. On the old build the drill fails at its first case: `FLINTINFO`
has no `journal_events_dropped`.
`backup_status_drill.sh` asserts the backup seat's status port answers
`journal_events_dropped:0` while its journal is up.

## What it does not do

- **It does not retry or queue.** A dropped event is still gone from the
  journal; what changed is that its absence is now visible. Queuing would
  make the journal a delivery system with its own failure modes, and the
  module's contract is that a transition never waits on its report.
- **`flint-controller` and `flintctl` have no `FLINTINFO`,** so their drops
  are in their logs only. `flintctl` is one process per command, which logs
  its first drop at once.
- **The control plane still does not log an append it refuses;** the emitter
  that sent it does, with the control plane's error.
