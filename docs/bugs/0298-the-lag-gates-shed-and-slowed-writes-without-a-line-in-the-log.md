# BUG-0298: the lag gates shed and slowed writes without a line in the log (FIXED)

**Status:** **FIXED 2026-12-19.** Reported by the cache ops session from
ops OPS-0423 (the playground, rc.87).
**Severity:** medium (observability). A write refusal at the lag cap could
not be traced after the fact: the counters said how many, and nothing said
when, how far behind the replica was, or why.
**Area:** `flint-server`'s write admission (`admit_write_path` in `main.rs`)
and `repl_hub.rs`.

## What happens

- **Two gates bound replication lag on a master's writes:** at
  `--lag-soft-ms` a write is slowed by 2 ms (`writes_delayed_soft`), and at
  `--lag-hard-ms` it is refused with `-THROTTLED` (`writes_shed_lag`).
- **Neither wrote to the log.** `FLINTINFO` keeps the two counters and the
  lifetime peak (`lag_ms_max`, `lag_max_gap`), so an episode shows as a
  counter step between two scrapes and nothing more: not its start, its end,
  the lag when it began, nor whether the replica's acks had stopped (a
  stalled replica or link) or were arriving behind a backlog (the master
  writing faster than it ships).

## Measured, 2026-12-11 (playground, rc.87, ops OPS-0423)

At about 06:53:30Z master 7002 measured `lag_ms_max` 1,127 ms and
`lag_max_gap` 35. It shed 6 writes and delayed 16, all inside one 15 s
scrape; the previous lifetime peak since 2026-11-11 was 167 ms. Writes ran at
a steady ~35/s (about 1,040 seqs in every 30 s snapshot interval), so the
replica's acks stopped for about 1.1 s; it was not a backlog. Nothing
recorded the cause: `node-7002.log` held only snapshot and gc lines,
`node-7001.log` was silent since 11/11, the replica's RocksDB LOG showed no
flush, compaction or stall, 7002's had rotated, and the system journal and
EC2 metrics were flat.

## The fix

**One line when a lag episode begins and one when it ends.** The first write
the gates slow or refuse logs:

```
write lag gate engaged: replication lag 1127 ms (soft 500 ms, hard 1000 ms), first write shed;
master seq <s>, freshest live replica acked <a>, gap <g> seqs, its last ack <t> ms ago (BUG-0298)
```

The age of the freshest replica's last ack separates the two causes: a
stopped replica shows an age near the lag; a backlog shows a recent ack.
Once no write has been gated for 1 s (`LAG_EPISODE_QUIET_MS`), the next write
logs the episode's end:

```
write lag gate released: the episode lasted <ms> ms, <n> writes shed, <m> delayed, peak lag <p> ms (BUG-0298)
```

Lag that hovers at a cap is one episode, not a line per write. The end is
seen by the next write after the quiet second, so with no writes it is
logged late, never early.

**Acceptance:** `tools/lag_gate_log_drill.sh`. A master and its replica with
the caps at 100/200 ms; the replica stops for 0.8 s (inside the 2 s liveness
window, so the lag gates refuse, not the quorum gate) while a writer runs.
It asserts one `engaged` line carrying the lag, the gap and the ack age, one
`released` line, and that the shed count it logs equals both the rise in
`writes_shed_lag` and the `THROTTLED` replies the writer saw. Unit tests in
`repl_hub.rs` cover the episode edges and the ack age.

## What it does not do

- **It does not time the replication stream.** A tick of the master's
  stream (reading its WAL and sending) that takes longer than the soft cap
  is not logged, so a slow WAL read on the master and a stalled apply on the
  replica both read as "its last ack N ms ago".
- **Lines are not journal events.** The quorum gate's edges are journaled
  (`WriteQuorumLost`/`Restored`); these are log lines only.
