# Error-handling review map

Pinned to [`2c2c6281`](https://github.com/Crestway-AI-LLC/flint-cache/tree/2c2c6281e386a1ab7a9908f516d7ed618db494c9), public main on 2026-10-30. Every line number below refers to that commit, and every code link opens it, so the map stays exact as main moves on. About 66,000 lines of non-test code, comments left out, in 17 crates, split into fourteen areas that one reviewer can take each. Each area lists where its error paths are, the questions a reviewer should answer, and the decisions and past bugs that set the rules it should follow.

Report each finding as a numbered bug in `bugs/`: what happens, how it was found, and an acceptance test that fails today.

## Rules every area is reviewed against

- **No `unwrap()` outside tests.** Clippy's `unwrap_used` is set for the workspace and the gate runs clippy with warnings as errors. `expect()` is allowed: 143 calls in production crates. Each should hold an invariant, not an input.
- **A panic's reach depends on where it runs.** No profile sets `panic = "abort"`. A panic on a std thread ends that thread. One in a Tokio task is caught by Tokio and lands in the task's `JoinError` while the worker thread goes on: the proxy runs each client (`main.rs:6753`), its pool readers (`apool.rs:162`) and its pub/sub links (`pubsub.rs:330`) as tasks, and the HA control plane runs on openraft's. One on the main thread ends the process. In every case a `std::sync::Mutex` held at the panic is poisoned. flint-server never calls `expect` on a lock and recovers a poisoned one at 30 sites; flint-vec calls `lock().expect` at 32 of its 43 lock sites. A task whose `JoinHandle` is dropped fails silently; BUG-0073 is the precedent, a panicking thread that stopped a pair's snapshots.
- **Leaving with the database open uses `hard_exit`.** Any exit while RocksDB is open goes through `hard_exit` (flint-server `main.rs:162`), which calls `_exit` so it does not race RocksDB's C++ teardown. Startup exits before the store opens use `process::exit`.
- **Errors speak the client's dialect.** Where a command exists in Valkey, RedisJSON or RediSearch, its refusals use their text and kind. An error reply never contains a raw newline (BUG-0184). Flint's own codes are `LOADING`, `READONLY`, `MOVED`, `TRYAGAIN`, `CROSSSLOT`, `THROTTLED`, `WALGAP`, `INDEXED`, `COPROCUNAVAIL`, `VECFULL` and `QUOTA`; [retry-safety.md](retry-safety.md) says which a client may retry.
- **Unknown is not a value.** A probe that fails is unknown, never full, empty or healthy (`disk::sample`, BUG-0079). A verdict names what it examined (ADR-0028). An unknown flag name is refused at start (`reject_unknown_flags`), and flintctl checks seat environment names (BUG-0099).

## The fourteen areas

| | Area | Priority | Size (lines) | Reviewer |
|---|---|---|---|---|
| A | [Write path and storage engine](#a-write-path-and-storage-engine) | P1 | ≈ 4,300 | Rust and RocksDB or storage engines |
| B | [Replication](#b-replication) | P1 | ≈ 3,000 | distributed systems, replication |
| C | [Failover, roles and fencing](#c-failover-roles-and-fencing) | P1 | ≈ 5,400 | distributed systems, consensus |
| D | [Snapshots, backup and restore](#d-snapshots-backup-and-restore) | P1 | ≈ 2,900 | Rust, storage and operations |
| E | [Client connections and the wire protocol](#e-client-connections-and-the-wire-protocol) | P2 | ≈ 3,300 | network servers, the Redis protocol |
| F | [Proxy: routing, retries and backend failures](#f-proxy-routing-retries-and-backend-failures) | P2 | ≈ 1,900 | network and distributed systems |
| G | [Proxy: client sessions](#g-proxy-client-sessions) | P2 | ≈ 3,500 | network servers, multi-tenant systems |
| H | [Scripts and transactions](#h-scripts-and-transactions) | P2 | ≈ 3,800 | Rust, Lua and Redis semantics |
| I | [Slot migration and rebalancing](#i-slot-migration-and-rebalancing) | P2 | ≈ 2,300 | distributed systems |
| J | [Commands and data types](#j-commands-and-data-types) | P3 | ≈ 17,000; split by family | Redis and Valkey semantics |
| K | [Vector and FT co-processor](#k-vector-and-ft-co-processor) | P3 | ≈ 5,600 of service code, ≈ 9,000 of parsers | Rust concurrency, search |
| L | [Startup, configuration and shutdown](#l-startup-configuration-and-shutdown) | P2 | ≈ 2,900 | Rust, systems |
| M | [Operator tooling and the control-plane service](#m-operator-tooling-and-the-control-plane-service) | P3 | ≈ 15,000 | operations tooling, Rust |
| N | [Cross-cutting sweep](#n-cross-cutting-sweep) | P1 | whole tree | anyone with grep and patience |

**P1**: a missed error can lose or corrupt acknowledged data; **P2**: a missed error can cause an outage, a wrong route or a stuck state; **P3**: a missed error can give a wrong error or mislead an operator. Sizes are non-test lines in the regions listed, rounded. Area J is large enough to split by command family, and area M by flintctl and the control-plane service.

## A. Write path and storage engine

**P1** · ≈ 4,300 lines · reviewer: Rust and RocksDB or storage engines

Everything between a client's write and the bytes on disk: admission, the write queue, the batch that becomes one RocksDB WriteBatch, fsync, the disk guard and eviction. A missed error here can acknowledge a write that was never stored.

**Where to look**

- [`crates/flint-storage/src/lib.rs:86-217`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/lib.rs#L86-L217) the Kv trait: get returns Option, put returns nothing
- [`crates/flint-storage/src/rocks.rs:1089`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/rocks.rs#L1089) impl Kv for RocksKv: get uses .ok(), put and delete discard the result
- [`crates/flint-storage/src/rocks.rs:322-358`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/rocks.rs#L322-L358) apply_writes: the one write call that returns RocksDB's error
- [`crates/flint-storage/src/rocks.rs:1034-1088`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/rocks.rs#L1034-L1088) flush_wal_sync, checkpoint_to, flush_checked
- [`crates/flint-storage/src/batch.rs:36-239`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/batch.rs#L36-L239) BatchingKv: collects puts and deletes into one batch
- [`crates/flint-server/src/main.rs:4229-4285`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L4229-L4285) commit_pending
- [`crates/flint-server/src/main.rs:5008-5226`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L5008-L5226) admit_write_path
- [`crates/flint-server/src/main.rs:5346-5458`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L5346-L5458) commit_ops, apply_inline, locks_every_writer
- [`crates/flint-server/src/write_queue.rs:243-371`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/write_queue.rs#L243-L371) submit and the consumer thread
- [`crates/flint-server/src/write_lock.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/write_lock.rs) stripe locks for pure writes
- [`crates/flint-server/src/diskguard.rs:85-398`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/diskguard.rs#L85-L398) verdict, reclaim_action, shed_floor_bytes, apply
- [`crates/flint-storage/src/admission.rs:309-360`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/admission.rs#L309-L360) admit and release
- [`crates/flint-storage/src/eviction.rs:258-410`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/eviction.rs#L258-L410) should_drop and reclaim
- [`crates/flint-storage/src/disk.rs:53-110`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/disk.rs#L53-L110) sample: None means unknown
- [`crates/flint-storage/src/gc.rs:37-110`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/gc.rs#L37-L110) sweep

**Questions to answer**

- Does every write a client is told succeeded go through `apply_writes`, which returns RocksDB's error? Look for any production path that calls `put` or `delete` on `RocksKv` directly, where `let _ = self.db.put(...)` throws the error away.
- `Kv::get` turns a RocksDB read error into `None`. Can an I/O error be served as a cache miss, or drive a write that assumes the key is absent (`INCR`, `SETNX`, `SET NX`)?
- When `apply_writes` fails (disk full, I/O error, a write stall), what does the client get, is anything partly applied, and do the watch table, the write queue and the replication sequence stay consistent?
- After an fsync error from `flush_wal_sync`, does the node keep serving as if the data were durable?
- When `disk::sample` returns `None`, is that treated as unknown everywhere, and never as full or as empty?
- Can `should_drop` remove a row from a namespace that was never declared evictable, for example when the namespace cannot be parsed from the key?
- Are the shed and refusal replies (`-THROTTLED`, quota, disk) the ones `retry-safety.md` says a client may retry?

**Rules and history:** [ADR-0003](adr/0003-rocksdb-baseline.md), [ADR-0013](adr/0013-user-driven-gc-primitives.md), [ADR-0022](adr/0022-wal-retention-bounded-by-replica-progress.md), [ADR-0023](adr/0023-slot-aligned-bulk-eviction.md), [ADR-0026](adr/0026-admission-control-on-write-stall.md), [ADR-0027](adr/0027-shared-stripe-locks-for-pure-writes.md), [ADR-0029](adr/0029-separate-the-read-lane-from-the-write-lane.md), [BUG-0013](bugs/0013-bulk-writes-stall-on-default-compaction.md), [BUG-0079](bugs/0079-the-wal-shed-guard-fires-after-the-archive-has-already-deleted-it.md), [BUG-0195](bugs/0195-snapshot-retention-filled-the-disk-and-every-write-was-refused.md), [BUG-0237](bugs/0237-a-bloom-batch-hid-a-partial-write-behind-one-error.md), [BUG-0251](bugs/0251-a-store-refused-for-its-size-deleted-its-destination-first.md), [retry-safety.md](retry-safety.md), [space-reclaim.md](space-reclaim.md), [capacity-model.md](capacity-model.md)

**Swept so far (2026-11-11).**

- **A write the engine refused** was answered as written unless it was a plain `SET k v`. That one, `EXEC`, scripts and the write queue commit through `apply_writes`; every other write ran on the store row by row, and `RocksKv`'s `put` and `delete` dropped RocksDB's error. On a volume that filled, `HSET` answered `:1` and `APPEND` its new length for writes that were never stored, and a slot import applied its rows the same way ([BUG-0283](bugs/0283-a-write-the-storage-engine-refused-was-answered-as-written-unless-it-was-a-plain-set.md)). A refused row is now recorded on the thread that wrote it, and an inline write command, a slot import's caught-up point and `FLINTINDEXED` each read the record: a refusal is an error reply.
- **Proposed, not built: an inline write that lands whole or not at all.** A command that writes several rows still keeps the rows before a refused one: an `HSET` on an existing hash can keep its field and not its count. Running the inline path through `BatchingKv` and one `apply_writes`, as `EXEC` and scripts do, would make it atomic, at the cost of a buffer on every write; `FLUSHALL`'s deletes are unbounded and would stay chunked.
- **A key the engine could not read** was served as absent: `RocksKv::get` answered `None` for RocksDB's error and the scans stopped at it, so a key in a block whose checksum failed answered nil, `DBSIZE` counted 624 of 2,000 keys, `INCR` stored 1 over its value and `SET NX` stored over it, and the GC deleted 300 readable fields of hashes whose meta rows it could not read. Each of those writes rides the WAL to the replicas ([BUG-0284](bugs/0284-a-key-the-storage-engine-could-not-read-was-served-as-absent-and-written-over.md)). A read failure is now recorded as a refused write is, and work that acts on what it reads (every command, `EXEC`, scripts, the write queue, the GC's orphan pass, both ends of a slot move) watches the engine: once the watch has seen a failure, nothing more is written and the reply is the error.
- **A seat whose engine stopped taking writes** stayed master. After one WAL append or sync fails, RocksDB refuses every write until the database is opened again; the seat logged each failed WAL sync and went on answering reads and refusing writes, with `disk_verdict:ok` once space was back, until someone restarted it ([BUG-0285](bugs/0285-a-seat-whose-storage-engine-stopped-taking-writes-stayed-master-and-refused-every-write.md)). Under ADR-0065 it now ends itself, status 70: the WAL fsync thread also syncs after any refused write, and three refused syncs in a row end the seat. That answers the fsync question for the seat. What a failed `fsync` did to the bytes in the page cache is not answered: the restarted seat can read WAL records that never reached the disk, the writes of the `--wal-fsync-ms` window a host loss would take.
- **A failed `apply_writes`** leaves nothing behind but a WATCH bump, by reading: the batch path, `EXEC`, scripts and the write queue each bump the watch table before the commit, which can only abort a transaction WATCH permits to abort, and answer every command in the batch with the error. RocksDB gives a batch it refused no sequence number, so replication has nothing to ship.
- **`disk::sample`'s `None`** is unknown everywhere, by reading: the guard's verdict is `Ok` and reclaim idles (`an_unreadable_filesystem_is_never_treated_as_full` holds that losing the reading releases a shed rather than holding it shut), the WAL budget and the MANIFEST cap take their defaults rather than a small volume's, and snapshot relief does nothing. `FLINTINFO` keeps the last reading's free and total bytes and counts `disk_unknown_samples`.
- **`should_drop`** fails closed, by reading: an unmarked key, a poisoned lock, a key whose namespace cannot be parsed and a namespace never declared evictable each keep the row, and the last two are counted as refused.
- **The refusal replies:** `-THROTTLED` and `-QUOTA` are in the tenant guide's error table, with what a client should do about each. That table did not have the engine's errors, so a client could not tell which of them wrote nothing; it now does: the `commit failed`, `batch write failed`, `nothing applied` and `none of its writes applied` forms wrote nothing, a `write failed` from a command that writes several rows is a lost reply, and a `read failed` repeats until the node's copy is replaced. `retry-safety.md` covers a retry after a lost reply, not refusals.
- **The role epoch** was read as no role when its row could not be read: a seat at epoch (0,7) whose role row's block failed its checksum started again as the replica its stale `--replica-of` named, at (0,1), and accepted `FLINTPROMOTE 0 2` ([BUG-0286](bugs/0286-a-seat-that-could-not-read-its-role-row-started-over-at-epoch-0-1-and-let-a-stale-promotion-through.md)). `read_role_checked` now tells an unreadable or undecodable row from none: startup refuses to start, and `set_role` and `FLINTPROMOTE` refuse.
- **The slot records** were read as none when they could not be read: startup's scan stopped at the bad block and found no migration record, so the slot gate stayed off, and a seat that had handed off 1,500 slots served all of them, answering `OK` to writes their owners never saw ([BUG-0287](bugs/0287-a-seat-that-could-not-read-its-slot-records-served-the-slots-it-had-handed-off.md)). Checked claim and migration reads now refuse: such a seat does not start, the gate turns on rather than off, and a command whose slot record cannot be read is refused.
- **Eviction's marks** were never removed once acted on (2026-12-10, measured): a key written again after its eviction was dropped by every later compaction, and the set reached `MAX_MARKS` once per seat life, after which reclaim marked nothing ([BUG-0295](bugs/0295-an-evicted-key-written-again-was-dropped-by-every-later-compaction.md)). `compact_ns` now forgets the namespace's marks when it returns. A durable namespace was never at risk: the guard held throughout.
- **Role reads after startup (2026-12-10, by reading, one measured):** each reader that took a role row it could not read for none was followed to what it decides. Two failed open. `FLINTFENCE` compared the asker's epoch with ZERO and vouched for its whole timeline (`safe up to my latest seq`; measured against an undecodable role row: `Integer(2)`); it now reads the row checked and answers nil, "cannot vouch", which the rewind path takes as a re-seed. `FLINTFOLLOW` would follow any target as not behind it; it now refuses. Neither was reachable to divergence on its own: the rewound copy's `FLINTSYNC` attach still refused it (BUG-0280's check, which an unreadable row makes refuse every copy that presents an epoch). The rest fail closed or only label: a replica presenting its epoch presents ZERO, which the master's fence check sends to a re-seed; `FLINTINFO`'s `role_epoch` and a snapshot's label show none.
- **Still open:** `FLINTSLOTSTATS`'s and `FLINTMIGRATIONS`'s lists still skip a record they cannot read (area I).

## B. Replication

**P1** · ≈ 3,000 lines · reviewer: distributed systems, replication

The master's stream to its replicas, the replica's apply loop, full sync, and the decisions to resume, rewind or re-seed. A wrong call here can hide a gap or let a replica diverge.

**Where to look**

- [`crates/flint-storage/src/repl.rs:178-300`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/repl.rs#L178-L300) rewalk_on_gap, wal_file_vanished, retrying_walk, updates_since_budgeted
- [`crates/flint-storage/src/repl.rs:302-497`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/repl.rs#L302-L497) walk_since_budgeted
- [`crates/flint-storage/src/repl.rs:498-539`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/repl.rs#L498-L539) apply_batch on the replica
- [`crates/flint-storage/src/repl.rs:580-820`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/repl.rs#L580-L820) own_seq_for_upstream, set_last_applied, adopt_timeline
- [`crates/flint-server/src/main.rs:7247-7311`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L7247-L7311) drain_acks
- [`crates/flint-server/src/main.rs:7312-7662`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L7312-L7662) flintsync: the master's side of the stream
- [`crates/flint-server/src/main.rs:7765-7913`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L7765-L7913) flintfullsync
- [`crates/flint-server/src/main.rs:7914-8499`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L7914-L8499) mod replica: the replica's loop (run at 7953)
- [`crates/flint-server/src/main.rs:405-818`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L405-L818) parse_rewind_candidate, quarantine_unresumable, classify_probe, probe_resume
- [`crates/flint-server/src/main.rs:819-1205`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L819-L1205) try_rewind
- [`crates/flint-server/src/main.rs:213-371`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L213-L371) NEEDS_RESEED marker: mark, remember, clear
- [`crates/flint-server/src/repl_hub.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/repl_hub.rs) headroom shed

**Questions to answer**

- For every way a stream can end (socket error, `WALGAP`, `SequenceGap`, a storage error, the master demoted mid-stream), does the replica reconnect, quarantine or full-sync, and is the reason logged and counted?
- Can a transient read error be taken for a WAL gap, or a real gap be taken for no new data?
- If `apply_batch` fails partway, is the cursor left where it was, and is the batch all-or-nothing?
- If a full sync is cut off, can the replica start serving a partial copy?
- Can a write be acknowledged to a client under min-replicas when the replica's ack failed or never came?
- `mark_needs_reseed` is best-effort. If writing the marker fails, what does the next start do with the data directory?

**Rules and history:** [ADR-0019](adr/0019-rewind-rejoin-promotion-fences.md), [ADR-0022](adr/0022-wal-retention-bounded-by-replica-progress.md), [BUG-0070](bugs/0070-the-rejoin-probe-scans-the-wal-so-rto-grows-with-uptime.md), [BUG-0143](bugs/0143-the-wal-gap-quarantine-does-not-always-fire-when-the-span-is-gone.md), [BUG-0162](bugs/0162-a-wal-file-that-vanishes-under-a-walk-is-reported-as-an-unrecoverable-gap.md), [BUG-0196](bugs/0196-a-replica-and-master-that-disagree-about-the-stream-lose-writes-silently.md), [failover.md](failover.md)

**Swept so far (2026-11-05, against main after the pin).**

- **A full sync cut off part way** cannot serve a partial copy: RocksDB refuses it at open. But once `CURRENT` had arrived, which the master's `read_dir` order allows, the replica exited at open on every start and needed its directory deleted by hand ([BUG-0279](bugs/0279-a-replica-whose-first-full-sync-is-cut-off-can-never-start-again.md)). A marker now discards such a copy and seeds again.
- **`apply_batch` is all-or-nothing:** the batch and the cursor are one `WriteBatch`, and a stale or gapped batch is refused before it.
- **`mark_needs_reseed` failing** led to a worse finding (2026-11-06): the marker does not matter. A master the controller fenced, at `max_epoch + 1`, rejoined its new master at a cursor from its own timeline, marked or not, and kept the writes the master never had while lacking as many of the master's, at `seq_lag` 0 ([BUG-0280](bugs/0280-a-zombie-the-controller-fenced-rejoined-at-a-cursor-from-its-own-timeline.md)). The master now refuses a copy whose epoch is newer than its own. A lost marker then leaves the copy refused and kept, not diverged; the marker is still written without a sync.
- **Acks under `min-replicas-to-write`:** by design, a write is acknowledged before any replica has it. Replication is asynchronous ([failover.md](failover.md), "The lag cap"), and the gate counts replicas that acked anything in the last 2 s (`LIVENESS_WINDOW_MS`), so a replica whose acks stop counts as live for up to 2 s. What bounds the loss is the lag cap.
- **The ways a stream can end:** each is logged on the replica (`replication link lost (...)`), and a purged span exits for a re-seed. A reconnect is not counted on the replica; the master's `live_replicas` and lag show the link. A counter would be a new metric, and is not proposed here.
- **Still open:** nothing in this area's questions.

## C. Failover, roles and fencing

**P1** · ≈ 5,400 lines · reviewer: distributed systems, consensus

Who is master and how the others are kept from acting as one: role epochs on disk, promote, demote, fence, the controller's decision loop, and the control plane's leases and Raft store. A mistake here gives two masters or none.

**Where to look**

- [`crates/flint-server/src/main.rs:1331-1453`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L1331-L1453) role_transition, commit_role, role_snapshot
- [`crates/flint-server/src/main.rs:6493-6904`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L6493-L6904) flintpromote, flintfollow, flintfence, flintdemote
- [`crates/flint-server/src/main.rs:2025-2110`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L2025-L2110) superseded_cause, cp_lease_renew
- [`crates/flint-server/src/main.rs:4950-4999`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L4950-L4999) check_node_health
- [`crates/flint-storage/src/manifest.rs:213-263`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/manifest.rs#L213-L263) read_role, set_role, force_role
- [`crates/flint-storage/src/manifest.rs:416-485`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/manifest.rs#L416-L485) record_promo_fence, promo_fence_bound
- [`crates/flint-controller/src/main.rs:225-530`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L225-L530) call, converged, should_promote, epoch checks
- [`crates/flint-controller/src/main.rs:531-835`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L531-L835) observe, apply_flintinfo
- [`crates/flint-controller/src/main.rs:836-1450`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L836-L1450) tick: the decision loop
- [`crates/flint-controller/src/main.rs:2123-2140`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L2123-L2140) fence
- [`crates/flint-controlplane/src/ha.rs:84-576`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/ha.rs#L84-L576) RPC framing, call, serve_rpc, propose
- [`crates/flint-controlplane/src/ha.rs:577-1586`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/ha.rs#L577-L1586) handle_admin
- [`crates/flint-controlplane/src/raft.rs:55-143`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/raft.rs#L55-L143) io, atomic_write, Store::open, flush
- [`crates/flint-controlplane/src/raft.rs:144-295`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/raft.rs#L144-L295) the RaftStorage callbacks: build_snapshot, save_vote, append_to_log, delete_conflict_logs_since, purge_logs_upto, apply_to_state_machine, install_snapshot
- [`crates/flint-controlplane/src/main.rs:185-231`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/main.rs#L185-L231) publish_lease_mirror

**Questions to answer**

- If a role write (`set_role`) fails, can the node act as master in memory while its disk says replica, or the reverse?
- When the controller cannot reach a node, does it tell a timeout, a refusal and an unexpected reply apart, and can it promote while the old master may still accept writes?
- Are stale and equal epochs refused by every role command, including right after a restart?
- If lease renewal fails, does a master stop taking writes in time? Is a control plane that is down treated differently from one that refuses?
- If the Raft store cannot open or `atomic_write` fails, does the control plane refuse to serve rather than serve an empty registry?
- Each Raft storage callback changes the in-memory vote, log or registry and then `flush`es. If the flush fails after the change, what does the running node serve next, what does openraft do with the error, and what does a restart recover?

**Rules and history:** [ADR-0004](adr/0004-no-per-group-raft.md), [ADR-0018](adr/0018-cp-held-leases.md), [ADR-0019](adr/0019-rewind-rejoin-promotion-fences.md), [ADR-0032](adr/0032-one-implementation-of-every-control-plane-mutation.md), [BUG-0074](bugs/0074-min-replicas-that-cannot-survive-a-failover.md), [BUG-0076](bugs/0076-a-surviving-replica-is-never-repointed-after-a-promotion.md), [BUG-0119](bugs/0119-flintctl-panicked-on-a-master-that-was-merely-mid-promotion.md), [BUG-0151](bugs/0151-a-pair-whose-membership-changed-can-hold-two-lease-rows-and-two-masters.md), [BUG-0174](bugs/0174-reconcile-cold-start-gives-up-while-the-master-is-still-loading.md), [BUG-0201](bugs/0201-the-controller-fails-over-a-master-at-its-connection-cap-though-it-is-serving.md), [BUG-0207](bugs/0207-during-a-roll-the-controller-fails-the-pair-over-mid-handover.md), [failover.md](failover.md)

**Swept so far (2026-11-06, 2026-11-11).**

- **A zombie the controller fences** is demoted at `max_epoch + 1`, above the master it promoted, so its epoch names no timeline while its cursor is in its own. The master read that cursor as its own and the zombie rejoined diverged ([BUG-0280](bugs/0280-a-zombie-the-controller-fenced-rejoined-at-a-cursor-from-its-own-timeline.md), found from area B). The master now refuses a copy whose epoch is above its own, as `FLINTFOLLOW` already refused a master below the replica's.
- **A role write that fails** cannot change the runtime role over an unchanged disk *by refusal*: `commit_role` writes the durable row first and changes nothing when `set_role` refuses. But `set_role` can refuse only a stale epoch. Its write is `Kv::put`, and `RocksKv::put` keeps RocksDB's error only for a caller that reads it (BUG-0283), which `commit_role` does not, so an I/O failure there would flip the runtime role and answer OK. It could not be induced on a full volume (2026-11-11): the disk guard does not hold back role commands, and RocksDB's preallocated WAL took the 9-byte row at 0 bytes free, so the promotion persisted. **And the row is not synced before the OK.** It shares the `--wal-fsync-ms` window, 500 ms by default, so a host lost inside it restarts with the previous role. `FLINTDEMOTE`'s comment, "no window where a crash resurrects a writable master", holds for a process crash only; for a host, the lease and the controller's fence are what stop a resurrected master. A synced, fallible role write, one fsync per role change, would close both; it is proposed here, not built.
- **Stale and equal epochs** are refused by every role command: `set_role` requires the new epoch to exceed the stored one, for `FLINTPROMOTE` and `FLINTDEMOTE`; `FLINTFOLLOW` refuses a target below this node's epoch, and `FLINTSYNC` now a copy above its own (BUG-0280); adoption only moves up. After a restart the epoch is read from the durable row. `force_role`, unfenced, is used only when a full sync seeds a node, to reassert its own identity over the copied one.
- **The controller tells a timeout, a refusal and an unexpected reply apart:** a FLINTINFO that fails is followed by a PING, then a bare connect, so a dead process (refused) reads differently from a starved one (accepts), and a starved, listening master is not promoted against (OPS-0181, BUG-0201).
- **Lease renewal** fences at once on `SUPERSEDED`, and on anything else, an unreachable control plane or a reply it does not know, leaves the deadline alone so the watchdog fences at TTL; a leader election is followed one `LEADER` hop and retried after 250 ms. Two things it does not cover, neither measured: the deadline is wall-clock time, so a clock stepped back while the master is cut off lengthens its window by the step; and the write path reads only the flag the watchdog sets every 100 ms, so a master resumed after a pause past its TTL can take writes for up to 100 ms. A monotonic deadline that counts suspended time, checked at write admission, would close both; proposed here, not built.
- **The control plane's Raft store:** a store that cannot be read or will not parse stops the node (BUG-0191). A flush that fails stopped openraft's core and left the process serving as the leader it had been, renewing a fenced master's lease ([BUG-0282](bugs/0282-a-control-plane-seat-whose-raft-core-stopped-went-on-renewing-a-fenced-masters-lease.md)); it now exits. `atomic_write` fsyncs the file and renames it but does not fsync the directory, so a host lost just after a rename may come back with the file before it, an earlier vote among it; not measured. `CPLEASE` still trusts `current_leader()`, so a leader cut off by a partition with its core running may answer as leader until it stands down; `ensure_linearizable()` would confirm leadership with a quorum, at a round trip per renewal. Both proposed, not built.
- **Still open:** nothing in this area's questions.

## D. Snapshots, backup and restore

**P1** · ≈ 2,900 lines · reviewer: Rust, storage and operations

Rewind snapshots on the node, the controller's scheduled snapshots, and flint-backup's sets in S3 and their restore. A missed error here leaves a backup that cannot restore, or a restore that serves half the data.

**Where to look**

- [`crates/flint-server/src/main.rs:7663-7764`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L7663-L7764) flintsnapshot: checkpoint, then LATEST, then prune
- [`crates/flint-server/src/main.rs:559-744`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L559-L744) release_snapshots_under_pressure, same_filesystem, prune_snapshots
- [`crates/flint-server/src/main.rs:6445-6492`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L6445-L6492) flintnsrestore
- [`crates/flint-storage/src/rocks.rs:712-727`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/rocks.rs#L712-L727) open_read_only
- [`crates/flint-controller/src/main.rs:663-700`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L663-L700) the snapshot in-flight guard
- [`crates/flint-controller/src/main.rs:918-965`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L918-L965) tick starts the snapshot thread
- [`crates/flint-backup/src/main.rs:36-212`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-backup/src/main.rs#L36-L212) die, stage_set, call
- [`crates/flint-backup/src/main.rs:213-650`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-backup/src/main.rs#L213-L650) verify, restore, restore_ns
- [`crates/flint-backup/src/main.rs:782-1200`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-backup/src/main.rs#L782-L1200) schedule, run, record
- [`crates/flint-backup/src/s3.rs:455-612`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-backup/src/s3.rs#L455-L612) read_response: HTTP errors and bodies
- [`crates/flint-backup/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-backup/src/lib.rs) the set format and its integrity check
- [`crates/flint-sched/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-sched/src/lib.rs) overlap prevention and drift

**Questions to answer**

- If a checkpoint fails partway, is the partial directory removed, and can `LATEST` ever name it?
- Can a prune error, or pruning under disk pressure, delete a snapshot that a rewind or a rejoining replica still needs?
- Does restore verify every file before the node serves restored data? What happens on an S3 5xx or a truncated body mid-download?
- Can a namespace restore that fails halfway leave the namespace partly restored and serving?
- Does a failed scheduled backup reach an operator, or only a log line?

**Rules and history:** [ADR-0011](adr/0011-backup-and-restore.md), [BUG-0058](bugs/0058-a-tier-that-is-already-down-fails-the-job-at-filesystem-init.md), [BUG-0073](bugs/0073-a-panicking-snapshot-thread-wedges-a-pair-forever.md), [BUG-0163](bugs/0163-rewind-snapshots-are-never-pruned.md), [BUG-0195](bugs/0195-snapshot-retention-filled-the-disk-and-every-write-was-refused.md), [BUG-0260](bugs/0260-a-failed-tenant-wipe-could-not-be-finished.md), [BUG-0275](bugs/0275-every-snapshot-copies-a-manifest-that-never-rolls-over.md), [space-reclaim.md](space-reclaim.md)

**Swept so far (2026-11-05, against main after the pin).**

- **A failed checkpoint is never named by `LATEST`:** `FLINTSNAPSHOT` repoints it, by write-then-rename, only after `checkpoint_to` succeeds.
- **Pruning deletes by age only,** past the point where the archive could tail a snapshot forward, and keeps `LATEST`'s snapshot, a count floor, and anything whose age or the archive's reach it cannot read.
- **A namespace restore** reads a verified set into a new namespace beside the live one. A batch that fails stops the run with its error, and a re-run into the same namespace completes it; only the `OK restored` line says it finished.
- **`--restore-from`** copies a snapshot into the data directory file by file, as the full sync did before BUG-0279, so a crash part way through leaves the same kind of copy. It runs once, by hand, on a spare.
- **Restore from S3** under a 5xx dies with the status. Under a body cut short it said OK (2026-11-06): restore verifies each object, then reads it again to copy it, the copy was not checked, and the S3 body reader took a closed connection for the end of the object. A MANIFEST cut part way restored as an older version of the database ([BUG-0281](bugs/0281-a-restore-whose-copy-of-an-object-was-cut-short-said-ok.md)). Restore now checks every object it writes against the verified set.
- **A failed scheduled backup reaches no operator.** The schedule writes each job's runs, failures and last error to `logs/backup-status` (`flintctl` passes `--status-file`), and nothing in either repository reads that file but two drills, `backup_seat_drill` and `backup_schedule_drill`. No metric, journal event or alert carries it, though ADR-0011 D8 names its rehearsal age as the alertable metric. Making it reach someone is a new metric and alert: an [amendment to ADR-0011 D8](adr/0011-backup-and-restore.md) was ACCEPTED 2026-11-11 (option C) and built: a read-only status port serving the restorable age against its bound, and the failure edges in the journal (`backup_status_drill`). Its ops half, the agent's `backup_overdue` page, follows in ops.
- **Still open:** nothing in this area's questions.

## E. Client connections and the wire protocol

**P2** · ≈ 3,300 lines · reviewer: network servers, the Redis protocol

Reading and writing RESP, the per-connection loop, the loading state, connection caps, and TLS. Errors here decide whether a bad client gets a clear refusal or takes resources from good ones.

**Where to look**

- [`crates/flint-resp/src/lib.rs:898-1078`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-resp/src/lib.rs#L898-L1078) decode, decode_at, find_crlf, parse_int
- [`crates/flint-resp/src/lib.rs:601-897`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-resp/src/lib.rs#L601-L897) reply, parse_hello, encode
- [`crates/flint-server/src/main.rs:3772-3906`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L3772-L3906) answer_over_cap, admit_to_reserve, read_one_command, read_first_command
- [`crates/flint-server/src/main.rs:3907-4198`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L3907-L4198) accept_while_loading, serve_loading
- [`crates/flint-server/src/main.rs:4286-4716`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L4286-L4716) serve: the connection loop
- [`crates/flint-server/src/main.rs:5561-5638`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L5561-L5638) read_admission, admit_collection_read
- [`crates/flint-tls/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-tls/src/lib.rs) mesh TLS config and streams
- [`crates/flint-tls/src/aio.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-tls/src/aio.rs) async TLS

**Questions to answer**

- On a malformed or oversized frame, is the client told why and disconnected, without allocating the size the frame claims?
- When a client disconnects mid-pipeline or mid-reply, is nothing left locked or queued on its behalf?
- Is output to a slow reader bounded?
- While a node is loading, can any command read partial data?
- Do TLS handshake and certificate failures log the peer and release the worker?

**Rules and history:** [ADR-0029](adr/0029-separate-the-read-lane-from-the-write-lane.md), [BUG-0184](bugs/0184-an-error-reply-could-carry-a-raw-newline-and-hang-the-client.md), [security.md](security.md)

**Swept so far (2026-11-13), by reading.**

- **Malformed and oversized frames:** `decode` refuses a bulk string over `MAX_BULK_LEN` (512 MiB) or an array over `MAX_ARRAY_LEN` (1 Mi elements) before allocating, and an array's first allocation is capped at 1,024 slots whatever it claims.
- **A client that leaves mid-pipeline or mid-reply** leaves nothing held: a pipelined batch's stripe guards, global guard and in-flight ticket are owned by its `PendingBatch` and drop with it.
- **A slow reader:** a connection's replies are written by its own thread, which a slow reader stalls and nothing else waits on; pub/sub output, the one stream a client does not ask for, is cut off past `OUTBOX_LIMIT_BYTES` (32 MiB), held by `a_connection_that_falls_behind_is_cut_off_not_buffered`.
- **While a node loads,** commands answer `LOADING` (BUG-0174).
- **TLS:** the handshake runs on the connection's own thread at its first read, so a client that never finishes it holds what any idle connection holds, which the connection cap bounds (`conn_cap_drill.sh`).
- **Still open:** nothing in this area's questions.

## F. Proxy: routing, retries and backend failures

**P2** · ≈ 1,900 lines · reviewer: network and distributed systems

How the proxy finds the right pair, follows MOVED, rediscovers a master after a failure, retries, and fans out. The main risks are retrying a write that already applied, and answering one client with another's reply.

**Where to look**

- [`crates/flint-proxy/src/main.rs:719-851`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L719-L851) try_reserve_family, coproc_call, route, learn_moved
- [`crates/flint-proxy/src/main.rs:977-1141`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L977-L1141) rediscover_after_failure, still_master, rediscover_for, apply_promote_hint
- [`crates/flint-proxy/src/main.rs:1398-1513`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L1398-L1513) call_raw, discover_master
- [`crates/flint-proxy/src/main.rs:1605-1885`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L1605-L1885) call, lease, call_private, call_slow, route_key, repair_reply
- [`crates/flint-proxy/src/main.rs:1886-2228`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L1886-L2228) forward_collect, forward, refresh_pair_master, fan_out
- [`crates/flint-proxy/src/apool.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/apool.rs) the async backend pool; its reader task at 162
- [`crates/flint-proxy/src/errors.rs:44-121`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/errors.rs#L44-L121) classify, observe, report

**Questions to answer**

- Which backend errors are retried, how often, and is a non-idempotent write ever retried after it may have applied?
- If a backend connection breaks mid-reply, can the next request on it read the rest of that reply?
- When one pair fails during a fan-out (cross-slot MGET, an FT query), does the client get an error, or a partial answer that looks complete?
- Are broken pooled connections dropped rather than reused?
- Is the resend of a `-INDEXED` refusal to the co-processor limited to writes outside a transaction, and sent once?

**Rules and history:** [ADR-0020](adr/0020-proxy-backend-multiplexing.md), [ADR-0021](adr/0021-proxy-async-worker-model.md), [ADR-0048](adr/0048-cross-slot-mget-through-the-proxy.md), [ADR-0049](adr/0049-cross-slot-rename-and-spring-sessions-login.md), [BUG-0041](bugs/0041-one-client-error-escaped-the-retry-budget-during-a-promotion.md), [BUG-0088](bugs/0088-failover-drill-sheds-on-the-shipped-write-deadline.md), [BUG-0098](bugs/0098-the-proxy-forwards-the-one-reply-that-means-retry-me.md), [BUG-0199](bugs/0199-the-proxy-leaked-every-private-connection-and-the-leak-failed-over-a-serving-master.md), [BUG-0200](bugs/0200-a-family-command-blocked-its-proxy-worker.md), [retry-safety.md](retry-safety.md)

**Swept so far (2026-11-13).**

- **A frozen master:** the proxy's backend dial had no budget, so through a failover of a master that froze rather than died, a client waited out the freeze or was answered an error after the replica had been promoted ([BUG-0288](bugs/0288-a-proxy-client-waited-out-a-frozen-master-after-its-replica-was-promoted.md)). The dial now runs within `BACKEND_TIMEOUT`, held by `proxy_frozen_master_drill.sh`.
- **A non-idempotent write retried after it may have applied:** not on a node that stalls. Frozen 6 to 30 s with one `INCR` in flight, a single node applied it once, and a frozen master whose replica was promoted applied it once on the new master. Every retry `forward` makes follows an error or a timeout, so a write staged on a live connection before a freeze can still apply on the old master after it thaws, if it has not fenced itself (ADR-0018) by then; not measured. A write in flight when its master dies is retried on the promoted replica, which may already hold it by replication: that is a second apply, and `retry-safety.md` does not say that the proxy retries for the client. Not measured; proposed as a question for the retry-safety page, not built.
- **A connection broken mid-reply, and broken pooled connections,** by reading: the pooled connection's reader marks it dead on end of stream, a protocol error or an unsolicited reply, and fails every reply still owed with the cause; `conn_for` dials afresh for a dead connection, a reply that timed out retires its connection, and a private connection that failed is shut down and removed. No later request reads the rest of an earlier reply.
- **A fan-out that loses a pair** answers an error, by reading: `DBSIZE`, `FLUSHALL` and `PROXYINDEXED` refuse any reply that is not an answer, a split `MGET` or multi-key `DEL`/`UNLINK`/`EXISTS` returns the first error, and `KEYS` and `SCAN` refuse a pair with no known master. A split `DEL` that fails part way has deleted the keys of the pairs before the failure, and says so only as the error; `DEL` is safe to retry.
- **The `-INDEXED` resend** goes to the FT co-processor once, and only for a command outside a transaction and not on a co-processor's own channel, by reading.
- **Still open:** nothing in this area's questions; the retry of a write in flight at master death is the open question above.

## G. Proxy: client sessions

**P2** · ≈ 3,500 lines · reviewer: network servers, multi-tenant systems

One client's session through the proxy: auth, quotas, MULTI/EXEC pinned to a backend, pub/sub, the near cache, and the control-plane snapshot that names tenants.

**Where to look**

- [`crates/flint-proxy/src/main.rs:1142-1365`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L1142-L1365) apply_snapshot, quota_gate
- [`crates/flint-proxy/src/main.rs:2229-2753`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L2229-L2753) is_internal_only, auth_step
- [`crates/flint-proxy/src/main.rs:2754-3307`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L2754-L3307) serve_client
- [`crates/flint-proxy/src/main.rs:3308-3690`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L3308-L3690) reset, abort_txn, refuse_in_txn, call_pinned, transaction_step
- [`crates/flint-proxy/src/main.rs:3740-3988`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L3740-L3988) family_command, family_grant, FT paging
- [`crates/flint-proxy/src/main.rs:6727-6772`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L6727-L6772) the accept loop: one spawn_local task per client
- [`crates/flint-proxy/src/pubsub.rs:266-340`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/pubsub.rs#L266-L340) pub/sub link tasks
- [`crates/flint-proxy/src/pubsub.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/pubsub.rs) pub/sub fan-in
- [`crates/flint-proxy/src/cache.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/cache.rs) near cache

**Questions to answer**

- Does an auth failure look the same whether the token is unknown or wrong, and is it counted?
- If a control-plane snapshot fails to apply, does the proxy keep serving the last good one?
- If the pinned backend dies between MULTI and EXEC, does the client get `EXECABORT` rather than a partial apply?
- When a backend is lost, are subscribers told, or do they silently stop receiving?
- If an invalidation cannot be delivered, is the near-cache entry dropped rather than served stale?

**Rules and history:** [ADR-0012](adr/0012-same-slot-transactions.md), [ADR-0030](adr/0030-fleet-growth-and-a-tenants-proxy-subset.md), [ADR-0031](adr/0031-invalidating-a-near-cache-entry-the-proxy-did-not-write.md), [ADR-0053](adr/0053-transactions-across-slots-measured.md), [BUG-0081](bugs/0081-a-benign-read-timeout-rotates-the-proxys-control-plane-seat.md), [BUG-0202](bugs/0202-cpwatch-has-no-keepalive-so-idle-proxies-rotate-and-the-control-plane-leaks-a-thread-per-rotation.md), [BUG-0264](bugs/0264-the-proxy-liveness-check-was-a-refused-operator-command.md), [tenant-guide.md](tenant-guide.md)

**Swept so far (2026-11-13).**

- **The near-cache:** the proxy sends no invalidations between proxies, so the question becomes its own promise, read-your-own-writes through one proxy, and that broke: a GET that read before a write through the same proxy and came back after the write's invalidation cached the old value, and the writer read it back for up to the TTL ([BUG-0289](bugs/0289-a-proxy-near-cache-fill-that-raced-a-write-served-the-writer-its-old-value.md)). A fill now carries a ticket from its miss and is dropped if its key was invalidated since; `proxy_cache_ryow_drill.sh` holds it.
- **Auth failures** look alike and are counted, by reading: a token the proxy does not hold is `WRONGPASS invalid token` whatever it is, and `auth_fail_total` counts it. One difference stays: a session already authenticated as one tenant that presents another tenant's valid token is answered `already authenticated as another tenant`, uncounted, where an invalid one is `WRONGPASS`, so a session can test a guess for validity. Tokens are random, so this is noted, not changed.
- **A control-plane snapshot that fails to apply** leaves the last good one, by reading: a frame that is not a `SNAPSHOT` with a version, pairs and tenants is ignored and not acknowledged. A well-formed frame with an entry that does not parse has that entry skipped, not the frame refused: a slot range or an ownership exception that does not parse leaves routing to the pair's default, which a node's `-MOVED` corrects.
- **The pinned backend lost between MULTI and EXEC** ends in a visible abort with nothing applied: held by `txn_failure_drill.sh` (BUG-0190).
- **Subscribers when a backend is lost are not told.** The proxy redials the link and registers its subscriptions again, and messages published in between are lost: delivery is at most once, as the module says. Unlike a Redis client, whose own connection breaks, the client's connection to the proxy stays up, so it cannot tell that it missed anything. A design question, not built: closing the subscribed clients' connections when a link is lost would let them notice, at the cost of every subscriber reconnecting at each failover.
- **Still open:** nothing in this area's questions.

## H. Scripts and transactions

**P2** · ≈ 3,800 lines · reviewer: Rust, Lua and Redis semantics

EVAL and EVALSHA in the embedded Lua VM, the key guard that limits what a script may write, and MULTI/EXEC/WATCH. A missed error here applies half a script or half a transaction.

**Where to look**

- [`crates/flint-server/src/script.rs:136-390`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/script.rs#L136-L390) compile, sandbox, build
- [`crates/flint-server/src/script.rs:391-727`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/script.rs#L391-L727) run, give_back, execute
- [`crates/flint-server/src/script.rs:754-956`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/script.rs#L754-L956) redis_call, err_table, to_lua, to_reply
- [`crates/flint-server/src/script.rs:1127-1279`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/script.rs#L1127-L1279) refusal, KeyGuard and refuses_write
- [`crates/flint-server/src/script_libs.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/script_libs.rs) cjson, cmsgpack, struct, bit: decoding script input
- [`crates/flint-server/src/main.rs:4717-4949`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L4717-L4949) transaction_control
- [`crates/flint-server/src/main.rs:5227-5345`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L5227-L5345) exec_transaction, commit_watched
- [`crates/flint-server/src/commands.rs:122-200`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands.rs#L122-L200) queue_time_error: what poisons a transaction
- [`crates/flint-commands/src/scripts.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-commands/src/scripts.rs) script key classification

**Questions to answer**

- Intended, not a bug: an uncaught error, the time limit or the memory limit discards everything a script wrote, while a script that returns `redis.error_reply` has completed and its writes commit (`script::Outcome`, ADR-0051). Does every path end in one of those two, including a `pcall` that catches a refusal and goes on?
- What limits a runaway script (time, memory), and what happens to its connection and locks when it is stopped?
- Can any path in `script_libs.rs` panic on input a script controls?
- Intended, not a bug: a queue-time error (unknown command, arity, cross-slot) makes EXEC answer `EXECABORT` having applied nothing, while a runtime error (WRONGTYPE, a bad float) is one element of EXEC's reply and the other commands apply, as in Redis (`command-support.md`). Does a failure of admission or of the commit itself (the disk guard, a write stall, a storage error) behave like the first kind, applying nothing, and never like the second?
- If the storage write in `commit_watched` fails, what does the client see, and is WATCH state cleared?

**Rules and history:** [ADR-0012](adr/0012-same-slot-transactions.md), [ADR-0051](adr/0051-rate-limiters-measured-and-running-lua.md), [ADR-0052](adr/0052-job-queues-on-flint-measured.md), [ADR-0053](adr/0053-transactions-across-slots-measured.md), [ADR-0060](adr/0060-redisearch-ft-vector-surface.md), [BUG-0181](bugs/0181-a-cross-slot-mset-in-multi-failed-alone-and-the-rest-applied.md), [BUG-0189](bugs/0189-a-script-longer-than-4-kib-was-refused-as-an-oversized-key.md), [command-support.md](command-support.md)

**Swept so far (2026-11-13), by reading.**

- **The script libraries do not recurse on a script's input past a bound:** cjson's encoder and decoder and cmsgpack's decoder walk with stacks of their own, at Valkey's depths (1,000) and with its messages, and cmsgpack's encoder recurses no deeper than `MSGPACK_MAX_NESTING` (16). Not fuzzed.
- **A refused admission or a failed commit of `EXEC`** applies nothing: the transaction clears the single command's gates (`check_node_health`, `admit_write_path`) over its whole queue before it takes the lock, and commits one `WriteBatch`; a failed commit answers `ERR transaction commit failed: …` and an engine fault `ERR transaction aborted, nothing applied: …` (BUG-0284). Neither is `EXECABORT`, and both are an error reply to `EXEC` a client raises on.
- **WATCH** is cleared before the commit, whatever it answers (`TxnState::end`).
- **Every script path ends in a discard or a commit (2026-12-10, measured):** an uncaught error, the time limit and the memory limit discard; a script that ends normally commits, an error reply included. A `pcall` that caught a failed allocation let the script go on and commit ([BUG-0292](bugs/0292-a-script-that-caught-its-memory-limit-with-pcall-went-on-and-kept-its-writes.md)); it is now stopped at the memory limit, as the time limit and an abandoned script already were. A `pcall`ed refusal by `KeyGuard` discards that command's overlay. Fourteen commands that write one key from another were run against a wrong-typed key: none wrote half its effect before answering an error, which a `pcall` would otherwise commit. A script whose read the engine failed answers `ERR script aborted, none of its writes applied` (BUG-0284).
- **A runaway script** is stopped by the instruction hook at the time limit (50 ms), in a `pcall`, an `xpcall` or a coroutine, and by the allocator at the memory limit (64 MiB). Its writes were buffered, so nothing reaches the store; the key locks are its caller's and are released when the command returns; the Lua state is dropped, not reused. Time spent inside a library implemented in Rust (`cjson`, `cmsgpack`) is not counted by the hook until Lua runs again, and is bounded by its input, which the memory limit bounds.

## I. Slot migration and rebalancing

**P2** · ≈ 2,300 lines · reviewer: distributed systems

Moving slots between pairs: the copy, the phase records, the cut-over, the purge of the source, and recovery after a crash at any step. A mistake here leaves a slot owned by no pair, or by two.

**Where to look**

- [`crates/flint-server/src/migrate.rs:276-674`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/migrate.rs#L276-L674) migrate_in
- [`crates/flint-server/src/migrate.rs:675-868`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/migrate.rs#L675-L868) ask_source_phase, classify_source_phase, set_slot_phase, purge_slot_rows
- [`crates/flint-server/src/migrate.rs:1135-1267`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/migrate.rs#L1135-L1267) call_retrying, call_once_with
- [`crates/flint-storage/src/migration.rs:42`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/migration.rs#L42) migrate_slots
- [`crates/flint-storage/src/manifest.rs:126-212`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/manifest.rs#L126-L212) is_inflight, needs_recovery, slot_ownership
- [`crates/flint-storage/src/manifest.rs:293-415`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/manifest.rs#L293-L415) migration records and their scans
- [`crates/flint-controller/src/main.rs:1767-2122`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L1767-L2122) has_inflight_migration, execute_move, recover_migrations
- [`crates/flint-balance/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-balance/src/lib.rs) the rebalance planner

**Questions to answer**

- If the source, the target or the controller dies at each phase, is recovery idempotent, and can a slot end up owned by no pair or by two?
- Can `purge_slot_rows` run after a copy that did not complete?
- Which errors does `call_retrying` retry, and is a batch that was partly copied safe to send again?
- Malformed migration rows are skipped. Is a skip logged, so a corrupt record is noticed?

**Rules and history:** [ADR-0023](adr/0023-slot-aligned-bulk-eviction.md), [ADR-0030](adr/0030-fleet-growth-and-a-tenants-proxy-subset.md), [architecture.md](architecture.md)

**Swept so far (2026-11-13).**

- **A migration record that does not decode** stops the node at its next start since BUG-0287 (`scan_all_migrations_checked` answers `Corrupt`, and startup refuses the store), so a corrupt record is noticed. While the node runs, `FLINTSLOTSTATS` and `FLINTMIGRATIONS` still list through the unchecked scan, which skips such a record without a word.
- **A record that cannot be read** is no longer read as no record (BUG-0287): the slot gate refuses the command, and `FLINTMIGRATEOUT` ships nothing.
**Swept 2026-12-10.**

- **`call_retrying` retries only `Err`**, which means no reply arrived in the budget, and only for the control calls (`FLINTINDEXEDROW`, `FLINTSLOTFREEZE`, `FLINTSLOTMOVED`, `FLINTSLOTABORT`), each idempotent at a bumped epoch. A refusal (`Value::Error`) is the source's answer and is not retried. The copy stream is never resent within an attempt: a read that times out is waited on until the attempt's 120 s deadline, and the deadline, a closed link or any other error rolls the attempt back.
- **A partly copied slot was not safe to copy again** (BUG-0296, FIXED): the rows a failed attempt left stayed on the destination, and a retry copied on top of them, so a key the source deleted in between came back. The destination now empties the slot once the source accepts the copy.
- **The source's purge could follow an incomplete copy** (BUG-0297, FIXED 2026-12-19): under write load the destination ended its drain on a caught-up frame sent before the freeze, so writes the source acknowledged after it were never copied, and the handoff purged them. The drain now ends at the source's `latest_seq` read after the freeze. A write admitted before the freeze and committed after that read is still not covered (not observed, not measured).
- **Still open:** the crash matrix (each party dying at each phase) was not swept again here; `slot_cutover_recovery_drill.sh`, `slot_cutover_drill.sh` and BUG-0132's fix are what hold it today.

## J. Commands and data types

**P3** · ≈ 17,000; split by family lines · reviewer: Redis and Valkey semantics

The refusals every command gives for bad arguments, wrong types and limits, and the multi-step commands that must validate before they write. The main risk is a wrong answer without an error.

**Where to look**

- [`crates/flint-server/src/commands.rs:346-611`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands.rs#L346-L611) Dispatcher
- [`crates/flint-server/src/commands.rs:612`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands.rs#L612) dispatch, and the per-command arms after it
- [`crates/flint-server/src/commands/streams.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands/streams.rs) streams
- [`crates/flint-server/src/commands/streams/groups.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands/streams/groups.rs) consumer groups
- [`crates/flint-server/src/commands/geo.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands/geo.rs) GEO
- [`crates/flint-server/src/commands/json.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/commands/json.rs) JSON
- [`crates/flint-server/src/json_path.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/json_path.rs) JSONPath
- [`crates/flint-storage/src/strings.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/strings.rs) strings, also hashes.rs, lists.rs, sets.rs, zsets.rs
- [`crates/flint-storage/src/hll.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/hll.rs) HyperLogLog, also bloom.rs, json.rs, streams.rs
- [`crates/flint-commands/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-commands/src/lib.rs) the read/write classifier

**Questions to answer**

- Does each refusal match Valkey's text and kind (`WRONGTYPE` or `ERR`)? Which ones does the conformance oracle not cover?
- Are integer overflow, NaN, infinity and out-of-range arguments refused rather than wrapped or stored?
- Do multi-key and multi-step commands (the STORE variants, RENAME, BF.INSERT) validate everything before their first write?
- Can a command misclassified as a read in `flint-commands` write on a replica?

**Rules and history:** [ADR-0025](adr/0025-stream-collection-reads-instead-of-materialising-them.md), [ADR-0054](adr/0054-jsonpath-multi-match.md), [ADR-0055](adr/0055-the-rest-of-the-json-family.md), [BUG-0103](bugs/0103-the-matrix-promised-every-command-was-gated-and-a-1000x-unit-error-passed.md), [BUG-0185](bugs/0185-expire-refused-redis-7s-nx-xx-gt-lt.md), [BUG-0208](bugs/0208-json-numincrby-stored-a-wrong-integer-without-an-error.md), [BUG-0213](bugs/0213-arguments-redis-refuses-were-accepted.md), [BUG-0225](bugs/0225-small-refusals-and-error-texts-that-differed-from-valkeys.md), [BUG-0230](bugs/0230-sorted-set-refusals-and-a-minus-zero-reply-that-differed-from-upstream.md), [BUG-0236](bugs/0236-json-errors-were-flints-words-not-redisjsons.md), [BUG-0237](bugs/0237-a-bloom-batch-hid-a-partial-write-behind-one-error.md), [BUG-0240](bugs/0240-bloom-argument-errors-were-flints-words-and-order.md), [BUG-0251](bugs/0251-a-store-refused-for-its-size-deleted-its-destination-first.md), [command-support.md](command-support.md)

**Swept 2026-12-21** (release `flint-server` of `2d4a91dc`, `--engine mem`, against Valkey 9.1.0 on the same laptop).

- **No write is classified as a read.** The dispatcher answers 216 commands; 114 names are writes in `flint-commands`, 86 reads, and 20 are neither, which the replica gate lets through. None of the 20 writes the keyspace: `HKEYS`, `HMGET`, `HVALS` and `TYPE` are reads not marked replica-servable (so a replica-read router leaves them on the master, which costs reads, not data), `BF.SCANDUMP` and `BF.LOADCHUNK` are refused outright, and the rest are pub/sub, `SCRIPT`, `SELECT`, `COMMAND`, `ECHO` and `PING`. Commands answered in `main.rs` rather than the dispatcher (the `FLINT*` verbs that write) check the role themselves, as `FLINTINDEXED` does.
- **Numeric limits are refused, not wrapped or stored.** 208 command lines, setup included, at the edges (i64 bounds on `INCRBY`/`DECRBY`/`HINCRBY`, `inf`/`nan`/`1e308` overflow on the float increments, `ZADD`/`ZINCRBY` toward `inf - inf`, `WEIGHTS nan`/`inf` on the zset algebra, `SETRANGE`/`SETBIT` offsets, `BITFIELD` widths and overflow modes, expiries at i64 max, i64 list indexes and counts, `GEOADD` outside its ranges, `SCAN` cursors past u64) answered as Valkey did, except where Flint refuses and Valkey does not: `SET .. PX` and `PSETEX` at i64 max (Valkey answers OK), `INCRBYFLOAT k 0x10` (Valkey reads hex and answers 16), and `LSET` at an i64 index, where Valkey answered OK and wrote over elements that exist (`LSET` at i64 max and then at i64 min on `a b c` left `x b x`) and Flint answers `ERR index out of range`. None is a wrong answer from Flint; the three refusals are divergences a client would see as errors.
- **Multi-step commands validate before they write.** 87 lines against Valkey, then 64 on Flint alone for the families Valkey 9.1 does not carry: every STORE variant (`ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, `ZRANGESTORE`, `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE`, `GEOSEARCHSTORE`, `BITOP`, `PFMERGE`) with a wrong-type source or a bad option, the moves (`SMOVE`, `LMOVE`, `RPOPLPUSH`, `BLMOVE`, `LMPOP`) into a wrong-type key, `ZADD`, `HSET`, `MSET` and `GEOADD` with one bad pair among good ones, `RENAME` from a missing key, `BF.INSERT` with each bad option (capacity 0, error rate 0 or 2, an unknown word) and `JSON.MSET`, `JSON.ARRAPPEND`, `JSON.ARRINSERT` and `JSON.MERGE` with one bad document or path among good ones. Each answered an error and left every key it names as it was, the destination included, as Valkey did where Valkey has the command. Differences seen were refusals only: `MSETNX` is not a Flint command, and `COPY .. DB 1` is refused because a seat has one database.
- **Still open:** nothing in this area's questions. Not compared with RedisBloom: `BF.INSERT .. EXPANSION 0` creates a filter on Flint.

## K. Vector and FT co-processor

**P3** · ≈ 5,600 of service code, ≈ 9,000 of parsers lines · reviewer: Rust concurrency, search

flint-vec: the VEC and FT families, its channel to the pairs, rebuild after a restart, and persistence; plus the prefix rows the data nodes keep so writes cannot bypass an index.

**Where to look**

- [`crates/flint-vec/src/main.rs:303-598`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/main.rs#L303-L598) claim_vec_dir, serve, handle_flintfam, open_channel
- [`crates/flint-vec/src/main.rs:599-1041`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/main.rs#L599-L1041) rebuild_chunk, install, perform_persist, run_persist
- [`crates/flint-vec/src/main.rs:1042-1097`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/main.rs#L1042-L1097) send_cmd, read_reply
- [`crates/flint-vec/src/ftchan.rs:126-520`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/ftchan.rs#L126-L520) call, read_doc, aggregate, search, write
- [`crates/flint-vec/src/ftchan.rs:521-647`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/ftchan.rs#L521-L647) fill_chunk, run_fill, lend_to_fill
- [`crates/flint-vec/src/ftstore.rs:835-897`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/ftstore.rs#L835-L897) plan_ft_write
- [`crates/flint-vec/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/lib.rs) the VEC family
- [`crates/flint-server/src/indexed.rs:68-151`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/indexed.rs#L68-L151) load, of, under, refusal: the node's prefix rows

**Questions to answer**

- There are 32 `lock().expect` calls (ftchan.rs 18, main.rs 10, ftstore.rs 4). A panic while one of those locks is held poisons it, and every later call on it panics. Is a panic reachable from tenant input or from a pair's reply?
- If a write reached the pair but its read-back or indexing failed, how long is the index behind, and who notices?
- On rebuild, rows of the wrong length are skipped. Are skips counted and reported?
- If the channel to a pair is lost mid-write, does the client get `COPROCUNAVAIL`, and can its retry apply the write twice?
- Can a failed persist leave the durable index state behind memory with no record of it?

**Rules and history:** [ADR-0059](adr/0059-vector-search-filtered-by-metadata.md), [ADR-0060](adr/0060-redisearch-ft-vector-surface.md), [ADR-0061](adr/0061-vector-range-queries.md), [ADR-0062](adr/0062-geo-fields-in-ft.md), [ADR-0063](adr/0063-full-text-search-in-ft.md), [ADR-0064](adr/0064-ft-aggregate-and-cursors.md), [BUG-0200](bugs/0200-a-family-command-blocked-its-proxy-worker.md), [BUG-0203](bugs/0203-flint-vec-ignored-bind-and-listened-on-every-interface.md), [BUG-0265](bugs/0265-a-rebuild-installed-the-rows-a-tenant-planted-unchecked.md), [BUG-0271](bugs/0271-a-backfill-moved-written-documents-out-of-write-order.md), [vectors.md](vectors.md)

**Swept 2026-12-21.**

- **An FT rebuild took a failed read for an absent document** (BUG-0301, FIXED): any error answer to `HGETALL` or `JSON.GET` was read as "another type", and one to the index, definition, document or alias list as an empty list, so an index rebuilt over one unreadable block answered 1,932 of 2,000 with nothing said. Only a wrong-type answer means that now. A pair that is down did not reach it: the channel's 5 s timeout came first, and the rebuild waited.
- **A panic under a lock** no longer leaves a process that serves no one (read): `held` ends the process on a poisoned lock and every namespace rebuilds, and a panic while a command is planned answers that command only (BUG-0277, ADR-0017's D2 amendment).
- **A write that landed but was not read back** takes its key out of the index, logs why, and answers `COPROCUNAVAIL the write landed but could not be indexed` (read). The index is short of that key until it is written again or the namespace rebuilds, and the client is the one told.
- **Skipped vector rows are counted and logged** on rebuild, by reason, with the first one named (read; BUG-0265). No metric carries the count.
- **A failed persist leaves the index untouched** and relays the pair's error (read): `VEC.*` commits to memory only after every durable step answered.
- **Still open:** a channel lost after a routed write was sent answers `COPROCUNAVAIL` without saying whether the write landed, as a client's own lost connection does. Every routed write but `EVAL` and `EVALSHA` gives the same result when repeated.

## L. Startup, configuration and shutdown

**P2** · ≈ 2,900 lines · reviewer: Rust, systems

Flags, environment knobs, opening an existing data directory, marker files, and leaving the process. The main risk is starting with a setting the operator did not ask for, without saying so.

**Where to look**

- [`crates/flint-server/src/main.rs:162-212`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L162-L212) hard_exit, reject_unknown_flags, arg
- [`crates/flint-server/src/main.rs:372-404`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L372-L404) internal_call_once
- [`crates/flint-server/src/main.rs:2142-3771`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-server/src/main.rs#L2142-L3771) main: about 1,600 lines of startup
- [`crates/flint-storage/src/rocks.rs:276-280`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-storage/src/rocks.rs#L276-L280) env_u64: an unparsable value is ignored
- [`crates/flint-proxy/src/main.rs:3717-3722`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L3717-L3722) parse_u64_knob: panics on a bad value
- [`crates/flint-proxy/src/main.rs:6400-6808`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-proxy/src/main.rs#L6400-L6808) main, after the first test module
- [`crates/flint-vec/src/main.rs:167-302`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-vec/src/main.rs#L167-L302) main
- [`crates/flint-controller/src/main.rs:129-164`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L129-L164) arg, arg_or
- [`crates/flint-controller/src/main.rs:1499-1723`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controller/src/main.rs#L1499-L1723) main
- [`crates/flint-controlplane/src/main.rs:1753-1862`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/main.rs#L1753-L1862) main

**Questions to answer**

- Does a malformed flag value refuse to start, or fall back to the default without a word? flint-server's main.rs has 47 `.parse().ok()` calls, several on flags, while the proxy's `parse_u64_knob` panics instead. Which behaviour is intended?
- `env_u64` ignores a value it cannot parse (`FLINT_BG_JOBS=four`). Should it refuse?
- Opening a data directory that is corrupt, half written, or from a newer format: does the node refuse with a clear message?
- On SIGTERM with writes in flight, are acknowledged writes durable, and does the process close RocksDB or leave through `hard_exit`?

**Rules and history:** [ADR-0024](adr/0024-boot-decision-counters-that-outlive-the-process.md), [BUG-0089](bugs/0089-a-failed-bring-up-is-not-fatal-and-its-reason-is-discarded.md), [BUG-0099](bugs/0099-node-env-accepts-a-name-no-seat-reads-and-says-nothing.md), [self-hosting.md](self-hosting.md)

**Swept so far (2026-11-19).**

- **A malformed flag value** fell back to the default without a word: 25 flags, among them `--min-replicas-to-write`, `--wal-fsync-ms` and `--lease-ttl-ms` ([BUG-0290](bugs/0290-a-flag-value-flint-server-could-not-parse-was-replaced-by-its-default-without-a-word.md)). `flag::<T>()` now refuses to start, status 2, naming the flag and value, as `reject_unknown_flags` does for an unknown name. The proxy's `parse_u64_knob` panics on a bad value, which also refuses to start; that is the intended behaviour, and its message is less legible.
- **A damaged data directory:** a missing or empty `CURRENT`, or an SST cut short, refuses to start with RocksDB's message (measured). A MANIFEST cut short opened an empty store, and the open deleted the SSTs that held the data, and the seat claimed (0,1) ([BUG-0291](bugs/0291-a-seat-whose-rocksdb-manifest-was-cut-short-opened-empty-and-deleted-its-data.md)). A read-only open before any write open now refuses an initialised store with no role row, and deletes nothing; a durable `latest_seq` floor, which would also catch a loss that keeps the role row's SST, is proposed, not built. A directory from a newer format cannot be told apart: Flint records no format version of its own; a design question, not built.
- **SIGTERM** has no handler, so it ends the process as a crash does, by reading: RocksDB is not closed and the WAL gets no last sync. An acknowledged write is in the WAL in the page cache before its reply, which outlives the process (the chaos drills hold zero acknowledged loss across process death); only a host lost before the next sync would lose the `--wal-fsync-ms` window, as for any crash.
- **An engine knob in the environment** that did not parse was ignored without a word: `FLINT_BG_JOBS=six` opened RocksDB with `max_background_jobs=2`, the default ([BUG-0294](bugs/0294-an-engine-knob-set-in-the-environment-that-did-not-parse-was-ignored-without-a-word.md)). The seat now checks the seven knobs `env_u64` reads before it opens the store, and refuses to start, status 2, naming the knob and value; `flint-storage` itself still ends nothing. The other `FLINT_*` variables the daemons read are test hooks.

## M. Operator tooling and the control-plane service

**P3** · ≈ 15,000 lines · reviewer: operations tooling, Rust

flintctl's lifecycle verbs (bootstrap, roll, upgrade, failover, verify, status), its remote calls, the control-plane service's tenant registry, the fleet journal and the exporter. Errors here mislead operators rather than clients.

**Where to look**

- [`crates/flint-ctl/src/main.rs:647-1366`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-ctl/src/main.rs#L647-L1366) call, call_slow, probe_target, call_seq, call_to, wait_pong
- [`crates/flint-ctl/src/main.rs:2466-2910`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-ctl/src/main.rs#L2466-L2910) spawn, spawn_node, seat_probe, wait_port_free
- [`crates/flint-ctl/src/main.rs:4653-5508`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-ctl/src/main.rs#L4653-L5508) call_cp, start_controller, bootstrap
- [`crates/flint-ctl/src/main.rs:5509-6379`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-ctl/src/main.rs#L5509-L6379) verify, verify_checks
- [`crates/flint-ctl/src/main.rs:7865-9334`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-ctl/src/main.rs#L7865-L9334) roll_gate, roll_node, controlled_failover, failover, roll_abort, upgrade
- [`crates/flint-ctl/src/main.rs:9848-10104`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-ctl/src/main.rs#L9848-L10104) host_spawn_under_systemd, host_command
- [`crates/flint-controlplane/src/main.rs:232-1446`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/main.rs#L232-L1446) handle: every control-plane verb
- [`crates/flint-controlplane/src/state.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-controlplane/src/state.rs) state
- [`crates/flint-journal/src/lib.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-journal/src/lib.rs) the best-effort event emitter
- [`crates/flint-exporter/src/main.rs`](https://github.com/Crestway-AI-LLC/flint-cache/blob/2c2c6281e386a1ab7a9908f516d7ed618db494c9/crates/flint-exporter/src/main.rs) Prometheus exporter

**Questions to answer**

- Does every remote call tell a failed ssh from an answer?
- When a roll or upgrade step fails, does it stop and leave the fleet serving?
- Does every `verify` check fail when it could not examine what it names?
- Are control-plane mutations validated before they are stored, and can a multi-row mutation fail halfway?
- Does the journal count the events it drops? Does the exporter show a failed scrape as missing rather than zero?

**Rules and history:** [ADR-0014](adr/0014-introspection-status-surface.md), [ADR-0028](adr/0028-a-verdict-must-name-what-it-examined.md), [ADR-0032](adr/0032-one-implementation-of-every-control-plane-mutation.md), [BUG-0083](bugs/0083-the-build-read-has-one-attempt-and-every-failure-looks-the-same.md), [BUG-0087](bugs/0087-upgrade-re-rolls-what-is-already-rolled.md), [BUG-0089](bugs/0089-a-failed-bring-up-is-not-fatal-and-its-reason-is-discarded.md), [BUG-0102](bugs/0102-three-more-remote-call-sites-read-a-failed-ssh-as-an-answer.md), [BUG-0119](bugs/0119-flintctl-panicked-on-a-master-that-was-merely-mid-promotion.md), [BUG-0159](bugs/0159-verify-has-no-controller-assertion-so-a-fleet-with-no-failover-passes.md), [BUG-0160](bugs/0160-the-raft-control-plane-accepts-what-single-node-refuses.md), [BUG-0264](bugs/0264-the-proxy-liveness-check-was-a-refused-operator-command.md), [release-checklist.md](release-checklist.md)

**Swept 2026-12-21.**

- **The journal did not count what it dropped** (BUG-0300, FIXED): `flint_journal::emit` swallowed every failure and read a control plane's `ERR journal append` as a delivery, so events sent to a control plane that was down or could not append vanished with nothing logged or counted. Each drop is now counted (`journal_events_dropped` in `flint-server`'s and `flint-backup`'s `FLINTINFO`) and logged once a minute with its cause.
- **The exporter shows a failed scrape as missing.** A target that does not answer, closes early, answers an error or answers something that is not RESP gives `{prefix}up 0` and no other series for it (read, and pinned by `a_dark_target_carries_no_version`), and a field whose value is not a number (`unknown`, `none`) is left out rather than exported as 0.
- **A control-plane change could fail halfway: kept in memory, refused to the caller, and pushed** (BUG-0302, FIXED). The single-node control plane changed its registry before saving it, so a refused save was live until the next restart. A restart at an older version then pushed nothing until it caught up (BUG-0303, FIXED), and a registry file with one damaged byte started an empty control plane that pushed no tenants to every proxy (BUG-0304, FIXED). The Raft seats apply only what their log has stored and refuse an unreadable store (BUG-0191).
- **A planned or automatic failover of a pair of three could pick the replica that was behind** (BUG-0305, FIXED): `seq_lag` describes the freshest replica, and neither the controller nor `flintctl` promoted that one.
- **Remote calls tell a failed ssh from an answer** (read, all 14 call sites): each checks the exit status as well as the spawn error, and says the seat or host is unknown rather than stopped, since BUG-0102.
- **`verify` fails on what it could not examine** (read): an unreachable member, control plane, co-processor or proxy is its own failed check. A check that needs a value a seat did not give is skipped, and that seat fails "fully staffed".
- **A failed roll or upgrade step stops the roll** (read): it exits before the next seat, with the old master still serving until its replica has rolled.
- **Recorded, not fixed:** the registry file is renamed into place without an fsync of its directory, so a host that loses power within seconds of a change can come back with the file before it (not measured). `expand`, `swap-node`, `add-replica` and `decommission-node` write the inventory in place, so a full disk at that moment can leave it cut short (not measured).

## N. Cross-cutting sweep

**P1** · whole tree · reviewer: anyone with grep and patience

The patterns that turn an error into silence, counted per crate. Each one is fine when it is deliberate and says why. The sweep asks that question of every site, starting with the crates that serve data.

| Crate | Lines | `expect` | `let _ =` | `.ok()` | `unwrap_or*` | `panic!` and kin | `eprintln!` |
|---|---|---|---|---|---|---|---|
| flint-server | 18,965 | 14 | 37 | 122 | 168 | 4 | 113 |
| flint-vec | 13,320 | 43 | 13 | 62 | 67 | 6 | 16 |
| flint-storage | 9,529 | 3 | 8 | 67 | 70 | 0 | 3 |
| flint-ctl | 7,105 | 54 | 19 | 63 | 93 | 28 | 155 |
| flint-proxy | 6,266 | 3 | 16 | 59 | 68 | 3 | 12 |
| flint-controlplane | 4,121 | 9 | 9 | 47 | 40 | 4 | 6 |
| flint-backup | 1,908 | 2 | 9 | 16 | 69 | 0 | 3 |
| flint-controller | 1,419 | 4 | 14 | 12 | 16 | 1 | 37 |
| flint-tls | 884 | 7 | 4 | 13 | 3 | 0 | 2 |
| others (8 crates) | 2,143 | 4 | 6 | 17 | 22 | 2 | 3 |
| **Total** | **65,660** | **143** | **135** | **478** | **616** | **48** | **350** |

Regex counts over non-test code at the pinned commit, comment lines left out; test modules (`cfg(test)` and `cfg(all(test, ...))`, wherever they sit in a file), test files, benches and the chaos and conformance harnesses are left out. `panic!` and kin includes `unreachable!`, `todo!` and `unimplemented!`. A count is where to start, not a finding.

**Questions to answer**

- Each `let _ =` on a `Result`: is dropping the error deliberate, and does a comment say why?
- Each `.ok()` or `unwrap_or*` on a fallible call: is the failure logged or counted somewhere, or does it become a default value?
- Each `expect`: is it an invariant the code itself guarantees, or can input, the disk or a peer reach it?
- Each `panic!` and `unreachable!` on a serving path: can a client, a peer or a corrupt row reach it?
- Locks: does each crate either recover poisoned locks or make sure no panic can happen while one is held?
- Tasks: is every Tokio `JoinHandle` awaited or checked, so a task that panicked or failed is noticed rather than dropped?
- Is each `eprintln!` on an error path matched by a counter an alert can watch? A log line no one reads is how BUG-0073 and BUG-0163 stayed unseen.

**Commands to start**

```bash
git grep -n 'let _ =' -- 'crates/*/src/*.rs'
git grep -nE '\.ok\(\)' -- 'crates/flint-server/src' 'crates/flint-storage/src'
git grep -n 'lock().expect' -- 'crates/*/src'
git grep -nE 'panic!|unreachable!' -- 'crates/*/src'
```

**Rules and history:** [ADR-0028](adr/0028-a-verdict-must-name-what-it-examined.md), [BUG-0073](bugs/0073-a-panicking-snapshot-thread-wedges-a-pair-forever.md), [BUG-0083](bugs/0083-the-build-read-has-one-attempt-and-every-failure-looks-the-same.md), [BUG-0089](bugs/0089-a-failed-bring-up-is-not-fatal-and-its-reason-is-discarded.md), [BUG-0163](bugs/0163-rewind-snapshots-are-never-pruned.md)

**Swept so far (2026-11-02, against main after the pin).**

- **`eprintln!` and `println!`:** each panics when its write fails, and a seat logs to its own data volume. Every daemon line now goes through `flint-log`, which drops a failed write ([BUG-0276](bugs/0276-a-full-log-volume-killed-the-disk-guard-silently.md)).
- **Locks in `flint-vec`:** the co-processor planned every command under one store lock and called `lock().expect` on it. A randomized run of its planners found six single commands that panicked there, and the panics poisoned the co-processor for every tenant ([BUG-0277](bugs/0277-one-tenant-s-count-poisoned-the-co-processor-for-every-tenant.md)). Every lock now goes through `held`, and a planning panic answers its own command (ops ADR-0017's D2 amendment). After the fix, 4 million randomized commands found no panic.
- **Counts from a client in `flint-proxy`:** `BLMPOP`'s and `BZMPOP`'s count wrapped `3 + n` ([BUG-0278](bugs/0278-a-blmpop-count-near-2-64-closed-the-client-s-connection-at-the-proxy.md)). The proxy's other counts already saturate.
- **The server's `Dispatcher`:** about a million randomized commands, mutated from the 2,477 distinct commands in the conformance harness's and the crates' tests, found no panic. A third of them were answered with something other than an error.
- **`let _ =` on a storage write:** `RocksKv`'s `Kv::put` and `delete` dropped RocksDB's error, because the trait returns none. This sweep said acknowledged writes did not take that path, and only a plain `SET k v`, `EXEC`, scripts and the write queue did not: every other write did, and was answered as written when RocksDB refused it ([BUG-0283](bugs/0283-a-write-the-storage-engine-refused-was-answered-as-written-unless-it-was-a-plain-set.md), area A). A refusal is now recorded for the command that made it. What calls `put` and `delete` without reading that record is best-effort (GC, lazy expiry, the purge of a slot this node has disowned). `repl.rs`'s dropped index write says why.
- **Accept loops (2026-12-10, measured on Linux):** all nine daemons' accept loops answered a failed accept with `continue`; out of descriptors, `accept` fails at once and leaves the connection queued, so a seat spun one core with nothing in the log ([BUG-0293](bugs/0293-an-accept-loop-out-of-file-descriptors-spun-a-core-and-said-nothing.md)). They now back off and log through `flint_log::AcceptFailures`.
- **The server's long-lived threads:** replication, WAL fsync, the disk guard, lease renewal and its watchdog, and GC end the seat on a panic, and the reporting threads count theirs in `thread_panics_total` ([ADR-0065](adr/0065-a-seat-whose-vital-thread-panics-ends-itself.md), built 2026-11-02).
- **Other daemons' threads and tasks (2026-12-20).** Every build unwinds on a panic (no `panic = "abort"`, no panic hook), so a panic on a spawned thread or task ends only that thread or task. What each long-lived one does:
  - `flint-proxy`'s control-plane watch (one `std` thread, never joined): its body and `apply_snapshot` hold no `expect`, `unwrap`, unchecked index or panicking macro. If it did end, the proxy would keep routing on its last table.
  - `flint-proxy`'s locks: each is taken with `if let Ok`, `let Ok(..) else` or `.ok()?`, so a poisoned lock is skipped, not panicked on. `apply_snapshot` would then stop installing routes, tenants or admin digests, and `quota_gate` would let every command through, with nothing logged. The sections held under these locks contain no panic site (hot-key counters, token buckets, the cursor table, routing replacement), so nothing poisons them today.
  - `flint-controlplane`'s Raft tasks: the Raft core's watcher exits the seat when the core stops (BUG-0282). The RPC listener (`serve_rpc`) loops forever and backs off on a failed accept (BUG-0293). Each connection task ends with its connection.
  - `flint-vec`'s expiry sweep (`std` thread): a panic stops the sweep, and the comment says why that is acceptable. Expiry is enforced on read; the sweep only frees memory early. A rebuild chunk's panic is caught and counted (ops ADR-0017 D2).
  - `flint-controller`'s snapshot thread: an unwind clears its in-flight flag (BUG-0073's guard).
- **`.ok()` and `unwrap_or*` (2026-12-20), by what the default stands in for:**
  - **Configuration.** flint-server's flags and engine knobs already refuse a value they cannot parse (BUG-0290, BUG-0294). flintctl's inventory did not: 21 numeric keys read with `val.parse().ok()` and six on/off keys read as `val == "on"` turned `min-replicas one` or `tls yes` into "absent" or "off", and `reload` said it had pushed them ([BUG-0299](bugs/0299-an-inventory-value-flintctl-could-not-read-was-dropped-and-reload-said-it-was-pushed.md)). They now stop flintctl, naming the line.
  - **A store read.** `Kv::get` answers `None` for a read RocksDB could not do, and records it for the command (BUG-0284), and a command that saw one writes nothing (`writes_withheld`), so `kv.get(..).unwrap_or_default()` in `bloom.rs` and the other read-modify-write sites cannot write over a block they failed to read. Outside a command's watch, `ReplLog::last_applied` turns a failed read of its cursor row into 0, the cursor of a replica that has applied nothing, and `upidx_hint` into 0, a walk from the start. Neither is logged. Measured 2026-12-21 (release `flint-server` of `2d4a91dc`, `--engine rocks`, a master and a replica on a laptop): the replica's cursor row flushed to an SST without its role row, that SST's first data block overwritten, the replica started again. It did not reach the cursor read: its startup scan of the slot migration records seeks into the same block, failed, and the seat refused to start naming BUG-0287. Running (read, not measured): the master drops an `ACK` below the cursor it served and counts it (`acks_below_cursor`, BUG-0175); a reconnect at 0 is either refused as a WALGAP and re-seeded, or streamed from the first retained batch, which ends where the copy was (no merge operators are configured) but passes back through older values on the way, and a replica serving reads answers them meanwhile. `upidx_hint`'s 0 is a walk from the start: slower, the same answer. Not changed: the startup refusal is the case that matters, and neither running path could be made to fail on purpose to test a log line. A cursor row that is the last key of its block, so that the migration seek lands in the next one, would reach the 0 at startup; that layout was not built.
  - **Files and sockets.** A search for `let _ =`, `.ok()` and `unwrap_or*` on a file, socket or channel call outside tests found 74 sites across all crates. In the daemons each is one of: a timeout or `nodelay` set on a socket, a reply written to a connection that is already failing, a send to a receiver that may have gone, best-effort clean-up of a temporary file, or a read of `/proc` or a certificate whose absence the caller handles. Two drop a failure without a word: `flint-backup`'s status file (`write`, then a `rename` whose error is dropped), which then keeps its last verdict, and the journal's rotation, whose failed `rename` leaves the live file growing past its rotation size. flintctl's 16 sites were not read one by one.
  - **Decoding a row.** A stored row of the wrong length decodes to 0 (a zset score, a stream group's counters) rather than failing. RocksDB's block checksums turn disk damage into a read error first, so only a bug in Flint's own encoding reaches these.
  - **Arithmetic.** Most `unwrap_or` sites saturate a conversion (`u64::try_from(..).unwrap_or(u64::MAX)`) or supply an absent optional argument's default, which is what they say.
- **Still open:**
  - `flint-controlplane`'s Raft frame reader (`ha.rs`'s `read_framed`) allocates whatever length a peer's 4-byte prefix claims, up to 4 GiB, before reading it. Only a mesh peer can reach that port when internal TLS is on. Not measured: on Linux a claim larger than RAM plus swap fails the allocation and aborts the seat.
  - `.ok()` and `unwrap_or*` in `flint-vec` and `flint-proxy` were not read site by site; the classes above were searched for across all crates.

Line ranges run from the first function named to the line before the next region, so a range can include a helper or two around the functions it names.
