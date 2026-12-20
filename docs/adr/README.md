# Architecture decision records

Decisions that shaped Flint, with the reasoning and the alternatives that
lost. Format and rationale: [0001](0001-record-architecture-decisions.md).

| ADR | Decision |
|---|---|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions |
| [0002](0002-encoding-abstraction.md) | Encoding abstraction: one envelope over a swappable `Kv` |
| [0003](0003-rocksdb-baseline.md) | RocksDB as the v0 engine, measured rather than assumed |
| [0004](0004-no-per-group-raft.md) | No per-group Raft: epoch fencing in the node's own manifest |
| [0011](0011-backup-and-restore.md) | Backup and restore: per-pair checkpoints to object storage, restore only into a fresh cluster |
| [0012](0012-same-slot-transactions.md) | Same-slot MULTI / EXEC / WATCH: ship the three guarantees Flint can honestly give, document the fourth's absence |
| [0013](0013-user-driven-gc-primitives.md) | User-driven GC primitives: no eviction, but a loop the operator can close |
| [0014](0014-introspection-status-surface.md) | One status surface: a build stamp on every seat, `status --json` with drift detection, `CPMYSTATUS` for tenants (accepted and implemented in full: D1, D2, D3) |
| [0016](0016-bloom-filter-type.md) | Bloom filters as a native type: RedisBloom's `BF.*` protocol over a blocked filter, one row per block |
| [0018](0018-cp-held-leases.md) | The write lease is held at the control plane, not the controller |
| [0019](0019-rewind-rejoin-promotion-fences.md) | Rewind rejoin: promotion fences make failover RTO independent of dataset size |
| [0020](0020-proxy-backend-multiplexing.md) | Multiplex the proxy's backend hop: decouple send from receive so a pipeline survives it (implemented) |
| [0021](0021-proxy-async-worker-model.md) | Give the proxy bounded worker threads and async IO, so backend connections have few owners (implemented, stages 1-2) |
| [0022](0022-wal-retention-bounded-by-replica-progress.md) | WAL retention bounded by replica progress: back-pressure before a replica meets a deleted segment (amended — one sequence is ONE write, measured, so a fixed 16 KiB fired the shed ~16x early at 1 KiB values; the threshold now derives from OBSERVED bytes/sequence, floored so a tight budget cannot disable the gate) |
| [0023](0023-slot-aligned-bulk-eviction.md) | Slot-aligned bulk eviction: drop whole SSTs by slot range, when rewriting the namespace is the wrong price (proposed; amended 2026-10-16: the measurement it waits on was never taken, not merely still running -- and the same-dated ops bench that looks like it belongs to the OPS repo's ADR-0023, the S3 accelerator) |
| [0024](0024-boot-decision-counters-that-outlive-the-process.md) | Boot-decision counters that outlive the process: make a rejoin LOOP visible without an evidence bundle (proposed) |
| [0025](0025-stream-collection-reads-instead-of-materialising-them.md) | Stream collection reads instead of materialising them |
| [0026](0026-admission-control-on-write-stall.md) | Admission control keyed on the master's own write stall, not on replica lag (proposed; amended — compaction tuning removes the collapse without shedding, so the gate is a backstop for where replica lag binds) |
| [0027](0027-shared-stripe-locks-for-pure-writes.md) | Shared-mode stripe locks for pure writes, so a pipeline can commit as one batch (implemented; its deadlock-freedom argument corrected, the write deadline's clock repaired after batching moved the commit outside it, and its ~2.2x demoted to a measurement OWED -- BUG-0078 showed both arms were measured through a ~50ms TCP stall) |
| [0028](0028-a-verdict-must-name-what-it-examined.md) | A verdict must name what it examined, and the naming must be refutable: five checks passed in one day about subjects nobody had asked about, and every one was caught by something that PRINTED what it looked at rather than by the check's own result. **ACCEPTED 2026-09-04** with a fourth obligation added on acceptance -- a failure names only what it OBSERVED, and where it cannot separate two causes it says so rather than choosing the more serious one -- on the evidence of seven verdicts in one day that named a product fault for a harness or timing condition, one of which reddened the v0.1.0-rc.68 release gate |
| [0029](0029-separate-the-read-lane-from-the-write-lane.md) | Separate the read lane from the write lane at the proxy's connection key: a backend connection is a strict FIFO because "position is the whole correspondence" (ADR-0021), so a slow write blocks every read queued behind it -- and ADR-0026 measured what a slow write is, an L0 stall that pins all 60 connections in flight with the master 92% idle. ADR-0021 removed head-of-line blocking behind STRANGERS' requests and could not touch blocking behind your own. Lane joins the connection key rather than opening a second pool, and read-your-own-writes is held by a barrier -- a client with a write in flight reads on the WRITE lane until it acks -- because splitting naively lets a GET overtake the SET in front of it. **ACCEPTED 2026-09-06** (proposed the same day) on its gating measurement, which was made rather than assumed. It was gated on one number: no drill measures read latency while writes stall, so the harm is certain in KIND and unmeasured in MAGNITUDE. The withdrawal criterion was "read p99 within noise of baseline" -- and it IS within noise, so that criterion would have withdrawn a confirmed defect: `read_under_stall_drill.sh` on the gate box reports read p99 0.239ms, flat, while ONE READ IN 230 WAITED 555ms, with the tail three orders of magnitude above the quiet maximum on both platforms. p99 is not where this harm lives; the criterion was wrong rather than the answer, and it is kept in the file with that noted. Same trap as the tenant-isolation exit clause reworded the same day, from the opposite direction. AMENDED the same day with two qualifications found by asking how it would be OBSERVED rather than by re-reading it: the harm needs the reader and writer on the SAME worker, since connections are round-robin and pinned for life, so a two-client drill on an 8-worker proxy would show nothing and retire the ADR for the wrong reason -- the measurement runs `--workers 1` and asserts `pool_lanes` is 1; and replica reads (D7, opt-in per tenant) ALREADY separate the lanes, since writes stay on the master, which narrows this to tenants not using them and adds a partial alternative the first version failed to list -- rejected as THE answer rather than AN answer, because it makes consistency the price of read isolation |
| [0030](0030-fleet-growth-and-a-tenants-proxy-subset.md) | Fleet growth and a tenant's proxy subset: membership changes reach subsets in one direction only, and it is the one that degrades -- ACCEPTED and implemented 2026-09-14, DelProxy now refills the hole it makes to the subset's own width |
| [0031](0031-invalidating-a-near-cache-entry-the-proxy-did-not-write.md) | Invalidating a near-cache entry this proxy did not write: v1's contract IS the TTL, the exposure is cross-client, and a naive cross-proxy invalidation is WORSE than v1 for tenants who also read replicas, because a refill from a lagging replica re-caches the stale value with a fresh TTL -- DECIDED 2026-09-14: ceiling 60s -> 30s, 5s default kept, invalidation deferred because a proxy has ONE listener and only admin digests, so the cost is a new internal surface rather than the invalidation |
| [0032](0032-one-implementation-of-every-control-plane-mutation.md) | One implementation of every control-plane mutation: `--raft` never reaches main.rs's dispatch, so every mutating verb exists twice over two state types with two durable formats -- a hand-written one and a serde one -- plus a third copy of the lease rows in the single-node fast mirror. **Four defects in eight days**, including ADR-0030's refill landing in one path with six green unit tests and no product change, and BUG-0150, where BUG-0065's fix AND the structural test holding it shut both lived in main.rs while the test's own forbidden literal sat in registry.rs. A verb table catches the arm somebody forgot to ADD and nothing textual catches the arm somebody forgot to UPDATE, which is the expensive half -- **ACCEPTED 2026-09-15 (Jeff): candidate A**, single-node runs the same state machine, staged so the durable-format change moves on its own. The ADR's premise that single-node was a small-deployment topology was wrong and is corrected in it: production is three nodes minimum, so the un-unified path is the one every drill runs and no fleet does, which strengthens the case rather than weakening it |
| [0048](0048-cross-slot-mget-through-the-proxy.md) | Cross-slot MGET through the proxy: Flint presents as one standalone server, so frameworks never colocate keys, and Rails' `read_multi` is refused and silently returns nothing -- split MGET per slot in the proxy, keep MSET atomic and refused, leave cross-slot transactions out -- ACCEPTED 2026-09-25 (option B) and built: `split_mget` |
| [0049](0049-cross-slot-rename-and-spring-sessions-login.md) | Cross-slot RENAME and Spring Session's login: Spring Security's `changeSessionId` renames the session key across slots and is refused, so a login fails -- ACCEPTED 2026-09-25 (option A): RENAME stays same-slot, because its contract is atomicity; a hash-tagged namespace or `migrateSession`, both measured, make login work |
| [0050](0050-what-the-excluded-commands-cost-measured.md) | What the excluded commands cost, measured: redis-py and django-redis locks never release and django-redis `incr` is not atomic (Lua), Flask-Caching's and Spring Cache's `clear()` fail (`KEYS`), framework batch calls hit cross-slot transactions and `MSET` -- recognise the few measured Lua scripts natively, answer `KEYS` at the proxy from `SCAN` with a cap, keep transactions and `MSET` atomic -- ACCEPTED 2026-09-26 and built; amended the same day to recognise node `redlock`'s, `redsync`'s and Ruby `redlock`'s scripts, and node `rate-limit-redis` 6.x's; its Lua half superseded by ADR-0051 |
| [0051](0051-rate-limiters-measured-and-running-lua.md) | Rate limiters on Flint, measured: Python `limits` (Flask-Limiter, SlowAPI), Go `redis_rate` and node `rate-limiter-flexible` fail, because their Lua scripts write more than once or compute on the server clock in floating point; Rack::Attack works and `rate-limit-redis` 6.x is recognised under ADR-0050 -- single-slot Lua in an embedded, sandboxed Lua 5.1, each script committed as one batch as a transaction is, the proxy keeping script texts so `EVALSHA` works on every pair -- ACCEPTED 2026-09-26 and built |
| [0052](0052-job-queues-on-flint-measured.md) | Job queues on Flint, measured: Sidekiq cannot fetch (`BRPOP`), Celery's worker fails (blocking pop, pub/sub), rq and BullMQ refuse to start without `redis_version`, and asynq processes nothing because its scripts write keys they build rather than declare -- recommends serving queues, staged: `redis_version:7.2.4` as Valkey reports it and undeclared same-slot script keys first, then blocking pops, pub/sub, streams and `cjson`/`cmsgpack` -- ACCEPTED 2026-09-27; stages 1 and 2 built; stage 3 (pub/sub) stopped 2026-09-30 and stage 4 held 2026-10-03, both reopened by Jeff 2026-10-08; stage 3 built (every master holds every subscription; at most once); stage 4 next |
| [0053](0053-transactions-across-slots-measured.md) | Transactions across slots, measured: rq's enqueue and every other rq transaction (1 to 9 slots, all writes), Celery's worker unconfigured, and Sidekiq's `Queue#clear` stop at ADR-0012's one-slot rule; Celery with kombu's `global_keyprefix` and BullMQ with its prefix fit one slot, rq and Sidekiq cannot -- recommends a tenant placed on one pair, opt-in, whose transactions may span slots on its seat, still atomic under one lock and one batch -- ACCEPTED 2026-09-27; built (`tenant add-on-pair`, off until `placed-tenants on`); amendment accepted 2026-09-30: `LMOVE` across slots for rq's worker, built with ADR-0052 stage 4 (reopened 2026-10-08) |
| [0054](0054-jsonpath-multi-match.md) | JSONPath multi-match for the JSON type: `$` paths take wildcards, recursive descent, unions, slices and filters, with RedisJSON v8.2.8's answers checked reply by reply; SET on a multi-match path replaces and adds nothing, as there. Legacy-dialect multi-match, regex filters and multi-match filter operands stay refused -- ACCEPTED 2026-10-05; built |
| [0055](0055-the-rest-of-the-json-family.md) | The rest of the JSON family: MGET, MSET, MERGE, NUMMULTBY, STRAPPEND, STRLEN, ARRINDEX, ARRINSERT, ARRPOP, ARRTRIM, OBJKEYS, OBJLEN, TOGGLE, CLEAR, RESP, DEBUG, and JSON.GET with several paths and formatting, each answering as RedisJSON v8.2.8 does; the proxy splits JSON.MGET across slots, JSON.MSET is not split -- ACCEPTED 2026-10-06; built |
| [0056](0056-large-strings-in-chunks.md) | Large strings in chunks, so a bit write costs a bit: bitmaps shipped on the one-row string, where SETBIT rewrites the whole value (p99 10 ms at 1 MiB, 85 ms at 64 MiB, against Redis's flat 0.12 ms); chunk rows past 64 KiB, reader-first over two releases so rollback holds. ACCEPTED 2026-10-09 and built behind `--chunked-strings`: SETBIT p99 0.12-0.18 ms at every size up to 64 MiB, against 967 ms at 64 MiB without chunks |
| [0057](0057-stream-consumer-groups.md) | Stream consumer groups, with pending entries that survive a failover: Valkey 9.1's group commands on a row per group, per pending entry and per consumer under the stream's version, so DEL, GC, migration, backup and COPY carry them unchanged; a blocked `XREADGROUP` waits at the proxy and a miss writes nothing; group creation behind `--stream-groups` for one release, so a rollback keeps consumers consuming (accepted 2026-10-12) |
| [0058](0058-config-get-measured.md) | CONFIG GET, measured: no installed client library (redis-py, rq, Celery, ioredis, node-redis, BullMQ and five more) or tool (both benchmarks, `--bigkeys`, `--memkeys`) sends it, and Spring Session, the named case, also needs `CONFIG SET`; `CONFIG` stays absent and command-support.md names the senders' way out, with a read-only proxy `CONFIG GET` specified for when a client needs it (accepted 2026-10-12, option A) |
| [0059](0059-vector-search-filtered-by-metadata.md) | Vector search filtered by metadata: `VEC.SEARCH ... FILTER` over fields declared at `VEC.CREATE` and read from JSON `META`, planned by match count (an exact scan when few match, a traversal that admits only matches when many), because filtering after the fact recalls about `min(1, f x s)`; two releases, since an older `VEC.SEARCH` ignores an option it does not know (accepted 2026-10-19, option B) |
| [0060](0060-redisearch-ft-vector-surface.md) | RediSearch's `FT.*` vector surface, for `redisvl`, LangChain and LlamaIndex, which send nothing else: writes to an indexed prefix routed through the co-processor so the index is never ahead of or silently behind the documents, other writes to those keys refused, and a first release of `FT.CREATE`, `FT.SEARCH` with KNN and ADR-0059's filter, exact-phrase `TEXT`, `FT.INFO`, `FT._LIST` and `FT.DROPINDEX` (accepted 2026-10-19, option A; amendment 4, a script and `JSON.MERGE` on an indexed key, accepted 2026-10-30, option A, and built; amendment 5, several VECTOR fields, `FLOAT64` and several vector ranges, accepted 2026-10-30, option A, and built; amendment 6, `INDEXMISSING`, `INDEXEMPTY` and `ismissing()`, accepted 2026-10-31, option A, and built) |
| [0061](0061-vector-range-queries.md) | Vector range queries in `FT.SEARCH` (`VECTOR_RANGE`), which redisvl's `SemanticCache` and langchain-redis's distance-threshold searches send: recommended as a KNN cut at the radius, its total counted by doubling `k` up to the 10,000-result ceiling, exact on `FLAT` and as good as the KNN on `HNSW`; one release, no flag (accepted 2026-10-20, option C; built 2026-10-21) |
| [0062](0062-geo-fields-in-ft.md) | GEO fields in `FT.*`, which redisvl's shared test schema declares (48 of its tests error today on the refusal): recommended as one more kind in ADR-0059's field index, each value stored as RediSearch's 52-bit geohash, a `@f:[lon lat r unit]` term read from its nine geohash ranges and kept by haversine from the cell centre, so results agree with RediSearch's at the edges; in the same release as ADR-0060's release N (accepted 2026-10-21, option B; built 2026-10-21) |
| [0063](0063-full-text-search-in-ft.md) | Full-text search in `FT.*`, which redisvl's `TextQuery` and langchain-redis's chat history send (`WITHSCORES` and text terms other than a phrase are 49 of the three suites' failures): recommended as an inverted index of each TEXT field's words, with RediSearch's stop words, Snowball stems, field weights and its six scorers, `BM25STD` by default, answered highest score first; Snowball v2.1.0's own code, English only for now; one release, no new flag (accepted 2026-10-22, option B; built 2026-10-22; amendment 1, `SORTBY` on TEXT and TAG fields by their values, accepted 2026-10-22, option A, built 2026-10-22) |
| [0064](0064-ft-aggregate-and-cursors.md) | `FT.AGGREGATE` and `FT.CURSOR`, which redisvl's bulk updates by filter, semantic router and hybrid and multi-vector queries send (8 of its catalogued failures; the router's 40 tests and `test_aggregation.py`'s 16 wait on it behind other causes): recommended as RediSearch's aggregation pipeline as one shard answers it, run on the values the index holds and reading back only what it cannot answer, with cursors that walk the index in write order as RediSearch's walk document ids; `QUANTILE` and `COUNT_DISTINCTISH` refused by name, and `timefmt`/`parsetime` in the C locale, as sub-decisions (accepted 2026-10-23, option B, both sub-decisions as recommended; built 2026-10-23) |
| [0065](0065-a-seat-whose-vital-thread-panics-ends-itself.md) | A seat whose vital thread panics ends itself, rather than serve on without it: flint-server's replication, WAL fsync, disk guard, lease watchdog and renewal, and GC threads end silently on a panic and nothing restarts them (BUG-0276 was one: the disk guard died and the seat accepted writes at 5% free): recommended as fail-stop, so the supervisor and failover handle it as a stopped seat (ACCEPTED 2026-11-02, option A; built 2026-11-02) |
| [0066](0066-a-slot-freeze-waits-for-writes-already-admitted.md) | A slot freeze waits for the writes it has already admitted: a write that passed the slot gate before `FLINTSLOTFREEZE` and commits after the destination reads the source's position can miss the drain (BUG-0297's remaining gap) (ACCEPTED 2026-12-20, option A; built 2026-12-20) |
| [ADR-0022](0022-wal-retention-bounded-by-replica-progress.md) | WAL retention follows the slowest live replica; the master sheds instead of letting it die |

## Why the numbering has a gap

You will find references to **ADR-0005 through ADR-0009** throughout this
codebase — the shared read/write classifier and the async write queue
(0005), token hashing and credential rotation (0006), federation plumbing
(0007), and so on. Those records are not in this repository.

Flint is open-core. This repository is the engine and the operational
tooling: server, proxy, control plane, controller, `flintctl`, and the
conformance, bench and chaos harnesses — everything needed to run and
operate Flint yourself, under the Elastic License 2.0. The **managed
plane** — fleet autonomy, metering and billing, the tenant and operator
consoles, marketplace fulfilment — is operated by Crestway AI LLC and lives
in a private repository, and the ADRs numbered 0005+ mostly decide things in
that plane.

**Each repository numbers its own ADRs.** This one uses `ADR-<n>`; the managed
plane uses `OPS-ADR-<n>`; `flint-kv` is a third product with its own. A
citation that crosses a boundary carries the prefix — `OPS-ADR-0023` — and a
bare `ADR-<n>` means one of ours.

This paragraph used to say the opposite: that the two halves shared one
sequence on purpose, and that numbering per repository "would make the two
halves impossible to discuss together". **They never shared one.** The
managed plane starts at 0005 because the first four were written before the
split, and both sequences then advanced independently — so ten numbers name
two different documents each. The rule described an intention nothing
enforced, and no allocator ever existed to enforce it.

The remedy is a prefix rather than a renumber, decided in the managed plane's
own ADR-0030 on 2026-08-27, for three reasons worth repeating here:

- **This tree already solved the identical problem with a prefix.** Bug
  numbers are `BUG-0057` here and `OPS-0057` there, and nobody has ever been
  confused by them. Solving the same problem a second way means a reader has
  to learn two conventions and remember which artefact uses which.
- **A prefix is self-describing; a range is a lookup.** `OPS-ADR-0032` says
  where it lives. A number allocated out of a reserved range says so only to
  someone who already knows the convention.
- **It survives a third repository**, which turned out not to be
  hypothetical.

**Adoption is incremental, by design.** Existing citations are corrected as
files are touched rather than in a sweep: renaming nothing means no commit
message, field note or bug file is invalidated, and those cannot be rewritten.
So a bare `ADR-<n>` in older comments here may still mean a managed-plane
decision — treat it as provenance, not as a lookup, exactly as this repository
already treats the `#118`-style tracker ids in its comments.

The citations are kept rather than stripped: a comment saying *why* the
classifier must be one shared table is worth more than a comment that has had
its provenance filed off, even when you cannot open the reference.

**And the call site is what you actually need.** Where a managed-plane ADR
decides something visible from here, the code comment at the call site states
the decision itself, so nothing you need in order to read this repository
depends on a document you cannot see. That is the load-bearing rule; the
numbering only decides whether a reader can tell they are being pointed
somewhere they cannot go.

### The ten numbers that name two decisions

Recorded so a bare citation of one can be recognised, not to be memorised:

| number | this repository | the managed plane |
|---|---|---|
| 0016 | bloom-filter-type | agent-learning |
| 0018 | cp-held-leases | earning-unattended-action |
| 0019 | rewind-rejoin-promotion-fences | a-site-operations-journal-in-git |
| 0023 | slot-aligned-bulk-eviction | s3-accelerator-look-aside-library |
| 0024 | boot-decision-counters-that-outlive-the-process | distributing-secrets-the-fleet-consumes |
| 0025 | stream-collection-reads-instead-of-materialising-them | verify-the-recommendation-not-the-execution |
| 0026 | admission-control-on-write-stall | a-second-protocol-for-the-object-cache |
| 0027 | shared-stripe-locks-for-pure-writes | arming-is-a-declaration-not-a-hand-edit |
| 0028 | a-verdict-must-name-what-it-examined | the-shipping-path-is-unexercised-until-you-ship |
| 0029 | separate-the-read-lane-from-the-write-lane | what-the-acting-agent-may-investigate |

Nine of those are latent: each repository's code cites its own. **0023 is
not**, and its citations here are qualified for that reason — `flint-storage`
cites `OPS-ADR-0023 D7` sixteen times, and this repository's ADR-0023 is a
different document that is *also about eviction* and has no D-numbered
decisions at all. A reader who followed the bare number landed somewhere
plausible and wrong, which is worse than landing nowhere (BUG-0101).
