// SPDX-License-Identifier: Elastic-2.0
//! RocksDB-backed `Kv` + the M0 coverage audit.
//!
//! The audit tests below each prove one API the design depends on
//! (docs/design.md §2.4 and the replication/migration machinery):
//! column families with atomic cross-CF WriteBatch, WAL tailing
//! (`get_updates_since` — replication), compaction filters (expiry/orphan
//! GC), checkpoints (S3 snapshots, spare seeding), range deletes (slot
//! migration cleanup), and ordered prefix iteration (slot scans).

use std::path::Path;

use rocksdb::{BlockBasedIndexType, BlockBasedOptions, Cache, DB, Options, WriteBatch};

use crate::Kv;

/// How many threads are inside an engine WRITE right now (OPS-0314).
///
/// A sampler in the server reads this every millisecond and counts how often
/// it is non-zero: the fraction of wall time the engine had a write in hand.
///
/// WHAT THAT FRACTION DOES AND DOES NOT MEAN, measured on real pairs: writes
/// sent straight to a seat plateaued with it at 0.91-0.97, against 0.2 at
/// light load. Writes through the proxy plateaued with it at 0.38, having read
/// 0.85 at half the load, because the server commits what one backend
/// connection delivers as ONE engine write and the batches grow with load. So
/// it is a gauge of the engine, not a verdict on the pair's headroom: a
/// group-commit engine can be busy nearly all the time and still take more.
///
/// One relaxed increment and one decrement per engine write, through
/// `Counted`, at every write the engine takes: the master's commits here and
/// a replica's batch apply in `repl.rs`. A write that bypassed the guard would
/// make a saturated path read idle, so a test counts the write calls in both
/// files against the guards.
pub static ENGINE_WRITERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Holds one unit of `counter` for as long as it lives, and gives it back on
/// every exit, a panic's unwind included. A unit that leaked would make an
/// idle path read busy forever.
pub(crate) struct Counted<'a>(&'a std::sync::atomic::AtomicU64);

impl<'a> Counted<'a> {
    pub(crate) fn enter(counter: &'a std::sync::atomic::AtomicU64) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Counted(counter)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// RocksDB-backed `Kv` over the default column family.
///
/// v0: single CF, default options. The real engine opens the CF layout
/// from the encoding layer (metadata / subkey / zscore) — that arrives
/// with `TypeStore`.
pub struct RocksKv {
    db: DB,
    /// The directory this DB was opened from. RocksDB does not hand it back,
    /// and callers that need to leave something BESIDE the data (the re-seed
    /// marker) would otherwise have to thread the path separately.
    path: std::path::PathBuf,
    /// Completed WAL fsyncs (the bounded-cadence durability tick).
    wal_fsyncs: std::sync::atomic::AtomicU64,
    /// WAL walks that saw a gap a re-walk did not (BUG-0252).
    wal_walks_recovered: std::sync::atomic::AtomicU64,
    /// Capacity-eviction state (OPS-ADR-0023 D7). Shared with the compaction
    /// filter, which is the only thing that acts on it.
    eviction: std::sync::Arc<crate::eviction::EvictionState>,
    /// OBSERVED bytes per WAL sequence, as an EWMA.
    ///
    /// RocksDB numbers sequences per KEY, so one sequence is one record and
    /// this is the mean size of a write. ADR-0022's headroom guard converts an
    /// archive budget in BYTES into a threshold in SEQUENCES, and did it with
    /// a fixed 16 KiB that had never been measured: right at 16 KiB values and
    /// wrong by the ratio at every other size, which made the gate fire ~16x
    /// early at the ~1 KiB its own call site says to expect.
    ///
    /// Measured here rather than assumed because every write that advances a
    /// sequence passes through this type -- `put`, `delete` and `apply_writes`
    /// are the three, and batched, queued and transaction commits all land in
    /// the last. That is the choke point the watch table did NOT have, which
    /// is what made BUG-0080 possible; here it genuinely is one.
    bytes_per_seq: std::sync::atomic::AtomicU64,
    /// Deletes archived WAL segments past the retention TTL (BUG-0259), the
    /// job RocksDB's own TTL pruning did until it deleted fresh ones, and
    /// then the oldest until the archive fits its size limit (BUG-0261).
    /// `None` when there is no TTL, and on a read-only open. Held for its
    /// `Drop`, which stops the thread; nothing reads it.
    #[allow(dead_code)]
    archive_pruner: Option<ArchivePruner>,
}

/// The thread that ages out `archive/` (BUG-0259) and caps its size
/// (BUG-0261). Stopped when its `RocksKv` is dropped.
struct ArchivePruner {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for ArchivePruner {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl ArchivePruner {
    /// Prune `archive` every `min(600, ttl / 2)` seconds, at least every
    /// second: the cadence RocksDB's own TTL pruning had.
    ///
    /// BY AGE AND BY SIZE (BUG-0261). While a TTL was set, RocksDB checked
    /// BOTH its TTL and `WAL_size_limit_MB` at that cadence. With its TTL
    /// off (BUG-0259) it checks the size limit only every 600 s, so a short
    /// TTL no longer meant a promptly capped archive: `--wal-ttl-seconds 2
    /// --wal-size-limit-mb 16` grew the archive 25 MB a round to 276 MB in
    /// snapshot_pressure, and the public gate failed from BUG-0259 on. The
    /// limit is enforced here at the TTL's cadence again, oldest segment
    /// first, as RocksDB did. RocksDB keeps its own 600 s check as a backstop.
    fn start(archive: std::path::PathBuf, ttl_seconds: u64, size_limit_mb: u64) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&stop);
        let every = std::time::Duration::from_secs((ttl_seconds / 2).clamp(1, 600));
        let thread = std::thread::Builder::new()
            .name("wal-archive-prune".into())
            .spawn(move || {
                let tick = std::time::Duration::from_millis(100);
                let mut waited = std::time::Duration::ZERO;
                while !flag.load(std::sync::atomic::Ordering::Relaxed) {
                    std::thread::sleep(tick);
                    waited += tick;
                    if waited >= every {
                        waited = std::time::Duration::ZERO;
                        prune_archive_by_age(&archive, ttl_seconds, std::time::SystemTime::now());
                        if size_limit_mb > 0 {
                            prune_archive_to_size(&archive, size_limit_mb);
                        }
                    }
                }
            })
            .ok();
        Self { stop, thread }
    }
}

/// Delete the archived WAL segments in `archive` older than `ttl_seconds`,
/// measured from `now`; returns how many went (BUG-0259).
///
/// RocksDB's `WalManager::PurgeObsoleteWALFiles` did this with
/// `now_seconds - file_m_time > WAL_ttl_seconds` in u64. Its `now` is
/// `time()`, the kernel's coarse clock, and a filesystem with fine-grained
/// timestamps (xfs on Linux 6.13 and later) can stamp a segment written just
/// past a second boundary with an mtime a second AHEAD of it. The
/// subtraction then wrapped to about 1.8e19, past any TTL, and the segment a
/// checkpoint had archived a millisecond earlier was deleted: the playground's
/// mid-stream WALGAPs (OPS-0386). Here a segment from the future is simply
/// not old.
pub fn prune_archive_by_age(archive: &Path, ttl_seconds: u64, now: std::time::SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(archive) else {
        return 0;
    };
    let mut pruned = 0;
    for e in entries.flatten() {
        let name = e.file_name();
        if wal_number(&name.to_string_lossy()).is_none() {
            continue;
        }
        let Ok(mtime) = e.metadata().and_then(|m| m.modified()) else {
            continue;
        };
        let age = now.duration_since(mtime).unwrap_or_default().as_secs();
        if age > ttl_seconds && std::fs::remove_file(e.path()).is_ok() {
            pruned += 1;
        }
    }
    pruned
}

/// The number of a RocksDB WAL segment named `<digits>.log`, or `None` for
/// anything else. One definition for both passes, so the age pass and the
/// size pass agree on what a segment is (`parse` alone would also take
/// `+5.log`).
fn wal_number(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".log")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The archived WAL segments in `archive`, oldest first: RocksDB numbers its
/// log files in creation order, so the name is the age.
fn archived_wals(archive: &Path) -> Vec<(u64, std::path::PathBuf, u64)> {
    let Ok(entries) = std::fs::read_dir(archive) else {
        return Vec::new();
    };
    let mut wals: Vec<(u64, std::path::PathBuf, u64)> = entries
        .flatten()
        .filter_map(|e| {
            let name = e.file_name();
            let num = wal_number(name.to_str()?)?;
            let len = e.metadata().ok()?.len();
            Some((num, e.path(), len))
        })
        .collect();
    wals.sort_by_key(|w| w.0);
    wals
}

/// Delete the oldest archived WAL segments until `archive` holds at most
/// `limit_mb` megabytes; returns how many went (BUG-0261). The rule
/// RocksDB's `WAL_size_limit_MB` applies, enforced at the pruner's cadence
/// rather than RocksDB's 600 s.
pub fn prune_archive_to_size(archive: &Path, limit_mb: u64) -> usize {
    prune_listed_to_size(archived_wals(archive), limit_mb)
}

/// The size pass over a listing already taken. Separate so a test can hand
/// it a listing that has gone stale, which is the race with RocksDB's pass.
fn prune_listed_to_size(wals: Vec<(u64, std::path::PathBuf, u64)>, limit_mb: u64) -> usize {
    let limit = limit_mb.saturating_mul(1024 * 1024);
    let mut total: u64 = wals.iter().map(|w| w.2).sum();
    let mut pruned = 0;
    for (_, path, len) in wals {
        if total <= limit {
            break;
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {
                total = total.saturating_sub(len);
                pruned += 1;
            }
            // RocksDB's own 600 s pass got there first: gone either way, so
            // it no longer counts against the limit.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                total = total.saturating_sub(len);
            }
            Err(_) => {}
        }
    }
    pruned
}

/// What RocksDB is given for the archive's size limit once its TTL is off
/// (BUG-0259). RocksDB archives a WAL only while the TTL or the size limit is
/// set, so a caller that asked for a TTL and no size limit gets a limit too
/// large to reach, and keeps its archive. `1 << 30` MB is 1 PiB, and
/// RocksDB's `limit * 1024 * 1024` stays inside a u64.
fn archive_size_limit_mb(wal_ttl_seconds: u64, wal_size_limit_mb: u64) -> u64 {
    match (wal_ttl_seconds, wal_size_limit_mb) {
        (_, mb) if mb > 0 => mb,
        (0, _) => 0,
        _ => 1 << 30,
    }
}

/// LSM shape knobs, unset by default so stock RocksDB behaviour is unchanged.
///
/// These exist for two reasons that turn out to be the same reason. A drill
/// needs a DEEP LSM at small data to reproduce the compaction regime a fleet
/// reaches at hundreds of GB — shrink the level base and 500 MB behaves like
/// half a terabyte. And the write-path work needs the same dials to move the
/// measured write amplification (11.5x interval on 2-vCPU nodes, 2026-08-16),
/// which is the number that made physical bytes run ~3-4x ahead of logical
/// and the fleet's progress meter lie.
///
/// Absent = do not call the setter at all, so RocksDB's own defaults apply and
/// this cannot silently change behaviour for anyone not opting in. Named for
/// the type rather than the unit: two of the three knobs are megabytes and one
/// is seconds, and a name that says MB would be wrong a third of the time.
fn env_u64(key: &str) -> Option<u64> {
    debug_assert!(ENV_KNOBS.contains(&key), "{key} is not in ENV_KNOBS");
    std::env::var(key).ok().and_then(|v| v.parse().ok())
}

/// Every environment knob the engine reads through `env_u64`
/// (`every_env_knob_is_listed` holds the list to the reads).
pub const ENV_KNOBS: [&str; 7] = [
    "FLINT_MANIFEST_MAX_MB",
    "FLINT_LEVEL_BASE_MB",
    "FLINT_WRITE_BUFFER_MB",
    "FLINT_STATS_DUMP_SEC",
    "FLINT_ROCKS_STATS",
    "FLINT_BG_JOBS",
    "FLINT_SUBCOMPACTIONS",
];

/// The first engine knob that is set to something other than a whole
/// number, and its value (BUG-0294). `env_u64` reads such a value as unset,
/// so the knob would be ignored without a word; a seat calls this before it
/// opens the store, and refuses to start on an answer.
pub fn malformed_env_knob() -> Option<(&'static str, String)> {
    ENV_KNOBS.iter().find_map(|&k| match std::env::var(k) {
        Ok(v) if v.parse::<u64>().is_err() => Some((k, v)),
        Err(std::env::VarError::NotUnicode(_)) => Some((k, "(not UTF-8)".to_string())),
        _ => None,
    })
}

impl RocksKv {
    /// Bytes of live SST data on disk — the capacity-model fill signal
    /// (FLINTINFO `sst_bytes:`; expansion triggers derive fill fractions
    /// and growth ETAs from it). Live files only: obsolete SSTs awaiting
    /// deletion would inflate fill with reclaimable space.
    pub fn sst_bytes(&self) -> u64 {
        self.db
            .property_int_value("rocksdb.live-sst-files-size")
            .ok()
            .flatten()
            .unwrap_or(0)
    }

    /// Apply a set of key mutations as ONE atomic WriteBatch — one grouped
    /// WAL append and one write-lock acquisition for the whole set (RocksDB
    /// group commit). The async write queue (ADR-0005 D4) uses this to
    /// collapse many connections' writes into one engine write. `None` value
    /// = delete. Replication picks the batch up from the WAL as usual.
    /// Fold one record's size into the bytes-per-sequence EWMA.
    ///
    /// 1/8 weight, the same damping the write-service estimate uses: recent
    /// enough to follow a workload that changes value size, damped enough
    /// that one outlier does not move a shed threshold.
    fn observe_record(&self, bytes: u64) {
        use std::sync::atomic::Ordering;
        let prev = self.bytes_per_seq.load(Ordering::Relaxed);
        let next = if prev == 0 {
            bytes
        } else {
            prev - prev / 8 + bytes / 8
        };
        self.bytes_per_seq.store(next.max(1), Ordering::Relaxed);
    }

    /// Observed mean bytes per WAL sequence; 0 until something has been
    /// written, which callers must read as "no observation yet" rather than
    /// as zero-sized writes.
    pub fn bytes_per_seq(&self) -> u64 {
        self.bytes_per_seq
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn apply_writes(&self, ops: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<(), rocksdb::Error> {
        if ops.is_empty() {
            return Ok(());
        }
        for (k, v) in ops {
            self.observe_record((k.len() + v.as_ref().map_or(0, |x| x.len())) as u64);
        }
        let mut wb = rocksdb::WriteBatch::default();
        for (k, v) in ops {
            match v {
                Some(val) => wb.put(k, val),
                None => wb.delete(k),
            }
        }
        let _w = Counted::enter(&ENGINE_WRITERS);
        let written = self.db.write(wb);
        if written.is_err() {
            crate::count_refused_write();
        }
        written
    }

    /// Engine write-stall signals (W2 back-pressure visibility): RocksDB's
    /// L0/pending-compaction back-pressure that silently slows or stops
    /// writes. `Some((write_stopped, delayed_write_rate_bytes_per_sec))`:
    /// stopped=1 means writes are fully halted; a nonzero rate means writes
    /// are being throttled (soft stall). Both 0 = healthy.
    ///
    /// `None` MEANS "I COULD NOT ANSWER" AND IS NOT THE SAME AS `Some((0, 0))`
    /// (docs/bugs/0022). This used to end in `.unwrap_or(0)`, which folded an
    /// engine that could not answer into the healthiest possible reading — in
    /// the direction an investigator expects, which is the worst direction for
    /// a wrong answer to point. BUG-0013's falsification criterion is "if
    /// write_stopped is zero the hypothesis is wrong", and a zero that means
    /// "never measured" would have acquitted it every time.
    ///
    /// These two are DB PROPERTIES, not statistics tickers, so they are live
    /// on the production open path with `enable_statistics()` off — measured,
    /// see the test below. A genuine ticker (`rocksdb.stall.micros`) reads
    /// `Ok(None)` there, which is precisely the case this signature now keeps
    /// distinguishable.
    pub fn write_stall(&self) -> Option<(u64, u64)> {
        let prop = |name: &str| self.db.property_int_value(name).ok().flatten();
        Some((
            prop("rocksdb.is-write-stopped")?,
            prop("rocksdb.actual-delayed-write-rate")?,
        ))
    }

    /// How close compaction is to the back-pressure triggers: (L0 files,
    /// pending compaction bytes).
    ///
    /// `write_stall()` says whether back-pressure IS being applied. It cannot
    /// say whether a run got anywhere near it, and BUG-0013's measurement
    /// stalled on exactly that: a 3 GB fill reported `write_stopped: 0` and the
    /// criterion as written read that as "hypothesis refuted", when the truth
    /// was that the trigger was never approached. A zero from an instrument
    /// that was never exercised is not evidence in either direction.
    ///
    /// L0 file count is the number the default `level0_slowdown_writes_trigger`
    /// (20) and `level0_stop_writes_trigger` (36) are compared against, so it
    /// turns "did not stall" into "reached 4 of 20" or "reached 19 of 20" —
    /// two very different runs that `write_stopped: 0` renders identical.
    ///
    /// `None` on the same contract as `write_stall`: these are DB PROPERTIES,
    /// live regardless of whether statistics are enabled (BUG-0022), but if a
    /// future engine stops answering, the caller must be able to tell a
    /// measured zero from an absent one.
    pub fn compaction_pressure(&self) -> Option<(u64, u64)> {
        let prop = |name: &str| self.db.property_int_value(name).ok().flatten();
        Some((
            prop("rocksdb.num-files-at-level0")?,
            prop("rocksdb.estimate-pending-compaction-bytes")?,
        ))
    }

    /// Approximate resident bytes for one namespace — the storage-metering
    /// signal (M5 quotas). Uses the engine's SST range estimator over the
    /// namespace's three envelope prefixes (Metadata/Subkey/ZScore), so it
    /// is O(file metadata), never a keyspace walk. APPROXIMATE by contract:
    /// it tracks compacted SST bytes (memtable-only recent writes undercount
    /// briefly), which is exactly the honesty level billing/quota sweeps
    /// need — the drill bounds it, the docs say "resident", not "logical".
    pub fn ns_bytes(&self, ns: &[u8]) -> u64 {
        // One (start, end) pair per envelope CF byte. The end bound appends
        // 0xff past the ns prefix: envelope keys continue with a 2-byte BE
        // slot then the user key, all < the 0xff sentinel run, so the range
        // covers exactly this namespace's rows (ns_len byte keeps a longer
        // namespace sharing the prefix out of range).
        let bounds: Vec<(Vec<u8>, Vec<u8>)> = b"MSZ"
            .iter()
            .map(|&cf| {
                let mut start = Vec::with_capacity(2 + ns.len());
                start.push(cf);
                start.push(ns.len() as u8);
                start.extend_from_slice(ns);
                let mut end = start.clone();
                end.extend_from_slice(&[0xff, 0xff, 0xff]);
                (start, end)
            })
            .collect();
        let ranges: Vec<rocksdb::Range> = bounds
            .iter()
            .map(|(s, e)| rocksdb::Range::new(s, e))
            .collect();
        self.db.get_approximate_sizes(&ranges).iter().sum()
    }

    /// Resident bytes for one namespace, CORRECTED FOR UNFLUSHED WRITES — the
    /// capacity-eviction trigger input (OPS-ADR-0023 D7.2).
    ///
    /// `ns_bytes` is the right honesty level for a billing sweep and the WRONG
    /// one for this: it tracks compacted SST bytes, so the bytes it misses are
    /// precisely the recent ones. During a heavy admission burst — the case
    /// where a cache is filling fastest and most needs to reclaim — the signal
    /// reads LOWEST. It is late exactly when it matters.
    ///
    /// The correction is one property read. `rocksdb.cur-size-all-mem-tables`
    /// is DB-WIDE, not per-namespace, so on a node hosting several namespaces
    /// this OVER-counts. That asymmetry is deliberate and is the whole reason
    /// the crude term is acceptable: over-counting fires the trigger EARLY, and
    /// for a cache of re-derivable data evicting slightly sooner than necessary
    /// costs a little hit rate, while arriving late costs `-QUOTA` and a
    /// resident set frozen at whatever loaded first.
    ///
    /// `None` MEANS "I COULD NOT ANSWER", on the same contract as
    /// [`Self::write_stall`] and for a sharper reason here. Folding an
    /// unanswerable
    /// property into `0` would silently return `ns_bytes` alone — the
    /// undercount this function exists to remove — and it would do it in the
    /// reassuring direction, reporting a namespace as having room while it
    /// fills. A caller driving eviction must treat `None` as "assume pressure",
    /// never as "no pressure"; see BUG-0022 for the same mistake made once
    /// already, and docs/bugs/0013 for what a late signal costs.
    pub fn ns_capacity_bytes(&self, ns: &[u8]) -> Option<u64> {
        let memtables = self
            .db
            .property_int_value("rocksdb.cur-size-all-mem-tables")
            .ok()
            .flatten()?;
        Some(self.ns_bytes(ns).saturating_add(memtables))
    }

    /// Compact one namespace's ranges so tombstones (deleted rows) actually
    /// leave the SSTs — the moment `ns_bytes` sees a delete-driven drop.
    /// Background compaction gets there eventually; this is the on-demand
    /// path (FLINTCOMPACT) for GC pressure and the metering drills.
    ///
    /// Every row of the namespace has been through the compaction filter
    /// when it returns, so the eviction marks in it have been acted on, and
    /// are forgotten (BUG-0295).
    pub fn compact_ns(&self, ns: &[u8]) {
        for cf in *b"MSZ" {
            let mut start = Vec::with_capacity(2 + ns.len());
            start.push(cf);
            start.push(ns.len() as u8);
            start.extend_from_slice(ns);
            let mut end = start.clone();
            end.extend_from_slice(&[0xff, 0xff, 0xff]);
            self.db.compact_range(Some(&start), Some(&end));
        }
        self.eviction.forget_marks_in(ns);
    }

    /// Crate-internal handle for the replication module.
    pub(crate) fn db(&self) -> &DB {
        &self.db
    }
}

/// Block cache capacity — THE index/filter/data RAM bound at scale (S0.2). A
/// large node should raise this toward a fraction of its RAM (follow-on: a knob
/// threaded from node config); the LRU fills lazily, so small nodes and the
/// drills use only what they touch.
const BLOCK_CACHE_BYTES: usize = 512 * 1024 * 1024;

/// The block cache capacity actually used, so the "follow-on" above is
/// reachable without a rebuild.
///
/// 512 MiB is a floor chosen for a laptop, not for the box this ships on. A
/// hot-GET profile on a 1 GiB dataset spent 44.8% of on-CPU work in the
/// RocksDB read path and 6.1% in `pread`, and every one of those preads is a
/// block the cache had room to hold on any real node — an i4i.2xlarge has
/// 61 GiB and this asks for under 1% of it.
///
/// Env rather than a config file on purpose: this needs to be measurable
/// before it is made adaptive, and a default that changes with the machine
/// is a default nobody can reproduce. Sizing from system RAM is the next
/// step and should land WITH the measurement that justifies the fraction.
fn block_cache_bytes() -> usize {
    match std::env::var("FLINT_BLOCK_CACHE_MB") {
        Ok(v) => match v.trim().parse::<usize>() {
            Ok(mb) if mb > 0 => mb * 1024 * 1024,
            _ => {
                elog!(
                    "FLINT_BLOCK_CACHE_MB={v:?} is not a positive integer; \
                     using the {} MiB default",
                    BLOCK_CACHE_BYTES / (1024 * 1024)
                );
                BLOCK_CACHE_BYTES
            }
        },
        Err(_) => BLOCK_CACHE_BYTES,
    }
}

/// Block-based table options every data SST is written with.
///
/// S0.1 — the whole-key bloom filter is the load-bearing part for point reads:
/// a MISS is ruled out by the per-SST filter rather than seeking a data block
/// on each level. 10 bits/key ≈ 1% false-positive; whole-key filtering (the
/// RocksDB default) is what a `get()` consults.
///
/// S0.2 — keep index + filter RAM BOUNDED as the keyspace grows past RAM.
/// Two-level (partitioned) index + partitioned filters split those blocks so
/// only the small top level is resident; the rest live in the bounded block
/// cache instead of pinned unboundedly per open table. The top level and the
/// hot L0 blocks are pinned in cache so lookups don't pay I/O for them. Without
/// this, index+filter RAM grows linearly with data and a multi-TB node OOMs
/// long before its disk fills (docs/scale-to-100tb.md).
fn table_options() -> BlockBasedOptions {
    let mut bbt = BlockBasedOptions::default();
    bbt.set_bloom_filter(10.0, false);
    bbt.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
    bbt.set_partition_filters(true);
    bbt.set_cache_index_and_filter_blocks(true);
    bbt.set_pin_top_level_index_and_filter(true);
    bbt.set_pin_l0_filter_and_index_blocks_in_cache(true);
    bbt.set_block_cache(&Cache::new_lru_cache(block_cache_bytes()));
    bbt
}

/// WAL retention: how long an obsolete segment stays in `archive/` for a
/// replica to tail. Generous on purpose — the point is that ADR-0022's shed
/// gate, not this window, is what a lagging replica hits first. A window
/// this size makes shedding rare; the shedding is what makes the window safe.
/// 12 h, was 6 h. A segment should survive an overnight incident: the point
/// of the window is that a replica which fell out of it needs a full re-seed,
/// and at 163 GB that is minutes of single-copy exposure.
///
/// This is a CEILING, not a promise. At 200 MB/s twelve hours of WAL is
/// 8.6 TB, which is larger than the volume it would live on, so the size
/// budget below binds first at any real ingest rate. What matters is which
/// term gives way: the size budget is now derived from the volume and the
/// shed gate from the size budget, so a master that outruns its replica
/// meets backpressure rather than deleting the segment out from under it
/// (BUG-0079).
///
/// THIS VALUE ALSO SETS HOW OFTEN EITHER BOUND IS APPLIED, which is not
/// obvious and cost a day (BUG-0093). RocksDB throttles the purge pass to
/// `min(kDefaultIntervalToDeleteObsoleteWAL = 600s, ttl/2)`, so at 12 h the
/// archive is examined once every ten minutes and grows unbounded between
/// passes. Lowering this to tighten that cadence would also shorten the
/// window it exists to provide -- one knob, two effects -- which is why the
/// answer was to size the volume for the overshoot instead. See
/// `docs/self-hosting.md` 3b.
pub const DEFAULT_WAL_TTL_SECONDS: u64 = 43_200; // 12 h, was 6 h, was 1 h
/// Companion byte budget. RocksDB applies whichever bound trips first WHEN A
/// PURGE PASS RUNS, and the pass is throttled by the TTL above (BUG-0093) --
/// so this is a ceiling sampled every 600 s, not one the archive is held at.
/// Raising only the TTL would still have left the 1 GiB limit doing the
/// pruning, which is the term that actually fired in the incident; what the
/// original wording missed is that between passes NEITHER term prunes, and
/// the archive can reach `this + 600s x ingest` before anything is deleted.
pub const DEFAULT_WAL_SIZE_LIMIT_MB: u64 = 8_192; // 8 GiB, was 1 GiB

/// The archive budget for a volume of `total_bytes`, in MB.
///
/// A CONSTANT CANNOT BE RIGHT HERE, which is what BUG-0079 cost. 8 GiB is
/// forty-one seconds of WAL at 200 MB/s, so on any ingest-heavy fleet the
/// byte term prunes long before the 12 h TTL and does it without consulting
/// a replica. The same constant is also absurdly large on a 20 GB dev box.
///
/// What this returns is the budget, NOT the peak size on disk. The archive is
/// pruned back to it every 600 s and grows freely in between, so a volume must
/// hold `this + 600s x peak ingest` -- 120 GB of headroom at 200 MB/s, which
/// is exactly 600 x 200 MB and needs no unit conversion
/// (BUG-0093, and `docs/self-hosting.md` 3b for the sizing rule).
///
/// Two bounds, and the smaller wins.
///
/// **256 GiB** is the budget: large enough that a replica has hours rather
/// than seconds to be interrupted and come back (at 200 MB/s it is ~22
/// minutes; at a more typical 20 MB/s, ~3.6 hours), and small enough to name
/// in a sizing conversation. A flat number is deliberate — it is predictable
/// across hardware, which a percentage is not.
///
/// **A quarter of the volume** caps it on anything small. 256 GiB on a 20 GB
/// dev box would mean the archive never prunes and the disk guard starts
/// rejecting writes instead, which trades a survivable re-seed for an
/// unsurvivable full disk. A quarter leaves three quarters for data, which is
/// the right side to err on.
pub fn wal_size_limit_mb_for_volume(total_bytes: u64) -> u64 {
    const BUDGET_MB: u64 = 256 * 1024; // 256 GiB
    const FLOOR_MB: u64 = 1024; //   1 GiB
    let quarter_mb = (total_bytes / 4) / (1024 * 1024);
    quarter_mb.clamp(FLOOR_MB, BUDGET_MB)
}

/// Cap the RocksDB info LOG.
///
/// RocksDB's defaults are "grow without limit, prune nothing", and the LOG is
/// written by background machinery whose volume tracks WAL-archive churn, not
/// stored data. Measured on the playground 2026-08-18: 883 MB of LOG against
/// 248 KB of SSTs — about 3,600:1 — 92% of it one line from wal_manager.cc,
/// at ~6 MB/hour steady state. Since BUG-0012's livelock IS sustained archive
/// churn, leaving this unbounded lets a replication failure turn itself into a
/// disk-capacity failure. See docs/bugs/0017.
///
/// 64 MiB x 5 is a 320 MB ceiling, which at that measured rate is roughly two
/// days of history — deliberately more than one, because the incident that
/// motivated this ran nine hours before anyone looked at it.
pub const DEFAULT_MAX_LOG_FILE_SIZE: usize = 64 * 1024 * 1024;
pub const DEFAULT_KEEP_LOG_FILE_NUM: usize = 5;

/// Apply the LOG bounds to any `Options` that will open a real directory.
///
/// Shared rather than repeated because the read-only open is the easy one to
/// forget: it takes no retention arguments, so it looks like it has nothing to
/// configure, and it still makes RocksDB write a LOG.
fn bound_info_log(opts: &mut Options) {
    bound_info_log_with(opts, DEFAULT_MAX_LOG_FILE_SIZE, DEFAULT_KEEP_LOG_FILE_NUM);
}

/// The bounds, parameterised, so a test can drive the SAME code the production
/// opens use without generating 64 MiB of diagnostic log to see one rotation.
fn bound_info_log_with(opts: &mut Options, max_size: usize, keep: usize) {
    opts.set_max_log_file_size(max_size);
    opts.set_keep_log_file_num(keep);
}

/// The size at which RocksDB rolls the MANIFEST over into a new one that
/// starts from the DB's current state (BUG-0275).
///
/// Every rewind snapshot is a checkpoint, and a checkpoint hard-links the
/// SSTs but COPIES the MANIFEST. The MANIFEST takes a record at every flush
/// and compaction, and every checkpoint flushes. Unset, RocksDB rolls it at
/// 1 GiB, which in practice means only at a reopen, so each 30-second
/// snapshot copied a file that had grown since the last restart: about
/// 5 MB per snapshot and 14 GB of store for about 1 MB of data on the
/// playground after nine days. Capped, each copy is at most the DB's state
/// plus the cap.
///
/// The cap cannot simply be small. A roll writes the whole state into the
/// new MANIFEST, and a state larger than the cap rolls again at the next
/// edit, so every flush and compaction would rewrite it. RocksDB 10.4 has
/// no option that scales the cap with the state, and this one is fixed at
/// open. So it scales with what bounds the state, the volume: one record
/// per live SST, at most `MANIFEST_STATE_BYTES_PER_SST` bytes each
/// (`manifest_state_per_sst_stays_under_the_cap_arithmetic` measures it),
/// for SSTs of RocksDB's 64 MiB target, is at most 1/262,144 of the volume
/// even when the volume is full of SSTs. The cap is twice that:
///
/// | volume | cap |
/// |---|---|
/// | 468 GB (i4i.large, the playground) | 3.6 MB |
/// | 1.7 TB (i4i.2xlarge) | 13 MB |
/// | 3.75 TB (i4i.4xlarge) | 29 MB |
///
/// The snapshot store then holds at most `SNAP_RETAIN_MIN_COUNT` (2,880)
/// copies of at most half the cap of state plus the cap, about 3.3% of the
/// volume, and at most two thirds of that on average, where it grew without
/// limit before. The floor keeps a small test volume from rolling at every edit;
/// the ceiling is RocksDB's own default, so no volume rolls later than
/// before. A volume that cannot be read gets 64 MiB, which holds the state
/// of an 8 TB volume.
///
/// `FLINT_MANIFEST_MAX_MB` overrides it, for an operator who sees the
/// MANIFEST roll at every edit (a live MANIFEST above the cap).
fn manifest_max_bytes(path: &Path) -> u64 {
    if let Some(mb) = env_u64("FLINT_MANIFEST_MAX_MB") {
        return mb.max(1) * 1024 * 1024;
    }
    crate::disk::sample_nearest(path).map_or(64 * 1024 * 1024, |u| {
        manifest_max_bytes_for_volume(u.total_bytes)
    })
}

/// The most MANIFEST state one live SST adds, in bytes, for Flint's keys.
pub const MANIFEST_STATE_BYTES_PER_SST: u64 = 256;

/// See `manifest_max_bytes`: twice the state a volume full of 64 MiB SSTs
/// would hold, between 1 MiB and RocksDB's default of 1 GiB.
pub fn manifest_max_bytes_for_volume(total_bytes: u64) -> u64 {
    const SST_BYTES: u64 = 64 * 1024 * 1024;
    const FLOOR: u64 = 1024 * 1024;
    const CEILING: u64 = 1024 * 1024 * 1024;
    (total_bytes / SST_BYTES * MANIFEST_STATE_BYTES_PER_SST * 2).clamp(FLOOR, CEILING)
}

impl RocksKv {
    /// Open without the ability — or the side effects — of writing.
    ///
    /// A normal `open` MUTATES the directory (a fresh CURRENT, a new WAL,
    /// an updated MANIFEST), which is invisible on a data dir and corrupting
    /// on a backup set: every one of those files is checksummed in the set's
    /// manifest, so reading a set with `open` makes it unrestorable. The
    /// namespace-scoped restore reads checkpoints straight out of a set,
    /// hence this. WAL contents are still visible (replayed in memory).
    pub fn open_read_only(path: &Path) -> Result<Self, rocksdb::Error> {
        let mut opts = Options::default();
        bound_info_log(&mut opts);
        Ok(Self {
            db: DB::open_for_read_only(&opts, path, false)?,
            path: path.to_path_buf(),
            wal_fsyncs: std::sync::atomic::AtomicU64::new(0),
            wal_walks_recovered: std::sync::atomic::AtomicU64::new(0),
            // No compaction filter is installed on a read-only open, so
            // nothing here can act. Present so the type is one type.
            eviction: std::sync::Arc::new(crate::eviction::EvictionState::default()),
            bytes_per_seq: std::sync::atomic::AtomicU64::new(0),
            archive_pruner: None,
        })
    }

    pub fn open(path: &Path) -> Result<Self, rocksdb::Error> {
        Self::open_with_retention(path, DEFAULT_WAL_TTL_SECONDS, DEFAULT_WAL_SIZE_LIMIT_MB)
    }

    /// `open`, with the WAL retention window stated explicitly.
    ///
    /// Retention is what a replica tails, so it is really a replication
    /// parameter wearing a storage parameter's clothes. It is separated here
    /// because ADR-0022 makes the master shed writes when its slowest live
    /// replica approaches the window, and a shed threshold that cannot be
    /// related to the window it protects is untunable.
    ///
    /// Both terms are fixed at open: a segment is deleted when it is older
    /// than the TTL **or** the archive exceeds the size limit, whichever
    /// happens first, and neither consults a replica. That is the reason the
    /// shedding in ADR-0022 exists rather than a cleverer retention rule.
    ///
    /// `ArchivePruner` applies both, every `min(600, ttl / 2)` seconds: the
    /// TTL because RocksDB's own TTL pass deleted freshly archived segments
    /// (BUG-0259), and the size limit because with its TTL off RocksDB checks
    /// the size limit only every 600 s (BUG-0261). RocksDB's 600 s size check
    /// stays as a backstop.
    pub fn open_with_retention(
        path: &Path,
        wal_ttl_seconds: u64,
        wal_size_limit_mb: u64,
    ) -> Result<Self, rocksdb::Error> {
        let manifest_max = manifest_max_bytes(path);
        Self::open_with_manifest_max(path, wal_ttl_seconds, wal_size_limit_mb, manifest_max)
    }

    /// `open_with_retention`, with the MANIFEST cap stated, so a test can
    /// roll it over in a few thousand edits rather than a volume's worth.
    fn open_with_manifest_max(
        path: &Path,
        wal_ttl_seconds: u64,
        wal_size_limit_mb: u64,
        manifest_max_bytes: u64,
    ) -> Result<Self, rocksdb::Error> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        // BUG-0275: a checkpoint copies the MANIFEST, so it must roll over.
        opts.set_max_manifest_file_size(usize::try_from(manifest_max_bytes).unwrap_or(usize::MAX));
        // Retain WAL long enough for replicas to tail it. The v0 values (1 h
        // / 1 GiB) were chosen before anything measured how far a replica
        // actually falls behind, and a replica died against them twice in
        // three weeks — the second time one sequence short of the boundary,
        // on a fleet serving ~50 ops/s. Volume was never the driver: what
        // consumed the window was a replica spending its life full-syncing
        // rather than tailing. See docs/bugs/0012 and ADR-0022.
        //
        // RocksDB is given the size limit and NOT the TTL (BUG-0259): its TTL
        // pruning deleted a freshly archived segment whenever the file's
        // mtime ran a second ahead of `time()`. The TTL is applied by
        // `ArchivePruner` instead, to the same files, at the same cadence,
        // and the size limit at that cadence too (BUG-0261). RocksDB's own
        // size check, every 600 s once its TTL is off, is the backstop.
        opts.set_wal_ttl_seconds(0);
        opts.set_wal_size_limit_mb(archive_size_limit_mb(wal_ttl_seconds, wal_size_limit_mb));
        // The info LOG is bounded here too: its dominant writer is the archive
        // manager these two terms drive, so the WAL settings and the log
        // ceiling are the same subsystem seen from two sides.
        bound_info_log(&mut opts);
        // See `env_u64`: opt-in only.
        if let Some(mb) = env_u64("FLINT_LEVEL_BASE_MB") {
            opts.set_max_bytes_for_level_base(mb * 1024 * 1024);
        }
        if let Some(mb) = env_u64("FLINT_WRITE_BUFFER_MB") {
            opts.set_write_buffer_size((mb * 1024 * 1024) as usize);
        }
        // RocksDB dumps its compaction/amplification table to LOG every 600 s
        // by default, so a short run produces NO stats at all — which is why
        // the 2026-08-16 fleet (40 min) had them and a 10-second drill did
        // not. Opt-in, same as the rest.
        if let Some(secs) = env_u64("FLINT_STATS_DUMP_SEC") {
            opts.set_stats_dump_period_sec(secs as u32);
        }
        // PROFILING ONLY, opt-in, and off by every default. RocksDB's ticker
        // and histogram machinery answers "where does a write's time go" --
        // db.write.micros against write.wal.time.micros,
        // write.memtable.time.micros and db.mutex.wait.micros -- which is the
        // one question a rate cannot answer and which no DB PROPERTY exposes.
        //
        // Deliberately NOT on in production. The tickers cost a measurable
        // slice of the very path they measure, and the whole point of the
        // stall pair above is that it reads live WITHOUT this. Turning it on
        // to profile changes the thing being profiled, so read the shape
        // (which stage dominates) rather than the absolute microseconds.
        //
        // Pair it with FLINT_STATS_DUMP_SEC, which is what actually drives the
        // dump into the info LOG; enabling this alone records but never prints.
        if env_u64("FLINT_ROCKS_STATS").is_some_and(|v| v != 0) {
            opts.enable_statistics();
            elog!(
                "rocksdb statistics ENABLED (FLINT_ROCKS_STATS) — profiling only, \
                 this instrument perturbs the path it measures"
            );
        }
        // Compaction parallelism. UNSET HERE BY DEFAULT, which means every
        // shipped seat runs on RocksDB's own default of 2 background jobs.
        //
        // That is worth knowing rather than assuming, because flint-bench
        // DOES call `increase_parallelism` (flint-bench/src/main.rs:78) — so
        // the rig that produced the published throughput numbers has been
        // configuring a knob the engine leaves alone. The instrument and the
        // product differ in exactly the dimension #196 is about.
        //
        // On a 2-vCPU seat the default means compaction threads contend with
        // the serve path for two cores, which matches the run-4 measurement
        // (master load 3.25 of 2 vCPU: compaction ~0.43, serve ~1.2).
        //
        // DELIBERATELY NOT RETUNED HERE. #196 says minimize only what the
        // measurement supports, and the measurement needs a CPU-constrained
        // host: on an 8-core laptop with idle cores, raising this always
        // looks like an improvement and would tell us nothing about an
        // i4i.large. This knob is the INSTRUMENT for that sweep, not its
        // conclusion.
        if let Some(n) = env_u64("FLINT_BG_JOBS") {
            opts.set_max_background_jobs(n as i32);
        }
        // Sub-compaction parallelism, same opt-in discipline as FLINT_BG_JOBS
        // above and for the same reason -- but it is a DIFFERENT axis, and the
        // two are easy to conflate. `max_background_jobs` bounds how many
        // compactions run at once; `max_subcompactions` bounds how many
        // threads ONE compaction may split itself across. RocksDB defaults the
        // latter to 1, so the L0->L1 job -- the one that gates ingest, because
        // L0 files overlap in key range and cannot be compacted independently
        // -- is single-threaded no matter how high the job count goes.
        //
        // Measured on a 5-host i4i.4xlarge fleet on 2026-08-30, shipped
        // config: the process held exactly ONE `rocksdb:low` thread and one
        // `rocksdb:high`, l0_files pinned at its slowdown trigger of 20, and
        // 15 of 16 cores idle. Raising jobs alone does not split that job.
        //
        // NOT a default, and now that is MEASURED rather than deferred.
        //
        // A derivation `(vcpus / 4).clamp(1, 4)` was proposed and tested on
        // 2026-08-30: 16 vCPU, one pair, 24 write + 24 read connections,
        // 1 KB values, six A/B pairs with the ORDER BALANCED (three runs
        // with the default first, three with subcompactions first) because
        // an append-only workload deepens the LSM under the measurement and
        // whichever arm runs last is penalised.
        //
        //   write throughput   60,630 -> 66,543 seq/s   +9.8%   better 6/6
        //   read p99              349 ->    370 us      +6.1%   better 1/6
        //   read p99.9            580 ->    720 us     +24.1%   better 1/6
        //
        // So it is a TRADE, not a win: ~10% more write throughput for ~24%
        // worse read tail. The penalty was LARGER (+27.8% p99.9) in the half
        // of the runs whose ordering favoured subcompactions, so it is not an
        // artefact of the drift. A read-serving seat should not pay it, which
        // is why the default stays at RocksDB's 1.
        //
        // Worth setting for a DEPLOYMENT SHAPE, not a core count: a pair
        // whose master takes a bulk fill and serves no reads. That is a
        // property no `available_parallelism()` derivation can observe, which
        // is the real reason this is an env knob and not a default.
        //
        // Unlike max_background_jobs, this adds NO pool threads -- verified
        // by counting `rocksdb:low` in /proc/<pid>/task/*/comm, which stayed
        // at 1 across all twelve runs. The subcompaction threads are spawned
        // by the compaction job and live only for its duration.
        if let Some(n) = env_u64("FLINT_SUBCOMPACTIONS") {
            opts.set_max_subcompactions(n as u32);
        }
        // Expired metadata rows are dropped organically as compaction
        // rewrites them (subkey orphans are reclaimed by gc::sweep until
        // the filter gains a metadata-lookup handle).
        let eviction = std::sync::Arc::new(crate::eviction::EvictionState::default());
        let ev_filter = std::sync::Arc::clone(&eviction);
        opts.set_compaction_filter("flint-meta-expiry", move |_level, key, value| {
            use crate::encoding::{Cf, MetaHeader};
            use rocksdb::compaction_filter::Decision;
            // Capacity eviction (OPS-ADR-0023 D7.3), before the expiry check
            // because it is the cheaper question: on a durable deployment
            // nothing is ever marked and this is one relaxed atomic load.
            //
            // `should_drop` re-derives the namespace from the key and refuses
            // any row whose namespace was not declared evictable, so a policy
            // bug cannot reach a durable namespace through here.
            if ev_filter.should_drop(key) {
                return Decision::Remove;
            }
            if key.first() == Some(&(Cf::Metadata as u8))
                && MetaHeader::decode(value)
                    .is_some_and(|h| h.is_expired(crate::strings::system_clock()))
            {
                Decision::Remove
            } else {
                Decision::Keep
            }
        });
        // S0.1: every data SST carries a bloom filter, so a point-read MISS is
        // answered from the per-SST filter instead of a data-block seek on each
        // level. This is what keeps GET tail latency flat as the dataset grows
        // past RAM — the read-path prerequisite for the 100 TB target
        // (docs/scale-to-100tb.md). RocksDB reads pre-filter SSTs fine, so this
        // is forward-compatible; filters populate as compaction rewrites data.
        opts.set_block_based_table_factory(&table_options());
        // S0.1'S OTHER HALF: the MEMTABLE has no filter by default, so every
        // point read seeks its skiplist before it can reach an SST — proving
        // a key ABSENT from a structure it was almost never in. In a
        // read-mostly cache that is the common case, not the rare one: a
        // hot-GET profile spent 104 samples in SkipListRep::Iterator::Seek
        // and 56 in MemTable::KeyComparator, ~14% of the RocksDB read path,
        // doing exactly that. A whole-key memtable bloom turns the seek into
        // a bit test.
        //
        // BOTH LINES ARE LOAD-BEARING. `memtable_whole_key_filtering` is
        // documented as effective only while `memtable_prefix_bloom_size_ratio`
        // is non-zero, so setting the flag alone yields a config that reads as
        // enabled and filters nothing. The test below fails if either goes.
        //
        // 0.02 of the write buffer is generous for whole keys: a 64 MiB
        // memtable of 100-byte values holds ~640 k keys, and 10 bits each is
        // ~0.8 MiB, about 1.2%. The ratio caps at 0.25 and the filter is
        // allocated per live memtable, so this trades a little RAM for a
        // skiplist seek on every point read that misses it.
        opts.set_memtable_prefix_bloom_ratio(0.02);
        opts.set_memtable_whole_key_filtering(true);
        let db = DB::open(&opts, path)?;
        let archive_pruner = (wal_ttl_seconds > 0).then(|| {
            ArchivePruner::start(path.join("archive"), wal_ttl_seconds, wal_size_limit_mb)
        });
        Ok(Self {
            db,
            path: path.to_path_buf(),
            wal_fsyncs: std::sync::atomic::AtomicU64::new(0),
            wal_walks_recovered: std::sync::atomic::AtomicU64::new(0),
            eviction,
            bytes_per_seq: std::sync::atomic::AtomicU64::new(0),
            archive_pruner,
        })
    }

    /// Capacity-eviction state for this DB (OPS-ADR-0023 D7). Marking is a
    /// request; the compaction filter's guard decides.
    pub fn eviction(&self) -> &std::sync::Arc<crate::eviction::EvictionState> {
        &self.eviction
    }

    /// The data directory this DB was opened from.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What this node's WAL archive actually holds, in WALL-CLOCK AGE.
    ///
    /// BUG-0082. A master refuses a rejoin with `WALGAP full sync required`
    /// when the replica asks for a segment the archive no longer has, and that
    /// message names the missing file and nothing else. Two very different
    /// faults produce it, and the message cannot tell them apart:
    ///
    /// - the cursor is fine and RETENTION is too short, or
    /// - retention is fine and the adopted cursor is far OLDER than the
    ///   outage that produced it, which makes the fence rewind's translation
    ///   the fault.
    ///
    /// **Distance in sequences cannot separate them.** Under TTL pruning a gap
    /// of a few hundred thousand sequences reads as entirely plausible at one
    /// write rate and absurd at another, and the rate is not in the message.
    /// Age is the discriminator: if a seconds-long outage ends up asking for a
    /// segment below an archive that still holds twelve hours, the cursor is
    /// hours old and nothing about retention needs changing.
    pub fn archive_span(&self) -> Option<ArchiveSpan> {
        archive_span_at(&self.path.join("archive"))
    }

    /// The newest WAL files, live and archived, as `name:bytes`: what a walk
    /// could have read, for the line a WAL-gap verdict leaves (BUG-0252). A
    /// directory that will not list says so rather than reading as empty.
    pub fn wal_files_note(&self) -> String {
        let newest = |dir: &Path| -> String {
            let Ok(rd) = std::fs::read_dir(dir) else {
                return "unreadable".into();
            };
            let mut files: Vec<(String, u64)> = rd
                .flatten()
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("log"))
                .map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    (name, e.metadata().map(|m| m.len()).unwrap_or(0))
                })
                .collect();
            files.sort();
            let shown: Vec<String> = files
                .iter()
                .rev()
                .take(3)
                .map(|(n, b)| format!("{n}:{b}"))
                .collect();
            format!("{} of {}", shown.join(" "), files.len())
        };
        format!(
            "live WAL {}; archive {}",
            newest(&self.path),
            newest(&self.path.join("archive"))
        )
    }

    /// Fsync the WAL — one group commit covering everything appended since
    /// the last call. Ordinary writes go to the WAL unsynced (OS page cache:
    /// zero acked loss across process crash/restart, proven by the chaos
    /// drills); this tick, driven by the server's `--wal-fsync-ms` cadence,
    /// is what bounds the loss window of a HOST failure (power, kernel,
    /// instance loss) to the cadence instead of "whenever the OS flushed".
    pub fn flush_wal_sync(&self) -> Result<(), rocksdb::Error> {
        self.db.flush_wal(true)?;
        self.wal_fsyncs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Completed WAL fsync ticks (FLINTINFO `wal_fsync_total:`).
    pub fn wal_fsync_total(&self) -> u64 {
        self.wal_fsyncs.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// WAL walks that saw a gap a re-walk did not, and were served
    /// (FLINTINFO `wal_walk_recovered_total:`, BUG-0252). Any rise is the
    /// transient that verdict guards against, caught; the seat's log has
    /// the line with what the WAL held.
    pub fn wal_walk_recovered_total(&self) -> u64 {
        self.wal_walks_recovered
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn note_wal_walk_recovered(&self) {
        self.wal_walks_recovered
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Create a RocksDB checkpoint (hard-linked consistent copy) at `path`.
    /// The parent directory must exist; `path` itself must not.
    pub fn checkpoint_to(&self, path: &Path) -> Result<(), rocksdb::Error> {
        rocksdb::checkpoint::Checkpoint::new(&self.db)?.create_checkpoint(path)
    }

    /// Force a full compaction (tests, admin).
    pub fn compact_all(&self) {
        self.db.compact_range(None::<&[u8]>, None::<&[u8]>);
        // Rows in memtables are not seen by the compaction filter until
        // flushed; flush first for deterministic tests.
    }

    /// Flush memtables to SSTs.
    pub fn flush(&self) {
        let _ = self.db.flush();
    }

    /// Flush, and say whether it worked. The `flush()` above discards the
    /// error, which is tolerable for its callers (tests forcing determinism,
    /// where a failed flush surfaces as a failed assertion one line later)
    /// and not for a caller whose CORRECTNESS is the flush — the restore
    /// scrub reports "system rows scrubbed" on the strength of it, and a
    /// swallowed error there turns into a split-brain hazard that boots.
    pub fn flush_checked(&self) -> Result<(), rocksdb::Error> {
        self.db.flush()
    }
}

/// The rows of a RocksDB iterator up to its first error, which is recorded
/// (`crate::note_read_fault`) and ends the scan. The scans used to skip it
/// with `filter_map(Result::ok)`, and as RocksDB's iterator ends at an
/// error, a scan that met an unreadable block stopped there as if the range
/// ended: `DBSIZE` answered 73 for 500 keys, and a slot move would have
/// shipped only the rows before the block (BUG-0284).
fn rows_until_fault(
    iter: impl Iterator<Item = Result<(Box<[u8]>, Box<[u8]>), rocksdb::Error>>,
) -> impl Iterator<Item = (Box<[u8]>, Box<[u8]>)> {
    iter.map_while(|row| match row {
        Ok(row) => Some(row),
        Err(e) => {
            crate::note_read_fault(&e);
            None
        }
    })
}

impl Kv for RocksKv {
    /// A read RocksDB could not do is `None`, as the trait requires, and is
    /// recorded for the caller (`crate::note_read_fault`). It was only
    /// `None`: a key in a block whose checksum failed read as absent, and
    /// `INCR` stored 1 over it (BUG-0284).
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        match self.db.get(key) {
            Ok(v) => v,
            Err(e) => {
                crate::note_read_fault(&e);
                None
            }
        }
    }

    /// `get_pinned` hands back a slice that borrows the block-cache entry,
    /// so the caller reads the bytes where they already are instead of
    /// allocating and copying them first.
    fn with_value(&self, key: &[u8], f: &mut dyn FnMut(&[u8])) -> bool {
        match self.db.get_pinned(key) {
            Ok(Some(p)) => {
                f(&p);
                true
            }
            Ok(None) => false,
            Err(e) => {
                crate::note_read_fault(&e);
                false
            }
        }
    }

    /// A refused write is recorded for the command that made it
    /// (`crate::note_write_fault`), since this signature cannot return it.
    /// It was discarded, and a client was told OK for an `HSET` or `APPEND`
    /// that RocksDB had refused (BUG-0283). Inside a watch that has seen the
    /// engine fail, nothing is written (`crate::writes_withheld`, BUG-0284).
    fn put(&self, key: &[u8], value: &[u8]) {
        if crate::writes_withheld() {
            return;
        }
        self.observe_record((key.len() + value.len()) as u64);
        let _w = Counted::enter(&ENGINE_WRITERS);
        if let Err(e) = self.db.put(key, value) {
            crate::note_write_fault(&e);
        }
    }

    fn delete(&self, key: &[u8]) -> bool {
        // Existence only — `get` here allocated and copied the whole value
        // just to throw it away.
        let existed = match self.db.get_pinned(key) {
            Ok(v) => v.is_some(),
            Err(e) => {
                crate::note_read_fault(&e);
                false
            }
        };
        // Withheld: nothing was deleted, which is what a caller counting
        // deletes (the GC) must hear.
        if crate::writes_withheld() {
            return false;
        }
        self.observe_record(key.len() as u64);
        let _w = Counted::enter(&ENGINE_WRITERS);
        if let Err(e) = self.db.delete(key) {
            crate::note_write_fault(&e);
        }
        existed
    }

    fn for_each_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8]) -> bool) {
        // The iterator pins a consistent view, so `visit` may write back
        // into the store (per the trait contract) without disturbing the
        // scan, and nothing is materialized beyond one row at a time.
        let iter = self.db.iterator(rocksdb::IteratorMode::From(
            prefix,
            rocksdb::Direction::Forward,
        ));
        for (k, v) in rows_until_fault(iter) {
            if !k.starts_with(prefix) || !visit(&k, &v) {
                return;
            }
        }
    }

    fn for_each_from(
        &self,
        prefix: &[u8],
        start_after: &[u8],
        visit: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) {
        // Real seek: resume deep into a large namespace is O(seek), not a
        // scan-and-skip from the prefix start. `From` is inclusive, so the
        // exact resume key is skipped by comparison.
        let seek = if start_after.is_empty() {
            prefix
        } else {
            start_after
        };
        let iter = self.db.iterator(rocksdb::IteratorMode::From(
            seek,
            rocksdb::Direction::Forward,
        ));
        for (k, v) in rows_until_fault(iter) {
            if !k.starts_with(prefix) {
                return;
            }
            if !start_after.is_empty() && k.as_ref() <= start_after {
                continue;
            }
            if !visit(&k, &v) {
                return;
            }
        }
    }

    fn for_each_before(
        &self,
        prefix: &[u8],
        start_before: &[u8],
        visit: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) {
        // A reverse `From` lands on the last key at or below its seek key
        // (seek_for_prev), so the seek key itself, and anything past the
        // prefix it may land on, is skipped by comparison.
        let end = crate::prefix_successor(prefix);
        let mode = if !start_before.is_empty() {
            rocksdb::IteratorMode::From(start_before, rocksdb::Direction::Reverse)
        } else if let Some(end) = &end {
            rocksdb::IteratorMode::From(end, rocksdb::Direction::Reverse)
        } else {
            rocksdb::IteratorMode::End
        };
        for (k, v) in rows_until_fault(self.db.iterator(mode)) {
            if !start_before.is_empty() && k.as_ref() >= start_before {
                continue;
            }
            if !k.starts_with(prefix) {
                if k.as_ref() > prefix {
                    continue;
                }
                return;
            }
            if !visit(&k, &v) {
                return;
            }
        }
    }

    fn clear(&self) {
        // Chunked delete batches: collecting every key into one Vec plus
        // one giant WriteBatch is FLUSHALL's version of the DBSIZE OOM —
        // two dataset-sized allocations. The scan's pinned view never sees
        // the interleaved deletes, so each key is deleted exactly once.
        const CHUNK: usize = 10_000;
        let mut batch = WriteBatch::default();
        let mut pending = 0;
        self.for_each_prefix(b"", &mut |k, _| {
            batch.delete(k);
            pending += 1;
            if pending == CHUNK {
                if crate::writes_withheld() {
                    return false;
                }
                let _w = Counted::enter(&ENGINE_WRITERS);
                if let Err(e) = self.db.write(std::mem::take(&mut batch)) {
                    crate::note_write_fault(&e);
                }
                pending = 0;
            }
            true
        });
        if pending > 0 && !crate::writes_withheld() {
            let _w = Counted::enter(&ENGINE_WRITERS);
            if let Err(e) = self.db.write(batch) {
                crate::note_write_fault(&e);
            }
        }
    }
}

/// What a WAL archive directory holds: how many segments, and how old the
/// oldest and newest are. Ages are seconds, from file mtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveSpan {
    pub segments: usize,
    /// None when there are no segments at all — distinct from an age of 0.
    pub oldest_age_s: Option<u64>,
    pub newest_age_s: Option<u64>,
}

impl ArchiveSpan {
    /// One line for an error a human will read in a log, once, under pressure.
    pub fn describe(&self) -> String {
        match (self.segments, self.oldest_age_s, self.newest_age_s) {
            (0, _, _) => "archive holds NO segments".to_string(),
            (n, Some(old), Some(new)) => {
                format!("archive holds {n} segment(s), newest {new}s old, oldest {old}s old")
            }
            // Segments counted but no mtime readable on any of them. Say that
            // rather than printing a span built from nothing.
            (n, _, _) => format!("archive holds {n} segment(s), none with a readable mtime"),
        }
    }
}

/// `None` means THE DIRECTORY COULD NOT BE READ — which is not the same fact
/// as an empty archive, and collapsing the two here would put "there is
/// nothing retained" into a refusal that has no idea. An archive that exists
/// and is empty returns `Some` with `segments: 0`.
pub fn archive_span_at(dir: &Path) -> Option<ArchiveSpan> {
    let rd = std::fs::read_dir(dir).ok()?;
    let now = std::time::SystemTime::now();
    let mut segments = 0usize;
    let mut oldest: Option<u64> = None;
    let mut newest: Option<u64> = None;
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("log") {
            continue;
        }
        segments += 1;
        // A segment whose mtime will not read still COUNTS: it is retained.
        // Only the age is unknown, and dropping the whole entry would
        // under-report what the archive holds.
        let Ok(age) = entry
            .metadata()
            .and_then(|m| m.modified())
            .and_then(|t| now.duration_since(t).map_err(std::io::Error::other))
        else {
            continue;
        };
        let secs = age.as_secs();
        oldest = Some(oldest.map_or(secs, |o: u64| o.max(secs)));
        newest = Some(newest.map_or(secs, |n: u64| n.min(secs)));
    }
    Some(ArchiveSpan {
        segments,
        oldest_age_s: oldest,
        newest_age_s: newest,
    })
}

#[cfg(test)]
mod engine_writers_tests {
    use super::Counted;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Counted while it lives, released after -- on a panic's unwind too.
    #[test]
    fn a_write_is_counted_while_it_runs_and_released_on_every_exit() {
        let c = AtomicU64::new(0);
        {
            let _a = Counted::enter(&c);
            let _b = Counted::enter(&c);
            assert_eq!(c.load(Ordering::Relaxed), 2);
        }
        assert_eq!(c.load(Ordering::Relaxed), 0);
        let r = std::panic::catch_unwind(|| {
            let _w = Counted::enter(&c);
            panic!("a write that fails mid-flight");
        });
        assert!(r.is_err());
        assert_eq!(c.load(Ordering::Relaxed), 0, "the unwind leaked a unit");
    }

    /// Every engine write the product takes goes through the guard, checked
    /// per FUNCTION: no write call may come before a guard in its body.
    /// Asserted by source, because a concurrent test can hold the global
    /// non-zero and a sampled read would prove nothing about any one write.
    /// Comments are dropped and whitespace removed, so a call split across
    /// lines is still seen.
    #[test]
    fn every_engine_write_site_is_guarded() {
        const GUARD: &str = "Counted::enter(&ENGINE_WRITERS)";
        for (file, src) in [
            ("rocks.rs", include_str!("rocks.rs")),
            ("repl.rs", include_str!("repl.rs")),
        ] {
            let product = &src[..src.find("#[cfg(test)]").expect("a test module")];
            // Split into functions at each `fn` item line, then flatten.
            let mut bodies: Vec<String> = vec![String::new()];
            for line in product.lines() {
                let t = line.trim_start();
                if t.starts_with("fn ")
                    || t.starts_with("pub fn ")
                    || t.starts_with("pub(crate) fn ")
                {
                    bodies.push(String::new());
                }
                let code = line.split("//").next().unwrap_or("");
                bodies
                    .last_mut()
                    .expect("seeded")
                    .extend(code.split_whitespace());
            }
            let mut writes = 0;
            for body in &bodies {
                let first_write = [".write(", ".put(", ".delete("]
                    .iter()
                    .flat_map(|c| [format!("self.db{c}"), format!("self.db(){c}")])
                    .filter_map(|pat| {
                        writes += body.matches(&pat).count();
                        body.find(&pat)
                    })
                    .min();
                if let Some(at) = first_write {
                    assert!(
                        body[..at].contains(GUARD),
                        "{file}: an engine write with no guard before it, in {} -- a write the \
                         guard does not see makes a saturated write path read idle",
                        &body[..body.len().min(60)]
                    );
                }
            }
            assert!(
                writes >= 2,
                "{file}: found {writes} engine writes -- the scan broke"
            );
        }
    }
}

#[cfg(test)]
mod audit {
    use super::*;
    use rocksdb::checkpoint::Checkpoint;
    use rocksdb::compaction_filter::Decision;
    use rocksdb::{ColumnFamilyDescriptor, WriteBatchIterator, WriteOptions};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "flint-rocks-audit-{}-{}-{}",
                tag,
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&path);
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// docs/bugs/0022. Two things are pinned here, and the second rots
    /// silently if it is not.
    ///
    /// 1. POSITIVE CONTROL — the PRODUCTION open path can read the stall
    ///    pair. `enable_statistics()` is called nowhere outside this test
    ///    module, and the write-up that filed 0022 concluded from that alone
    ///    that the stall counters were inert in production. They are not:
    ///    `rocksdb.is-write-stopped` and `rocksdb.actual-delayed-write-rate`
    ///    are DB PROPERTIES, not statistics tickers. If that ever stops being
    ///    true, `write_stall()` starts returning None and this test says so,
    ///    instead of FLINTINFO quietly publishing a healthy-looking zero.
    ///
    /// 2. `Ok(None)` is what "cannot answer" looks like. The whole
    ///    distinction rests on it. A rocksdb upgrade that answered an unknown
    ///    property with `Ok(Some(0))` would fold "cannot answer" back into
    ///    "answered zero" without a line of Flint changing.
    #[test]
    fn write_stall_is_readable_on_the_production_open_path() {
        let dir = TempDir::new("stall");
        let kv = RocksKv::open(&dir.0).expect("open");
        for i in 0..2000u32 {
            kv.put(format!("Mk{i}").as_bytes(), b"v");
        }

        let stall = kv.write_stall();
        assert!(
            stall.is_some(),
            "the production open path could not read the write-stall pair, so \
             every zero FLINTINFO reports for it would mean 'never measured'"
        );
        assert_eq!(
            stall,
            Some((0, 0)),
            "2000 small puts stalled the engine; that is not flake, it is \
             either a real regression in the write path or the stall \
             thresholds have moved (docs/bugs/0013)"
        );

        assert_eq!(
            kv.db
                .property_int_value("rocksdb.no-such-property")
                .expect("reading an unknown property must not error"),
            None,
            "an unavailable property no longer reads as Ok(None), so \
             'cannot answer' and 'answered zero' are one value again and \
             write_stall()'s Option no longer distinguishes anything"
        );
        // A statistics TICKER is genuinely unavailable on this path, and reads
        // as that same Ok(None). This is the case the Option exists for.
        assert_eq!(
            kv.db
                .property_int_value("rocksdb.stall.micros")
                .expect("reading a ticker name as a property must not error"),
            None
        );
    }

    #[test]
    fn rockskv_satisfies_kv_contract() {
        let dir = TempDir::new("kv");
        let kv = RocksKv::open(&dir.0).expect("open");
        assert_eq!(kv.get(b"k"), None);
        kv.put(b"k", b"v");
        assert_eq!(kv.get(b"k"), Some(b"v".to_vec()));
        kv.put(b"a|1", b"1");
        kv.put(b"a|2", b"2");
        kv.put(b"b|1", b"3");
        let hits = kv.scan_prefix(b"a|");
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].0, b"a|1");
        assert!(kv.delete(b"k"));
        assert!(!kv.delete(b"k"));
        kv.clear();
        assert_eq!(kv.scan_prefix(b"").len(), 0);
    }

    /// BUG-0283: a write RocksDB refuses is recorded for the work that made
    /// it, the first one only, and only on the thread that made it. A
    /// read-only handle refuses every write, which stands in here for a full
    /// or failing disk.
    #[test]
    fn a_refused_write_is_recorded_for_the_thread_that_made_it() {
        use crate::EngineFault;
        let dir = TempDir::new("write-fault");
        RocksKv::open(&dir.0).expect("open").put(b"k", b"v");
        let kv = RocksKv::open(&dir.0).expect("reopen");
        {
            let w = crate::watch_engine();
            kv.put(b"ok", b"1");
            assert_eq!(w.fault(), None, "a write that landed records nothing");
        }
        drop(kv);

        let ro = RocksKv::open_read_only(&dir.0).expect("open read-only");
        {
            let w = crate::watch_engine();
            ro.put(b"k", b"w");
            match w.fault() {
                Some(EngineFault::Write(m)) => assert!(!m.is_empty(), "RocksDB's message"),
                other => panic!("a refused put is recorded as a write: {other:?}"),
            }
        }
        {
            let w = crate::watch_engine();
            assert_eq!(w.fault(), None, "a new watch starts clear");
            assert!(
                ro.delete(b"k"),
                "the row existed, and the refused delete says so"
            );
            assert!(
                matches!(w.fault(), Some(EngineFault::Write(_))),
                "a refused delete is recorded"
            );
        }
        assert_eq!(ro.get(b"k"), Some(b"v".to_vec()), "nothing was written");
        {
            let w = crate::watch_engine();
            ro.clear();
            assert!(w.fault().is_some(), "a refused clear is recorded");
        }
        let w = crate::watch_engine();
        ro.put(b"k", b"z");
        std::thread::scope(|s| {
            s.spawn(|| assert_eq!(crate::watch_engine().fault(), None, "another thread's"));
        });
        assert!(w.fault().is_some(), "still this thread's");
        drop(w);

        // Every refused write is counted for the server's WAL sync thread,
        // which ends a seat whose engine has stopped (BUG-0285), and the batch
        // path's too. Other tests may count theirs meanwhile, so only the
        // increase is checked.
        let before = crate::refused_writes_total();
        ro.put(b"k", b"y");
        let after_put = crate::refused_writes_total();
        assert!(after_put > before, "a refused put is counted");
        assert!(
            ro.apply_writes(&[(b"k".to_vec(), Some(b"b".to_vec()))])
                .is_err(),
            "a read-only handle refuses a batch"
        );
        assert!(
            crate::refused_writes_total() > after_put,
            "a refused batch is counted"
        );
    }

    /// BUG-0286: a role row the engine cannot read is an error, never "no
    /// role", and the fence refuses a transition it cannot measure; a row that
    /// does not decode is `Corrupt`. Both used to read as no role, and
    /// `set_role` measured a stale epoch against `Epoch::ZERO` and stored it.
    #[test]
    fn an_unreadable_role_row_refuses_the_fence_rather_than_reading_as_none() {
        use crate::manifest::{self, Epoch, ManifestError, Role, RoleClaim};
        let claim = |counter| RoleClaim {
            role: Role::Master,
            epoch: Epoch {
                generation: 0,
                counter,
            },
        };
        let dir = TempDir::new("role-fault");
        {
            let kv = RocksKv::open(&dir.0).expect("open");
            manifest::set_role(&kv, claim(7)).expect("claim (0,7)");
            for i in 0..2_000u32 {
                kv.put(format!("n{i:06}").as_bytes(), b"v");
            }
            kv.flush_checked().expect("flush");
        }
        // The role key sorts first, so it is in the first data block.
        corrupt_sst(&dir.0, 100);
        let kv = RocksKv::open(&dir.0).expect("reopen");
        assert_eq!(
            manifest::read_role(&kv),
            None,
            "the unchecked read cannot tell"
        );
        assert!(
            matches!(
                manifest::read_role_checked(&kv),
                Err(ManifestError::Unreadable(ref m)) if m.starts_with("read failed")
            ),
            "the checked one can: {:?}",
            manifest::read_role_checked(&kv)
        );
        assert!(
            matches!(
                manifest::set_role(&kv, claim(2)),
                Err(ManifestError::Unreadable(_))
            ),
            "a stale epoch is refused, not measured against zero"
        );
        drop(kv);

        let dir = TempDir::new("role-undecodable");
        let kv = RocksKv::open(&dir.0).expect("open");
        assert_eq!(
            manifest::read_role_checked(&kv),
            Ok(None),
            "no row is no role"
        );
        kv.put(manifest::ROLE_KEY, b"\x09not-a-role");
        assert_eq!(
            manifest::read_role_checked(&kv),
            Err(ManifestError::Corrupt)
        );
        assert_eq!(
            manifest::set_role(&kv, claim(2)),
            Err(ManifestError::Corrupt),
            "a row that does not decode is no fence either"
        );
        kv.delete(manifest::ROLE_KEY);
        manifest::set_role(&kv, claim(1)).expect("a fresh node claims its first epoch");
        assert_eq!(manifest::read_role_checked(&kv), Ok(Some(claim(1))));
    }

    /// BUG-0287: slot claims and migration records the engine cannot read are
    /// errors, never "none". The scan used to answer a short list, empty when
    /// the bad block held them all, and a node that had handed slots off
    /// served them again.
    #[test]
    fn unreadable_slot_records_are_errors_rather_than_no_records() {
        use crate::manifest::{
            self, Epoch, ManifestError, MigrationPhase, MigrationRecord, SlotClaim,
        };
        let epoch = |counter| Epoch {
            generation: 0,
            counter,
        };
        let moved = |slot, counter| MigrationRecord {
            ns: b"0".to_vec(),
            slot,
            phase: MigrationPhase::Moved,
            epoch: epoch(counter),
            peer: "127.0.0.1:1".into(),
        };
        let dir = TempDir::new("slot-fault");
        {
            let kv = RocksKv::open(&dir.0).expect("open");
            let claim = SlotClaim {
                ns: b"0".to_vec(),
                start: 0,
                end: 16383,
                epoch: epoch(1),
            };
            manifest::set_claim(&kv, &claim).expect("claim");
            for slot in 0..1_500u16 {
                manifest::set_migration(&kv, &moved(slot, 2)).expect("moved");
            }
            assert_eq!(
                manifest::scan_all_migrations_checked(&kv).map(|r| r.len()),
                Ok(1_500)
            );
            kv.flush_checked().expect("flush");
        }
        // The claim and the migration records sort first, so the first data
        // block holds the claim and the lowest slots' records.
        corrupt_sst(&dir.0, 100);
        let kv = RocksKv::open(&dir.0).expect("reopen");
        let unreadable =
            |r: Result<(), ManifestError>| matches!(r, Err(ManifestError::Unreadable(_)));
        assert!(
            unreadable(manifest::read_claim_checked(&kv, b"0").map(|_| ())),
            "the claim"
        );
        assert!(
            unreadable(manifest::read_migration_checked(&kv, b"0", 0).map(|_| ())),
            "slot 0's record"
        );
        assert!(
            unreadable(manifest::scan_all_migrations_checked(&kv).map(|_| ())),
            "the scan: the unchecked one answered {} records",
            manifest::scan_all_migrations(&kv).len()
        );
        assert!(
            unreadable(manifest::set_migration(&kv, &moved(0, 1))),
            "a stale record is refused, not measured against zero"
        );
        drop(kv);

        let dir = TempDir::new("slot-undecodable");
        let kv = RocksKv::open(&dir.0).expect("open");
        assert_eq!(manifest::read_migration_checked(&kv, b"0", 7), Ok(None));
        manifest::set_migration(&kv, &moved(7, 1)).expect("first record");
        assert_eq!(manifest::scan_all_migrations(&kv).len(), 1);
        kv.put(
            &[
                manifest::MIGRATION_KEY_PREFIX,
                &[1],
                b"0",
                &7u16.to_be_bytes(),
            ]
            .concat(),
            b"\x09",
        );
        assert_eq!(
            manifest::read_migration_checked(&kv, b"0", 7),
            Err(ManifestError::Corrupt)
        );
        assert_eq!(
            manifest::scan_all_migrations_checked(&kv).map(|r| r.len()),
            Err(ManifestError::Corrupt)
        );
    }

    /// The SST under `dir`, with eight bytes overwritten `at` bytes in: a
    /// data block whose checksum no longer matches.
    fn corrupt_sst(dir: &Path, at: u64) {
        use std::io::{Seek, SeekFrom, Write};
        let sst = std::fs::read_dir(dir)
            .expect("read db dir")
            .filter_map(Result::ok)
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "sst"))
            .expect("an SST");
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(&sst)
            .expect("open sst");
        f.seek(SeekFrom::Start(at)).expect("seek");
        f.write_all(&[0xff; 8]).expect("corrupt");
    }

    /// BUG-0284: a key RocksDB cannot read is `None`, as the trait requires,
    /// and the failure is recorded. Inside a watch it withholds every write
    /// after it, so a command that read the key as absent cannot write over
    /// it; outside one, writes go on, so nothing outside a watch is stopped
    /// by a fault nobody will read. A scan stops at the block and records it.
    #[test]
    fn an_unreadable_key_is_recorded_and_withholds_the_writes_after_it() {
        use crate::EngineFault;
        let dir = TempDir::new("read-fault");
        {
            let kv = RocksKv::open(&dir.0).expect("open");
            for i in 0..2_000u32 {
                kv.put(
                    format!("n{i:06}").as_bytes(),
                    format!("{}", 1_000 + i).as_bytes(),
                );
            }
            kv.flush_checked().expect("flush");
        }
        corrupt_sst(&dir.0, 100);
        let kv = RocksKv::open(&dir.0).expect("reopen");

        let w = crate::watch_engine();
        assert_eq!(kv.get(b"n000000"), None, "an unreadable key reads as None");
        assert!(
            matches!(w.fault(), Some(EngineFault::Read(_))),
            "and the failure is recorded: {:?}",
            w.fault()
        );
        assert!(
            crate::writes_withheld(),
            "a watch that saw it withholds writes"
        );
        kv.put(b"n000000", b"1");
        kv.put(b"other", b"x");
        assert!(
            !kv.delete(b"n001999"),
            "a withheld delete reports nothing deleted"
        );
        crate::unwithheld(|| kv.put(b"rollback", b"r"));
        drop(w);
        assert_eq!(kv.get(b"other"), None, "withheld: not written");
        assert_eq!(
            kv.get(b"n001999"),
            Some(b"2999".to_vec()),
            "withheld: not deleted"
        );
        assert_eq!(
            kv.get(b"rollback"),
            Some(b"r".to_vec()),
            "unwithheld: written"
        );

        // Unwatched: the read is still None, and writes are not stopped.
        assert_eq!(kv.get(b"n000000"), None);
        kv.put(b"after", b"y");
        assert_eq!(kv.get(b"after"), Some(b"y".to_vec()));

        // Nested watches share the outer one's record.
        let outer = crate::watch_engine();
        {
            let inner = crate::watch_engine();
            let _ = kv.get(b"n000000");
            assert!(inner.fault().is_some());
        }
        assert!(outer.fault().is_some(), "an inner watch leaves the record");
        drop(outer);

        let w = crate::watch_engine();
        let mut seen = 0;
        kv.for_each_prefix(b"n", &mut |_, _| {
            seen += 1;
            true
        });
        assert!(seen < 2_000, "the scan stops at the block ({seen} rows)");
        assert!(
            matches!(w.fault(), Some(EngineFault::Read(_))),
            "and says so"
        );
    }

    /// FLUSHALL must drain datasets larger than one delete chunk without
    /// ever holding all keys in memory (chunked batches, not one Vec).
    #[test]
    fn clear_drains_past_one_chunk() {
        let dir = TempDir::new("clear-chunk");
        let kv = RocksKv::open(&dir.0).expect("open");
        for i in 0..25_000u32 {
            kv.put(format!("k{i:08}").as_bytes(), b"v");
        }
        assert_eq!(kv.count_prefix(b"k"), 25_000);
        kv.clear();
        assert_eq!(kv.count_prefix(b""), 0);
    }

    /// S0.1: a point-read MISS on data that lives in an SST must be answered by
    /// the bloom filter, not a data-block seek on every level. Disk I/O is not
    /// directly observable, but the filter's own `useful` ticker is exactly
    /// "reads the filter short-circuited", so with statistics on it must move
    /// for IN-RANGE absent keys (out-of-range keys are excluded by the SST
    /// key-range check before the filter is even consulted).

    #[test]
    fn bloom_filter_catches_in_range_misses() {
        let dir = TempDir::new("bloom");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.enable_statistics();
        opts.set_block_based_table_factory(&table_options());
        let db = DB::open(&opts, &dir.0).expect("open");
        // Even keys only, zero-padded so they sort as written; flush to an SST
        // (a memtable has no filter).
        for i in (0..10_000u32).step_by(2) {
            db.put(format!("k{i:08}"), b"v").expect("put");
        }
        db.flush().expect("flush to sst");
        // Odd keys are absent but IN RANGE [k00000000, k00009998], so the SST is
        // not ruled out by key range — the bloom filter is what excludes them.
        for i in (1..10_000u32).step_by(2) {
            assert!(db.get(format!("k{i:08}")).expect("get").is_none());
        }
        let stats = opts.get_statistics().expect("statistics enabled");
        assert!(
            stat_count(&stats, "rocksdb.bloom.filter.useful") > 0,
            "bloom filter never fired on ~5000 in-range misses — not configured?\n{stats}"
        );
    }

    /// The memtable bloom must SKIP the skiplist, not merely be configured.
    ///
    /// `memtable_whole_key_filtering` is documented as effective only while
    /// `memtable_prefix_bloom_size_ratio` is non-zero, so either setting
    /// alone is a config that reads as enabled and filters nothing. No
    /// assertion about the OPTIONS can tell those apart — only the counter
    /// for "the bloom ruled this key out" can, which is why this asserts the
    /// capability and not the settings.
    ///
    /// It opens through `RocksKv::open`, the production path, so deleting
    /// either line from the shipped options fails this test rather than a
    /// copy of them kept in the test.
    #[test]
    fn memtable_bloom_skips_the_skiplist_for_absent_keys() {
        use rocksdb::perf::{PerfContext, PerfMetric, PerfStatsLevel, set_perf_stats};
        let dir = TempDir::new("memtable-bloom");
        let kv = RocksKv::open(&dir.0).expect("open");
        // Land the even keys in an SST, so the memtable no longer holds them.
        for i in (0..2_000u32).step_by(2) {
            kv.put(format!("k{i:08}").as_bytes(), b"v");
        }
        kv.flush_checked().expect("flush to sst");
        // Then put something else, so a memtable EXISTS to be consulted. A
        // read against an empty memtable would skip it for a different
        // reason and prove nothing about the filter.
        kv.put(b"resident", b"v");

        set_perf_stats(PerfStatsLevel::EnableCount);
        let mut perf = PerfContext::default();
        perf.reset();
        // Odd keys: absent everywhere, and absent from the MEMTABLE in
        // particular, which is the lookup the filter is meant to skip.
        for i in (1..2_000u32).step_by(2) {
            assert!(kv.get(format!("k{i:08}").as_bytes()).is_none());
        }
        let ruled_out = perf.metric(PerfMetric::BloomMemtableMissCount);
        set_perf_stats(PerfStatsLevel::Disable);
        assert!(
            ruled_out > 0,
            "the memtable bloom ruled out NOTHING across 1000 reads of keys \
             absent from the memtable: whole-key filtering is off, or the \
             size ratio is 0, so every one of those paid a skiplist seek"
        );
    }

    /// Pull a COUNT ticker out of RocksDB's statistics dump.
    fn stat_count(stats: &str, name: &str) -> u64 {
        stats
            .lines()
            .find(|l| l.trim_start().starts_with(name))
            .and_then(|l| l.split("COUNT :").nth(1))
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0)
    }

    /// S0.2: the production `open()` path must bound index/filter/data RAM to
    /// our block cache rather than let it grow per open table with the dataset.
    /// The configured capacity is observable, so assert open() wired it.
    #[test]
    fn open_bounds_the_block_cache() {
        let dir = TempDir::new("cache");
        let kv = RocksKv::open(&dir.0).expect("open");
        let cap = kv
            .db()
            .property_int_value("rocksdb.block-cache-capacity")
            .expect("property")
            .expect("some");
        assert_eq!(
            cap as usize, BLOCK_CACHE_BYTES,
            "open() must wire the bounded block cache (S0.2)"
        );
    }

    #[test]
    fn column_families_and_cross_cf_batch_atomicity() {
        let dir = TempDir::new("cf");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let cfs = vec![
            ColumnFamilyDescriptor::new("metadata", Options::default()),
            ColumnFamilyDescriptor::new("subkey", Options::default()),
        ];
        let db = DB::open_cf_descriptors(&opts, &dir.0, cfs).expect("open with CFs");
        let meta = db.cf_handle("metadata").expect("metadata cf");
        let sub = db.cf_handle("subkey").expect("subkey cf");
        // The encoding layer's core requirement: metadata row + subkey rows
        // commit atomically.
        let mut batch = WriteBatch::default();
        batch.put_cf(&meta, b"h1", b"type=hash,version=7,size=2");
        batch.put_cf(&sub, b"h1|7|f1", b"v1");
        batch.put_cf(&sub, b"h1|7|f2", b"v2");
        db.write(batch).expect("atomic write");
        assert!(db.get_cf(&meta, b"h1").expect("read").is_some());
        assert_eq!(
            db.get_cf(&sub, b"h1|7|f1").expect("read"),
            Some(b"v1".to_vec())
        );
    }

    /// THE critical audit item: replication = tailing the WAL.
    ///
    /// AUDIT FINDING (rust-rocksdb 0.24 / RocksDB 10.4): `get_updates_since(n)`
    /// positions at the batch containing `n` but the iterator SKIPS that
    /// first batch (advance-before-read). The replication tailer therefore
    /// must be sequence-idempotent: request from `last_applied` (not
    /// `last_applied + 1`) and drop any ops with seq <= last_applied. That
    /// contract is correct under both the buggy and a future-fixed iterator,
    /// and it is required anyway for restart safety. Fresh-replica attach
    /// always full-syncs from a checkpoint first, so last_applied >= 1 by
    /// construction and the skipped batch is always one already applied.
    #[test]
    fn wal_tailing_via_get_updates_since() {
        let dir = TempDir::new("wal");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, &dir.0).expect("open");
        assert_eq!(db.latest_sequence_number(), 0);

        db.put(b"k1", b"v1").expect("put"); // seq 1
        db.put(b"k2", b"v2").expect("put"); // seq 2
        db.put(b"k3", b"v3").expect("put"); // seq 3
        assert_eq!(db.latest_sequence_number(), 3);

        struct Collect {
            floor: u64,
            ops: Vec<Vec<u8>>,
            seq: u64,
        }
        impl WriteBatchIterator for Collect {
            fn put(&mut self, key: &[u8], _value: &[u8]) {
                self.seq += 1;
                if self.seq > self.floor {
                    self.ops.push(key.to_vec());
                }
            }
            fn delete(&mut self, key: &[u8]) {
                self.put(key, b"");
            }
        }

        // Replica state: batch at seq 1 already applied (last_applied = 1).
        // The tailer contract: request from last_applied, dedupe by seq.
        let last_applied = 1u64;
        let mut tail: Vec<Vec<u8>> = Vec::new();
        let iter = db.get_updates_since(last_applied).expect("wal iterator");
        for item in iter {
            let (first_seq, batch) = item.expect("wal entry");
            let mut c = Collect {
                floor: last_applied,
                ops: Vec::new(),
                seq: first_seq - 1,
            };
            batch.iterate(&mut c);
            tail.extend(c.ops);
        }
        assert_eq!(
            tail,
            vec![b"k2".to_vec(), b"k3".to_vec()],
            "tail from last_applied=1 must yield exactly the unapplied ops"
        );
    }

    /// Expiry/orphan GC and per-slot accounting live in compaction filters.
    #[test]
    fn compaction_filter_drops_marked_rows() {
        let dir = TempDir::new("filter");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_compaction_filter("flint-expiry", |_level, _key, value| {
            if value == b"expired" {
                Decision::Remove
            } else {
                Decision::Keep
            }
        });
        let db = DB::open(&opts, &dir.0).expect("open");
        db.put(b"live", b"data").expect("put");
        db.put(b"dead", b"expired").expect("put");
        db.flush().expect("flush");
        db.compact_range(None::<&[u8]>, None::<&[u8]>);
        assert_eq!(db.get(b"live").expect("get"), Some(b"data".to_vec()));
        assert_eq!(
            db.get(b"dead").expect("get"),
            None,
            "compaction filter should have dropped the expired row"
        );
    }

    /// Bytes of MANIFEST in a DB directory or checkpoint.
    fn manifest_bytes(dir: &Path) -> u64 {
        std::fs::read_dir(dir)
            .expect("read dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("MANIFEST-"))
            .map(|e| e.metadata().expect("stat").len())
            .sum()
    }

    /// BUG-0275 acceptance. A node snapshots every 30 s and keeps a day of
    /// them, and each snapshot is a checkpoint that flushes and then copies
    /// the MANIFEST. Without a cap the MANIFEST grows by a record or more per
    /// snapshot until a reopen, so the newest copy, and the store of kept
    /// copies, grow with the count. With one, every copy is at most the cap
    /// plus the DB's state and one edit, however many snapshots ran.
    ///
    /// The cap is 64 KiB so 1,200 snapshots cross it many times over; on
    /// RocksDB's default the newest copy here is several times the bound.
    #[test]
    fn bug_0275_snapshots_copy_a_manifest_that_does_not_grow_with_their_count() {
        const CAP: u64 = 64 * 1024;
        // The state of a few SSTs and one edit, well under a cap's worth.
        const SLACK: u64 = 16 * 1024;
        const SNAPSHOTS: usize = 1_200;
        const KEPT: usize = 50;
        let dir = TempDir::new("b0275-db");
        let snaps = TempDir::new("b0275-snaps");
        std::fs::create_dir_all(&snaps.0).expect("mkdir snaps");
        let kv = RocksKv::open_with_manifest_max(
            &dir.0,
            DEFAULT_WAL_TTL_SECONDS,
            DEFAULT_WAL_SIZE_LIMIT_MB,
            CAP,
        )
        .expect("open");
        let mut kept = std::collections::VecDeque::new();
        let mut largest = 0;
        for i in 0..SNAPSHOTS {
            kv.put(
                format!("k{:03}", i % 200).as_bytes(),
                format!("v{i}").as_bytes(),
            );
            let snap = snaps.0.join(format!("snap-{i:05}"));
            kv.checkpoint_to(&snap).expect("checkpoint");
            largest = largest.max(manifest_bytes(&snap));
            kept.push_back((i, snap));
            if kept.len() > KEPT {
                let (_, old) = kept.pop_front().expect("kept is not empty");
                std::fs::remove_dir_all(old).expect("prune");
            }
        }
        assert!(
            largest <= CAP + SLACK,
            "a snapshot copied {largest} B of MANIFEST against a cap of {CAP} B: \
             the MANIFEST is not rolling over (BUG-0275)"
        );
        let store: u64 = kept.iter().map(|(_, s)| manifest_bytes(s)).sum();
        assert!(
            store <= KEPT as u64 * (CAP + SLACK),
            "the {KEPT} kept snapshots hold {store} B of MANIFEST"
        );
        assert!(
            std::fs::read_dir(&dir.0)
                .expect("read db dir")
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().starts_with("MANIFEST-"))
                .count()
                <= 2,
            "rolled-over MANIFESTs must be deleted, not kept beside the live one"
        );
        // A rolled MANIFEST still describes the whole DB: the oldest and the
        // newest kept snapshot each open and read the value of their moment.
        for (i, snap) in [kept.front(), kept.back()].into_iter().flatten() {
            let copy = RocksKv::open_read_only(snap).expect("open snapshot");
            assert_eq!(
                copy.get(format!("k{:03}", i % 200).as_bytes()),
                Some(format!("v{i}").into_bytes()),
                "snapshot {i}"
            );
        }
    }

    /// The arithmetic behind `manifest_max_bytes_for_volume`: a MANIFEST
    /// holds one record per live SST, and the cap assumes at most
    /// `MANIFEST_STATE_BYTES_PER_SST` for each. Measured here on SSTs whose
    /// first and last keys are Flint's envelope around a 40-byte key, which
    /// is what a record's size moves with; a reopen writes a MANIFEST that
    /// is the state and nothing else.
    #[test]
    fn manifest_state_per_sst_stays_under_the_cap_arithmetic() {
        const SSTS: u32 = 200;
        let dir = TempDir::new("b0275-state");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_disable_auto_compactions(true);
        {
            let db = DB::open(&opts, &dir.0).expect("open");
            for f in 0..SSTS {
                for k in [0u32, 1] {
                    let key = format!("user:{f:08}:{k:03}:{}", "s".repeat(23));
                    let row = crate::encoding::envelope(
                        crate::encoding::Cf::Metadata,
                        b"tenant-0042",
                        (f % 16384) as u16,
                        key.as_bytes(),
                    );
                    db.put(row, b"v").expect("put");
                }
                db.flush().expect("flush");
            }
        }
        let db = DB::open(&opts, &dir.0).expect("reopen");
        let files = db.live_files().expect("live files").len() as u64;
        assert_eq!(files, u64::from(SSTS));
        // The live MANIFEST is the one CURRENT names; the one before the
        // reopen may not be deleted yet.
        let current = std::fs::read_to_string(dir.0.join("CURRENT")).expect("CURRENT");
        let live = std::fs::metadata(dir.0.join(current.trim()))
            .expect("live MANIFEST")
            .len();
        let per_sst = live / files;
        assert!(
            per_sst <= MANIFEST_STATE_BYTES_PER_SST,
            "{per_sst} B of MANIFEST state per SST: the cap in \
             manifest_max_bytes_for_volume assumes at most \
             {MANIFEST_STATE_BYTES_PER_SST}"
        );
    }

    #[test]
    fn manifest_max_scales_with_the_volume_between_its_bounds() {
        const MB: u64 = 1024 * 1024;
        assert_eq!(manifest_max_bytes_for_volume(0), MB);
        assert_eq!(manifest_max_bytes_for_volume(20_000_000_000), MB);
        let playground = manifest_max_bytes_for_volume(468_000_000_000);
        assert!((3 * MB..4 * MB).contains(&playground), "{playground}");
        let i4i_2xl = manifest_max_bytes_for_volume(1_700_000_000_000);
        assert!((12 * MB..13 * MB).contains(&i4i_2xl), "{i4i_2xl}");
        assert_eq!(manifest_max_bytes_for_volume(u64::MAX), 1024 * MB);
    }

    /// S3 snapshots and spare seeding are RocksDB checkpoints.
    #[test]
    fn checkpoint_creates_openable_copy() {
        let dir = TempDir::new("ckpt-src");
        let ckpt_dir = TempDir::new("ckpt-dst");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, &dir.0).expect("open");
        db.put(b"k", b"v").expect("put");
        db.flush().expect("flush");
        // Checkpoint target itself must not exist, but its parent must.
        std::fs::create_dir_all(&ckpt_dir.0).expect("mkdir parent");
        let target = ckpt_dir.0.join("snap");
        Checkpoint::new(&db)
            .expect("checkpoint handle")
            .create_checkpoint(&target)
            .expect("create checkpoint");
        let copy = DB::open_for_read_only(&Options::default(), &target, false).expect("open copy");
        assert_eq!(copy.get(b"k").expect("get"), Some(b"v".to_vec()));
    }

    /// Slot-migration cleanup = DeleteRange over the slot's key envelope.
    #[test]
    fn delete_range_removes_slot_prefix() {
        let dir = TempDir::new("delrange");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let cfs = vec![ColumnFamilyDescriptor::new("data", Options::default())];
        let db = DB::open_cf_descriptors(&opts, &dir.0, cfs).expect("open");
        let cf = db.cf_handle("data").expect("cf");
        db.put_cf(&cf, b"ns1|s042|k1", b"a").expect("put");
        db.put_cf(&cf, b"ns1|s042|k2", b"b").expect("put");
        db.put_cf(&cf, b"ns1|s043|k1", b"c").expect("put");
        db.delete_range_cf(&cf, &b"ns1|s042|"[..], &b"ns1|s042|\xff"[..])
            .expect("delete range");
        assert_eq!(db.get_cf(&cf, b"ns1|s042|k1").expect("get"), None);
        assert_eq!(db.get_cf(&cf, b"ns1|s042|k2").expect("get"), None);
        assert_eq!(
            db.get_cf(&cf, b"ns1|s043|k1").expect("get"),
            Some(b"c".to_vec())
        );
    }

    /// Sync writes are the fsync-before-ack path; RocksDB group-commits
    /// concurrent sync writers internally.
    #[test]
    fn sync_write_option_works() {
        let dir = TempDir::new("sync");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, &dir.0).expect("open");
        let mut wo = WriteOptions::default();
        wo.set_sync(true);
        let mut batch = WriteBatch::default();
        batch.put(b"durable", b"yes");
        db.write_opt(batch, &wo).expect("sync write");
        assert_eq!(db.get(b"durable").expect("get"), Some(b"yes".to_vec()));
    }

    /// BUG-0017: the info LOG must be pruned, not merely rotated.
    ///
    /// RocksDB renames LOG to LOG.old.<micros> on EVERY open, so repeated opens
    /// exercise `keep_log_file_num` directly — which is the exact term that
    /// failed on the playground, where two retained LOG.old files held 883 MB
    /// against 248 KB of SSTs. Asserting on reopens rather than on 64 MiB of
    /// writes keeps this in the unit gate instead of a drill, and tests the
    /// pruning rather than the rotation threshold.
    ///
    /// Without the assert this regresses silently: nothing else in the system
    /// notices a large file, which is why it went a week unseen.
    #[test]
    fn info_log_is_pruned_across_reopens() {
        let dir = TempDir::new("infolog");
        let opens = DEFAULT_KEEP_LOG_FILE_NUM + 4;
        for _ in 0..opens {
            let kv = RocksKv::open(&dir.0).expect("open");
            kv.put(b"k", b"v");
            drop(kv);
        }

        let logs: Vec<String> = std::fs::read_dir(&dir.0)
            .expect("read dir")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("LOG"))
            .collect();

        // Positive control: the reopens really did rotate, so a pass cannot be
        // "no logs were ever produced".
        assert!(
            logs.iter().any(|n| n.starts_with("LOG.old.")),
            "expected at least one rotated LOG after {opens} opens, got {logs:?}"
        );
        // The bound itself. `keep_log_file_num` bounds ALL info logs INCLUDING
        // the live one, so the total is `keep`, not `keep + 1` -- measured at
        // 1/5/6/9/20 opens, which give 1/5/5/5/5 files. This assertion said
        // `<= keep + 1` and called it "live LOG plus at most KEEP retained",
        // which implied a 6 x 64 MiB = 384 MB ceiling next to
        // `the_ceiling_is_the_one_the_incident_justified`, which asserts
        // 5 x 64 MiB = 320 MB. One of the two had to be wrong; the ceiling
        // test is right.
        //
        // Equality rather than `<=` also carries the other half: nine opens
        // with no pruning leave nine files, so seeing exactly `keep` proves
        // pruning ran; seeing fewer would mean the opens did not rotate and
        // this test exercised nothing.
        assert_eq!(
            logs.len(),
            DEFAULT_KEEP_LOG_FILE_NUM,
            "info LOG is not pruned: {} files after {} opens (bound {}): {:?}",
            logs.len(),
            opens,
            DEFAULT_KEEP_LOG_FILE_NUM,
            logs
        );
    }

    /// BUG-0017's other call site, and why it has no assertion of its own.
    ///
    /// `open_read_only` sets the same bound. Deleting it leaves all 188
    /// flint-storage tests green -- so it looks exactly like the untested
    /// call site the bug file said BOTH sites were. It is not, and the reason
    /// is measurable: **a read-only open neither rotates the info LOG nor
    /// prunes existing ones.** Nine read-only opens on a fresh DB leave one
    /// `LOG` and no `LOG.old`; ten rotated logs staged by unbounded raw opens
    /// survive a read-only open unchanged, with `keep_log_file_num` set and
    /// without it, identically.
    ///
    /// So there is no behaviour there to assert. The line stays because it is
    /// free and correct, not because it does anything today -- and this test
    /// pins the assumption that makes it inert.
    ///
    /// IF THIS FAILS because a read-only open now prunes, that is the good
    /// case: the bound at that call site has become observable. Write the
    /// real assertion the way `info_log_is_pruned_across_reopens` does it,
    /// and delete this.
    #[test]
    fn a_read_only_open_neither_rotates_nor_prunes_the_info_log() {
        let dir = TempDir::new("infolog-ro");
        // Stage more rotated logs than `keep` allows, with UNBOUNDED raw
        // opens so the staging itself cannot be what prunes them.
        let staged = DEFAULT_KEEP_LOG_FILE_NUM + 5;
        for _ in 0..staged {
            let mut o = Options::default();
            o.create_if_missing(true);
            drop(DB::open(&o, &dir.0).expect("raw open"));
        }
        let before = info_logs(&dir.0);
        assert_eq!(
            before.len(),
            staged,
            "the staging must leave more than keep={DEFAULT_KEEP_LOG_FILE_NUM} \
             logs, or the read-only open below has nothing to prune and this \
             test cannot tell pruning from an empty directory: {before:?}"
        );

        drop(RocksKv::open_read_only(&dir.0).expect("read-only open"));

        let after = info_logs(&dir.0);
        assert_eq!(
            after.len(),
            before.len(),
            "a read-only open pruned info logs ({} -> {}). That is a CHANGE in \
             RocksDB behaviour and a welcome one: `bound_info_log` in \
             `open_read_only` is now observable, so replace this test with a \
             real assertion on the bound.",
            before.len(),
            after.len()
        );
    }

    /// Every info log in `dir` -- the live `LOG` and each `LOG.old.<micros>`.
    fn info_logs(dir: &std::path::Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir)
            .expect("read dir")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("LOG"))
            .collect();
        v.sort();
        v
    }
}

#[cfg(test)]
mod gc_integration {
    use super::*;
    use crate::encoding::Cf;
    use crate::strings::{SetExpiry, SetOptions, StringStore};

    #[test]
    fn compaction_filter_drops_expired_metadata_rows() {
        let dir = {
            let p = std::env::temp_dir().join(format!("flint-gcint-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&p);
            p
        };
        let kv = RocksKv::open(&dir).expect("open");
        fn past() -> u64 {
            1 // far in the past relative to system_clock
        }
        let _ = past;
        // Write a string that expired long ago (expire_ms = 1).
        let s = StringStore::new(&kv, b"t", crate::strings::system_clock);
        s.set(
            1,
            b"dead",
            b"v",
            SetOptions {
                expiry: SetExpiry::AtMs(1),
                ..Default::default()
            },
        )
        .expect("set");
        s.set(1, b"live", b"v", SetOptions::default()).expect("set");
        // Physically present before compaction (2 metadata rows).
        assert_eq!(kv.scan_prefix(&[Cf::Metadata as u8]).len(), 2);
        kv.flush();
        kv.compact_all();
        // The expired row is physically gone; the live one remains.
        let remaining = kv.scan_prefix(&[Cf::Metadata as u8]);
        assert_eq!(remaining.len(), 1);
        assert_eq!(s.get(1, b"live"), Ok(Some(b"v".to_vec())));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod eviction_filter {
    use super::*;
    use crate::encoding::Cf;
    use crate::strings::{SetOptions, StringStore};

    /// End to end, through a real compaction: the guard in
    /// `EvictionState::should_drop` is unit-tested, but that proves the
    /// FUNCTION refuses. This proves the compaction filter actually consults
    /// it — the two are different claims, and only this one is about the code
    /// path that deletes data.
    ///
    /// The policy here is deliberately WRONG: it marks every row it can see,
    /// including one in a namespace nobody declared evictable. That is the
    /// failure the guard exists for, and it is the failure a durable store
    /// must survive.
    #[test]
    fn compaction_drops_marked_rows_only_in_declared_namespaces() {
        let dir = std::env::temp_dir().join(format!("flint-evfilter-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let kv = RocksKv::open(&dir).expect("open");
        kv.eviction().set_evictable(["cache"]);

        let cache = StringStore::new(&kv, b"cache", crate::strings::system_clock);
        let durable = StringStore::new(&kv, b"durable", crate::strings::system_clock);
        cache
            .set(1, b"k", b"v", SetOptions::default())
            .expect("set");
        durable
            .set(1, b"k", b"v", SetOptions::default())
            .expect("set");

        // A policy with a bug in it: mark EVERYTHING, both namespaces.
        let rows = kv.scan_prefix(&[Cf::Metadata as u8]);
        assert_eq!(rows.len(), 2, "expected one metadata row per namespace");
        for (k, _) in &rows {
            kv.eviction().mark(k);
        }
        assert_eq!(kv.eviction().marked(), 2);

        kv.flush();
        kv.compact_all();

        // POSITIVE CONTROL: eviction actually happened. Without it, "the
        // durable row survived" would also be true of a filter that does
        // nothing at all — which is the most likely way for this test to pass
        // while the feature is broken.
        assert_eq!(
            cache.get(1, b"k"),
            Ok(None),
            "the evictable row was not reclaimed, so this test proves nothing \
             about the row that was"
        );

        // THE GUARD, through the real path.
        assert_eq!(
            durable.get(1, b"k"),
            Ok(Some(b"v".to_vec())),
            "a marked row in a namespace that never opted in was DELETED"
        );
        assert!(
            kv.eviction().refused() >= 1,
            "the refusal was not counted: refused={}",
            kv.eviction().refused()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A mark is spent by the pass that acts on it (BUG-0295). Reclaim marks
    /// a batch, `compact_ns` drops it, and the batch's marks must go with it:
    /// a key the client writes again afterwards is the client's new value,
    /// not a cold row, and a mark set that only grows reaches `MAX_MARKS`
    /// once in a seat's life, after which reclaim marks nothing.
    #[test]
    fn a_mark_is_spent_by_the_compaction_that_acts_on_it() {
        let dir = std::env::temp_dir().join(format!("flint-evspent-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let kv = RocksKv::open(&dir).expect("open");
        kv.eviction().set_evictable(["cache"]);
        let cache = StringStore::new(&kv, b"cache", crate::strings::system_clock);
        cache
            .set(1, b"k", b"v1", SetOptions::default())
            .expect("set");
        for (k, _) in kv.scan_prefix(&[Cf::Metadata as u8]) {
            kv.eviction().mark(&k);
        }
        kv.compact_ns(b"cache");
        // POSITIVE CONTROL: the mark was acted on.
        assert_eq!(
            cache.get(1, b"k"),
            Ok(None),
            "the marked row was not reclaimed"
        );
        assert_eq!(kv.eviction().marked(), 0, "the pass left its marks armed");

        // The client writes the key again: a new value, which nothing marked.
        cache
            .set(1, b"k", b"v2", SetOptions::default())
            .expect("set");
        kv.compact_ns(b"cache");
        assert_eq!(
            cache.get(1, b"k"),
            Ok(Some(b"v2".to_vec())),
            "a value written after its key was evicted was dropped by a stale mark"
        );

        // A full batch, spent, leaves room for the next.
        let row = |i: usize| {
            let mut k = vec![Cf::Metadata as u8, 5];
            k.extend_from_slice(b"cache");
            k.extend_from_slice(&i.to_be_bytes());
            k
        };
        for i in 0..crate::eviction::MAX_MARKS {
            kv.eviction().mark(&row(i));
        }
        assert_eq!(kv.eviction().marked(), crate::eviction::MAX_MARKS);
        kv.compact_ns(b"cache");
        kv.eviction().mark(&row(crate::eviction::MAX_MARKS));
        assert_eq!(
            kv.eviction().marked(),
            1,
            "after a spent batch the mark set had no room: reclaim would mark nothing"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod ns_capacity {
    use super::*;
    use crate::strings::{SetOptions, StringStore};

    /// The window `ns_capacity_bytes` exists to close (OPS-ADR-0023 D7.2).
    ///
    /// Asserting only "capacity >= ns_bytes" would pass on a database where
    /// both are zero, or where the writes flushed and the two agree — that is,
    /// it would pass most reliably in the cases the function is not for. So the
    /// test first proves there IS an undercount, and only then that the
    /// correction removes it.
    #[test]
    fn capacity_counts_unflushed_bytes_that_ns_bytes_misses() {
        let dir = std::env::temp_dir().join(format!("flint-nscap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let kv = RocksKv::open(&dir).expect("open");

        let ns = b"alpha";
        let s = StringStore::new(&kv, ns, crate::strings::system_clock);
        // 1 MiB in 4 KiB values. Large enough to dwarf SST-estimator
        // granularity, far below RocksDB's 64 MB default write buffer, so it
        // stays in the memtable and no flush happens behind the test's back.
        let val = vec![b'x'; 4096];
        for i in 0..256u32 {
            s.set(1, format!("k{i}").as_bytes(), &val, SetOptions::default())
                .expect("set");
        }

        let sst = kv.ns_bytes(ns);
        let corrected = kv
            .ns_capacity_bytes(ns)
            .expect("engine answered the property");

        // POSITIVE CONTROL, on the defect rather than the fix: there is
        // something here to correct. If the writes had flushed or never
        // landed, the comparison below would hold vacuously.
        assert!(
            corrected > sst,
            "nothing to correct: ns_bytes={sst}, capacity={corrected} — the \
             writes must still be unflushed for this test to mean anything"
        );
        // And by the right ORDER, not merely by a byte.
        assert!(
            corrected >= 1 << 20,
            "capacity={corrected} is below the 1 MiB just written, so the \
             memtable term is not reaching the trigger"
        );

        // The other half of the contract: this corrects a WINDOW, not a
        // permanent offset. Once flushed, the SST figure catches up on its own.
        kv.flush();
        let after = kv.ns_bytes(ns);
        assert!(
            after > sst,
            "ns_bytes did not catch up after flush: {sst} -> {after}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// COUNT WHAT THE CHANGE ACTUALLY CHANGED.
///
/// `with_value` removes an allocation and a ~1 KB copy per read. Trying to
/// see that in TIME on a shared laptop failed twice — the same binary
/// measured 17.81-24.47 us/op across three rounds, so a 3% effect sat well
/// inside the noise and a throughput claim had to be withdrawn from a commit
/// message after it was written.
///
/// An allocation count does not care how long a scheduler made anyone wait.
/// The counter is THREAD-LOCAL on purpose: the test harness runs tests in
/// parallel, so a process-wide counter would be measuring whatever else
/// happened to be running.
#[cfg(test)]
mod info_log_bounds {
    use super::*;

    /// BUG-0017: 883 MB of RocksDB info LOG against 248 KB of data on the
    /// playground — about 3,600:1 — because neither `max_log_file_size` nor
    /// `keep_log_file_num` was set. The fix is two lines; this is the assert
    /// the bug asks for, and its reasoning is the point: "without the assert
    /// this regresses silently, because nothing else in the system notices a
    /// large file." No disk guard, meter or alert reads directory size.
    ///
    /// Drives `bound_info_log_with` — the same function both production opens
    /// reach through `bound_info_log` — at a size small enough that ordinary
    /// open/flush chatter rotates it, rather than writing 64 MiB to observe
    /// one rotation.
    ///
    /// WHAT THIS DOES NOT COVER, stated rather than implied: it exercises the
    /// bounding function, not the call SITES. Deleting `bound_info_log(&mut
    /// opts)` from `open_with_retention` would leave THIS test green — but not
    /// the suite. `info_log_is_pruned_across_reopens` goes through
    /// `RocksKv::open`, and the same deletion fails it with nine info logs
    /// against a bound of five; that was checked by making the deletion, not
    /// by reading. This comment claimed the call sites were uncovered for two
    /// weeks while one of them was, which is the same mistake as asserting a
    /// blast radius without reading the consumers — the mistake BUG-0016 was
    /// retracted for, and this bug filed an hour later to avoid.
    ///
    /// The constant assertion below is the partial guard against the other
    /// silent regression — someone widening the ceiling without revisiting
    /// the incident that set it.
    #[test]
    fn rotated_logs_are_pruned_to_the_keep_limit() {
        let dir = std::env::temp_dir().join(format!(
            "flint-infolog-{}-{}",
            std::process::id(),
            std::time::SystemTime::UNIX_EPOCH
                .elapsed()
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // RocksDB rotates LOG -> LOG.old.<ts> on OPEN, not by size, so the way
        // to generate rotations is to reopen. Six opens would leave five
        // LOG.old files if nothing pruned; keep_log_file_num=2 must hold it to
        // two. An earlier draft churned writes instead and produced exactly ONE
        // rotated log however hard it worked — which passed `rotated <= keep`
        // while pruning had never once run. That is the vacuous-assert failure
        // this file is full of, so the check below requires the cap to be
        // REACHED, not merely respected.
        let keep = 2usize;
        let opens = 6usize;
        for _ in 0..opens {
            let mut opts = Options::default();
            opts.create_if_missing(true);
            bound_info_log_with(&mut opts, 4096, keep);
            let db = DB::open(&opts, &dir).expect("open");
            for i in 0..200u32 {
                db.put(format!("k{i}").as_bytes(), vec![b'v'; 256])
                    .expect("put");
            }
            db.flush().expect("flush");
        }

        let logs: Vec<String> = std::fs::read_dir(&dir)
            .expect("read_dir")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("LOG"))
            .collect();
        let rotated = logs.iter().filter(|n| n.starts_with("LOG.old")).count();

        // `keep_log_file_num` bounds ALL info logs including the live one, not
        // just the rotated ones — so keep=2 means LOG plus one LOG.old. Learned
        // by asserting the wrong quantity and being told: six opens produced
        // `rotated=1`, which is the cap, not a failure to rotate.
        //
        // Six opens with no pruning would leave six files. Seeing exactly `keep`
        // is therefore both halves at once: pruning ran, AND it ran enough times
        // to matter. Below `keep` would mean the rotations never happened and
        // the test proved nothing.
        assert_eq!(
            logs.len(),
            keep,
            "keep_log_file_num={keep} after {opens} opens should leave exactly {keep} \
             info logs ({rotated} rotated + the live LOG), saw {}: {logs:?}. More means \
             pruning is not happening — which is how 883 MB of LOG accumulated against \
             248 KB of data. Fewer means the opens did not rotate and this test \
             exercised nothing.",
            logs.len()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The ceiling is a decision with an incident behind it: 64 MiB x 5 is
    /// ~320 MB, roughly two days at the measured ~6 MB/hour, chosen as more
    /// than one day because the outage that motivated it ran nine hours before
    /// anyone looked. Widening it silently is the regression this catches.
    #[test]
    fn the_ceiling_is_the_one_the_incident_justified() {
        assert_eq!(DEFAULT_MAX_LOG_FILE_SIZE, 64 * 1024 * 1024);
        assert_eq!(DEFAULT_KEEP_LOG_FILE_NUM, 5);
        let ceiling = DEFAULT_MAX_LOG_FILE_SIZE * DEFAULT_KEEP_LOG_FILE_NUM;
        assert!(
            ceiling <= 512 * 1024 * 1024,
            "info-LOG ceiling grew to {ceiling} bytes; BUG-0017 sized it at ~320 MB"
        );
    }
}

#[cfg(test)]
mod alloc_count {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        static ALLOCS: Cell<usize> = const { Cell::new(0) };
    }

    struct Counting;
    // SAFETY: every method forwards to `System` unchanged; the only addition
    // is a thread-local increment. `try_with` because TLS may be torn down
    // while allocations are still happening at thread exit, and a `const`
    // initializer keeps the counter itself from allocating.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
            unsafe { System.alloc(l) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
            unsafe { System.realloc(p, l, n) }
        }
    }

    #[global_allocator]
    static COUNTING: Counting = Counting;

    fn count<F: FnMut()>(iters: usize, mut f: F) -> usize {
        let before = ALLOCS.with(|c| c.get());
        for _ in 0..iters {
            f();
        }
        ALLOCS.with(|c| c.get()) - before
    }

    #[test]
    fn borrowing_a_value_allocates_less_than_copying_it_out() {
        let dir = std::env::temp_dir().join(format!("flint-alloc-count-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let kv = RocksKv::open(&dir).expect("open");
        let value = vec![7u8; 1024];
        kv.put(b"k", &value);
        // Warm every lazy path first, so the counts are steady state.
        for _ in 0..20 {
            let _ = kv.get(b"k");
            kv.with_value(b"k", &mut |_| {});
        }
        const N: usize = 200;
        let copying = count(N, || {
            let v = kv.get(b"k").expect("present");
            assert_eq!(v.len(), 1024);
        });
        let borrowing = count(N, || {
            let mut seen = 0;
            assert!(kv.with_value(b"k", &mut |v| seen = v.len()));
            assert_eq!(seen, 1024);
        });
        // Pin the PROPERTY, not an inequality. Measured: get allocates
        // exactly once per read (the row it copies out of the block cache)
        // and with_value allocates not at all. The bounds carry margin so a
        // rocksdb version that allocates somewhere new fails loudly instead
        // of silently eroding the point.
        assert!(
            copying >= N,
            "get should allocate at least once per read, got {copying} over {N}"
        );
        assert!(
            borrowing <= N / 10,
            "with_value should allocate ~never — it borrows the block-cache \
             entry — but allocated {borrowing} times over {N} reads"
        );
        elog!(
            "  [alloc] {N} reads: get={copying} with_value={borrowing} \
             ({:.2} vs {:.2} per read)",
            copying as f64 / N as f64,
            borrowing as f64 / N as f64
        );
        drop(kv);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod archive_span_tests {
    use super::{ArchiveSpan, archive_span_at};
    use std::sync::atomic::{AtomicU64, Ordering};

    // Same idiom as `mod audit` above rather than a new dependency: that
    // helper is private to its module, and one more dev-dependency to make
    // four small tests read marginally nicer is a poor trade.
    struct Dir(std::path::PathBuf);
    impl Dir {
        fn new(tag: &str) -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "flint-archive-span-{}-{}-{}",
                tag,
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).expect("create the scratch archive dir");
            Self(p)
        }
        fn seg(&self, name: &str) {
            std::fs::write(self.0.join(name), b"x").expect("write a scratch segment");
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // BUG-0082's whole point: a refusal must not assert a retention fact it
    // failed to read. An unreadable directory is None, and None is what stops
    // the message saying "archive holds NO segments" about an archive it never
    // managed to open.
    #[test]
    fn a_missing_directory_is_unknown_not_empty() {
        let d = Dir::new("missing");
        assert_eq!(archive_span_at(&d.0.join("nope")), None);
    }

    // The other side of that distinction, which is what makes it one: a
    // directory that IS readable and holds nothing answers, and answers zero.
    #[test]
    fn an_empty_directory_answers_zero() {
        let d = Dir::new("empty");
        assert_eq!(
            archive_span_at(&d.0),
            Some(ArchiveSpan {
                segments: 0,
                oldest_age_s: None,
                newest_age_s: None
            })
        );
    }

    #[test]
    fn segments_are_counted_and_aged() {
        let d = Dir::new("aged");
        d.seg("000001.log");
        d.seg("000002.log");
        let got = archive_span_at(&d.0).expect("a readable directory must answer");
        assert_eq!(got.segments, 2);
        // Just written, so both ages are small. The ORDERING is the invariant
        // and holds at any clock resolution; the bound is a sanity check that
        // mtimes were read at all rather than defaulted.
        let (old, new) = (
            got.oldest_age_s.expect("two segments were written"),
            got.newest_age_s.expect("two segments were written"),
        );
        assert!(
            old >= new,
            "oldest must not be younger than newest: {got:?}"
        );
        assert!(old < 60, "ages: {got:?}");
    }

    // RocksDB writes more than segments into this directory. Counting
    // everything would inflate what the archive is claimed to hold, inside a
    // message whose only job is to be believed.
    #[test]
    fn non_log_files_are_not_segments() {
        let d = Dir::new("mixed");
        d.seg("000001.log");
        d.seg("LOCK");
        d.seg("OPTIONS-000007");
        assert_eq!(
            archive_span_at(&d.0)
                .expect("a readable directory must answer")
                .segments,
            1
        );
    }

    #[test]
    fn describe_says_no_segments_rather_than_a_span_over_nothing() {
        let empty = ArchiveSpan {
            segments: 0,
            oldest_age_s: None,
            newest_age_s: None,
        };
        assert_eq!(empty.describe(), "archive holds NO segments");
        let held = ArchiveSpan {
            segments: 3,
            oldest_age_s: Some(43_200),
            newest_age_s: Some(4),
        };
        assert_eq!(
            held.describe(),
            "archive holds 3 segment(s), newest 4s old, oldest 43200s old"
        );
    }
}

/// BUG-0216: RocksDB's reverse seek, against the in-memory store's, and the
/// sorted-set reads that walk it.
#[cfg(test)]
mod reverse_scan {
    use super::*;
    use crate::MemKv;
    use crate::zsets::{LexBound, ScoreBound, ZSetStore};

    fn dir(tag: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("flint-rocks-reverse-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        path
    }

    fn down(kv: &dyn Kv, prefix: &[u8], start_before: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        kv.for_each_before(prefix, start_before, &mut |k, _| {
            out.push(k.to_vec());
            true
        });
        out
    }

    #[test]
    fn rocks_walks_backwards_as_memory_does() {
        let path = dir("keys");
        let rocks = RocksKv::open(&path).expect("open");
        let mem = MemKv::new();
        let keys: [&[u8]; 9] = [
            b"a",
            b"a\xff",
            b"a\xff\x00",
            b"a\xff\xff",
            b"a\xff\xff\x01",
            b"b",
            b"b\x00",
            b"\xff",
            b"\xff\x01",
        ];
        for k in keys {
            rocks.put(k, b"v");
            mem.put(k, b"v");
        }
        for prefix in [&b""[..], b"a", b"a\xff", b"a\xff\xff", b"b", b"\xff", b"c"] {
            for start_before in [
                &b""[..],
                b"a\xff",
                b"a\xff\xff\x01",
                b"b",
                b"zz",
                b"\xff\x00",
            ] {
                assert_eq!(
                    down(&rocks, prefix, start_before),
                    down(&mem, prefix, start_before),
                    "prefix {prefix:?} before {start_before:?}"
                );
            }
        }
        // Stopping early stops.
        let mut seen = 0;
        rocks.for_each_before(b"", b"", &mut |_, _| {
            seen += 1;
            seen < 2
        });
        assert_eq!(seen, 2);
        drop(rocks);
        let _ = std::fs::remove_dir_all(&path);
    }

    #[test]
    fn sorted_set_reads_on_rocks_match_memory() {
        let path = dir("zset");
        let rocks = RocksKv::open(&path).expect("open");
        let mem = MemKv::new();
        let now = || 1_000_000;
        let zr = ZSetStore::new(&rocks, b"t", now);
        let zm = ZSetStore::new(&mem, b"t", now);
        for i in 0..200u32 {
            let pair = [(
                f64::from(i % 37) - 10.0,
                format!("m{:03}", (i * 7) % 211).into_bytes(),
            )];
            assert_eq!(zr.zadd(1, b"z", &pair), zm.zadd(1, b"z", &pair));
        }
        let b = |s: &str| ScoreBound::parse(s.as_bytes()).expect("bound");
        for (start, stop) in [(0, 0), (0, 9), (-10, -1), (5, 3), (0, -1)] {
            for rev in [false, true] {
                assert_eq!(
                    zr.zrange_rev(1, b"z", start, stop, rev),
                    zm.zrange_rev(1, b"z", start, stop, rev)
                );
            }
        }
        for (min, max) in [("-inf", "+inf"), ("(0", "5"), ("3", "(3.5"), ("20", "30")] {
            for rev in [false, true] {
                assert_eq!(
                    zr.zrange_by_score(1, b"z", b(min), b(max), rev, 1, 4),
                    zm.zrange_by_score(1, b"z", b(min), b(max), rev, 1, 4)
                );
            }
            assert_eq!(
                zr.zcount(1, b"z", b(min), b(max)),
                zm.zcount(1, b"z", b(min), b(max))
            );
        }
        let lex = |s: &str| LexBound::parse(s.as_bytes()).expect("lex");
        for rev in [false, true] {
            assert_eq!(
                zr.zrange_by_lex(1, b"z", &lex("[m050"), &lex("(m100"), rev, 0, -1),
                zm.zrange_by_lex(1, b"z", &lex("[m050"), &lex("(m100"), rev, 0, -1)
            );
        }
        assert_eq!(
            zr.zrank(1, b"z", b"m021", true),
            zm.zrank(1, b"z", b"m021", true)
        );
        assert_eq!(zr.zpop(1, b"z", 3, true), zm.zpop(1, b"z", 3, true));
        assert_eq!(zr.zpop(1, b"z", 3, false), zm.zpop(1, b"z", 3, false));
        drop(zr);
        drop(rocks);
        let _ = std::fs::remove_dir_all(&path);
    }
}

#[cfg(test)]
mod archive_ttl_tests {
    //! BUG-0259: RocksDB's WAL TTL pruning deleted a freshly archived segment
    //! whose mtime ran a second ahead of `time()`; Flint prunes by age itself.
    use super::{
        RocksKv, archive_size_limit_mb, archived_wals, prune_archive_by_age, prune_archive_to_size,
        prune_listed_to_size, wal_number,
    };
    use std::path::{Path, PathBuf};
    use std::time::{Duration, SystemTime};

    fn dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("flint-b259-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).expect("temp dir");
        d
    }

    fn touch(p: &Path, mtime: SystemTime) {
        std::fs::write(p, b"wal").expect("write");
        std::fs::File::options()
            .write(true)
            .open(p)
            .and_then(|f| f.set_modified(mtime))
            .expect("set mtime");
    }

    fn wals(d: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(d)
            .map(|r| {
                r.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.ends_with(".log") && n != "LOG")
                    .collect()
            })
            .unwrap_or_default();
        v.sort();
        v
    }

    #[test]
    fn age_pruning_deletes_only_what_is_past_the_ttl() {
        let d = dir("prune");
        let now = SystemTime::now();
        touch(&d.join("000010.log"), now - Duration::from_secs(3_700));
        touch(&d.join("000011.log"), now - Duration::from_secs(60));
        // The bug's shape: a segment stamped a second ahead of `now`.
        touch(&d.join("000012.log"), now + Duration::from_secs(1));
        touch(&d.join("LOG.old.1"), now - Duration::from_secs(9_999));
        assert_eq!(prune_archive_by_age(&d, 3_600, now), 1);
        let mut left: Vec<String> = std::fs::read_dir(&d)
            .expect("dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, ["000011.log", "000012.log", "LOG.old.1"]);
        assert_eq!(prune_archive_by_age(&d.join("missing"), 3_600, now), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// BUG-0261: the size limit is enforced oldest first, and stops as soon
    /// as the archive fits. A file that is not a numbered WAL is never
    /// counted or touched.
    #[test]
    fn size_pruning_deletes_the_oldest_until_the_archive_fits() {
        let d = dir("prune-size");
        let mb = 1024 * 1024;
        for (name, len) in [("000020.log", 3), ("000021.log", 3), ("000022.log", 3)] {
            std::fs::write(d.join(name), vec![0u8; len * mb]).expect("write");
        }
        std::fs::write(d.join("LOG"), vec![0u8; 5 * mb]).expect("write");
        // 9 MB of WAL against a 5 MB limit: the two oldest go, the newest stays.
        assert_eq!(prune_archive_to_size(&d, 5), 2);
        assert_eq!(wals(&d), ["000022.log"]);
        assert!(
            d.join("LOG").exists(),
            "a file that is not a WAL segment was touched"
        );
        // Already within the limit: nothing more goes.
        assert_eq!(prune_archive_to_size(&d, 5), 0);
        // Numeric, not lexical, order: 9 is older than 10.
        std::fs::write(d.join("9.log"), vec![0u8; 3 * mb]).expect("write");
        std::fs::write(d.join("10.log"), vec![0u8; 3 * mb]).expect("write");
        assert_eq!(prune_archive_to_size(&d, 6), 1);
        assert!(!d.join("9.log").exists() && d.join("10.log").exists());
        assert_eq!(prune_archive_to_size(&d.join("missing"), 1), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A segment that vanished between the listing and the delete (RocksDB's
    /// own pass took it) counts as gone, so nothing extra is deleted for it.
    #[test]
    fn a_segment_already_gone_still_counts_as_freed() {
        let d = dir("prune-gone");
        let mb = 1024 * 1024;
        for name in ["000030.log", "000031.log", "000032.log"] {
            std::fs::write(d.join(name), vec![0u8; 2 * mb]).expect("write");
        }
        let listing = archived_wals(&d);
        assert_eq!(listing.len(), 3);
        // The oldest goes behind the pruner's back after it listed: 6 MB was
        // listed, 4 MB is really there, and the limit is 4 MB.
        std::fs::remove_file(d.join("000030.log")).expect("rm");
        assert_eq!(prune_listed_to_size(listing, 4), 0);
        assert_eq!(wals(&d), ["000031.log", "000032.log"]);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Both passes read a segment's name the same way (BUG-0261 review).
    #[test]
    fn a_wal_segment_is_digits_then_dot_log() {
        assert_eq!(wal_number("000012.log"), Some(12));
        assert_eq!(wal_number("9.log"), Some(9));
        for not_wal in [
            "+5.log",
            ".log",
            "LOG",
            "LOG.old.1",
            "12.log.tmp",
            "-3.log",
            "1a.log",
        ] {
            assert_eq!(wal_number(not_wal), None, "{not_wal} read as a WAL segment");
        }
    }

    #[test]
    fn rocksdb_keeps_archiving_once_its_ttl_is_off() {
        assert_eq!(archive_size_limit_mb(43_200, 8_192), 8_192);
        assert_eq!(
            archive_size_limit_mb(43_200, 0),
            1 << 30,
            "a TTL alone still archives"
        );
        assert_eq!(
            archive_size_limit_mb(0, 0),
            0,
            "nothing asked for, nothing archived"
        );
        assert_eq!(archive_size_limit_mb(0, 64), 64);
        assert!((1u64 << 30).checked_mul(1024 * 1024).is_some());
    }

    /// End to end, the bug's shape: an archived segment stamped ahead of the
    /// clock, then the purge RocksDB runs after a flush. With RocksDB's TTL
    /// (the control, as before the fix) the segment is deleted at once; with
    /// Flint's it stays. A 2 s TTL lets RocksDB's purge run again after 1 s.
    #[test]
    fn a_segment_stamped_ahead_of_the_clock_survives_the_purge() {
        fn run(d: &Path, flint: bool) -> (Vec<String>, Vec<String>) {
            let mut kv = None;
            let mut raw = None;
            if flint {
                kv = Some(RocksKv::open_with_retention(d, 2, 64).expect("open"));
            } else {
                let mut o = rocksdb::Options::default();
                o.create_if_missing(true);
                o.set_wal_ttl_seconds(2);
                o.set_wal_size_limit_mb(64);
                raw = Some(rocksdb::DB::open(&o, d).expect("open"));
            }
            let db: &rocksdb::DB = match (&kv, &raw) {
                (Some(k), _) => &k.db,
                (_, Some(r)) => r,
                _ => unreachable!(),
            };
            let write_and_flush = |from: u32| {
                for i in from..from + 100 {
                    db.put(i.to_be_bytes(), b"v").expect("put");
                }
                db.flush().expect("flush");
            };
            write_and_flush(0);
            std::thread::sleep(Duration::from_millis(200));
            let archived = wals(&d.join("archive"));
            for n in &archived {
                std::fs::File::options()
                    .write(true)
                    .open(d.join("archive").join(n))
                    .and_then(|f| f.set_modified(SystemTime::now() + Duration::from_secs(10)))
                    .expect("set mtime");
            }
            std::thread::sleep(Duration::from_millis(1_100));
            write_and_flush(1_000);
            std::thread::sleep(Duration::from_millis(300));
            (archived, wals(&d.join("archive")))
        }
        let control = dir("control");
        let fixed = dir("fixed");
        let (stamped, kept) = run(&control, false);
        assert!(!stamped.is_empty(), "a flush archives the WAL (control)");
        assert!(
            !kept.contains(&stamped[0]),
            "RocksDB's own TTL deletes a segment stamped ahead of the clock: {stamped:?} then {kept:?}"
        );
        let (stamped, kept) = run(&fixed, true);
        assert!(!stamped.is_empty(), "a flush archives the WAL");
        assert!(
            kept.contains(&stamped[0]),
            "the segment survives with Flint pruning (BUG-0259): {stamped:?} then {kept:?}"
        );
        let _ = std::fs::remove_dir_all(&control);
        let _ = std::fs::remove_dir_all(&fixed);
    }
}

#[cfg(test)]
mod env_knob_tests {
    /// Every read through `env_u64` in this file names a knob in `ENV_KNOBS`,
    /// so `malformed_env_knob` checks every knob a seat reads (BUG-0294).
    #[test]
    fn every_env_knob_is_listed() {
        let src = include_str!("rocks.rs");
        let needle = concat!("env_u64", "(\"");
        let read: Vec<&str> = src
            .match_indices(needle)
            .map(|(i, _)| {
                let rest = &src[i + needle.len()..];
                &rest[..rest.find('"').unwrap_or(0)]
            })
            .collect();
        assert!(read.len() >= 7, "found only {read:?}");
        for k in read {
            assert!(
                super::ENV_KNOBS.contains(&k),
                "{k} is read but not in ENV_KNOBS"
            );
        }
    }
}
