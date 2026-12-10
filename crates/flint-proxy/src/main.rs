// SPDX-License-Identifier: Elastic-2.0
// Armed BEFORE the hazard it guards (ADR-0021). This crate holds ~62
// `lock()`/`read()`/`write()` guards, and as the async conversion lands, a
// guard still alive across an `.await` would deadlock the worker owning it and
// take every client on that worker with it. That is a mistake review does not
// reliably catch and the compiler otherwise permits, so it is denied from the
// moment async code can exist here rather than after the first one ships.
#![deny(clippy::await_holding_lock)]
#![deny(clippy::await_holding_refcell_ref)]
//! flint-proxy (v0): the routing plane's front door (docs/design.md §2.1).
//!
//! Clients get ONE plain-RESP endpoint and need no cluster awareness, ever.
//! The proxy owns what clients must never see:
//!   - slot routing: key -> CRC16 slot -> the master that owns it;
//!   - `-MOVED` absorption: a migrated slot's redirect updates the shared
//!     routing cache and the command is retried at the new owner — the
//!     client sees only the final reply (the -MOVED override cache IS the
//!     level-2 routing table, learned from the nodes' own manifests);
//!   - `-TRYAGAIN` absorption: a write hitting a slot frozen mid-cutover is
//!     retried within a bounded budget (~the design's queue-during-failover
//!     window) instead of surfacing;
//!   - failover chasing: a dead backend triggers master rediscovery on that
//!     pair (FLINTINFO role probe — same discovery the controller uses).
//!
//! Default placement is range-based — pair i owns slots [i*16384/N ..
//! (i+1)*16384/N) — matching the control plane's future range maps; the
//! moved-slot cache overrides per slot. A proxy restart loses only cache:
//! the first request routes to the default owner and relearns from -MOVED.
//!
//! Tenancy: --tenants "token=ns,..." enables token auth. Clients AUTH
//! `<token>` (or AUTH `<user>` `<token>`); the proxy maps the token to the
//! tenant's namespace and pins every backend connection to it with a
//! FLINTNS handshake, so all data commands, DBSIZE, and FLUSHALL are
//! tenant-scoped on the nodes. Pre-auth commands get -NOAUTH; bad tokens
//! get -WRONGPASS. Without --tenants the proxy runs open on the default
//! namespace ("0") — the pre-tenancy behavior, unchanged. The moved-slot
//! cache is keyed (ns, slot): migrations are per-namespace, so tenant A's
//! -MOVED must never reroute tenant B, whose rows did not move.
//!
//! Still deferred, and this list is now short: cross-slot scatter-gather
//! (multi-key commands route by their FIRST key — see `route_key` — except
//! `DEL`, `UNLINK` and `EXISTS`, split by pair since BUG-0179) and hot-key
//! ABSORPTION. The sketch that finds hot keys ships and is read by
//! PROXYHOTKEYS, the exporter and the agent; what is absent is anything that
//! changes routing because of one, and the sketch "never toggles behavior"
//! by design.
//!
//! FOUR THINGS THIS LIST USED TO CLAIM WERE DEFERRED HAVE SHIPPED, corrected
//! 2026-09-06 (BUG-0118). Client-facing TLS (`--tls-cert`/`--tls-key`, hot
//! reloaded per connection), proxy-side metering (`commands_read_total` and
//! `commands_write_total` in PROXYSTATS, which the agent's billing
//! reconciles against), RESP3 (negotiated per connection with `HELLO`, and
//! `docs/command-support.md` explains why it is not cosmetic), and inline
//! non-RESP commands (bounded by `MAX_INLINE_LEN`, and `verify` asserts one
//! is accepted). A reader of this header would have concluded the tenant
//! boundary has no TLS.
//!
//! FLINT* admin commands are REJECTED at the proxy: the data-plane admin
//! surface is internal, and the proxy is the tenant boundary.
//!
//! Usage: flint-proxy --port 7379 --pairs "m0,r0;m1,r1;..."
//!                    [--tenants "tokenA=nsA,tokenB=nsB"]

// BUG-0276: a log line that cannot be written is dropped, not a panic.
#![deny(clippy::print_stderr, clippy::print_stdout)]

#[macro_use]
extern crate flint_log;

mod apool;
mod cache;
mod errors;
mod latency;
mod pubsub;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use flint_commands::REDIS_COMPAT_VERSION;
use flint_resp::{Decoded, Value, decode, encode, encode_proto};
use flint_slot::slot_for_key;

/// Total retry budget for one client command across MOVED chases, TRYAGAIN
/// waits, and failover rediscovery — the proxy's answer to "latency spike,
/// not errors" during topology changes.
///
/// **TEN SECONDS, RAISED FROM FIVE 2026-09-05 (Jeff), because five was the
/// same size as the thing it had to outlast** (BUG-0041). The masterless
/// window on this fleet measures 4.3–4.6 s from the agent's recommendation to
/// a verified promotion, and detection happens before that — call it ~5.4 s.
/// A budget of 5 s does not cover it, so a write already in flight when a
/// master died spent the whole budget and returned
/// `-ERR no reachable master for this slot` at +5.02 s. Three occurrences,
/// each `after 0 acked`: always the first write, the only one that spans the
/// whole outage.
///
/// The margin was never positive. Which side of the line a run landed on was
/// noise, which is why it read as a flake for three weeks.
///
/// **AND TEN IS NOT AN ARBITRARY NUMBER: it is the RTO budget.** `docs/slo.md`
/// states "Budget: 10 s" for failover. This proxy exists to absorb a failover
/// so a client sees a latency spike rather than an error — and it was giving
/// up at HALF the time the product allows that failover to take. Matching the
/// two makes the contract self-consistent: the proxy now retries for exactly
/// as long as a failover is permitted to run. Raising it further would promise
/// more patience than the SLO asks for; leaving it lower promised less.
///
/// WHY THIS SIDE OF THE TRADE. Shortening the window instead means cutting
/// Tier 2's re-confirm streak (6 probes x 300 ms), which exists to stop a
/// promotion firing on a blip; and doing nothing means relaxing the drill's
/// `ERRS == 0`, which is the only place this behaviour is visible. Both spend
/// a safety property. This spends the time a client waits before being told
/// the truth about a genuinely dead cluster — and nobody has a 5-versus-10
/// second expectation of that.
///
/// It helps READS as well as writes, which is not obvious. A replica
/// self-fences stale reads at `--replica-read-stale-ms` (3 s default), so a
/// read arriving between 3 s and the promotion falls back to a master that
/// does not exist yet and used to exhaust the budget too. At 10 s it waits
/// and then succeeds.
///
/// NOT a licence to raise it again. Above the client's own timeout this stops
/// buying anything: the client gives up first and sees a socket timeout
/// instead of an error string, which is strictly less diagnostic. 10 s sits
/// under the timeouts the harnesses use (15 s) and above the window it has to
/// cover; a future change should move the WINDOW, not this.
const RETRY_BUDGET: Duration = Duration::from_secs(10);
/// Backend I/O timeout for KEYED traffic. Generous: a frozen-slot drain or a
/// slow disk read must not be misread as a dead node. Deliberately short all
/// the same — a client waiting on GET wants to fail over, not to wait.
pub(crate) const BACKEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Backend read budget for the O(KEYS) ADMIN class — `DBSIZE`, `FLUSHALL`,
/// `SCAN`'s per-master step. These are not keyed traffic and must not be
/// judged by keyed traffic's clock: DBSIZE walks every metadata row on the
/// node it asks, so its honest cost grows with the keyspace, and `SCAN`'s
/// step and `FLUSHALL`'s chunked delete do the same.
///
/// Scale run 19 (2026-08-14) is why this exists as its own constant: on a
/// 100 GB, 4-pair fleet with ~1.6M keys per pair, DBSIZE needed longer than
/// BACKEND_TIMEOUT, so `flintctl verify --probe` reported FAILED — on a
/// fleet that was healthy by every other check and had never been perturbed.
/// A verify that cries wolf above a few hundred GB is worse than no verify.
///
/// This BUYS HEADROOM, it does not remove the wall: the fix that does is a
/// maintained live-key counter making DBSIZE O(1) (#179). Size this to the
/// keyspace — `fanout-timeout-ms` in the inventory.
const FANOUT_TIMEOUT_DEFAULT: Duration = Duration::from_secs(60);

/// Default cap on concurrent client connections — proxy admission control.
/// Thread-per-connection means each connection costs a thread; without a
/// bound, a connection storm (or a slow/widowed backend holding threads)
/// exhausts the proxy tier. Generous vs any real ops footprint; tunable with
/// `--max-conns`. Beyond it, new connections are shed (not silently dropped)
/// with a -THROTTLED the client already knows to back off on.
const DEFAULT_MAX_CONNS: usize = 1024;

/// Written to a connection shed at the admission cap. Reuses the -THROTTLED
/// contract (client: retry with backoff) the data plane uses for durability
/// shedding, so the client needs no new vocabulary for "busy, back off".
const SHED_FRAME: &[u8] = b"-THROTTLED proxy at connection capacity, retry with backoff\r\n";

/// Per-connection undecoded-input ceiling (mirrors the server's
/// client-query-buffer-limit). With bulk strings capped at the codec's
/// MAX_BULK_LEN, a well-behaved client never accumulates this much pending
/// input; hitting it means a hostile or broken client and the connection is
/// closed. The PROXY is the tenant-facing surface, so it must bound this too
/// — not only the server behind it.
const MAX_QUERY_BUF: usize = 1024 * 1024 * 1024;

/// Longest accepted inline (non-RESP) command line without a newline —
/// same bound the server applies, so a client cannot make the proxy buffer
/// an unbounded "line" that never arrives.
const MAX_INLINE_LEN: usize = 64 * 1024;

/// Flush accumulated pipeline replies once they pass this size, instead of
/// buffering a whole read-batch of replies. Without it, a pipeline of large
/// GETs can demand an arbitrarily large reply buffer on the proxy.
const OUT_FLUSH_THRESHOLD: usize = 1024 * 1024;

/// Decrements the live-connection counter when a worker exits — by any path,
/// including a panic — so a crashing handler can never leak a slot.
struct ConnGuard(Arc<Topology>);
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.stat_active.fetch_sub(1, Ordering::Relaxed);
    }
}

fn arg(name: &str) -> Option<String> {
    std::env::args().skip_while(|a| a != name).nth(1)
}

/// Top-K hot-key sketch (ADR-0005 D5 — OBSERVABILITY ONLY: it informs
/// PROXYHOTKEYS, the exporter, and the agent; it never toggles behavior).
/// Space-saving: a full sketch evicts the minimum-total entry, and the
/// newcomer inherits its count (the classic overestimate bound). Counts
/// decay by half every DECAY_HALF_LIFE so the sketch tracks the RECENT
/// window, not all time. Callers SAMPLE updates (1 in SAMPLE_RATE) so the
/// mutex is off the common path; reported counts are therefore
/// approximate-by-design, which is all a top-K needs.
/// Per hot key: a DECAYED score for top-K ranking ("hot now"), plus a
/// MONOTONIC total for rate — the agent diffs the total across sweeps to
/// report req/s on the dashboard. Score decays; totals never do.
#[derive(Default, Clone, Copy)]
struct HotEntry {
    r_score: u64,
    w_score: u64,
    r_total: u64,
    w_total: u64,
}
/// (ns, key) -> HotEntry.
type HotKeyMap = HashMap<(Vec<u8>, Vec<u8>), HotEntry>;

/// A tenant's grant, decoded from the snapshot's `"token=ns#flags[@rate]"`
/// entry: opt-ins (D7 replica reads, D6 near-cache), the M5 quota state
/// ('q' = over storage quota; rate = this proxy's ops/s share), and the
/// namespace everything is scoped to.
#[derive(Clone, Default)]
struct TenantGrant {
    ns: Vec<u8>,
    replica_reads: bool,
    local_cache: bool,
    /// Federation flag (ADR-0007, plumbing only today): this tenant's slot
    /// space may span member clusters. Routing consequences arrive with the
    /// fleet-map work; until then the flag rides the wire and is stored.
    #[allow(dead_code)]
    federated: bool,
    /// Over storage quota: writes shed with -QUOTA, reads served.
    over_quota: bool,
    /// Async write-queue opt-in (ADR-0005 D4): backend connections for this
    /// tenant are pinned with the async handshake flag, so batchable writes
    /// coalesce through the node's write queue. Applies to client
    /// connections authed after the flag arrives (the pin happens at dial).
    async_writes: bool,
    /// Per-proxy ops/s share (token bucket); 0 = unlimited.
    rate: u64,
    /// The pair a placed tenant lives on, whole (ADR-0053): `P<n>` in the
    /// flags. Every slot of its namespace routes there.
    pair: Option<usize>,
}

/// `P<n>` from a tenant's snapshot flags (ADR-0053), if it is there.
fn placed_pair(flags: &str) -> Option<usize> {
    let rest = &flags[flags.find('P')? + 1..];
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    rest[..digits].parse().ok()
}

/// A single-use channel grant (ADR-0010 D2). The proxy mints one when it
/// admits a family command — mapping an unguessable token to the tenant
/// namespace a co-processor may act in, a per-command budget, and a deadline —
/// and `PROXYCHAN <token>` consumes it to open a channel connection pinned to
/// `ns`. The token names a namespace the CO-PROCESSOR never can: `FLINTNS`, like
/// every `FLINT*`, is refused at the edge before auth (the #151 guard), so the
/// grant is the ONLY way a channel's namespace is set.
///
/// `budget` is recorded here and enforced in step 4 (D3, the resource class);
/// step 2 enforces single-use (`used`) and the deadline (refused at open, and
/// the channel is closed once it outlives the deadline).
struct ChannelGrant {
    ns: Vec<u8>,
    #[allow(dead_code)]
    budget: u64,
    deadline: Instant,
    used: bool,
}

/// Per-namespace token bucket state (tokens, last refill).
type BucketMap = HashMap<Vec<u8>, (f64, Instant)>;

/// Co-processor connection pool (ADR-0010 D6): endpoint -> idle connections,
/// each a stream plus its read buffer (as `Backends` keeps them).
type CoprocPool = HashMap<String, Vec<(flint_tls::Stream, Vec<u8>)>>;

struct HotKeySketch {
    /// Capped at K entries (space-saving).
    entries: std::sync::Mutex<HotKeyMap>,
    last_decay: std::sync::Mutex<Instant>,
}

const HOTKEY_K: usize = 64;
/// 1-in-N sampling: only every Nth keyed command takes the sketch mutex.
/// The sketch is observability-only, so a sparse sample is plenty to surface
/// a DOMINATING key — sampled counts scale back up by this factor, so the
/// threshold stays in real-hit units. Power of two: the `is_multiple_of`
/// tick stays exact even across the u32 counter's wrap.
const HOTKEY_SAMPLE_RATE: u32 = 16;
const HOTKEY_DECAY_HALF_LIFE: Duration = Duration::from_secs(10);

impl HotKeySketch {
    fn new() -> Self {
        Self {
            entries: std::sync::Mutex::new(HashMap::new()),
            last_decay: std::sync::Mutex::new(Instant::now()),
        }
    }

    fn observe(&self, ns: &[u8], key: &[u8], is_write: bool) {
        self.maybe_decay();
        let Ok(mut map) = self.entries.lock() else {
            return;
        };
        let add = HOTKEY_SAMPLE_RATE as u64;
        let id = (ns.to_vec(), key.to_vec());
        if let Some(e) = map.get_mut(&id) {
            if is_write {
                e.w_score += add;
                e.w_total += add;
            } else {
                e.r_score += add;
                e.r_total += add;
            }
            return;
        }
        // Space-saving eviction: displace the minimum-SCORE entry; the
        // newcomer inherits its score (upper-bounds its true recent count).
        // Totals start fresh — a re-admitted key's rate resets, which the
        // agent's counter-reset handling absorbs.
        let inherited = if map.len() >= HOTKEY_K {
            let min = map
                .iter()
                .min_by_key(|(_, e)| e.r_score + e.w_score)
                .map(|(k, e)| (k.clone(), e.r_score + e.w_score));
            match min {
                Some((k, c)) => {
                    map.remove(&k);
                    c
                }
                None => 0,
            }
        } else {
            0
        };
        let mut e = HotEntry::default();
        if is_write {
            e.w_score = inherited + add;
            e.w_total = add;
        } else {
            e.r_score = inherited + add;
            e.r_total = add;
        }
        map.insert(id, e);
    }

    fn maybe_decay(&self) {
        let Ok(mut last) = self.last_decay.lock() else {
            return;
        };
        if last.elapsed() < HOTKEY_DECAY_HALF_LIFE {
            return;
        }
        *last = Instant::now();
        drop(last);
        if let Ok(mut map) = self.entries.lock() {
            // Halve only the ranking SCORE (recent-window semantics); totals
            // stay monotonic for the rate. Drop a key once its score reaches
            // zero — it went cold, so it stops being reported.
            map.retain(|_, e| {
                e.r_score /= 2;
                e.w_score /= 2;
                e.r_score + e.w_score > 0
            });
        }
    }

    /// Top entries by recent SCORE, optionally filtered to one namespace (the
    /// tenant-scoped view — key names are DATA). Returns the monotonic TOTALS
    /// (the agent computes req/s from their deltas), not the score.
    fn top(&self, ns_filter: Option<&[u8]>, n: usize) -> Vec<(Vec<u8>, Vec<u8>, u64, u64)> {
        let Ok(map) = self.entries.lock() else {
            return Vec::new();
        };
        let mut rows: Vec<_> = map
            .iter()
            .filter(|((ns, _), _)| ns_filter.is_none_or(|f| ns.as_slice() == f))
            .map(|((ns, k), e)| {
                (
                    ns.clone(),
                    k.clone(),
                    e.r_score + e.w_score,
                    e.r_total,
                    e.w_total,
                )
            })
            .collect();
        // Rank by recent score; report totals.
        rows.sort_by_key(|(_, _, score, _, _)| std::cmp::Reverse(*score));
        rows.truncate(n);
        rows.into_iter()
            .map(|(ns, k, _, rt, wt)| (ns, k, rt, wt))
            .collect()
    }
}

/// The routing table proper: pairs and their current masters, replaced
/// atomically when the control plane pushes a new topology.
#[derive(Default)]
struct Routing {
    /// Node addresses of each pair; index = pair id.
    pairs: Vec<Vec<String>>,
    /// Current master address per pair (None until discovered).
    masters: Vec<Option<String>>,
    /// Slot range owned by `pairs[i]`, pushed by the control plane (level-1
    /// routing state). Empty/None entries fall back to count-derived ranges
    /// (static --pairs mode, legacy registries). An expansion pair arrives
    /// with NO range: capacity joins without re-routing unmigrated slots.
    ranges: Vec<Option<(u16, u16)>>,
}

/// Shared cluster view: the routing table (static from --pairs, or pushed
/// by the control plane), the moved-slot override cache, and the tenant
/// table (static from --tenants, or pushed — filtered to THIS proxy's
/// assigned tenants, the sub-group boundary).
/// One cluster's routing state: the level-1 table (pairs/masters/ranges)
/// plus its moved-slot override cache. Today every proxy holds exactly ONE
/// of these; a federated tenant's dedicated proxy group (ADR-0007) will
/// hold one per member cluster, selected per-request by the level-0 map.
struct ClusterView {
    routing: RwLock<Routing>,
    /// (namespace, slot) -> owner address, learned from -MOVED redirects.
    /// Keyed per namespace because migrations move one tenant's slot rows:
    /// tenant A's redirect must not reroute tenant B. Since Option B this
    /// is only the BRIDGE between a cutover's node flip and the CP's
    /// exception commit — entries are pruned as the pushed truth arrives.
    moved: RwLock<HashMap<(Vec<u8>, u16), String>>,
    /// (namespace, slot) -> pair INDEX: the CP-held ownership truth
    /// (Option B), pushed in the snapshot's 6th element. Index, not
    /// address, so a routed slot follows its pair's failovers. A cold
    /// proxy routes fragmented ownership correctly from its first
    /// snapshot — zero -MOVED redirects.
    exceptions: RwLock<HashMap<(Vec<u8>, u16), usize>>,
}

struct Topology {
    /// Member-cluster views, indexed by the level-0 map's cluster index.
    /// Invariant: non-empty; index 0 is the home cluster and the fallback.
    clusters: Vec<ClusterView>,
    /// address -> when a rediscovery for it last STARTED. Collapses the herd
    /// of callers a single pooled-connection death produces into one re-probe
    /// (see `rediscover_for`).
    /// Per-address single-flight + quiet-period state. Was
    /// `HashMap<String, Instant>`, a leading-edge debounce that bounded probe
    /// STARTS and not probes IN FLIGHT (BUG-0052).
    rediscover_gate: Mutex<HashMap<String, ProbeState>>,
    /// Level-0: slot range -> cluster index (ADR-0007). A non-federated
    /// proxy holds the single-interval default (everything -> cluster 0),
    /// so today this resolves to 0 unconditionally.
    level0: RwLock<flint_slot::SlotIntervals>,
    /// token -> (namespace, replica_reads opt-in, local_cache opt-in).
    /// replica_reads (ADR-0005 D7) lets this tenant's READS fan across the
    /// owning pair's replicas; local_cache (ADR-0005 D6) lets this proxy
    /// answer the tenant's GETs from its short-TTL local cache.
    tenants: RwLock<HashMap<String, TenantGrant>>,
    /// Round-robin cursor for replica selection (D7).
    replica_rr: AtomicUsize,
    /// token -> successful-AUTH count. During a dual-version rotation the
    /// operator watches the PREVIOUS token's count go flat before dropping
    /// it (CPDROPPREV) — the per-version usage metric.
    auth_counts: RwLock<HashMap<String, u64>>,
    /// Fleet-level ops counters (PROXYSTATS -> the exporter). Relaxed
    /// atomics: monotonic telemetry, not coordination.
    stat_conns_total: std::sync::atomic::AtomicU64,
    stat_shed_total: std::sync::atomic::AtomicU64,
    /// -MOVED redirects LEARNED since start. With Option B this should sit
    /// at ~zero in steady state (the CP push carries ownership truth); a
    /// climbing value means proxies are discovering topology the hard way.
    stat_moved_learned: std::sync::atomic::AtomicU64,
    stat_auth_ok_total: std::sync::atomic::AtomicU64,
    stat_auth_fail_total: std::sync::atomic::AtomicU64,
    /// Operator-surface calls REFUSED for want of the admin token.
    ///
    /// ops OPS-0163 gated this surface on a port open to `0.0.0.0/0`, and a
    /// refusal moved nothing: `stat_auth_fail_total` counts TENANT auth and
    /// stayed at zero across a real refusal, and nothing was logged. So there
    /// was no way to tell whether anyone reached the surface during the
    /// exposure window, and no way to tell if anyone is probing it now —
    /// verifying the gate itself required a hand-run probe, because no
    /// observable moved.
    ///
    /// SEPARATE from auth_fail on purpose. A tenant failing AUTH is a
    /// credential problem for one tenant; an operator command refused pre-auth is
    /// somebody reaching for the fleet's control surface. Summing them would
    /// bury the second in the first, which on a public port is the one you
    /// want to see.
    stat_admin_denied_total: std::sync::atomic::AtomicU64,
    /// When the last admin-refusal line was logged, and how many refusals
    /// have been suppressed since. Throttled because this surface faces the
    /// internet: one line per refusal is a log-flood primitive handed to
    /// anyone who can open a socket. The COUNTER is the observable; the line
    /// is forensics, and it carries the suppressed count so a throttled log
    /// never reads as a quiet one.
    /// `None` until the first refusal is logged, so THE FIRST ONE ALWAYS
    /// PRINTS. Seeding this with `Instant::now()` at startup would have
    /// swallowed every refusal in the proxy's first minute — which is the
    /// minute after a roll, and the first probe is the one worth seeing.
    /// (`Instant` has no portable "60 seconds ago", so the state is the
    /// absence of a stamp rather than a backdated one.)
    admin_denied_log: std::sync::Mutex<(Option<std::time::Instant>, u64)>,
    stat_commands_total: std::sync::atomic::AtomicU64,
    /// Read/write traffic split (shared classifier, ADR-0005 D1/D5): the
    /// per-plane view Grafana and hot-key analysis start from.
    stat_commands_read_total: std::sync::atomic::AtomicU64,
    stat_commands_write_total: std::sync::atomic::AtomicU64,
    /// Live client connections (the admission-control counter).
    stat_active: AtomicUsize,
    /// Hot-key sketch (D5, observability only).
    hotkeys: HotKeySketch,
    /// Per-tenant latency histograms (M4 client-metrics substitute):
    /// tenant-perceived latency measured one hop from the client.
    latency: latency::LatencyHistograms,
    /// Per-tenant error counts by kind. PROXYSTATS' flat counters answer
    /// "are there errors" and never "whose, and which" — the only two
    /// questions an incident actually poses.
    errors: errors::ErrorCounts,
    /// M5 quota state by NAMESPACE (rate share + over-quota verdict),
    /// rebuilt on every snapshot so a mid-connection verdict flip applies
    /// without re-auth. Buckets carry the running token count.
    quota: RwLock<HashMap<Vec<u8>, (u64, bool)>>,
    /// Placed tenants by NAMESPACE (ADR-0053): the pair each lives on,
    /// whole. Rebuilt on every snapshot, as `quota` is; `route` consults it.
    placed: RwLock<HashMap<Vec<u8>, usize>>,
    buckets: std::sync::Mutex<BucketMap>,
    /// Quota shed counters (PROXYSTATS -> exporter/billing).
    stat_quota_throttled_total: std::sync::atomic::AtomicU64,
    stat_quota_write_shed_total: std::sync::atomic::AtomicU64,
    /// Proxy-local read cache (D6): short-TTL, bounded bytes, per-tenant
    /// opt-in. Runtime-configured via PROXYCACHE.
    cache: cache::ProxyCache,
    /// True only for a standalone proxy with no tenants configured: no
    /// auth, default namespace. A control-plane-fed proxy is never open —
    /// before its first snapshot it simply has no tenants yet.
    open_mode: bool,
    /// Whether this proxy has the tenants and admin digest it serves with
    /// (BUG-0211): from the start for a proxy configured statically, and
    /// from the first applied snapshot for one fed by a control plane. Until
    /// then every command but QUIT answers `-LOADING`, which clients retry,
    /// where an AUTH used to fall through to `WRONGPASS` for a valid token.
    ready: std::sync::atomic::AtomicBool,
    /// Client-side mutual-TLS for dialing backends (the internal hop),
    /// hot-reloading its leaf (ADR-0006 D4) — each dial snapshots the
    /// current config. `None` = plaintext backends (default). Set by
    /// `--internal-*`; the same triple the servers use, in the client role.
    backend_tls: Option<Arc<flint_tls::ReloadableClientConfig>>,
    /// Read budget for the O(keys) admin class (`--fanout-timeout-ms`); see
    /// FANOUT_TIMEOUT_DEFAULT and Backends::call_slow.
    fanout_timeout: Duration,
    /// This proxy's own mesh leaf cert path (--internal-cert), for the
    /// cert-expiry gauge in PROXYSTATS. None => plaintext mesh.
    cert_path: Option<String>,
    /// Admin-token DIGESTS (ADR-0006 D1/D4): current + optionally previous
    /// during a rotation window. Non-empty => the operator surface
    /// (PROXYSTATS, all-tenant hot-key/latency, PROXYAUTHCOUNT, mutating
    /// PROXYCACHE) requires AUTH `<admin-token>`. Set from a static
    /// --admin-token (hashed at parse) OR pushed by the CP snapshot, so it
    /// rotates without a proxy restart. Empty => open surface (dev).
    admin_digests: RwLock<Vec<String>>,
    /// Last promotion hint applied (`"<addr>|<gen>"`). Compared for
    /// INEQUALITY — see apply_promote_hint.
    last_promote_hint: RwLock<String>,
    /// Single-use channel tokens (ADR-0010 D2): token -> grant. Populated by
    /// `PROXYCHANMINT` (step 3 will mint internally when admitting a family
    /// command) and consumed by `PROXYCHAN`. Swept of dead entries on each
    /// mint so it cannot grow without bound.
    channel_tokens: std::sync::Mutex<HashMap<String, ChannelGrant>>,
    /// Family route table (ADR-0010 D1): command prefix, uppercased (e.g.
    /// `VEC.`) -> co-processor endpoint addresses. Fed by `--families` or
    /// CPSNAPSHOT element 7. Global today; D1's "per-cluster" table is the
    /// ADR-0007 federation shape. A command that matches a prefix here — and
    /// is NOT a known read or write — takes the family path instead of routing
    /// to a backend; anything unregistered routes exactly as before.
    families: RwLock<Vec<(Vec<u8>, Vec<String>)>>,
    /// Each namespace's FT index prefixes this proxy has been told of by a
    /// node's `-INDEXED` (ADR-0060 amendment 2), and when: a write under one
    /// goes straight to the `FT.` co-processor until [`INDEXED_TTL`] after.
    /// Correctness never waits on it, since the node refuses what it misses.
    indexed: RwLock<Learned>,
    /// Co-processor connection pool (ADR-0010 D6): endpoint -> idle connections.
    /// Proxy-GLOBAL and shared across clients — a co-processor connection carries
    /// no per-tenant state (the namespace rides the channel token, not the
    /// socket), so unlike the per-client tenant `Backends` this one pool serves
    /// everyone. Synchronous: one family command per connection, checked out
    /// then returned. Dials via `backend_tls` (mutual TLS to the co-processor's
    /// serverAuth leaf in prod, plaintext when unset). Unbounded here; step 4
    /// (D3) adds the size cap and the shed order.
    coproc_pool: std::sync::Mutex<CoprocPool>,
    /// This proxy's ADVERTISED edge address (`--edge-advertise`), handed to a
    /// co-processor as the `PROXYCHAN` callback (D6) — not derived from the
    /// accept socket, since the inbound peer address is not a reachable edge.
    /// `None` => the forward has no callback to hand out and answers
    /// `-COPROCUNAVAIL`.
    edge_advertise: Option<String>,
    /// In-flight family commands (ADR-0010 D3): incremented while a family
    /// command holds a co-processor connection. Family admission is shed once
    /// this reaches `coproc_max_inflight` — family commands shed FIRST under
    /// pressure, and the data path is never bounded by it.
    coproc_inflight: std::sync::atomic::AtomicUsize,
    /// Cap on concurrent family commands (`--family-max-inflight`). Bounds the
    /// aggregate channel I/O — inflight x per-command budget — so it cannot
    /// exhaust the data path's backend capacity (D3).
    coproc_max_inflight: usize,
    /// Per-family-command channel budget and deadline (`--family-budget`,
    /// `--family-deadline-ms`), fixed into the token at mint time (D3).
    family_budget: u64,
    family_deadline: Duration,
}

/// Each namespace's learned FT index prefixes, and when each was learned.
type Learned = HashMap<Vec<u8>, Vec<(Vec<u8>, Instant)>>;

/// How long a prefix a node answered `-INDEXED` for is sent straight to the
/// `FT.` co-processor before a write under it is tried on its pair again
/// (ADR-0060 amendment 2). A dropped index's prefix stops costing the extra
/// hop after this, and a live one is learned again at its next write.
const INDEXED_TTL: Duration = Duration::from_secs(600);

/// The prefix a node's `-INDEXED <hex> ...` names.
fn indexed_prefix(e: &str) -> Option<Vec<u8>> {
    let hex = e.strip_prefix("INDEXED ")?.split(' ').next()?;
    if hex.len() % 2 != 0 {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

impl Topology {
    /// Remember that `ns` has an FT index over `prefix`.
    fn learn_indexed(&self, ns: &[u8], prefix: Vec<u8>) {
        let Ok(mut m) = self.indexed.write() else {
            return;
        };
        let now = Instant::now();
        let ps = m.entry(ns.to_vec()).or_default();
        ps.retain(|(p, at)| *p != prefix && now.duration_since(*at) < INDEXED_TTL);
        ps.push((prefix, now));
    }

    /// Whether `args`, a write, writes a key under a prefix `ns` is known to
    /// have an FT index over.
    fn indexed_covers(&self, ns: &[u8], args: &[Vec<u8>]) -> bool {
        let Ok(m) = self.indexed.read() else {
            return false;
        };
        let Some(ps) = m.get(ns) else {
            return false;
        };
        let now = Instant::now();
        let under = |k: &[u8]| {
            ps.iter()
                .any(|(p, at)| now.duration_since(*at) < INDEXED_TTL && k.starts_with(p))
        };
        match flint_commands::written_keys(args) {
            Some(flint_commands::Written::Keys(ks)) => ks.iter().any(|k| under(k)),
            _ => false,
        }
    }

    /// True if `name` matches a registered family prefix (ADR-0010 D1).
    /// Case-insensitive on the name, since the wire is. Callers gate this
    /// behind "not a known read/write" so the resolution order holds:
    /// known write → known read → registered family → unknown.
    fn family_registered(&self, name: &[u8]) -> bool {
        let upper = name.to_ascii_uppercase();
        self.families
            .read()
            .map(|f| f.iter().any(|(p, _)| upper.starts_with(p.as_slice())))
            .unwrap_or(false)
    }

    /// Replace the family route table from CPSNAPSHOT element 7. Only called
    /// when the element is PRESENT — an older CP that omits it leaves the
    /// table (static `--families`, or a prior snapshot) untouched.
    fn apply_families(&self, s: &str) {
        if let Ok(mut f) = self.families.write() {
            *f = parse_families(s);
        }
    }

    /// The co-processor endpoints registered for the family `name` matches, or
    /// empty if none (ADR-0010 D1).
    fn family_endpoints(&self, name: &[u8]) -> Vec<String> {
        let upper = name.to_ascii_uppercase();
        self.families
            .read()
            .ok()
            .and_then(|f| {
                f.iter()
                    .find(|(p, _)| upper.starts_with(p.as_slice()))
                    .map(|(_, addrs)| addrs.clone())
            })
            .unwrap_or_default()
    }

    /// Mint a single-use channel token for (ns, budget, deadline) and record
    /// it (ADR-0010 D2). Shared by `PROXYCHANMINT` and the family forward.
    /// Sweeps dead entries first so the table cannot grow without bound.
    fn mint_channel_token(&self, ns: &[u8], budget: u64, deadline: Instant) -> Option<String> {
        let token = flint_tls::mint_token();
        let mut tokens = self.channel_tokens.lock().ok()?;
        let now = Instant::now();
        tokens.retain(|_, g| !g.used && g.deadline > now);
        tokens.insert(
            token.clone(),
            ChannelGrant {
                ns: ns.to_vec(),
                budget,
                deadline,
                used: false,
            },
        );
        Some(token)
    }

    /// Reserve a family-command in-flight slot (ADR-0010 D3), returning a guard
    /// that releases it on drop, or `None` if the cap is reached — in which case
    /// the family command is shed. Family admission is bounded FIRST under
    /// pressure; the data path is never bounded by this.
    fn try_reserve_family(&self) -> Option<InflightGuard<'_>> {
        self.coproc_inflight
            .fetch_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |n| (n < self.coproc_max_inflight).then_some(n + 1),
            )
            .ok()
            .map(|_| InflightGuard(&self.coproc_inflight))
    }

    /// Send one `FLINTFAM` frame to the first reachable co-processor endpoint
    /// and return its reply (ADR-0010 D6). Synchronous and pooled: check out an
    /// idle connection or dial a new one, exchange, return it on success / drop
    /// it on failure. The pool lock is held ONLY across checkout and return,
    /// never across the blocking exchange — D3's "no lock the data path needs
    /// is held across a co-processor call". `deadline` bounds the I/O.
    fn coproc_call(
        &self,
        endpoints: &[String],
        frame: &[u8],
        deadline: Duration,
    ) -> Result<Value, ()> {
        for addr in endpoints {
            // Try a pooled connection first, then a fresh dial. A pooled
            // connection can be stale — the co-processor idled it out — without
            // the endpoint being down, so a single pooled failure must not
            // condemn the endpoint before a fresh dial is tried.
            let pooled = self
                .coproc_pool
                .lock()
                .ok()
                .and_then(|mut p| p.get_mut(addr).and_then(|v| v.pop()));
            for (from_pool, conn) in [(true, pooled), (false, None)] {
                let (mut stream, mut buf) = match conn {
                    Some(c) => c,
                    // No pooled connection: fall through to the fresh-dial pass.
                    None if from_pool => continue,
                    None => match flint_tls::connect_reloadable(addr, &self.backend_tls) {
                        Ok(s) => (s, Vec::new()),
                        Err(_) => break, // endpoint down; next endpoint
                    },
                };
                // A socket we cannot bound is a socket that can hang an
                // in-flight slot forever (a co-processor that accepts but never
                // replies). If the deadline cannot be applied, drop this
                // connection rather than proceed unbounded — the boot check
                // already rejects a zero deadline, so this is the belt to that
                // suspenders.
                if stream.set_read_timeout(Some(deadline)).is_err()
                    || stream.set_write_timeout(Some(deadline)).is_err()
                {
                    continue;
                }
                match call_raw(&mut stream, &mut buf, frame) {
                    Ok(v) => {
                        if let Ok(mut p) = self.coproc_pool.lock() {
                            p.entry(addr.clone()).or_default().push((stream, buf));
                        }
                        return Ok(v);
                    }
                    // A failed exchange may have desynchronised the reply stream:
                    // drop the connection (never return it). A pooled failure
                    // falls to the fresh dial; a fresh-dial failure ends this
                    // endpoint. Same discipline `Backends::call` follows.
                    Err(_) => continue,
                }
            }
        }
        Err(())
    }

    /// The address a command for `slot` in `ns` should go to right now.
    /// Range-based default owner (pair i serves slots [i*N/16384 ..)),
    /// overridden per (ns, slot) by the moved cache.
    fn route(&self, ns: &[u8], slot: u16) -> Option<String> {
        let view = self.cluster_for(slot);
        // Precedence: the -MOVED bridge (newest, seconds-lived) -> the
        // CP-pushed exception truth -> the pair's default range.
        if let Ok(moved) = view.moved.read()
            && let Some(addr) = moved.get(&(ns.to_vec(), slot))
        {
            return Some(addr.clone());
        }
        if let Ok(exc) = view.exceptions.read()
            && let Some(&pair) = exc.get(&(ns.to_vec(), slot))
        {
            let routing = view.routing.read().ok()?;
            match routing.masters.get(pair) {
                // Valid pair, master known: the exception routes.
                Some(Some(addr)) => return Some(addr.clone()),
                // Valid pair, master not yet discovered: fail THIS lookup so
                // the caller's rediscovery loop fills it (pre-existing
                // contract for undiscovered masters).
                Some(None) => return None,
                // Stale row referencing a pair that no longer exists:
                // DEGRADE to the default-range path below rather than
                // killing routing for this (ns, slot) outright.
                None => {}
            }
        }
        // ADR-0053: a placed tenant lives on one pair, whole. After the
        // per-slot bridge and exceptions, which are what a move of it would
        // write; before the default ranges, which would spread it. A pair
        // index this proxy does not know is a refusal, never the default:
        // the default would read and write the tenant's keys where they are
        // not.
        // The index is into the control plane's pair list, the home
        // cluster's, whichever cluster the slot's level-0 entry names.
        if let Some(pair) = self.placed_pair(ns) {
            let routing = self.clusters[0].routing.read().ok()?;
            return routing.masters.get(pair).cloned().flatten();
        }
        let routing = view.routing.read().ok()?;
        // The default owner — ONE definition shared with the CP's
        // exception-redundancy check (flint-slot::default_pair), so routing
        // and retirement can never drift.
        let pair = flint_slot::default_pair(slot, &routing.ranges, routing.pairs.len())?;
        routing.masters.get(pair)?.clone()
    }

    fn learn_moved(&self, ns: &[u8], slot: u16, addr: &str) {
        self.stat_moved_learned
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut moved) = self.cluster_for(slot).moved.write() {
            moved.insert((ns.to_vec(), slot), addr.to_string());
        }
    }

    /// The member cluster owning `slot` per the level-0 map — cluster 0
    /// (the home cluster) for every non-federated proxy and for any
    /// uncovered slot. The federation seam: multi-cluster routing changes
    /// THIS function's inputs, not its callers.
    fn cluster_for(&self, slot: u16) -> &ClusterView {
        let idx = self
            .level0
            .read()
            .ok()
            .and_then(|m| m.lookup(slot))
            .map(|i| i as usize)
            .filter(|i| *i < self.clusters.len())
            .unwrap_or(0);
        &self.clusters[idx]
    }

    /// The tenant table is keyed by token DIGEST (ADR-0006 D1): hash the
    /// presented token, then look up. A leaked table entry cannot AUTH.
    fn lookup_token(&self, token: &str) -> Option<TenantGrant> {
        let digest = flint_tls::sha256_hex(token.as_bytes());
        self.tenants.read().ok()?.get(&digest).cloned()
    }

    /// A replica of the pair that currently owns `(ns, slot)`, chosen
    /// round-robin (D7). None -> no replica known: the caller falls back to
    /// the master. Follows ownership via the master so a migrated slot reads
    /// from the new owner's replicas, not the old pair's.
    /// The pair a placed tenant lives on (ADR-0053); `None` when it is
    /// spread by slot.
    fn placed_pair(&self, ns: &[u8]) -> Option<usize> {
        self.placed.read().ok()?.get(ns).copied()
    }

    /// Every pair's master, of every cluster, once each: where the pub/sub
    /// links go (ADR-0052 D5).
    fn all_masters(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for c in &self.clusters {
            if let Ok(r) = c.routing.read() {
                for m in r.masters.iter().flatten() {
                    if !out.contains(m) {
                        out.push(m.clone());
                    }
                }
            }
        }
        out
    }

    /// Where a command naming no key goes: a placed tenant's own pair, where
    /// its transaction must bind (ADR-0053), else pair 0's master.
    fn keyless_route(&self, ns: &[u8]) -> Option<String> {
        let routing = self.clusters[0].routing.read().ok()?;
        routing
            .masters
            .get(self.placed_pair(ns).unwrap_or(0))
            .cloned()
            .flatten()
    }

    /// Does one node hold every key `ns` has? A placed tenant's pair does
    /// (ADR-0053), and so does the only pair of a one-pair fleet.
    fn keyspace_on_one_pair(&self, ns: &[u8]) -> bool {
        self.placed_pair(ns).is_some()
            || (self.clusters.len() == 1
                && self.clusters[0]
                    .routing
                    .read()
                    .is_ok_and(|r| r.pairs.len() <= 1))
    }

    fn route_replica(&self, ns: &[u8], slot: u16) -> Option<String> {
        let master = self.route(ns, slot)?;
        let routing = self.cluster_for(slot).routing.read().ok()?;
        let members = routing.pairs.iter().find(|nodes| nodes.contains(&master))?;
        let replicas: Vec<&String> = members.iter().filter(|n| **n != master).collect();
        if replicas.is_empty() {
            return None;
        }
        let idx = self.replica_rr.fetch_add(1, Ordering::Relaxed) % replicas.len();
        Some(replicas[idx].clone())
    }

    /// Per-token usage counters, keyed by DIGEST (rotation drain checks).
    fn bump_auth(&self, token: &str) {
        let digest = flint_tls::sha256_hex(token.as_bytes());
        if let Ok(mut c) = self.auth_counts.write() {
            *c.entry(digest).or_insert(0) += 1;
        }
    }

    /// Drain-check lookup: accepts the PLAINTEXT token (hashed here) or the
    /// digest directly (what digest-only callers like the rotation loop
    /// hold — plaintext is the tenant's alone).
    fn auth_count(&self, token: &str) -> u64 {
        let counts = match self.auth_counts.read() {
            Ok(c) => c,
            Err(_) => return 0,
        };
        let digest = flint_tls::sha256_hex(token.as_bytes());
        counts
            .get(&digest)
            .or_else(|| counts.get(token))
            .copied()
            .unwrap_or(0)
    }

    /// A backend at `addr` failed: forget cached state that points at it and
    /// rediscover the master of every pair that lists it. (Moved entries are
    /// kept — the new master of that pair holds the moved slots too; only
    /// the address may change, which the next -MOVED corrects.)
    /// Rediscover because a REQUEST FAILED — the reactive path, coalesced.
    ///
    /// A pooled connection's death fails EVERY in-flight command on it at once
    /// (up to the in-flight cap), and each of those callers arrives here
    /// independently. Measured on a fleet 2026-08-17: one connection death
    /// became a storm — 198 routing transitions on the pooled arm against 0 on
    /// the serial one — with the master flapping `addr -> none -> addr`
    /// hundreds of times inside milliseconds as concurrent probes raced each
    /// other's writes. Threads that saw `none` slept 100 ms, retried, and
    /// probed again. Throughput fell to 0.12x with a 10 s p99.9.
    ///
    /// Whether a pair's master moved is a per-PAIR fact, not a per-request
    /// one, so N simultaneous failures need exactly one probe.
    ///
    /// Deliberately NOT applied to `rediscover_for` itself: a control-plane
    /// promote hint is authoritative news about a topology that just changed,
    /// and suppressing it would delay real failover. Coalesce the symptom,
    /// never the signal.
    fn rediscover_after_failure(&self, addr: &str) {
        // CLAIM THE PROBE, OR RETURN (BUG-0052).
        {
            let mut gate = match self.rediscover_gate.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            match gate.get(addr) {
                // Someone is probing this address. Duration is irrelevant:
                // there is nothing a second concurrent probe can learn that
                // the first will not, and two of them race their writes.
                Some(ProbeState::InFlight) => return,
                // Probed recently enough that re-probing is noise.
                Some(ProbeState::Idle(done)) if done.elapsed() < REDISCOVER_DEBOUNCE => {
                    return;
                }
                _ => {}
            }
            gate.insert(addr.to_string(), ProbeState::InFlight);
        }

        // The claim MUST be released on every exit path, or one panicking or
        // early-returning probe wedges this address forever — a failure worse
        // than the flap being fixed, because it is permanent and silent. A
        // guard, so the compiler owns that rather than a reviewer.
        struct Release<'a>(&'a Mutex<HashMap<String, ProbeState>>, &'a str);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                if let Ok(mut g) = self.0.lock() {
                    g.insert(self.1.to_string(), ProbeState::Idle(Instant::now()));
                }
            }
        }
        let _release = Release(&self.rediscover_gate, addr);

        self.rediscover_for(addr);
    }

    /// True when routing STILL names `addr` as a master — the re-probe found
    /// nothing new, so an immediate retry would hit the same refusal.
    ///
    /// This is the discriminator the two `-READONLY` handlers were missing.
    /// One slept 50ms unconditionally and one never slept, so the cost of a
    /// controlled failover depended on which of them serviced the write
    /// (BUG-0055). Backing off is right when there is nothing else to try and
    /// wrong when rediscovery has already found the new master, and that is a
    /// question about the routing table rather than about which call path we
    /// are on.
    fn still_master(&self, addr: &str) -> bool {
        self.clusters.iter().any(|view| {
            view.routing
                .read()
                .map(|r| r.masters.iter().flatten().any(|m| m == addr))
                .unwrap_or(false)
        })
    }

    fn rediscover_for(&self, addr: &str) {
        // A dead address could belong to any member cluster: walk them all
        // (one, today).
        for view in &self.clusters {
            let pairs: Vec<(usize, Vec<String>)> = match view.routing.read() {
                Ok(r) => r
                    .pairs
                    .iter()
                    .enumerate()
                    .filter(|(i, nodes)| {
                        nodes.iter().any(|n| n == addr)
                            || r.masters
                                .get(*i)
                                .and_then(|m| m.as_ref())
                                .is_some_and(|m| m == addr)
                    })
                    .map(|(i, nodes)| (i, nodes.clone()))
                    .collect(),
                Err(_) => continue,
            };
            for (i, nodes) in pairs {
                let found = discover_master(&nodes, &self.backend_tls);
                let mut was: Option<String> = None;
                if let Ok(mut routing) = view.routing.write()
                    && let Some(slot) = routing.masters.get_mut(i)
                {
                    was = slot.clone();
                    *slot = found.clone();
                }
                // Say when routing actually MOVED, and to what.
                //
                // Soak run 26 spent a 43850ms client-visible outage after a
                // promotion that finished in 597ms, and the proxy log had
                // NOTHING to say about it: no line here, none in
                // apply_promote_hint, so "did the edge ever learn about the
                // new master, and when" was unanswerable from the evidence
                // bundle. Three separate hypotheses were raised and killed by
                // code reading because no log could arbitrate them. One line
                // per actual change is cheap — re-probes are frequent, but
                // re-probes that CHANGE the master are exactly as rare as
                // promotions (#187).
                if was != found {
                    elog!(
                        "[{}] pair {i} master {} -> {} (re-probe triggered by {addr})",
                        log_ms(),
                        was.as_deref().unwrap_or("none"),
                        found.as_deref().unwrap_or("none")
                    );
                }
                // Moved entries pointing at the dead address migrate to the
                // pair's new master (slot data survives failover via the
                // pair's replica).
                if let Some(new_master) = found
                    && new_master != addr
                    && let Ok(mut moved) = view.moved.write()
                {
                    for v in moved.values_mut() {
                        if v == addr {
                            *v = new_master.clone();
                        }
                    }
                }
            }
        }
    }

    /// Act on the controller's promotion hint: if it DIFFERS from the last
    /// one seen, re-probe the named node's pair right now.
    ///
    /// Differs, not "is greater". The hint is not persisted across a CP
    /// restart, so a generation can legitimately go backwards; ordering
    /// would then ignore every later hint forever, and the symptom would be
    /// an intermittently slow failover that looks like a network problem.
    /// Re-probing is idempotent and costs one round trip per pair member, so
    /// erring toward an extra probe is the cheap direction.
    ///
    /// The address is a POINTER TO WHAT TO PROBE, never a routing decision:
    /// `rediscover_for` asks the pair who claims to be master and believes
    /// the epoch-fenced answer. A stale, duplicated, or outright wrong hint
    /// therefore cannot misroute a write — the worst case is a wasted probe.
    fn apply_promote_hint(&self, hint: &str) {
        if hint.is_empty() {
            return;
        }
        match self.last_promote_hint.write() {
            Ok(mut last) if *last != hint => *last = hint.to_string(),
            // Unchanged (a re-push of the same view, or a reconnect replay):
            // nothing to do. Poisoned lock: leave the reactive path to it.
            _ => return,
        }
        let Some((addr, _gen)) = hint.split_once('|') else {
            return;
        };
        // The arrival of the hint is itself evidence, separate from whether
        // the re-probe then moves anything. On soak run 26 the proxy log had
        // zero lines mentioning a promotion across a 25-minute run containing
        // several, which left "the hint never arrived" and "the hint arrived
        // and did nothing" indistinguishable — two very different bugs (#187).
        elog!(
            "[{}] promotion hint {hint}: re-probing the pair holding {addr}",
            log_ms()
        );
        self.rediscover_for(addr);
    }

    /// Apply a control-plane snapshot: replace the tenant table, and — only
    /// if the pair list actually changed — rebuild the routing table
    /// (discovering masters), preserving failover-chased masters otherwise.
    fn apply_snapshot(
        &self,
        pairs_spec: &str,
        tenants_spec: &str,
        admin_spec: &str,
        exc_spec: &str,
    ) {
        // "curdigest,prevdigest" (either "-"): the operator-surface gate,
        // pushed so admin-token rotation needs no proxy restart. An EMPTY
        // spec (pre-D4 CP) leaves any static --admin-token digest in place.
        if !admin_spec.is_empty() {
            let digests: Vec<String> = admin_spec
                .split(',')
                .filter(|d| !d.is_empty() && *d != "-")
                .map(String::from)
                .collect();
            if let Ok(mut a) = self.admin_digests.write() {
                *a = digests;
            }
        }
        // Pair entry: "a,b" (unranged) or "a,b|start-end" (range-owned).
        let mut new_pairs: Vec<Vec<String>> = Vec::new();
        let mut new_ranges: Vec<Option<(u16, u16)>> = Vec::new();
        if !pairs_spec.is_empty() {
            for entry in pairs_spec.split(';') {
                let (nodes, range) = match entry.split_once('|') {
                    Some((n, r)) => {
                        let parsed = r.split_once('-').and_then(|(a, b)| {
                            Some((a.parse::<u16>().ok()?, b.parse::<u16>().ok()?))
                        });
                        (n, parsed)
                    }
                    None => (entry, None),
                };
                new_pairs.push(nodes.split(',').map(String::from).collect());
                new_ranges.push(range);
            }
        }
        // Snapshot pushes feed the HOME cluster's view (index 0). A
        // federated proxy group (ADR-0007) will run one watch loop per
        // member CP, each targeting its own view.
        let view = &self.clusters[0];
        let rebuild = match view.routing.read() {
            Ok(r) => r.pairs != new_pairs || r.ranges != new_ranges,
            Err(_) => return,
        };
        if rebuild {
            let masters: Vec<Option<String>> = new_pairs
                .iter()
                .map(|n| discover_master(n, &self.backend_tls))
                .collect();
            if let Ok(mut routing) = view.routing.write() {
                routing.pairs = new_pairs;
                routing.masters = masters;
                routing.ranges = new_ranges;
            }
        }
        // Option B: install the pushed ownership truth, then retire any
        // -MOVED bridge entries it supersedes — the CP is authoritative
        // from this instant.
        let mut new_exc: HashMap<(Vec<u8>, u16), usize> = HashMap::new();
        for e in exc_spec.split(';').filter(|e| !e.is_empty()) {
            // ns may contain ':': parse from the right. The middle field is
            // a single slot or a consolidated run "lo-hi".
            let mut it = e.rsplitn(3, ':');
            let (Some(pair), Some(mid), Some(ns)) = (it.next(), it.next(), it.next()) else {
                continue;
            };
            let Ok(pair) = pair.parse::<usize>() else {
                continue;
            };
            let (lo, hi) = match mid.split_once('-') {
                Some((a, b)) => match (a.parse::<u16>(), b.parse::<u16>()) {
                    (Ok(a), Ok(b)) if a <= b => (a, b),
                    _ => continue,
                },
                None => match mid.parse::<u16>() {
                    Ok(s) => (s, s),
                    Err(_) => continue,
                },
            };
            for slot in lo..=hi {
                new_exc.insert((ns.as_bytes().to_vec(), slot), pair);
            }
        }
        if let Ok(mut exc) = view.exceptions.write() {
            *exc = new_exc.clone();
        }
        // Retire only bridge entries the truth AGREES with (addr == the
        // exception pair's current master). A DISAGREEING bridge is newer
        // information — a re-migration in flight that the CP has not
        // committed yet — and pruning it would cost one fresh -MOVED per
        // push until the commit lands.
        if let (Ok(mut moved), Ok(routing)) = (view.moved.write(), view.routing.read()) {
            moved.retain(|k, addr| match new_exc.get(k) {
                Some(&pair) => {
                    routing.masters.get(pair).and_then(|m| m.as_deref()) != Some(addr.as_str())
                }
                None => true,
            });
        }
        let new_tenants: HashMap<String, TenantGrant> = tenants_spec
            .split(',')
            .filter_map(|pair| {
                let (token, ns_and_flags) = pair.split_once('=')?;
                // "ns" or "ns#<flags>[@<rate>]": 'r' = replica reads (D7),
                // 'c' = near-cache (D6), 'q' = over storage quota (M5);
                // rate = this proxy's ops/s share. Producer: CP tenant.rs.
                let (ns, flags, rate) = match ns_and_flags.split_once('#') {
                    Some((ns, rest)) => match rest.split_once('@') {
                        Some((flags, rate)) => (ns, flags, rate.parse().unwrap_or(0)),
                        None => (ns, rest, 0),
                    },
                    None => (ns_and_flags, "", 0),
                };
                Some((
                    token.to_string(),
                    TenantGrant {
                        ns: ns.as_bytes().to_vec(),
                        replica_reads: flags.contains('r'),
                        local_cache: flags.contains('c'),
                        over_quota: flags.contains('q'),
                        federated: flags.contains('f'),
                        async_writes: flags.contains('a'),
                        rate,
                        pair: placed_pair(flags),
                    },
                ))
            })
            .collect();
        let keep: std::collections::HashSet<Vec<u8>> =
            new_tenants.values().map(|g| g.ns.clone()).collect();
        // Namespace-keyed quota view: enforcement consults THIS on every
        // command, so a pushed verdict/rate change applies immediately to
        // live connections (no re-auth).
        if let Ok(mut quota) = self.quota.write() {
            *quota = new_tenants
                .values()
                .map(|g| (g.ns.clone(), (g.rate, g.over_quota)))
                .collect();
        }
        if let Ok(mut placed) = self.placed.write() {
            *placed = new_tenants
                .values()
                .filter_map(|g| g.pair.map(|p| (g.ns.clone(), p)))
                .collect();
        }
        if let Ok(mut tenants) = self.tenants.write() {
            *tenants = new_tenants;
        }
        // A removed tenant's latency lanes, error counts and bucket must
        // not live forever.
        self.latency.retain(&keep);
        self.errors.retain(&keep);
        if let Ok(mut buckets) = self.buckets.lock() {
            buckets.retain(|ns, _| keep.contains(ns));
        }
    }

    /// M5 quota gate for one data command. Order: the storage verdict (a
    /// write against a full tenant is shed with -QUOTA no matter the rate),
    /// then the ops/s token bucket (burst = one second of rate). Returns
    /// the error reply to send, or None to proceed. Tenants with no quota
    /// row (or the static/open modes) pay one read-lock lookup and pass.
    ///
    /// `rate_exempt` skips ONLY the ops/s bucket, not the storage verdict.
    /// A co-processor channel's writes are rate-exempt (ADR-0010 D1: the family
    /// command paid the ops/s charge once at admission, so re-charging each
    /// channel write would make one `VEC.SET` cost an implementation-defined
    /// number of tokens) — but they still GROW storage, so a channel that
    /// writes to an over-quota tenant must be shed just like a direct write, or
    /// the per-tenant storage cap is unenforceable on the co-processor path.
    fn quota_gate(
        &self,
        ns: &[u8],
        name: &[u8],
        is_write: bool,
        rate_exempt: bool,
    ) -> Option<Value> {
        let (rate, over) = *self.quota.read().ok()?.get(ns)?;
        // Space-REDUCING writes stay allowed over-quota — the self-clear
        // path is the tenant deleting data, which must never be blocked by
        // the very state it cures. Shared with the server's disk gate. This
        // verdict applies to a channel's writes too (see `rate_exempt`).
        if over
            && is_write
            && !flint_commands::reduces_space(name)
            && !flint_commands::never_grows(name)
        {
            self.stat_quota_write_shed_total
                .fetch_add(1, Ordering::Relaxed);
            return Some(Value::Error(
                "QUOTA storage quota exceeded; writes rejected until usage drops (reads still served)"
                    .into(),
            ));
        }
        if rate_exempt || rate == 0 {
            return None;
        }
        let mut buckets = self.buckets.lock().ok()?;
        let now = Instant::now();
        let (tokens, last) = buckets.entry(ns.to_vec()).or_insert((rate as f64, now));
        *tokens = (*tokens + last.elapsed().as_secs_f64() * rate as f64).min(rate as f64);
        *last = now;
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            None
        } else {
            self.stat_quota_throttled_total
                .fetch_add(1, Ordering::Relaxed);
            Some(Value::Error(
                "THROTTLED ops/s quota exceeded, retry with backoff".into(),
            ))
        }
    }
}

/// Read exactly ONE reply off a backend connection, topping up `buf` from the
/// socket until a frame completes.
///
/// Split out of `call_raw` so the dispatcher pool (ADR-0020) can read N replies
/// in a row from one connection without a second implementation of the decode
/// loop. Leaves any bytes beyond this reply in `buf` — which is what makes
/// reading N in order work at all.
pub(crate) fn read_reply(
    stream: &mut flint_tls::Stream,
    buf: &mut Vec<u8>,
) -> std::io::Result<Value> {
    let mut chunk = [0u8; 64 * 1024];
    loop {
        match decode(buf) {
            Ok(Decoded::Complete(v, used)) => {
                buf.drain(..used);
                return Ok(v);
            }
            Ok(Decoded::NeedMore) => {
                let n = stream.read(&mut chunk)?;
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "backend closed",
                    ));
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            Err(e) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{e:?}"),
                ));
            }
        }
    }
}

/// One RESP request/response exchange on a raw connection.
fn call_raw(
    stream: &mut flint_tls::Stream,
    buf: &mut Vec<u8>,
    frame: &[u8],
) -> std::io::Result<Value> {
    stream.write_all(frame)?;
    read_reply(stream, buf)
}

/// Probe a pair's nodes for the current master (FLINTINFO role) — the same
/// discovery rule the controller uses.
fn discover_master(
    nodes: &[String],
    tls: &Option<Arc<flint_tls::ReloadableClientConfig>>,
) -> Option<String> {
    for addr in nodes {
        // BUG-0123: the DIAL gets the same budget as the reply below it.
        //
        // This used to be `connect_reloadable`, which falls through to
        // flint-tls's CONNECT_BACKSTOP — 3s, a ceiling on a blackholed peer
        // rather than a latency budget. That made one node's worst case
        // 3800ms against a stated 800ms, and this walks every member of the
        // pair, on the client request path (`refresh_pair_master`, reached
        // from the Err arm of a backend call — i.e. during a failover).
        //
        // Bounding the dial at the same 800ms restores the figure BUG-0052
        // already documented for a two-member pair: 1600ms. A refused dial
        // still costs microseconds; this only bounds the case where the SYN
        // goes unanswered, which is the one nothing here could distinguish.
        let Ok(mut stream) = flint_tls::connect_reloadable_within(addr, tls, DISCOVER_BUDGET)
        else {
            continue;
        };
        let _ = stream.set_read_timeout(Some(DISCOVER_BUDGET));
        let mut out = Vec::new();
        encode(
            &Value::Array(Some(vec![Value::Bulk(Some(b"FLINTINFO".to_vec()))])),
            &mut out,
        );
        let mut buf = Vec::new();
        if let Ok(Value::Bulk(Some(raw))) = call_raw(&mut stream, &mut buf, &out)
            && String::from_utf8_lossy(&raw)
                .split(['\r', '\n'])
                .any(|l| l == "role:master")
        {
            return Some(addr.clone());
        }
    }
    None
}

/// Per-client-thread cache of backend connections.
/// This client's view of the backend hop.
///
/// Ordinary keyed traffic goes through the WORKER's connection registry
/// (`apool`), shared with the other clients this worker owns and with nobody
/// else. What lives here is only what genuinely needs a connection to itself:
///
///   - TRANSACTIONS. A node keeps MULTI's queue and WATCH's watches per
///     CONNECTION, so a queued command landing on a shared connection would
///     EXECUTE instead of queueing, and the client would see QUEUED followed
///     by a partial apply. This is the case the old per-client design was
///     defending, and it is still right — it just does not need every GET to
///     pay for it.
///   - The O(keys) admin class (`call_slow`), whose minute-long budget would
///     head-of-line block every ordinary read sharing its connection.
struct Backends {
    /// Connections belonging to THIS client alone, never in the registry.
    private: HashMap<String, Rc<apool::AsyncConn>>,
    /// Tenant namespace every connection here is pinned to (FLINTNS
    /// handshake at open). One client = one tenant, so raw frames forward
    /// without per-command rewriting.
    ns: Vec<u8>,
    /// Client-side mutual-TLS for the backend hop (`None` = plaintext),
    /// snapshotted from the reloadable handle at each dial.
    tls: Option<Arc<flint_tls::ReloadableClientConfig>>,
    /// Async write-queue opt-in (D4): pin backend conns with the 'a'
    /// handshake flag so the node routes batchable writes via its queue.
    async_writes: bool,
    /// Read budget for the O(keys) admin class only (see call_slow).
    fanout_timeout: Duration,
    /// A placed tenant's connections (ADR-0053): each tells its seat, with
    /// `FLINTWHOLE`, that this namespace lives wholly on that seat's pair,
    /// so its transactions and scripts may span slots there. Every
    /// connection of a placed tenant carries it: routing sends such a
    /// tenant's keyed and keyless commands only to its own pair, so a
    /// transaction or script of it never reaches another.
    whole: bool,
    /// A co-processor channel's connections (BUG-0265): each tells its seat,
    /// with `FLINTCHANNEL`, so the seat lets it write the co-processor's
    /// reserved rows. A tenant's own connections never carry it.
    channel: bool,
}

/// A CLIENT'S PRIVATE CONNECTIONS END WITH THE CLIENT (BUG-0199).
///
/// `private` holds connections no registry knows about -- a transaction's,
/// and the O(keys) admin class's (`DBSIZE`, `FLUSHALL`, `SCAN`'s per-master
/// step). `AsyncConn` is explicit that a connection must be `shutdown()`,
/// never merely dropped: its reader task owns the read half and stays parked
/// on the socket forever, so a dropped handle leaves the socket open on the
/// node and `LIVE_CONNS` (exported as `pool_lanes`) counted. Every other
/// path that discards a private connection already calls `shutdown()`
/// (`drop_conn`, a failed `private_call`); the end of the session did not,
/// because it was the only one with no line of code -- the struct just went
/// out of scope.
///
/// Measured on the playground: `flintctl verify` (verify-watch, every five
/// minutes) runs `DBSIZE` and `SCAN` through the proxy and disconnects, and
/// each run left two sockets ESTABLISHED on the master. `pool_lanes` climbed
/// 414 -> 3484 between two restarts. At the node's `--max-conns` (2048) the
/// master accepts and drops every NEW connection while the pooled ones keep
/// serving, so the controller's probe reads "Connection reset by peer" and
/// promotes the replica of a master that is serving. That is the 2026-09-27
/// failover.
impl Drop for Backends {
    fn drop(&mut self) {
        for (_, c) in self.private.drain() {
            c.shutdown();
        }
    }
}

impl Backends {
    fn new(
        ns: Vec<u8>,
        tls: Option<Arc<flint_tls::ReloadableClientConfig>>,
        async_writes: bool,
        fanout_timeout: Duration,
    ) -> Self {
        Self {
            private: HashMap::new(),
            ns,
            tls,
            async_writes,
            fanout_timeout,
            whole: false,
            channel: false,
        }
    }

    /// Mark these connections as a placed tenant's (ADR-0053).
    fn placed(mut self, whole: bool) -> Self {
        self.whole = whole;
        self
    }

    /// Mark these connections as a co-processor channel's (BUG-0265).
    fn channel(mut self, channel: bool) -> Self {
        self.channel = channel;
        self
    }

    /// A connection is only reusable for the SAME (address, namespace,
    /// async-writes, lane) tuple: `FLINTNS` pins the first three at open, and
    /// the lane is ADR-0029's separation.
    fn key(&self, addr: &str, lane: apool::Lane) -> apool::Key {
        apool::Key {
            addr: addr.to_string(),
            ns: self.ns.clone(),
            async_writes: self.async_writes,
            whole: self.whole,
            channel: self.channel,
            lane,
        }
    }

    /// Discard connections to `addr` (stale-routing recovery: the next call
    /// dials whatever the refreshed masters map says). Both the shared one and
    /// any private one, because a demoted master is wrong for either.
    /// BOTH LANES. A demoted master is wrong for reads and for writes alike,
    /// and retiring one would leave the other serving a stale route — which is
    /// the failure this function exists to prevent, half-done.
    fn drop_conn(&mut self, addr: &str) {
        apool::retire(&self.key(addr, apool::Lane::Read));
        apool::retire(&self.key(addr, apool::Lane::Write));
        if let Some(c) = self.private.remove(addr) {
            c.shutdown();
        }
    }

    /// Await one staged reply.
    ///
    /// A timed-out request must NOT simply return. Its reply may still be in
    /// flight, and correlation is by position, so the next caller on that
    /// connection would receive it — one slow command would hand every
    /// subsequent client someone else's data. Retiring the connection is what
    /// makes the timeout safe rather than merely late.
    async fn collect(
        rx: tokio::sync::oneshot::Receiver<std::io::Result<Value>>,
        budget: Duration,
        on_timeout: impl FnOnce(),
    ) -> std::io::Result<Value> {
        match tokio::time::timeout(budget, rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(std::io::Error::other("backend connection closed")),
            Err(_) => {
                on_timeout();
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "backend did not answer within the budget",
                ))
            }
        }
    }

    /// Keyed traffic: on this worker's shared connection for `lane`.
    async fn call(
        &mut self,
        addr: &str,
        frame: &[u8],
        lane: apool::Lane,
    ) -> std::io::Result<Value> {
        let key = self.key(addr, lane);
        let conn = apool::conn_for(&key, &self.tls).await?;
        let rx = conn.stage(frame)?;
        conn.flush().await?;
        Self::collect(rx, BACKEND_TIMEOUT, || apool::retire(&key)).await
    }

    /// This worker's connection to `addr`, for staging a whole prefetch pass
    /// onto ONE connection. Picking a connection per COMMAND instead scatters
    /// a client's pipeline and destroys the batching (see ADR-0020's
    /// amendment, and the fleet run that measured batch depth 1.04).
    async fn lease(
        &mut self,
        addr: &str,
        lane: apool::Lane,
    ) -> std::io::Result<Rc<apool::AsyncConn>> {
        apool::conn_for(&self.key(addr, lane), &self.tls).await
    }

    /// One command on a connection belonging to THIS client alone, with an
    /// explicit budget. Shared by transactions and the O(keys) admin class.
    async fn private_call(
        &mut self,
        addr: &str,
        frame: &[u8],
        budget: Duration,
    ) -> std::io::Result<Value> {
        let conn = match self.private.get(addr) {
            Some(c) if !c.is_dead() => c.clone(),
            _ => {
                // A private connection is this client's alone and is never
                // shared, so the lane cannot matter for queueing. Write is
                // named rather than defaulted because a transaction may
                // write, and a reader of this key should not have to work out
                // which arbitrary value was chosen.
                let c = apool::dial_private(&self.key(addr, apool::Lane::Write), &self.tls).await?;
                self.private.insert(addr.to_string(), c.clone());
                c
            }
        };
        let rx = conn.stage(frame)?;
        conn.flush().await?;
        let r = Self::collect(rx, budget, || conn.shutdown()).await;
        if r.is_err() {
            // A failed connection is never reused: the reply stream may be
            // desynchronised, which would corrupt the next exchange.
            if let Some(c) = self.private.remove(addr) {
                c.shutdown();
            }
        }
        r
    }

    /// Keyed traffic on a connection belonging to THIS client alone — where a
    /// shared connection would be wrong rather than merely slower.
    async fn call_private(&mut self, addr: &str, frame: &[u8]) -> std::io::Result<Value> {
        self.private_call(addr, frame, BACKEND_TIMEOUT).await
    }

    /// The O(keys) admin class — `DBSIZE`, `FLUSHALL`, `SCAN`'s per-master
    /// step. Same wire, different clock: only the command's own reply gets
    /// `fanout_timeout`, and it travels privately so a minute-long wait cannot
    /// head-of-line block anyone else's reads.
    async fn call_slow(&mut self, addr: &str, frame: &[u8]) -> std::io::Result<Value> {
        let budget = self.fanout_timeout;
        self.private_call(addr, frame, budget).await
    }
}

/// What a control-plane-fed proxy answers before its first snapshot
/// (BUG-0211).
const PROXY_LOADING: &str =
    "LOADING the proxy has not yet received its tenants from the control plane";

/// The key a command routes by (mirrors the server's command_key): `args[1]`
/// unless the command addresses no key. Multi-key commands route by their
/// FIRST key in v0 (scatter-gather is a follow-on). `DEL`, `UNLINK` and
/// `EXISTS` with several keys never reach here whole: `split_by_owner`
/// (BUG-0179). Nor does an `MGET` whose keys span slots: `split_mget`
/// (ADR-0048).
fn route_key(args: &[Vec<u8>]) -> Option<&[u8]> {
    let name = args.first()?;
    const NO_KEY: &[&[u8]] = &[
        b"PING",
        b"ECHO",
        b"DBSIZE",
        b"FLUSHALL",
        b"FLUSHDB",
        b"COMMAND",
        b"CLUSTER",
        b"INFO",
        b"SELECT",
        b"QUIT",
        b"HELLO",
        b"SCRIPT",
        b"KEYS",
        b"TIME",
        // A keyspace SCAN's argument is its cursor, not a key (BUG-0221):
        // read as one, it bound a transaction to the cursor's slot and was
        // sampled into the hot-key table as a read of key `0`.
        b"SCAN",
        // Every master holds every subscription (ADR-0052 D5), so any one
        // answers.
        b"PUBSUB",
    ];
    if NO_KEY.iter().any(|c| name.eq_ignore_ascii_case(c)) {
        return None;
    }
    // A script routes by KEYS[1], not by its text (ADR-0050, ADR-0051). A
    // script that declares no key goes to pair 0, as any keyless command.
    if name.eq_ignore_ascii_case(b"EVAL") || name.eq_ignore_ascii_case(b"EVALSHA") {
        return flint_commands::eval_keys(args)
            .and_then(|k| k.first())
            .map(|k| k.as_slice());
    }
    // JSON.DEBUG MEMORY's key follows its subcommand (ADR-0055).
    if let Some(key) = flint_commands::json_debug_key(args) {
        return key;
    }
    // ZUNION, ZINTER, ZDIFF, ZINTERCARD, SINTERCARD, LMPOP and ZMPOP: a
    // count, then keys; BLMPOP and BZMPOP: a timeout, a count, then keys.
    if let Some(key) = flint_commands::numkeys_key(args) {
        return key;
    }
    // BITOP's second argument is its operator; it routes by its destination.
    if name.eq_ignore_ascii_case(b"BITOP") {
        return args.get(2).map(|k| k.as_slice());
    }
    // XREAD's keys follow STREAMS (ADR-0052 D6).
    if name.eq_ignore_ascii_case(b"XREAD") {
        return flint_commands::xread_keys(args)
            .and_then(|k| k.first())
            .map(|k| k.as_slice());
    }
    // XREADGROUP's too, and XGROUP's and XINFO's follows a subcommand
    // (ADR-0057).
    if name.eq_ignore_ascii_case(b"XREADGROUP") || name.eq_ignore_ascii_case(b"FLINTXREADGROUP") {
        return flint_commands::xreadgroup_keys(args)
            .and_then(|k| k.first())
            .map(|k| k.as_slice());
    }
    if let Some(key) = flint_commands::subcommand_key(args) {
        return key;
    }
    args.get(1).map(|k| k.as_slice())
}

/// Forward one client command, absorbing -MOVED / -TRYAGAIN / backend death
/// within the retry budget. Returns the reply the CLIENT should see.
/// Put a backend reply into the dialect THIS client is owed.
///
/// Backends answer us in RESP3, so a reply the JSON.TYPE quirk applies to
/// arrives already nested: peel that layer off and re-mark it, so the
/// client's own dialect decides whether it goes back on. JSON.NUMINCRBY's
/// dialects differ in reply KIND, so the RESP2 spelling is rebuilt from the
/// RESP3 array (the array holds the matches; `args[2]` says which spelling the
/// caller expects).
///
/// A free function rather than a closure inside `forward` because the
/// prefetched path collects its replies elsewhere and must repair them
/// identically.
fn repair_reply(args: &[Vec<u8>], v: Value) -> Value {
    if args
        .first()
        .is_some_and(|n| flint_resp::resp3_nests_reply(n))
    {
        return match v {
            Value::Array(Some(mut items)) if items.len() == 1 => {
                Value::Resp3Nested(Box::new(items.remove(0)))
            }
            other => other,
        };
    }
    if args
        .first()
        .is_some_and(|n| flint_resp::resp3_differs_in_kind(n))
        && !matches!(v, Value::Error(_))
    {
        let path = args.get(2).map(Vec::as_slice);
        return Value::ByProto {
            resp2: Box::new(flint_resp::json_numincrby_resp2(&v, path)),
            resp3: Box::new(v),
        };
    }
    // HRANDFIELD ... WITHVALUES nests each field with its value under
    // RESP3 and interleaves them under RESP2; nothing in the nested reply
    // says it was pairs, so the command says so.
    if flint_resp::hrandfield_withvalues(args) {
        return Value::ByProto {
            resp2: Box::new(flint_resp::flatten_pairs(&v)),
            resp3: Box::new(v),
        };
    }
    // ZMPOP's pairs stay nested in RESP2 too, where the decoder read them
    // as a scored result, which RESP2 would interleave.
    if flint_resp::zmpop_reply(args) {
        return flint_resp::zmpop_nested(&v);
    }
    // A coordinate came back as a plain double, spelled with 17 decimals
    // in either protocol, and GEOPOS's missing member as RESP3's one null,
    // a null array in RESP2.
    if flint_resp::geo_coordinates(args) {
        return flint_resp::geo_reply(&v);
    }
    // A one-field BF.INFO is a one-pair map under RESP3 and the bare value
    // in a one-element array under RESP2; flattening the map would give
    // two elements (BUG-0239).
    if flint_resp::bf_info_field(args) {
        return Value::ByProto {
            resp2: Box::new(flint_resp::bf_info_field_resp2(&v)),
            resp3: Box::new(v),
        };
    }
    // XREADGROUP and XPENDING's summary: RESP3's one null back to the null
    // arrays RESP2 has there (ADR-0057). XREADGROUP's map is then XREAD's.
    let v = if flint_resp::group_nulls(args) {
        flint_resp::group_nulls_reply(&v)
    } else {
        v
    };
    // XREAD answers a map under RESP3 and a list of pairs under RESP2, and
    // flattening the map would interleave keys with entries (ADR-0052 D6).
    if is_xread(args) && matches!(v, Value::Map(_)) {
        return Value::ByProto {
            resp2: Box::new(flint_resp::xread_resp2(&v)),
            resp3: Box::new(v),
        };
    }
    v
}

fn is_xread(args: &[Vec<u8>]) -> bool {
    args.first()
        .is_some_and(|n| n.eq_ignore_ascii_case(b"XREAD") || n.eq_ignore_ascii_case(b"XREADGROUP"))
}

/// Whether [`repair_reply`] changes this command's reply, so a transaction
/// keeps the command to repair its item in EXEC's array (BUG-0242).
fn needs_repair(args: &[Vec<u8>]) -> bool {
    args.first()
        .is_some_and(|n| flint_resp::resp3_nests_reply(n) || flint_resp::resp3_differs_in_kind(n))
        || flint_resp::bf_info_field(args)
        || flint_resp::hrandfield_withvalues(args)
        || flint_resp::zmpop_reply(args)
        || flint_resp::geo_coordinates(args)
        || flint_resp::group_nulls(args)
        || is_xread(args)
}

/// One queued command's item in EXEC's reply, put in the client's dialect
/// as the same reply outside a transaction is: a null that was an array
/// typed back as one, and the command's own repair applied. Without the
/// repair a RESP2 client through the proxy got JSON.TYPE nested one layer
/// deep and NUMINCRBY's RESP3 array for its text (BUG-0242).
fn exec_item(null_array: bool, repair: Option<&[Vec<u8>]>, v: Option<Value>) -> Value {
    match v {
        Some(Value::Null) if null_array => Value::Array(None),
        Some(v) => match repair {
            Some(args) => repair_reply(args, v),
            None => v,
        },
        None => Value::Null,
    }
}

/// Collect a prefetched command's reply.
///
/// The happy path — a plain reply for a command already on the wire — is the
/// entire point of prefetching, and costs nothing beyond the wait. Every
/// other outcome (a MOVED chase, a stale replica, a demoted master, a dead
/// connection) hands the command to `forward`, which owns the retry,
/// rediscovery and failover budget. Retries are rare and already expensive;
/// duplicating that logic here to save one round trip on the unhappy path
/// would be the wrong trade and a second place for failover to be subtly
/// wrong.
async fn forward_collect(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    rx: tokio::sync::oneshot::Receiver<std::io::Result<Value>>,
    addr: String,
) -> Value {
    // A staged command that never answers must take its connection with it:
    // correlation is by position, so a late reply would be handed to whoever
    // asked next.
    let got = match tokio::time::timeout(BACKEND_TIMEOUT, rx).await {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(std::io::Error::other("backend connection closed")),
        Err(_) => {
            backends.drop_conn(&addr);
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "backend did not answer within the budget",
            ))
        }
    };
    match got.map(|v| repair_reply(args, v)) {
        Ok(Value::Error(e)) if e.starts_with("MOVED ") => {
            let mut parts = e.split(' ');
            let (_, s, new_addr) = (parts.next(), parts.next(), parts.next());
            if let (Some(s), Some(new_addr)) = (s, new_addr)
                && let Ok(s) = s.parse::<u16>()
            {
                topo.learn_moved(ns, s, new_addr);
            }
            forward(topo, backends, ns, args, raw, false).await
        }
        Ok(Value::Error(e)) if e.starts_with("TRYAGAIN") => {
            forward(topo, backends, ns, args, raw, false).await
        }
        Ok(Value::Error(e)) if e.starts_with("LOADING") => {
            // Same reply, same absorption, on the staged path. Split from
            // READONLY's arm rather than folded into it because the recovery
            // differs by one line -- a loading node keeps its connection.
            // `forward` owns the deadline, so there is none to test here.
            let _ = e;
            topo.rediscover_after_failure(&addr);
            if topo.still_master(&addr) {
                std::thread::sleep(Duration::from_millis(50));
            }
            forward(topo, backends, ns, args, raw, false).await
        }
        Ok(Value::Error(e)) if e.starts_with("READONLY") => {
            // A demoted-in-place ex-master. Same recovery as the ordinary
            // path: rediscover this pair's master, then retry there.
            topo.rediscover_after_failure(&addr);
            backends.drop_conn(&addr);
            // The same rule as forward's handler, so one condition has one
            // retry discipline (BUG-0055). This path never slept; that was
            // right whenever rediscovery moved routing and wrong when it did
            // not, and nothing here distinguished the two.
            if topo.still_master(&addr) {
                std::thread::sleep(Duration::from_millis(50));
            }
            forward(topo, backends, ns, args, raw, false).await
        }
        Ok(reply) => reply,
        Err(_) => {
            topo.rediscover_after_failure(&addr);
            forward(topo, backends, ns, args, raw, false).await
        }
    }
}

async fn forward(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    frame: &[u8],
    read_replica: bool,
) -> Value {
    let slot = route_key(args).map(slot_for_key);
    let deadline = Instant::now() + RETRY_BUDGET;
    // ADR-0029: which of this worker's two queues to the backend. A write, or
    // anything that is not a plain read, goes on the write lane -- classifying
    // an unknown verb as a read would put it in front of the reads it must not
    // delay, and the classifier is the same one the server and the metering
    // share.
    //
    // NO BARRIER IS NEEDED HERE. `forward` handles ONE command and awaits its
    // reply before this client's next command is read, so a write is complete
    // before a following read is issued and cannot be overtaken. The barrier
    // that ADR-0029 specifies belongs in `prefetch_run`, which is the only
    // place a client's write and its later read are in flight at once.
    let lane = if args
        .first()
        .is_some_and(|n| flint_commands::is_read_command(n))
    {
        apool::Lane::Read
    } else {
        apool::Lane::Write
    };
    // D7: prefer a replica for this read; cleared to fall back to the master
    // if a replica attempt errors, so a dead/lagging replica never fails a
    // read.
    let mut use_replica = read_replica;
    loop {
        // Resolve the target: a D7 read to a replica of the owning pair, else
        // the slot's master; no-key commands go to pair 0's master.
        let target = match slot {
            Some(s) if use_replica => topo.route_replica(ns, s).or_else(|| topo.route(ns, s)),
            Some(s) => topo.route(ns, s),
            None => topo.keyless_route(ns),
        };
        let Some(addr) = target else {
            if Instant::now() > deadline {
                return Value::Error("ERR no reachable master for this slot".into());
            }
            // Nothing known yet (e.g. mid-failover): rediscover everything.
            for view in &topo.clusters {
                let pairs: Vec<Vec<String>> = view
                    .routing
                    .read()
                    .map(|r| r.pairs.clone())
                    .unwrap_or_default();
                for (i, nodes) in pairs.iter().enumerate() {
                    let found = discover_master(nodes, &topo.backend_tls);
                    if let Ok(mut routing) = view.routing.write()
                        && let Some(m) = routing.masters.get_mut(i)
                    {
                        *m = found;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(100));
            continue;
        };

        match backends
            .call(&addr, frame, lane)
            .await
            .map(|v| repair_reply(args, v))
        {
            Ok(Value::Error(e)) if e.starts_with("MOVED ") => {
                // "MOVED <slot> <addr>": learn and chase. The client must
                // never see this — absorbing it is the proxy's reason to
                // exist.
                let mut parts = e.split(' ');
                let (_, s, new_addr) = (parts.next(), parts.next(), parts.next());
                if let (Some(s), Some(new_addr)) = (s, new_addr)
                    && let Ok(s) = s.parse::<u16>()
                {
                    topo.learn_moved(ns, s, new_addr);
                }
                if Instant::now() > deadline {
                    return Value::Error("ERR routing did not settle (moved chase)".into());
                }
            }
            Ok(Value::Error(e)) if e.starts_with("TRYAGAIN") => {
                if Instant::now() > deadline {
                    return Value::Error(e);
                }
                // A STALE-REPLICA fence (R1): the replica lost live contact
                // with the master and refuses the read. Falling back to the
                // MASTER (which is fresh) is the correct answer, not retrying
                // the same stale replica. A slot-freeze TRYAGAIN (no replica
                // in play) still waits the sub-second drain.
                if use_replica {
                    use_replica = false;
                } else {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            Ok(Value::Error(e)) if e.starts_with("LOADING") => {
                // THE NODE IS UP AND NOT YET READY, which is the one reply
                // whose entire meaning is "retry me". `flint-server` emits it
                // while its dataset loads and justifies the spelling on
                // exactly that ground -- its own comment says "-LOADING is a
                // documented reply every mainstream client library already
                // retries rather than treating as a hard failure".
                //
                // Flint's clients do not talk to the node. They talk to this
                // proxy, which absorbed MOVED, TRYAGAIN and READONLY and
                // forwarded this one verbatim, because the match arms
                // enumerate codes and nobody added the fourth.
                //
                // Reachable on the ordinary failover path: a restarted or
                // re-seeded ex-master answers LOADING for as long as it takes
                // to load, and `discover_master` can route here in that
                // window.
                if Instant::now() > deadline {
                    return Value::Error(e);
                }
                // Rediscover, because a loading node is ALSO a stale-routing
                // signal -- the promoted replica may be serving already --
                // and back off only when the re-probe still points here, the
                // rule BUG-0055 established for READONLY.
                //
                // The connection is NOT dropped, unlike READONLY's arm: that
                // one drops because a demoted node's session may be
                // re-pointed, whereas a loading node's socket is healthy and
                // only its dataset is not. Reconnecting would add a dial to
                // every retry for nothing.
                topo.rediscover_after_failure(&addr);
                if topo.still_master(&addr) {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            Ok(Value::Error(e)) if e.starts_with("READONLY") => {
                // A LIVE node refusing writes where we expected a master: a
                // demoted-in-place ex-master (controlled failover demotes
                // first and the process stays up). Connection failure is not
                // the only stale-routing signal — rediscover this pair's
                // master and retry, exactly like the dead-backend path.
                // Without this the proxy wedges: the node answers, so no
                // error path ever fires, and every write bounces -READONLY.
                if Instant::now() > deadline {
                    return Value::Error(e);
                }
                topo.rediscover_after_failure(&addr);
                backends.drop_conn(&addr);
                // BACK OFF ONLY WHEN THE RE-PROBE FOUND NOTHING (BUG-0055).
                // This slept unconditionally, 50ms AFTER rediscovery had
                // already found the new master — pure added latency on every
                // controlled failover, and measurably the whole of it: the
                // first write after a demote/promote cost 49-64ms above
                // steady state, of which 50 was this.
                if topo.still_master(&addr) {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            Ok(reply) => return reply,
            Err(_) => {
                // Backend died (or timed out). If this was a D7 replica read,
                // fall back to the master for the retry — a dead/slow replica
                // must never fail a read. Otherwise rediscover the pair's
                // master (the failover-chasing path).
                if Instant::now() > deadline {
                    return Value::Error(
                        "ERR backend unavailable (failover did not settle)".into(),
                    );
                }
                if use_replica {
                    use_replica = false;
                    backends.drop_conn(&addr);
                } else {
                    topo.rediscover_after_failure(&addr);
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Fan a command out to every pair's master; combine with `combine`.
/// Re-resolve one pair's master and write it back into the routing map.
///
/// The keyed path does this inline when a backend call fails; the fan-out
/// path did not, which meant a promotion it had not heard about looked
/// exactly like a permanently dead node. Shared so the two cannot drift
/// again.
fn refresh_pair_master(view: &ClusterView, idx: usize, topo: &Topology) -> Option<String> {
    let nodes = view
        .routing
        .read()
        .ok()
        .and_then(|r| r.pairs.get(idx).cloned())
        .unwrap_or_default();
    let found = discover_master(&nodes, &topo.backend_tls);
    if let Ok(mut routing) = view.routing.write()
        && let Some(m) = routing.masters.get_mut(idx)
    {
        m.clone_from(&found);
    }
    found
}

async fn fan_out(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    frame: &[u8],
    combine: impl Fn(Vec<Value>) -> Value,
) -> Value {
    // Fan across every member cluster's masters (one cluster today; the
    // ADR-0007 O(clusters x pairs) broadcast shape).
    //
    // A pair whose master is unreachable — or not known yet — is REDISCOVERED
    // rather than failed. Without this, one failover left DBSIZE, FLUSHALL
    // and SCAN pointed at the dead node forever: keyed traffic healed itself
    // and these did not, so the proxy went on insisting the cluster was
    // broken long after it had recovered. Found on an 8-pair chaos run.
    let mut replies = Vec::new();
    for view in &topo.clusters {
        let (pair_count, mut masters) = match view.routing.read() {
            Ok(r) => (r.pairs.len(), r.masters.clone()),
            Err(_) => return Value::Error("ERR topology lock".into()),
        };
        masters.resize(pair_count, None);
        for (idx, addr) in masters.into_iter().enumerate() {
            // Try what we believe, then what is actually true.
            let mut attempt = addr;
            let mut refreshed = false;
            loop {
                match attempt {
                    // call_slow: everything routed here is the O(keys) admin
                    // class (DBSIZE, FLUSHALL), whose honest cost scales with
                    // the keyspace on the node being asked.
                    Some(a) => match backends.call_slow(&a, frame).await {
                        Ok(v) => {
                            replies.push(v);
                            break;
                        }
                        Err(e) => {
                            if refreshed {
                                return Value::Error(format!("ERR fan-out to {a}: {e}"));
                            }
                            backends.drop_conn(&a);
                            attempt = refresh_pair_master(view, idx, topo);
                            refreshed = true;
                        }
                    },
                    None => {
                        if refreshed {
                            return Value::Error(format!("ERR pair {idx} has no reachable master"));
                        }
                        attempt = refresh_pair_master(view, idx, topo);
                        refreshed = true;
                    }
                }
            }
        }
    }
    combine(replies)
}

/// Commands the proxy must NEVER relay to a backend, in any connection
/// state — authenticated or not, inside a transaction or not.
///
/// `FLINT*` is the node's INTERNAL admin surface. The data port trusts its
/// callers about the namespace (`FLINTNS <ns>` is how the proxy itself pins
/// a backend connection), so relaying one from a tenant hands that tenant
/// the ability to re-point its connection at any namespace it can name.
///
/// Uppercased first: the wire is case-insensitive and `flintns` is the same
/// command.
fn is_internal_only(name: &[u8]) -> bool {
    name.to_ascii_uppercase().starts_with(b"FLINT")
}

/// Outcome of the per-command auth check.
enum AuthStep {
    /// Answer the client directly (AUTH result, NOAUTH, WRONGPASS).
    Reply(Value),
    /// Authorized: proceed in this namespace.
    Proceed(Vec<u8>),
    /// `PROXYCHAN` opened a single-use channel (ADR-0010 D2/D3). The namespace
    /// is already pinned into `authed_ns`; this carries the grant's deadline
    /// and data-command budget so the connection loop closes the channel once
    /// it outlives either bound.
    ChannelOpen { deadline: Instant, budget: u64 },
}

/// Redis-shaped auth gate. AUTH `<token>` or AUTH `<user>` `<token>` (the user is
/// ignored; the token alone identifies the tenant). Before auth, everything
/// except AUTH/QUIT gets -NOAUTH. A successful AUTH fixes the connection's
/// namespace; re-AUTH to a different tenant is rejected (reconnect instead)
/// so the backend-connection namespace pinning can never go stale.
#[allow(clippy::too_many_arguments)]
fn auth_step(
    topo: &Arc<Topology>,
    authed_ns: &mut Option<Vec<u8>>,
    replica_reads: &mut bool,
    local_cache: &mut bool,
    async_writes: &mut bool,
    is_admin: &mut bool,
    proto: &mut flint_resp::Proto,
    args: &[Vec<u8>],
) -> AuthStep {
    let name = args.first().map(|n| n.to_ascii_uppercase());
    // Admin gate for the operator surface: locked = a token is configured
    // and this connection has not presented it.
    let admin_locked = topo
        .admin_digests
        .read()
        .map(|d| !d.is_empty())
        .unwrap_or(false)
        && !*is_admin;
    // IN THE FUNNEL, NOT AT THE CALL SITES (ops OPS-0163's open half).
    //
    // Eight arms below return this. Counting at each of them would be eight
    // places to forget, and the ninth arm somebody adds next year would be
    // silent — which is exactly how this surface came to be gated with no
    // observable at all. Here it is structural: to refuse is to be counted.
    let admin_denied = || {
        topo.stat_admin_denied_total.fetch_add(1, Ordering::Relaxed);
        // Throttled to one line a minute, carrying what it suppressed. This
        // port is open to the world, so an unthrottled line per refusal is a
        // log-flood primitive for anyone with a socket; a silent throttle
        // would be worse still, because "one line" and "one line and four
        // thousand more" must not look the same.
        if let Ok(mut g) = topo.admin_denied_log.lock() {
            g.1 += 1;
            let due =
                g.0.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(60));
            if due {
                elog!(
                    "flint-proxy: operator command REFUSED — no admin token \
                     ({} refusal(s) since the last such line; {} total since \
                     start)",
                    g.1,
                    topo.stat_admin_denied_total.load(Ordering::Relaxed),
                );
                *g = (Some(std::time::Instant::now()), 0);
            }
        }
        AuthStep::Reply(Value::Error(
            "NOAUTH admin token required for this command".into(),
        ))
    };
    // ADR-0010 D2 step 2. PROXYCHANMINT mints a single-use channel token for
    // (namespace, budget, deadline); PROXYCHAN consumes one to open a channel
    // connection pinned to that namespace. In production step 3 mints
    // internally when it admits a family command — this admin command is the
    // ops/test entry to the same table until then. Both are PROXY*, NOT FLINT*,
    // precisely so they reach this arm: the #151 guard refuses every FLINT*
    // above auth, which is why the opener could not keep its FLINTCHAN name.
    if name.as_deref() == Some(b"PROXYCHANMINT") {
        if admin_locked {
            return admin_denied();
        }
        // PROXYCHANMINT <namespace> <budget> <deadline-ms>
        let Some([ns, budget_a, deadline_a]) = args.get(1..4) else {
            return AuthStep::Reply(Value::Error(
                "ERR usage: PROXYCHANMINT <namespace> <budget> <deadline-ms>".into(),
            ));
        };
        let Some(budget) = std::str::from_utf8(budget_a)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
        else {
            return AuthStep::Reply(Value::Error("ERR budget must be an integer".into()));
        };
        let Some(deadline_ms) = std::str::from_utf8(deadline_a)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
        else {
            return AuthStep::Reply(Value::Error("ERR deadline-ms must be an integer".into()));
        };
        let deadline = Instant::now() + std::time::Duration::from_millis(deadline_ms);
        return match topo.mint_channel_token(ns, budget, deadline) {
            Some(token) => AuthStep::Reply(Value::Bulk(Some(token.into_bytes()))),
            None => AuthStep::Reply(Value::Error("ERR channel token lock".into())),
        };
    }
    if name.as_deref() == Some(b"PROXYCHAN") {
        // Opened on a FRESH connection: a channel must never be layerable onto
        // an already-authed tenant session, or a tenant holding a leaked token
        // could re-point itself at the grant's namespace.
        if authed_ns.is_some() || *is_admin {
            return AuthStep::Reply(Value::Error(
                "ERR PROXYCHAN must open a channel on a fresh connection".into(),
            ));
        }
        let Some(tok_arg) = args.get(1) else {
            return AuthStep::Reply(Value::Error("ERR usage: PROXYCHAN <token>".into()));
        };
        let token = String::from_utf8_lossy(tok_arg).into_owned();
        let Ok(mut tokens) = topo.channel_tokens.lock() else {
            return AuthStep::Reply(Value::Error("ERR channel token lock".into()));
        };
        // Decide from an immutable read, THEN mutate — no borrow held across
        // the remove/mark.
        enum V {
            Invalid,
            Used,
            Expired,
            Open(Vec<u8>, Instant, u64),
        }
        let verdict = match tokens.get(&token) {
            None => V::Invalid,
            Some(g) if g.used => V::Used,
            Some(g) if Instant::now() >= g.deadline => V::Expired,
            Some(g) => V::Open(g.ns.clone(), g.deadline, g.budget),
        };
        return match verdict {
            V::Invalid => AuthStep::Reply(Value::Error("WRONGPASS invalid channel token".into())),
            V::Used => AuthStep::Reply(Value::Error("ERR channel token already used".into())),
            V::Expired => {
                tokens.remove(&token);
                AuthStep::Reply(Value::Error("ERR channel token expired".into()))
            }
            V::Open(ns, deadline, budget) => {
                // Single-use: consume on open, so a second PROXYCHAN finds it used.
                if let Some(g) = tokens.get_mut(&token) {
                    g.used = true;
                }
                *authed_ns = Some(ns);
                AuthStep::ChannelOpen { deadline, budget }
            }
        };
    }
    // Ops query: per-token AUTH count (drain check during token rotation).
    // Requires knowing the exact token; low-sensitivity, answered pre-auth.
    // (A real deploy gates this behind mTLS/admin.)
    // Ops query: aggregate proxy counters for the exporter (same pre-auth
    // rationale as PROXYAUTHCOUNT below). `active` is filled by the caller
    // holding the admission counter.
    if name.as_deref() == Some(b"PROXYSTATS") {
        if admin_locked {
            return admin_denied();
        }
        let load = |c: &std::sync::atomic::AtomicU64| c.load(Ordering::Relaxed);
        let (cache_ttl, cache_max, cache_hits, cache_misses, cache_entries, cache_bytes) =
            topo.cache.stats();
        let quota_throttled = topo.stat_quota_throttled_total.load(Ordering::Relaxed);
        let moved_learned = topo.stat_moved_learned.load(Ordering::Relaxed);
        let quota_write_shed = topo.stat_quota_write_shed_total.load(Ordering::Relaxed);
        // ADR-0020 pool counters. `pool_batch_mean` is the load-bearing one:
        // it says whether multiplexing is actually coalescing anything. The
        // reverted in-buffer batcher (1decd25) shipped no such number, so its
        // null result could not be explained without re-reading the source —
        // which is why the ADR made instrumentation an acceptance gate rather
        // than a follow-up.
        let (ps_links, ps_clients) = pubsub::HUB.gauges();
        let pool_batches = apool::BATCHES.load(Ordering::Relaxed);
        let pool_commands = apool::COMMANDS.load(Ordering::Relaxed);
        let pool_batch_mean = if pool_batches == 0 {
            0.0
        } else {
            pool_commands as f64 / pool_batches as f64
        };

        // build: FIRST (ADR-0014 D1). The edge is rolled by `flintctl
        // upgrade` like everything else, and until now carried no stamp at
        // all — so a half-completed edge roll looked exactly like a
        // finished one.
        let info = format!(
            "build:{build}\r\nactive:{}\r\nconns_total:{}\r\nshed_total:{}\r\nauth_ok_total:{}\r\nauth_fail_total:{}\r\nadmin_denied_total:{}\r\ncommands_total:{}\r\ncommands_read_total:{}\r\ncommands_write_total:{}\r\nhotkey_sample_rate:{}\r\ncache_ttl_ms:{cache_ttl}\r\ncache_max_bytes:{cache_max}\r\ncache_hits_total:{cache_hits}\r\ncache_misses_total:{cache_misses}\r\ncache_entries:{cache_entries}\r\ncache_bytes:{cache_bytes}\r\nmoved_learned_total:{moved_learned}\r\nquota_throttled_total:{quota_throttled}\r\nquota_write_shed_total:{quota_write_shed}\r\npool_lanes:{pool_lanes}\r\npool_batches_total:{pool_batches}\r\npool_commands_total:{pool_commands}\r\npool_batch_mean:{pool_batch_mean:.2}\r\npool_inflight_max:{pool_inflight_max}\r\npool_dial_failures_total:{pool_dials}\r\npubsub_links:{ps_links}\r\npubsub_clients:{ps_clients}\r\npubsub_clients_cut_total:{ps_cut}\r\npubsub_link_redials_total:{ps_redials}\r\npubsub_messages_total:{ps_msgs}\r\ncert_days_remaining:{cdr}\r\ncpu_time_us:{cpu}\r\ncpu_cores:{cores}\r\n",
            topo.stat_active.load(Ordering::Relaxed),
            load(&topo.stat_conns_total),
            load(&topo.stat_shed_total),
            load(&topo.stat_auth_ok_total),
            load(&topo.stat_auth_fail_total),
            load(&topo.stat_admin_denied_total),
            load(&topo.stat_commands_total),
            load(&topo.stat_commands_read_total),
            load(&topo.stat_commands_write_total),
            // The hot-key sketch samples 1-in-N; the reported hotkey rate is
            // already scaled back up by this, so it IS the estimated ops/s.
            // Exposed for transparency about the estimate's granularity.
            HOTKEY_SAMPLE_RATE,
            pool_lanes = apool::LIVE_CONNS.load(Ordering::Relaxed),
            pool_inflight_max = apool::INFLIGHT_MAX.load(Ordering::Relaxed),
            pool_dials = apool::DIAL_FAILURES.load(Ordering::Relaxed),
            // ADR-0052 pub/sub: links to masters and subscribed clients
            // now; clients cut off 32 MiB behind, links dialed again, and
            // messages handed to clients since start.
            ps_links = ps_links,
            ps_clients = ps_clients,
            ps_cut = pubsub::CLIENTS_CUT_TOTAL.load(Ordering::Relaxed),
            ps_redials = pubsub::LINK_REDIALS_TOTAL.load(Ordering::Relaxed),
            ps_msgs = pubsub::MESSAGES_TOTAL.load(Ordering::Relaxed),
            build = build_version(),
            cdr = topo
                .cert_path
                .as_deref()
                .and_then(flint_tls::cert_days_remaining)
                // BUG-0095: a number, not the word `none` -- the exporter
                // drops non-numerics, so `flint_proxy_cert_days_remaining`
                // used to vanish exactly when there was no readable cert.
                .unwrap_or(flint_tls::CERT_DAYS_UNKNOWN),
            // OPS-0314. The proxy runs its work on parallel threads, so
            // idle capacity here is idle CPU: measured, it read 0.91-1.00
            // of its cores at the read plateau. Cumulative; a consumer
            // divides deltas. `-1` = unknown, never idle.
            cpu = flint_build::process::cpu_time_us().map_or(-1, |v| v as i64),
            cores = flint_build::process::cpu_cores().map_or(-1, |v| v as i64),
        );
        return AuthStep::Reply(Value::Bulk(Some(info.into_bytes())));
    }
    // Ops/tenant query: per-tenant latency histograms (the client-metrics
    // substitute — measured one hop from the client). Same scoping contract
    // as PROXYHOTKEYS: authed = own namespace only (latency shapes leak
    // workload patterns); pre-auth = the all-tenant operator view.
    if name.as_deref() == Some(b"PROXYLATENCY") {
        let scope = authed_ns.as_deref().filter(|_| !topo.open_mode);
        // The UNSCOPED view aggregates every tenant's latency shapes; with a
        // token configured it is admin-only. A tenant's own view is always
        // available to that tenant.
        if scope.is_none() && admin_locked {
            return admin_denied();
        }
        return AuthStep::Reply(Value::Bulk(Some(topo.latency.report(scope).into_bytes())));
    }
    // Per-tenant error counts by kind. Same scoping as PROXYLATENCY and
    // for the same reason: an error profile is tenant data — it exposes
    // their client's health, and via QUOTA their commercial limits.
    if name.as_deref() == Some(b"PROXYERRORS") {
        let scope = authed_ns.as_deref().filter(|_| !topo.open_mode);
        if scope.is_none() && admin_locked {
            return admin_denied();
        }
        return AuthStep::Reply(Value::Bulk(Some(topo.errors.report(scope).into_bytes())));
    }
    // Commands forwarded PER BACKEND (BUG-0040). Ops data, not tenant data —
    // it names nodes rather than namespaces — so it is admin-gated like
    // PROXYCACHE below, not tenant-scoped like PROXYERRORS above.
    //
    // Why a command and not another info-block field: the info block is a
    // fixed set of scalars, and this is one row per backend. Reporting it
    // there would mean encoding a map into a field name.
    //
    // THE DISTINCTION CONSUMERS MUST KEEP. A backend with a zero row is
    // EVIDENCE — this proxy has a counter for it and forwarded nothing. A
    // backend with NO row is IGNORANCE — this proxy has never dialed it, which
    // is also what a proxy that just restarted reports about everything.
    // Collapsing those is the bug BUG-0040 exists to prevent: the host a
    // termination gate is asked about is exactly the one most likely to be
    // missing rather than idle.
    if name.as_deref() == Some(b"PROXYBACKENDS") {
        if admin_locked {
            return admin_denied();
        }
        let mut out = String::new();
        for (addr, n) in apool::per_node_commands() {
            out.push_str(&format!("{addr} {n}\r\n"));
        }
        return AuthStep::Reply(Value::Bulk(Some(out.into_bytes())));
    }
    // Ops knob: the proxy near-cache (D6). No args -> report; two args ->
    // set (ttl_ms, max_bytes) at RUNTIME; ttl 0 disables and clears. Same
    // pre-auth operator surface as the other PROXY* commands (mTLS-gated in
    // a real deploy). Which tenants it applies to is NOT set here — that is
    // the tenant's own CPTENANTCACHE consent.
    if name.as_deref() == Some(b"PROXYCACHE") {
        // A TENANT MAY SET ITS OWN TTL, and only its own. Same scoping
        // contract as PROXYLATENCY and PROXYHOTKEYS: an authed connection
        // acts on its namespace, the unscoped form is the operator's.
        //
        // The TTL is the staleness THIS tenant accepts — tenant-guide.md
        // states it in the row where they opt in — so one fleet-wide number
        // is picked wrong for anyone whose repeat-read window differs. What
        // stays the operator's: the fleet default, the byte budget, the
        // ceiling, and the 0 that turns the cache off for everyone.
        let scope = authed_ns.as_deref().filter(|_| !topo.open_mode);
        if let (Some(ns), 2) = (scope, args.len()) {
            let Some(want) = std::str::from_utf8(&args[1])
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
            else {
                return AuthStep::Reply(Value::Error(
                    "ERR PROXYCACHE <ttl_ms> (your namespace's cache TTL)".into(),
                ));
            };
            let applied = topo.cache.set_ns_ttl(ns, want);
            // Report what was APPLIED, not what was asked. A tenant over the
            // ceiling learns the number it actually has rather than believing
            // the one it sent.
            return AuthStep::Reply(Value::Bulk(Some(
                format!(
                    "ttl_ms:{applied}
requested_ms:{want}
ttl_max_ms:{}
",
                    topo.cache.ttl_max_ms()
                )
                .into_bytes(),
            )));
        }
        // A tenant reading its own effective TTL needs no admin token, for the
        // same reason it may set it.
        if let (Some(ns), 1) = (scope, args.len()) {
            return AuthStep::Reply(Value::Bulk(Some(
                format!(
                    "ttl_ms:{}
ttl_max_ms:{}
",
                    topo.cache.ttl_for(ns),
                    topo.cache.ttl_max_ms()
                )
                .into_bytes(),
            )));
        }
        if admin_locked {
            return admin_denied();
        }
        match args.len() {
            1 => {
                let (ttl, maxb, hits, misses, entries, bytes) = topo.cache.stats();
                return AuthStep::Reply(Value::Bulk(Some(
                    format!(
                        "ttl_ms:{ttl}\r\nmax_bytes:{maxb}\r\nhits_total:{hits}\r\nmisses_total:{misses}\r\nentries:{entries}\r\nbytes:{bytes}\r\n"
                    )
                    .into_bytes(),
                )));
            }
            3 => {
                let (Some(ttl), Some(maxb)) = (
                    std::str::from_utf8(&args[1])
                        .ok()
                        .and_then(|v| v.parse().ok()),
                    std::str::from_utf8(&args[2])
                        .ok()
                        .and_then(|v| v.parse().ok()),
                ) else {
                    return AuthStep::Reply(Value::Error(
                        "ERR PROXYCACHE [<ttl_ms> <max_bytes>]".into(),
                    ));
                };
                topo.cache.configure(ttl, maxb);
                return AuthStep::Reply(Value::Simple("OK".into()));
            }
            _ => {
                return AuthStep::Reply(Value::Error(
                    "ERR PROXYCACHE [<ttl_ms> <max_bytes>]".into(),
                ));
            }
        }
    }
    // Ops/tenant query: top hot keys (D5, observability only). SCOPING IS
    // THE CONTRACT: an AUTHED connection sees only its own namespace (key
    // names are data); the unscoped all-namespace view answers pre-auth —
    // the operator/internal surface, mTLS-gated in a real deploy like the
    // other PROXY* introspection commands.
    if name.as_deref() == Some(b"PROXYHOTKEYS") {
        let scope = authed_ns.as_deref().filter(|_| !topo.open_mode);
        // The UNSCOPED view names every tenant's keys (key names are data);
        // with a token configured it is admin-only.
        if scope.is_none() && admin_locked {
            return admin_denied();
        }
        let rows = topo.hotkeys.top(scope, 16);
        let mut out = String::new();
        for (ns, key, r, w) in rows {
            out.push_str(&format!(
                "{} {} reads:{r} writes:{w}\r\n",
                String::from_utf8_lossy(&ns),
                String::from_utf8_lossy(&key),
            ));
        }
        return AuthStep::Reply(Value::Bulk(Some(out.into_bytes())));
    }
    if name.as_deref() == Some(b"PROXYAUTHCOUNT") {
        if admin_locked {
            return admin_denied();
        }
        let n = args
            .get(1)
            .map(|t| topo.auth_count(&String::from_utf8_lossy(t)))
            .unwrap_or(0);
        return AuthStep::Reply(Value::Integer(n as i64));
    }
    // HELLO, before the auth gate on purpose: redis-py 8 and node-redis
    // carry their credentials INSIDE it (`HELLO 3 AUTH default <token>`)
    // and never send a separate AUTH. Answering -NOAUTH here is what made
    // Flint unreachable from the entire modern Python client ecosystem.
    if name.as_deref() == Some(b"HELLO") {
        let req = match flint_resp::parse_hello(args) {
            Ok(r) => r,
            Err(e) => return AuthStep::Reply(e.reply()),
        };
        if let Some((_user, token)) = req.auth.clone() {
            // The username is ignored, exactly as our AUTH arm ignores it:
            // a Flint token IS the identity. Reuse that arm so inline and
            // standalone credentials can never diverge.
            let auth = vec![b"AUTH".to_vec(), token];
            // A rejected credential must fail the HELLO, not quietly hand
            // back a successful handshake with no namespace bound.
            if let AuthStep::Reply(Value::Error(e)) = auth_step(
                topo,
                authed_ns,
                replica_reads,
                local_cache,
                async_writes,
                is_admin,
                proto,
                &auth,
            ) {
                return AuthStep::Reply(Value::Error(e));
            }
        }
        // A name `CLIENT SETNAME` would refuse refuses the HELLO, after its
        // credentials, as upstream orders it (BUG-0225). It used to answer
        // the handshake and drop the name.
        if req
            .setname
            .as_deref()
            .is_some_and(|n| !valid_client_attr(n))
        {
            return AuthStep::Reply(Value::Error(CLIENT_NAME_INVALID.into()));
        }
        // The dialect switches only once the handshake is otherwise good,
        // so a failed HELLO leaves the connection exactly as it was.
        if let Some(p) = req.proto {
            *proto = p;
        }
        // The build, not the crate version. This is the ONLY version string
        // a client library ever reads, and it used to be the workspace
        // `0.0.1` on a fleet whose every other surface said v0.1.0-rc.37.
        let build = build_version();
        return AuthStep::Reply(flint_resp::hello_reply(
            *proto,
            flint_build::wire(&build),
            "master",
        ));
    }
    if name.as_deref() == Some(b"AUTH") {
        let token = match args.len() {
            2 => &args[1],
            3 => &args[2],
            _ => {
                return AuthStep::Reply(Value::Error(
                    "ERR wrong number of arguments for 'auth' command".into(),
                ));
            }
        };
        // The admin token opens the operator surface, never a namespace: an
        // admin session has no tenant and cannot run data commands. Match
        // the presented token's DIGEST against current OR previous (the
        // rotation window), so a roll never locks the operator out.
        let presented = flint_tls::sha256_hex(token);
        if topo
            .admin_digests
            .read()
            .map(|d| d.contains(&presented))
            .unwrap_or(false)
        {
            *is_admin = true;
            return AuthStep::Reply(Value::Simple("OK admin".into()));
        }
        if topo.open_mode {
            return AuthStep::Reply(Value::Error(
                "ERR Client sent AUTH, but no tenants are configured".into(),
            ));
        }
        let Some(grant) = topo.lookup_token(&String::from_utf8_lossy(token)) else {
            topo.stat_auth_fail_total.fetch_add(1, Ordering::Relaxed);
            return AuthStep::Reply(Value::Error("WRONGPASS invalid token".into()));
        };
        match authed_ns {
            Some(cur) if *cur != grant.ns => {
                return AuthStep::Reply(Value::Error(
                    "ERR already authenticated as another tenant; reconnect to switch".into(),
                ));
            }
            _ => {}
        }
        topo.bump_auth(&String::from_utf8_lossy(token));
        topo.stat_auth_ok_total.fetch_add(1, Ordering::Relaxed);
        *authed_ns = Some(grant.ns);
        *replica_reads = grant.replica_reads;
        *local_cache = grant.local_cache;
        *async_writes = grant.async_writes;
        return AuthStep::Reply(Value::Simple("OK".into()));
    }
    match authed_ns {
        Some(ns) => {
            // QUIT stays answerable regardless.
            AuthStep::Proceed(ns.clone())
        }
        None => {
            if name.as_deref() == Some(b"QUIT") {
                AuthStep::Reply(Value::Simple("OK".into()))
            } else {
                AuthStep::Reply(Value::Error("NOAUTH Authentication required.".into()))
            }
        }
    }
}

async fn serve_client<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send>(
    mut stream: S,
    topo: Arc<Topology>,
) -> std::io::Result<()> {
    // Open mode (standalone, no tenants configured): the connection starts
    // authorized on the default namespace — the pre-tenancy behavior.
    let mut authed_ns: Option<Vec<u8>> = if topo.open_mode {
        Some(b"0".to_vec())
    } else {
        None
    };
    let mut backends: Option<Backends> = None;
    // This client's transaction, if any (ADR-0012 D7). Per connection, like
    // the backends themselves — a transaction is connection state on the
    // node, so it can only ever belong to one client.
    let mut txn = ProxyTxn::default();
    // Replica-read opt-in for THIS connection's tenant (D7), set at AUTH.
    let mut replica_reads = false;
    // Proxy near-cache opt-in for THIS connection's tenant (D6), set at AUTH.
    let mut local_cache = false;
    // Async write-queue opt-in for THIS connection's tenant (D4), set at
    // AUTH; carried onto backend pins at dial.
    let mut async_writes = false;
    // Admin session (AUTH <admin-token>): unlocks the operator surface only.
    let mut is_admin = false;
    // Set once `PROXYCHAN` opens a channel (ADR-0010 D2): the grant's deadline.
    // A channel that outlives it is closed on its next command — the token
    // dies with the family command it was minted for. `None` for tenants.
    let mut channel_deadline: Option<Instant> = None;
    // Remaining data-command budget for a channel (ADR-0010 D3): decremented on
    // each data command it issues; at zero the channel is closed. Bounds a
    // looping co-processor at the mint-time budget instead of a latency graph.
    // `None` for tenants (unbounded, as always).
    let mut channel_budget: Option<u64> = None;
    // The RESP dialect THIS client negotiated, set by HELLO. Backends
    // always answer us in RESP3 so their replies keep their types; this is
    // what we downgrade to on the way back out.
    let mut proto = flint_resp::Proto::default();
    // Hot-key sampling tick (D5): every HOTKEY_SAMPLE_RATE-th keyed command
    // on this connection feeds the sketch, keeping the mutex off the
    // common path.
    let mut hotkey_tick: u32 = 0;
    // What `CLIENT` reports about this connection (BUG-0183).
    let mut client = ClientConn::new();
    // This connection's channels and patterns (ADR-0052 D5), from its first
    // SUBSCRIBE. Dropped with the connection, and its subscriptions with it.
    let mut subscriber: Option<pubsub::Subscriber> = None;
    let mut buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut chunk = [0u8; 16 * 1024];
    let mut out: Vec<u8> = Vec::with_capacity(4 * 1024);
    // Every complete command in the current read, decoded once. Reused across
    // reads so a pipelining client does not re-allocate it per batch.
    let mut cmds: Vec<(Vec<Vec<u8>>, Vec<u8>)> = Vec::new();
    // Bytes arrived while a blocking pop waited (`ClientWatch`), so the next
    // pass decodes before it reads.
    let mut read_ahead = false;
    loop {
        let mut consumed = 0;
        out.clear();
        // Phase 1 — decode every complete command now in the buffer.
        //
        // Decoding used to be interleaved with execution: decode one, block
        // for its reply, decode the next. That is where a client's pipeline
        // died — the node could not be told about command 2 until command 1
        // had travelled all the way back, so it saw N round trips and never a
        // batch. Separating decode from execution is what lets the prefetch
        // pass below see the whole run at once.
        cmds.clear();
        let mut fatal: Option<&str> = None;
        loop {
            // Inline commands (`SET k v\r\n`), the same shape the server
            // already accepts. The proxy used to answer -ERR Protocol error
            // and CLOSE the connection, which broke two ordinary things:
            // `redis-cli --pipe`, the bulk-import path Redis's own
            // mass-insert docs tell you to use, and plain `nc host port`
            // debugging. The --pipe case failed silently — it reported "All
            // data transferred" while nothing had landed.
            //
            // Rewritten into a RESP frame and pushed through the identical
            // auth, quota and routing path, so inline callers get no special
            // treatment beyond the framing.
            if let Some(&first) = buf[consumed..].first()
                && first != b'*'
            {
                let pending = &buf[consumed..];
                let Some(nl) = pending.iter().position(|&b| b == b'\n') else {
                    if pending.len() > MAX_INLINE_LEN {
                        fatal = Some("ERR Protocol error: too big inline request");
                    }
                    break;
                };
                let line = pending[..nl].strip_suffix(b"\r").unwrap_or(&pending[..nl]);
                let args: Vec<Vec<u8>> = line
                    .split(|&b| b == b' ')
                    .filter(|p| !p.is_empty())
                    .map(|p| p.to_vec())
                    .collect();
                let mut resp = Vec::new();
                if !args.is_empty() {
                    encode(
                        &Value::Array(Some(
                            args.into_iter().map(|a| Value::Bulk(Some(a))).collect(),
                        )),
                        &mut resp,
                    );
                }
                // Splice the RESP form in place of the inline bytes, then
                // fall through: one dispatch path, no duplicated auth,
                // quota, routing or latency accounting. An empty line
                // (`\r\n` alone, which redis-cli sends on a bare Enter)
                // splices to nothing and is simply skipped.
                buf.splice(consumed..consumed + nl + 1, resp);
                continue;
            }
            match decode(&buf[consumed..]) {
                Ok(Decoded::Complete(frame, used)) => {
                    let raw = buf[consumed..consumed + used].to_vec();
                    consumed += used;
                    match frame_to_args(frame) {
                        Some(args) => cmds.push((args, raw)),
                        None => {
                            fatal = Some("ERR Protocol error: expected array of bulk strings");
                            break;
                        }
                    }
                }
                Ok(Decoded::NeedMore) => break,
                Err(_) => {
                    fatal = Some("ERR Protocol error");
                    break;
                }
            }
        }

        // Phase 2 — prefetch: stage the leading run of independent keyed
        // commands so the node receives them as one pipeline instead of
        // learning about each only after answering the last. Any transaction
        // state at all is a barrier: MULTI's queue and WATCH's watches are
        // per-connection state on the node, so ordering is load-bearing while
        // either is armed.
        let plan = match authed_ns.as_deref() {
            Some(ns) => {
                prefetch_run(
                    &topo,
                    &mut backends,
                    &cmds,
                    ns,
                    txn.open || txn.addr.is_some(),
                    replica_reads,
                    local_cache,
                    async_writes,
                    channel_deadline.is_some(),
                )
                .await
            }
            // Unauthenticated: nothing may be staged, and AUTH itself must be
            // executed before anything behind it is even classified.
            None => Vec::new(),
        };
        let mut plan = plan.into_iter();

        // Phase 3 — execute in issue order. Per command this is unchanged;
        // the only difference is that a prefetched command collects a reply
        // already in flight instead of starting its own round trip.
        for (args, raw) in cmds.iter() {
            let prefetch = plan.next().unwrap_or(Prefetch::None);
            topo.stat_commands_total.fetch_add(1, Ordering::Relaxed);
            if let Some(name) = args.first() {
                let is_write = flint_commands::is_write_command(name);
                if is_write {
                    topo.stat_commands_write_total
                        .fetch_add(1, Ordering::Relaxed);
                } else if flint_commands::is_read_command(name) {
                    topo.stat_commands_read_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                if is_write || flint_commands::is_read_command(name) {
                    hotkey_tick = hotkey_tick.wrapping_add(1);
                    if hotkey_tick.is_multiple_of(HOTKEY_SAMPLE_RATE)
                        && let Some(ns) = authed_ns.as_deref()
                        && let Some(key) = route_key(args)
                    {
                        topo.hotkeys.observe(ns, key, is_write);
                    }
                }
            }
            // A channel (PROXYCHAN) dies with the family command's
            // deadline: past it the connection is closed on its next
            // command rather than served (ADR-0010 D2). Checked after
            // decode and before any auth or forward, so an expired
            // channel cannot issue even one more command. `None` for
            // tenants — their path is untouched.
            if let Some(dl) = channel_deadline
                && Instant::now() >= dl
            {
                encode_proto(
                    &Value::Error("ERR channel deadline exceeded".into()),
                    proto,
                    &mut out,
                );
                stream.write_all(&out).await?;
                return Ok(());
            }
            // Channel data-command budget (ADR-0010 D3): a channel gets
            // a fixed number of data commands, then it is closed. A
            // looping co-processor is cut off at the bound, not found
            // later in a latency graph. Counts data commands only — a
            // PING or HELLO on the channel is free.
            if let Some(budget) = channel_budget.as_mut()
                && args.first().is_some_and(|n| {
                    flint_commands::is_write_command(n) || flint_commands::is_read_command(n)
                })
            {
                if *budget == 0 {
                    encode_proto(
                        &Value::Error("ERR channel budget exhausted".into()),
                        proto,
                        &mut out,
                    );
                    stream.write_all(&out).await?;
                    return Ok(());
                }
                *budget -= 1;
            }
            // Tenant-perceived latency starts here: everything the
            // proxy does for this command — cache lookup, routing,
            // backend round trip, MOVED/failover retries — is what
            // the client waits for.
            let started = Instant::now();
            // REFUSED HERE, BEFORE ANYTHING CAN FORWARD IT.
            //
            // The per-command match further down also refuses
            // `FLINT*`, but only on the path that reaches it. Inside
            // a MULTI, `transaction_step` relays the raw bytes to the
            // backend and returns before that match is consulted — so
            // the refusal held outside a transaction and not inside
            // one. A tenant could open MULTI, send `FLINTNS <other>`,
            // and re-point its own backend connection at another
            // tenant's namespace: full read and write access to
            // anyone whose namespace name they could guess.
            //
            // The property wanted is "these bytes never leave the
            // proxy", and that is only true if it is checked before
            // any code that could forward them. Checked pre-auth
            // deliberately: an unauthenticated connection has no more
            // business naming a namespace than an authenticated one.
            // A subscription command, which the proxy answers itself
            // (ADR-0052 D5). Read here rather than in a match guard: an `if
            // let` guard needs a newer Rust than the declared 1.89.
            let subscription = args.first().and_then(|n| pubsub::subscription_kind(n));
            let reply = if !topo.ready.load(Ordering::Acquire)
                && !args
                    .first()
                    .is_some_and(|n| n.eq_ignore_ascii_case(b"QUIT"))
            {
                // BUG-0211: no snapshot yet, so no tenant token or admin
                // digest to check one against. LOADING, as a Redis node
                // answers while it loads, is the reply clients retry;
                // WRONGPASS told a client holding a valid token that it was
                // wrong.
                Value::Error(PROXY_LOADING.into())
            } else if args.first().is_some_and(|n| is_internal_only(n)) {
                Value::Error("ERR admin commands are not available through the proxy".into())
            } else if proto == flint_resp::Proto::Resp2
                && subscriber.as_ref().is_some_and(|s| s.count() > 0)
                && let Some(name) = args.first()
                && !pubsub::allowed_while_subscribed(name)
            {
                // A RESP2 connection that holds a subscription reads only
                // messages and confirmations, so Redis refuses anything else.
                Value::Error(format!(
                    "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / \
                     QUIT / RESET are allowed in this context",
                    String::from_utf8_lossy(name).to_ascii_lowercase()
                ))
            } else if proto == flint_resp::Proto::Resp2
                && subscriber.as_ref().is_some_and(|s| s.count() > 0)
                && args
                    .first()
                    .is_some_and(|n| n.eq_ignore_ascii_case(b"PING"))
            {
                // And answers its PING as a message: `pong` and the argument.
                match args.len() {
                    1 | 2 => Value::Array(Some(vec![
                        Value::Bulk(Some(b"pong".to_vec())),
                        Value::Bulk(Some(args.get(1).cloned().unwrap_or_default())),
                    ])),
                    _ => Value::Error("ERR wrong number of arguments for 'ping' command".into()),
                }
            } else {
                match auth_step(
                    &topo,
                    &mut authed_ns,
                    &mut replica_reads,
                    &mut local_cache,
                    &mut async_writes,
                    &mut is_admin,
                    &mut proto,
                    args,
                ) {
                    AuthStep::Reply(v) => v,
                    AuthStep::ChannelOpen { deadline, budget } => {
                        // PROXYCHAN pinned authed_ns to the grant's
                        // namespace; record the deadline and budget so
                        // this connection is closed once it outlives
                        // either bound.
                        channel_deadline = Some(deadline);
                        channel_budget = Some(budget);
                        Value::Simple("OK".into())
                    }
                    // A subscription is this connection's, so the proxy holds
                    // it (ADR-0052 D5). Inside MULTI it takes the
                    // transaction's path, which refuses it.
                    AuthStep::Proceed(ns) if !txn.open && subscription.is_some() => 'sub: {
                        let Some((kind, on)) = subscription else {
                            break 'sub Value::Null;
                        };
                        if on && args.len() < 2 {
                            Value::Error(format!(
                                "ERR wrong number of arguments for '{}' command",
                                String::from_utf8_lossy(&args[0]).to_ascii_lowercase()
                            ))
                        } else {
                            let sub =
                                subscriber.get_or_insert_with(|| pubsub::Subscriber::new(&ns));
                            // What was published before this command goes
                            // out before its confirmations: once a client
                            // reads `unsubscribe`, nothing more arrives on
                            // that channel.
                            for m in sub.outbox.drain() {
                                encode_proto(&m.frame(), proto, &mut out);
                            }
                            let mut frames = if on {
                                sub.subscribe(kind, &args[1..]).await
                            } else {
                                sub.unsubscribe(kind, &args[1..]).await
                            };
                            let last = frames.pop().unwrap_or(Value::Null);
                            for f in &frames {
                                encode_proto(f, proto, &mut out);
                            }
                            last
                        }
                    }
                    // CLIENT is about this connection to the proxy, so the
                    // proxy answers it (BUG-0183). Inside MULTI it takes
                    // the transaction's path, so EXEC's reply stays aligned
                    // with what the client queued.
                    AuthStep::Proceed(_)
                        if !txn.open
                            && args
                                .first()
                                .is_some_and(|n| n.eq_ignore_ascii_case(b"CLIENT")) =>
                    {
                        client.command(args, proto)
                    }
                    AuthStep::Proceed(ns) => {
                        // A blocking pop waits here, watching this client's
                        // socket: see `ClientWatch`.
                        let mut watch = ClientWatch {
                            stream: &mut stream,
                            buf: &mut buf,
                            read_ahead: &mut read_ahead,
                        };
                        data_command(
                            &topo,
                            &mut backends,
                            &mut txn,
                            &ns,
                            args,
                            raw,
                            replica_reads,
                            local_cache,
                            async_writes,
                            channel_deadline.is_some(),
                            prefetch,
                            &mut watch,
                        )
                        .await
                    }
                }
            };
            // A HELLO that succeeded may have named the connection.
            if !matches!(reply, Value::Error(_))
                && args
                    .first()
                    .is_some_and(|n| n.eq_ignore_ascii_case(b"HELLO"))
                && let Ok(req) = flint_resp::parse_hello(args)
                && let Some(name) = req.setname
                && valid_client_attr(&name)
            {
                client.name = (!name.is_empty()).then_some(name);
            }
            // Record into this tenant's read/write histogram — data
            // commands only (the D1 classifier; AUTH/PROXY* are
            // neither), and only once a namespace is bound.
            //
            // Not a blocking pop: its time is mostly the wait the client
            // asked for, and a two-second `BRPOP` would read as a
            // two-second write.
            if let Some(ns) = authed_ns.as_deref()
                && let Some(name) = args.first()
                && !flint_commands::is_blocking_command(name)
                && !flint_commands::xread_blocks(args)
                && !flint_commands::xreadgroup_blocks(args)
            {
                let is_write = flint_commands::is_write_command(name);
                if is_write || flint_commands::is_read_command(name) {
                    topo.latency
                        .observe(ns, is_write, started.elapsed().as_micros() as u64);
                }
            }
            // Every error a client is told about passes here —
            // the same funnel the latency histogram uses. Counting
            // at the ~20 construction sites instead would leave
            // whichever one is added next uncounted, silently.
            if let Value::Error(msg) = &reply {
                topo.errors
                    .observe(authed_ns.as_deref(), errors::classify(msg));
            }
            encode_proto(&reply, proto, &mut out);
            if out.len() >= OUT_FLUSH_THRESHOLD {
                stream.write_all(&out).await?;
                out.clear();
            }
        }
        // A malformed frame ends the connection — but only AFTER the commands
        // that arrived ahead of it in the same read have been answered, which
        // is what the client is owed and what interleaved decoding did
        // naturally.
        if let Some(msg) = fatal {
            encode(&Value::Error(msg.into()), &mut out);
            stream.write_all(&out).await?;
            return Ok(());
        }
        if consumed > 0 {
            buf.drain(..consumed);
            if !out.is_empty() {
                stream.write_all(&out).await?;
            }
        }
        // A client that pipelined behind a blocking pop may now be waiting
        // for those replies and send nothing more: decode what it sent.
        if std::mem::take(&mut read_ahead) {
            continue;
        }
        let n = match subscriber.as_ref() {
            // A subscribed connection waits for its client and its messages
            // at once, and writes each message as it comes.
            Some(sub) => {
                let outbox = Arc::clone(&sub.outbox);
                loop {
                    if outbox.overflowed() {
                        // Redis closes a pub/sub client past its output
                        // limit; buffering on would be unbounded.
                        sub.log_cut_off(client.id, client.name.as_deref());
                        return Ok(());
                    }
                    let queued = outbox.drain();
                    if !queued.is_empty() {
                        out.clear();
                        for m in &queued {
                            encode_proto(&m.frame(), proto, &mut out);
                        }
                        // A client that stops reading stalls this write, and
                        // is closed once it falls the limit behind rather
                        // than held here for ever.
                        tokio::select! {
                            r = stream.write_all(&out) => r?,
                            _ = outbox.cut_off() => {
                                sub.log_cut_off(client.id, client.name.as_deref());
                                return Ok(());
                            }
                        }
                        out.clear();
                    }
                    tokio::select! {
                        r = stream.read(&mut chunk) => break r?,
                        _ = outbox.ready.notified() => {}
                    }
                }
            }
            None => stream.read(&mut chunk).await?,
        };
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > MAX_QUERY_BUF {
            out.clear();
            encode(
                &Value::Error("ERR Protocol error: query buffer limit exceeded".into()),
                &mut out,
            );
            let _ = stream.write_all(&out).await;
            return Ok(());
        }
    }
}

/// One authorized tenant command, end to end: the D6 near-cache in front
/// (lookup, fill, write-invalidation), D7 replica routing, and the backend
/// forward. Extracted from `serve_client` so the connection loop stays a
/// decode/auth/encode skeleton.
#[allow(clippy::too_many_arguments)]
/// One client's transaction, as the proxy sees it (ADR-0012 D7).
///
/// The proxy's normal instinct is to REPAIR a failed command — chase a
/// MOVED, wait out a TRYAGAIN, re-dial a dead backend, fall back to the
/// master. Every one of those is right for a single command and wrong
/// inside a transaction, because the queue lives on one backend CONNECTION:
/// retrying elsewhere, or on a fresh connection to the same address, lands
/// the command on a node with no MULTI open, which EXECUTES it instead of
/// queueing it. The client would see QUEUED and get a partial apply.
#[derive(Default)]
struct ProxyTxn {
    /// The client has sent MULTI and neither EXEC nor DISCARD yet.
    open: bool,
    /// The backend this transaction is bound to. Set by WATCH or by the
    /// first keyed command — NOT by MULTI, which carries no key and so
    /// cannot name a slot.
    addr: Option<String>,
    /// MULTI has been forwarded to `addr`. Deferred because the proxy
    /// cannot know which backend to open it on until a key appears.
    opened: bool,
    /// One entry per command this transaction QUEUED, in order: the
    /// backend's, or one queued here (see `Queued` and the EXEC arm).
    queued: Vec<Queued>,
    /// The transaction was aborted while the client still has it open
    /// (BUG-0190). Its backend connection is gone, and with it the queue;
    /// until EXEC or DISCARD, every command answers QUEUED and none runs,
    /// as Redis does after a command fails to queue.
    doomed: bool,
    /// The write commands the transaction has queued, kept only for a
    /// near-cache tenant: EXEC invalidates what they name (BUG-0193).
    writes: Vec<Vec<Vec<u8>>>,
}

/// One command a transaction has queued.
enum Queued {
    /// Queued on the backend. Whether its null is a null ARRAY: RESP3 has
    /// one null, so EXEC's reply cannot say which it was; this does. And the
    /// command itself when its reply needs [`repair_reply`], which its item
    /// in EXEC's array needs as much as a reply outside one (BUG-0242).
    Backend {
        null_array: bool,
        repair: Option<Vec<Vec<u8>>>,
    },
    /// Queued here, with nothing for a backend to do: the reply EXEC owes
    /// in its place (BUG-0220).
    Local(Value),
}

impl ProxyTxn {
    fn reset(&mut self) {
        self.open = false;
        self.addr = None;
        self.opened = false;
        self.queued.clear();
        self.doomed = false;
        self.writes.clear();
    }
}

/// Abort a transaction and make it unrecoverable.
///
/// Dropping the backend connection is the point, not housekeeping: the
/// node's queue and watches are connection state, so closing the socket is
/// what guarantees a later EXEC cannot apply the half-built transaction.
fn abort_txn(backends: &mut Backends, txn: &mut ProxyTxn, why: &str) -> Value {
    if let Some(addr) = txn.addr.clone() {
        backends.drop_conn(&addr);
    }
    // BUG-0190: a transaction the client has open STAYS open, doomed. This
    // used to reset it, so the client's next commands -- which every client
    // library has already pipelined behind MULTI -- ran outside any
    // transaction and applied, and its EXEC answered "EXEC without MULTI".
    let open = txn.open;
    txn.reset();
    txn.open = open;
    txn.doomed = open;
    Value::Error(format!(
        "EXECABORT Transaction discarded: {why}. Retry the transaction."
    ))
}

/// Refuse a command as upstream refuses one that cannot be queued: the
/// client hears why now, and EXEC answers EXECABORT. Retrying would be
/// refused the same way, so this does not say "retry" as `abort_txn` does.
fn refuse_in_txn(backends: &mut Backends, txn: &mut ProxyTxn, why: String) -> Value {
    let _ = abort_txn(backends, txn, "");
    Value::Error(why)
}

/// Send one frame to a pinned backend with NO retry and no rerouting.
///
/// Deliberately `call_private`: a transaction lives on ONE node connection, so
/// it must never ride the shared pool. Routing it through `call` would hand the
/// queued command to whichever pooled connection was free, where the node —
/// having no MULTI open on it — would execute it immediately.
async fn call_pinned(backends: &mut Backends, addr: &str, frame: &[u8]) -> Result<Value, String> {
    match backends.call_private(addr, frame).await {
        Ok(Value::Error(e))
            if e.starts_with("MOVED ")
                || e.starts_with("TRYAGAIN")
                || e.starts_with("READONLY")
                || e.starts_with("LOADING") =>
        {
            // Each of these means "this is no longer the right node, go
            // again". Outside a transaction the proxy absorbs them; here
            // going again is precisely what it must not do.
            //
            // LOADING belongs here for a slightly different reason and the
            // same outcome. It does not mean the wrong node, it means NOT
            // YET -- but a node that is not queueing cannot hold a
            // transaction, and passing the reply through as an ordinary one
            // would let the client see it for a command that should have
            // said QUEUED, then EXEC a transaction missing that command.
            // Reachable on the first keyed command, which is what opens the
            // deferred MULTI.
            Err(format!("backend no longer owns this transaction ({e})"))
        }
        Ok(v) => Ok(v),
        Err(e) => Err(format!("backend unavailable ({e})")),
    }
}

fn encode_cmd(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    encode(
        &Value::Array(Some(
            parts
                .iter()
                .map(|p| Value::Bulk(Some(p.to_vec())))
                .collect(),
        )),
        &mut out,
    );
    out
}

/// Handle a command that is transaction business. `None` means it is not,
/// and the caller should carry on with normal routing.
async fn transaction_step(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    txn: &mut ProxyTxn,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
) -> Option<Value> {
    let name = args.first()?.to_ascii_uppercase();
    // An aborted transaction the client still has open (BUG-0190): nothing
    // reaches a backend until the client ends it, and EXEC applies nothing.
    if txn.doomed {
        return Some(match name.as_slice() {
            b"EXEC" => {
                txn.reset();
                Value::Error("EXECABORT Transaction discarded because of previous errors.".into())
            }
            b"DISCARD" => {
                txn.reset();
                Value::Simple("OK".into())
            }
            b"MULTI" => Value::Error("ERR Command 'multi' not allowed inside a transaction".into()),
            b"WATCH" => Value::Error("ERR Command 'watch' not allowed inside a transaction".into()),
            _ => Value::Simple("QUEUED".into()),
        });
    }
    // Where a command must go, if it names a key at all. A channel is not a
    // key (ADR-0052 D5): a PUBLISH runs wherever the transaction does, and
    // picks the pair by its channel only when it is the first to choose.
    let routed = if name.as_slice() == b"PUBLISH" && txn.addr.is_some() {
        None
    } else {
        route_key(args)
            .map(slot_for_key)
            .and_then(|s| topo.route(ns, s))
    };

    match name.as_slice() {
        b"WATCH" => {
            // WATCH precedes MULTI and carries keys, so it is what usually
            // fixes the backend. Binding here matters: the node keeps
            // watches per CONNECTION, so the transaction must later run on
            // the very connection that armed them.
            if txn.open {
                return Some(Value::Error(
                    "ERR Command 'watch' not allowed inside a transaction".into(),
                ));
            }
            let addr = routed?;
            match call_pinned(backends, &addr, raw).await {
                Ok(v) => {
                    txn.addr = Some(addr);
                    Some(v)
                }
                Err(why) => Some(abort_txn(backends, txn, &why)),
            }
        }
        // Inside a transaction UNWATCH is queued, as upstream queues it
        // (BUG-0220), so EXEC still checks the watches it would drop. Bound
        // to a backend, it queues there (the arm below); unbound, nothing is
        // watched, so it is queued here and EXEC answers OK in its place.
        b"UNWATCH" if txn.open && txn.addr.is_none() => {
            if args.len() != 1 {
                return Some(refuse_in_txn(
                    backends,
                    txn,
                    "ERR wrong number of arguments for 'unwatch' command".into(),
                ));
            }
            txn.queued.push(Queued::Local(Value::Simple("OK".into())));
            Some(Value::Simple("QUEUED".into()))
        }
        b"UNWATCH" if !txn.open => {
            if args.len() != 1 {
                return Some(Value::Error(
                    "ERR wrong number of arguments for 'unwatch' command".into(),
                ));
            }
            let Some(addr) = txn.addr.clone() else {
                // Nothing was ever watched through this proxy connection.
                return Some(Value::Simple("OK".into()));
            };
            let reply = match call_pinned(backends, &addr, raw).await {
                Ok(v) => v,
                Err(why) => return Some(abort_txn(backends, txn, &why)),
            };
            txn.addr = None;
            Some(reply)
        }
        b"MULTI" => {
            if txn.open {
                return Some(Value::Error(
                    "ERR Command 'multi' not allowed inside a transaction".into(),
                ));
            }
            txn.open = true;
            // If WATCH already bound a backend, open the transaction there
            // NOW. Otherwise `opened` would stay false with node-side
            // watches armed, and EXEC/DISCARD — answered locally in that
            // state — would never tell the node to clear them, so the next
            // transaction on this connection would abort against a watch
            // the client had already discarded. Found by the differential
            // probe, which is the only place a stale watch is visible.
            if let Some(addr) = txn.addr.clone() {
                match call_pinned(backends, &addr, &encode_cmd(&[b"MULTI"])).await {
                    Ok(Value::Simple(s)) if s == "OK" => txn.opened = true,
                    Ok(other) => {
                        return Some(abort_txn(
                            backends,
                            txn,
                            &format!("backend refused MULTI ({other:?})"),
                        ));
                    }
                    Err(why) => return Some(abort_txn(backends, txn, &why)),
                }
            } else {
                // No key seen yet, so no backend can be chosen: MULTI names
                // none, and opening it on whichever backend the keyless rule
                // picks would queue the data commands somewhere else. The
                // node holds nothing for this transaction until then, which
                // is what makes answering locally safe.
                txn.opened = false;
            }
            Some(Value::Simple("OK".into()))
        }
        b"DISCARD" => {
            if !txn.open {
                return Some(Value::Error("ERR DISCARD without MULTI".into()));
            }
            let pending = txn.opened.then(|| txn.addr.clone()).flatten();
            txn.reset();
            match pending {
                // Nothing reached a backend, so there is nothing to discard
                // there; the queue only ever existed in this proxy's intent.
                None => Some(Value::Simple("OK".into())),
                Some(addr) => Some(match call_pinned(backends, &addr, raw).await {
                    Ok(v) => v,
                    // The connection is gone, which discarded it for us.
                    Err(_) => Value::Simple("OK".into()),
                }),
            }
        }
        b"EXEC" => {
            if !txn.open {
                return Some(Value::Error("ERR EXEC without MULTI".into()));
            }
            let pending = txn.opened.then(|| txn.addr.clone()).flatten();
            let mut ended = std::mem::take(txn);
            match pending {
                // No backend was ever chosen: whatever was queued, was
                // queued here.
                None => Some(Value::Array(Some(
                    ended
                        .queued
                        .into_iter()
                        .filter_map(|q| match q {
                            Queued::Local(v) => Some(v),
                            Queued::Backend { .. } => None,
                        })
                        .collect(),
                ))),
                Some(addr) => Some(match call_pinned(backends, &addr, raw).await {
                    // RESP3 has exactly ONE null, and the backend hop always
                    // speaks it (see the HELLO 3 handshake). So the node's
                    // aborted-EXEC reply — a null ARRAY — reaches us as
                    // Value::Null, and forwarding that verbatim to a RESP2
                    // client emits `$-1`, a null BULK. Redis answers `*-1`.
                    //
                    // Re-typed here rather than anywhere upstream because
                    // this is the only place that knows the reply is EXEC's:
                    // the sole null EXEC can return is the null array, so the
                    // information RESP3 discarded is recoverable exactly here
                    // and nowhere else. Array(None) still encodes to `_` for
                    // a RESP3 client, so this costs that path nothing.
                    Ok(Value::Null) => Value::Array(None),
                    // The same loss inside the reply: a queued command
                    // whose null is an array, such as a BLPOP that found
                    // nothing (ADR-0052 D4), which RESP3 also sends as `_`
                    // (`flint_resp::null_is_array`). And the replies queued
                    // here go back in their places.
                    Ok(Value::Array(Some(items)))
                        if items.len()
                            == ended
                                .queued
                                .iter()
                                .filter(|q| matches!(q, Queued::Backend { .. }))
                                .count() =>
                    {
                        let mut items = items.into_iter();
                        Value::Array(Some(
                            ended
                                .queued
                                .drain(..)
                                .map(|q| match q {
                                    Queued::Local(v) => v,
                                    Queued::Backend { null_array, repair } => {
                                        exec_item(null_array, repair.as_deref(), items.next())
                                    }
                                })
                                .collect(),
                        ))
                    }
                    Ok(v) => v,
                    Err(why) => abort_txn(backends, &mut ended, &why),
                }),
            }
        }
        // Outside a transaction `handle` fans these out over every pair.
        // Queued, they answer for the one node the transaction runs on:
        // FLUSHALL flushed one pair and answered OK, DBSIZE counted one
        // pair's keys, and SCAN ended at that pair's last key (BUG-0222).
        // Served only where that node holds the whole keyspace.
        b"DBSIZE" | b"SCAN" | b"FLUSHALL" | b"FLUSHDB"
            if txn.open && !topo.keyspace_on_one_pair(ns) =>
        {
            Some(refuse_in_txn(
                backends,
                txn,
                format!(
                    "ERR {} inside a transaction would answer for one shard of this \
                     keyspace; send it outside MULTI",
                    String::from_utf8_lossy(&name)
                ),
            ))
        }
        // A subscription is the connection's, not the transaction's, and
        // what EXEC would answer for one is a confirmation, which the
        // seat's transaction cannot give (ADR-0052 D5).
        b"SUBSCRIBE" | b"PSUBSCRIBE" | b"UNSUBSCRIBE" | b"PUNSUBSCRIBE" if txn.open => {
            Some(refuse_in_txn(
                backends,
                txn,
                format!(
                    "ERR {} inside a transaction is not served; send it outside MULTI",
                    String::from_utf8_lossy(&name)
                ),
            ))
        }
        _ if txn.open => {
            // A command to queue. Bind the backend if this is the first one
            // that names a key; otherwise fall back to the keyless rule.
            let addr = match (txn.addr.clone(), routed) {
                (Some(pinned), Some(target)) if pinned != target => {
                    // The transaction is bound to one node and this key
                    // lives on another. Rare — it needs a keyless command
                    // to have bound the transaction first — but executing
                    // it would write rows on a node that does not own the
                    // slot, where nothing will ever read them.
                    return Some(abort_txn(
                        backends,
                        txn,
                        "a key in this transaction belongs to a different shard",
                    ));
                }
                (Some(pinned), _) => pinned,
                (None, Some(target)) => target,
                (None, None) => topo.keyless_route(ns)?,
            };
            txn.addr = Some(addr.clone());
            // Open the transaction on the backend now that one is known.
            if !txn.opened {
                match call_pinned(backends, &addr, &encode_cmd(&[b"MULTI"])).await {
                    Ok(Value::Simple(s)) if s == "OK" => txn.opened = true,
                    Ok(other) => {
                        return Some(abort_txn(
                            backends,
                            txn,
                            &format!("backend refused MULTI ({other:?})"),
                        ));
                    }
                    Err(why) => return Some(abort_txn(backends, txn, &why)),
                }
            }
            match call_pinned(backends, &addr, raw).await {
                Ok(v) => {
                    if matches!(&v, Value::Simple(q) if q == "QUEUED") {
                        txn.queued.push(Queued::Backend {
                            null_array: flint_resp::null_is_array(args),
                            repair: needs_repair(args).then(|| args.to_vec()),
                        });
                    }
                    Some(v)
                }
                Err(why) => Some(abort_txn(backends, txn, &why)),
            }
        }
        _ => None,
    }
}

/// Parse the family route table wire form: `PREFIX=addr,addr;PREFIX=addr`
/// (`--families` and CPSNAPSHOT element 7 share it). Prefixes are uppercased so
/// matching is case-insensitive; empty entries and empty prefixes are skipped.
/// An empty string yields no families.
fn parse_families(s: &str) -> Vec<(Vec<u8>, Vec<String>)> {
    let mut out = Vec::new();
    for entry in s.split(';').map(str::trim).filter(|e| !e.is_empty()) {
        let Some((prefix, addrs)) = entry.split_once('=') else {
            continue;
        };
        let prefix = prefix.trim().to_ascii_uppercase().into_bytes();
        if prefix.is_empty() {
            continue;
        }
        let addrs: Vec<String> = addrs
            .split(',')
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(str::to_string)
            .collect();
        out.push((prefix, addrs));
    }
    out
}

/// Parse an optional non-negative integer proxy knob. Absent → None (the caller
/// applies the default); present-but-unparseable is an operator error caught at
/// boot — the same fail-fast discipline `--tenants` uses. A silently-defaulted
/// knob (`--family-deadline-ms fife` quietly becoming 5 s) is a footgun that
/// only surfaces as mysterious behavior under load, long after the typo.
fn parse_u64_knob(flag: &str, raw: Option<String>) -> Option<u64> {
    raw.map(|s| {
        s.parse::<u64>()
            .unwrap_or_else(|_| panic!("{flag}: expected a non-negative integer, got {s:?}"))
    })
}

/// A family channel's data-command budget and deadline, fixed at token-mint
/// time (ADR-0010 D3). The deadline is enforced by the channel loop (step 2);
/// the budget is recorded now and enforced in step 4. Constants here; step 4
/// makes them configurable and measures them (drills 4 and 6).
const FAMILY_CHANNEL_BUDGET: u64 = 256;
const FAMILY_CHANNEL_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

/// Handle a registered family command (ADR-0010 D1/D2/D6). Charge the tenant
/// once, mint a single-use channel token, and forward
/// `FLINTFAM <token> <callback> <ns> <command…>` to a co-processor over the pooled,
/// synchronous hop, relaying its reply. A co-processor's OWN `-ERR` is relayed
/// as-is (its logic said no); a TRANSPORT failure — no endpoint, dial refused,
/// deadline, dropped reply — and a missing callback both become
/// `-COPROCUNAVAIL`, kept distinct from the unknown-command error a non-family
/// command earns from the master (reading one as the other is how an outage is
/// misdiagnosed, D3).
async fn family_command(topo: &Arc<Topology>, ns: &[u8], args: &[Vec<u8>]) -> Value {
    let Some(name) = args.first() else {
        return Value::Error(
            "COPROCUNAVAIL no co-processor is available for this command family".into(),
        );
    };
    family_command_for(topo, ns, args, name).await
}

/// `family_command`, sent to the co-processor of the family `family` names
/// rather than `args[0]`'s: a data write under an FT index's prefix goes to
/// the `FT.` co-processor (ADR-0060).
async fn family_command_for(
    topo: &Arc<Topology>,
    ns: &[u8],
    args: &[Vec<u8>],
    family: &[u8],
) -> Value {
    let unavail = || {
        Value::Error("COPROCUNAVAIL no co-processor is available for this command family".into())
    };
    let Some(name) = args.first() else {
        return unavail();
    };
    let endpoints = topo.family_endpoints(family);
    if endpoints.is_empty() {
        return unavail();
    }
    // The co-processor calls back over PROXYCHAN to this address (D6); with no
    // advertised edge there is nowhere to call back.
    let Some(callback) = topo.edge_advertise.clone() else {
        return unavail();
    };
    // Reserve a family-command slot (D3): family commands shed FIRST under
    // pressure — before the tenant is charged or a co-processor is dialed —
    // and the data path is never bounded by this counter. The reservation
    // caps concurrent family commands, which caps the aggregate channel I/O.
    // The guard releases the slot on EVERY return below — shed, error, success.
    let Some(_slot) = topo.try_reserve_family() else {
        return unavail();
    };
    // D1: charge the tenant ONCE, at admission, before the dial. If shed
    // (throttled), the command is not forwarded — nothing was admitted. Not
    // rate-exempt: this IS the single ops/s charge for the whole operation.
    if let Some(shed) = topo.quota_gate(ns, name, false, false) {
        return shed;
    }
    // Mint the single-use channel token the co-processor will PROXYCHAN with.
    let (budget, wait) = family_grant(topo, args);
    let deadline = Instant::now() + wait;
    let Some(token) = topo.mint_channel_token(ns, budget, deadline) else {
        return unavail();
    };
    // FLINTFAM <token> <callback> <ns> <original command…>. FLINTFAM is safe as
    // a proxy-only verb because the edge refuses every FLINT* before auth
    // (#151), so a client can never speak it. The namespace rides as a LABEL
    // (ADR-0017 D2): a co-processor needs a stable per-tenant key to select the
    // right in-memory index on a query — the single-use token cannot serve that
    // — but it is NOT a credential. All storage still flows only through the
    // namespace-bound channel token; the label selects an index, nothing more.
    let token_b = token.into_bytes();
    let callback_b = callback.into_bytes();
    let mut parts: Vec<&[u8]> = Vec::with_capacity(args.len() + 4);
    parts.push(b"FLINTFAM");
    parts.push(&token_b);
    parts.push(&callback_b);
    parts.push(ns);
    parts.extend(args.iter().map(|a| a.as_slice()));
    let frame = encode_cmd(&parts);
    // The call blocks on the co-processor's socket until it replies, and this
    // worker is a single-threaded runtime. Made inline, it stopped every other
    // connection on the worker, data-path reads included, for the command's
    // whole duration; and the co-processor's own PROXYCHAN dial-back, dealt
    // round-robin over the workers, landed on this blocked one once in
    // `--workers` and waited out its token's deadline, so every 8th VEC.SET on
    // a client connection failed after 5 s (BUG-0200). The blocking pool holds
    // it instead, and `_slot` bounds how many it holds at once.
    let t = Arc::clone(topo);
    match tokio::task::spawn_blocking(move || t.coproc_call(&endpoints, &frame, wait)).await {
        Ok(Ok(v)) => ft_by_proto(args, v),
        Ok(Err(())) | Err(_) => unavail(),
    }
}

/// `MODULE LIST` with an `FT.` family served: one module, `search` at 20600
/// (RediSearch 2.6), redisvl's `DEFAULT_REQUIRED_MODULES`. It is below the
/// 20810 at which redisvl tries SVS-VAMANA indexes, which are not served
/// (ADR-0060 amendment 3, part 3).
fn module_list_reply() -> Value {
    // A map of bulk strings, as Redis answers it, which RESP2 renders as
    // the flat list of pairs.
    let b = |s: &[u8]| Value::Bulk(Some(s.to_vec()));
    Value::Array(Some(vec![Value::Map(vec![
        (b(b"name"), b(b"search")),
        (b(b"ver"), Value::Integer(20600)),
        (b(b"path"), b(b"")),
        (b(b"args"), Value::Array(Some(Vec::new()))),
    ])]))
}

/// The most results one `FT.SEARCH` page is given a channel for (ADR-0060
/// amendment 3, part 1). RediSearch's own ceiling is far higher; the
/// frameworks' largest page is 500.
const FT_PAGE_MAX: u64 = 10_000;

/// A family command's channel budget and deadline. `FT.SEARCH` reads each
/// result of its page back over its one channel, a command each, so its
/// grant is sized to its `LIMIT`: at least `--family-budget`, with a
/// millisecond more of deadline for each command past it. redisvl's
/// `clear()` asks for pages of 500, past the default budget of 256
/// (ADR-0060 amendment 3, part 1).
fn family_grant(topo: &Topology, args: &[Vec<u8>]) -> (u64, Duration) {
    let base = (topo.family_budget, topo.family_deadline);
    let name = args.first().map(|n| n.to_ascii_uppercase());
    let page = match name.as_deref() {
        Some(b"FT.SEARCH") => ft_search_page(args),
        Some(b"FT.AGGREGATE" | b"FT.CURSOR") => ft_aggregate_page(args),
        _ => return base,
    };
    let budget = topo.family_budget.max(page.min(FT_PAGE_MAX) + 16);
    let past = budget - topo.family_budget;
    (budget, topo.family_deadline + Duration::from_millis(past))
}

/// The most documents one `FT.AGGREGATE` or `FT.CURSOR READ` may read back
/// (ADR-0064): a cursor's `COUNT`, else the reply's `LIMIT` or `MAX`, else
/// the reply's ceiling. A read of a cursor that names no `COUNT` may be of
/// one made with a larger one, so it is given the ceiling.
fn ft_aggregate_page(args: &[Vec<u8>]) -> u64 {
    let n = |i: usize| {
        args.get(i)
            .and_then(|a| std::str::from_utf8(a).ok()?.parse::<u64>().ok())
    };
    let (mut count, mut limit) = (None, None);
    let mut i = 3;
    while let Some(a) = args.get(i) {
        if a.eq_ignore_ascii_case(b"COUNT") {
            count = n(i + 1);
            i += 2;
        } else if a.eq_ignore_ascii_case(b"LIMIT") {
            limit = n(i + 2).max(limit);
            i += 3;
        } else if a.eq_ignore_ascii_case(b"MAX") {
            limit = n(i + 1).max(limit);
            i += 2;
        } else if a.eq_ignore_ascii_case(b"PARAMS") {
            let k = usize::try_from(n(i + 1).unwrap_or(0)).unwrap_or(usize::MAX);
            i = i.saturating_add(2).saturating_add(k);
        } else {
            i += 1;
        }
    }
    count.or(limit).unwrap_or(FT_PAGE_MAX)
}

/// `FT.SEARCH`'s page size: the `num` of `LIMIT <offset> <num>`, or
/// RediSearch's default of 10. The counted blocks (`PARAMS`, `RETURN`) are
/// stepped over, so a parameter's value is never read as an option.
fn ft_search_page(args: &[Vec<u8>]) -> u64 {
    let n = |i: usize| {
        args.get(i)
            .and_then(|a| std::str::from_utf8(a).ok()?.parse::<u64>().ok())
    };
    let (mut page, mut i) = (10, 3);
    while let Some(a) = args.get(i) {
        if a.eq_ignore_ascii_case(b"LIMIT") {
            page = n(i + 2).unwrap_or(page);
            i += 3;
        } else if a.eq_ignore_ascii_case(b"PARAMS") || a.eq_ignore_ascii_case(b"RETURN") {
            let count = usize::try_from(n(i + 1).unwrap_or(0)).unwrap_or(usize::MAX);
            i = i.saturating_add(2).saturating_add(count);
        } else {
            i += 1;
        }
    }
    page
}

/// BUG-0268: a flush deleted the namespace's co-processor rows with the rest
/// of its keys, so each co-processor forgets what it holds of the namespace
/// (`FLINTNSDROP`, BUG-0255) and builds it again, from the rows that are left,
/// at its next touch. Before this, a vector set went on answering from memory
/// after its rows were gone, and a write to it after the flush was lost at the
/// next restart. Every endpoint of every family is told, since any of them may
/// have served the namespace. `Err` names one that could not be: the flush
/// has happened, and only a retry tells it.
async fn forget_in_coprocs(topo: &Arc<Topology>, ns: &[u8]) -> Result<(), String> {
    let mut addrs: Vec<String> = topo
        .families
        .read()
        .map(|f| f.iter().flat_map(|(_, a)| a.iter().cloned()).collect())
        .unwrap_or_default();
    addrs.sort();
    addrs.dedup();
    let frame = encode_cmd(&[b"FLINTNSDROP", ns]);
    for addr in addrs {
        let (t, f, a, wait) = (
            Arc::clone(topo),
            frame.clone(),
            addr.clone(),
            topo.family_deadline,
        );
        match tokio::task::spawn_blocking(move || t.coproc_call(&[a], &f, wait)).await {
            Ok(Ok(Value::Integer(_))) => {}
            other => {
                return Err(format!(
                    "ERR the keys are flushed, but the co-processor at {addr} could not be told \
                     ({other:?}), so its vector sets answer from memory until it is: send the \
                     flush again (BUG-0268)"
                ));
            }
        }
    }
    Ok(())
}

/// RediSearch answers `FT.SEARCH` and `FT.INFO` in another structure under
/// RESP3: a map, its results and attributes maps too. A RESP3 client parses
/// that one, and redis-py 8 negotiates RESP3 by default. The co-processor
/// answers RESP2's, and the proxy, which knows its client's protocol,
/// carries both (ADR-0060).
fn ft_by_proto(args: &[Vec<u8>], v: Value) -> Value {
    if matches!(v, Value::Error(_)) {
        return v;
    }
    let resp3 = match args.first().map(|n| n.to_ascii_uppercase()).as_deref() {
        Some(b"FT.SEARCH") => ft_search_resp3(args, &v),
        Some(b"FT.INFO") => ft_info_resp3(&v),
        Some(b"FT.AGGREGATE") => {
            let cursor = args
                .iter()
                .skip(3)
                .any(|a| a.eq_ignore_ascii_case(b"WITHCURSOR"));
            ft_aggregate_resp3(&v, cursor)
        }
        Some(b"FT.CURSOR") if args.get(1).is_some_and(|s| s.eq_ignore_ascii_case(b"READ")) => {
            ft_aggregate_resp3(&v, true)
        }
        _ => None,
    };
    match resp3 {
        Some(r3) => Value::ByProto {
            resp2: Box::new(v),
            resp3: Box::new(r3),
        },
        None => v,
    }
}

fn map_key(s: &str) -> Value {
    Value::Simple(s.into())
}

/// `[total, key, [field, value, ...], ...]`, or with `NOCONTENT` `[total,
/// key, ...]`, as RESP3's `{total_results, results: [{id,
/// extra_attributes, values}], ...}`.
/// `FT.AGGREGATE`'s and `FT.CURSOR READ`'s reply under RESP3, as RediSearch
/// sends it (ADR-0064): a map of `attributes`, `format`, `results`, each
/// row's fields under `extra_attributes`, `total_results` and `warning`; a
/// cursor's wrapped with its id, `[map, id]`.
fn ft_aggregate_resp3(v: &Value, cursor: bool) -> Option<Value> {
    let (page, id) = if cursor {
        let Value::Array(Some(pair)) = v else {
            return None;
        };
        match pair.as_slice() {
            [page, id @ Value::Integer(_)] => (page, Some(id.clone())),
            _ => return None,
        }
    } else {
        (v, None)
    };
    let Value::Array(Some(items)) = page else {
        return None;
    };
    let Value::Integer(total) = items.first()? else {
        return None;
    };
    let mut results = Vec::with_capacity(items.len().saturating_sub(1));
    for row in &items[1..] {
        let Value::Array(Some(fields)) = row else {
            return None;
        };
        let pairs = fields
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[k, v]| (k.clone(), v.clone()))
            .collect();
        results.push(Value::Map(vec![
            (map_key("extra_attributes"), Value::Map(pairs)),
            (map_key("values"), Value::Array(Some(Vec::new()))),
        ]));
    }
    let map = Value::Map(vec![
        (map_key("attributes"), Value::Array(Some(Vec::new()))),
        (map_key("format"), map_key("STRING")),
        (map_key("results"), Value::Array(Some(results))),
        (map_key("total_results"), Value::Integer(*total)),
        (map_key("warning"), Value::Array(Some(Vec::new()))),
    ]);
    Some(match id {
        Some(id) => Value::Array(Some(vec![map, id])),
        None => map,
    })
}

fn ft_search_resp3(args: &[Vec<u8>], v: &Value) -> Option<Value> {
    let Value::Array(Some(items)) = v else {
        return None;
    };
    let Value::Integer(total) = items.first()? else {
        return None;
    };
    let flag = |name: &[u8]| args.iter().skip(3).any(|a| a.eq_ignore_ascii_case(name));
    let (nocontent, withscores) = (flag(b"NOCONTENT"), flag(b"WITHSCORES"));
    let mut results = Vec::new();
    let mut it = items[1..].iter().peekable();
    while let Some(id) = it.next() {
        let mut entry = vec![(map_key("id"), id.clone())];
        // `WITHSCORES` (ADR-0063): the score after the key, a double here as
        // RediSearch sends one under RESP3.
        if withscores {
            let score = match it.next() {
                Some(Value::Bulk(Some(b))) => std::str::from_utf8(b)
                    .ok()
                    .and_then(|t| t.parse::<f64>().ok())
                    .map_or_else(|| Value::Bulk(Some(b.clone())), Value::Double),
                Some(other) => other.clone(),
                None => return None,
            };
            entry.push((map_key("score"), score));
        }
        if !nocontent && let Some(Value::Array(Some(fields))) = it.peek() {
            let pairs = fields
                .as_chunks::<2>()
                .0
                .iter()
                .map(|[k, v]| (k.clone(), v.clone()))
                .collect();
            entry.push((map_key("extra_attributes"), Value::Map(pairs)));
            it.next();
        }
        entry.push((map_key("values"), Value::Array(Some(Vec::new()))));
        results.push(Value::Map(entry));
    }
    Some(Value::Map(vec![
        (map_key("attributes"), Value::Array(Some(Vec::new()))),
        (map_key("warning"), Value::Array(Some(Vec::new()))),
        (map_key("total_results"), Value::Integer(*total)),
        (map_key("format"), map_key("STRING")),
        (map_key("results"), Value::Array(Some(results))),
    ]))
}

fn value_text(v: &Value) -> Option<&[u8]> {
    match v {
        Value::Bulk(Some(b)) => Some(b),
        Value::Simple(s) => Some(s.as_bytes()),
        _ => None,
    }
}

/// `FT.INFO`'s flat pairs as a map, its `index_definition` a map, and each
/// attribute a map of its valued options with its bare flags under `flags`.
fn ft_info_resp3(v: &Value) -> Option<Value> {
    let Value::Array(Some(items)) = v else {
        return None;
    };
    let mut out = Vec::new();
    for c in items.chunks(2) {
        let [k, val] = c else {
            return None;
        };
        let val = match (value_text(k)?, val) {
            (b"index_definition", Value::Array(Some(d))) => Value::Map(
                d.as_chunks::<2>()
                    .0
                    .iter()
                    .map(|[k, v]| (k.clone(), v.clone()))
                    .collect(),
            ),
            (b"attributes", Value::Array(Some(attrs))) => {
                Value::Array(Some(attrs.iter().map(ft_attr_resp3).collect()))
            }
            _ => val.clone(),
        };
        out.push((k.clone(), val));
    }
    Some(Value::Map(out))
}

fn ft_attr_resp3(a: &Value) -> Value {
    const FLAGS: &[&[u8]] = &[
        b"SORTABLE",
        b"UNF",
        b"NOSTEM",
        b"CASESENSITIVE",
        b"NOINDEX",
        b"WITHSUFFIXTRIE",
        b"INDEXMISSING",
        b"INDEXEMPTY",
    ];
    let Value::Array(Some(xs)) = a else {
        return a.clone();
    };
    let (mut m, mut flags) = (Vec::new(), Vec::new());
    let mut i = 0;
    while i < xs.len() {
        let flag = value_text(&xs[i]).is_some_and(|t| FLAGS.contains(&t));
        if flag || i + 1 == xs.len() {
            flags.push(xs[i].clone());
            i += 1;
        } else {
            m.push((xs[i].clone(), xs[i + 1].clone()));
            i += 2;
        }
    }
    m.push((map_key("flags"), Value::Array(Some(flags))));
    Value::Map(m)
}

/// Releases a family-command in-flight slot on drop, so every return path from
/// `family_command` — shed, error, or success — decrements the counter (D3).
struct InflightGuard<'a>(&'a std::sync::atomic::AtomicUsize);
impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

#[allow(clippy::too_many_arguments)]
/// What the prefetch pass already settled about one client command.
///
/// A client pipelining N commands used to reach the node as N round trips:
/// `serve_client` decoded one command, blocked for its reply, and only then
/// decoded the next. Measured 2026-08-17, the node's CPU per operation behind
/// the proxy at pipeline depth 16 was its cost at depth 1 — it never saw a
/// pipeline at all — while `pool_batch_mean` sat at 1.0 under every load
/// shape and `pool_inflight_max` tracked the CONNECTION count rather than the
/// pipeline depth. The pool was full-duplex and nothing drove it that way.
///
/// The prefetch pass walks the leading run of independent keyed commands in
/// the read buffer and stages them all before collecting any. Because it runs
/// BEFORE execution, every decision it takes is final: the quota bucket is
/// charged there, the near-cache is consulted there, and `data_command` must
/// not repeat either or the tenant is billed twice for one command.
enum Prefetch {
    /// Not eligible, or the run ended here. `data_command` takes its ordinary
    /// path, unchanged — this is what every command saw before this pass
    /// existed, and what most still see.
    None,
    /// The quota gate already shed it. The bucket was charged once, there.
    Shed(Value),
    /// The near-cache already answered it.
    Cached(Value),
    /// Staged on a pooled connection to this address, awaiting collection.
    /// The ticket is a near-cache GET's (BUG-0289), taken at its miss.
    InFlight(
        tokio::sync::oneshot::Receiver<std::io::Result<Value>>,
        String,
        Option<cache::FillTicket>,
    ),
}

/// Most commands one prefetch pass will stage before falling back to the
/// serial path for the rest of the read.
///
/// A cap is required, not tuning. Staging is what makes a pooled connection's
/// in-flight depth `connections x pipeline depth` instead of `connections`,
/// and both the writer's staging buffer and the pending FIFO grow with it. It
/// also bounds how long the OLDEST outstanding command waits, which used to be
/// the reader's liveness signal — an unbounded pass could make a healthy
/// backend look stalled.
///
/// 64 covers the pipeline depths clients actually use (redis-benchmark and
/// memtier default well below it) while keeping a pass's staged bytes small.
/// Beyond it the remaining commands are simply served the old way: slower, and
/// still correct.
const MAX_PREFETCH: usize = 64;

/// How long one rediscovery of an address suppresses the next.
///
/// Long enough to absorb the herd a single pooled-connection death produces
/// (every in-flight caller on it arrives at `rediscover_for` at once), short
/// enough that a real promotion is still learned promptly — and the control
/// plane pushes promotion hints anyway, so this is the slow path, not the
/// only one.
const REDISCOVER_DEBOUNCE: Duration = Duration::from_millis(250);

/// What `discover_master` will spend on ONE node, for the dial and for the
/// FLINTINFO reply alike (BUG-0123).
///
/// One constant for both phases on purpose. They were 3000ms and 800ms, and
/// the mismatch was invisible because only the second was written down —
/// naming a single budget makes the per-node cost readable from the code
/// rather than derived from two files.
const DISCOVER_BUDGET: Duration = Duration::from_millis(800);

/// What the re-probe gate knows about one address.
///
/// A bare `Instant` could only express "a probe STARTED at t", and the gate
/// stamped it before releasing the lock and probing. So the window bounded how
/// often a probe may BEGIN, not how many may be running — and
/// `discover_master`'s read timeout is 800 ms PER NODE across both pair
/// members, up to 6.4x this window. A caller arriving at 260 ms found the
/// window expired and started a SECOND concurrent probe, each racing a write
/// into `routing.masters`: the `addr -> none -> addr` flap this gate exists to
/// prevent, at reduced rate rather than removed (BUG-0052).
///
/// Two states instead, so "someone is probing right now" is representable:
#[derive(Debug, Clone, Copy)]
enum ProbeState {
    /// A probe is running. Every other caller for this address returns
    /// immediately, however long it takes — that is the single-flight half.
    InFlight,
    /// No probe running; the last one finished at this instant. The quiet
    /// period the 250 ms constant was always sized for.
    Idle(Instant),
}

/// May this command be put on the wire before the ones ahead of it have been
/// answered?
///
/// Conservative by construction: everything that could change how a LATER
/// command is interpreted, or that `handle` answers without ever reaching
/// `forward`, is refused. A false negative costs a round trip; a false
/// positive corrupts a client's session.
fn prefetchable(args: &[Vec<u8>], name: &[u8], replica_reads: bool) -> bool {
    let is_write = flint_commands::is_write_command(name);
    let is_read = flint_commands::is_read_command(name);
    // Families, unknown verbs, and the connection-level commands are all
    // neither, and all take paths of their own.
    if !is_write && !is_read {
        return false;
    }
    let upper = name.to_ascii_uppercase();
    // Commands `handle` answers locally or fans out itself never reach
    // `forward`, so they must not be staged as though they would. SCAN is
    // classified as a read command, so this list is load-bearing rather than
    // defensive.
    if upper.starts_with(b"FLINT")
        || matches!(
            upper.as_slice(),
            b"PING"
                | b"ECHO"
                | b"QUIT"
                | b"SCAN"
                | b"KEYS"
                | b"DBSIZE"
                | b"FLUSHALL"
                | b"FLUSHDB"
                | b"MULTI"
                | b"EXEC"
                | b"DISCARD"
                | b"WATCH"
                | b"UNWATCH"
                // Scripts: `data_command` turns an EVALSHA into an EVAL from
                // this proxy's cache and remembers every EVAL's text
                // (ADR-0051). Staged, an EVALSHA would reach a seat that may
                // never have seen the script.
                | b"EVAL"
                | b"EVALSHA"
                | b"SCRIPT"
                // The blocking pops: `handle` makes the client wait
                // (ADR-0052 D4). Staged, a seat would answer the
                // non-blocking form at once.
                | b"BLPOP"
                | b"BRPOP"
                | b"BZPOPMIN"
                | b"BZPOPMAX"
                | b"BLMOVE"
                | b"BRPOPLPUSH"
                | b"BLMPOP"
                | b"BZMPOP"
        )
    {
        return false;
    }
    // A blocking XREAD waits at the proxy as the pops do (ADR-0052 D6), and
    // so does a blocking XREADGROUP (ADR-0057 D4).
    if flint_commands::xread_blocks(args) || flint_commands::xreadgroup_blocks(args) {
        return false;
    }
    // Multi-key DEL / UNLINK / EXISTS may have to be SPLIT across pairs
    // (BUG-0179), which only `handle` does. Staged, the whole command would
    // go to its first key's pair, the bug this exists to fix.
    if matches!(upper.as_slice(), b"DEL" | b"UNLINK" | b"EXISTS" | b"TOUCH") && args.len() > 2 {
        return false;
    }
    // Likewise an MGET whose keys span slots (ADR-0048): `handle` splits it
    // per slot. Staged whole, its first key's node would refuse it with
    // CROSSSLOT.
    if upper.as_slice() == b"MGET" && spans_slots(&args[1..]) {
        return false;
    }
    if upper.as_slice() == b"JSON.MGET" && args.len() > 3 && spans_slots(&args[1..args.len() - 1]) {
        return false;
    }
    // A D7 replica read resolves its target differently and falls back to the
    // master when a replica errors. Left on the ordinary path: the fallback
    // is worth more than the batching.
    if replica_reads && is_read {
        return false;
    }
    // Needs a routable key — no-key commands go to pair 0 by a separate rule.
    route_key(args).is_some()
}

/// Stage the leading run of independent keyed commands, then flush once.
///
/// Only a PREFIX is considered. The first command that is not prefetchable
/// ends the run, because anything that changes connection state (AUTH binding
/// a namespace, MULTI opening a transaction) invalidates every assumption
/// this pass makes about the commands behind it. Real pipelines are
/// homogeneous runs, so a prefix captures essentially all of the win for a
/// fraction of the reasoning.
#[allow(clippy::too_many_arguments)]
async fn prefetch_run(
    topo: &Arc<Topology>,
    backends: &mut Option<Backends>,
    cmds: &[(Vec<Vec<u8>>, Vec<u8>)],
    ns: &[u8],
    txn_open: bool,
    replica_reads: bool,
    local_cache: bool,
    async_writes: bool,
    is_channel: bool,
) -> Vec<Prefetch> {
    let mut plan: Vec<Prefetch> = Vec::with_capacity(cmds.len());
    plan.resize_with(cmds.len(), || Prefetch::None);
    // One command cannot overlap with anything, and a channel's per-command
    // budget and an open transaction both make ordering load-bearing.
    if cmds.len() < 2 || txn_open || is_channel {
        return plan;
    }
    let mut staged = 0usize;
    // One lease per target address, held for the whole pass. Taking a fresh
    // connection per command would advance the lane's round-robin every time
    // and scatter this run across every connection in the lane — which is
    // exactly what happened when the lane widened to 8, and it cost the
    // batching the pass exists to create.
    let mut leases: HashMap<(String, apool::Lane), Rc<apool::AsyncConn>> = HashMap::new();
    // ADR-0029'S BARRIER, AND IT IS A CORRECTNESS CONDITION, NOT A TUNING
    // KNOB. This pass is the one place a client's write and its later read are
    // in flight at the same time -- everywhere else a reply is awaited before
    // the next command is read. Splitting the run across two connections would
    // let `GET k` overtake the `SET k v` in front of it and return the old
    // value: read-your-own-writes, which every client assumes and nothing here
    // would restore.
    //
    // So a run that writes at all goes on the write lane, from its FIRST
    // command, in order, on one FIFO. Only a read-only run takes the read
    // lane. The order matters in both directions: this used to keep the reads
    // AHEAD of the first write on the read lane, and the two connections were
    // flushed independently, so `GET k; SET k v` could run the SET first and
    // answer the GET with `v` (BUG-0223).
    //
    // The consequence is worth stating because it decides who benefits: a
    // pipeline that writes anything gets nothing from this, and a read-only
    // pipeline -- the common cache shape -- gets all of it.
    let lane = if cmds
        .iter()
        .take(MAX_PREFETCH)
        .take_while(|(args, _)| {
            args.first()
                .is_some_and(|name| prefetchable(args, name, replica_reads))
        })
        .any(|(args, _)| {
            args.first()
                .is_some_and(|n| flint_commands::is_write_command(n))
        }) {
        apool::Lane::Write
    } else {
        apool::Lane::Read
    };
    // A write earlier in this run. A GET behind one is answered by its seat,
    // never the near-cache: the write invalidates the cache only once its
    // reply is back, so until then the cache holds the value it replaced
    // (BUG-0223).
    let mut wrote = false;
    for (i, (args, raw)) in cmds.iter().enumerate() {
        if i >= MAX_PREFETCH {
            break;
        }
        let Some(name) = args.first() else { break };
        if !prefetchable(args, name, replica_reads) {
            break;
        }
        let is_write = flint_commands::is_write_command(name);
        let behind_a_write = wrote;
        wrote |= is_write;
        if let Some(shed) = topo.quota_gate(ns, name, is_write, false) {
            plan[i] = Prefetch::Shed(shed);
            continue;
        }
        let cacheable = !behind_a_write
            && local_cache
            && topo.cache.enabled()
            && args.len() == 2
            && args[0].eq_ignore_ascii_case(b"GET");
        if let Some(v) = cacheable.then(|| topo.cache.get(ns, &args[1])).flatten() {
            plan[i] = Prefetch::Cached(Value::Bulk(Some(v)));
            continue;
        }
        // Before the GET goes to the backend (BUG-0289).
        let fill = cacheable
            .then(|| topo.cache.fill_ticket(ns, &args[1]))
            .flatten();
        // Routing not settled (mid-failover): stop here and let `forward`'s
        // rediscovery loop do what it already does well, one command at a
        // time. Staging into an unknown topology would only queue commands
        // for a node we are about to stop believing in.
        let Some(addr) = route_key(args)
            .map(slot_for_key)
            .and_then(|s| topo.route(ns, s))
        else {
            break;
        };
        let b = backends.get_or_insert_with(|| {
            Backends::new(
                ns.to_vec(),
                topo.backend_tls.clone(),
                async_writes,
                topo.fanout_timeout,
            )
            .placed(topo.placed_pair(ns).is_some())
        });
        let lkey = (addr.clone(), lane);
        let lease = match leases.get(&lkey) {
            Some(l) => l,
            None => match b.lease(&addr, lane).await {
                // Dial failed: leave it to `forward`, which dials and retries
                // with the full failover budget.
                Err(_) => break,
                Ok(l) => leases.entry(lkey).or_insert(l),
            },
        };
        match lease.stage(raw) {
            Ok(t) => {
                plan[i] = Prefetch::InFlight(t, addr, fill);
                staged = i + 1;
            }
            // At the connection's in-flight cap, or the connection died. Stop
            // staging; the rest of the run takes the serial path, which is
            // self-limiting and so is its own backpressure.
            Err(_) => break,
        }
    }
    // ONE flush per connection, not per command: that is the batch. The whole
    // run was staged onto as few connections as it has target addresses, so a
    // 16-command pipeline to one node is one write syscall.
    //
    // A failed flush kills the connection, whose reader then fails every
    // waiter on it, so the error surfaces at collection rather than here.
    let _ = staged;
    for conn in leases.values() {
        let _ = conn.flush().await;
    }
    plan
}

#[allow(clippy::too_many_arguments)]
async fn data_command(
    topo: &Arc<Topology>,
    backends: &mut Option<Backends>,
    txn: &mut ProxyTxn,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    replica_reads: bool,
    local_cache: bool,
    async_writes: bool,
    is_channel: bool,
    prefetch: Prefetch,
    idle: &mut dyn Idle,
) -> Value {
    let in_txn = txn.open;
    let reply = data_command_inner(
        topo,
        backends,
        txn,
        ns,
        args,
        raw,
        replica_reads,
        local_cache,
        async_writes,
        is_channel,
        prefetch,
        idle,
    )
    .await;
    // ADR-0060 amendment 2: a node refused the write as under an FT index's
    // prefix, so it wrote nothing. Learn the prefix, and send this write,
    // and the ones after it, through the FT co-processor, as a proxy that
    // gets -MOVED learns the new owner.
    if !is_channel
        && !in_txn
        && let Value::Error(e) = &reply
        && let Some(prefix) = indexed_prefix(e)
        && topo.family_registered(b"FT.")
    {
        topo.learn_indexed(ns, prefix);
        return family_command_for(topo, ns, args, b"FT.").await;
    }
    reply
}

#[allow(clippy::too_many_arguments)]
async fn data_command_inner(
    topo: &Arc<Topology>,
    backends: &mut Option<Backends>,
    txn: &mut ProxyTxn,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    replica_reads: bool,
    local_cache: bool,
    async_writes: bool,
    is_channel: bool,
    prefetch: Prefetch,
    idle: &mut dyn Idle,
) -> Value {
    // Decisions the prefetch pass already took are final — re-running the
    // quota gate here would charge the tenant's bucket twice for one command.
    let prefetched = match prefetch {
        Prefetch::Shed(v) | Prefetch::Cached(v) => return v,
        Prefetch::InFlight(t, addr, fill) => Some((t, addr, fill)),
        Prefetch::None => None,
    };
    if let Some((ticket, addr, fill)) = prefetched {
        // Already gated, already a cache miss, already routed and on the
        // wire. What remains is the reply and the cache write-back.
        let b = backends.get_or_insert_with(|| {
            Backends::new(
                ns.to_vec(),
                topo.backend_tls.clone(),
                async_writes,
                topo.fanout_timeout,
            )
            .placed(topo.placed_pair(ns).is_some())
            .channel(is_channel)
        });
        let reply = null_as_array(
            args,
            forward_collect(topo, b, ns, args, raw, ticket, addr).await,
        );
        cache_writeback(topo, ns, args, &reply, local_cache, fill);
        return reply;
    }
    // Scripts (ADR-0051). A script runs on the pair that owns its keys, and
    // a seat knows only the scripts it has run, so the proxy keeps each
    // tenant's texts: an EVALSHA it knows is forwarded as the EVAL it
    // stands for, one it does not answers NOSCRIPT (every client then sends
    // the text), and SCRIPT EXISTS / FLUSH / KILL answer from here.
    let name = args
        .first()
        .map(|n| n.to_ascii_uppercase())
        .unwrap_or_default();
    let translated: Option<(Vec<Vec<u8>>, Vec<u8>)> = match name.as_slice() {
        b"EVALSHA" if args.len() >= 3 => {
            let sha = String::from_utf8_lossy(&args[1]).to_ascii_lowercase();
            let Some(text) = SCRIPTS.lookup(ns, &sha) else {
                return Value::Error("NOSCRIPT No matching script.".into());
            };
            let mut eval = args.to_vec();
            eval[0] = b"EVAL".to_vec();
            eval[1] = text;
            let frame = encode_cmd(&eval.iter().map(Vec::as_slice).collect::<Vec<_>>());
            Some((eval, frame))
        }
        b"EVAL" if args.len() >= 3 => {
            SCRIPTS.remember(ns, &flint_tls::sha1_hex(&args[1]), &args[1]);
            None
        }
        b"SCRIPT" if !txn.open => {
            let b = backends.get_or_insert_with(|| {
                Backends::new(
                    ns.to_vec(),
                    topo.backend_tls.clone(),
                    async_writes,
                    topo.fanout_timeout,
                )
                .placed(topo.placed_pair(ns).is_some())
                .channel(is_channel)
            });
            return script_command(topo, b, ns, args, raw).await;
        }
        _ => None,
    };
    let (args, raw) = match &translated {
        Some((a, f)) => (a.as_slice(), f.as_slice()),
        None => (args, raw),
    };
    let is_write = args
        .first()
        .is_some_and(|n| flint_commands::is_write_command(n));
    let is_read = args
        .first()
        .is_some_and(|n| flint_commands::is_read_command(n));
    // ADR-0010 D1 resolution order: known write → known read → registered
    // family → unknown. A command that is neither a known write nor a known
    // read, but matches a registered family prefix, takes the family path;
    // everything else — INCLUDING an unregistered unknown command, which still
    // routes to a master and earns the server's error — is untouched. That
    // equivalence is the whole safety argument for shipping the table without
    // re-validating the command surface, and the drill proves it. Checked
    // before the quota gate: a family command is charged once at admission by
    // the forward slice, not through the read/write bucket (D1).
    if !is_write
        && !is_read
        && let Some(name) = args.first()
        && topo.family_registered(name)
    {
        // A co-processor's CHANNEL must not itself issue a family command. If it
        // did, family_command would reserve a FRESH in-flight slot and mint a
        // NEW channel token with a fresh budget and deadline — so a looping or
        // buggy co-processor could re-enter the family path without bound, which
        // is exactly the runaway the D3 resource class exists to cap. The
        // channel does STORAGE (read/write); families are a client-edge verb.
        // Refuse it flatly: no slot, no token, no dial (D3).
        if is_channel {
            return Value::Error(
                "ERR family commands are not available on a co-processor channel".into(),
            );
        }
        return family_command(topo, ns, args).await;
    }
    // ADR-0060 amendment 2: a write under a prefix a node has said is an FT
    // index's goes to the FT co-processor, which writes it and indexes it.
    // Not inside a transaction, which the node refuses whole instead.
    if is_write
        && !is_channel
        && !txn.open
        && topo.indexed_covers(ns, args)
        && topo.family_registered(b"FT.")
    {
        return family_command_for(topo, ns, args, b"FT.").await;
    }
    // M5 quota gate: a shed command must not touch the cache, a backend, or
    // the bucket-bypassing fast paths. Only data commands are charged
    // (PING/ECHO/QUIT are free; they cost this proxy nothing). A CHANNEL's
    // data commands are RATE-exempt (ADR-0010 D1): the family command was
    // charged the ops/s rate once at admission, and re-charging each channel
    // write would make one VEC.SET cost an implementation-defined number of
    // tokens. They are NOT storage-exempt — a channel that writes to an
    // over-quota tenant is shed just like a direct write (quota_gate's storage
    // verdict), or the per-tenant storage cap leaks through the co-processor.
    let is_data = is_write || is_read;
    if is_data
        && let Some(name) = args.first()
        && let Some(shed) = topo.quota_gate(ns, name, is_write, is_channel)
    {
        return shed;
    }
    // Transactions come BEFORE the near-cache and the replica decision, and
    // that order is the point (ADR-0012 D7). A queued command answered from
    // the cache would never reach the node's queue, so EXEC would silently
    // skip it; a read routed to a replica would queue on a different
    // connection from the writes. Both are ruled out by handling the
    // transaction here and returning.
    {
        let b = backends.get_or_insert_with(|| {
            Backends::new(
                ns.to_vec(),
                topo.backend_tls.clone(),
                async_writes,
                topo.fanout_timeout,
            )
            .placed(topo.placed_pair(ns).is_some())
            .channel(is_channel)
        });
        // BUG-0193: a queued write reaches no `cache_writeback`, so EXEC
        // drops what the transaction's writes name, whatever EXEC answered.
        // A key dropped needlessly costs one miss; one kept serves this
        // tenant a value it has overwritten, through the proxy it wrote by.
        let caching = local_cache && topo.cache.enabled();
        let exec = args
            .first()
            .is_some_and(|n| n.eq_ignore_ascii_case(b"EXEC"));
        let written = if exec {
            std::mem::take(&mut txn.writes)
        } else {
            Vec::new()
        };
        if let Some(reply) = transaction_step(topo, b, txn, ns, args, raw).await {
            if caching
                && txn.open
                && matches!(&reply, Value::Simple(s) if s == "QUEUED")
                && args
                    .first()
                    .is_some_and(|n| flint_commands::is_write_command(n))
            {
                txn.writes.push(args.to_vec());
            }
            if caching {
                for w in &written {
                    cache_invalidate_written(topo, ns, w);
                }
            }
            return reply;
        }
    }
    // D6 near-cache: a plain GET for an opted-in tenant may answer from the
    // proxy-local cache (TTL-bounded staleness, the tenant's choice). The
    // hot-key sketch already observed the command in the connection loop,
    // so detection still sees cached reads.
    let cacheable = local_cache
        && topo.cache.enabled()
        && args.len() == 2
        && args[0].eq_ignore_ascii_case(b"GET");
    if let Some(v) = cacheable.then(|| topo.cache.get(ns, &args[1])).flatten() {
        return Value::Bulk(Some(v));
    }
    // Before the GET goes to the backend (BUG-0289).
    let fill = cacheable
        .then(|| topo.cache.fill_ticket(ns, &args[1]))
        .flatten();
    // D7: route to a replica only if the tenant opted in AND this is a read
    // (writes stay on the master).
    let read_replica = replica_reads
        && args
            .first()
            .is_some_and(|n| flint_commands::is_read_command(n));
    let b = backends.get_or_insert_with(|| {
        Backends::new(
            ns.to_vec(),
            topo.backend_tls.clone(),
            async_writes,
            topo.fanout_timeout,
        )
        .placed(topo.placed_pair(ns).is_some())
        .channel(is_channel)
    });
    let reply = null_as_array(
        args,
        handle(topo, b, ns, args, raw, read_replica, idle).await,
    );
    cache_writeback(topo, ns, args, &reply, local_cache, fill);
    reply
}

/// RESP3 has one null and the backend hop speaks it, so a seat's null ARRAY
/// arrives as `Value::Null`, which a RESP2 client would read as a null bulk.
/// The commands whose null is an array get it back, as EXEC's does in
/// `transaction_step` (BUG-0215), whether or not the command was pipelined
/// (BUG-0224).
fn null_as_array(args: &[Vec<u8>], reply: Value) -> Value {
    match reply {
        Value::Null if flint_resp::null_is_array(args) => Value::Array(None),
        other => other,
    }
}

/// Each tenant's Lua script texts, by SHA1 (ADR-0051). Bounded per tenant
/// and in all (`flint_commands::scripts`); past a bound the oldest go, and
/// the client resends one it needs.
static SCRIPTS: flint_commands::scripts::ScriptCache = flint_commands::scripts::ScriptCache::new();

/// `SCRIPT`, outside a transaction, over this tenant's texts. LOAD must
/// know the text compiles, which only a seat can say, so it is forwarded
/// (to pair 0, as any keyless command) and remembered when it does.
async fn script_command(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
) -> Value {
    let sub = args
        .get(1)
        .map(|s| s.to_ascii_uppercase())
        .unwrap_or_default();
    match sub.as_slice() {
        b"LOAD" if args.len() == 3 => {
            let reply = forward(topo, backends, ns, args, raw, false).await;
            if let Value::Bulk(Some(sha)) = &reply {
                SCRIPTS.remember(ns, &String::from_utf8_lossy(sha), &args[2]);
            }
            reply
        }
        b"EXISTS" if args.len() >= 3 => Value::Array(Some(
            args[2..]
                .iter()
                .map(|s| {
                    let sha = String::from_utf8_lossy(s).to_ascii_lowercase();
                    Value::Integer(SCRIPTS.lookup(ns, &sha).is_some() as i64)
                })
                .collect(),
        )),
        b"FLUSH"
            if args.len() == 2
                || (args.len() == 3
                    && (args[2].eq_ignore_ascii_case(b"ASYNC")
                        || args[2].eq_ignore_ascii_case(b"SYNC"))) =>
        {
            SCRIPTS.flush(ns);
            Value::Simple("OK".into())
        }
        // A script is stopped by its seat's time limit, never by SCRIPT KILL.
        b"KILL" if args.len() == 2 => {
            Value::Error("NOTBUSY No scripts in execution right now.".into())
        }
        // Arity and unknown subcommands: the seat's own replies.
        _ => forward(topo, backends, ns, args, raw, false).await,
    }
}

/// Cache write-back for one completed data command: store a fresh GET reply,
/// and drop whatever a write just changed.
///
/// Shared by the ordinary path and the prefetched one, which must not
/// diverge: a prefetched write that skipped invalidation would leave this
/// proxy serving its own stale value, breaking read-your-own-writes for the
/// client that issued it.
fn cache_writeback(
    topo: &Arc<Topology>,
    ns: &[u8],
    args: &[Vec<u8>],
    reply: &Value,
    local_cache: bool,
    fill: Option<cache::FillTicket>,
) {
    if let Some(ticket) = fill
        && let Value::Bulk(Some(v)) = reply
    {
        topo.cache.put_filled(ns, &args[1], v, ticket);
    }
    // A write through THIS proxy invalidates its local entries —
    // read-your-own-writes through one proxy. (A write through another
    // proxy is seen here only after the TTL: the contract.)
    if local_cache
        && topo.cache.enabled()
        && args
            .first()
            .is_some_and(|n| flint_commands::is_write_command(n))
    {
        cache_invalidate_written(topo, ns, args);
    }
}

/// Drop this proxy's near-cache entries for what the write `args` changed:
/// each key it writes, or more when it cannot say which. Also run at EXEC
/// for every write the transaction queued (BUG-0193).
fn cache_invalidate_written(topo: &Topology, ns: &[u8], args: &[Vec<u8>]) {
    match args[0].to_ascii_uppercase().as_slice() {
        b"DEL" | b"UNLINK" => {
            for k in &args[1..] {
                topo.cache.invalidate(ns, k);
            }
        }
        // A script writes keys in its KEYS' slot, never its text, and
        // not only the keys it declared (ADR-0052 D2): every entry of
        // that slot goes. A script that declares none may write none.
        b"EVAL" | b"EVALSHA" => {
            if topo.placed_pair(ns).is_some() {
                // A placed tenant's script may write any key it has, in
                // any slot (ADR-0053).
                topo.cache.invalidate_ns(ns);
            } else if let Some(first) = flint_commands::eval_keys(args).unwrap_or_default().first()
            {
                topo.cache.invalidate_slot(ns, slot_for_key(first));
            }
        }
        // MSET k1 v1 k2 v2 ...: EVERY written key (odd indices) must
        // drop, or a cached later key would keep serving its old value
        // through this proxy — the read-your-own-writes contract.
        b"MSET" => {
            for k in args[1..].iter().step_by(2) {
                topo.cache.invalidate(ns, k);
            }
        }
        // JSON.MSET k1 path v1 k2 path v2 ...: every key leading a triple
        // (ADR-0055). The cache holds only GET replies, so this is the
        // same read-your-own-writes hygiene as MSET's.
        b"JSON.MSET" => {
            for k in args[1..].iter().step_by(3) {
                topo.cache.invalidate(ns, k);
            }
        }
        // COPY src dst [REPLACE]: the DESTINATION is the key that
        // changed. The default arm below drops args[1], which for COPY
        // is the SOURCE — nothing wrote it, while a cached destination
        // would go on serving its pre-copy value through this proxy.
        b"COPY" => {
            if let Some(k) = args.get(2) {
                topo.cache.invalidate(ns, k);
            }
        }
        // BITOP op dst src...: the destination, args[2]. The default arm
        // would drop args[1], the operator, and leave a cached destination
        // serving its value from before the BITOP.
        b"BITOP" => {
            if let Some(k) = args.get(2) {
                topo.cache.invalidate(ns, k);
            }
        }
        // RENAME / RENAMENX: BOTH keys change — the source ceases to
        // exist and the destination takes its value. Dropping only one
        // leaves the other answering from before the rename, so a
        // cached source would resurrect a key that is now gone. LMOVE
        // and RPOPLPUSH change both keys too.
        b"RENAME" | b"RENAMENX" | b"LMOVE" | b"RPOPLPUSH" | b"BLMOVE" | b"BRPOPLPUSH"
        | b"SMOVE" => {
            for k in args[1..].iter().take(2) {
                topo.cache.invalidate(ns, k);
            }
        }
        // GEORADIUS ... STORE dst: the destination, among its options.
        b"GEORADIUS" | b"GEORADIUSBYMEMBER" => {
            for k in flint_commands::georadius_store_keys(args) {
                topo.cache.invalidate(ns, k);
            }
        }
        b"FLUSHALL" | b"FLUSHDB" => topo.cache.invalidate_ns(ns),
        _ => {
            if let Some(k) = args.get(1) {
                topo.cache.invalidate(ns, k);
            }
        }
    }
}

/// One in-flight keyspace SCAN session THROUGH this proxy: which master
/// the session is currently draining and that master's own cursor. The
/// proxy iterates masters one at a time (a node's cursor table lives on
/// that node, so a session must not bounce between nodes — SCAN is pinned
/// to masters and never takes the replica-read path). Bounded + TTL'd like
/// the node table; namespace-scoped like the node table.
struct ProxyScanCursor {
    ns: Vec<u8>,
    master_idx: usize,
    master: String,
    node_cursor: u64,
    at: std::time::Instant,
}

const PSCAN_TTL: std::time::Duration = std::time::Duration::from_secs(120);
const PSCAN_CAP: usize = 1024;
static NEXT_PSCAN_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn pscan_cursors() -> &'static Mutex<HashMap<u64, ProxyScanCursor>> {
    static TABLE: std::sync::OnceLock<Mutex<HashMap<u64, ProxyScanCursor>>> =
        std::sync::OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// SCAN through the proxy: drain master 0's keyspace via its own SCAN,
/// then master 1's, … — the client sees ONE cursor stream over the whole
/// group. MATCH/COUNT/TYPE pass through verbatim; only the cursor argument
/// is rewritten per hop. Failover mid-scan invalidates the session (the
/// dead master held its cursor state): the client gets "ERR invalid
/// cursor" and restarts — Redis's weak scan guarantee, stated honestly.
/// The largest `KEYS` reply the proxy assembles (ADR-0050). Past it the call
/// is refused with an error naming SCAN, so one pattern cannot hold a whole
/// keyspace in the proxy's memory.
const KEYS_REPLY_CAP: usize = 100_000;

/// `KEYS pattern`, answered from `SCAN` (ADR-0050).
///
/// Excluded until then because upstream's KEYS blocks a single-threaded
/// server for its whole run. Here no node runs a KEYS: each master of the
/// tenant's pairs is walked with `SCAN cursor MATCH pattern COUNT 1000` to its
/// end, on this client's own slow-path connection, as `scan_forward` walks it
/// one page at a time. What it costs is one pass of the tenant's keyspace per
/// call. Frameworks send it to clear a namespace (Flask-Caching's `clear()`,
/// Spring's `RedisCacheManager` on its default settings), and a tenant's
/// keyspace is exactly that.
///
/// A master that cannot be reached fails the call: an answer missing a
/// pair's keys would read as those keys not existing.
async fn keys_forward(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    _ns: &[u8],
    args: &[Vec<u8>],
) -> Value {
    if args.len() != 2 {
        return Value::Error("ERR wrong number of arguments for 'keys' command".into());
    }
    let mut masters: Vec<Option<String>> = Vec::new();
    for view in &topo.clusters {
        match view.routing.read() {
            Ok(r) => masters.extend(r.masters.clone()),
            Err(_) => return Value::Error("ERR topology lock".into()),
        }
    }
    let mut out: Vec<Value> = Vec::new();
    for master in masters {
        let Some(master) = master else {
            return Value::Error("ERR a pair has no reachable master".into());
        };
        let mut cursor = b"0".to_vec();
        loop {
            let parts: Vec<&[u8]> = vec![b"SCAN", &cursor, b"MATCH", &args[1], b"COUNT", b"1000"];
            let frame = encode_cmd(&parts);
            let reply = match backends.call_slow(&master, &frame).await {
                Ok(v) => v,
                Err(e) => return Value::Error(format!("ERR keys: scan of {master}: {e}")),
            };
            let (next, keys) = match reply {
                Value::Array(Some(mut p)) if p.len() == 2 => {
                    let keys = p.pop().unwrap_or(Value::Array(Some(Vec::new())));
                    match (p.pop(), keys) {
                        (Some(Value::Bulk(Some(c))), Value::Array(Some(k))) => (c, k),
                        _ => return Value::Error("ERR keys: scan reply shape".into()),
                    }
                }
                Value::Error(e) => return Value::Error(e),
                other => return Value::Error(format!("ERR keys: scan reply shape: {other:?}")),
            };
            out.extend(keys);
            if out.len() > KEYS_REPLY_CAP {
                return Value::Error(format!(
                    "ERR KEYS matched more than {KEYS_REPLY_CAP} keys; use SCAN to walk them"
                ));
            }
            if next == b"0" {
                break;
            }
            cursor = next;
        }
    }
    Value::Array(Some(out))
}

async fn scan_forward(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
) -> Value {
    if args.len() < 2 {
        return Value::Error("ERR wrong number of arguments for 'scan' command".into());
    }
    let Some(cursor_in) = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    else {
        return Value::Error("ERR invalid cursor".into());
    };
    // Masters, in pair order (the fan_out collection shape).
    let mut masters: Vec<Option<String>> = Vec::new();
    for view in &topo.clusters {
        match view.routing.read() {
            Ok(r) => masters.extend(r.masters.clone()),
            Err(_) => return Value::Error("ERR topology lock".into()),
        }
    }
    let (master_idx, master, node_cursor) = if cursor_in == 0 {
        match masters.first() {
            Some(Some(m)) => (0usize, m.clone(), 0u64),
            _ => return Value::Error("ERR a pair has no reachable master".into()),
        }
    } else {
        let Ok(mut map) = pscan_cursors().lock() else {
            return Value::Error("ERR cursor table lock".into());
        };
        let state = match map.get(&cursor_in) {
            Some(c) if c.ns == ns => (c.master_idx, c.master.clone(), c.node_cursor),
            _ => return Value::Error("ERR invalid cursor".into()),
        };
        // Topology moved under the session (failover, expansion re-slotting
        // the index): the recorded master no longer sits at the recorded
        // seat. Its node-side cursor died with it — retire the session and
        // tell the client honestly rather than resume against a different
        // node's keyspace.
        if masters.get(state.0).and_then(|m| m.as_ref()) != Some(&state.1) {
            map.remove(&cursor_in);
            return Value::Error("ERR invalid cursor".into());
        }
        state
    };
    // Forward with only the cursor rewritten.
    let mut fwd = args.to_vec();
    fwd[1] = node_cursor.to_string().into_bytes();
    let frame = Value::Array(Some(
        fwd.into_iter().map(|a| Value::Bulk(Some(a))).collect(),
    ));
    let mut out = Vec::new();
    encode(&frame, &mut out);
    // O(keys) class: a SCAN step is bounded by COUNT in ROWS RETURNED, not in
    // rows EXAMINED — a cursor walking a mostly-expired or heavily-filtered
    // region does arbitrary work for one page. Same budget as DBSIZE.
    let reply = match backends.call_slow(&master, &out).await {
        Ok(v) => v,
        Err(e) => return Value::Error(format!("ERR scan forward to {master}: {e}")),
    };
    let Value::Array(Some(mut parts)) = reply else {
        return match reply {
            Value::Error(e) => Value::Error(e),
            other => Value::Error(format!("ERR scan reply shape: {other:?}")),
        };
    };
    if parts.len() != 2 {
        return Value::Error("ERR scan reply shape".into());
    }
    let keys = parts.pop().unwrap_or(Value::Array(Some(Vec::new())));
    let node_next: u64 = match &parts[0] {
        Value::Bulk(Some(c)) => match std::str::from_utf8(c).ok().and_then(|s| s.parse().ok()) {
            Some(n) => n,
            None => return Value::Error("ERR scan reply cursor".into()),
        },
        _ => return Value::Error("ERR scan reply shape".into()),
    };
    // Next session state: same master continues, or advance to the next
    // pair's master with a fresh node cursor, or the group is exhausted.
    let next_state = if node_next != 0 {
        Some((master_idx, master, node_next))
    } else {
        masters
            .get(master_idx + 1)
            .and_then(|m| m.clone().map(|m| (master_idx + 1, m, 0u64)))
    };
    let Ok(mut map) = pscan_cursors().lock() else {
        return Value::Error("ERR cursor table lock".into());
    };
    let proxy_next = match next_state {
        Some((idx, m, nc)) => {
            let now = std::time::Instant::now();
            map.retain(|_, c| now.duration_since(c.at) < PSCAN_TTL);
            let id = if cursor_in != 0 {
                cursor_in
            } else {
                if map.len() >= PSCAN_CAP
                    && let Some((&oldest, _)) = map.iter().min_by_key(|(_, c)| c.at)
                {
                    map.remove(&oldest);
                }
                NEXT_PSCAN_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            };
            map.insert(
                id,
                ProxyScanCursor {
                    ns: ns.to_vec(),
                    master_idx: idx,
                    master: m,
                    node_cursor: nc,
                    at: now,
                },
            );
            id
        }
        None => {
            map.remove(&cursor_in);
            0
        }
    };
    Value::Array(Some(vec![
        Value::Bulk(Some(proxy_next.to_string().into_bytes())),
        keys,
    ]))
}

/// `INFO [section ...]`, answered by the proxy itself (BUG-0176).
///
/// ioredis, the Node client the tenant guide shows, sends `INFO` before its
/// first command by default (`enableReadyCheck`) and treats any error but
/// NOPERM as fatal: it disconnects and tries again, forever. `INFO` used to be
/// forwarded to pair 0's master, which does not implement it, so the guide's
/// own sample never connected. Measured with ioredis 5.11.1.
///
/// Built here and not asked of a seat, because the proxy is the tenant
/// boundary: a seat's figures are shared by every tenant on its pair, and the
/// fleet-wide counters are the operator's (`PROXYSTATS`).
///
/// Minimal on purpose. `loading:0` is the field ioredis reads, and it is true
/// by construction: a proxy that answers is serving. Redis's field names where
/// Redis has one, `flint_` where it does not; clients parse by name.
///
/// `redis_version` is `REDIS_COMPAT_VERSION`, the value Valkey reports
/// (ADR-0052 D1): the version clients gate features on. rq refuses to enqueue
/// and BullMQ to start without one. It is not a promise of every command of
/// that release: `docs/command-support.md` lists what Flint serves.
///
/// Sections follow Redis: none, `default`, `all` or `everything` means every
/// section; otherwise only the ones named, case-insensitively, and a name this
/// proxy does not have contributes nothing rather than an error.
///
/// `maxmemory_policy`, in the memory section, is `policy` (BUG-0192): what
/// `eviction_policy` learned from the tenant's seat. Sidekiq reads it and
/// warns that its data will be evicted unless it says `noeviction`. When the
/// seat could not say, the section is left out rather than guessed.
fn info_reply(sections: &[Vec<u8>], version: &str, policy: Option<&str>) -> Value {
    let mut all: Vec<(&str, String)> = vec![
        (
            "server",
            format!(
                "# Server\r\nredis_version:{REDIS_COMPAT_VERSION}\r\nredis_mode:standalone\r\n\
                 flint_version:{version}\r\n"
            ),
        ),
        ("persistence", "# Persistence\r\nloading:0\r\n".to_string()),
    ];
    if let Some(policy) = policy {
        all.push((
            "memory",
            format!("# Memory\r\nmaxmemory_policy:{policy}\r\n"),
        ));
    }
    let body = all
        .iter()
        .filter(|(name, _)| info_wants(sections, name))
        .map(|(_, text)| text.as_str())
        .collect::<Vec<_>>()
        .join("\r\n");
    Value::Bulk(Some(body.into_bytes()))
}

/// Whether `INFO sections...` asks for the section `name`.
fn info_wants(sections: &[Vec<u8>], name: &str) -> bool {
    sections.is_empty()
        || sections.iter().any(|s| {
            let s = String::from_utf8_lossy(s).to_ascii_lowercase();
            matches!(s.as_str(), "default" | "all" | "everything") || s == name
        })
}

/// This tenant's `maxmemory_policy` (BUG-0192). Flint evicts nothing from a
/// namespace unless its seats declare it evictable, so the answer is
/// `noeviction` unless the master of the tenant's pair lists the namespace in
/// its `evictable_ns`. An evictable one is `allkeys-lru`: any of its keys may
/// go, and that is the nearest name Redis has for Flint's S3-FIFO evictor.
/// `None` when that master does not answer, or does not say.
async fn eviction_policy(
    topo: &Topology,
    backends: &mut Backends,
    ns: &[u8],
) -> Option<&'static str> {
    let master = topo.keyless_route(ns)?;
    let mut out = Vec::new();
    encode(
        &Value::Array(Some(vec![Value::Bulk(Some(b"FLINTINFO".to_vec()))])),
        &mut out,
    );
    let Ok(Value::Bulk(Some(raw))) = backends.call(&master, &out, apool::Lane::Read).await else {
        return None;
    };
    policy_from_flintinfo(&raw, ns)
}

/// `eviction_policy`'s reading of a seat's FLINTINFO.
fn policy_from_flintinfo(raw: &[u8], ns: &[u8]) -> Option<&'static str> {
    let text = String::from_utf8_lossy(raw);
    let listed = text
        .split(['\r', '\n'])
        .find_map(|l| l.strip_prefix("evictable_ns:"))?;
    let evictable = listed.split(',').any(|n| n.as_bytes() == ns);
    Some(if evictable {
        "allkeys-lru"
    } else {
        "noeviction"
    })
}

/// The id the next client connection is given (`CLIENT ID`). Per proxy
/// process, as upstream's is per server.
static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

/// One client connection as `CLIENT` reports it (BUG-0183).
///
/// `CLIENT` was unknown, and three mainstream clients treat that as fatal
/// when they are configured with a connection name: redis-py's
/// `client_name=` and go-redis's `ClientName` fail on `CLIENT SETNAME`, and
/// node-redis's `name` never finishes connecting. The proxy answers for the
/// caller's OWN connection only. `CLIENT LIST`, `KILL`, `PAUSE` and the rest
/// stay unavailable: a connection list at the proxy would show other
/// tenants.
struct ClientConn {
    id: u64,
    name: Option<Vec<u8>>,
    lib_name: Option<Vec<u8>>,
    lib_ver: Option<Vec<u8>>,
}

/// Upstream's refusal of a connection name `valid_client_attr` rejects.
const CLIENT_NAME_INVALID: &str =
    "ERR Client names cannot contain spaces, newlines or special characters.";

/// Upstream's rule for a client name or library attribute: printable ASCII
/// with no space.
fn valid_client_attr(v: &[u8]) -> bool {
    v.iter().all(|&b| (b'!'..=b'~').contains(&b))
}

impl ClientConn {
    fn new() -> Self {
        Self {
            id: NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            name: None,
            lib_name: None,
            lib_ver: None,
        }
    }

    /// `CLIENT <subcommand> ...`, `args[0]` being `CLIENT`.
    fn command(&mut self, args: &[Vec<u8>], proto: flint_resp::Proto) -> Value {
        let sub = args
            .get(1)
            .map(|s| s.to_ascii_uppercase())
            .unwrap_or_default();
        let arity = |name: &str| {
            Value::Error(format!(
                "ERR wrong number of arguments for 'client|{name}' command"
            ))
        };
        let text = |v: &Option<Vec<u8>>| {
            String::from_utf8_lossy(v.as_deref().unwrap_or_default()).into_owned()
        };
        match sub.as_slice() {
            b"SETNAME" if args.len() == 3 => {
                if !valid_client_attr(&args[2]) {
                    return Value::Error(CLIENT_NAME_INVALID.into());
                }
                // An empty name clears it, as upstream.
                self.name = (!args[2].is_empty()).then(|| args[2].clone());
                Value::Simple("OK".into())
            }
            b"SETNAME" => arity("setname"),
            b"GETNAME" if args.len() == 2 => Value::Bulk(self.name.clone()),
            b"GETNAME" => arity("getname"),
            b"ID" if args.len() == 2 => Value::Integer(self.id as i64),
            b"ID" => arity("id"),
            b"SETINFO" if args.len() == 4 => {
                let attr = args[2].to_ascii_uppercase();
                let slot = match attr.as_slice() {
                    b"LIB-NAME" => &mut self.lib_name,
                    b"LIB-VER" => &mut self.lib_ver,
                    _ => {
                        return Value::Error(format!(
                            "ERR Unrecognized option '{}'",
                            String::from_utf8_lossy(&args[2])
                        ));
                    }
                };
                if !valid_client_attr(&args[3]) {
                    return Value::Error(format!(
                        "ERR {} cannot contain spaces, newlines or special characters.",
                        String::from_utf8_lossy(&args[2]).to_ascii_lowercase()
                    ));
                }
                *slot = (!args[3].is_empty()).then(|| args[3].clone());
                Value::Simple("OK".into())
            }
            b"SETINFO" => arity("setinfo"),
            // Upstream's line, reduced to the fields that are about this
            // connection and true at the proxy.
            b"INFO" if args.len() == 2 => Value::Bulk(Some(
                format!(
                    "id={} name={} db=0 resp={} lib-name={} lib-ver={}\n",
                    self.id,
                    text(&self.name),
                    proto.version(),
                    text(&self.lib_name),
                    text(&self.lib_ver),
                )
                .into_bytes(),
            )),
            b"INFO" => arity("info"),
            _ => Value::Error(format!(
                "ERR unknown subcommand '{}'. Try CLIENT HELP.",
                String::from_utf8_lossy(args.get(1).map(|s| s.as_slice()).unwrap_or_default())
            )),
        }
    }
}

/// Group `keys` by the master each routes to, in first-seen order. Pure, so
/// the grouping is a unit test; `route` is `Topology::route` in production.
fn group_by_owner(
    keys: &[Vec<u8>],
    route: impl Fn(&[u8]) -> Option<String>,
) -> Vec<(Option<String>, Vec<Vec<u8>>)> {
    let mut groups: Vec<(Option<String>, Vec<Vec<u8>>)> = Vec::new();
    for k in keys {
        let owner = route(k);
        match groups.iter_mut().find(|(o, _)| *o == owner) {
            Some((_, ks)) => ks.push(k.clone()),
            None => groups.push((owner, vec![k.clone()])),
        }
    }
    groups
}

/// A multi-key `DEL`, `UNLINK` or `EXISTS` whose keys live on more than one
/// pair (BUG-0179).
///
/// These were forwarded whole to the FIRST key's pair, like every multi-key
/// command. Unlike MGET and MSET (BUG-0053), the server checks no slot for
/// them, so the other pair's keys were answered by a node that does not hold
/// them: `DEL a b` deleted `a`, left `b`, and said 1; `EXISTS a b` said 1.
/// The near-cache had already dropped `b`, so the next `GET b` fetched the
/// value the caller had just deleted. Framework cache stores invalidate this
/// way (`delete_many`, `delete_multi`).
///
/// Split rather than refused. Refusing would break every single-pair fleet,
/// where these have always answered correctly, and the three are per key: a
/// count summed over pairs is the count. Keys on one pair (every single-pair
/// fleet, and any colocated set) take the unchanged path. What a split cannot
/// give is ONE atomic step across pairs: a reader racing a split `DEL` can
/// see one pair's keys gone and another's not yet, as with a Redis Cluster
/// client splitting the same call. An error from any pair is returned as-is;
/// groups sent before it have taken effect.
async fn split_by_owner(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    read_replica: bool,
) -> Value {
    let groups = group_by_owner(&args[1..], |k| topo.route(ns, slot_for_key(k)));
    if groups.len() <= 1 {
        return forward(topo, backends, ns, args, raw, read_replica).await;
    }
    let mut total = 0i64;
    for (_, keys) in groups {
        let mut sub = Vec::with_capacity(keys.len() + 1);
        sub.push(args[0].clone());
        sub.extend(keys);
        let parts: Vec<&[u8]> = sub.iter().map(|p| p.as_slice()).collect();
        let frame = encode_cmd(&parts);
        match forward(topo, backends, ns, &sub, &frame, read_replica).await {
            Value::Integer(n) => total += n,
            other => return other,
        }
    }
    Value::Integer(total)
}

/// Do these keys hash to more than one slot?
fn spans_slots(keys: &[Vec<u8>]) -> bool {
    let mut slots = keys.iter().map(|k| slot_for_key(k));
    let first = slots.next();
    slots.any(|s| Some(s) != first)
}

/// Group an MGET's keys by hash slot, in first-seen order. Each group holds
/// the POSITIONS of its keys in the caller's command, so every value can go
/// back where it was asked for, and a key named twice is asked for twice.
fn group_by_slot(keys: &[Vec<u8>]) -> Vec<(u16, Vec<usize>)> {
    let mut index: HashMap<u16, usize> = HashMap::new();
    let mut groups: Vec<(u16, Vec<usize>)> = Vec::new();
    for (i, k) in keys.iter().enumerate() {
        let slot = slot_for_key(k);
        let g = *index.entry(slot).or_insert_with(|| {
            groups.push((slot, Vec::new()));
            groups.len() - 1
        });
        groups[g].1.push(i);
    }
    groups
}

/// Put the per-slot replies of a split MGET back in the caller's order.
///
/// Every group must answer with exactly one value per key it was asked for.
/// Anything else, an error above all, is the answer to the whole call: a
/// pair that could not be read must fail the MGET, not leave holes that the
/// caller would read as nil, which is to say as a cache miss.
fn assemble_mget(n: usize, groups: &[(u16, Vec<usize>)], replies: Vec<Value>) -> Value {
    let mut out: Vec<Option<Value>> = Vec::with_capacity(n);
    out.resize_with(n, || None);
    for ((_, positions), reply) in groups.iter().zip(replies) {
        match reply {
            Value::Array(Some(items)) if items.len() == positions.len() => {
                for (&p, v) in positions.iter().zip(items) {
                    out[p] = Some(v);
                }
            }
            Value::Error(e) => return Value::Error(e),
            other => {
                return Value::Error(format!(
                    "ERR split MGET: a backend answered {other:?} for {} keys",
                    positions.len()
                ));
            }
        }
    }
    match out.into_iter().collect::<Option<Vec<Value>>>() {
        Some(values) => Value::Array(Some(values)),
        None => Value::Error("ERR split MGET: a key was left unanswered".into()),
    }
}

/// An `MGET` whose keys hash to more than one slot (ADR-0048).
///
/// The server refuses those with CROSSSLOT (BUG-0053), and it is right to: a
/// node asked for a key it does not hold answers nil. But Flint presents one
/// standalone server, so no client knows to colocate its keys, and a framework
/// cache store's multi-read (Rails' `read_multi`) was refused on every call and
/// silently read as all misses.
///
/// So the proxy sends one MGET per slot, each of which the node still checks,
/// and puts the values back in the caller's order. Keys in one slot take the
/// unchanged path. The per-slot MGETs are staged on each pair's read-lane
/// connection and flushed once per connection, as `prefetch_run` does, so a
/// read over many slots costs about one round trip per pair rather than one
/// per slot; each reply is collected through `forward_collect`, which hands
/// MOVED, a dead connection or a failover to `forward`. A replica-reading
/// tenant's groups go through `forward` one at a time instead, keeping its
/// fall-back to the master.
///
/// What the caller gives up is the single snapshot: a reader racing an MSET
/// can see some slots before it and some after, as with a Redis Cluster
/// client splitting the same call. MSET itself is NOT split: its atomicity is
/// its contract. A transaction never reaches here (`transaction_step` runs
/// first), so a queued MGET is still refused across slots.
///
/// `JSON.MGET key [key ...] path` splits the same way (ADR-0055): its last
/// argument is the path, which every per-slot command repeats. JSON.MSET,
/// like MSET, is not split.
async fn split_mget(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    read_replica: bool,
) -> Value {
    let trail = usize::from(args[0].eq_ignore_ascii_case(b"JSON.MGET"));
    let (keys, tail) = args[1..].split_at(args.len() - 1 - trail);
    let groups = group_by_slot(keys);
    if groups.len() <= 1 {
        return forward(topo, backends, ns, args, raw, read_replica).await;
    }
    let subs: Vec<(Vec<Vec<u8>>, Vec<u8>)> = groups
        .iter()
        .map(|(_, positions)| {
            let mut sub = Vec::with_capacity(positions.len() + 1 + trail);
            sub.push(args[0].clone());
            sub.extend(positions.iter().map(|&p| keys[p].clone()));
            sub.extend(tail.iter().cloned());
            let parts: Vec<&[u8]> = sub.iter().map(|p| p.as_slice()).collect();
            let frame = encode_cmd(&parts);
            (sub, frame)
        })
        .collect();
    let mut replies = Vec::with_capacity(subs.len());
    if read_replica {
        for (sub, frame) in &subs {
            replies.push(forward(topo, backends, ns, sub, frame, true).await);
        }
        return assemble_mget(keys.len(), &groups, replies);
    }
    // Stage a prefix: a slot with no known master, or a connection that
    // cannot be had, ends it, and the rest go through `forward` one at a time
    // with its full rediscovery budget.
    let mut leases: HashMap<String, Rc<apool::AsyncConn>> = HashMap::new();
    let mut staged = Vec::with_capacity(subs.len());
    for ((slot, _), (_, frame)) in groups.iter().zip(&subs) {
        let Some(addr) = topo.route(ns, *slot) else {
            break;
        };
        let conn = match leases.get(&addr) {
            Some(c) => c.clone(),
            None => match backends.lease(&addr, apool::Lane::Read).await {
                Ok(c) => leases.entry(addr.clone()).or_insert(c).clone(),
                Err(_) => break,
            },
        };
        match conn.stage(frame) {
            Ok(rx) => staged.push((rx, addr)),
            Err(_) => break,
        }
    }
    for conn in leases.values() {
        let _ = conn.flush().await;
    }
    // Collected in staging order, every one of them, before any reply is
    // judged: an error in one group must not strand the tickets behind it.
    let n_staged = staged.len();
    for ((rx, addr), (sub, frame)) in staged.into_iter().zip(&subs) {
        replies.push(forward_collect(topo, backends, ns, sub, frame, rx, addr).await);
    }
    for (sub, frame) in &subs[n_staged..] {
        replies.push(forward(topo, backends, ns, sub, frame, false).await);
    }
    assemble_mget(keys.len(), &groups, replies)
}

/// How a blocking pop waits between rounds (ADR-0052 D4).
trait Idle {
    /// Wait for up to `d`. False when the client has gone: the pop ends
    /// then, rather than take an element for no one.
    fn wait(&mut self, d: Duration) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>>;
}

/// The client connection's own waiter: the wait races a read of the
/// client's socket. End of stream means the client left. Bytes mean it
/// pipelined behind the pop; they are kept for the connection loop, which
/// decodes them once the pop has answered (`read_ahead`), as Redis runs
/// them after the blocked command.
///
/// Only the WAIT watches the socket, never an attempt in flight, so a pop a
/// seat has already made is never abandoned mid-reply.
struct ClientWatch<'a, S> {
    stream: &'a mut S,
    buf: &'a mut Vec<u8>,
    read_ahead: &'a mut bool,
}

impl<S: tokio::io::AsyncRead + Unpin + Send> Idle for ClientWatch<'_, S> {
    fn wait(&mut self, d: Duration) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            let until = tokio::time::Instant::now() + d;
            let mut chunk = [0u8; 4096];
            loop {
                // Past the query buffer's bound, stop reading: the client
                // has its reply to wait for before it may send more.
                if self.buf.len() >= MAX_QUERY_BUF {
                    tokio::time::sleep_until(until).await;
                    return true;
                }
                tokio::select! {
                    _ = tokio::time::sleep_until(until) => return true,
                    got = self.stream.read(&mut chunk) => match got {
                        Ok(0) | Err(_) => return false,
                        Ok(n) => {
                            self.buf.extend_from_slice(&chunk[..n]);
                            *self.read_ahead = true;
                        }
                    },
                }
            }
        })
    }
}

/// A plain timer, for a caller with no client socket to watch.
#[cfg(test)]
struct Sleep;

#[cfg(test)]
impl Idle for Sleep {
    fn wait(&mut self, d: Duration) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            tokio::time::sleep(d).await;
            true
        })
    }
}

/// The first wait between rounds of a blocking pop, and the most a wait
/// grows to (ADR-0052 D4). A wait doubles from the first to the cap, so an
/// element pushed to an idle queue is taken within about `BLOCK_POLL_MAX`,
/// and an idle blocked client costs one attempt per key per `BLOCK_POLL_MAX`.
const BLOCK_POLL_FIRST: Duration = Duration::from_millis(1);
const BLOCK_POLL_MAX: Duration = Duration::from_millis(20);

/// The attempts `blocking_pop` makes each round, each with its frame: one
/// key each, or the whole command as one. BLMPOP's and BZMPOP's keys are
/// the count at `args[2]` when it parses and names keys that are there, with
/// the direction after them. That count is the client's, so it is compared
/// with what is there and never added to: `3 + n` wrapped for a count near
/// `usize::MAX`, passed the check, and panicked the slice (BUG-0278).
fn pop_attempts(args: &[Vec<u8>], raw: &[u8]) -> Vec<(Vec<Vec<u8>>, Vec<u8>)> {
    let name = args[0].to_ascii_uppercase();
    let moves = matches!(name.as_slice(), b"BLMOVE" | b"BRPOPLPUSH");
    let mpop = matches!(name.as_slice(), b"BLMPOP" | b"BZMPOP");
    let mpop_keys = mpop
        .then(|| {
            std::str::from_utf8(args.get(2)?)
                .ok()?
                .parse::<usize>()
                .ok()
        })
        .flatten()
        .filter(|&n| n > 1 && n < args.len().saturating_sub(3));
    if let Some(n) = mpop_keys {
        args[3..3 + n]
            .iter()
            .map(|k| {
                let mut one = vec![args[0].clone(), args[1].clone(), b"1".to_vec(), k.clone()];
                one.extend(args[3 + n..].iter().cloned());
                let frame = encode_cmd(&one.iter().map(Vec::as_slice).collect::<Vec<_>>());
                (one, frame)
            })
            .collect()
    } else if moves || mpop || args.len() <= 3 {
        vec![(args.to_vec(), raw.to_vec())]
    } else {
        let timeout = &args[args.len() - 1];
        args[1..args.len() - 1]
            .iter()
            .map(|k| {
                let one = vec![args[0].clone(), k.clone(), timeout.clone()];
                let frame = encode_cmd(&one.iter().map(Vec::as_slice).collect::<Vec<_>>());
                (one, frame)
            })
            .collect()
    }
}

/// `BLPOP`, `BRPOP`, `BZPOPMIN`, `BZPOPMAX`, `BLMOVE`, `BRPOPLPUSH`,
/// `BLMPOP`, `BZMPOP`: the client waits here, at the proxy, and no seat ever
/// holds a connection or a thread for it (ADR-0052 D4).
///
/// A round is one attempt per key, in the caller's order, each the command's
/// non-blocking form for that one key on the pair that owns it, as a seat
/// answers it inside `MULTI`. The first element any key yields is the reply,
/// so the keys' order is a priority, as in Redis (Sidekiq's
/// `BRPOP critical default low`), and keys on different pairs need no hash
/// tag. A move has one source and is one attempt; the seat refuses a
/// cross-slot one, except a placed tenant's (ADR-0053). BLMPOP and BZMPOP
/// put their timeout first and a count before their keys: each attempt is
/// `BLMPOP timeout 1 key` and the direction and COUNT that follow, and one
/// whose count does not parse is one attempt, which the seat refuses. The
/// first round's attempts carry the command's own timeout, so the seat
/// checks the arguments and any error returns at once.
///
/// Between rounds the wait doubles from `BLOCK_POLL_FIRST` to
/// `BLOCK_POLL_MAX`. At the timeout, or when the client leaves, the reply is
/// a null array, which is what Redis answers at a timeout. What polling does
/// not give: blocked clients are not served first come, first served, and
/// an element is taken up to one wait after it arrives.
async fn blocking_pop(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    idle: &mut dyn Idle,
) -> Value {
    let mpop = matches!(
        args[0].to_ascii_uppercase().as_slice(),
        b"BLMPOP" | b"BZMPOP"
    );
    let attempts = pop_attempts(args, raw);
    let started = Instant::now();
    let mut delay = BLOCK_POLL_FIRST;
    loop {
        for (one, frame) in &attempts {
            match forward(topo, backends, ns, one, frame, false).await {
                Value::Null | Value::Array(None) | Value::Bulk(None) => {}
                other => return other,
            }
        }
        // Every attempt missed, so the seat accepted the arguments and the
        // timeout parses; 0 waits for ever. BLMPOP's and BZMPOP's comes
        // first, every other pop's last.
        let timeout = if mpop { args.get(1) } else { args.last() };
        let secs = timeout
            .and_then(|t| std::str::from_utf8(t).ok())
            .and_then(|t| t.parse::<f64>().ok())
            .unwrap_or(0.0);
        let mut wait = delay;
        if secs > 0.0 {
            let left = secs - started.elapsed().as_secs_f64();
            if left <= 0.0 {
                return Value::Array(None);
            }
            wait = wait.min(Duration::from_secs_f64(left.min(1.0)));
        }
        if !idle.wait(wait).await {
            return Value::Array(None);
        }
        delay = (delay * 2).min(BLOCK_POLL_MAX);
    }
}

/// A blocking XREAD (ADR-0052 D6), waited out here as the blocking pops
/// are: each attempt is a plain XREAD, which a seat answers at once.
///
/// `$` and `+` name where a stream stands when the command arrives. They
/// are resolved to IDs before the first attempt, and every attempt asks for
/// what follows those IDs: re-sent as `$`, an attempt would read only what
/// came after IT, and an entry added between two attempts would be skipped.
/// `$` becomes the newest entry's ID, which nothing newer than the last ID
/// can precede; `+` the one before it, so the newest entry is read.
async fn blocking_xread(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    idle: &mut dyn Idle,
) -> Value {
    let raw = encode_cmd(&args.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let Some(keys) = flint_commands::xread_keys(args) else {
        // Malformed: the seat says how.
        return forward(topo, backends, ns, args, &raw, false).await;
    };
    let n = keys.len();
    let streams_at = args.len() - 2 * n - 1;
    let mut block_ms: i64 = 0;
    let mut attempt: Vec<Vec<u8>> = vec![args[0].clone()];
    for opt in args[1..streams_at].chunks(2) {
        if opt[0].eq_ignore_ascii_case(b"BLOCK") {
            match std::str::from_utf8(&opt[1])
                .ok()
                .and_then(|t| t.parse::<i64>().ok())
            {
                Some(ms) if ms < 0 => return Value::Error("ERR timeout is negative".into()),
                Some(ms) => block_ms = ms,
                None => {
                    return Value::Error("ERR timeout is not an integer or out of range".into());
                }
            }
        } else {
            attempt.extend(opt.iter().cloned());
        }
    }
    attempt.push(b"STREAMS".to_vec());
    attempt.extend(keys.iter().cloned());
    for (key, id) in keys.iter().zip(&args[streams_at + 1 + n..]) {
        let resolved = match id.as_slice() {
            b"$" | b"+" => {
                let probe = vec![
                    b"XREVRANGE".to_vec(),
                    key.clone(),
                    b"+".to_vec(),
                    b"-".to_vec(),
                    b"COUNT".to_vec(),
                    b"1".to_vec(),
                ];
                let frame = encode_cmd(&probe.iter().map(Vec::as_slice).collect::<Vec<_>>());
                let newest = match forward(topo, backends, ns, &probe, &frame, false).await {
                    Value::Array(Some(entries)) => {
                        entries.into_iter().next().and_then(|e| match e {
                            Value::Array(Some(mut parts)) if !parts.is_empty() => {
                                match parts.swap_remove(0) {
                                    Value::Bulk(Some(id)) => Some(id),
                                    _ => None,
                                }
                            }
                            _ => None,
                        })
                    }
                    Value::Error(e) => return Value::Error(e),
                    _ => None,
                };
                match (newest, id.as_slice()) {
                    (None, _) => b"0-0".to_vec(),
                    (Some(newest), b"$") => newest,
                    (Some(newest), _) => id_before(&newest),
                }
            }
            _ => id.clone(),
        };
        attempt.push(resolved);
    }
    let frame = encode_cmd(&attempt.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let started = Instant::now();
    let mut delay = BLOCK_POLL_FIRST;
    loop {
        match forward(topo, backends, ns, &attempt, &frame, false).await {
            Value::Null | Value::Array(None) => {}
            other => return other,
        }
        let mut wait = delay;
        if block_ms > 0 {
            let left = Duration::from_millis(block_ms as u64).saturating_sub(started.elapsed());
            if left.is_zero() {
                return Value::Array(None);
            }
            wait = wait.min(left.min(Duration::from_secs(1)));
        }
        if !idle.wait(wait).await {
            return Value::Array(None);
        }
        delay = (delay * 2).min(BLOCK_POLL_MAX);
    }
}

/// A blocking XREADGROUP (ADR-0057 D4), waited out here as XREAD is.
///
/// The first attempt is the client's own command: it makes the consumer
/// and stamps when it was seen, as Valkey does once for a blocked client,
/// and any error it meets is the client's. Every later attempt is
/// `FLINTXREADGROUP`, which a seat answers as XREADGROUP but which writes
/// nothing when it finds nothing. Without it an idle consumer would write
/// its consumer row at every poll, a WAL record each, and XINFO CONSUMERS
/// would show it as never idle. Only a read of new entries waits
/// (`xreadgroup_blocks`), as in Valkey. A group destroyed, or a stream
/// deleted, during the wait is the NOGROUP Valkey sends a blocked client.
async fn blocking_xreadgroup(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    idle: &mut dyn Idle,
) -> Value {
    let raw = encode_cmd(&args.iter().map(Vec::as_slice).collect::<Vec<_>>());
    match forward(topo, backends, ns, args, &raw, false).await {
        Value::Null | Value::Array(None) => {}
        other => return other,
    }
    // The seat accepted the command, so its BLOCK is a whole number of at
    // least 0.
    let Some(keys) = flint_commands::xreadgroup_keys(args) else {
        return Value::Array(None);
    };
    let options = &args[1..args.len() - 2 * keys.len() - 1];
    let mut block_ms: u64 = 0;
    let mut i = 0;
    while i < options.len() {
        let o = &options[i];
        if o.eq_ignore_ascii_case(b"BLOCK") {
            block_ms = std::str::from_utf8(&options[i + 1])
                .ok()
                .and_then(|t| t.parse().ok())
                .unwrap_or(0);
            i += 2;
        } else if o.eq_ignore_ascii_case(b"COUNT") {
            i += 2;
        } else if o.eq_ignore_ascii_case(b"GROUP") {
            i += 3;
        } else {
            i += 1;
        }
    }
    let mut attempt = args.to_vec();
    attempt[0] = b"FLINTXREADGROUP".to_vec();
    let frame = encode_cmd(&attempt.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let started = Instant::now();
    let mut delay = BLOCK_POLL_FIRST;
    loop {
        let mut wait = delay;
        if block_ms > 0 {
            let left = Duration::from_millis(block_ms).saturating_sub(started.elapsed());
            if left.is_zero() {
                return Value::Array(None);
            }
            wait = wait.min(left.min(Duration::from_secs(1)));
        }
        if !idle.wait(wait).await {
            return Value::Array(None);
        }
        match forward(topo, backends, ns, &attempt, &frame, false).await {
            Value::Null | Value::Array(None) => {}
            // `forward` repairs a reply by the command it sent, and
            // FLINTXREADGROUP is not the client's: put the entries in the
            // client's dialect, as the first attempt's were (BUG-0258).
            other => return repair_reply(args, other),
        }
        delay = (delay * 2).min(BLOCK_POLL_MAX);
    }
}

/// The stream ID just below `id` (`ms-seq`), for XREAD's `+`; `0-0` stays.
fn id_before(id: &[u8]) -> Vec<u8> {
    let text = String::from_utf8_lossy(id);
    let parsed = text
        .split_once('-')
        .and_then(|(ms, seq)| Some((ms.parse::<u64>().ok()?, seq.parse::<u64>().ok()?)));
    match parsed {
        Some((ms, seq)) if seq > 0 => format!("{ms}-{}", seq - 1).into_bytes(),
        Some((ms, _)) if ms > 0 => format!("{}-{}", ms - 1, u64::MAX).into_bytes(),
        _ => b"0-0".to_vec(),
    }
}

async fn handle(
    topo: &Arc<Topology>,
    backends: &mut Backends,
    ns: &[u8],
    args: &[Vec<u8>],
    raw: &[u8],
    read_replica: bool,
    idle: &mut dyn Idle,
) -> Value {
    let Some(name) = args.first() else {
        return Value::Error("ERR empty command".into());
    };
    let upper = name.to_ascii_uppercase();
    match upper.as_slice() {
        // Connection-level commands are answered locally: they concern the
        // client<->proxy hop, not any backend.
        b"PING" => match args.len() {
            1 => Value::Simple("PONG".into()),
            2 => Value::Bulk(Some(args[1].clone())),
            _ => Value::Error("ERR wrong number of arguments for 'ping' command".into()),
        },
        b"ECHO" if args.len() == 2 => Value::Bulk(Some(args[1].clone())),
        b"QUIT" => Value::Simple("OK".into()),
        // ADR-0060 amendment 3, part 3: with an `FT.` family served, the
        // module RediSearch is, at the version whose `FT.SEARCH` dialect 2
        // and vector fields the frameworks require. Otherwise it goes on to
        // the node, which does not know `MODULE`, as before.
        b"MODULE"
            if args.len() == 2
                && args[1].eq_ignore_ascii_case(b"LIST")
                && !topo.family_endpoints(b"FT.").is_empty() =>
        {
            module_list_reply()
        }
        // Answered HERE, never forwarded: see `info_reply` (BUG-0176). Its
        // one per-tenant field is asked of the tenant's own seat, and only
        // when the section holding it is wanted (BUG-0192).
        b"INFO" => {
            let policy = if info_wants(&args[1..], "memory") {
                eviction_policy(topo, backends, ns).await
            } else {
                None
            };
            info_reply(&args[1..], &build_version(), policy)
        }
        // ADR-0060 amendment 2: a co-processor's channel sets its
        // namespace's FT index prefixes on every master, and fails if any
        // pair cannot be reached. The proxy writes the FLINTINDEXED itself;
        // no client's bytes reach a node as FLINT*.
        b"PROXYINDEXED" => {
            if !backends.channel {
                return Value::Error("ERR PROXYINDEXED is a co-processor channel's command".into());
            }
            let mut parts: Vec<&[u8]> = vec![b"FLINTINDEXED"];
            parts.extend(args[1..].iter().map(|a| a.as_slice()));
            let frame = encode_cmd(&parts);
            fan_out(topo, backends, &frame, |replies| {
                replies
                    .into_iter()
                    .find(|r| !matches!(r, Value::Simple(s) if s == "OK"))
                    .map_or(Value::Simple("OK".into()), |r| match r {
                        e @ Value::Error(_) => e,
                        other => Value::Error(format!("ERR FLINTINDEXED answered {other:?}")),
                    })
            })
            .await
        }
        // The data-plane admin surface stays internal; the proxy is the
        // tenant boundary.
        _ if upper.starts_with(b"FLINT") => {
            Value::Error("ERR admin commands are not available through the proxy".into())
        }
        // Keyspace iteration: one client cursor stream over every pair's
        // master, in pair order. Never the replica-read path (a node's
        // cursor state lives on the node that minted it).
        b"SCAN" => scan_forward(topo, backends, ns, args).await,
        // KEYS, answered from SCAN over every master (ADR-0050). See
        // `keys_forward`.
        b"KEYS" => keys_forward(topo, backends, ns, args).await,
        // Multi-key DEL / UNLINK / EXISTS: split by owning pair when the
        // keys span more than one (BUG-0179). See `split_by_owner`.
        // TOUCH counts as EXISTS does, so it splits the same way.
        b"DEL" | b"UNLINK" | b"EXISTS" | b"TOUCH" if args.len() > 2 => {
            split_by_owner(topo, backends, ns, args, raw, read_replica).await
        }
        // An MGET across slots: one MGET per slot, reassembled in the
        // caller's order (ADR-0048). See `split_mget`. JSON.MGET, whose last
        // argument is its path, the same way (ADR-0055).
        b"MGET" if args.len() > 2 => split_mget(topo, backends, ns, args, raw, read_replica).await,
        b"JSON.MGET" if args.len() > 3 => {
            split_mget(topo, backends, ns, args, raw, read_replica).await
        }
        // The blocking pops wait here, not on a seat (ADR-0052 D4). See
        // `blocking_pop`.
        _ if flint_commands::is_blocking_command(&upper) => {
            blocking_pop(topo, backends, ns, args, raw, idle).await
        }
        // A blocking XREAD waits here too (ADR-0052 D6). See `blocking_xread`.
        b"XREAD" if flint_commands::xread_blocks(args) => {
            blocking_xread(topo, backends, ns, args, idle).await
        }
        // And a blocking XREADGROUP (ADR-0057 D4). See `blocking_xreadgroup`.
        b"XREADGROUP" if flint_commands::xreadgroup_blocks(args) => {
            blocking_xreadgroup(topo, backends, ns, args, idle).await
        }
        // Group-wide aggregates fan out.
        b"DBSIZE" => {
            fan_out(topo, backends, raw, |replies| {
                let mut total = 0i64;
                for r in replies {
                    match r {
                        Value::Integer(n) => total += n,
                        other => return Value::Error(format!("ERR dbsize fan-out: {other:?}")),
                    }
                }
                Value::Integer(total)
            })
            .await
        }
        // FLUSHDB is FLUSHALL: one database per tenant (BUG-0178). One
        // with an argument Redis refuses is refused here, before any pair
        // sees it (BUG-0213).
        b"FLUSHALL" | b"FLUSHDB" if !flint_commands::flush_args_ok(args) => {
            Value::Error("ERR syntax error".into())
        }
        b"FLUSHALL" | b"FLUSHDB" => {
            let flushed = fan_out(topo, backends, raw, |replies| {
                for r in replies {
                    if !matches!(&r, Value::Simple(s) if s == "OK") {
                        return Value::Error(format!("ERR flushall fan-out: {r:?}"));
                    }
                }
                Value::Simple("OK".into())
            })
            .await;
            if matches!(flushed, Value::Simple(_))
                && let Err(e) = forget_in_coprocs(topo, ns).await
            {
                return Value::Error(e);
            }
            flushed
        }
        _ => forward(topo, backends, ns, args, raw, read_replica).await,
    }
}

/// One CPWATCH session: subscribe, apply pushed snapshots, ACK each. The
/// snapshot frame is [SNAPSHOT, version, "a,b;c,d", "tok=ns,..."] — already
/// filtered by the control plane to this proxy's assigned tenants.
/// Wall-clock milliseconds, for the routing lines only.
///
/// Soak run 27's proxy log proved the promotion hint arrives and that routing
/// moves — and then could not say HOW LONG the pair sat with no master,
/// because the lines carried no time. That duration is the single number
/// separating "repeated promotions, each with a short no-master window" from
/// "one long window where the freshly promoted node would not claim the role"
/// (#187), and the run had to end without it. Same mistake as #188 one level
/// down: the event was logged, the instant was not. Milliseconds since the
/// epoch so a line can be sliced straight against the fleet journal, which
/// stamps the same way.
fn log_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// How many consecutive 30s idle reads to tolerate before concluding the
/// control-plane seat is gone rather than quiet (BUG-0081).
///
/// Ten is ~5 minutes. An idle fleet must never rotate; a silently partitioned
/// seat must eventually be abandoned. A control plane before BUG-0202 sent
/// nothing on CPWATCH while idle, so those two states were indistinguishable
/// on the wire and an idle fleet DID rotate, every ~5 minutes per proxy. One
/// from BUG-0202 on writes a keepalive every 10 s with nothing to push, and
/// any read resets the count below, so against it this bound is reached only
/// by a seat that has stopped talking. It stays for control planes before it.
const MAX_IDLE_READS: u32 = 10;

/// Label a control-plane dial failure with its phase, and say what EAGAIN
/// means here.
///
/// A FREE FUNCTION SO IT CAN BE TESTED. As a closure inside
/// `watch_control_plane` the wording was unreachable from any test, and the
/// claim it makes -- that this errno points at port exhaustion -- is exactly
/// the kind of claim that should not rest on having read it once.
fn connect_err(e: std::io::Error) -> std::io::Error {
    // The errno survives only until the error is rebuilt, so ask first.
    // EAGAIN and EWOULDBLOCK both arrive as WouldBlock.
    let starved = e.kind() == std::io::ErrorKind::WouldBlock;
    let labelled = std::io::Error::new(e.kind(), format!("connect: {e}"));
    if !starved {
        return labelled;
    }
    std::io::Error::new(
        labelled.kind(),
        format!(
            "{labelled} (EAGAIN before any read: the ephemeral port range may be \
             exhausted, or the routing cache full -- check TIME_WAIT volume with \
             `ss -s` on this host)"
        ),
    )
}

fn watch_control_plane(
    cp: &str,
    advertise: &str,
    topo: &Arc<Topology>,
    last_version: &mut u64,
) -> std::io::Result<()> {
    // BUG-0081. SAY WHICH CALL FAILED.
    //
    // connect, write and read all reached the caller as an undifferentiated
    // io::Error, so the log line named a seat and a message and not a PHASE.
    // That is why the filed diagnosis -- "EAGAIN on a watch socket is a read
    // timeout, the CP had nothing to push" -- went unchallenged: it is a
    // plausible reading of the message, and nothing in the output could
    // contradict it.
    //
    // The timings do. The rotation loop sleeps 1s per attempt, an attempt
    // that reaches the read and finds an idle CP costs the 30s set below, and
    // the CP sends nothing while idle -- so an idle seat logs every ~31s, not
    // once a second as observed. The error therefore arose BEFORE the read,
    // which no amount of staring at the message could establish and a phase
    // label states outright.
    //
    // ADR-0028: the verdict must name what it examined.
    let phase = |p: &'static str| {
        move |e: std::io::Error| std::io::Error::new(e.kind(), format!("{p}: {e}"))
    };
    // AND WHAT EAGAIN MEANS HERE, because reading it as a timeout is what sent
    // the first diagnosis of this bug down the wrong path.
    //
    // flint_tls::connect dials through TcpStream::connect_timeout, which sets
    // the socket non-blocking, calls connect(2) and returns anything that is
    // not EINPROGRESS. connect(2) documents EAGAIN for a TCP socket with no
    // bound address when the whole ephemeral range is in use -- that is the
    // errno for port exhaustion, where EADDRNOTAVAIL is the intuitive guess
    // and the wrong one. It fails in ~0s, so the rotation loop's 1s sleep
    // becomes the entire period: once a second, which is the cadence this bug
    // was actually reported at, and which an idle read (30s) cannot produce.
    //
    // BOTH DOCUMENTED CAUSES ARE NAMED rather than chosen between: a full
    // routing cache returns the same errno, and nothing at this call site can
    // tell them apart. Suggesting the wrong one with confidence is the failure
    // mode this whole bug is a record of.
    let mut stream = flint_tls::connect_reloadable(cp, &topo.backend_tls).map_err(connect_err)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(phase("set_read_timeout"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .map_err(phase("set_write_timeout"))?;
    let mut out = Vec::new();
    encode(
        &Value::Array(Some(vec![
            Value::Bulk(Some(b"CPWATCH".to_vec())),
            Value::Bulk(Some(advertise.as_bytes().to_vec())),
            Value::Bulk(Some(last_version.to_string().into_bytes())),
        ])),
        &mut out,
    );
    stream.write_all(&out).map_err(phase("write CPWATCH"))?;
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 64 * 1024];
    // Consecutive reads that returned nothing because the CP had nothing to
    // push. Reset by any successful read; see the NeedMore arm below.
    let mut idle_reads: u32 = 0;
    loop {
        match decode(&buf) {
            Ok(Decoded::Complete(frame, used)) => {
                buf.drain(..used);
                if let Value::Array(Some(items)) = &frame
                    && items.len() >= 4
                    && matches!(items.first(), Some(Value::Bulk(Some(t))) if t.eq_ignore_ascii_case(b"SNAPSHOT"))
                    && let (
                        Some(Value::Integer(version)),
                        Some(Value::Bulk(Some(pairs))),
                        Some(Value::Bulk(Some(tenants))),
                    ) = (items.get(1), items.get(2), items.get(3))
                {
                    // The admin field (element 4) is present from D4 CPs
                    // only; older frames omit it, leaving the static digest.
                    let admin = match items.get(4) {
                        Some(Value::Bulk(Some(a))) => String::from_utf8_lossy(a).to_string(),
                        _ => String::new(),
                    };
                    // Option B: element 5 = slot-ownership exceptions;
                    // pre-Option-B CPs omit it (empty = none).
                    let exc = match items.get(5) {
                        Some(Value::Bulk(Some(e))) => String::from_utf8_lossy(e).to_string(),
                        _ => String::new(),
                    };
                    // #91: element 6 = the controller's promotion hint
                    // ("<addr>|<gen>"); CPs without it omit it, and a proxy
                    // that never sees one keeps the reactive path unchanged.
                    let promo = match items.get(6) {
                        Some(Value::Bulk(Some(p))) => String::from_utf8_lossy(p).to_string(),
                        _ => String::new(),
                    };
                    // ADR-0010 D1: element 7 = the family route table. Option,
                    // not empty-string: ABSENT (older CP) leaves the table as
                    // it is, PRESENT-but-empty clears it. Everything else in
                    // this frame collapses absent to empty because empty is a
                    // valid steady state for it; for families it is not.
                    let families = match items.get(7) {
                        Some(Value::Bulk(Some(f))) => Some(String::from_utf8_lossy(f).to_string()),
                        _ => None,
                    };
                    topo.apply_snapshot(
                        &String::from_utf8_lossy(pairs),
                        &String::from_utf8_lossy(tenants),
                        &admin,
                        &exc,
                    );
                    topo.apply_promote_hint(&promo);
                    if let Some(f) = &families {
                        topo.apply_families(f);
                    }
                    // BUG-0211: set only once every part of the snapshot is
                    // applied, so no connection is admitted against half of
                    // it. See `ready`.
                    topo.ready.store(true, Ordering::Release);
                    *last_version = *version as u64;
                    elog!("control-plane snapshot v{version} applied");
                    out.clear();
                    encode(
                        &Value::Array(Some(vec![
                            Value::Bulk(Some(b"ACK".to_vec())),
                            Value::Bulk(Some(version.to_string().into_bytes())),
                        ])),
                        &mut out,
                    );
                    stream.write_all(&out).map_err(phase("write ACK"))?;
                }
            }
            Ok(Decoded::NeedMore) => {
                // BUG-0081, first defect: AN IDLE CONTROL PLANE IS NOT A DEAD ONE.
                //
                // The read timeout above is 30s and deliberate, and the control
                // plane sends NOTHING while idle -- its `watch` pushes only when
                // the version advances past what this proxy has ACKed, waiting on
                // a condvar in 500ms slices with no keepalive on the wire. So on a
                // quiet fleet this read times out every 30s, and propagating that
                // rotated the seat: a fresh CPWATCH and a fresh filtered snapshot
                // every ~31s, forever, for nothing.
                //
                // The rotation exists for a real failure -- a proxy pinned to a
                // killed seat, reconnecting to a corpse while quorum stayed
                // healthy -- and that reasoning is sound. "This seat has nothing
                // to say yet" is not that failure.
                //
                // So keep waiting on the SAME connection. A seat that actually
                // dies gives EOF (handled below) or a hard error (handled here).
                //
                // BOUNDED, because a silently partitioned seat times out forever
                // and would otherwise never be rotated away from. This trades
                // detection latency for not churning. Against a control plane
                // that keeps alive (BUG-0202: a `+KEEPALIVE` simple string
                // every 10 s with nothing to push, which the decode above
                // drops) silence means a dead seat, and the trade is only for
                // control planes before it.
                let n = match stream.read(&mut chunk) {
                    Ok(n) => {
                        idle_reads = 0;
                        n
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        idle_reads += 1;
                        if idle_reads >= MAX_IDLE_READS {
                            return Err(phase("read")(std::io::Error::new(
                                e.kind(),
                                format!(
                                    "silent for {idle_reads} consecutive reads (~{}s); \
                                     treating the seat as gone",
                                    idle_reads * 30
                                ),
                            )));
                        }
                        continue;
                    }
                    Err(e) => return Err(phase("read")(e)),
                };
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "control plane closed",
                    ));
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            Err(e) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{e:?}"),
                ));
            }
        }
    }
}

fn frame_to_args(frame: Value) -> Option<Vec<Vec<u8>>> {
    let Value::Array(Some(items)) = frame else {
        return None;
    };
    let mut args = Vec::with_capacity(items.len());
    for item in items {
        let Value::Bulk(Some(bytes)) = item else {
            return None;
        };
        args.push(bytes);
    }
    Some(args)
}

/// The build stamp surfaced in PROXYSTATS (ADR-0014 D1). One definition for
/// every Flint binary; see the flint-build crate for why it is not written
/// out here.
fn build_version() -> String {
    flint_build::version(env!("CARGO_PKG_VERSION"))
}

fn main() -> std::io::Result<()> {
    // Ask the binary what it is, without starting it. Same flag surface as
    // flint-server. Until ADR-0014 D1 the proxy carried no stamp at all, so
    // `flintctl upgrade` rolled the edge with no way to check what landed —
    // a half-completed edge roll was indistinguishable from a finished one.
    if std::env::args().any(|a| a == "--build-version") {
        olog!("{}", build_version());
        return Ok(());
    }
    let port: u16 = arg("--port").and_then(|p| p.parse().ok()).unwrap_or(7379);
    // A comma-list is the SEATS of one cluster's Raft CP, tried in order —
    // any seat serves CPWATCH from its local applied registry, so the proxy
    // rotates on failure rather than starving when its pinned seat dies.
    // (Federation, ADR-0007, is a list of CLUSTERS and remains unwired;
    // that will need its own syntax precisely because this one now means
    // seats.)
    let control_planes: Vec<String> = arg("--control-plane")
        .map(|v| v.split(',').map(str::trim).map(String::from).collect())
        .unwrap_or_default();
    let control_plane = control_planes.first().cloned();

    // Client-facing TLS termination: both flags together enable it, neither
    // keeps the plaintext listener (byte-identical to pre-TLS). One without
    // the other is a config error, not a silent downgrade.
    // Hot-reloading (ADR-0006 D4 follow-on): each new client connection
    // snapshots the current edge cert, so rotation needs no restart.
    let tls: Option<Arc<flint_tls::ReloadableServerConfig>> =
        match (arg("--tls-cert"), arg("--tls-key")) {
            (Some(cert), Some(key)) => Some(
                flint_tls::ReloadableServerConfig::watch_edge(&cert, &key)
                    .expect("client-facing TLS config"),
            ),
            (None, None) => None,
            _ => panic!("--tls-cert and --tls-key must be provided together"),
        };

    // Standalone config (ignored in control-plane mode, which pushes both).
    let pairs: Vec<Vec<String>> = arg("--pairs")
        .map(|spec| {
            spec.split(';')
                .map(|p| p.split(',').map(String::from).collect())
                .collect()
        })
        .unwrap_or_default();
    let tenants: HashMap<String, TenantGrant> = arg("--tenants")
        .map(|spec| {
            spec.split(',')
                .filter_map(|pair| {
                    let (token, ns) = pair.split_once('=')?;
                    // Validate the namespace to the SERVER's rule ([A-Za-z0-9._-],
                    // 1..=64), not a looser one. A looser check here is a silent
                    // footgun: `token=nsA#flags@rate` (the CP push format, which
                    // static mode does NOT parse — see below) passes a length/NUL
                    // check, so the namespace becomes the literal "nsA#flags@rate";
                    // the tenant then authenticates fine but every backend command
                    // fails the server's FLINTNS handshake and surfaces as the
                    // baffling "backend unavailable (failover did not settle)".
                    // Rejecting it here turns that into a clear boot-time error.
                    let ok_ns =
                        |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.');
                    assert!(
                        (1..=64).contains(&ns.len()) && ns.bytes().all(|b| ok_ns(&b)),
                        "invalid namespace {ns:?} in --tenants: expected 1..=64 chars of \
                         [A-Za-z0-9._-] (static mode takes token=ns only — flags and \
                         quotas come from the control plane, not this argument)"
                    );
                    // Static mode has no CP flags; opt-ins and quotas
                    // default off/unlimited. Keyed by digest like the CP
                    // push (D1): the process never holds plaintext either.
                    Some((
                        flint_tls::sha256_hex(token.as_bytes()),
                        TenantGrant {
                            ns: ns.as_bytes().to_vec(),
                            ..TenantGrant::default()
                        },
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(
        control_plane.is_some() || !pairs.is_empty(),
        "need --pairs \"m0,r0;m1,r1\" or --control-plane <addr>"
    );

    // Internal-mesh mutual TLS for the backend hop: the proxy is the CLIENT
    // (presents its cert, verifies each backend against the shared CA). Same
    // both-or-none-plus-ca gating as the frontend; the triple is shared with
    // the servers, used here in the client role.
    let backend_tls: Option<Arc<flint_tls::ReloadableClientConfig>> = match (
        arg("--internal-ca"),
        arg("--internal-cert"),
        arg("--internal-key"),
    ) {
        (Some(ca), Some(cert), Some(key)) => Some(
            flint_tls::ReloadableClientConfig::watch(&ca, &cert, &key)
                .expect("build backend (internal) TLS client config"),
        ),
        (None, None, None) => None,
        _ => panic!("--internal-ca, --internal-cert, --internal-key must be given together"),
    };

    let open_mode = control_plane.is_none() && tenants.is_empty();
    let masters: Vec<Option<String>> = pairs
        .iter()
        .map(|nodes| discover_master(nodes, &backend_tls))
        .collect();
    elog!(
        "flint-proxy: {} static pair(s), {} static tenant(s), control-plane {:?}, open={open_mode}",
        pairs.len(),
        tenants.len(),
        control_plane,
    );
    // Dispatchers per (node, namespace, async-writes) lane. Tunable because
    // the right width depends on how slow the slowest command on that node is:
    // a batch owns its connection for a whole write-then-read cycle, so a wide
    // lane buys isolation from head-of-line blocking at the cost of more
    // sockets. Default deliberately small — the point of ADR-0020 is to STOP
    // opening a connection per client.
    let topo = Arc::new(Topology {
        rediscover_gate: Mutex::new(HashMap::new()),
        clusters: vec![ClusterView {
            routing: RwLock::new(Routing {
                pairs,
                masters,
                ranges: Vec::new(),
            }),
            moved: RwLock::new(HashMap::new()),
            exceptions: RwLock::new(HashMap::new()),
        }],
        level0: RwLock::new(flint_slot::SlotIntervals::single(0)),
        quota: RwLock::new(
            tenants
                .values()
                .map(|g| (g.ns.clone(), (g.rate, g.over_quota)))
                .collect(),
        ),
        placed: RwLock::new(HashMap::new()),
        buckets: std::sync::Mutex::new(HashMap::new()),
        stat_quota_throttled_total: std::sync::atomic::AtomicU64::new(0),
        stat_quota_write_shed_total: std::sync::atomic::AtomicU64::new(0),
        tenants: RwLock::new(tenants),
        auth_counts: RwLock::new(HashMap::new()),
        stat_conns_total: std::sync::atomic::AtomicU64::new(0),
        stat_shed_total: std::sync::atomic::AtomicU64::new(0),
        stat_moved_learned: std::sync::atomic::AtomicU64::new(0),
        stat_auth_ok_total: std::sync::atomic::AtomicU64::new(0),
        stat_auth_fail_total: std::sync::atomic::AtomicU64::new(0),
        stat_admin_denied_total: std::sync::atomic::AtomicU64::new(0),
        admin_denied_log: std::sync::Mutex::new((None, 0)),
        stat_commands_total: std::sync::atomic::AtomicU64::new(0),
        stat_commands_read_total: std::sync::atomic::AtomicU64::new(0),
        stat_commands_write_total: std::sync::atomic::AtomicU64::new(0),
        stat_active: AtomicUsize::new(0),
        replica_rr: AtomicUsize::new(0),
        hotkeys: HotKeySketch::new(),
        latency: latency::LatencyHistograms::default(),
        errors: errors::ErrorCounts::default(),
        // D6 near-cache defaults: TTL 300 ms, budget 256 MB (Jeff,
        // 2026-07-20). ON by default at the proxy — but caching still
        // requires the tenant's 'c' opt-in per request, so an un-opted
        // fleet caches nothing. Both knobs stay runtime-settable via
        // PROXYCACHE (0 TTL disables and clears); the budget is bounded —
        // this is a hot-spot absorber, not a data tier.
        // 5000 ms, raised from 300 on 2026-09-06 (Jeff). 300 was small enough
        // that the cache could only absorb a burst inside one client's own
        // think-time; a near-cache earns its keep over a window a workload
        // actually repeats a key in, and for a session or catalogue read that
        // is seconds, not a third of one.
        //
        // THIS IS A TENANT-VISIBLE CONTRACT, not a tuning constant: the TTL IS
        // the staleness bound a tenant accepts when it opts in, and
        // tenant-guide.md states it in the row where they choose. Raising it
        // widens that bound 16x, which is why the number is here, in the
        // guide, and in self-hosting.md's table rather than only in one of
        // them. Still opt-in twice over -- per tenant and per request -- so an
        // un-opted fleet is unaffected.
        cache: cache::ProxyCache::with_ceiling(
            arg("--cache-ttl-ms")
                .and_then(|v| v.parse().ok())
                .unwrap_or(5000),
            arg("--cache-max-bytes")
                .and_then(|v| v.parse().ok())
                .unwrap_or(256 * 1024 * 1024),
            arg("--cache-ttl-max-ms")
                .and_then(|v| v.parse().ok())
                .unwrap_or(cache::DEFAULT_TTL_MAX_MS),
        ),
        open_mode,
        ready: std::sync::atomic::AtomicBool::new(control_plane.is_none()),
        backend_tls,
        // Sized to the KEYSPACE, not to taste: DBSIZE walks every metadata
        // row on the node it asks. Default 60s (~20M keys of headroom on
        // NVMe); raise it on fleets bigger than that.
        fanout_timeout: arg("--fanout-timeout-ms")
            .and_then(|v| v.parse().ok())
            .map(Duration::from_millis)
            .unwrap_or(FANOUT_TIMEOUT_DEFAULT),
        cert_path: arg("--internal-cert"),
        last_promote_hint: RwLock::new(String::new()),
        channel_tokens: std::sync::Mutex::new(HashMap::new()),
        families: RwLock::new(parse_families(&arg("--families").unwrap_or_default())),
        indexed: RwLock::new(HashMap::new()),
        coproc_pool: std::sync::Mutex::new(HashMap::new()),
        edge_advertise: arg("--edge-advertise"),
        coproc_inflight: std::sync::atomic::AtomicUsize::new(0),
        coproc_max_inflight: {
            let v =
                parse_u64_knob("--family-max-inflight", arg("--family-max-inflight")).unwrap_or(64);
            assert!(
                v >= 1,
                "--family-max-inflight must be >= 1 (a 0 cap sheds every family command; to disable families, omit --families)"
            );
            v as usize
        },
        family_budget: {
            let v = parse_u64_knob("--family-budget", arg("--family-budget"))
                .unwrap_or(FAMILY_CHANNEL_BUDGET);
            assert!(
                v >= 1,
                "--family-budget must be >= 1 (a 0 budget refuses all channel I/O)"
            );
            v
        },
        family_deadline: {
            let ms = parse_u64_knob("--family-deadline-ms", arg("--family-deadline-ms"))
                .unwrap_or(FAMILY_CHANNEL_DEADLINE.as_millis() as u64);
            assert!(
                (1..=300_000).contains(&ms),
                "--family-deadline-ms must be 1..=300000 (0 disables the co-processor socket read timeout; a huge value risks Instant overflow)"
            );
            Duration::from_millis(ms)
        },
        admin_digests: RwLock::new(
            arg("--admin-token")
                .map(|t| vec![flint_tls::sha256_hex(t.as_bytes())])
                .unwrap_or_default(),
        ),
    });

    // Control-plane subscription: CPWATCH pushes filtered snapshots (pairs
    // + THIS proxy's tenants); we apply and ACK. Reconnect with backoff on
    // any error — the last-applied table keeps serving in the meantime
    // (control-plane outage never touches the data path).
    if control_plane.is_some() {
        let advertise = arg("--advertise").expect("--control-plane requires --advertise <addr>");
        let seats = control_planes.clone();
        let topo = Arc::clone(&topo);
        std::thread::spawn(move || {
            let mut last_version: u64 = 0;
            // ROTATE ON FAILURE. With one seat this is the old loop exactly.
            // With three, a watch that dies moves to the next seat — the
            // failure this closes: the drill killed the seat this proxy was
            // pinned to, the quorum stayed healthy, and a new tenant's
            // snapshot was never delivered because the proxy sat reconnecting
            // to a corpse. Version tracking spans seats (any seat's applied
            // registry carries the same versions), so rotation never replays.
            let mut i = 0usize;
            loop {
                let cp = &seats[i % seats.len()];
                if let Err(e) = watch_control_plane(cp, &advertise, &topo, &mut last_version) {
                    elog!("control-plane watch ({cp}): {e}; trying next seat");
                    i += 1;
                }
                std::thread::sleep(Duration::from_millis(1000));
            }
        });
    }

    let max_conns: usize = arg("--max-conns")
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MAX_CONNS);

    // --bind: the listener address. Loopback by default; 0.0.0.0 for a
    // front door serving clients on other machines.
    let bind = arg("--bind").unwrap_or_else(|| "127.0.0.1".into());
    let listener = std::net::TcpListener::bind((bind.as_str(), port))?;

    // ONE runtime per worker, each single-threaded, connections pinned to the
    // worker that accepted them (ADR-0021).
    //
    // Deliberately NOT one multi-threaded runtime. Tokio's work-stealing
    // scheduler may move a task between threads at any await, and `apool`'s
    // connections are `Rc`/`RefCell` owned by exactly one thread — the whole
    // reason they need no locks. A shared runtime would either not compile
    // (futures must be Send) or, with locks bolted back on, reproduce the
    // convoy this change exists to remove. Few owners is the property; a
    // single-threaded runtime per worker is how it is obtained.
    // One runtime per worker. Defaults to what this process may actually use —
    // `available_parallelism` honours the CPU affinity mask and cgroup quotas,
    // so a container limited to 2 CPUs on a 64-core host gets 2, which matters
    // because worker count also sets backend connection and mTLS session
    // count. Overridable so a deployment can pin a shape: the single-VM
    // packaging co-locates the proxy with both nodes and wants fewer, and the
    // chain-walk chaos gate runs 16 deliberately to maximise the number of
    // independent FIFO streams a mis-correlated reply could cross.
    //
    // The fallback, for when the query fails outright, is deliberately HIGH.
    // Measured on an 8-core box, 32 conns, pipeline 16: 1 worker 325k ops/s,
    // 4 (the peak here) 540k, 32 workers 443k. Under-provisioning by 4x costs
    // 40%; over-provisioning by 8x costs 18%. The curve is asymmetric, so when
    // we cannot detect, guessing high is the cheaper error.
    let workers = arg("--workers")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(16)
        })
        .clamp(1, 64);
    // Pub/sub's links to the masters (ADR-0052 D5), dialed once a client
    // subscribes.
    pubsub::HUB.start(Arc::clone(&topo))?;

    elog!(
        "flint-proxy listening on {bind}:{port} ({}, max-conns {max_conns}, {workers} workers)",
        if tls.is_some() { "TLS" } else { "plaintext" }
    );

    let mut inboxes = Vec::with_capacity(workers);
    for w in 0..workers {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<std::net::TcpStream>();
        inboxes.push(tx);
        let topo = Arc::clone(&topo);
        let tls = tls.clone();
        std::thread::Builder::new()
            .name(format!("flint-proxy-w{w}"))
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        elog!("worker {w}: runtime: {e}");
                        return;
                    }
                };
                let local = tokio::task::LocalSet::new();
                local.block_on(&rt, async move {
                    while let Some(sock) = rx.recv().await {
                        let topo = Arc::clone(&topo);
                        let tls = tls.clone();
                        // The guard decrements the active count on ANY exit,
                        // including a panic inside the connection task.
                        let guard = ConnGuard(Arc::clone(&topo));
                        if sock.set_nonblocking(true).is_err() {
                            continue;
                        }
                        let Ok(sock) = tokio::net::TcpStream::from_std(sock) else {
                            continue;
                        };
                        let _ = sock.set_nodelay(true);
                        tokio::task::spawn_local(async move {
                            let _guard = guard;
                            // The edge config is snapshotted per connection, so
                            // a rotated cert applies to the next accept with no
                            // restart. A plaintext client hitting the TLS port
                            // fails the handshake and drops: no RESP is ever
                            // processed.
                            let cfg = tls.as_ref().and_then(|r| r.current());
                            match flint_tls::aio::accept(sock, &cfg).await {
                                Ok(s) => {
                                    let _ = serve_client(s, topo).await;
                                }
                                Err(e) => elog!("tls: connection setup failed: {e}"),
                            }
                        });
                    }
                });
            })?;
    }

    // The acceptor stays a plain blocking thread: it does one syscall per
    // connection and holds no per-connection state, so it needs none of the
    // machinery above.
    let mut next = 0usize;
    let mut accepts = flint_log::AcceptFailures::new("flint-proxy");
    for stream in listener.incoming() {
        let mut stream = match stream {
            Ok(s) => {
                accepts.accepted();
                s
            }
            // Out of descriptors, accept fails at once and the connection
            // stays queued: wait rather than spin a core (BUG-0293).
            Err(e) => {
                std::thread::sleep(accepts.failed(&e));
                continue;
            }
        };
        // Admission control: reserve a slot with fetch_add, roll back and shed
        // if it put us over the cap (nothing is dispatched for a shed).
        topo.stat_conns_total.fetch_add(1, Ordering::Relaxed);
        if topo.stat_active.fetch_add(1, Ordering::Relaxed) >= max_conns {
            topo.stat_active.fetch_sub(1, Ordering::Relaxed);
            topo.stat_shed_total.fetch_add(1, Ordering::Relaxed);
            // Best-effort -THROTTLED for a plaintext client. Under frontend
            // TLS we skip the handshake (spending it on a shed would defeat
            // the guard) and just close — the client sees a reset and backs
            // off, the same contract.
            if tls.is_none() {
                use std::io::Write as _;
                let _ = stream.write_all(SHED_FRAME);
            }
            continue;
        }
        // Round-robin. A connection belongs to its worker for life, which is
        // what makes that worker's backend connections un-shared — and what
        // keeps a connection's failures inside one worker.
        let i = next % inboxes.len();
        next = next.wrapping_add(1);
        if inboxes[i].send(stream).is_err() {
            // Only reachable if that worker's runtime is gone. Roll the
            // admission slot back rather than leaking it.
            topo.stat_active.fetch_sub(1, Ordering::Relaxed);
        }
    }
    Ok(())
}

#[cfg(test)]
mod prefetch_tests {
    use super::*;

    fn may_stage(parts: &[&str], replica_reads: bool) -> bool {
        let args: Vec<Vec<u8>> = parts.iter().map(|p| p.as_bytes().to_vec()).collect();
        prefetchable(&args, &args[0], replica_reads)
    }

    /// The prefetch predicate is a safety boundary, not an optimisation knob:
    /// a false positive puts a command on the wire BEFORE the proxy has
    /// decided it may run, and before the commands ahead of it have been
    /// answered.
    ///
    /// SCAN is the case that forces the explicit list. It is classified as a
    /// READ command, so "is this a read or a write?" alone would happily
    /// stage it — but `handle` intercepts SCAN and drives its own per-master
    /// cursor session, so `forward` never sees it and the staged frame would
    /// be answered by somebody else's reply.
    #[test]
    fn prefetch_refuses_every_command_that_does_not_reach_forward() {
        // The ordinary keyed traffic this whole pass exists for.
        assert!(may_stage(&["GET", "k"], false));
        assert!(may_stage(&["SET", "k", "v"], false));
        assert!(
            may_stage(&["get", "k"], false),
            "command names are case-insensitive on the wire"
        );

        // Answered by `handle` or fanned out by it — never reach `forward`.
        for c in [
            vec!["SCAN", "0"],
            vec!["KEYS", "*"],
            vec!["DBSIZE"],
            vec!["FLUSHALL"],
            vec!["FLUSHDB"],
            vec!["DEL", "a", "b"],
            vec!["EXISTS", "a", "b"],
            vec!["UNLINK", "a", "b"],
            vec!["MGET", "a", "b"],
            // ADR-0055: split per slot, as MGET is; its path is not a key.
            vec!["JSON.MGET", "a", "b", "$"],
            vec!["PING"],
            vec!["ECHO", "x"],
            vec!["QUIT"],
        ] {
            assert!(
                !may_stage(&c, false),
                "{c:?} must not be staged: handle answers it without forwarding"
            );
        }

        // Per-connection state on the node — ordering is load-bearing, and a
        // queued command that executed instead of queueing would show the
        // client QUEUED followed by a partial apply.
        for c in [
            vec!["MULTI"],
            vec!["EXEC"],
            vec!["DISCARD"],
            vec!["WATCH", "k"],
            vec!["UNWATCH"],
        ] {
            assert!(
                !may_stage(&c, false),
                "{c:?} must not be staged: it is transaction state"
            );
        }

        // The tenant boundary: FLINT* must never leave the proxy, and the
        // prefetch pass runs BEFORE the check that enforces that.
        assert!(!may_stage(&["FLINTNS", "other"], false));
        assert!(!may_stage(&["flintkeysize", "k"], false));

        // A D7 replica read resolves its target differently and falls back to
        // the master on error; writes are unaffected and still stage.
        assert!(!may_stage(&["GET", "k"], true));
        assert!(
            may_stage(&["SET", "k", "v"], true),
            "a replica-reading tenant's WRITES still go to the master and may stage"
        );

        // No routable key: those go to pair 0 by a separate rule.
        assert!(!may_stage(&["MGET"], false));

        // Scripts never stage (ADR-0051): `data_command` turns an EVALSHA
        // into an EVAL from this proxy's cache, and remembers every EVAL.
        // Staged raw, an EVALSHA would reach a seat that never saw the text.
        for script in [
            &[
                "EVALSHA",
                "c3f8721cbb97f72bc19e972846bd7aaf91901658",
                "1",
                "k",
                "t",
            ][..],
            &["EVAL", "return 1", "1", "k"],
            &["SCRIPT", "LOAD", "return 1"],
        ] {
            assert!(!may_stage(script, false), "{script:?}");
        }
        assert_eq!(
            route_key(&["EVAL", "return 1", "1", "k"].map(|p| p.as_bytes().to_vec())),
            Some(&b"k"[..])
        );
        assert_eq!(
            route_key(&["SCRIPT", "LOAD", "x"].map(|p| p.as_bytes().to_vec())),
            None
        );
        // BUG-0221: a keyspace SCAN's argument is its cursor.
        assert_eq!(
            route_key(&["SCAN", "0"].map(|p| p.as_bytes().to_vec())),
            None
        );
        assert_eq!(
            route_key(&["SSCAN", "s", "0"].map(|p| p.as_bytes().to_vec())),
            Some(&b"s"[..])
        );

        // An MGET within one slot is ordinary keyed traffic and still stages;
        // only one that `split_mget` would split is held back (ADR-0048).
        assert!(may_stage(&["MGET", "k"], false));
        assert!(may_stage(&["MGET", "{u}a", "{u}b"], false));

        // Unknown verbs earn the node's own error on the ordinary path.
        assert!(!may_stage(&["NOTACOMMAND", "k"], false));
    }
}

#[cfg(test)]
mod split_tests {
    use super::{Value, assemble_mget, group_by_owner, group_by_slot, spans_slots};

    fn keys(ks: &[&str]) -> Vec<Vec<u8>> {
        ks.iter().map(|k| k.as_bytes().to_vec()).collect()
    }

    /// BUG-0179: keys on two pairs make two groups, in first-seen order,
    /// each holding every key that pair owns.
    #[test]
    fn keys_on_two_pairs_make_two_groups() {
        let route = |k: &[u8]| Some(if k.starts_with(b"x") { "A" } else { "B" }.to_string());
        let g = group_by_owner(&keys(&["x1", "y1", "x2", "y2"]), route);
        assert_eq!(g.len(), 2);
        assert_eq!(g[0], (Some("A".to_string()), keys(&["x1", "x2"])));
        assert_eq!(g[1], (Some("B".to_string()), keys(&["y1", "y2"])));
    }

    /// One owner is one group: the caller forwards the ORIGINAL command.
    #[test]
    fn keys_on_one_pair_are_one_group() {
        let g = group_by_owner(&keys(&["a", "b", "c"]), |_| Some("A".to_string()));
        assert_eq!(g.len(), 1);
        assert_eq!(g[0].1.len(), 3);
    }

    /// A key whose master is not known yet is its own group, left to
    /// `forward`'s rediscovery, never silently dropped.
    #[test]
    fn an_unrouted_key_is_kept() {
        let g = group_by_owner(&keys(&["a", "b"]), |k| (k == b"a").then(|| "A".to_string()));
        assert_eq!(g.len(), 2);
        assert_eq!(g[1], (None, keys(&["b"])));
    }

    fn bulk(v: &str) -> Value {
        Value::Bulk(Some(v.as_bytes().to_vec()))
    }

    /// ADR-0048: `a` (slot 15495) and `b` (slot 3300) are two slots, on the
    /// two pairs of a two-pair fleet; a hash tag makes one slot of any keys.
    #[test]
    fn spans_slots_is_about_slots_not_names() {
        assert!(spans_slots(&keys(&["a", "b"])));
        assert!(!spans_slots(&keys(&["{u}a", "{u}b"])));
        assert!(!spans_slots(&keys(&["a", "a"])));
        assert!(!spans_slots(&keys(&["a"])));
    }

    /// Groups hold POSITIONS, in first-seen order, and a repeated key is
    /// asked for as often as the caller asked.
    #[test]
    fn group_by_slot_keeps_positions() {
        let g = group_by_slot(&keys(&["a", "b", "a", "{u}x", "{u}y"]));
        assert_eq!(g.len(), 3);
        assert_eq!(g[0], (15495, vec![0, 2]));
        assert_eq!(g[1], (3300, vec![1]));
        assert_eq!(g[2].1, vec![3, 4]);
    }

    /// Values go back where they were asked for; a missing key is nil in its
    /// own position, not shifted into another's.
    #[test]
    fn assemble_puts_each_value_back_in_place() {
        let g = group_by_slot(&keys(&["a", "b", "a", "c"]));
        // a=15495, b=3300, c=7365: three groups.
        let replies = vec![
            Value::Array(Some(vec![bulk("A"), bulk("A")])),
            Value::Array(Some(vec![Value::Bulk(None)])),
            Value::Array(Some(vec![bulk("C")])),
        ];
        assert_eq!(
            assemble_mget(4, &g, replies),
            Value::Array(Some(vec![
                bulk("A"),
                Value::Bulk(None),
                bulk("A"),
                bulk("C")
            ]))
        );
    }

    /// A pair that cannot be read fails the whole MGET. Answering nil for its
    /// keys would read as a cache miss, the silent failure ADR-0048 exists to
    /// end.
    #[test]
    fn an_error_from_one_slot_fails_the_call() {
        let g = group_by_slot(&keys(&["a", "b"]));
        let replies = vec![
            Value::Array(Some(vec![bulk("A")])),
            Value::Error("ERR no reachable master for this slot".into()),
        ];
        assert_eq!(
            assemble_mget(2, &g, replies),
            Value::Error("ERR no reachable master for this slot".into())
        );
    }

    /// A reply of the wrong length, or not an array, is refused rather than
    /// padded: nothing may be filled in as nil.
    #[test]
    fn a_short_or_odd_reply_is_refused() {
        let g = group_by_slot(&keys(&["a", "a", "b"]));
        let short = vec![
            Value::Array(Some(vec![bulk("A")])),
            Value::Array(Some(vec![bulk("B")])),
        ];
        assert!(matches!(assemble_mget(3, &g, short), Value::Error(_)));
        let odd = vec![
            Value::Simple("OK".into()),
            Value::Array(Some(vec![bulk("B")])),
        ];
        assert!(matches!(assemble_mget(3, &g, odd), Value::Error(_)));
    }
}

#[cfg(test)]
mod client_tests {
    use super::{ClientConn, Value};
    use flint_resp::Proto;

    fn cmd(c: &mut ClientConn, parts: &[&str]) -> Value {
        let args: Vec<Vec<u8>> = parts.iter().map(|p| p.as_bytes().to_vec()).collect();
        c.command(&args, Proto::Resp2)
    }

    /// BUG-0183: what redis-py, go-redis and node-redis send when they are
    /// given a connection name, and read back.
    #[test]
    fn setname_getname_round_trip_and_an_empty_name_clears() {
        let mut c = ClientConn::new();
        assert_eq!(cmd(&mut c, &["CLIENT", "GETNAME"]), Value::Bulk(None));
        assert_eq!(
            cmd(&mut c, &["client", "setname", "myapp"]),
            Value::Simple("OK".into())
        );
        assert_eq!(
            cmd(&mut c, &["CLIENT", "GETNAME"]),
            Value::Bulk(Some(b"myapp".to_vec()))
        );
        assert_eq!(
            cmd(&mut c, &["CLIENT", "SETNAME", ""]),
            Value::Simple("OK".into())
        );
        assert_eq!(cmd(&mut c, &["CLIENT", "GETNAME"]), Value::Bulk(None));
    }

    /// Upstream's validation and errors, so a client that handles Redis's
    /// replies handles these.
    #[test]
    fn invalid_names_and_unknown_subcommands_are_refused_as_upstream() {
        let mut c = ClientConn::new();
        assert!(
            matches!(cmd(&mut c, &["CLIENT", "SETNAME", "my app"]), Value::Error(e) if e.contains("cannot contain spaces"))
        );
        assert_eq!(
            cmd(&mut c, &["CLIENT", "GETNAME"]),
            Value::Bulk(None),
            "a refused name is not kept"
        );
        assert!(
            matches!(cmd(&mut c, &["CLIENT", "SETNAME"]), Value::Error(e) if e.contains("'client|setname'"))
        );
        assert!(
            matches!(cmd(&mut c, &["CLIENT", "LIST"]), Value::Error(e) if e.starts_with("ERR unknown subcommand 'LIST'"))
        );
        assert!(
            matches!(cmd(&mut c, &["CLIENT", "SETINFO", "LIB-FOO", "x"]), Value::Error(e) if e.contains("Unrecognized option"))
        );
        assert_eq!(
            cmd(&mut c, &["CLIENT", "SETINFO", "lib-name", "redis-py"]),
            Value::Simple("OK".into())
        );
    }

    /// Ids are distinct per connection, and INFO reports this one.
    #[test]
    fn id_is_per_connection_and_info_describes_this_one() {
        let mut a = ClientConn::new();
        let mut b = ClientConn::new();
        assert_ne!(
            cmd(&mut a, &["CLIENT", "ID"]),
            cmd(&mut b, &["CLIENT", "ID"])
        );
        cmd(&mut a, &["CLIENT", "SETNAME", "svc"]);
        cmd(&mut a, &["CLIENT", "SETINFO", "LIB-VER", "7.0.1"]);
        let Value::Bulk(Some(info)) = cmd(&mut a, &["CLIENT", "INFO"]) else {
            panic!("CLIENT INFO must be a bulk string");
        };
        let info = String::from_utf8(info).expect("utf-8");
        assert!(
            info.starts_with(&format!("id={} name=svc db=0 resp=2 ", a.id)),
            "{info:?}"
        );
        assert!(
            info.contains("lib-ver=7.0.1") && info.ends_with('\n'),
            "{info:?}"
        );
    }
}

#[cfg(test)]
mod info_tests {
    use super::{Value, info_reply, info_wants, policy_from_flintinfo};

    fn text(v: Value) -> String {
        match v {
            Value::Bulk(Some(b)) => String::from_utf8(b).expect("utf-8"),
            other => panic!("INFO must be a bulk string, got {other:?}"),
        }
    }

    /// BUG-0176: ioredis's ready check reads `loading`, and anything but `0`
    /// makes it wait; an error makes it reconnect forever.
    #[test]
    fn bare_info_says_loading_0_and_names_the_build() {
        let t = text(info_reply(&[], "v9.9.9", None));
        assert!(t.contains("\r\nloading:0\r\n"), "{t:?}");
        assert!(t.contains("flint_version:v9.9.9\r\n"), "{t:?}");
        assert!(t.starts_with("# Server\r\n"), "{t:?}");
        // Every line is a header, blank, or field:value -- what every
        // client's parser splits on.
        for line in t.split("\r\n") {
            assert!(
                line.is_empty() || line.starts_with("# ") || line.contains(':'),
                "unparseable line {line:?}"
            );
        }
    }

    #[test]
    fn sections_filter_case_insensitively_and_unknown_is_empty_not_an_error() {
        let only = |names: &[&str]| {
            let args: Vec<Vec<u8>> = names.iter().map(|n| n.as_bytes().to_vec()).collect();
            text(info_reply(&args, "v", None))
        };
        assert_eq!(only(&["Persistence"]), "# Persistence\r\nloading:0\r\n");
        assert!(!only(&["server"]).contains("loading"));
        assert_eq!(
            only(&["keyspace"]),
            "",
            "Redis answers an unknown section with nothing"
        );
        for every in ["all", "EVERYTHING", "default"] {
            let t = only(&[every]);
            assert!(
                t.contains("# Server") && t.contains("# Persistence"),
                "{every}: {t:?}"
            );
        }
    }

    /// ADR-0052 D1: the version Valkey reports, in the server section, and
    /// Flint's own beside it. rq reads `redis_version` from `INFO` and fails
    /// without it; BullMQ reads it and refuses anything below 5.0.0.
    #[test]
    fn the_server_section_reports_valkeys_redis_version_and_flints_own() {
        let t = text(info_reply(&[b"server".to_vec()], "v", None));
        assert!(t.contains("\r\nredis_version:7.2.4\r\n"), "{t:?}");
        assert!(t.contains("\r\nflint_version:v\r\n"), "{t:?}");
    }

    /// BUG-0192: Sidekiq warns that its data will be evicted unless
    /// `maxmemory_policy` says `noeviction`. It is the tenant's seat that
    /// knows, and a seat that does not say leaves the section out.
    #[test]
    fn maxmemory_policy_is_the_tenants_own_and_never_a_guess() {
        let info = b"role:master\r\nevictable_ns:cache,thumbs\r\nuptime_ms:5\r\n";
        assert_eq!(policy_from_flintinfo(info, b"jobs"), Some("noeviction"));
        assert_eq!(policy_from_flintinfo(info, b"cache"), Some("allkeys-lru"));
        assert_eq!(policy_from_flintinfo(info, b"cach"), Some("noeviction"));
        let none = b"role:master\r\nevictable_ns:\r\n";
        assert_eq!(policy_from_flintinfo(none, b"jobs"), Some("noeviction"));
        assert_eq!(policy_from_flintinfo(b"role:master\r\n", b"jobs"), None);
        let t = text(info_reply(&[b"memory".to_vec()], "v", Some("noeviction")));
        assert_eq!(t, "# Memory\r\nmaxmemory_policy:noeviction\r\n");
        assert!(text(info_reply(&[], "v", Some("noeviction"))).contains("# Memory"));
        assert_eq!(text(info_reply(&[b"memory".to_vec()], "v", None)), "");
        assert!(!info_wants(&[b"server".to_vec()], "memory"));
        assert!(info_wants(&[b"ALL".to_vec()], "memory"));
    }
}

#[cfg(test)]
mod route_tests {
    use super::*;

    /// BUG-0278: BLMPOP's count is the client's. One near usize::MAX wrapped
    /// `3 + n` past the check and panicked this client's task; it is one
    /// attempt now, the whole command, which the seat refuses.
    #[test]
    fn a_blmpop_count_near_usize_max_is_one_attempt_not_a_panic() {
        let a = |parts: &[&str]| -> Vec<Vec<u8>> {
            parts.iter().map(|p| p.as_bytes().to_vec()).collect()
        };
        let two = a(&["BLMPOP", "0", "2", "x", "y", "LEFT"]);
        let keys: Vec<Vec<u8>> = super::pop_attempts(&two, b"raw")
            .into_iter()
            .map(|(one, _)| one[3].clone())
            .collect();
        assert_eq!(keys, vec![b"x".to_vec(), b"y".to_vec()], "the control");
        for n in [usize::MAX - 2, usize::MAX - 1, usize::MAX] {
            let args = a(&["BLMPOP", "0", &n.to_string(), "x", "y", "LEFT"]);
            let got = super::pop_attempts(&args, b"raw");
            assert_eq!(got.len(), 1, "count {n}");
            assert_eq!(got[0].0, args, "count {n}: the whole command");
        }
    }

    /// ADR-0060 amendment 3, part 1: an `FT.SEARCH` is granted a channel for
    /// its page, and every other family command the configured budget.
    #[test]
    fn an_ft_search_is_granted_a_channel_for_its_page() {
        let t = topo(vec![], vec![]);
        let a = |parts: &[&str]| -> Vec<Vec<u8>> {
            parts.iter().map(|p| p.as_bytes().to_vec()).collect()
        };
        let (base, wait) = (t.family_budget, t.family_deadline);
        assert_eq!(
            family_grant(&t, &a(&["VEC.SET", "s", "a", "1,0"])),
            (base, wait)
        );
        assert_eq!(
            family_grant(&t, &a(&["FT.SEARCH", "i", "*"])),
            (base, wait),
            "10 results fit the configured budget"
        );
        let (b, w) = family_grant(&t, &a(&["FT.SEARCH", "i", "*", "LIMIT", "0", "500"]));
        assert_eq!(b, 516);
        assert_eq!(w, wait + Duration::from_millis(516 - base));
        let (b, _) = family_grant(&t, &a(&["ft.search", "i", "*", "limit", "0", "99999999"]));
        assert_eq!(b, FT_PAGE_MAX + 16, "a page past 10,000 is granted 10,000");
        // A parameter's value, or a returned field, named LIMIT is not one.
        let q = [
            "FT.SEARCH",
            "i",
            "*",
            "PARAMS",
            "2",
            "LIMIT",
            "9999",
            "RETURN",
            "1",
            "LIMIT",
        ];
        assert_eq!(ft_search_page(&a(&q)), 10);
        let q = [
            "FT.SEARCH",
            "i",
            "*",
            "RETURN",
            "2",
            "a",
            "b",
            "LIMIT",
            "10",
            "300",
        ];
        assert_eq!(ft_search_page(&a(&q)), 300);
        let q = ["FT.SEARCH", "i", "*", "PARAMS", "18446744073709551615", "x"];
        assert_eq!(
            ft_search_page(&a(&q)),
            10,
            "a huge count steps past the end"
        );
    }

    /// A minimal Topology: one cluster view with the given pairs/masters/
    /// ranges, everything else inert. The routing logic under test reads
    /// only clusters/level0.
    fn topo(pairs: Vec<Vec<String>>, masters: Vec<Option<String>>) -> Topology {
        Topology {
            rediscover_gate: Mutex::new(HashMap::new()),
            clusters: vec![ClusterView {
                routing: RwLock::new(Routing {
                    pairs,
                    masters,
                    ranges: Vec::new(),
                }),
                moved: RwLock::new(HashMap::new()),
                exceptions: RwLock::new(HashMap::new()),
            }],
            level0: RwLock::new(flint_slot::SlotIntervals::single(0)),
            tenants: RwLock::new(HashMap::new()),
            replica_rr: AtomicUsize::new(0),
            auth_counts: RwLock::new(HashMap::new()),
            stat_conns_total: std::sync::atomic::AtomicU64::new(0),
            stat_shed_total: std::sync::atomic::AtomicU64::new(0),
            stat_moved_learned: std::sync::atomic::AtomicU64::new(0),
            stat_auth_ok_total: std::sync::atomic::AtomicU64::new(0),
            stat_auth_fail_total: std::sync::atomic::AtomicU64::new(0),
            stat_admin_denied_total: std::sync::atomic::AtomicU64::new(0),
            admin_denied_log: std::sync::Mutex::new((None, 0)),
            stat_commands_total: std::sync::atomic::AtomicU64::new(0),
            stat_commands_read_total: std::sync::atomic::AtomicU64::new(0),
            stat_commands_write_total: std::sync::atomic::AtomicU64::new(0),
            stat_active: AtomicUsize::new(0),
            hotkeys: HotKeySketch::new(),
            latency: latency::LatencyHistograms::default(),
            errors: errors::ErrorCounts::default(),
            quota: RwLock::new(HashMap::new()),
            placed: RwLock::new(HashMap::new()),
            buckets: std::sync::Mutex::new(HashMap::new()),
            stat_quota_throttled_total: std::sync::atomic::AtomicU64::new(0),
            stat_quota_write_shed_total: std::sync::atomic::AtomicU64::new(0),
            cache: cache::ProxyCache::new(0, 0),
            open_mode: true,
            ready: std::sync::atomic::AtomicBool::new(true),
            backend_tls: None,
            fanout_timeout: FANOUT_TIMEOUT_DEFAULT,
            cert_path: None,
            admin_digests: RwLock::new(Vec::new()),
            last_promote_hint: RwLock::new(String::new()),
            channel_tokens: std::sync::Mutex::new(HashMap::new()),
            families: RwLock::new(Vec::new()),
            indexed: RwLock::new(HashMap::new()),
            coproc_pool: std::sync::Mutex::new(HashMap::new()),
            edge_advertise: None,
            coproc_inflight: std::sync::atomic::AtomicUsize::new(0),
            coproc_max_inflight: 64,
            family_budget: FAMILY_CHANNEL_BUDGET,
            family_deadline: FAMILY_CHANNEL_DEADLINE,
        }
    }

    /// BUG-0225: a HELLO naming the connection as `CLIENT SETNAME` would
    /// refuse is refused, as upstream refuses it, and the dialect stays as it
    /// was. It used to answer the handshake and drop the name.
    #[test]
    fn a_hello_with_a_name_setname_refuses_is_refused() {
        let t = Arc::new(two_pair_topo());
        let a = |p: &[&str]| p.iter().map(|x| x.as_bytes().to_vec()).collect::<Vec<_>>();
        let (mut ns, mut rr, mut lc, mut aw, mut admin) = (None, false, false, false, false);
        let mut proto = flint_resp::Proto::Resp2;
        let mut hello = |args: &[&str], proto: &mut flint_resp::Proto| {
            auth_step(
                &t,
                &mut ns,
                &mut rr,
                &mut lc,
                &mut aw,
                &mut admin,
                proto,
                &a(args),
            )
        };
        assert!(matches!(
            hello(&["HELLO", "3", "SETNAME", "my app"], &mut proto),
            AuthStep::Reply(Value::Error(e)) if e == CLIENT_NAME_INVALID
        ));
        assert_eq!(
            proto,
            flint_resp::Proto::Resp2,
            "a refused HELLO switched dialect"
        );
        assert!(matches!(
            hello(&["HELLO", "3", "SETNAME", "my-app"], &mut proto),
            AuthStep::Reply(Value::Map(_))
        ));
        assert_eq!(proto, flint_resp::Proto::Resp3);
    }

    /// ZUNION, ZINTER, ZDIFF, ZINTERCARD and SINTERCARD route by their first
    /// key, which follows the count in `args[1]`.
    #[test]
    fn the_algebra_routes_by_the_key_after_its_count() {
        for name in ["ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD", "SINTERCARD"] {
            let args = [name, "2", "{t}a", "{t}b"].map(|p| p.as_bytes().to_vec());
            assert_eq!(route_key(&args), Some(&b"{t}a"[..]), "{name}");
        }
        let store = ["ZDIFFSTORE", "{t}d", "1", "{t}a"].map(|p| p.as_bytes().to_vec());
        assert_eq!(route_key(&store), Some(&b"{t}d"[..]));
    }

    /// BITOP's key is its destination, `args[2]`; `args[1]` is the
    /// operator. It routes by the destination, and a BITOP through this
    /// proxy drops the destination's near-cache entry, not one named after
    /// the operator, which would leave the destination serving its value
    /// from before the BITOP.
    #[test]
    fn bitop_routes_and_invalidates_by_its_destination() {
        let bitop = ["BITOP", "AND", "{t}dst", "{t}src"].map(|p| p.as_bytes().to_vec());
        assert_eq!(route_key(&bitop), Some(&b"{t}dst"[..]));
        let mut t = topo(vec![vec!["a:1".into()]], vec![Some("a:1".into())]);
        t.cache = cache::ProxyCache::new(60_000, 1 << 20);
        for k in [&b"{t}dst"[..], b"AND"] {
            t.cache.put(b"ns", k, b"v");
        }
        cache_invalidate_written(&t, b"ns", &bitop);
        assert_eq!(t.cache.get(b"ns", b"{t}dst"), None);
        assert_eq!(t.cache.get(b"ns", b"AND"), Some(b"v".to_vec()));
    }

    fn two_pair_topo() -> Topology {
        topo(
            vec![vec!["a:1".into()], vec!["b:1".into()]],
            vec![Some("a:1".into()), Some("b:1".into())],
        )
    }

    /// Pair 0's master is "a:1", which nothing answers on in a unit test, so
    /// a re-probe necessarily resolves to None. That makes masters[0]
    /// flipping Some -> None the OBSERVABLE PROOF that rediscover_for ran —
    /// and re-seeding it before a suppressed hint proves the negative just
    /// as directly. A test that only asserted the stored hint string would
    /// pass even if the re-probe were never wired up at all.
    fn master0(t: &Topology) -> Option<String> {
        t.clusters[0].routing.read().expect("routing lock").masters[0].clone()
    }
    fn seed_master0(t: &Topology) {
        t.clusters[0].routing.write().expect("routing lock").masters[0] = Some("a:1".into());
    }

    #[test]
    fn a_changed_promote_hint_reprobes_the_pair() {
        let t = two_pair_topo();
        assert_eq!(master0(&t), Some("a:1".into()), "precondition");
        t.apply_promote_hint("a:1|1");
        assert_eq!(master0(&t), None, "a new hint must trigger a re-probe");
    }

    #[test]
    fn family_table_parses_and_matches_by_prefix() {
        // Wire form -> table. "=skipme" has an empty prefix (dropped); "JSON.="
        // has empty endpoints (KEPT — a registered family with no endpoint is
        // still -COPROCUNAVAIL, not "unregistered and routed to the master").
        let fams = parse_families(" VEC.=a:1, b:2 ; se=c:3 ; =skipme ; JSON.= ");
        let prefixes: Vec<String> = fams
            .iter()
            .map(|(p, _)| String::from_utf8_lossy(p).into_owned())
            .collect();
        assert_eq!(
            prefixes,
            vec!["VEC.", "SE", "JSON."],
            "prefixes uppercased, empty-prefix entry dropped"
        );
        assert_eq!(fams[0].1, vec!["a:1", "b:2"]);
        assert!(fams[2].1.is_empty(), "JSON. registered with no endpoints");

        // family_registered is a pure, case-insensitive prefix match. The
        // caller (data_command) gates it behind !is_write && !is_read, so the
        // fact that "SETEX" matches the SE family here is harmless — the
        // resolution order, not this fn, keeps SETEX a write.
        let t = two_pair_topo();
        t.apply_families("VEC.=a:1;SE=b:2");
        assert!(t.family_registered(b"VEC.SET"));
        assert!(t.family_registered(b"vec.get"), "case-insensitive");
        assert!(
            t.family_registered(b"SETEX"),
            "prefix match, resolution order handles the rest"
        );
        assert!(!t.family_registered(b"MAT.MUL"), "unregistered prefix");
        assert!(!t.family_registered(b"GET"));
        // An emptied table registers nothing (a CP that clears element 7).
        t.apply_families("");
        assert!(!t.family_registered(b"VEC.SET"));
    }

    /// D3: family admission is bounded FIRST under pressure. Reservations up to
    /// the cap succeed; the next is shed (`None`); dropping a guard frees
    /// exactly one slot, so the next reservation succeeds again. This is the
    /// counter that caps aggregate channel I/O — the data path is never bounded
    /// by it, which is why the shed here (a family command) is the correct one.
    #[test]
    fn family_inflight_cap_sheds() {
        let mut t = two_pair_topo();
        t.coproc_max_inflight = 2;

        let g1 = t.try_reserve_family();
        let g2 = t.try_reserve_family();
        assert!(
            g1.is_some() && g2.is_some(),
            "reservations up to the cap succeed"
        );
        assert!(
            t.try_reserve_family().is_none(),
            "at the cap, the next family command is shed"
        );

        drop(g1);
        let g3 = t.try_reserve_family();
        assert!(g3.is_some(), "dropping a guard frees exactly one slot");
        assert!(
            t.try_reserve_family().is_none(),
            "and only one — still at the cap"
        );

        drop(g2);
        drop(g3);
        // Fully drained: the cap is available again, counting up from zero.
        assert!(
            t.try_reserve_family().is_some(),
            "back to zero in-flight after every guard drops"
        );
    }

    /// D1 (corrected): a channel's data commands are exempt from the ops/s
    /// RATE — the family command paid that once at admission — but NOT from the
    /// storage over-quota shed. A co-processor that keeps writing to a tenant
    /// already over its storage cap would otherwise defeat the cap entirely, so
    /// the channel's writes are shed exactly like a direct write. This is the
    /// review gap: `rate_exempt` must not become storage-exempt.
    #[test]
    fn channel_data_is_rate_exempt_but_not_storage_exempt() {
        let t = two_pair_topo();
        let ns = b"nsA".as_slice();

        // over_quota=true, no ops/s limit: only the storage verdict is live.
        t.quota
            .write()
            .expect("quota lock")
            .insert(ns.to_vec(), (0, true));
        // A channel WRITE to an over-quota tenant is still shed with -QUOTA,
        // even though it is rate-exempt (rate_exempt=true).
        match t.quota_gate(ns, b"SET", true, true) {
            Some(Value::Error(e)) => {
                assert!(
                    e.starts_with("QUOTA"),
                    "storage shed must apply to a channel write: {e}"
                )
            }
            other => panic!("expected -QUOTA on an over-quota channel write, got {other:?}"),
        }
        // A channel READ is served — the storage verdict only sheds writes.
        assert!(
            t.quota_gate(ns, b"GET", false, true).is_none(),
            "reads are served over-quota, channel or not"
        );
        // PFCOUNT is a write that grows nothing (it may store its count in
        // the HLL), so it is served over quota, as Redis serves it at
        // maxmemory; PFADD is shed.
        assert!(t.quota_gate(ns, b"PFCOUNT", true, false).is_none());
        assert!(t.quota_gate(ns, b"PFADD", true, false).is_some());

        // rate=1, not over quota: now the ops/s bucket is the only gate.
        t.quota
            .write()
            .expect("quota lock")
            .insert(ns.to_vec(), (1, false));
        // Direct tenant traffic (rate_exempt=false) spends its one burst token,
        // then the next op in the same instant is THROTTLED.
        assert!(
            t.quota_gate(ns, b"GET", false, false).is_none(),
            "first tenant op passes"
        );
        match t.quota_gate(ns, b"GET", false, false) {
            Some(Value::Error(e)) => {
                assert!(
                    e.starts_with("THROTTLED"),
                    "tenant throttled after burst: {e}"
                )
            }
            other => panic!("expected THROTTLED on the second tenant op, got {other:?}"),
        }
        // A channel (rate_exempt=true) is never throttled by the ops/s bucket,
        // however many times it is called — the D1 rate exemption still holds.
        for _ in 0..1000 {
            assert!(
                t.quota_gate(ns, b"GET", false, true).is_none(),
                "channel data commands are rate-exempt"
            );
        }
    }

    /// D3: a co-processor's CHANNEL must not itself trigger a family command.
    /// A channel issuing `VEC.SET` would re-enter family_command, reserve a
    /// fresh in-flight slot and mint a new token with a fresh budget/deadline —
    /// the unbounded re-entry the resource class exists to cap. It is refused
    /// flatly with no slot taken, while the SAME command on a normal connection
    /// still routes to the family path.
    #[test]
    fn a_channel_cannot_issue_a_family_command() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        tokio::task::LocalSet::new().block_on(&rt, a_channel_cannot_issue_a_family_command_inner());
    }

    async fn a_channel_cannot_issue_a_family_command_inner() {
        let t = Arc::new(two_pair_topo());
        t.families
            .write()
            .expect("families lock")
            .push((b"VEC.".to_vec(), vec!["127.0.0.1:1".into()]));
        let args: Vec<Vec<u8>> = vec![b"VEC.SET".to_vec(), b"k".to_vec(), b"v".to_vec()];
        let mut backends = None;

        // On a CHANNEL: refused flatly, and no in-flight slot is reserved (D3).
        let mut txn_ch = ProxyTxn::default();
        let on_channel = data_command(
            &t,
            &mut backends,
            &mut txn_ch,
            b"nsA",
            &args,
            b"",
            false,
            false,
            false,
            true,
            Prefetch::None,
            &mut Sleep,
        )
        .await;
        match on_channel {
            Value::Error(e) => assert!(
                e.contains("not available on a co-processor channel"),
                "a channel's family command must be refused flatly: {e}"
            ),
            other => panic!("expected a flat refusal on a channel, got {other:?}"),
        }
        assert_eq!(
            t.coproc_inflight.load(std::sync::atomic::Ordering::Acquire),
            0,
            "the refused channel command must NOT reserve an in-flight slot"
        );

        // On a NORMAL connection: the SAME command still takes the family path
        // (COPROCUNAVAIL here, since the test topo advertises no callback edge).
        let mut txn = ProxyTxn::default();
        let on_client = data_command(
            &t,
            &mut backends,
            &mut txn,
            b"nsA",
            &args,
            b"",
            false,
            false,
            false,
            false,
            Prefetch::None,
            &mut Sleep,
        )
        .await;
        match on_client {
            Value::Error(e) => assert!(
                e.contains("COPROCUNAVAIL"),
                "a normal connection's family command still routes to the family path: {e}"
            ),
            other => panic!("expected COPROCUNAVAIL on a normal connection, got {other:?}"),
        }
    }

    /// The discriminator BUG-0055 turns on: back off only when the re-probe
    /// left routing pointing at the address that just refused us.
    ///
    /// Both directions asserted, because a predicate that always returned
    /// `true` would restore the unconditional sleep and one that always
    /// returned `false` would remove it entirely — and each of those is a
    /// previously-shipped behaviour, so neither would look obviously wrong.
    #[test]
    fn still_master_is_true_only_while_routing_names_the_refusing_seat() {
        let t = two_pair_topo();
        seed_master0(&t);
        assert!(
            t.still_master("a:1"),
            "routing names a:1 as master, so there is nothing new to retry against \
             and the caller must back off"
        );
        // A re-probe that finds no master clears the slot — the failover case.
        t.rediscover_after_failure("a:1");
        assert_eq!(
            master0(&t),
            None,
            "precondition: the probe cleared the slot"
        );
        assert!(
            !t.still_master("a:1"),
            "routing has moved off a:1, so a retry has somewhere else to go and \
             sleeping would only add latency"
        );
        // An address that was never a master anywhere.
        assert!(!t.still_master("z:9"), "an unknown address is not a master");
    }

    /// BUG-0052: while a probe is IN FLIGHT, every other caller for that
    /// address must be absorbed — however long the probe takes.
    ///
    /// The old gate stored only "a probe started at t" and compared against a
    /// 250 ms window, while `discover_master`'s read timeout is 800 ms PER
    /// NODE. So a caller arriving after 250 ms of an 800 ms probe found the
    /// window expired and started a second concurrent probe, each racing a
    /// write into `routing.masters`.
    ///
    /// The existing `simultaneous_request_failures_cause_one_reprobe` cannot
    /// see this: its address resolves to nothing, so every probe finishes in
    /// microseconds and no caller ever arrives during one. This test CONTROLS
    /// the duration — a listener that accepts and never answers, so the probe
    /// blocks on the read timeout — and has a second caller arrive at 300 ms,
    /// deliberately PAST the debounce window and INSIDE the probe.
    /// BUG-0041. A masterless window LONGER THAN THE OLD BUDGET is absorbed.
    ///
    /// This is the only automated exercise of `RETRY_BUDGET`'s new value. The
    /// old 5 s was the same size as the window it had to outlast (measured
    /// 4.3-4.6 s recommendation-to-promotion, plus detection), so a write in
    /// flight at a master's death spent the whole budget and returned
    /// `-ERR no reachable master for this slot`. At 10 s it waits and then
    /// succeeds.
    ///
    /// **IT COSTS SIX SECONDS, on a suite that otherwise runs in under one.**
    /// Stated rather than hidden, because the next person to see it will want
    /// to delete it. The property is a WALL-CLOCK deadline and there is no
    /// honest way to test it without spending wall clock: a shorter outage
    /// passes at either budget and proves nothing, and asserting the constant
    /// equals 10 is a change-detector that would not have caught the original
    /// bug either. Six seconds is the cheapest number that fails at 5 and
    /// passes at 10.
    #[test]
    fn a_masterless_window_longer_than_the_old_budget_is_absorbed() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicBool, Ordering};

        const OUTAGE: Duration = Duration::from_secs(6);

        let lp = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = format!(
            "127.0.0.1:{}",
            lp.local_addr().expect("listener addr").port()
        );
        // A pair with no master until `OUTAGE` has passed: FLINTINFO answers
        // `role:replica`, so `discover_master` finds nothing and the retry
        // loop takes the no-target branch — which is the branch that emitted
        // the real error. Then it becomes a master and serves the write.
        let promoted = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&promoted);
        std::thread::spawn(move || {
            while let Ok(mut c) = lp.accept().map(|(c, _)| c) {
                let flag = Arc::clone(&flag);
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = c.read(&mut buf) {
                        if n == 0 {
                            return;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]).to_uppercase();
                        let reply: Vec<u8> = if req.contains("HELLO") {
                            b"%0\r\n".to_vec()
                        } else if req.contains("FLINTNS") {
                            b"+OK\r\n".to_vec()
                        } else if req.contains("FLINTINFO") {
                            if flag.load(Ordering::SeqCst) {
                                b"$11\r\nrole:master\r\n".to_vec()
                            } else {
                                b"$12\r\nrole:replica\r\n".to_vec()
                            }
                        } else {
                            b":1\r\n".to_vec()
                        };
                        if c.write_all(&reply).is_err() {
                            return;
                        }
                    }
                });
            }
        });

        // No master in the routing table: the loop must discover one.
        let t = Arc::new(topo(vec![vec![addr.clone()]], vec![None]));
        let flip = Arc::clone(&promoted);
        std::thread::spawn(move || {
            std::thread::sleep(OUTAGE);
            flip.store(true, Ordering::SeqCst);
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let local = tokio::task::LocalSet::new();
        let started = Instant::now();
        let reply = rt.block_on(local.run_until(async {
            let mut backends = Backends::new(b"t".to_vec(), None, false, FANOUT_TIMEOUT_DEFAULT);
            let args = vec![b"INCR".to_vec(), b"k".to_vec()];
            let mut raw = Vec::new();
            encode(
                &Value::Array(Some(
                    args.iter().map(|a| Value::Bulk(Some(a.clone()))).collect(),
                )),
                &mut raw,
            );
            forward(&t, &mut backends, b"t", &args, &raw, false).await
        }));
        let took = started.elapsed();

        // CAPABILITY: the outage must actually have spanned the old budget, or
        // this passes without exercising the change.
        assert!(
            took >= Duration::from_secs(5),
            "the call returned in {took:?}, inside the OLD 5s budget — the \
             fixture did not create a window this change is about"
        );
        match reply {
            Value::Integer(1) => {}
            Value::Error(e) => {
                panic!("a {OUTAGE:?} masterless window was not absorbed after {took:?}: {e:?}")
            }
            other => panic!("expected the retried :1, got {other:?}"),
        }
    }

    /// BUG-0199: a client's private connection is CLOSED when the client's
    /// session ends -- seen from the node's side, which is where the leak did
    /// its damage. The fake backend counts connections still open; a session
    /// runs `DBSIZE` (the admin class, so a private connection) and ends.
    ///
    /// Without the `Drop`, the backend saw the connection stay open for as
    /// long as the process lived: the reader task kept the read half, so the
    /// socket outlived every handle to it.
    #[test]
    fn a_sessions_private_connection_closes_when_the_session_ends() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let lp = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = lp.local_addr().expect("local addr").to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(AtomicUsize::new(0));
        {
            let (open, seen) = (Arc::clone(&open), Arc::clone(&seen));
            std::thread::spawn(move || {
                for c in lp.incoming() {
                    let Ok(mut c) = c else { return };
                    open.fetch_add(1, Ordering::SeqCst);
                    seen.fetch_add(1, Ordering::SeqCst);
                    let open = Arc::clone(&open);
                    std::thread::spawn(move || {
                        let mut buf = [0u8; 4096];
                        loop {
                            match c.read(&mut buf) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    let req = String::from_utf8_lossy(&buf[..n]).to_uppercase();
                                    let reply: &[u8] = if req.contains("HELLO") {
                                        b"%0\r\n"
                                    } else if req.contains("FLINTNS") {
                                        b"+OK\r\n"
                                    } else {
                                        b":7\r\n"
                                    };
                                    if c.write_all(reply).is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        open.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            });
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let local = tokio::task::LocalSet::new();
        let (reply, during) = rt.block_on(local.run_until(async {
            let mut backends = Backends::new(b"t".to_vec(), None, false, FANOUT_TIMEOUT_DEFAULT);
            let mut raw = Vec::new();
            encode(
                &Value::Array(Some(vec![Value::Bulk(Some(b"DBSIZE".to_vec()))])),
                &mut raw,
            );
            let reply = backends.call_slow(&addr, &raw).await;
            let during = open.load(Ordering::SeqCst);
            drop(backends);
            // Let the aborted reader and the dropped halves actually go.
            for _ in 0..50 {
                tokio::time::sleep(Duration::from_millis(10)).await;
                if open.load(Ordering::SeqCst) == 0 {
                    break;
                }
            }
            (reply, during)
        }));
        // The thread that counts EOF can lag the runtime by a scheduling slice.
        let deadline = Instant::now() + Duration::from_secs(2);
        while open.load(Ordering::SeqCst) != 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }

        assert!(
            matches!(reply, Ok(Value::Integer(7))),
            "the DBSIZE itself: {reply:?}"
        );
        // CAPABILITY: the call really held a private connection open, or the
        // assertion below is about nothing.
        assert_eq!(seen.load(Ordering::SeqCst), 1, "exactly one private dial");
        assert_eq!(
            during, 1,
            "the private connection was open while the session lived"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "the session ended and its private connection stayed open on the node \
             -- every verify run left two of these on the playground's master"
        );
    }

    /// BUG-0041's investigation ruled this OUT as that bug's cause and found
    /// it on the way: the proxy forwards `-LOADING` to the client.
    ///
    /// `flint-server` answers data commands with `-LOADING Flint is loading
    /// the dataset in memory` until its dataset is up, and justifies the
    /// spelling on the grounds that "every mainstream client library already
    /// retries" it. Flint's clients do not reach the node -- they reach this
    /// proxy, whose stated job is absorbing exactly these within the retry
    /// budget. It absorbed MOVED, TRYAGAIN and READONLY and forwarded the one
    /// whose entire meaning is "not yet", because the arms enumerate codes.
    ///
    /// The fake backend answers `-LOADING` to the first command and `:1` to
    /// the second, which is a restarted node finishing its load. A client must
    /// see `:1`.
    #[test]
    fn a_loading_backend_is_retried_and_never_reaches_the_client() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let lp = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = format!(
            "127.0.0.1:{}",
            lp.local_addr().expect("listener addr").port()
        );
        // Count COMMANDS, not connections: the proxy pools, so the retry may
        // well arrive on the same socket, and counting dials would measure
        // the pool rather than the retry.
        let seen = Arc::new(AtomicUsize::new(0));
        let seen_bg = Arc::clone(&seen);
        std::thread::spawn(move || {
            while let Ok(mut c) = lp.accept().map(|(c, _)| c) {
                let seen = Arc::clone(&seen_bg);
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = c.read(&mut buf) {
                        if n == 0 {
                            return;
                        }
                        // THREE KINDS OF TRAFFIC ARRIVE HERE and only one of
                        // them is the client's. `discover_master` probes with
                        // FLINTINFO, and the connection pool opens every
                        // socket with a RESP3 `HELLO 3` -- the first cut of
                        // this fake answered `-LOADING` to the HANDSHAKE, so
                        // the pool never got a usable connection, every
                        // attempt failed as a dead backend, and the LOADING
                        // path was never reached. The capability assert
                        // passed anyway, because a failed handshake still
                        // counts as a command seen. Discriminate by name.
                        let req = String::from_utf8_lossy(&buf[..n]).to_uppercase();
                        let reply: Vec<u8> = if req.contains("HELLO") {
                            // `dial` requires a RESP3 MAP here and rejects
                            // anything else as "backend refused RESP3".
                            b"%0\r\n".to_vec()
                        } else if req.contains("FLINTNS") {
                            // ...and a SIMPLE string for the namespace bind,
                            // which is the tenant boundary, not a formality.
                            b"+OK\r\n".to_vec()
                        } else if req.contains("FLINTINFO") {
                            // The length must match: `discover_master`
                            // decodes a Bulk and splits it on CRLF looking
                            // for exactly `role:master`. A wrong length makes
                            // the probe fail, routing goes to none, and the
                            // retry loop then spends its whole budget with
                            // nowhere to go -- which the capability assert
                            // below caught when this said $12 for 11 bytes.
                            b"$11\r\nrole:master\r\n".to_vec()
                        } else if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                            b"-LOADING Flint is loading the dataset in memory\r\n".to_vec()
                        } else {
                            b":1\r\n".to_vec()
                        };
                        if c.write_all(&reply).is_err() {
                            return;
                        }
                    }
                });
            }
        });

        let t = Arc::new(topo(vec![vec![addr.clone()]], vec![Some(addr.clone())]));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        // A LocalSet, because the async write path spawns non-Send tasks --
        // the same shape the real proxy runs under. Without it the first
        // `spawn_local` panics, which is a truthful signal that a bare
        // block_on is not the runtime this code lives in.
        let local = tokio::task::LocalSet::new();
        let reply = rt.block_on(local.run_until(async {
            let mut backends = Backends::new(b"t".to_vec(), None, false, FANOUT_TIMEOUT_DEFAULT);
            let args = vec![b"INCR".to_vec(), b"k".to_vec()];
            let mut raw = Vec::new();
            encode(
                &Value::Array(Some(
                    args.iter().map(|a| Value::Bulk(Some(a.clone()))).collect(),
                )),
                &mut raw,
            );
            forward(&t, &mut backends, b"t", &args, &raw, false).await
        }));

        // CAPABILITY ASSERT FIRST. If the backend was asked only once, the
        // proxy never retried and a passing equality below would be proving
        // that the fake never got to say LOADING at all.
        assert!(
            seen.load(Ordering::SeqCst) >= 2,
            "the backend saw {} data command(s): the proxy did not retry, so \
             this test never exercised the LOADING path",
            seen.load(Ordering::SeqCst)
        );
        match reply {
            Value::Integer(1) => {}
            Value::Error(e) if e.starts_with("LOADING") => {
                panic!("the client was shown -LOADING verbatim: {e:?}")
            }
            other => panic!("expected the retried :1, got {other:?}"),
        }
    }

    #[test]
    fn a_second_caller_during_a_slow_probe_is_absorbed() {
        use std::net::TcpListener;
        use std::sync::mpsc;

        // Accept and stay silent. `discover_master` connects, sends
        // FLINTINFO, and waits out its 800ms read timeout.
        let lp = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = format!(
            "127.0.0.1:{}",
            lp.local_addr().expect("listener addr").port()
        );
        std::thread::spawn(move || {
            let mut held = Vec::new();
            while let Ok((c, _)) = lp.accept() {
                held.push(c); // hold it open; never write
            }
        });

        let t = Arc::new(topo(vec![vec![addr.clone()]], vec![Some(addr.clone())]));

        // Caller one, in flight for ~800ms.
        let (tx, rx) = mpsc::channel();
        let t1 = Arc::clone(&t);
        let a1 = addr.clone();
        let h = std::thread::spawn(move || {
            let start = Instant::now();
            t1.rediscover_after_failure(&a1);
            let _ = tx.send(start.elapsed());
        });

        // Caller two arrives PAST the 250ms window and INSIDE the probe. This
        // is the case the old gate got wrong: it would find the window
        // expired and launch a concurrent probe, taking ~800ms itself.
        std::thread::sleep(Duration::from_millis(300));
        let start = Instant::now();
        t.rediscover_after_failure(&addr);
        let second = start.elapsed();

        let first = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("first probe finished");
        h.join().expect("probe thread");

        // Capability assert: if the probe was not actually slow, the second
        // caller never overlapped it and this proves nothing.
        assert!(
            first >= Duration::from_millis(250),
            "the probe finished in {first:?}, so the second caller did not arrive \
             during it and this test exercised nothing — the silent listener is \
             not holding the connection open"
        );
        assert!(
            second < Duration::from_millis(100),
            "a caller arriving during an in-flight probe took {second:?}: it \
             started its own concurrent probe instead of being absorbed (BUG-0052)"
        );

        // And the quiet period still applies once the probe is done.
        let start = Instant::now();
        t.rediscover_after_failure(&addr);
        assert!(
            start.elapsed() < Duration::from_millis(100),
            "the post-probe debounce did not absorb an immediate retry"
        );
    }

    #[test]
    fn a_repeated_promote_hint_does_not_reprobe() {
        let t = two_pair_topo();
        t.apply_promote_hint("a:1|1");
        seed_master0(&t);
        t.apply_promote_hint("a:1|1");
        assert_eq!(
            master0(&t),
            Some("a:1".into()),
            "replaying the same hint (a re-push, or a reconnect) must not re-probe"
        );
    }

    /// The herd a pooled-connection death produces must cost ONE re-probe.
    ///
    /// A pooled connection fails every in-flight command on it at once, and
    /// each caller independently asks for rediscovery. On a fleet that turned
    /// one death into 198 routing transitions, the master flapping
    /// `addr -> none -> addr` inside milliseconds while concurrent probes
    /// raced each other, and throughput collapsed to 0.12x with a 10 s p99.9.
    #[test]
    fn simultaneous_request_failures_cause_one_reprobe() {
        let t = two_pair_topo();
        seed_master0(&t);
        // First failure probes for real: "a:1" does not resolve, so the probe
        // finds no master and clears the slot.
        t.rediscover_after_failure("a:1");
        assert_eq!(
            master0(&t),
            None,
            "the first failure must actually re-probe"
        );
        // The rest of the herd arrives while that probe is still fresh and
        // must be absorbed — if they probed too, they would each race a write
        // into the routing table.
        seed_master0(&t);
        for _ in 0..32 {
            t.rediscover_after_failure("a:1");
        }
        assert_eq!(
            master0(&t),
            Some("a:1".into()),
            "32 further failures within the debounce must not re-probe at all"
        );
    }

    /// Coalescing must never swallow control-plane news. A promote hint says
    /// the topology HAS changed; a request failure only says one caller saw a
    /// symptom. Suppressing the former delays real failover.
    #[test]
    fn a_promote_hint_is_never_debounced() {
        let t = two_pair_topo();
        seed_master0(&t);
        t.rediscover_after_failure("a:1"); // arms the gate
        seed_master0(&t);
        t.apply_promote_hint("a:1|9");
        assert_eq!(
            master0(&t),
            None,
            "a promote hint must re-probe even immediately after a failure-driven one"
        );
    }

    /// The CP does not persist the hint, so after a CP restart a generation
    /// legitimately goes BACKWARDS. Comparing for ordering would ignore
    /// every subsequent hint forever, and the symptom would be a failover
    /// that is intermittently slow for reasons that look like the network.
    #[test]
    fn a_lower_generation_after_a_cp_restart_still_reprobes() {
        let t = two_pair_topo();
        t.apply_promote_hint("a:1|7");
        seed_master0(&t);
        t.apply_promote_hint("a:1|1");
        assert_eq!(master0(&t), None, "a reset generation must still re-probe");
    }

    /// A CP that predates this feature omits the field entirely; the proxy
    /// must then behave exactly as it did before — reactive rediscovery only.
    #[test]
    fn an_empty_promote_hint_is_ignored() {
        let t = two_pair_topo();
        t.apply_promote_hint("");
        assert_eq!(
            master0(&t),
            Some("a:1".into()),
            "an absent hint must change nothing"
        );
    }

    /// A hint naming a node this proxy does not serve must not disturb it.
    #[test]
    fn a_hint_for_an_unknown_node_leaves_routing_alone() {
        let t = two_pair_topo();
        t.apply_promote_hint("zzz:9|1");
        assert_eq!(master0(&t), Some("a:1".into()));
        assert_eq!(
            t.clusters[0].routing.read().expect("routing lock").masters[1],
            Some("b:1".into())
        );
    }

    #[test]
    fn exception_overrides_range_default() {
        let t = two_pair_topo();
        // Count-derived default: slot 100 -> pair 0. Exception moves it to 1.
        assert_eq!(t.route(b"acme", 100), Some("a:1".into()));
        if let Ok(mut e) = t.clusters[0].exceptions.write() {
            e.insert((b"acme".to_vec(), 100), 1);
        }
        assert_eq!(t.route(b"acme", 100), Some("b:1".into()));
        // Another tenant's identical slot is untouched (per-ns keying).
        assert_eq!(t.route(b"bravo", 100), Some("a:1".into()));
    }

    #[test]
    fn moved_bridge_outranks_exception() {
        let t = two_pair_topo();
        if let Ok(mut e) = t.clusters[0].exceptions.write() {
            e.insert((b"acme".to_vec(), 100), 1);
        }
        t.learn_moved(b"acme", 100, "c:1");
        assert_eq!(t.route(b"acme", 100), Some("c:1".into()));
        assert_eq!(
            t.stat_moved_learned
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn stale_exception_degrades_to_range_default() {
        // R2: a row referencing a nonexistent pair must NOT kill routing.
        let t = two_pair_topo();
        if let Ok(mut e) = t.clusters[0].exceptions.write() {
            e.insert((b"acme".to_vec(), 100), 7); // no pair 7
        }
        assert_eq!(t.route(b"acme", 100), Some("a:1".into()));
        // A valid pair with an undiscovered master keeps the fail-then-
        // rediscover contract (route None).
        if let Ok(mut r) = t.clusters[0].routing.write() {
            r.masters[1] = None;
        }
        if let Ok(mut e) = t.clusters[0].exceptions.write() {
            e.insert((b"acme".to_vec(), 100), 1);
        }
        assert_eq!(t.route(b"acme", 100), None);
    }

    #[test]
    fn snapshot_parses_exceptions_and_prunes_agreeing_bridges_only() {
        let t = two_pair_topo();
        // Two bridges: one AGREES with the incoming truth (-> b:1, pair 1),
        // one DISAGREES (newer re-migration to c:1).
        t.learn_moved(b"acme", 100, "b:1");
        t.learn_moved(b"acme", 200, "c:1");
        // Pairs spec must match the current table INCLUDING ranges so
        // apply_snapshot does not rebuild (a rebuild would re-discover
        // masters over dead test addresses); ns contains ':' to prove
        // right-anchored parsing.
        if let Ok(mut r) = t.clusters[0].routing.write() {
            r.ranges = vec![None, None];
        }
        t.apply_snapshot("a:1;b:1", "", "", "acme:100:1;acme:200:1;odd:ns:300:0");
        let exc = t.clusters[0].exceptions.read().expect("lock");
        assert_eq!(exc.get(&(b"acme".to_vec(), 100)), Some(&1));
        assert_eq!(exc.get(&(b"odd:ns".to_vec(), 300)), Some(&0));
        drop(exc);
        let moved = t.clusters[0].moved.read().expect("lock");
        assert!(
            !moved.contains_key(&(b"acme".to_vec(), 100)),
            "agreeing bridge should be pruned"
        );
        assert_eq!(
            moved.get(&(b"acme".to_vec(), 200)).map(String::as_str),
            Some("c:1"),
            "disagreeing (newer) bridge must survive the push"
        );
    }

    /// BUG-0211: a control-plane-fed proxy answers LOADING until its first
    /// snapshot is applied, not WRONGPASS to a token it cannot yet check;
    /// once it is applied, the same token authenticates. On the code before
    /// the fix the first AUTH answered `WRONGPASS invalid token`.
    #[test]
    fn a_proxy_without_its_first_snapshot_answers_loading_not_wrongpass() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut t = two_pair_topo();
        t.open_mode = false;
        t.ready = std::sync::atomic::AtomicBool::new(false);
        let t = Arc::new(t);
        let auth = b"*2\r\n$4\r\nAUTH\r\n$5\r\ntok-a\r\n";
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let local = tokio::task::LocalSet::new();
        let replies = rt.block_on(local.run_until(async {
            let (mut client, server) = tokio::io::duplex(4096);
            let topo = Arc::clone(&t);
            tokio::task::spawn_local(async move {
                let _ = serve_client(server, topo).await;
            });
            let mut buf = [0u8; 256];
            client.write_all(auth).await.expect("write");
            let n = client.read(&mut buf).await.expect("read");
            let before = String::from_utf8_lossy(&buf[..n]).to_string();
            let digest = flint_tls::sha256_hex(b"tok-a");
            t.apply_snapshot("a:1;b:1", &format!("{digest}=acme"), "", "");
            t.ready.store(true, Ordering::Release);
            client.write_all(auth).await.expect("write");
            let n = client.read(&mut buf).await.expect("read");
            let after = String::from_utf8_lossy(&buf[..n]).to_string();
            (before, after)
        }));
        assert!(
            replies.0.starts_with("-LOADING"),
            "before the snapshot: {:?}",
            replies.0
        );
        assert!(replies.1.starts_with("+OK"), "after it: {:?}", replies.1);
    }

    /// ADR-0053: `P<n>` in a tenant's flags places it. Every slot of its
    /// namespace routes to pair n, keyless commands too, and a pair this
    /// proxy does not know is a refusal rather than the default range, which
    /// would put the tenant's keys where they are not. Another tenant is
    /// spread as before.
    #[test]
    fn a_placed_tenant_routes_every_slot_and_keyless_commands_to_its_pair() {
        assert_eq!(placed_pair("rP12"), Some(12));
        assert_eq!(placed_pair("P1"), Some(1));
        assert_eq!(placed_pair("rq"), None);
        assert_eq!(placed_pair(""), None);
        let t = two_pair_topo();
        if let Ok(mut r) = t.clusters[0].routing.write() {
            r.ranges = vec![None, None];
        }
        t.apply_snapshot("a:1;b:1", "tj=jobs#P1,ts=spread,tx=lost#P9@5", "", "");
        let (lo, hi) = (0u16, 16383u16);
        assert_eq!(t.route(b"jobs", lo).as_deref(), Some("b:1"));
        assert_eq!(t.route(b"jobs", hi).as_deref(), Some("b:1"));
        assert_eq!(t.keyless_route(b"jobs").as_deref(), Some("b:1"));
        assert_eq!(t.route(b"spread", lo).as_deref(), Some("a:1"));
        assert_eq!(t.route(b"spread", hi).as_deref(), Some("b:1"));
        assert_eq!(t.keyless_route(b"spread").as_deref(), Some("a:1"));
        assert_eq!(t.route(b"lost", lo), None, "an unknown pair is a refusal");
        assert_eq!(t.keyless_route(b"lost"), None);
        let grant = t
            .tenants
            .read()
            .expect("lock")
            .get("tx")
            .cloned()
            .expect("tx");
        assert_eq!(
            (grant.pair, grant.rate),
            (Some(9), 5),
            "the rate still reads after P<n>"
        );
    }
}

#[cfg(test)]
mod connect_err_tests {
    use super::connect_err;
    use std::io::{Error, ErrorKind};

    // BUG-0081. The hint must name the phase AND fire only on the errno it
    // is about. A hint that appended itself to every dial failure would be
    // the same defect this bug records -- a message that reads like a
    // diagnosis and is not one.
    #[test]
    fn eagain_is_labelled_and_explained() {
        let out = connect_err(Error::new(
            ErrorKind::WouldBlock,
            "Resource temporarily unavailable",
        ))
        .to_string();
        assert!(out.starts_with("connect: "), "phase must lead: {out}");
        assert!(
            out.contains("ephemeral port range"),
            "EAGAIN must be explained: {out}"
        );
        // Both documented causes, so the reader is not pointed at one.
        assert!(
            out.contains("routing cache"),
            "the other cause must be named: {out}"
        );
    }

    // THE NEGATIVE CONTROL. A refused connection is the ordinary case and
    // must carry the phase and nothing else; without this the assertion
    // above passes for a function that appends the hint unconditionally.
    #[test]
    fn other_errors_get_the_phase_and_no_hint() {
        let out = connect_err(Error::new(
            ErrorKind::ConnectionRefused,
            "Connection refused",
        ))
        .to_string();
        assert_eq!(out, "connect: Connection refused");
        assert!(!out.contains("ephemeral"), "hint must not fire here: {out}");
    }

    // The kind survives, because the caller rotates on any Err and a future
    // reader classifying by kind must still see the original.
    #[test]
    fn the_error_kind_is_preserved() {
        assert_eq!(
            connect_err(Error::new(ErrorKind::WouldBlock, "x")).kind(),
            ErrorKind::WouldBlock
        );
    }
}

#[cfg(test)]
mod repair_tests {
    use super::{Value, repair_reply};
    use flint_resp::Proto;

    fn wire(v: &Value, proto: Proto) -> Vec<u8> {
        let mut out = Vec::new();
        flint_resp::encode_proto(v, proto, &mut out);
        out
    }

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.to_vec()).collect()
    }

    /// BUG-0239: a one-field BF.INFO reaches the proxy as the seat's RESP3
    /// one-pair map, and a RESP2 client is owed the value alone in a
    /// one-element array, not the flattened pair. The whole BF.INFO and an
    /// error pass as they came; a boolean keeps its meaning both ways.
    #[test]
    fn a_seats_resp3_bloom_replies_reach_each_client_in_its_own_shape() {
        let field = Value::Map(vec![(Value::Simple("Capacity".into()), Value::Integer(10))]);
        let one = repair_reply(&args(&[b"BF.INFO", b"k", b"CAPACITY"]), field.clone());
        assert_eq!(wire(&one, Proto::Resp2), b"*1\r\n:10\r\n");
        assert_eq!(wire(&one, Proto::Resp3), b"%1\r\n+Capacity\r\n:10\r\n");

        let whole = repair_reply(&args(&[b"BF.INFO", b"k"]), field);
        assert_eq!(wire(&whole, Proto::Resp2), b"*2\r\n+Capacity\r\n:10\r\n");

        let refused = Value::Error("ERR not found".into());
        let e = repair_reply(&args(&[b"BF.INFO", b"k", b"CAPACITY"]), refused.clone());
        assert_eq!(wire(&e, Proto::Resp2), wire(&refused, Proto::Resp2));

        // HRANDFIELD's pairs arrive nested; a RESP2 client is owed them
        // interleaved.
        let pairs = Value::Array(Some(vec![Value::Array(Some(vec![
            Value::Bulk(Some(b"f".to_vec())),
            Value::Bulk(Some(b"v".to_vec())),
        ]))]));
        let h = repair_reply(&args(&[b"HRANDFIELD", b"h", b"1", b"withvalues"]), pairs);
        assert_eq!(wire(&h, Proto::Resp2), b"*2\r\n$1\r\nf\r\n$1\r\nv\r\n");
        assert_eq!(
            wire(&h, Proto::Resp3),
            b"*1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
        );

        let added = repair_reply(&args(&[b"BF.ADD", b"k", b"x"]), Value::Boolean(true));
        assert_eq!(wire(&added, Proto::Resp2), b":1\r\n");
        assert_eq!(wire(&added, Proto::Resp3), b"#t\r\n");

        // ZMPOP's pairs decoded from the seat's RESP3 as a scored result;
        // repaired, they stay nested in RESP2, as Redis sends them.
        let popped = Value::Array(Some(vec![
            Value::Bulk(Some(b"z".to_vec())),
            Value::ScorePairs(vec![(b"m".to_vec(), 1.5)]),
        ]));
        let z = repair_reply(&args(&[b"BZMPOP", b"0", b"1", b"z", b"MIN"]), popped);
        assert_eq!(
            wire(&z, Proto::Resp2),
            b"*2\r\n$1\r\nz\r\n*1\r\n*2\r\n$1\r\nm\r\n$3\r\n1.5\r\n"
        );
        assert_eq!(
            wire(&z, Proto::Resp3),
            b"*2\r\n$1\r\nz\r\n*1\r\n*2\r\n$1\r\nm\r\n,1.5\r\n"
        );
    }

    /// BUG-0242: inside EXEC, each queued command's item takes the repair
    /// its reply takes outside a transaction, and only the commands that
    /// need one keep their arguments for it.
    #[test]
    fn an_exec_item_is_repaired_as_its_command_is() {
        use super::{exec_item, needs_repair};
        let info = args(&[b"BF.INFO", b"k", b"CAPACITY"]);
        let ty = args(&[b"JSON.TYPE", b"k", b"$.a"]);
        let incr = args(&[b"JSON.NUMINCRBY", b"k", b"$.a", b"1"]);
        for (cmd, want) in [(&info, true), (&ty, true), (&incr, true)] {
            assert_eq!(needs_repair(cmd), want, "{cmd:?}");
        }
        assert!(!needs_repair(&args(&[b"BF.INFO", b"k"])));
        assert!(!needs_repair(&args(&[b"GET", b"k"])));

        let field = Value::Map(vec![(Value::Simple("Capacity".into()), Value::Integer(10))]);
        let one = exec_item(false, Some(&info), Some(field));
        assert_eq!(wire(&one, Proto::Resp2), b"*1\r\n:10\r\n");
        let nested = Value::Array(Some(vec![Value::Array(Some(vec![Value::Bulk(Some(
            b"integer".to_vec(),
        ))]))]));
        let t = exec_item(false, Some(&ty), Some(nested));
        assert_eq!(wire(&t, Proto::Resp2), b"*1\r\n$7\r\ninteger\r\n");
        let n = exec_item(
            false,
            Some(&incr),
            Some(Value::Array(Some(vec![Value::Integer(3)]))),
        );
        assert_eq!(wire(&n, Proto::Resp2), b"$3\r\n[3]\r\n");
        // A null that was an array is still typed back as one.
        assert_eq!(exec_item(true, None, Some(Value::Null)), Value::Array(None));
        assert_eq!(
            exec_item(false, None, Some(Value::Integer(1))),
            Value::Integer(1)
        );
    }
}

#[cfg(test)]
mod ft_resp3_tests {
    use super::{
        FT_PAGE_MAX, Value, ft_aggregate_page, ft_aggregate_resp3, ft_search_resp3, map_key,
    };

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn bulk(s: &str) -> Value {
        Value::Bulk(Some(s.as_bytes().to_vec()))
    }

    /// ADR-0064: `FT.AGGREGATE`'s RESP3 reply is RediSearch's map, each
    /// row's fields under `extra_attributes`; a cursor's is that map and its
    /// id.
    #[test]
    fn an_aggregate_is_redisearch_s_map_in_resp3() {
        let page = Value::Array(Some(vec![
            Value::Integer(2),
            Value::Array(Some(vec![bulk("__key"), bulk("d:1")])),
            Value::Array(Some(vec![bulk("__key"), bulk("d:2"), bulk("n"), bulk("3")])),
        ]));
        let Some(Value::Map(top)) = ft_aggregate_resp3(&page, false) else {
            panic!("not a map");
        };
        let keys: Vec<&Value> = top.iter().map(|(k, _)| k).collect();
        assert_eq!(
            keys,
            [
                &map_key("attributes"),
                &map_key("format"),
                &map_key("results"),
                &map_key("total_results"),
                &map_key("warning")
            ]
        );
        assert_eq!(top[3].1, Value::Integer(2));
        let Value::Array(Some(results)) = &top[2].1 else {
            panic!("results");
        };
        assert_eq!(
            results[1],
            Value::Map(vec![
                (
                    map_key("extra_attributes"),
                    Value::Map(vec![(bulk("__key"), bulk("d:2")), (bulk("n"), bulk("3"))])
                ),
                (map_key("values"), Value::Array(Some(Vec::new()))),
            ])
        );
        let cursor = Value::Array(Some(vec![page, Value::Integer(42)]));
        let Some(Value::Array(Some(pair))) = ft_aggregate_resp3(&cursor, true) else {
            panic!("not a cursor's pair");
        };
        assert!(matches!(pair[0], Value::Map(_)));
        assert_eq!(pair[1], Value::Integer(42));
    }

    /// An aggregate's channel is sized to what it may read back: a
    /// cursor's `COUNT`, else its `LIMIT` or `MAX`, else the ceiling.
    #[test]
    fn an_aggregate_s_channel_is_sized_to_its_page() {
        let n = |parts: &[&str]| ft_aggregate_page(&args(parts));
        assert_eq!(
            n(&[
                "FT.AGGREGATE",
                "i",
                "*",
                "WITHCURSOR",
                "COUNT",
                "500",
                "LOAD",
                "1",
                "__key"
            ]),
            500
        );
        assert_eq!(
            n(&["FT.AGGREGATE", "i", "*", "SORTBY", "1", "@a", "MAX", "7"]),
            7
        );
        assert_eq!(n(&["FT.AGGREGATE", "i", "*", "LIMIT", "0", "50"]), 50);
        assert_eq!(
            n(&["FT.AGGREGATE", "i", "COUNT"]),
            FT_PAGE_MAX,
            "the query is not an option"
        );
        assert_eq!(n(&["FT.CURSOR", "READ", "i", "9", "COUNT", "20"]), 20);
        assert_eq!(n(&["FT.CURSOR", "READ", "i", "9"]), FT_PAGE_MAX);
        assert_eq!(
            n(&[
                "FT.AGGREGATE",
                "i",
                "*",
                "PARAMS",
                "2",
                "COUNT",
                "3",
                "LIMIT",
                "0",
                "9"
            ]),
            9,
            "a parameter's value is not an option"
        );
    }

    /// ADR-0063: `WITHSCORES` puts each score after its key in RESP2, and a
    /// `score` double in each result's map in RESP3, as RediSearch does.
    #[test]
    fn a_scored_search_carries_its_scores_in_either_shape() {
        let resp2 = Value::Array(Some(vec![
            Value::Integer(2),
            bulk("doc:1"),
            bulk("0.5"),
            Value::Array(Some(vec![bulk("t"), bulk("hello")])),
            bulk("doc:2"),
            bulk("0.25"),
            Value::Array(Some(vec![bulk("t"), bulk("hi")])),
        ]));
        let r3 = ft_search_resp3(&args(&["FT.SEARCH", "i", "hello", "WITHSCORES"]), &resp2)
            .expect("reshaped");
        let Value::Map(top) = r3 else {
            panic!("not a map");
        };
        let results = top
            .iter()
            .find(|(k, _)| *k == map_key("results"))
            .map(|(_, v)| v.clone());
        let Some(Value::Array(Some(rs))) = results else {
            panic!("no results");
        };
        assert_eq!(rs.len(), 2);
        let Value::Map(first) = &rs[0] else {
            panic!("not a map");
        };
        assert_eq!(first[0], (map_key("id"), bulk("doc:1")));
        assert_eq!(first[1], (map_key("score"), Value::Double(0.5)));
        assert_eq!(first[2].0, map_key("extra_attributes"));
        // With NOCONTENT: a key and its score, nothing else.
        let resp2 = Value::Array(Some(vec![Value::Integer(1), bulk("doc:1"), bulk("1")]));
        let r3 = ft_search_resp3(
            &args(&["FT.SEARCH", "i", "hello", "NOCONTENT", "WITHSCORES"]),
            &resp2,
        )
        .expect("reshaped");
        let Value::Map(top) = r3 else {
            panic!("not a map");
        };
        let Some((_, Value::Array(Some(rs)))) = top.iter().find(|(k, _)| *k == map_key("results"))
        else {
            panic!("no results");
        };
        let Value::Map(only) = &rs[0] else {
            panic!("not a map");
        };
        assert_eq!(only[1], (map_key("score"), Value::Double(1.0)));
        assert_eq!(only.len(), 3, "id, score and values");
    }
}
