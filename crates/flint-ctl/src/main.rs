// SPDX-License-Identifier: Elastic-2.0
//! flintctl — inventory-driven cluster lifecycle (roadmap M4, operability).
//!
//! One file describes the cluster; flintctl makes it so:
//!
//!   flintctl -f cluster.flint bootstrap    certs -> CP -> registry -> nodes
//!                                          -> proxies -> controller -> agent
//!   flintctl -f cluster.flint status       roles/lag/liveness table
//!   flintctl -f cluster.flint tenant add `<name>` `<token>` `<ns>` `[k]`
//!   flintctl -f cluster.flint tenant add-on-pair `<name>` `<token>` `<ns>` `<pair>` `[k]`
//!   flintctl -f cluster.flint tenant remove `<name>`  revoke, then wipe its namespace
//!   flintctl -f cluster.flint tenant wipe `<ns>`      finish a removal whose wipe failed
//!   `flintctl -f cluster.flint expand <a,b[,c]>`    new pair + reroll ctl
//!   flintctl -f cluster.flint swap-node `<bad>` `<new>` fresh replica + CPSETPAIR
//!   `flintctl -f cluster.flint failover <node>`     graceful master handoff
//!   flintctl -f cluster.flint decommission-node `<a>` drop one member from a pair
//!   flintctl -f cluster.flint stop          kill everything it started
//!
//! Inventory (line-based, # comments):
//!   statedir /tmp/flint-prod      logs/, data dirs, certs, CP state, pids
//!   bins ./target/release         where the flint binaries live
//!   tls on                        mint an internal CA; every hop mutual TLS
//!   cp 127.0.0.1:7500             one line = single-node CP (3 = Raft, later)
//!   pair 127.0.0.1:6400,127.0.0.1:6401
//!   proxy 127.0.0.1:7379
//!   controller on
//!   agent 127.0.0.1:9464          shadow agent; the addr's port = metrics port
//!
//! Operator tunables (all OPTIONAL; absent = the binary's compiled default).
//! Edit the file, then `flintctl reload` to push the HOT knobs to the
//! running fleet (no restart), or `stop`/`start` for the restart-only ones.
//! No rebuild, no redeploy either way.
//!   wal-fsync-ms 500      node  HOT   WAL fsync cadence (host-loss RPO)
//!   lag-soft-ms 500       node  HOT   soft lag cap (delays writes)
//!   lag-hard-ms 1000      node  HOT   hard lag cap (sheds; RPO bound)
//!   min-replicas 1        node  HOT   min-replicas-to-write gate
//!   evictable-ns ns1,ns2  node  HOT   namespaces the evictor may reclaim from.
//!                                     Per-TENANT policy that was previously only a
//!                                     per-SEAT flag; verify refuses a pair whose
//!                                     members disagree (BUG-0069).
//!   node-env K=V          node  BOOT  extra env for every flint-server seat,
//!                                     repeatable. For engine tuning that has
//!                                     no CLI flag — FLINT_BG_JOBS,
//!                                     FLINT_SUBCOMPACTIONS,
//!                                     FLINT_LEVEL_BASE_MB,
//!                                     FLINT_WRITE_BUFFER_MB,
//!                                     FLINT_MANIFEST_MAX_MB — which
//!                                     flint-storage reads from the
//!                                     environment and which is otherwise
//!                                     unreachable on a managed fleet, since
//!                                     flintctl owns the command line.
//!   widowed-grace-ms N    node  HOT   max time accepting writes with NO
//!                                     replica (default 10000 on a pair;
//!                                     0 off). The only bound on the
//!                                     widowed window — the lag cap has
//!                                     no replica to measure against.
//!   max-conns 10000       node  HOT   connection admission cap
//!   async-queue-cap 4096  node  restart  async write-queue depth
//!   cache-ttl-ms 300      proxy HOT   near-cache TTL (via PROXYCACHE)
//!   cache-max-bytes N     proxy HOT   near-cache byte budget
//!   poll-ms 100           ctlr  restart  failure-probe interval (RTO)
//!   confirm 3             ctlr  restart  consecutive fails before promote
//!   lease-ttl-ms 5000     node  restart  master lease TTL (self-renewed at the CP, ADR-0018)
//!
//! Exit status (flintctl is scriptable): 0 done; 1 the fleet refused the
//! command — the CP's or node's OWN error text goes to stderr, never a
//! panic; 3 `upgrade` aborted mid-roll and the fleet wants a look.
//!
//! v1 runs LOCAL processes (spawn-a-fresh-node model); a remote runner slots
//! in behind the same command surface later. Two properties this tool leans
//! on by design: controllers are STATELESS (ADR-0004) so `expand` simply
//! restarts the controller with the new pair list — a non-event; and pair
//! IDs are the stable identity while membership floats, so `swap-node` is
//! CPSETPAIR after the replacement converges.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flint_resp::{Decoded, Value, decode, encode};

// ---------- inventory ----------

#[derive(Debug, Clone, Default)]
struct Inventory {
    statedir: String,
    bins: String,
    tls: bool,
    cp: Vec<String>,
    pairs: Vec<Vec<String>>,
    proxies: Vec<String>,
    /// Optional per-proxy ADVERTISE address (public-DNS deployments where
    /// bind != the dialable address). Positional with `proxies`; absent =
    /// advertise the proxy line itself (the historical behavior).
    proxy_advertise: Vec<String>,
    /// Trust bundle for dialing the proxies' EDGE port (agent PROXY*
    /// views). Absent = the internal CA, which signs the default edge
    /// cert; public-cert fleets point it at the system bundle.
    edge_trust: Option<String>,
    /// ADR-0010 co-processors (`coproc <FAMILY.> <host:port>`, repeatable):
    /// a command family and the seat that serves it. flintctl spawns the
    /// seat and hands every proxy the matching `--families` mapping, so a
    /// family is deployed by declaring it rather than by hand-passing flags
    /// to two binaries and hoping they agree.
    ///
    /// The seat runs the binary named by the family (`VEC.` -> `flint-vec`),
    /// which is how one key serves the families that exist today without a
    /// per-family inventory dialect.
    coprocs: Vec<(String, String)>,
    /// coproc: per-namespace index RAM budget before the seat sheds
    /// (`--index-mem-bytes`). Absent = [`DEFAULT_COPROC_INDEX_BYTES`].
    coproc_index_bytes: Option<u64>,
    /// coproc: index RAM budget over every namespace together
    /// (`--index-mem-total-bytes`, ops ADR-0050 D2), so vector indexes cannot
    /// take the RAM the host's seats need. Absent = no overall cap.
    coproc_index_total_bytes: Option<u64>,
    /// coproc: each `flint-vec` serves `VEC.CREATE ... FIELD` and
    /// `VEC.SEARCH ... FILTER` (ADR-0059). On unless the inventory says
    /// `vec-filters off`. It was off in v0.1.0-rc.84, which introduced
    /// filters, because a `flint-vec` before it answers a `FILTER` as if
    /// there were none. On, flintctl passes `--vec-filters`, so a rollback to
    /// rc.84's `flint-vec`, whose own default is off, keeps them served; off,
    /// it passes `--no-vec-filters`. A `flint-vec` passes over a flag it does
    /// not know, so either reaches any release.
    vec_filters: bool,
    /// coproc: each `VEC.` co-processor also serves RediSearch's `FT.*`
    /// (ADR-0060), as the `FT.` family on the same seats: flintctl passes
    /// `--ft`, and every proxy routes `FT.*` and the writes a node refuses
    /// as under an index's prefix there. Off unless the inventory says
    /// `coproc-ft on`: the release that brings it serves it only when
    /// asked, since a release before it does not route those writes and an
    /// index would miss them after a rollback.
    coproc_ft: bool,
    /// Billing journal path (agent --billing): the append-only per-tenant
    /// usage record a metering reporter aggregates from. Absent = the
    /// agent keeps no billing journal (self-hosters who do not bill).
    billing: Option<String>,
    /// Local retention for the agent's daily billing segments
    /// (agent --billing-retain-days). Absent = the agent's default; the
    /// archive timer must ship a segment before it ages out, so this only
    /// ever needs raising, not lowering.
    billing_retain_days: Option<u64>,
    controller: bool,
    /// Start the control plane with `--placed-tenants`, which lets `tenant
    /// add-on-pair` place a tenant on one pair (ADR-0053). On unless the
    /// inventory says `placed-tenants off`. It was off in the release that
    /// introduced placement (v0.1.0-rc.79), because a release before it
    /// routes a placed tenant as a spread one; every release a fleet may
    /// roll back to reads it now.
    placed_tenants: bool,
    /// Start every data seat with `--streams`, which lets XADD create a
    /// stream (ADR-0052 D6). On unless the inventory says `streams off`. It
    /// was off in the release that introduced streams (v0.1.0-rc.82),
    /// because a release before it reads a stream key as no type at all.
    streams: bool,
    /// Start every data seat with `--chunked-strings`, which stores a string
    /// longer than 64 KiB in chunks (ADR-0056 D4). On unless the inventory
    /// says `chunked-strings off`. It was off in the release that introduced
    /// them (v0.1.0-rc.82), because a release before it reads a chunked
    /// string as no type at all.
    ///
    /// The three are turned on here, in what flintctl passes, and not in the
    /// binaries' own defaults. flint-server and the control plane refuse a
    /// flag they do not know, so an opt-out flag would stop a seat that this
    /// flintctl starts from an older release's binaries, as a rollback does.
    /// Every binary since v0.1.0-rc.82 knows the flags passed to turn them on.
    chunked_strings: bool,
    /// Start every data seat with `--stream-groups`, which lets XGROUP
    /// CREATE create a consumer group (ADR-0057 D5). On unless the inventory
    /// says `stream-groups off`. It was off in the release that introduced
    /// groups (v0.1.0-rc.83), because a release before it serves no group
    /// command, so its consumers would stop. Turned on here, in what
    /// flintctl passes, for the reason given above for the three before it.
    /// Only binaries since v0.1.0-rc.83 know `--stream-groups`, so a rollback
    /// below that release driven by this flintctl needs `stream-groups off`
    /// first, or rc.82's seats refuse the flag and do not start.
    stream_groups: bool,
    /// Start every data seat with `--reserve-coproc-rows`, so only a
    /// co-processor's channel may write the keys reserved to its rows
    /// (BUG-0265). On unless the inventory says `reserve-coproc-rows off`.
    /// It was off in the release that introduced it, because a node refusing
    /// those writes needs every proxy in front of it to mark its channel
    /// connections, which the proxies of the release before it did not; that
    /// release's proxies do. Only binaries from that release on know the
    /// flag, so a rollback below it driven by this flintctl needs
    /// `reserve-coproc-rows off` first, or the older seats refuse the flag
    /// and do not start.
    reserve_coproc_rows: bool,
    /// Failure domain per HOST (`zone <host> <name>`): an availability zone
    /// on a cloud, a rack or a power domain on your own hardware.
    ///
    /// Declaring them is what lets `verify` assert that a pair's two members
    /// never share one. The inventory already requires separate *hosts*, and
    /// separate hosts in one zone survive a host failure but not the loss of
    /// the zone — which is the far likelier event, and the one that takes
    /// both copies at once. On instance-store families the data goes with
    /// them (docs/slo.md).
    ///
    /// Optional, and deliberately ALL-OR-NOTHING: an inventory that zones
    /// some pair hosts and not others is refused rather than half-checked,
    /// because a partial declaration reads as anti-affinity and is not one.
    zones: std::collections::HashMap<String, String>,
    agent: Option<String>,
    /// Controller rebalancing (BUG-0142). BOTH are needed and the pair is the
    /// point: `--rebalance-deadband` is what ENABLES the planner -- the
    /// controller's loop is `if cfg.rebalance_deadband > 0.0` -- and
    /// `--rebalance-execute` only decides whether the plan is carried out or
    /// merely logged. `flintctl` passed neither, so a fleet built the
    /// documented way never planned a rebalance at all, and
    /// `capacity-model.md`'s "70% fill => expand => controller drains the
    /// pressured pair" had no last step.
    ///
    /// Both default to OFF (Jeff, 2026-09-14), which preserves exactly the
    /// behaviour every existing inventory has today.
    rebalance_deadband: Option<f64>,
    rebalance_execute: bool,
    /// Per-node storage capacity in bytes (capacity model, question 2);
    /// passed to the agent so it can compute fill + expansion ETAs.
    capacity_bytes: Option<u64>,
    /// Proxy admin token (`--admin-token` on every proxy; presented before
    /// PROXY* operator commands). None = ungated dev fleet.
    admin_token: Option<String>,
    /// Client-facing TLS at the proxy (ADR-0006 D2 packaging default):
    /// bootstrap mints an EDGE cert (IP/localhost SANs, same CA) and passes
    /// --tls-cert/--tls-key; tenants verify with the cluster CA.
    client_tls: bool,
    /// Extra subjectAltNames for the EDGE cert (`edge-san <ip-or-dns>`,
    /// repeatable): the addresses real clients dial — an instance's
    /// private/public IP, a DNS endpoint. localhost/127.0.0.1 are always
    /// included.
    edge_sans: Vec<String>,
    /// Operator TUNABLES, externalized so they change with a config edit +
    /// restart — no rebuild, no redeploy. All optional; an absent key leaves
    /// the binary's compiled default. flintctl threads each into the
    /// spawned process's flags at bootstrap/start, so `stop` + edit +
    /// `start` applies new values.
    wal_fsync_ms: Option<u64>, // node: WAL fsync cadence (host-loss bound)
    lag_soft_ms: Option<u64>,  // node: replication soft lag cap (delay)
    lag_hard_ms: Option<u64>,  // node: replication hard lag cap (RPO shed)
    min_replicas: Option<u32>, // node: min-replicas-to-write safety gate
    /// node: namespaces the evictor may reclaim from (`--evictable-ns`).
    ///
    /// The VALUE is a namespace list, so this is per-TENANT policy; before
    /// BUG-0069 the only ways to set it were per SEAT (a start flag or a live
    /// FLINTCONFIG), and nothing composed the two. A pair whose members hold
    /// different lists is divergent POLICY -- one side reclaims while the
    /// other fills to -QUOTA -- which `flint-server`'s own comment calls
    /// strictly worse than divergent decisions. Absent = no namespace is
    /// evictable, which stays the default (never-evict is opt-in to leave).
    evictable_ns: Option<String>,
    /// node: extra environment for every flint-server seat, as `node-env K=V`
    /// (repeatable). This exists for ENGINE TUNING that has no CLI flag —
    /// `FLINT_BG_JOBS`, `FLINT_SUBCOMPACTIONS`, `FLINT_LEVEL_BASE_MB` and
    /// `FLINT_WRITE_BUFFER_MB` are read from the environment by flint-storage
    /// and are otherwise unreachable on a managed fleet, because flintctl
    /// spawns the seats and the operator never touches the command line.
    ///
    /// The plumbing already existed and only the operator-facing half was
    /// missing: `spawn_env` takes env pairs and the ssh path forwards them as
    /// `host-spawn --env K=V`, so a value set here reaches a REMOTE seat as
    /// well as a local one. Without this, a compaction question can be asked on
    /// a laptop and not on the fleet it is actually about.
    node_env: Vec<(String, String)>,
    /// node: how long a seat may keep accepting writes with NO live replica
    /// before it sheds. Absent = flintctl's own default for pair members
    /// (DEFAULT_WIDOWED_GRACE_MS); explicit 0 turns it off.
    widowed_grace_ms: Option<u64>,
    max_conns: Option<u64>,       // node + proxy: connection admission cap
    async_queue_cap: Option<u64>, // node: async write-queue depth
    cache_ttl_ms: Option<u64>,    // proxy: near-cache TTL default
    cache_max_bytes: Option<u64>, // proxy: near-cache byte budget default
    /// proxy: read budget for the O(keys) admin class (DBSIZE/FLUSHALL/SCAN
    /// step), which scales with the KEYSPACE — not with keyed-traffic
    /// latency. Default 60_000; raise it above ~20M keys per node.
    fanout_timeout_ms: Option<u64>,
    /// proxy: bounded worker threads (ADR-0021). Absent = the proxy's own
    /// default, `available_parallelism()`, which is right for a DEDICATED
    /// proxy host and over-provisions a co-located one: on a box where the
    /// proxy shares vCPUs with a node and the CP, half the cores measured
    /// faster than all of them. Restart-only, like the other proxy tunables.
    proxy_workers: Option<u64>,
    ctl_poll_ms: Option<u64>, // controller: failure-probe interval (RTO)
    ctl_confirm: Option<u32>, // controller: consecutive fails to promote
    ctl_lease_ttl_ms: Option<u64>, // NODE master lease TTL (ADR-0018: renewed at the CP)
    /// How long a freshly (re)spawned replica may take to answer PING.
    /// A wiped node full-syncs its checkpoint BEFORE binding its listener,
    /// so on a loaded fleet this must cover the whole transfer — the 15 s
    /// default fits drills, not fleets carrying tens of GB per pair.
    node_ready_s: Option<u64>,
    /// SSH login for seats that live on OTHER machines. Absent = every seat
    /// is local, which is the single-host fleet every drill exercises.
    ssh_user: Option<String>,
    /// Optional identity file for those SSH hops (`-i`); absent = the agent
    /// or the default key.
    ssh_key: Option<String>,
    /// Run the remote side under `sudo -n`. Packaged fleets keep the mesh key
    /// root-only, so the login user cannot read `certs/int.key` or write
    /// `/var/lib/flint` without it.
    ssh_sudo: bool,
    /// This fleet is disposable — a chaos cluster that exists for one run.
    /// Only such a fleet may be mutated by a binary that is not a release
    /// build; see require_release_or_disposable.
    disposable: bool,
    /// Which host runs `proxies[i]`. A proxy BINDS a wildcard (`0.0.0.0:7379`),
    /// so unlike every other seat its address does not name its machine.
    /// Positional with `proxy` lines; absent = local.
    proxy_hosts: Vec<String>,
    /// Which host runs `cp[i]`. The CP BINDS the address its `cp` line names,
    /// so a packaged single-host fleet writes the wildcard `0.0.0.0:7500` —
    /// correct to bind, and no destination at all. Every seat is TOLD that
    /// address (`--journal`, `--lease-cp`, `--control-plane`, `--commit-cp`),
    /// so where the CP has its own machine this must name it or each seat
    /// dials its own loopback. Positional with `cp` lines; absent = the `cp`
    /// line as written. BUG-0138; `proxy_hosts` is the same key one role over.
    cp_hosts: Vec<String>,
    /// Which host runs the controller. It has no address of its own — it
    /// dials the nodes rather than serving — so placement must be declared.
    controller_host: Option<String>,
    /// Backup policy (ADR-0011 D8): `backup-to <dir|s3://bucket/prefix>`
    /// enables the flint-backup seat; the rest tune it. Object-store
    /// CREDENTIALS are never inventory keys — the seat reads the standard
    /// AWS environment, which for a local seat is flintctl's own and for a
    /// remote `backup-host` must come from that host (an instance profile
    /// is env-free and therefore does not work yet: the store is env-only).
    backup_to: Option<String>,
    backup_every: Option<String>,
    backup_verify_every: Option<String>,
    backup_rehearse_every: Option<String>,
    backup_keep: Option<u32>,
    /// Which host runs the backup seat. It dials the pairs; the one thing
    /// it serves is the optional status port below, so placement is still
    /// declared here; absent = local.
    backup_host: Option<String>,
    /// `backup-listen <host:port>`: the seat's read-only status port, `PING`
    /// and `FLINTINFO` only (ADR-0011's D8 amendment). What an alert reads:
    /// the age of the newest set proven restorable against its bound.
    /// Absent = no port, and nothing can page about a backup that stopped.
    backup_listen: Option<String>,
}

/// Every `FLINT_*` name a seat process actually reads, harvested from
/// `flint-storage` and `flint-server`.
///
/// Kept here rather than exported from those crates on purpose: flintctl does
/// not link them, and a compile-time coupling would be worse than a list with
/// a test holding it against the source (see `node_env_names_match_the_seat`).
const SEAT_ENV_NAMES: &[&str] = &[
    "FLINT_BATCH_COMMIT_FAIL",
    "FLINT_BG_JOBS",
    "FLINT_BLOCK_CACHE_MB",
    "FLINT_LEVEL_BASE_MB",
    "FLINT_MANIFEST_MAX_MB",
    "FLINT_NAGLE_TEST",
    "FLINT_PROBE_APPLY_SEQS",
    "FLINT_PROBE_TARGETS",
    "FLINT_PROBE_VALUE_BYTES",
    "FLINT_ROCKS_STATS",
    "FLINT_STATS_DUMP_SEC",
    "FLINT_SUBCOMPACTIONS",
    // Test-only (BUG-0174): holds a node in LOADING so `cold_start_roles`
    // exercises the cold-start race every run. Listed because a seat reads
    // it — omitting it failed `node_env_names_match_the_seat` on the first
    // gate, and would have made flintctl warn about a real knob.
    "FLINT_TEST_HOLD_LOADING_MS",
    // Test-only (BUG-0175): holds a master's FLINTSYNC-OK past the replica's
    // 500 ms heartbeat, so `rewind_ack_space` exercises the pre-accept path
    // every run. Listed for the same reason as the knob above.
    "FLINT_TEST_DELAY_SYNC_OK_MS",
    // Test-only (ADR-0065): panics a named background thread, so
    // `vital_thread` shows a vital one ending the seat and a reporting one
    // counted. Listed for the same reason as the two above.
    "FLINT_TEST_PANIC_THREAD",
    // Test-only (ADR-0066): holds one write between its slot check and its
    // commit, so `slot_freeze_admitted` lands a freeze in that window every
    // run. Listed for the same reason as the three above.
    "FLINT_TEST_HOLD_ADMITTED_MS",
    "FLINT_WRITE_BUFFER_MB",
];

/// Say when a `node-env FLINT_*` name is one no seat reads.
///
/// `node-env` is a deliberate escape hatch — "extra environment for every
/// flint-server seat" — and it accepts anything, which is right: an operator
/// may want `RUST_LOG` or something a future build reads. What is not right is
/// that a TYPO is indistinguishable from a setting. `FLINT_BG_JOB=4` is
/// accepted, forwarded to every seat, read by nothing, and reported nowhere;
/// the operator has changed a compaction knob in their head and not on the
/// fleet, and the only symptom is that the tuning they came to apply does not
/// happen.
///
/// A WARNING, NOT A REFUSAL, and the asymmetry is the point. Refusing would
/// break the escape hatch the flag exists to be, and this list is a snapshot
/// of another crate's behaviour — being wrong about it must cost a spurious
/// line, never a rejected command.
///
/// Narrow to the `FLINT_` prefix: a non-Flint name is plainly deliberate, and
/// warning about `RUST_LOG` would train the operator to ignore the line.
fn warn_unknown_node_env(key: &str) {
    if key.starts_with("FLINT_") && !SEAT_ENV_NAMES.contains(&key) {
        eprintln!(
            "flintctl: WARNING node-env {key} is not a name any seat reads, so it will \
             be set and ignored. Known: {}",
            SEAT_ENV_NAMES.join(", ")
        );
    }
}

/// An inventory switch: `on` or `off`, and nothing else. A misspelt `off`
/// read as on would leave on what the operator turned off. The switches that
/// default to off (`tls`, `client-tls`, `controller`, `ssh-sudo`,
/// `rebalance-execute`, `disposable`) were read as `val == "on"`, so
/// `tls yes` started a fleet without TLS and said nothing (BUG-0299).
fn on_or_off(key: &str, val: &str) -> bool {
    match val {
        "on" => true,
        "off" => false,
        _ => die(&format!(
            "inventory: `{key}` takes on or off, got `{key} {val}`"
        )),
    }
}

/// A number an inventory key takes. A value that does not parse ends
/// flintctl, naming the key and the value (BUG-0299): it was read as
/// `val.parse().ok()`, so `min-replicas one`, `wal-fsync-ms 50O`, or a line
/// copied with its description from self-hosting.md's tunables table, was the
/// same as no line, and `reload` said it had pushed the fleet's knobs.
/// flint-server refuses such a flag itself (BUG-0290); flintctl never sent it.
fn number<T: std::str::FromStr>(key: &str, val: &str) -> Option<T> {
    match val.parse() {
        Ok(v) => Some(v),
        Err(_) => die(&format!(
            "inventory: `{key}` takes a number, got `{key} {val}`"
        )),
    }
}

fn parse_inventory(path: &str) -> Inventory {
    let raw =
        std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read inventory {path}: {e}"));
    let mut inv = Inventory {
        bins: "./target/release".into(),
        placed_tenants: true,
        streams: true,
        chunked_strings: true,
        stream_groups: true,
        vec_filters: true,
        reserve_coproc_rows: true,
        ..Default::default()
    };
    for line in raw.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let (key, val) = line.split_once(' ').unwrap_or((line, ""));
        let val = val.trim();
        match key {
            "statedir" => inv.statedir = val.to_string(),
            "bins" => inv.bins = val.to_string(),
            "tls" => inv.tls = on_or_off(key, val),
            "cp" => inv.cp.push(val.to_string()),
            "pair" => inv.pairs.push(val.split(',').map(String::from).collect()),
            "proxy" => inv.proxies.push(val.to_string()),
            // Public-DNS deployments: what the proxy REGISTERS (and clients/
            // portals dial) when it differs from the bind address — an EC2
            // instance cannot bind its public IP or DNS name. Positional:
            // the Nth proxy-advertise line pairs with the Nth proxy line.
            "proxy-advertise" => inv.proxy_advertise.push(val.to_string()),
            "edge-trust" => inv.edge_trust = Some(val.to_string()),
            // `coproc <FAMILY.> <host:port>`. The prefix keeps its trailing
            // dot because that is what the proxy matches on and what the
            // ADR calls the family; normalising it here would hide a typo
            // ("VEC" vs "VEC.") until a command silently took the keyed
            // path instead of the family path.
            "coproc-index-bytes" => inv.coproc_index_bytes = number(key, val),
            "coproc-index-total-bytes" => inv.coproc_index_total_bytes = number(key, val),
            "vec-filters" => inv.vec_filters = on_or_off(key, val),
            "coproc-ft" => inv.coproc_ft = on_or_off(key, val),
            "coproc" => {
                let mut it = val.split_whitespace();
                match (it.next(), it.next(), it.next()) {
                    (Some(family), Some(addr), None) => {
                        if !family.ends_with('.') {
                            die(&format!(
                                "inventory: coproc family `{family}` must end with a dot \
                                 (the proxy matches `VEC.`, not `VEC`)"
                            ));
                        }
                        if coproc_bin(family).is_none() {
                            die(&format!(
                                "inventory: no co-processor binary is known for family \
                                 `{family}`; this build serves {}",
                                COPROC_FAMILIES
                                    .iter()
                                    .map(|(f, _)| *f)
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            ));
                        }
                        inv.coprocs
                            .push((family.to_ascii_uppercase(), addr.to_string()));
                    }
                    _ => die(&format!(
                        "inventory: `coproc` takes exactly a family and an address, \
                         got `coproc {val}`"
                    )),
                }
            }
            "billing" => inv.billing = Some(val.to_string()),
            "billing-retain-days" => inv.billing_retain_days = number(key, val),
            "controller" => inv.controller = on_or_off(key, val),
            "placed-tenants" => inv.placed_tenants = on_or_off(key, val),
            "streams" => inv.streams = on_or_off(key, val),
            "chunked-strings" => inv.chunked_strings = on_or_off(key, val),
            "stream-groups" => inv.stream_groups = on_or_off(key, val),
            "reserve-coproc-rows" => inv.reserve_coproc_rows = on_or_off(key, val),
            "agent" => inv.agent = Some(val.to_string()),
            "capacity" => inv.capacity_bytes = number(key, val),
            "admin-token" => inv.admin_token = Some(val.to_string()),
            "client-tls" => inv.client_tls = on_or_off(key, val),
            "edge-san" => inv.edge_sans.push(val.to_string()),
            // Operator tunables (see the Inventory struct).
            "wal-fsync-ms" => inv.wal_fsync_ms = number(key, val),
            "lag-soft-ms" => inv.lag_soft_ms = number(key, val),
            "lag-hard-ms" => inv.lag_hard_ms = number(key, val),
            "min-replicas" => inv.min_replicas = number(key, val),
            "evictable-ns" => inv.evictable_ns = Some(val.to_string()),
            // Repeatable, and SPLIT ONCE: a value may contain '=' even though
            // none of today's do, and splitting on the last would silently
            // mangle it rather than fail.
            "node-env" => {
                if let Some((k, v)) = val.split_once('=') {
                    let (k, v) = (k.trim(), v.trim());
                    if !k.is_empty() {
                        warn_unknown_node_env(k);
                        inv.node_env.push((k.to_string(), v.to_string()));
                    }
                }
            }
            "widowed-grace-ms" => inv.widowed_grace_ms = number(key, val),
            "max-conns" => inv.max_conns = number(key, val),
            "async-queue-cap" => inv.async_queue_cap = number(key, val),
            "cache-ttl-ms" => inv.cache_ttl_ms = number(key, val),
            "cache-max-bytes" => inv.cache_max_bytes = number(key, val),
            "fanout-timeout-ms" => inv.fanout_timeout_ms = number(key, val),
            "proxy-workers" => inv.proxy_workers = number(key, val),
            "rebalance-deadband" => inv.rebalance_deadband = number(key, val),
            "rebalance-execute" => inv.rebalance_execute = on_or_off(key, val),
            "poll-ms" => inv.ctl_poll_ms = number(key, val),
            "confirm" => inv.ctl_confirm = number(key, val),
            "lease-ttl-ms" => inv.ctl_lease_ttl_ms = number(key, val),
            "node-ready-s" => inv.node_ready_s = number(key, val),
            // Multi-host placement (see the Inventory struct). Omit them all
            // and the fleet is single-host, byte for byte as before.
            "ssh-user" => inv.ssh_user = Some(val.to_string()),
            "ssh-key" => inv.ssh_key = Some(val.to_string()),
            "ssh-sudo" => inv.ssh_sudo = on_or_off(key, val),
            "proxy-host" => inv.proxy_hosts.push(val.to_string()),
            "cp-host" => inv.cp_hosts.push(val.to_string()),
            // `zone <host> <name>`. Malformed lines DIE rather than being
            // dropped: a silently-ignored zone line would leave verify
            // reporting anti-affinity it never checked.
            "zone" => {
                let mut it = val.split_whitespace();
                match (it.next(), it.next(), it.next()) {
                    (Some(host), Some(name), None) => {
                        inv.zones.insert(host.to_string(), name.to_string());
                    }
                    _ => die(&format!(
                        "inventory: `zone` takes exactly a host and a name, got `zone {val}`"
                    )),
                }
            }
            "controller-host" => inv.controller_host = Some(val.to_string()),
            "backup-to" => inv.backup_to = Some(val.to_string()),
            "backup-every" => inv.backup_every = Some(val.to_string()),
            "backup-verify-every" => inv.backup_verify_every = Some(val.to_string()),
            "backup-rehearse-every" => inv.backup_rehearse_every = Some(val.to_string()),
            "backup-keep" => inv.backup_keep = number(key, val),
            "backup-host" => inv.backup_host = Some(val.to_string()),
            "backup-listen" => inv.backup_listen = Some(val.to_string()),
            // Declares this fleet THROWAWAY: a non-release flintctl may
            // mutate it. Absent means a real cluster, which is the safe
            // default and the one every existing inventory already has.
            "disposable" => inv.disposable = on_or_off(key, val),
            other => panic!("inventory: unknown key {other:?}"),
        }
    }
    assert!(
        !inv.statedir.is_empty(),
        "inventory needs `statedir <path>`"
    );
    assert!(
        !inv.cp.is_empty(),
        "inventory needs at least one `cp <addr>`"
    );
    // One cp line = single-node CP; three = a Raft group (cp_seat_args
    // derives node ids, raft ports and peer lists from inventory order).
    // Two is refused: an even group cannot form a majority after one loss,
    // which is the only reason to run more than one seat at all.
    assert!(
        inv.cp.len() == 1 || inv.cp.len() == 3,
        "cp seats must number 1 (single-node) or 3 (raft); {} is neither",
        inv.cp.len()
    );
    assert!(
        !inv.pairs.is_empty(),
        "inventory needs at least one `pair a,b`"
    );
    // BUG-0142. `rebalance-execute on` with no deadband is an inventory that
    // asks for rebalances to be CARRIED OUT by a planner that never runs --
    // the controller's loop is `if cfg.rebalance_deadband > 0.0`, so a zero
    // deadband means no plan is ever produced to execute. Refused rather than
    // warned, because the failure is silence: the fleet would look armed, the
    // operator would see no moves, and nothing anywhere would say why.
    assert!(
        !inv.rebalance_execute || inv.rebalance_deadband.unwrap_or(0.0) > 0.0,
        "`rebalance-execute on` needs a positive `rebalance-deadband`: the \
         deadband is what enables the planner, so executing without one arms \
         a loop that never produces a move"
    );
    // BUG-0140. A `coproc` address is used as BOTH a bind and a dial target,
    // and a wildcard can only ever be the first. `coproc_args` derives the
    // seat's listen host from it, while `families_arg` builds the routing
    // table `VEC.=addr` that EVERY proxy is handed — so a proxy on another
    // machine given `VEC.=0.0.0.0:7411` dials its own loopback for a
    // co-processor that is not there, and `coproc_runner` resolves placement
    // from the same string and calls it local.
    //
    // REFUSED RATHER THAN GIVEN A `coproc-host`, which is the choice this bug
    // left open and Jeff settled. The key would be dead surface: no generator
    // emits a `coproc` line at all — checked in render-inventory.sh and
    // first-boot.sh — and the one writer that does, chaos-cluster/run.sh:653,
    // already resolves the host by hand. A multi-host co-processor topology is
    // ADR-0017 v0.2 work with its own fleet story; the key belongs beside that
    // if it is ever wanted, not ahead of it.
    //
    // At parse time, not in coproc_args, because the dial half is the harmful
    // one and it reaches proxies through families_arg whether or not this
    // machine spawns a coproc seat.
    for (fam, addr) in &inv.coprocs {
        let host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or("");
        assert!(
            !is_wildcard_host(host),
            "`coproc {fam} {addr}` names no machine: this address is handed to \
             every proxy as a DIAL target, so a wildcard sends each of them to \
             its own loopback. Give the co-processor's real address"
        );
    }
    // BUG-0140's rule for the backup seat's status port (ADR-0011's D8
    // amendment): the agent DIALS `backup-listen`, so a wildcard sends it to
    // its own loopback, where nothing answers, and every sweep reads the
    // backup seat as dark.
    if let Some(addr) = &inv.backup_listen {
        let host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or("");
        assert!(
            !is_wildcard_host(host),
            "`backup-listen {addr}` names no machine: the agent dials it to read \
             the backup schedule's status, so a wildcard sends it to its own \
             loopback. Give the backup host's real address"
        );
    }
    inv
}

fn port_of(addr: &str) -> u16 {
    addr.rsplit(':')
        .next()
        .and_then(|p| p.parse().ok())
        .unwrap_or_else(|| panic!("bad addr {addr}"))
}

// ---------- RESP admin client (mTLS-aware — valkey-cli can't do the mesh) ----------

fn tls_client(inv: &Inventory) -> Option<Arc<flint_tls::ClientConfig>> {
    if !inv.tls {
        return None;
    }
    let d = &inv.statedir;
    Some(
        flint_tls::client_config(
            &format!("{d}/certs/ca.crt"),
            &format!("{d}/certs/int.crt"),
            &format!("{d}/certs/int.key"),
        )
        .expect("load internal certs (bootstrap mints them)"),
    )
}

fn call(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    args: &[&str],
) -> std::io::Result<Value> {
    call_to(addr, tls, args, Duration::from_millis(1500))
}

/// What [`admin_token`] remembers: the answer for one fleet, keyed by its CP
/// addresses. The value is the function's own three-way result, so a cache hit
/// and a fresh lookup are indistinguishable to the caller.
type AdminTokenMemo = std::collections::HashMap<String, Result<Option<String>, String>>;

/// The fleet admin token to present to a proxy: the inventory's if it has
/// one, otherwise the CP's.
///
/// BUG-0128. The inventory is not where this lives. ADR-0006 D4 puts the
/// token in the CP and pushes DIGESTS to the proxies, and the agent reads it
/// back each sweep over the mTLS CP surface — `CPADMINTOKEN`'s own handler
/// says so: *returned to the mesh-authenticated agent so it can present it to
/// proxies*. `admin-token` in the inventory is an optional convenience, and
/// the renderer deliberately never writes one (ops OPS-0158), because
/// rendering a credential into a 0644 file out of the boot environment is a
/// decision nobody has made.
///
/// So on the fleet this matters on, the inventory has no token and flintctl
/// presented nothing. Every operator read of a proxy came back `-NOAUTH`, and
/// `upgrade` — which asks the proxy for its build as the LAST thing it does —
/// rolled the controller, the CP, every pair seat and the proxy itself, then
/// aborted. The retry it advises fails the same way, forever. The playground
/// was gated on 2026-09-08 and nothing rolled it after, so the first roll to
/// try would have been the one that found this.
///
/// flintctl is entitled to the token by the same argument the agent is, and
/// more strongly: it already holds `{statedir}/certs/int.key`, which is
/// root-only and is the mesh identity the CP authenticates. A fleet that
/// trusts flintctl to spawn its seats is not protected by withholding a
/// token it can mint a replacement for with `rotate-admin`.
///
/// Three outcomes, kept apart on purpose (ADR-0028 O4):
/// `Ok(Some)` a token to present, `Ok(None)` this fleet has none — present
/// nothing, which is right for every drill fleet and every ungated
/// deployment — and `Err` the CP could not be asked, which is NOT the same
/// as "there is no token" and must not be reported as one.
///
/// SUCCESSES are memoised, per fleet; failures are not. `status` calls this
/// once per proxy, so the memo saves a dial per seat. The cost of NOT caching
/// a failure depends on the fleet: a single-seat CP returns on the first
/// connection error (`call_cp` only rotates when `cp.len() > 1`, measured at
/// 0 ms by the unit test below), while a Raft CP rotates through its seats
/// with 350 ms between attempts and spends the full 24-attempt budget. That
/// is the price, and it is worth paying: `upgrade` STOPS AND RESTARTS the
/// control plane before it reaches the proxies, so a cached failure from the
/// moment the CP was legitimately between processes would abort the roll at
/// the last seat — the defect this function exists to remove, arriving by a
/// different route.
///
/// Keyed on the CP addresses rather than held in a bare `OnceLock` because
/// the unit tests share one process: a process-wide memo would hand one
/// test's fleet the answer computed for another's, which is the kind of
/// cross-talk that makes a test suite lie. Same idiom as `is_local_host`
/// below.
fn admin_token(inv: &Inventory) -> Result<Option<String>, String> {
    // The inventory's own token needs no lookup and no memo.
    if let Some(tok) = inv.admin_token.as_deref() {
        return Ok(Some(tok.to_string()));
    }
    // `parse_inventory` refuses an inventory with no `cp` line, so there is
    // always one to ask and `call_cp`'s `inv.cp[0]` is safe. Asserted rather
    // than guarded: a guard here would be an unreachable branch claiming to
    // support a fleet shape the parser rejects.
    debug_assert!(!inv.cp.is_empty(), "parse_inventory guarantees a cp line");
    static MEMO: std::sync::OnceLock<std::sync::Mutex<AdminTokenMemo>> = std::sync::OnceLock::new();
    let memo = MEMO.get_or_init(Default::default);
    let key = cp_dial_all(inv);
    if let Ok(m) = memo.lock()
        && let Some(hit) = m.get(&key)
    {
        return hit.clone();
    }
    let got = {
        let tls = tls_client(inv);
        match call_cp(inv, &tls, &["CPADMINTOKEN"]) {
            Ok(Value::Bulk(Some(raw))) => {
                let tok = String::from_utf8_lossy(&raw).trim().to_string();
                // An EMPTY bulk is not a token. Presenting one would
                // send `AUTH ""` and be refused, which reads as "the
                // token is wrong" rather than "there isn't one".
                Ok((!tok.is_empty()).then_some(tok))
            }
            // The CP answered and holds none: this fleet is not gated.
            Ok(Value::Bulk(None)) | Ok(Value::Null) => Ok(None),
            Ok(Value::Error(e)) => Err(format!("CPADMINTOKEN refused: {e}")),
            // THE REPLY IS NOT INTERPOLATED. On the success path this value
            // IS the token, and an error string is the thing that gets pasted
            // into a ticket. Reaching here needs a protocol desync, so the
            // reply would be some other command's -- but "unreachable" is not
            // a reason to write a secret into a format string. The CP's
            // handler is the only producer and returns a bulk string or
            // nothing, so naming the shape is enough to diagnose from.
            Ok(_) => Err("CPADMINTOKEN answered with something other than a \
                          bulk string; the reply is deliberately not logged, \
                          because on the success path it is the token"
                .into()),
            Err(e) => Err(format!("CPADMINTOKEN failed: {e}")),
        }
    };
    if got.is_ok()
        && let Ok(mut m) = memo.lock()
    {
        m.insert(key, got.clone());
    }
    got
}

/// Like `call` but with a caller-chosen read timeout — for slot migration,
/// which streams a whole slot and can exceed the default.
fn call_slow(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    args: &[&str],
    read_timeout: Duration,
) -> std::io::Result<Value> {
    call_to(addr, tls, args, read_timeout)
}

/// Run a SEQUENCE of commands on ONE connection, returning the last reply.
/// Needed wherever an earlier command sets connection state a later one
/// depends on (FLINTNS pins the namespace; FLUSHALL then wipes THAT ns).
/// EDGE-client TLS for the verify probe: verify the proxy's edge cert, present
/// no client cert (edge auth is tokens, not certs) — the same trust a tenant's
/// own redis client uses.
///
/// Without this the probe dialled the client port in PLAINTEXT, and on any
/// `client-tls on` fleet — which is every real deployment — decoded the
/// server's TLS alert as a RESP frame and reported
/// `UnknownType(21)` five times over. So the half of verify that actually
/// catches a stale routing table was unusable exactly where it matters, and
/// it failed in a way that named neither TLS nor the port.
/// The CA bundle that anything dialling THIS fleet's edge must validate
/// against: `edge-trust` when declared, otherwise the internal CA, which
/// signs the edge cert `bootstrap` mints.
///
/// ONE function on purpose. This derivation had three copies — flintctl's
/// own dials, the `--edge-ca` handed to the agent, and the bring-up failure
/// message — and copies of it are precisely how this fleet accumulated five
/// separate bugs in a single day, each one the rediscovery of the same fact:
///
///     the edge cert is not the internal cert, and every component that
///     dials the edge must be told SEPARATELY which CA to trust
///
/// Every one of those was fixed where it was found and none of the fixes
/// generalised, because there was no single place for the fix to live. A
/// fourth consumer written against a fourth copy is the next instance;
/// against this function it is correct by construction. The diagnostic
/// mattered too: while the copies agreed the failure text was accurate by
/// luck, and a mutation that changed only the dial made it report a trust
/// anchor that was never used.
fn edge_trust_path(inv: &Inventory) -> String {
    inv.edge_trust
        .clone()
        .unwrap_or_else(|| format!("{}/certs/ca.crt", inv.statedir))
}

fn edge_tls_client(inv: &Inventory) -> Option<Arc<flint_tls::ClientConfig>> {
    if !inv.client_tls {
        return None;
    }
    let trust = edge_trust_path(inv);
    Some(
        flint_tls::edge_client_config(&trust)
            .unwrap_or_else(|e| die(&format!("edge trust {trust}: {e}"))),
    )
}

/// Where to dial the proxy as a CLIENT would.
///
/// The inventory's proxy line is a BIND address: `0.0.0.0:7379` is not a
/// hostname, and under TLS its SNI matches nothing in the edge cert. The
/// advertise address is the one published to clients and the one the cert is
/// issued for, so a probe of it tests what tenants actually reach — DNS and
/// certificate included.
fn probe_target(inv: &Inventory, i: usize) -> String {
    proxy_dial(inv, i)
}

/// The address to DIAL for `proxies[i]` — liveness, status, verify, admin.
///
/// A bind address is not a destination. `0.0.0.0:7379` names no machine, so
/// dialling it reaches whatever is on THIS host's port 7379: on a fleet where
/// the proxy shares the orchestrator's box that is the proxy, and the mistake
/// is invisible. Give the proxy its own machine and the same dial reaches
/// nothing, so bootstrap declares a perfectly healthy proxy dead —
///
///     proxy 0.0.0.0:7379 never answered PROXYSTATS within 10s
///
/// — which is exactly how the first 7-host run failed. Every smaller topology
/// hid it, including the 2-host chaos run, because there the proxy and the
/// orchestrator were the same machine.
///
/// Order: the ADVERTISE address when declared (what clients and the registry
/// use, and what the edge cert is issued for), else the declared `proxy-host`
/// with the bind port, else the bind address — which is correct for the
/// single-host fleet every drill exercises.
/// Why a proxy that is holding its port might still read as down.
///
/// The message used to be `did not come up (port busy?)`, which names the
/// one cause that is almost never it. On a client-TLS fleet the usual cause
/// is TRUST: flintctl validates the edge chain against the fleet's internal
/// CA unless the inventory says otherwise, so an edge cert signed by anyone
/// else — which is every deployment holding a public certificate — fails the
/// handshake and reports a healthy proxy as absent, with nothing in the text
/// suggesting a certificate was involved. An operator reads "port busy" and
/// goes to `lsof` while the proxy serves customers beside them.
///
/// So the message NAMES THE TRUST ANCHOR IT ACTUALLY USED. That single line
/// is the whole diagnostic: seeing `.../certs/ca.crt` when the edge holds a
/// public cert ends the investigation immediately.
///
/// Exercised by `tools/edge_ca_trust_drill.sh`.
fn proxy_down_help(inv: &Inventory, i: usize) -> String {
    // Both spellings, derived here rather than passed in: this message is the
    // one place the difference between them is the POINT, and a caller that
    // has to hold the bind line to build it is a caller that can hand it
    // somewhere else by mistake (BUG-0141).
    let proxy = &inv.proxies[i];
    let dial = proxy_dial(inv, i);
    let mut m = format!("proxy {proxy} (dialled at {dial}) never answered PROXYSTATS within 10s");
    if inv.client_tls {
        // The SAME derivation the dial used, not a second copy of it.
        let trust = edge_trust_path(inv);
        m.push_str(&format!(
            "\n  the edge speaks TLS, and flintctl validated its certificate against:\n    {trust}"
        ));
        if inv.edge_trust.is_none() {
            m.push_str(
                "\n  which is this fleet's INTERNAL CA — the inventory declares no `edge-trust`.\
                 \n  If this edge serves a public certificate, name the bundle that signs it:\
                 \n    edge-trust /etc/pki/tls/certs/ca-bundle.crt",
            );
        }
    }
    // THE NAME IS THE FOURTH CAUSE, and it was the one this message could not
    // name. `flintctl` validates the edge chain against the name it DIALLED, so
    // a certificate that does not carry that name is refused however good the
    // trust bundle is — and the failure surfaces here as "never answered",
    // which reads as a dead proxy. It is not: the proxy's own log says
    // `received fatal alert: BadCertificate`, an alert it RECEIVED, i.e. one
    // the client sent.
    //
    // BUG-0110 is the whole shape. `proxy 0.0.0.0:7379` with no `proxy-host`
    // dials the bind address verbatim, the edge cert carries
    // `IP:127.0.0.1, DNS:localhost`, and the documented quickstart could not
    // work. The message listed a held port, a crashed proxy and `edge-trust`,
    // and every one of them sent the reader somewhere else.
    //
    // Checked LAST and only on the dialled host, because it is the only cause
    // here that can be answered from a file rather than guessed at.
    if inv.client_tls {
        let host = host_of(&dial);
        match flint_tls::cert_sans(&format!("{}/certs/edge.crt", inv.statedir)) {
            Some(sans) if !sans.iter().any(|s| s == host) => {
                m.push_str(&format!(
                    "\n  AND THE NAME DOES NOT MATCH. The edge certificate carries [{}]\
                     \n  and flintctl dialled `{host}`, so it is refused whatever the trust\
                     \n  bundle says — the proxy's log will show BadCertificate, an alert it\
                     \n  RECEIVED from this client. A wildcard `proxy` line needs a\
                     \n  `proxy-host` (or `proxy-advertise`) naming the machine, or the bind\
                     \n  address itself has to be a name the cert carries.",
                    sans.join(", ")
                ));
            }
            // No SANs at all is a different statement from "could not read the
            // file", and neither is "the name matched" -- so say which.
            Some(_) => {}
            None => m.push_str(&format!(
                "\n  (could not read {}/certs/edge.crt, so whether it carries `{host}` is\
                 \n  unknown — that is a candidate cause this message could not check.)",
                inv.statedir
            )),
        }
    }
    m.push_str(
        "\n  other causes: the port is held by something else, or the proxy exited at\
         \n  startup — check logs/proxy-*.log under the statedir.",
    );
    m
}

/// The address to DIAL for `cp[i]` — what a seat is TOLD to reach the control
/// plane at, which is not what the CP binds.
///
/// `proxy_dial`'s rule one inventory key over, and for the same reason: a bind
/// address is not a destination. The `cp` line is what the CP binds, so the
/// packaged single-host fleet names `0.0.0.0:7500`; hand that to a seat on
/// another machine and it dials its OWN loopback for a control plane that is
/// not there. `cp-host` names the machine when the two differ. With none, the
/// line is used as written — right for every co-located fleet, and byte for
/// byte what shipped before BUG-0138.
fn cp_dial(inv: &Inventory, i: usize) -> String {
    match inv.cp_hosts.get(i) {
        Some(host) => format!("{host}:{}", port_of(&inv.cp[i])),
        None => inv.cp[i].clone(),
    }
}

/// Every CP seat as a dial target, inventory order — the `--lease-cp` form.
/// A renewer pinned to one seat fences the fleet when exactly that seat dies,
/// so this stays a list; `cp_dial` is applied to each.
fn cp_dial_all(inv: &Inventory) -> String {
    (0..inv.cp.len())
        .map(|i| cp_dial(inv, i))
        .collect::<Vec<_>>()
        .join(",")
}

/// The seat name for `proxies[i]` — pidfile, logs, `spawn` and `stop_seat`.
///
/// BUG-0141. This was spelled `format!("proxy-{}", port_of(proxy))` in four
/// places, two of which are the spawn in `launch` and the stop in
/// `roll_edge`. They agree today. `cp_seat_name` exists because the CP's two
/// spellings did not, and its comment records what that cost: a stop that
/// found nothing, reported the process already gone, and then failed
/// `wait_port_free` because the real seat was alive and holding the port.
fn proxy_seat_name(inv: &Inventory, i: usize) -> String {
    format!("proxy-{}", proxy_port(inv, i))
}

/// The port `proxies[i]` listens on. A port is not an address and cannot
/// misdirect anything, but reading it still means touching the line, so it
/// lives here rather than being spelled out at each call site — which keeps
/// `cp_dial_sites_drill.sh`'s exempt set to functions whose whole job is
/// deriving something from the proxy line.
fn proxy_port(inv: &Inventory, i: usize) -> u16 {
    port_of(&inv.proxies[i])
}

fn proxy_dial(inv: &Inventory, i: usize) -> String {
    if let Some(adv) = inv.proxy_advertise.get(i) {
        return adv.clone();
    }
    let bind = &inv.proxies[i];
    match inv.proxy_hosts.get(i) {
        Some(host) => format!("{host}:{}", port_of(bind)),
        None => bind.clone(),
    }
}

fn call_seq(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    cmds: &[&[&str]],
    read_timeout: Duration,
) -> std::io::Result<Value> {
    call_seq_on(addr, tls, cmds, read_timeout, false)
}

/// `edge = true` dials the client port (server name = the dialled host, edge
/// cert SANs) instead of the mesh (fixed internal SNI, mutual auth).
fn call_seq_on(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    cmds: &[&[&str]],
    read_timeout: Duration,
    edge: bool,
) -> std::io::Result<Value> {
    // BUG-0125: the DIAL is bounded too, not just the reply. The caller's
    // read_timeout is the budget it has stated for this call, so the dial
    // takes the same one rather than inheriting the 3s backstop underneath it.
    let mut s = if edge {
        flint_tls::connect_edge_within(addr, tls, read_timeout)?
    } else {
        flint_tls::connect_within(addr, tls, read_timeout)?
    };
    s.set_read_timeout(Some(read_timeout))?;
    s.set_write_timeout(Some(Duration::from_millis(1500)))?;
    let mut last = Value::Simple(String::new());
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16384];
    for args in cmds {
        let frame = Value::Array(Some(
            args.iter()
                .map(|a| Value::Bulk(Some(a.as_bytes().to_vec())))
                .collect(),
        ));
        let mut out = Vec::new();
        encode(&frame, &mut out);
        s.write_all(&out)?;
        loop {
            match decode(&buf) {
                Ok(Decoded::Complete(v, used)) => {
                    buf.drain(..used);
                    if let Value::Error(e) = &v {
                        return Err(std::io::Error::other(e.clone()));
                    }
                    last = v;
                    break;
                }
                Ok(Decoded::NeedMore) => {
                    let n = s.read(&mut chunk)?;
                    if n == 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "closed",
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
    Ok(last)
}

fn call_to(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    args: &[&str],
    read_timeout: Duration,
) -> std::io::Result<Value> {
    // BUG-0125: dial on the caller's own stated budget.
    let mut s = flint_tls::connect_within(addr, tls, read_timeout)?;
    s.set_read_timeout(Some(read_timeout))?;
    s.set_write_timeout(Some(Duration::from_millis(1500)))?;
    let frame = Value::Array(Some(
        args.iter()
            .map(|a| Value::Bulk(Some(a.as_bytes().to_vec())))
            .collect(),
    ));
    let mut out = Vec::new();
    encode(&frame, &mut out);
    s.write_all(&out)?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16384];
    loop {
        match decode(&buf) {
            Ok(Decoded::Complete(v, _)) => return Ok(v),
            Ok(Decoded::NeedMore) => {
                let n = s.read(&mut chunk)?;
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "closed",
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

// ---------- reporting a refused admin call ----------
//
// `call` hands back a server's `-ERR` as `Ok(Value::Error(_))` — a
// SUCCESSFUL `Result` carrying a refusal — which makes both lazy spellings
// misreport it. `panic!("{reply:?}")` buries a perfectly good
// `ERR tenant exists` inside `Ok(Error("ERR tenant exists"))`, prints a
// backtrace hint, and exits with a panic code; `.expect(..)` is worse — it
// treats the refusal as success and carries on. Everything below funnels
// through these so an operator gets the SERVER'S OWN sentence and a status
// a script can branch on. (Exit 1 = the command was refused; `upgrade`
// keeps its own 3 for "aborted mid-roll, fleet needs a look".)

/// End the command with our own message: stderr, clean nonzero exit.
fn die(msg: &str) -> ! {
    eprintln!("flintctl: {msg}");
    std::process::exit(1)
}

/// One line for a failed call: the server's error text when it answered,
/// the transport error when it did not.
fn reply_err(reply: &std::io::Result<Value>) -> String {
    match reply {
        Ok(Value::Error(e)) => e.clone(),
        // Unreachable CP, TLS refusal, timeout, short read.
        Err(e) => e.to_string(),
        Ok(other) => format!("unexpected reply {other:?}"),
    }
}

/// End the command with the SERVER'S message.
fn fail(what: &str, reply: &std::io::Result<Value>) -> ! {
    die(&format!("{what}: {}", reply_err(reply)))
}

/// Run an admin call for its effect; any refusal ends the command.
/// Make the control plane's co-processor family table (ADR-0010 D1) match
/// the inventory's `coproc` lines: `CPFAMILY` each declared family whose
/// endpoints differ or are missing, `CPFAMILYCLEAR` each the inventory no
/// longer declares. Returns what changed, or "unchanged". BUG-0205: bootstrap
/// was the only writer, so a family added or removed later never reached the
/// proxies, which take the table from the CP's snapshot over `--families`.
fn sync_families(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
) -> Result<String, String> {
    let want: Vec<(String, String)> = families_arg(inv)
        .map(|f| {
            f.split(';')
                .filter_map(|e| e.split_once('='))
                .map(|(p, a)| (p.to_string(), a.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let have: Vec<(String, String)> = match call_cp(inv, tls, &["CPFAMILIES"]) {
        Ok(Value::Bulk(Some(raw))) => String::from_utf8_lossy(&raw)
            .lines()
            .filter_map(|l| l.split_once(' '))
            .map(|(p, a)| (p.to_string(), a.trim().to_string()))
            .collect(),
        Ok(Value::Bulk(None)) => Vec::new(),
        Ok(other) => return Err(format!("CPFAMILIES answered {other:?}")),
        Err(e) => return Err(format!("CPFAMILIES: {e}")),
    };
    let ask = |args: &[&str]| match call_cp(inv, tls, args) {
        Ok(Value::Error(e)) => Err(format!("{}: {e}", args.join(" "))),
        Err(e) => Err(format!("{}: {e}", args.join(" "))),
        Ok(_) => Ok(()),
    };
    let mut changed = Vec::new();
    for (p, a) in &want {
        if !have.iter().any(|(hp, ha)| hp == p && ha == a) {
            ask(&["CPFAMILY", p, a])?;
            changed.push(format!("{p}={a}"));
        }
    }
    for (p, _) in &have {
        if !want.iter().any(|(wp, _)| wp == p) {
            ask(&["CPFAMILYCLEAR", p])?;
            changed.push(format!("{p} cleared"));
        }
    }
    Ok(if changed.is_empty() {
        "unchanged".into()
    } else {
        changed.join(", ")
    })
}

fn must(what: &str, reply: std::io::Result<Value>) -> Value {
    match reply {
        Ok(v) if !matches!(v, Value::Error(_)) => v,
        other => fail(what, &other),
    }
}

/// The readiness budget for a freshly (re)spawned replica. A wiped node
/// full-syncs its whole checkpoint before it can serve, so this must cover
/// the transfer on a loaded fleet — `node-ready-s` in the inventory raises
/// it.
fn node_ready_budget(inv: &Inventory) -> Duration {
    Duration::from_secs(inv.node_ready_s.unwrap_or(15))
}

/// Wait until a seat is SERVING, which since #176 is not the same question as
/// "does the port answer".
///
/// A syncing node now binds and answers PING immediately — deliberately, so
/// that nothing mistakes it for a corpse — and it says so on FLINTINFO with
/// `loading:1`. Waiting on PING alone would therefore return the moment a
/// re-seed STARTED and hand every caller a node that refuses data commands.
///
/// Only an explicit `loading:1` counts as not-ready: a node from a build
/// before #176 has no such field, and during a rolling upgrade it must keep
/// reading exactly as ready as it did before.
fn wait_pong(addr: &str, tls: &Option<Arc<flint_tls::ClientConfig>>, budget: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < budget {
        if matches!(call(addr, tls, &["PING"]), Ok(Value::Simple(s)) if s == "PONG")
            && info_field(addr, tls, "loading:").as_deref() != Some("1")
        {
            return true;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    false
}

/// The message `restart-node` gives up with.
///
/// A pure function so both branches can be asserted. It used to be one string
/// -- "{addr} never reconverged behind {master}" -- and that was the whole of
/// what a failed soak reported. It reads as "the replica is up and behind",
/// which is one of two very different states, and on 2026-08-27 it was the
/// other: the seat had EXITED on a purged WAL (BUG-0062). The cause was in that
/// seat's log on another host, and nothing in the failure said to look there.
///
/// `replica_last_applied` is `None` when the replica did not answer at all.
/// That is the whole discrimination: alive-and-behind vs gone.
/// A FLINTINFO number rendered for a HUMAN to read.
///
/// BUG-0095 changed the unknown state of several numeric fields from the word
/// `none` to `-1`, so they survive `flint-exporter`'s numeric filter and stay
/// plottable in the state they exist to report. That is right for a dashboard
/// and wrong for a table a person is reading: `seq_lag -1` looks like a
/// quantity and invites "minus one what". The sentinel is a wire convention;
/// this turns it back into the word at the last possible moment.
///
/// Only for fields whose real range excludes -1 -- `seq_lag`, `acked_seq`,
/// `lag_ms`, `disk_free_pct`. NOT `cert_days_remaining`, where -1 is a real
/// reading.
fn human_unknown(v: &str) -> &str {
    if v == "-1" { "none" } else { v }
}

fn reconverge_failure(
    addr: &str,
    master: &str,
    replica_last_applied: Option<&str>,
    seq_lag: &str,
    lag_ms: &str,
) -> String {
    let seq_lag = human_unknown(seq_lag);
    let lag_ms = human_unknown(lag_ms);
    match replica_last_applied {
        Some(la) => format!(
            "{addr} never reconverged behind {master} within 60s (replica is UP at \
             last_applied={la}; master reports seq_lag={seq_lag} lag_ms={lag_ms}) \
             -- it is falling behind, not dead"
        ),
        None => format!(
            "{addr} never reconverged behind {master} within 60s and IS NOT ANSWERING \
             -- it exited rather than fell behind, so the cause is in that seat's own \
             log, not in its lag (master last reported seq_lag={seq_lag} \
             lag_ms={lag_ms}). A purged WAL and a failed rewind both land here, and \
             both name themselves there."
        ),
    }
}

fn info_field(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    field: &str,
) -> Option<String> {
    let Ok(Value::Bulk(Some(raw))) = call(addr, tls, &["FLINTINFO"]) else {
        return None;
    };
    String::from_utf8_lossy(&raw)
        .split(['\r', '\n'])
        .find(|l| l.starts_with(field))
        .map(|l| l.trim_start_matches(field).trim().to_string())
}

/// One `key:` line out of a CPINFO response (ADR-0014 D1). Separate from
/// `info_field` because that one asks FLINTINFO, which only data nodes
/// serve — asking a CP for it is how "the CP has no build" reads as "the
/// CP is down".
/// BUG-0083. Turn a PROXYSTATS/CPINFO reply into one of THREE answers, so a
/// caller can tell "the seat named no such field" from "the seat refused" from
/// "I could not read it".
///
/// Pulled out as its own function so the classification is testable without a
/// live seat. The bug it fixes existed because a `let ... else { return None }`
/// asserted a distinction it did not make, and nothing could check the claim.
fn field_from_reply(reply: &Value, field: &str) -> Result<Option<String>, String> {
    // FLINT_BUILD_READ_FAIL exists so the ABORT path can be armed, the same
    // reason FLINT_BATCH_COMMIT_FAIL does in flint-server.
    //
    // BUG-0083 shipped with its classification unit-tested and its CONSEQUENCE
    // untested: nothing asserted that a roll meeting a failed read aborts with
    // a message naming the cause. Forcing a real read failure mid-roll means a
    // refused connect or a stalled TLS handshake against a seat that is
    // otherwise healthy, which a drill cannot produce without becoming a test
    // of something else -- so the abort path stayed reasoned rather than
    // verified, which is the state the bug itself was in.
    //
    // Nothing outside the drill may set it: it makes a healthy fleet refuse to
    // roll.
    if std::env::var_os("FLINT_BUILD_READ_FAIL").is_some() {
        return Err("injected read failure (FLINT_BUILD_READ_FAIL)".into());
    }
    match reply {
        Value::Bulk(Some(raw)) => Ok(String::from_utf8_lossy(raw)
            .split(['\r', '\n'])
            .find(|l| l.starts_with(field))
            .map(|l| l.trim_start_matches(field).trim().to_string())),
        // The seat ANSWERED and refused, which is a different fact from not
        // answering at all. `-NOAUTH` lands here.
        Value::Error(e) => Err(format!("the seat answered: {e}")),
        other => Err(format!("unexpected reply: {other:?}")),
    }
}

fn cpinfo_field(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    field: &str,
) -> Result<Option<String>, String> {
    // BUG-0083, second instance. Identical shape to `proxystats_field`, and
    // it feeds the same fatal `assert_build` for the CP seat. The compiler
    // found it: changing the proxy read's type made this call site refuse to
    // build, and wrapping it in `Ok(..)` to silence that would have asserted
    // "the read succeeded and named nothing" about a read that may have
    // failed.
    //
    // `cpinfo_controllers` three functions below already states the rule this
    // one broke -- "None when the CP could not be reached at all, which is
    // different from an empty list" -- so the distinction was known here and
    // simply not made.
    match call(addr, tls, &["CPINFO"]) {
        Ok(v) => field_from_reply(&v, field),
        Err(e) => Err(format!("could not read CPINFO: {e}")),
    }
}

/// The `controller:` rows a CP is repeating back. `None` when the CP could
/// not be reached at all, which is different from an empty list ("reached
/// it, nobody has registered") — the caller renders those differently
/// because only one of them means the controller might be missing.
fn cpinfo_controllers(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
) -> Option<Vec<String>> {
    let Ok(Value::Bulk(Some(raw))) = call(addr, tls, &["CPINFO"]) else {
        return None;
    };
    Some(
        String::from_utf8_lossy(&raw)
            .split(['\r', '\n'])
            .filter(|l| l.starts_with("controller:"))
            .map(|l| l.trim_start_matches("controller:").trim().to_string())
            .collect(),
    )
}

/// One `controller:` row, as `state::render_controllers` writes it and
/// `cpinfo_controllers` hands it back with the prefix already stripped:
/// `<host>:<pid> build=<build> live|STALE last_seen_ms_ago=<n>`.
struct ControllerRow {
    id: String,
    build: String,
    live: bool,
    age_ms: u64,
}

/// Parse one row, or `None` when it is not the shape above.
///
/// The caller must not read `None` as "no controller": a row this build cannot
/// parse is a row the CP DID return, and reporting that as an absent
/// controller would be BUG-0159 rebuilt one level down — the two states that
/// look alike collapsed into the reassuring one.
fn parse_controller_row(row: &str) -> Option<ControllerRow> {
    let mut fields = row.split_whitespace();
    let id = fields.next()?.to_string();
    let (mut build, mut live, mut age_ms) = (None, None, None);
    for f in fields {
        if let Some(b) = f.strip_prefix("build=") {
            build = Some(b.to_string());
        } else if let Some(a) = f.strip_prefix("last_seen_ms_ago=") {
            age_ms = a.parse::<u64>().ok();
        } else if f == "live" || f == "STALE" {
            live = Some(f == "live");
        }
    }
    Some(ControllerRow {
        id,
        build: build?,
        live: live?,
        age_ms: age_ms?,
    })
}

/// How long `verify` waits for a controller to register before calling it
/// absent (BUG-0159).
///
/// MUST EXCEED the controller's own `REGISTER_EVERY`, which is 30s in
/// `crates/flint-controller/src/main.rs`: the CP holds the registry in a
/// `#[serde(skip)]` map, so a control plane that restarted knows of no
/// controller until the next tick, and `verify_after` runs in exactly that
/// window. `gates.sh` asserts the two numbers still agree, because a budget
/// that silently falls under the interval turns every roll red.
const CONTROLLER_REGISTER_WINDOW: Duration = Duration::from_secs(45);

/// How many fleet-journal lines the status document carries. The HEAD, not
/// the journal: this is a snapshot taken beside the fleet's configuration,
/// and a caller who wants history has `CPJOURNALREAD` directly.
const JOURNAL_HEAD_N: usize = 10;

/// The newest fleet-journal lines, as the CP serves them.
///
/// `None` when no CP answered, `Some(vec![])` when one did and the journal is
/// empty — the same distinction `controllers` makes, and for the same reason:
/// during a roll, "nothing could be asked" and "nothing has happened" look
/// identical once collapsed, and only one of them is reassuring.
fn journal_head(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    n: usize,
) -> Option<Vec<String>> {
    let n = n.to_string();
    let Ok(Value::Bulk(Some(raw))) = call(addr, tls, &["CPJOURNALREAD", &n]) else {
        return None;
    };
    Some(
        String::from_utf8_lossy(&raw)
            .split('\n')
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect(),
    )
}

/// One `key:` line out of a proxy's PROXYSTATS.
///
/// Admin-gating tolerance matches `proxy_up`: a -NOAUTH proxy is up, it just
/// will not tell us its build without the admin token, and reporting `-`
/// there is honest where reporting DOWN would not be.
///
/// THE EDGE DIAL IS THE POINT. This used to open with
///
///     if inv.client_tls { return None; }
///
/// — giving up without attempting the call, because the call it would then
/// make was plaintext (`&None`) against a TLS edge. Correct as far as it
/// went, and it meant `roll_edge`, which treats "no build" as fatal, ABORTED
/// EVERY UPGRADE on a client-TLS fleet: the playground and every production
/// deployment. The rc.47 roll on 2026-08-09 rolled all six seats, then:
///
///     == UPGRADE ABORTED rolling proxy-7379: came up but would not report
///        a build ... this roll cannot be verified
///
/// while the proxy was serving happily and answering PROXYSTATS over its
/// edge with `build:v0.1.0-rc.47`. This is #102 in a second place.
///
/// `call_seq_on(.., edge)` already dials the client port with the edge SNI,
/// and `edge_tls_client` is None on a plaintext fleet, so ONE path now
/// serves both rather than a branch that opts out of asking.
fn proxystats_field(inv: &Inventory, i: usize, field: &str) -> Result<Option<String>, String> {
    let tls = edge_tls_client(inv);
    // PRESENT THE ADMIN TOKEN. PROXYSTATS is an operator surface: once the CP
    // has pushed the admin digest (ADR-0006 D4) the proxy refuses it pre-auth,
    // so an unauthenticated read returns -NOAUTH and this function returned
    // None — "would not report a build".
    //
    // `roll_edge` treats that as fatal, so `upgrade` aborted at the last
    // seat on every admin-token fleet, after rolling all of them. Same
    // shape as the proxy_up regression beside it and found the same way:
    // the drill for one uncovered the other.
    //
    // `verify` already dials this way — [AUTH, cmd] over one connection is
    // exactly what call_seq_on's sequence is for.
    //
    // BUG-0128: the token comes from `admin_token`, which falls back to the
    // CP, and NOT from the inventory alone. It was the inventory alone, and
    // the live playground's inventory has no `admin-token` line, so this
    // presented nothing on the one fleet where the gate is actually engaged.
    //
    // A CP lookup that FAILED is carried, not swallowed. The read below is
    // still attempted, because an ungated fleet answers it happily and every
    // drill fleet is one; but if the proxy then refuses, the message must not
    // stop at "-NOAUTH" and leave the operator to guess whether a token
    // exists. ADR-0028 O4: a failure names only what it established.
    let tok = admin_token(inv);
    let cmds: Vec<Vec<&str>> = match tok.as_ref().ok().and_then(|t| t.as_deref()) {
        Some(tok) => vec![vec!["AUTH", tok], vec!["PROXYSTATS"]],
        None => vec![vec!["PROXYSTATS"]],
    };
    let seq: Vec<&[&str]> = cmds.iter().map(|c| c.as_slice()).collect();
    // BUG-0083: DISTINGUISH "the proxy says no build" FROM "I could not ask".
    //
    // This was `let Ok(Value::Bulk(Some(raw))) = ... else { return None }`, so
    // a connect refused mid-restart, an unfinished TLS handshake, a read
    // timeout, an error reply such as -NOAUTH, and a proxy genuinely naming no
    // build all became the same `None`. `roll_edge` treats None as FATAL after
    // it has already rolled every seat, so one missed read turned a finished
    // roll into "came up but would not report a build".
    //
    // When that fired on the gate the failure tail carried no timeout, no
    // connection error and no -NOAUTH: the log could not name the cause
    // because the class was discarded before anything could log it. That is
    // the defect demonstrating itself, and it means no run -- including the
    // next one -- can say which transient it hit.
    //
    // So the first fix is to make the failure SAYABLE. Retrying is not done
    // here on purpose: which transient fires was unknown, and choosing a
    // remedy before the evidence exists is how the three prior instances
    // (rc.29, #102, rc.47) each removed one way to fail while leaving the
    // single attempt in place.
    //
    // BUG-0211 is the evidence: `WRONGPASS invalid token` from a proxy
    // restarted just after its control plane, before its first snapshot gave
    // it the admin digest. The remedy is at the source, not a retry here: such
    // a proxy answers LOADING, which `proxy_up` reads as not up, so the roll
    // waits for the snapshot before it asks.
    match call_seq_on(
        &proxy_dial(inv, i),
        &tls,
        &seq,
        Duration::from_millis(1500),
        inv.client_tls,
    ) {
        Ok(v) => field_from_reply(&v, field),
        Err(e) => Err(match &tok {
            Err(why) => format!(
                "could not read PROXYSTATS: {e} -- and no admin token could be \
                 presented, because {why}"
            ),
            Ok(_) => format!("could not read PROXYSTATS: {e}"),
        }),
    }
}

// ---------- process runner (local; pidfiles for stop/status) ----------

// flintctl is a short-lived CLI: spawned fleet processes deliberately
// OUTLIVE it (pidfiles are the handle; `stop` reaps by pid). There is no
// parent left to wait() — macOS/launchd reparents them — so the zombie
// lint does not apply to this design.
#[allow(clippy::zombie_processes)]
/// Which MACHINE a fleet seat's process lives on.
///
/// v1 ran every process on the machine flintctl itself runs on, and the
/// primitives quietly assume it: `wait_port_free` proves a port is free by
/// BINDING it, `pids_matching` reads `ps`, a pidfile is a path on one disk.
/// Each is a statement about a single host, and each is silently wrong when
/// aimed at a seat somewhere else — `kill_pidfile` in particular would read a
/// local pidfile, find nothing, and report success.
///
/// So a remote seat does not get a reimplementation of those checks over ssh;
/// it gets the SAME code, executed on the host it is about, by invoking that
/// host's own `flintctl host-*`. One implementation of each invariant, two
/// transports. Reimplementing them as shell one-liners is exactly how rc.15
/// shipped a port check that could never pass on Linux.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Runner {
    Local,
    Ssh {
        target: String,
        key: Option<String>,
        sudo: bool,
    },
}

/// Single-quote for `sh -c`: wrap in quotes, and close/escape/reopen for any
/// embedded quote. Fleet arguments carry statedir paths and tokens; one
/// unquoted space would silently truncate an argument list.
fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

impl Runner {
    /// The argv that runs `argv` on this runner's host.
    fn wrap(&self, argv: &[String]) -> Vec<String> {
        match self {
            Runner::Local => argv.to_vec(),
            Runner::Ssh { target, key, sudo } => {
                let mut out: Vec<String> = vec!["ssh".into(), "-o".into(), "BatchMode=yes".into()];
                out.extend([
                    "-o".to_string(),
                    "StrictHostKeyChecking=accept-new".to_string(),
                    "-o".to_string(),
                    "ConnectTimeout=10".to_string(),
                ]);
                if let Some(k) = key {
                    out.extend(["-i".to_string(), k.clone()]);
                }
                out.push(target.clone());
                let remote = argv
                    .iter()
                    .map(|a| sh_quote(a))
                    .collect::<Vec<_>>()
                    .join(" ");
                out.push(if *sudo {
                    format!("sudo -n {remote}")
                } else {
                    remote
                });
                out
            }
        }
    }

    fn output(&self, argv: &[String]) -> std::io::Result<std::process::Output> {
        let full = self.wrap(argv);
        Command::new(&full[0]).args(&full[1..]).output()
    }

    /// Copy a local file to `dst` on this runner's host.
    ///
    /// Staged through /tmp then `install`ed, because the destinations are
    /// root-owned (`/var/lib/flint/certs`, `/opt/flint/bin`) and scp runs as
    /// the login user.
    fn send_file(&self, src: &str, dst: &str, mode: &str) -> Result<(), String> {
        match self {
            Runner::Local => {
                if src == dst {
                    return Ok(());
                }
                if let Some(parent) = std::path::Path::new(dst).parent() {
                    std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {dst}: {e}"))?;
                }
                std::fs::copy(src, dst)
                    .map(|_| ())
                    .map_err(|e| format!("copy {src} -> {dst}: {e}"))
            }
            Runner::Ssh { target, key, .. } => {
                let base = std::path::Path::new(dst)
                    .file_name()
                    .map(|f| f.to_string_lossy().to_string())
                    .unwrap_or_else(|| "flint-push".into());
                let stage = format!("/tmp/flintctl-push-{base}");
                let mut scp: Vec<String> = vec!["scp".into(), "-o".into(), "BatchMode=yes".into()];
                scp.extend([
                    "-o".to_string(),
                    "StrictHostKeyChecking=accept-new".to_string(),
                ]);
                if let Some(k) = key {
                    scp.extend(["-i".to_string(), k.clone()]);
                }
                scp.push(src.to_string());
                scp.push(format!("{target}:{stage}"));
                let out = Command::new(&scp[0])
                    .args(&scp[1..])
                    .output()
                    .map_err(|e| format!("scp {src}: {e}"))?;
                if !out.status.success() {
                    return Err(format!(
                        "scp {src} -> {target}: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    ));
                }
                let install = vec![
                    "install".to_string(),
                    "-D".to_string(),
                    "-m".to_string(),
                    mode.to_string(),
                    stage.clone(),
                    dst.to_string(),
                ];
                let out = self
                    .output(&install)
                    .map_err(|e| format!("install {dst}: {e}"))?;
                if !out.status.success() {
                    return Err(format!(
                        "install {dst} on {target}: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    ));
                }
                let _ = self.output(&["rm".to_string(), "-f".to_string(), stage]);
                Ok(())
            }
        }
    }

    fn label(&self) -> String {
        match self {
            Runner::Local => "local".into(),
            Runner::Ssh { target, .. } => target.clone(),
        }
    }

    fn is_remote(&self) -> bool {
        matches!(self, Runner::Ssh { .. })
    }
}

/// True when `host` names an address THIS machine holds.
///
/// Binding it is the proof — the same discipline `wait_port_free` rests on.
/// Binding port 0 on an address you own succeeds; on another machine's
/// address it fails with EADDRNOTAVAIL. That beats parsing `ifconfig`, and it
/// needs no dependency.
fn is_local_host(host: &str) -> bool {
    use std::net::{IpAddr, TcpListener, ToSocketAddrs};
    use std::sync::{Mutex, OnceLock};
    if host.is_empty() || host == "0.0.0.0" || host == "::" || host == "localhost" {
        return true;
    }
    static MEMO: OnceLock<Mutex<std::collections::HashMap<String, bool>>> = OnceLock::new();
    let memo = MEMO.get_or_init(|| Mutex::new(std::collections::HashMap::new()));
    if let Ok(m) = memo.lock()
        && let Some(hit) = m.get(host)
    {
        return *hit;
    }
    let ips: Vec<IpAddr> = match host.parse::<IpAddr>() {
        Ok(ip) => vec![ip],
        // A DNS name has to be resolved before it can be judged.
        Err(_) => (host, 0u16)
            .to_socket_addrs()
            .map(|it| it.map(|s| s.ip()).collect())
            .unwrap_or_default(),
    };
    let local = ips.iter().any(|ip| TcpListener::bind((*ip, 0)).is_ok());
    if let Ok(mut m) = memo.lock() {
        m.insert(host.to_string(), local);
    }
    local
}

/// The host part of `host:port` (IPv6 literals keep their brackets).
fn host_of(addr: &str) -> &str {
    match addr.rsplit_once(':') {
        Some((h, _)) => h,
        None => addr,
    }
}

fn runner_for_host(inv: &Inventory, host: &str) -> Runner {
    if is_local_host(host) {
        return Runner::Local;
    }
    let user = inv.ssh_user.as_deref().unwrap_or_else(|| {
        die(&format!(
            "inventory places a seat on {host}, which is not this machine, but declares no \
             `ssh-user` — flintctl cannot start or stop a process it has no way to reach"
        ))
    });
    Runner::Ssh {
        target: format!("{user}@{host}"),
        key: inv.ssh_key.clone(),
        sudo: inv.ssh_sudo,
    }
}

/// The runner for the machine serving `addr`.
fn runner_for(inv: &Inventory, addr: &str) -> Runner {
    runner_for_host(inv, host_of(addr))
}

/// Proxies bind a wildcard, so their address does not name their machine —
/// `proxy-host` does, positionally.
/// Command family -> the co-processor binary that serves it (ADR-0010). A
/// table, not a convention, because the mapping is a deployment fact the
/// inventory must be able to REFUSE at parse time: an unknown family would
/// otherwise spawn nothing and leave the proxy routing `VEC.*` into a hole.
const COPROC_FAMILIES: &[(&str, &str)] = &[("VEC.", "flint-vec")];

fn coproc_bin(family: &str) -> Option<&'static str> {
    let f = family.to_ascii_uppercase();
    COPROC_FAMILIES
        .iter()
        .find(|(name, _)| *name == f)
        .map(|(_, bin)| *bin)
}

fn coproc_runner(inv: &Inventory, i: usize) -> Runner {
    runner_for(inv, &inv.coprocs[i].1)
}

/// Seat name (pidfile/log stem): family without its dot, plus the port —
/// `vec-7600`. Two co-processors of DIFFERENT families can share a host, so
/// the family has to be in the name.
fn coproc_seat(family: &str, addr: &str) -> String {
    format!(
        "{}-{}",
        family.trim_end_matches('.').to_ascii_lowercase(),
        port_of(addr)
    )
}

/// The family of co-processor `i`. Exists so callers never destructure
/// `inv.coprocs[i]` themselves — the same rule `cp` and `proxies` already
/// follow, and what `bind_dial_sites_drill` enforces once a field is listed.
fn coproc_family(inv: &Inventory, i: usize) -> &str {
    &inv.coprocs[i].0
}

/// The seat name for co-processor `i`. One spelling, here.
fn coproc_seat_name(inv: &Inventory, i: usize) -> String {
    let (family, addr) = &inv.coprocs[i];
    coproc_seat(family, addr)
}

/// Co-processor `i`'s own directory, its `--vec-dir`. Also how a running one is
/// found: `pids_in_ps` matches an exact argv token, and this is the token that
/// names the seat. Its bare seat name is not one: `start` probed with it, read
/// every live co-processor as dead, and died beside it (BUG-0227).
fn coproc_vec_dir(inv: &Inventory, i: usize) -> String {
    format!("{}/{}", inv.statedir, coproc_seat_name(inv, i))
}

/// A co-processor seat's flags. It presents the SERVER-ONLY `coproc` leaf
/// (ADR-0010 D2): serverAuth without clientAuth, so a compromised
/// co-processor cannot turn around and dial the mesh as a member. That is
/// also why it does not get the `int` pair every other seat uses.
///
/// `--index-mem-bytes` is always passed. The binary's own default is 0 =
/// unlimited, which is right for a laptop and wrong for a fleet: the index
/// is RAM-resident (ADR-0017 v0), so an uncapped one grows until the host
/// OOMs and takes the seat's PROXYCHAN writes with it.
///
/// `--vec-dir` is the seat's own directory under the statedir, as a node's
/// data dir is: a quantized set keeps its full vectors there rather than in
/// RAM (ADR-0049 D2). A binary from before that flag ignores it, as it ignores
/// any flag it does not know, so a rollback keeps working.
fn coproc_args(inv: &Inventory, i: usize) -> Vec<String> {
    let (_, addr) = &inv.coprocs[i];
    let d = &inv.statedir;
    let bind_host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or("127.0.0.1");
    let mut args = vec![
        "--port".to_string(),
        port_of(addr).to_string(),
        "--bind".to_string(),
        bind_host.to_string(),
        "--index-mem-bytes".to_string(),
        inv.coproc_index_bytes
            .unwrap_or(DEFAULT_COPROC_INDEX_BYTES)
            .to_string(),
        "--vec-dir".to_string(),
        coproc_vec_dir(inv, i),
    ];
    if let Some(total) = inv.coproc_index_total_bytes {
        args.extend(["--index-mem-total-bytes".to_string(), total.to_string()]);
    }
    args.push(
        if inv.vec_filters {
            "--vec-filters"
        } else {
            "--no-vec-filters"
        }
        .to_string(),
    );
    if inv.coproc_ft {
        args.push("--ft".to_string());
    }
    if inv.tls {
        args.extend([
            "--internal-ca".to_string(),
            format!("{d}/certs/ca.crt"),
            "--internal-cert".to_string(),
            format!("{d}/certs/coproc.crt"),
            "--internal-key".to_string(),
            format!("{d}/certs/coproc.key"),
        ]);
    }
    // The co-processor dials the edge back (PROXYCHAN), so it is one more
    // consumer `edge_trust_path` exists for (BUG-0226).
    if inv.client_tls {
        args.extend([
            "--client-tls".to_string(),
            "--edge-ca".to_string(),
            edge_trust_path(inv),
        ]);
    }
    args
}

/// The `--families` mapping every proxy gets: `VEC.=addr1,addr2;OTHER.=addr3`.
/// Built from the inventory so the proxy's routing table and the seats that
/// were actually spawned cannot disagree.
fn families_arg(inv: &Inventory) -> Option<String> {
    if inv.coprocs.is_empty() {
        return None;
    }
    let mut by_family: Vec<(String, Vec<String>)> = Vec::new();
    // Each `VEC.` seat serves `FT.` too (ADR-0060), in the same order, so a
    // namespace's FT.* and VEC.* reach one seat. Whether `coproc-ft` is on or
    // off: it decides only whether a seat makes an index (`--ft`). An index
    // made while it was on is still searched, written and dropped after it is
    // turned off, and its prefixes, which every data seat guards, are never
    // left with no route to the co-processor that writes them. A seat of a
    // release before `FT.*` answers it as an unknown command, as before.
    let ft = inv
        .coprocs
        .iter()
        .filter(|(f, _)| f == "VEC.")
        .map(|(_, a)| ("FT.".to_string(), a.clone()));
    for (family, addr) in inv.coprocs.iter().cloned().chain(ft) {
        match by_family.iter_mut().find(|(f, _)| *f == family) {
            Some((_, addrs)) => addrs.push(addr),
            None => by_family.push((family, vec![addr])),
        }
    }
    Some(
        by_family
            .into_iter()
            .map(|(f, addrs)| format!("{f}={}", addrs.join(",")))
            .collect::<Vec<_>>()
            .join(";"),
    )
}

fn proxy_runner(inv: &Inventory, i: usize) -> Runner {
    match inv.proxy_hosts.get(i) {
        Some(h) => runner_for_host(inv, h),
        None => runner_for(inv, &inv.proxies[i]),
    }
}

/// Which machine runs `cp[i]`.
///
/// BUG-0139. `cp-host` was added by BUG-0138 meaning *which host runs this
/// seat*, and placement went on deriving the host from the `cp` line — which
/// for the wildcard that made `cp-host` necessary always resolves LOCAL. So
/// `cp 0.0.0.0:7500` plus `cp-host 10.0.0.9` spawned the CP on the
/// orchestrator while telling every seat to dial 10.0.0.9: a key whose stated
/// meaning the code did not honour. `proxy_runner` is the shape this should
/// have had from the start.
fn cp_runner(inv: &Inventory, i: usize) -> Runner {
    match inv.cp_hosts.get(i) {
        Some(h) => runner_for_host(inv, h),
        None => runner_for(inv, &inv.cp[i]),
    }
}

/// The controller serves nothing, so it has no address to derive from.
fn controller_runner(inv: &Inventory) -> Runner {
    match &inv.controller_host {
        Some(h) => runner_for_host(inv, h),
        None => Runner::Local,
    }
}

fn backup_runner(inv: &Inventory) -> Runner {
    match &inv.backup_host {
        Some(h) => runner_for_host(inv, h),
        None => Runner::Local,
    }
}

fn agent_runner(inv: &Inventory) -> Runner {
    match &inv.agent {
        Some(a) => runner_for(inv, a),
        None => Runner::Local,
    }
}

/// Every distinct machine this inventory places a seat on.
fn all_runners(inv: &Inventory) -> Vec<Runner> {
    let mut out = vec![Runner::Local];
    let mut push = |r: Runner| {
        if !out.contains(&r) {
            out.push(r);
        }
    };
    // EVERY CP seat, not just the first. all_runners drives push-bins, cert
    // distribution and the orphan sweep, so a host carrying ONLY seat 2 or 3
    // was invisible to all of them: the production rehearsal distributed
    // binaries and certs to two of three remotes, then panicked spawning
    // seat 2 on a host with neither. The seat started (the spawn is by
    // inventory), which is precisely why the omission was silent until the
    // remote flintctl printed its usage banner.
    for i in 0..inv.cp.len() {
        push(cp_runner(inv, i));
    }
    for pair in &inv.pairs {
        for node in pair {
            push(runner_for(inv, node));
        }
    }
    for i in 0..inv.proxies.len() {
        push(proxy_runner(inv, i));
    }
    if inv.controller {
        push(controller_runner(inv));
    }
    if inv.agent.is_some() {
        push(agent_runner(inv));
    }
    if inv.backup_to.is_some() {
        push(backup_runner(inv));
    }
    // A co-processor commonly gets its OWN host (ADR-0010 D5 keeps its CPU
    // off the proxy's), so omitting it here would hide that host from
    // push-bins, cert distribution and the orphan sweep — the same silent
    // omission the CP loop above documents, one role later.
    for i in 0..inv.coprocs.len() {
        push(coproc_runner(inv, i));
    }
    out
}

/// BUG-0138. A wildcard is the right thing to BIND and names no machine to
/// dial, so shipping one to another host points that seat at its OWN loopback
/// — where the control plane is simply absent, which is indistinguishable
/// from one that is down and says nothing at all. `proxy_dial` learned this
/// on the `proxy` line (BUG-0110) and it cost the first 7-host run.
///
/// Only remote spawns are checked, and that is not a shortcut: a wildcard `cp`
/// resolves `is_local_host` true, so the CP runs on the orchestrator and a
/// LOCAL seat dialling its own loopback reaches it correctly. The wildcard is
/// wrong exactly when it leaves the box, which is this call.
/// A host that names no machine: what a seat BINDS to serve every interface.
/// Extracted so the spawn refusal and the status display cannot drift apart
/// about what counts as one (BUG-0139).
fn is_wildcard_host(h: &str) -> bool {
    h == "0.0.0.0" || h == "::" || h == "[::]" || h.is_empty()
}

/// The offending `(flag, seat)` if `args` would tell a seat to reach the
/// control plane at an address that names no machine. Split out from the
/// refusal so it can be tested without exiting the process.
fn wildcard_cp_target(args: &[String]) -> Option<(String, String)> {
    for w in args.windows(2) {
        if !matches!(
            w[0].as_str(),
            "--journal" | "--lease-cp" | "--control-plane" | "--commit-cp"
        ) {
            continue;
        }
        // `--journal` is overloaded: the agent's is a FILE path. It has no
        // colon, so host_of yields the path itself and never matches here.
        for seat in w[1].split(',') {
            if is_wildcard_host(host_of(seat)) {
                return Some((w[0].clone(), seat.to_string()));
            }
        }
    }
    None
}

fn refuse_wildcard_cp_target(name: &str, r: &Runner, args: &[String]) {
    if let Some((flag, seat)) = wildcard_cp_target(args) {
        die(&format!(
            "refusing to spawn {name} on {}: `{flag} {seat}` is a BIND address.\n  \
             It names no machine, so that seat would dial its own loopback for a\n  \
             control plane that runs on the orchestrator instead. Declare\n  \
             `cp-host <addr>` in the inventory, positional with the `cp` lines, so\n  \
             remote seats are told where the control plane actually is.",
            r.label()
        ));
    }
}

/// The line that says a seat started, as one string so the format is testable.
///
/// THE BUILD GOES AFTER THE CLOSING PAREN, deliberately. `supervise.sh` reads
/// the pid out of this line with `${_line##*(pid }` and then `%%)*`, so
/// anything added INSIDE the parentheses is swept into the pid and stripped to
/// a run of digits taken from the VERSION -- a pid that does not exist,
/// reported as one that does, in the journal an operator reads after a seat
/// was restarted. The suffix keeps `(pid N)` exactly where that expansion
/// expects it, and `the_supervisor_can_still_read_the_pid` holds the contract
/// from this side with the broken ordering as its control.
///
/// The SEAT NAME is the line's second word, and ops `supervise.sh` reads that
/// too: it counts restarts per seat and pages on a restart loop (ops
/// OPS-0406). Keep `started` and the name first.
fn started_line(name: &str, pid: u32, build: Option<String>) -> String {
    format!(
        "  started {name} (pid {pid}) build {}",
        build.as_deref().unwrap_or("unknown")
    )
}

/// What build a staged binary reports, for the line that says a seat started
/// (OPS-0259 candidate 3).
///
/// A seat is spawned from the inventory's bins dir, and during a roll that dir
/// can hold a version the rest of the fleet is not running -- so a seat that
/// died at the wrong moment comes back one version ahead of its peers. The
/// roll now declares its window and the supervisor stands aside for it, but
/// that only stops the supervisor CREATING the state. If anything else
/// produces it, "one seat is a version ahead" left no trace at all, and that
/// is its own defect.
///
/// `None` means the binary would not say, which is reported as `unknown`
/// rather than omitted: silence is the thing this exists to remove, and a
/// binary too old to answer is itself worth seeing in the journal.
fn spawned_build(bins: &str, bin: &str) -> Option<String> {
    std::process::Command::new(format!("{bins}/{bin}"))
        .arg("--build-version")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
}

fn spawn_env(
    inv: &Inventory,
    r: &Runner,
    name: &str,
    bin: &str,
    args: &[String],
    envs: &[(String, String)],
) {
    if let Runner::Ssh { .. } = r {
        refuse_wildcard_cp_target(name, r, args);
        let mut argv = vec![
            format!("{}/flintctl", inv.bins),
            "host-spawn".into(),
            inv.statedir.clone(),
            inv.bins.clone(),
            name.to_string(),
            bin.to_string(),
        ];
        for (k, v) in envs {
            argv.push("--env".into());
            argv.push(format!("{k}={v}"));
        }
        argv.push("--".into());
        argv.extend(args.iter().cloned());
        let out = r
            .output(&argv)
            .unwrap_or_else(|e| panic!("spawn {name} on {}: {e}", r.label()));
        let text = String::from_utf8_lossy(&out.stdout);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "spawn {name} on {}: {}",
            r.label(),
            err.trim()
        );
        eprintln!("  started {name} on {} ({})", r.label(), text.trim());
        // What the host said on its way to succeeding. This was printed there
        // and dropped here, so a seat lock taken UNLOCKED (BUG-0144) and a seat
        // left to die with a login session (BUG-0161) both reached nobody.
        for line in err.lines().filter(|l| !l.trim().is_empty()) {
            eprintln!("    [{}] {}", r.label(), line.trim());
        }
        return;
    }
    local_spawn_env(&inv.statedir, &inv.bins, name, bin, args, envs);
}

/// A seat's log, opened for APPEND, with one generation of rotation.
///
/// It used to be `File::create`, which truncates. Every respawn therefore
/// erased the previous run's output, and a seat that starts, runs briefly
/// and dies destroys its own evidence on the way back up — the more it
/// crash-loops, the less there is to read. That is what docs/bugs/0005-oneshot-kills-its-own-seat.md ran into: a
/// replica exiting silently ~90s after a clean start, investigated against
/// a log that only ever held the newest attempt, which looked like a
/// perfectly healthy boot every time.
///
/// Appending is bounded by one rotation rather than left to grow forever;
/// 64 MiB is far above what a seat writes in normal operation (the
/// playground's busiest node reached ~1 MB in two weeks) and small enough
/// that a crash loop cannot fill a disk. Keeping ONE generation is the
/// trade: enough to hold the run before the one that broke, not so much
/// that the guard stops being a guard.
fn open_seat_log(statedir: &str, name: &str) -> std::fs::File {
    let path = format!("{statedir}/logs/{name}.log");
    const MAX_BYTES: u64 = 64 * 1024 * 1024;
    if std::fs::metadata(&path)
        .map(|m| m.len() > MAX_BYTES)
        .unwrap_or(false)
    {
        let _ = std::fs::rename(&path, format!("{path}.1"));
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .expect("log file")
}

/// How long to wait for another actor to be finished with a seat before
/// refusing to touch it.
///
/// Above every legitimate holder: `local_stop_seat` is the longest, and its own
/// worst case is a 10s kill loop followed by a 15s port wait. A wait past this
/// is not a slow stop, it is a stuck one.
const SEAT_LOCK_BUDGET: Duration = Duration::from_secs(60);

/// One seat's exclusive lock, held for exactly as long as this value lives.
///
/// `flock(2)`, through `File::try_lock`, so the lock belongs to the open file
/// description and the KERNEL releases it when the process exits. That is the
/// property a pid-in-a-file lock does not have, and it is the one that matters:
/// a flintctl killed mid-repair must not wedge the seat it was repairing. The
/// text written into the file is DIAGNOSTIC ONLY -- it says who to go and look
/// at when a wait times out, and nothing reads it to decide whether the lock is
/// held.
///
/// Scope is one seat rather than the whole statedir, because the race it closes
/// is two actors repairing the SAME seat (OPS-0250); a statedir-wide lock would
/// serialise a bootstrap whose seats do not contend at all.
struct SeatLock {
    /// Never read. Dropping it closes the fd, and closing the fd is what
    /// releases the lock -- so this must be BOUND at the call site (`let _lock`)
    /// and not discarded (`let _`), which would unlock immediately.
    _file: std::fs::File,
}

/// Take `name`'s lock, waiting up to `budget` for whoever holds it.
///
/// `Ok(None)` means UNLOCKED AND PROCEEDING, and it is deliberate for the cases
/// where the lock cannot exist at all -- no directory, a filesystem without
/// flock. This is a second line of defence on the path every roll walks, and
/// failing an upgrade because a lock file could not be created would be a worse
/// outcome than the race it prevents. A holder that will not let go inside
/// `budget` is a different thing entirely: that is another actor actively
/// working this seat, which is exactly what must not be spawned into, so that
/// returns Err.
fn lock_seat(statedir: &str, name: &str, budget: Duration) -> Result<Option<SeatLock>, String> {
    let dir = format!("{statedir}/locks");
    // Created here rather than added to the lists that build a statedir
    // skeleton: this is the only code that opens anything in it, so a fourth
    // entry in those lists would be one more thing to keep in agreement for no
    // gain. Deliberately NOT under pids/ -- `local_stop_all` walks every entry
    // of that directory and reads each filename as a seat name.
    let _ = std::fs::create_dir_all(&dir);
    let path = format!("{dir}/{name}.lock");
    let file = match std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)
    {
        Ok(f) => f,
        Err(e) => {
            eprintln!("  [{name}] seat lock unavailable ({path}: {e}) -- PROCEEDING UNLOCKED");
            return Ok(None);
        }
    };
    let deadline = Instant::now() + budget;
    loop {
        match file.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) => {
                if Instant::now() >= deadline {
                    let held = std::fs::read_to_string(&path).unwrap_or_default();
                    let held = held.trim().to_string();
                    return Err(format!(
                        "{name}: another flintctl has held this seat's lock for {}s{} -- \
                         refusing to act on a seat someone else is repairing, because two \
                         actors on one seat is what leaves a dead pid in the pidfile of a \
                         live process (OPS-0250)",
                        budget.as_secs(),
                        if held.is_empty() {
                            String::new()
                        } else {
                            format!(" ({held})")
                        }
                    ));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(std::fs::TryLockError::Error(e)) => {
                eprintln!("  [{name}] seat lock unusable ({path}: {e}) -- PROCEEDING UNLOCKED");
                return Ok(None);
            }
        }
    }
    let mut f = &file;
    let _ = f.set_len(0);
    let _ = write!(
        f,
        "flintctl pid {} since {}ms",
        std::process::id(),
        now_ms()
    );
    let _ = f.flush();
    Ok(Some(SeatLock { _file: file }))
}

/// The argv a spawn of this seat WOULD run under.
///
/// `{bins}/{bin}` plus `args` IS the seat's identity -- it is precisely the
/// command line a previous spawn of this same seat is running under. That is
/// what makes the duplicate check below possible without an ident from the
/// caller, which BUG-0144 measured as fourteen call sites, and which
/// `host-spawn` is never given in the first place.
///
/// Tokenised through the same whitespace split `pid_argv` applies, so the two
/// are comparable at all: `ps` reports a space-JOINED line and we cannot
/// un-join it, so both sides are put in that shape rather than pretending they
/// already match. An argument containing a space would split here and there
/// alike; no fleet seat has one, and the only error it could cause is a false
/// MATCH between two different argument vectors for the SAME seat name.
fn spawn_argv(bins: &str, bin: &str, args: &[String]) -> Vec<String> {
    format!("{bins}/{bin} {}", args.join(" "))
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

/// The argv of `pid`: `None` when there is no such process, when it is a zombie,
/// or when the machine could not be asked.
///
/// `/proc/<pid>/cmdline` FIRST, and that is not a micro-optimisation. It is the
/// whole argv, NUL-separated, with no column width for anything to be truncated
/// to. `ps -o args=` is a FORMATTED column, and a truncated one would leave the
/// comparison below unable to match anything -- a check that cannot fail, which
/// is the worst of the outcomes available here. So procfs is the path the fleet
/// takes, every seat of it running Linux, and `ps` is the fallback for a host
/// without procfs, which today means this laptop. `spawn_duplicate_drill.sh`
/// spawns a seat with a >300 character argv precisely so that a truncating
/// reader fails the drill instead of silently passing every gate.
fn pid_argv(pid: u32) -> Option<Vec<String>> {
    let raw = match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).replace('\0', " "),
        Err(_) => {
            let out = Command::new("ps")
                .args(["-p", &pid.to_string(), "-o", "args="])
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            String::from_utf8_lossy(&out.stdout).into_owned()
        }
    };
    let argv: Vec<String> = raw.split_whitespace().map(str::to_string).collect();
    (!argv.is_empty()).then_some(argv)
}

/// The live process `{statedir}/pids/{name}.pid` names, when it is one of OURS.
///
/// "Ours" is `argv[0] == {bins}/{bin}`: the same binary, out of the same install,
/// recorded under this seat's pidfile. That is the identity, and the two things
/// it is deliberately not are both mistakes this guard could have made:
///
/// - **Not the pid alone.** A pidfile outlives what it names and the kernel
///   recycles the number, which is why `pids_matching` insists on an exact ident
///   token rather than trusting a pid. A liveness-only guard would refuse a
///   legitimate start every time a recycled pid happened to be alive.
/// - **Not the WHOLE argv either**, which is where the first version of this went
///   wrong. Requiring the arguments to match too would have allowed exactly the
///   collision OPS-0250 recorded: on 2026-09-14 the two actors repairing
///   `node-7002` composed DIFFERENT argv for it -- `--journal 0.0.0.0:7500`
///   against `--journal 172.31.64.94:7500` -- because they read two inventories
///   that disagree (BUG-0138). A check keyed on the whole argv would have called
///   that a different seat and waved it through.
///
/// Nothing legitimate reaches this function with a live process in the pidfile,
/// whatever its arguments: `roll-node` and `upgrade` stop the seat first, `start`
/// leaves a live one alone, and `launch` skips a seat that is already up. So the
/// arguments are diagnosis, not permission -- the caller reports both lists,
/// because their DIFFERENCE is what names the cause.
fn live_seat_process(statedir: &str, name: &str, argv0: &str) -> Option<(u32, Vec<String>)> {
    let pid: u32 = std::fs::read_to_string(format!("{statedir}/pids/{name}.pid"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let running = pid_argv(pid)?;
    (running.first().map(String::as_str) == Some(argv0)).then_some((pid, running))
}

/// Start one seat on THIS machine, recording its pid.
fn local_spawn_env(
    statedir: &str,
    bins: &str,
    name: &str,
    bin: &str,
    args: &[String],
    envs: &[(String, String)],
) {
    // TAKEN BEFORE THE CHECK AND HELD PAST THE PIDFILE WRITE, and that ordering
    // is the fix rather than a detail of it. Checking and then writing without a
    // lock IS the race: OPS-0250 saw the box's own supervise timer and a remote
    // agent repair one seat 1.4s apart, and each would have passed a check the
    // other had not yet invalidated.
    let _lock = match lock_seat(statedir, name, SEAT_LOCK_BUDGET) {
        Ok(lock) => lock,
        Err(why) => die(&why),
    };
    let want = spawn_argv(bins, bin, args);
    let argv0 = format!("{bins}/{bin}");
    if let Some((pid, running)) = live_seat_process(statedir, name, &argv0) {
        let differ = if running == want {
            String::new()
        } else {
            "The two ARGUMENT LISTS DIFFER, which is what two inventories that \
             disagree about one fleet look like -- that is the 2026-09-14 collision, \
             and BUG-0138 is why it happened. Do not assume either list is the right \
             one.\n  "
                .to_string()
        };
        die(&format!(
            "refusing to start {name}: pid {pid} is ALREADY running it.\n  \
             running: {}\n  \
             wanted:  {}\n  \
             {differ}Every caller of this primitive is contracted to have stopped the \
             seat first -- `roll-node` and `upgrade` stop it, `start` leaves a live one \
             alone -- so a live copy here means two actors are repairing one seat. \
             Starting a second would record ITS pid and then lose the port race, after \
             which every stop through this pidfile aims at a corpse while the real seat \
             keeps serving (BUG-0144).",
            running.join(" "),
            want.join(" ")
        ));
    }
    let mut log = open_seat_log(statedir, name);
    // A banner, because appending only helps if runs can be told apart.
    let _ = writeln!(
        log,
        "=== flintctl start {name} at_ms={} bin={bin} args={} ===",
        now_ms(),
        args.join(" ")
    );
    let _ = log.flush();
    // stdout as well as stderr, into the same file and in order. It used to
    // go to /dev/null, so anything a seat reported there was gone before
    // anyone could read it.
    let log_out = log.try_clone().expect("clone seat log handle");
    let mut cmd = Command::new(format!("{bins}/{bin}"));
    cmd.args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    // Deliberately never waited on: these are the fleet's long-lived daemons,
    // and flintctl exits while they keep serving. Their lifecycle is the
    // pidfile plus `stop_seat`, not this process's exit status.
    #[allow(clippy::zombie_processes)]
    let child = cmd
        .stdout(log_out)
        .stderr(log)
        .spawn()
        .unwrap_or_else(|e| panic!("spawn {bin} ({name}): {e}"));
    std::fs::write(
        format!("{statedir}/pids/{name}.pid"),
        child.id().to_string(),
    )
    .expect("pidfile");
    eprintln!(
        "{}",
        started_line(name, child.id(), spawned_build(bins, bin))
    );
}

fn spawn(inv: &Inventory, r: &Runner, name: &str, bin: &str, args: &[String]) {
    spawn_env(inv, r, name, bin, args, &[]);
}

/// Spawn a NODE seat. EVERY `flint-server` in the fleet goes through here.
///
/// `node-env` is the fleet's declared engine tuning, and it was reaching
/// exactly one of the four places a node is started: bootstrap. The other
/// three are `add-replica`, `swap-node` and `roll-node` -- and `roll-node` is
/// the path `upgrade` walks, so the tuning would have applied when the
/// operator set it and then silently vanished on the next version bump. That
/// is worse than not shipping the knob: the fleet slows down days later with
/// no config change to blame, and the one thing that did change (the build)
/// is the wrong suspect.
///
/// So the invariant is structural rather than remembered. Routing, seat name
/// and binary live here too, because all four sites derived them from the
/// address in the same way and a fifth caller would have had to get four
/// things right instead of calling one function.
///
/// `extra` is applied AFTER the inventory's env, and both transports are
/// last-wins (`Command::env` locally, repeated `--env` through `host-spawn`),
/// so a caller's per-roll variable beats an inventory line. That direction is
/// deliberate: `upgrade` passes FLINT_BUILD_VERSION here and then asserts the
/// seat reports it, so an inventory line that could override it would make
/// that assertion prove nothing.
/// The seat name for the pair node serving `port` — pidfile, log, and the
/// ident every stop and liveness check matches on.
///
/// Spelled by hand in nine places before this, and its data dir in eight
/// more. They agreed. `cp_seat_name` exists because the CP's two spellings
/// did not, and its comment records the cost: a stop that found nothing,
/// reported the process already gone, then failed `wait_port_free` because
/// the real seat was alive and holding the port. `proxy_seat_name` (BUG-0141)
/// applied that lesson to the proxy line; this is the last seat kind without
/// one.
fn node_seat_name(port: u16) -> String {
    format!("node-{port}")
}

/// The data dir for that node. It is the seat name under the statedir, and
/// saying so here is the point: the two were written out separately at every
/// call site, so nothing tied the directory to the seat it belongs to. The
/// CP deliberately differs (`cp` vs `cp-state`); a node's do not.
fn node_data_dir(statedir: &str, port: u16) -> String {
    format!("{statedir}/{}", node_seat_name(port))
}

fn spawn_node(inv: &Inventory, addr: &str, args: &[String], extra: &[(String, String)]) {
    let mut envs = inv.node_env.clone();
    envs.extend(extra.iter().cloned());
    spawn_env(
        inv,
        &runner_for(inv, addr),
        &node_seat_name(port_of(addr)),
        "flint-server",
        args,
        &envs,
    );
}

// wipe_node (the orchestrator-side wrapper) is gone: every rejoin path now
// writes the NEEDS_RESEED marker instead (#187/#190) and lets the server
// choose rewind-or-reseed. `host-wipe-node` and local_wipe_node stay — the
// remote dispatch surface must keep serving an older orchestrator's calls.

/// Remove one seat's data dir. Refuses anything that is not a node dir under
/// the given statedir — this runs as root over ssh, so a malformed name must
/// not be able to name something else.
fn local_wipe_node(statedir: &str, name: &str) -> Result<(), String> {
    if statedir.is_empty() || !name.starts_with("node-") || name.contains('/') {
        return Err(format!("refusing to wipe {statedir:?}/{name:?}"));
    }
    let dir = format!("{statedir}/{name}");
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => Ok(()),
        // Already gone is the desired end state.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("remove {dir}: {e}")),
    }
}

/// The re-seed marker filename, shared by contract with flint-server (its
/// NEEDS_RESEED const): a data dir carrying it is a superseded copy the
/// server must not tail from as-is. Writing the MARKER instead of wiping
/// (#187) is what lets the server choose the cheap continuation — rewind to
/// a local snapshot at or before the promotion fence — and reserve the full
/// re-seed for when no safe snapshot exists.
const NEEDS_RESEED_MARKER: &str = "NEEDS_RESEED";

/// Mark one seat's data dir as needing re-seed-or-rewind before it may tail
/// again. A missing dir is fine — a fresh seat has nothing to mark.
fn mark_reseed_node(inv: &Inventory, r: &Runner, port: u16, why: &str) -> Result<(), String> {
    if r.is_remote() {
        let argv = vec![
            format!("{}/flintctl", inv.bins),
            "host-mark-reseed".into(),
            inv.statedir.clone(),
            node_seat_name(port),
            why.to_string(),
        ];
        let out = r
            .output(&argv)
            .map_err(|e| format!("mark-reseed {} on {}: {e}", node_seat_name(port), r.label()))?;
        if !out.status.success() {
            return Err(format!(
                "mark-reseed {} on {}: {}",
                node_seat_name(port),
                r.label(),
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        return Ok(());
    }
    local_mark_reseed(&inv.statedir, &node_seat_name(port), why)
}

/// Same name discipline as local_wipe_node: this runs as root over ssh, so a
/// malformed name must not be able to write outside the statedir.
fn local_mark_reseed(statedir: &str, name: &str, why: &str) -> Result<(), String> {
    if statedir.is_empty() || !name.starts_with("node-") || name.contains('/') {
        return Err(format!("refusing to mark {statedir:?}/{name:?}"));
    }
    let dir = std::path::Path::new(statedir).join(name);
    if !dir.exists() {
        return Ok(());
    }
    std::fs::write(dir.join(NEEDS_RESEED_MARKER), format!("{why}\n"))
        .map_err(|e| format!("write {}/{NEEDS_RESEED_MARKER}: {e}", dir.display()))
}

fn kill_pidfile(inv: &Inventory, r: &Runner, name: &str) {
    if r.is_remote() {
        let argv = vec![
            format!("{}/flintctl", inv.bins),
            "host-kill-pidfile".into(),
            inv.statedir.clone(),
            name.to_string(),
        ];
        // NOT `let _ =`. This discarded both the Err and the status, so a kill
        // that never reached the host was indistinguishable from one that
        // worked — and every caller goes on to treat the seat as dead
        // (BUG-0102).
        match r.output(&argv) {
            Ok(out) if !out.status.success() => eprintln!(
                "  [{}] host-kill-pidfile {name} exited {} ({}) — the seat may \
                 STILL BE RUNNING",
                r.label(),
                out.status
                    .code()
                    .map_or("by signal".into(), |c| c.to_string()),
                String::from_utf8_lossy(&out.stderr)
                    .trim()
                    .lines()
                    .next_back()
                    .unwrap_or("no stderr")
            ),
            Ok(_) => {}
            Err(e) => eprintln!(
                "  [{}] could not run host-kill-pidfile {name}: {e} — the seat \
                 may STILL BE RUNNING",
                r.label()
            ),
        }
        return;
    }
    local_kill_pidfile(&inv.statedir, name);
}

fn local_kill_pidfile(dir: &str, name: &str) {
    let path = format!("{dir}/pids/{name}.pid");
    if let Ok(pid) = std::fs::read_to_string(&path) {
        let _ = Command::new("kill").args(["-9", pid.trim()]).status();
        let _ = std::fs::remove_file(&path);
    }
}

/// Pids running `bin` with `ident` as an EXACT argument.
///
/// Exact-token, never substring: `<statedir>/node-700` is a prefix of
/// `<statedir>/node-7001`, and killing the wrong seat mid-upgrade would be
/// considerably worse than the bug this exists to fix.
fn pids_matching(bin: &str, ident: &str) -> Vec<u32> {
    let Ok(out) = Command::new("ps").args(["-eo", "pid=,args="]).output() else {
        return Vec::new();
    };
    pids_in_ps(
        &String::from_utf8_lossy(&out.stdout),
        bin,
        ident,
        Some(std::process::id()),
    )
}

/// Is this seat's process running on its host? Same exact-token discipline as
/// `pids_matching`, but usable through a Runner: the ps listing is taken ON
/// the seat's host and parsed here, so there is one parser and two
/// transports — no new host-* verb for an old remote flintctl to lack.
fn seat_alive(r: &Runner, bin: &str, ident: &str) -> bool {
    // ASSUME ALIVE when the host could not be asked -- that is what the `true`
    // is. Every caller reads false as "spawn one", and the comments at those
    // sites say what that costs: "the duplicate gets a lost port race and a
    // clobbered pidfile -- after which every stop aims at a corpse". Leaving a
    // seat alone that may not exist costs a `start` that did nothing.
    seat_probe(r, bin, ident).unwrap_or(true)
}

/// The same probe, THREE-VALUED: `None` means the host could not be asked.
///
/// Split out for `bootstrap`'s post-PING diagnosis, whose entire job is to say
/// WHICH of two causes it saw — "the process is running and something is
/// holding it" against "nothing is running". A boolean forces a third cause to
/// be reported as one of the two, and it picked the more confident one: with a
/// host that does not resolve, it asserted "its PROCESS IS RUNNING" about a
/// machine that does not exist (BUG-0102).
fn seat_probe(r: &Runner, bin: &str, ident: &str) -> Option<bool> {
    if r.is_remote() {
        // A HOST WE COULD NOT ASK IS NOT A HOST WITH NO SEAT, and false is the
        // dangerous answer here. Every caller reads it as "spawn one", and the
        // two comments at those call sites already say what that costs: "the
        // duplicate gets a lost port race and a clobbered pidfile — after
        // which every stop aims at a corpse".
        //
        // `output()` returns Err only when the ssh BINARY cannot be spawned;
        // an ssh that never reached the host returns Ok with a non-zero status
        // and empty stdout, which parsed to "no pids" and therefore to "dead"
        // (BUG-0102, the same shape as BUG-0100 one function over). Neither
        // the Err nor the status was checked.
        //
        // So: on any transport failure, say so and answer TRUE. Leaving a seat
        // alone that may not exist costs a `start` that did nothing; spawning
        // beside one that does costs the pair.
        let unreachable = |why: String| -> Option<bool> {
            eprintln!(
                "  [{}] could not ask whether {ident} is running: {why}",
                r.label()
            );
            None
        };
        let out = match r.output(&["ps".to_string(), "-eo".into(), "pid=,args=".into()]) {
            Ok(o) if !o.status.success() => {
                return unreachable(format!(
                    "exit {} ({})",
                    o.status
                        .code()
                        .map_or("by signal".into(), |c| c.to_string()),
                    String::from_utf8_lossy(&o.stderr)
                        .trim()
                        .lines()
                        .next_back()
                        .unwrap_or("no stderr")
                ));
            }
            Ok(o) => o,
            Err(e) => return unreachable(e.to_string()),
        };
        // No self-pid to exclude: OUR pid numbers a process on the
        // orchestrator, and the listing is another machine's. Passing it
        // would let a remote seat that happens to hold the same number be
        // read as dead, and `start` would spawn a duplicate beside it.
        return Some(
            !pids_in_ps(&String::from_utf8_lossy(&out.stdout), bin, ident, None).is_empty(),
        );
    }
    Some(!pids_matching(bin, ident).is_empty())
}

fn pids_in_ps(ps: &str, bin: &str, ident: &str, exclude: Option<u32>) -> Vec<u32> {
    let mut hits = Vec::new();
    for line in ps.lines() {
        let Some((pid, args)) = line.trim().split_once(char::is_whitespace) else {
            continue;
        };
        let Ok(pid) = pid.trim().parse::<u32>() else {
            continue;
        };
        // NEVER match a flintctl. Over ssh the remote command's own argv is
        //
        //   sudo -n .../flintctl host-stop-seat <statedir> node-7002 \
        //        flint-server /var/lib/flint/node-7002 7002
        //
        // which contains the binary name AND the ident as an exact token, so
        // it satisfies both tests below. Excluding only our own pid is not
        // enough: the `sudo` PARENT matches too, and killing it takes the ssh
        // session down with it — the kill lands, then reports failure with an
        // empty error. Locally this cannot happen, because there the ident is
        // a function argument rather than a command line. A flintctl is never
        // a fleet seat, so skipping them is exact rather than a heuristic.
        if args.contains("flintctl") {
            continue;
        }
        if Some(pid) != exclude && args.contains(bin) && args.split_whitespace().any(|t| t == ident)
        {
            hits.push(pid);
        }
    }
    hits
}

/// Stop one fleet seat and PROVE it stopped before anything replaces it.
///
/// `kill_pidfile` alone is a promise, not a fact. A pidfile records only the
/// most recent start, so a fleet restarted out of band leaves pids that no
/// longer exist — and killing a dead pid succeeds silently at doing nothing.
///
/// That is not hypothetical. On the playground every pidfile for the control
/// plane, both nodes and the proxy was stale, so an upgrade killed nothing,
/// started a SECOND node on a port the original still held, watched the new
/// one fail to bind and exit, and then read the build from the SURVIVOR. It
/// aborted with "reports build 0.0.1" — correct, but for a reason two steps
/// removed from the actual fault. And that abort only happened because
/// `--version-tag` was passed; without it the build check is skipped and the
/// same roll reports success having changed nothing.
///
/// So: kill what the pidfile claims, then kill anything still answering to
/// this seat by argv (the `stop` sweep's logic narrowed to one process), and
/// do not return until nothing matches.
/// Wait until `port` can actually be bound.
///
/// "The process is gone from ps" is a PROXY for the precondition that matters,
/// and not a reliable one: `kill` returns as soon as the signal is queued, not
/// when the target has died and released its listener. Rolling the playground
/// to rc.14 hit exactly that window — the replacement control plane bound
/// microseconds too early, died with `AddrInUse`, and left the fleet with NO
/// control plane. The roll reported the truth ("did not answer after the
/// binary swap") but the damage was done by then.
///
/// So assert the real precondition. Binding both the wildcard and loopback
/// forms covers seats that bind either.
fn wait_port_free(port: u16, budget: Duration) -> Result<(), String> {
    use std::net::TcpListener;
    let deadline = Instant::now() + budget;
    loop {
        // ONE AT A TIME, each dropped before the next. Holding the wildcard
        // while probing loopback makes the prober its own conflict: on Linux
        // 0.0.0.0:P and 127.0.0.1:P overlap, so the second bind fails with
        // AddrInUse and the check can NEVER pass. macOS permits the overlap,
        // which is why every local drill went green and the first Linux roll
        // aborted its canary — the same wrong-platform trap as benchmarking
        // an LSM on a laptop.
        let free = [("0.0.0.0", port), ("127.0.0.1", port)]
            .iter()
            .all(|addr| TcpListener::bind(*addr).is_ok());
        if free {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!(
                "port {port} still bound after the process was gone — refusing to start a \
                 replacement that would die with AddrInUse and leave nothing serving"
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn stop_seat(
    inv: &Inventory,
    r: &Runner,
    name: &str,
    bin: &str,
    ident: &str,
    port: Option<u16>,
) -> Result<(), String> {
    if r.is_remote() {
        // The whole point of stop_seat is proving a fact about one machine.
        // Ask that machine.
        let mut argv = vec![
            format!("{}/flintctl", inv.bins),
            "host-stop-seat".into(),
            inv.statedir.clone(),
            name.to_string(),
            bin.to_string(),
            ident.to_string(),
        ];
        if let Some(p) = port {
            argv.push(p.to_string());
        }
        let out = r
            .output(&argv)
            .map_err(|e| format!("stop {name} on {}: {e}", r.label()))?;
        if out.status.success() {
            return Ok(());
        }
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(format!(
            "{name} on {}: {}",
            r.label(),
            if err.is_empty() {
                // ssh exits 255 when the connection itself failed, and says
                // nothing. An empty message here sent one debugging session
                // looking at the wrong end of the pipe.
                format!(
                    "no output, exit {} (255 = the ssh connection failed, not the command)",
                    out.status.code().unwrap_or(-1)
                )
            } else {
                err
            }
        ));
    }
    local_stop_seat(&inv.statedir, name, bin, ident, port)
}

fn local_stop_seat(
    statedir: &str,
    name: &str,
    bin: &str,
    ident: &str,
    port: Option<u16>,
) -> Result<(), String> {
    // The same lock a spawn takes, so a stop and a repair cannot interleave on
    // one seat. Held across the kill, the convergence wait AND the port wait: a
    // spawn landing between "gone from ps" and "port free" is exactly the
    // duplicate this exists to prevent (OPS-0250).
    let _lock = lock_seat(statedir, name, SEAT_LOCK_BUDGET)?;
    local_kill_pidfile(statedir, name);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let alive = pids_matching(bin, ident);
        if alive.is_empty() {
            // Gone from ps is necessary but NOT sufficient — see wait_port_free.
            return match port {
                Some(p) => wait_port_free(p, Duration::from_secs(15)),
                None => Ok(()),
            };
        }
        for pid in &alive {
            let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
        }
        if Instant::now() > deadline {
            return Err(format!(
                "{name}: {bin} still alive as {alive:?} after kill — refusing to start a \
                 replacement that would fail to bind and leave the old build serving"
            ));
        }
        std::thread::sleep(Duration::from_millis(150));
    }
}

/// Which of `pids` are NOT stopped, after waiting up to `budget` for them to be.
///
/// Polled rather than slept: signal delivery is prompt but not instantaneous,
/// and a fixed sleep here is the timing-sensitive assertion that makes a check
/// nobody trusts.
fn wait_all_stopped(pids: &[u32], budget: Duration) -> Result<(), Vec<u32>> {
    let deadline = Instant::now() + budget;
    loop {
        let laggards: Vec<u32> = pids
            .iter()
            .copied()
            .filter(|pid| {
                let Ok(out) = Command::new("ps")
                    .args(["-o", "state=", "-p", &pid.to_string()])
                    .output()
                else {
                    // Cannot ask: treat as not-proven-stopped rather than
                    // assuming the good case.
                    return true;
                };
                !String::from_utf8_lossy(&out.stdout).trim().starts_with('T')
            })
            .collect();
        if laggards.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(laggards);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Send one signal to a fixed set of pids. Separated from `local_stall_seat`
/// so the freeze and the resume can be exercised against a real process
/// without going through pid discovery — the discovery is tested by its own
/// refusals, and this is tested by whether a process actually stops.
fn signal_pids(pids: &[u32], sig: &str) {
    for pid in pids {
        let _ = Command::new("kill").args([sig, &pid.to_string()]).status();
    }
}

/// Freeze a seat's process for `ms`, then resume it — ON THE SEAT'S OWN HOST.
///
/// The duration is part of the primitive rather than left to the caller, and
/// that is the entire safety argument. SIGSTOP outlives whoever sent it: an
/// orchestrator that dies between the stop and the resume leaves a seat
/// frozen, and a frozen seat is worse than a dead one — it still holds its
/// port and still appears in `ps`, so everything that checks liveness by
/// LOOKING rather than by ASKING reports it healthy. Sleeping here puts the
/// resume on the machine that owns the process, so a dropped ssh cannot
/// strand it.
///
/// What remains, stated rather than implied: killing THIS flintctl mid-sleep
/// would still strand the seat. That window is one process on one host rather
/// than a network hop, and the cap bounds how long it can be open.
///
/// Deliberately NOT a general `host-signal`. A verb that sends any signal to
/// any process is a second way to kill anything, and `kill-node` already owns
/// killing with the convergence waits that make it safe. This one can only
/// pause, and only for a bounded time.
fn local_stall_seat(name: &str, bin: &str, ident: &str, ms: u64) -> Result<(), String> {
    const MAX_STALL_MS: u64 = 60_000;
    if ms == 0 || ms > MAX_STALL_MS {
        return Err(format!(
            "host-stall-seat: {ms}ms is outside 1..={MAX_STALL_MS} — an unbounded freeze is the \
             failure this verb exists to make impossible"
        ));
    }
    // Same exact-token identification stop_seat trusts. The pidfile is not
    // consulted: it is best-effort everywhere else in this file, and a stall
    // that silently froze nothing is precisely the defect BUG-0126 was about.
    let pids = pids_matching(bin, ident);
    if pids.is_empty() {
        return Err(format!(
            "{name}: no {bin} process matching {ident} — refusing to report a stall that did \
             not happen"
        ));
    }
    signal_pids(&pids, "-STOP");
    // VERIFY THE FREEZE LANDED. `kill` failing was previously swallowed, so a
    // signal that never arrived would sleep and return Ok -- success reported
    // without being checked, which is the same defect this whole bug is about.
    // Asking the process table is the difference between "we sent a signal"
    // and "it stopped".
    if let Err(not_stopped) = wait_all_stopped(&pids, Duration::from_millis(2000)) {
        // Leave NOTHING frozen on the way out, including the ones that did
        // stop before a later pid failed.
        signal_pids(&pids, "-CONT");
        return Err(format!(
            "{name}: sent SIGSTOP to {pids:?} but {not_stopped:?} never entered state T — \
             resumed everything and refusing to report a stall that did not happen"
        ));
    }
    std::thread::sleep(Duration::from_millis(ms));
    // Resume EXACTLY what was frozen, from the list captured before the stop.
    // Re-deriving it here could resume a different set — or miss one, which is
    // the stranded-seat case this whole design is built to avoid.
    signal_pids(&pids, "-CONT");
    Ok(())
}

/// `local_stall_seat` through a Runner: the freeze has to happen on the seat's
/// machine, so a remote seat is stalled by asking that host's own flintctl.
///
/// An old remote flintctl has no `host-stall-seat` and exits non-zero, which
/// surfaces here as an error rather than a silent success. That matters more
/// than it looks: BUG-0126 was a stall request that a fleet could not honour
/// and reported as honoured anyway.
fn stall_seat(
    inv: &Inventory,
    r: &Runner,
    name: &str,
    bin: &str,
    ident: &str,
    ms: u64,
) -> Result<(), String> {
    if !r.is_remote() {
        return local_stall_seat(name, bin, ident, ms);
    }
    let argv = vec![
        format!("{}/flintctl", inv.bins),
        "host-stall-seat".into(),
        name.to_string(),
        bin.to_string(),
        ident.to_string(),
        ms.to_string(),
    ];
    let out = r
        .output(&argv)
        .map_err(|e| format!("stall {name} on {}: {e}", r.label()))?;
    if out.status.success() {
        return Ok(());
    }
    let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
    Err(format!(
        "{name} on {}: {}",
        r.label(),
        if err.is_empty() {
            format!(
                "no output, exit {} (255 = the ssh connection failed; a non-zero exit with no \
                 message usually means this host's flintctl predates host-stall-seat)",
                out.status.code().unwrap_or(-1)
            )
        } else {
            err
        }
    ))
}

/// Push the widowed grace that a pair's CURRENT size implies to every member
/// of it, live, after a topology change.
///
/// "Widowed" has to mean "lost a peer it is supposed to have", not "is alone
/// right now". Those differ exactly when an operator deliberately shrinks a
/// pair: after `decommission`, the survivor is not widowed, it is standalone
/// by decision — and a grace inherited from when it HAD a peer would shed
/// every write once it expired. The decommission drill caught precisely that,
/// reporting "not writable after decommission" ten seconds later.
///
/// The node cannot make this call: from inside the process, "my peer died"
/// and "my peer was retired on purpose" are the same observation. flintctl
/// owns the inventory, so flintctl owns the reconciliation — and it must do
/// it on every path that changes a pair's size, not only at spawn.
///
/// Hot, via FLINTCONFIG: a topology change must not need a restart to become
/// safe, and a restart to become safe is a restart that gets skipped.
fn reconcile_widowed_grace(
    inv: &Inventory,
    members: &[String],
    tls: &Option<Arc<flint_tls::ClientConfig>>,
) {
    // An explicit inventory value is the operator's, and is applied at spawn
    // for every member already. Only flintctl's OWN default is topology-
    // derived, so only that needs revisiting here.
    if inv.widowed_grace_ms.is_some() {
        return;
    }
    let want = if members.len() > 1 {
        DEFAULT_WIDOWED_GRACE_MS
    } else {
        0
    };
    for node in members {
        match call(
            node,
            tls,
            &["FLINTCONFIG", "widowed-grace-ms", &want.to_string()],
        ) {
            Ok(Value::Simple(_)) => {
                eprintln!(
                    "  {node}: widowed-grace-ms={want} (pair size {})",
                    members.len()
                )
            }
            // Not fatal: the seat may be mid-restart, and the spawn path
            // applies the same value. Say so rather than passing silently —
            // a gate that failed to move is the thing worth seeing.
            other => eprintln!(
                "  {node}: could NOT set widowed-grace-ms={want}: {}",
                reply_err(&other)
            ),
        }
    }
}

/// How long a PAIR MEMBER may keep accepting writes with no live replica
/// before it sheds them, when the inventory does not say.
///
/// 10 s deliberately equals the published RPO envelope: the promise is "at
/// most ten seconds' worth of acknowledged writes at risk", and this is the
/// mechanism that makes it true when there is no replica to measure lag
/// against. Pick a different number by setting `widowed-grace-ms`; it wants
/// to be comfortably longer than a promotion plus a replacement replica's
/// first ack, and shorter than the loss you are willing to publish.
const DEFAULT_WIDOWED_GRACE_MS: u64 = 10_000;

/// Per-namespace index RAM a co-processor may hold before it sheds
/// (`coproc-index-bytes`). 1 GiB is a deliberately SMALL default: the
/// ADR-0017 v0 index is RAM-resident, the seat usually shares a host, and
/// the failure mode of guessing high is an OOM that takes the seat out
/// mid-run, where the failure mode of guessing low is a `-QUOTA` the caller
/// sees immediately. Raise it per fleet once you know the host's headroom.
const DEFAULT_COPROC_INDEX_BYTES: u64 = 1024 * 1024 * 1024;

/// How long a master may serve without a successful `CPLEASE` renewal before
/// it self-fences, when the inventory does not say (ADR-0018).
///
/// 5000, not ADR-0004's 3000: under SELF-renewal the fence's tolerance must
/// cover a routine CP leader election (~2.4 s of the lease path dark, measured
/// by ctl_cpha), which the old controller-pushed renewals never had inside
/// their window. At 3000 a leader kill fenced a healthy fleet about as often
/// as not; at 5000 the tolerance is ~3.3 s with fast retry filling the tail.
/// Still seconds-scale, and the reachable-superseded fence stays ~ttl/3.
///
/// THIS IS THE ONLY PLACE THE NUMBER LIVES. Test rigs used to copy it into
/// their inventories — the AWS chaos/soak fleet at 4000, two drills at 3000 —
/// so when ADR-0018 moved the default the rigs silently stayed behind and
/// every chaos result was measured on a fleet tuned tighter than any
/// customer's (#182). An inventory that omits `lease-ttl-ms` inherits this,
/// so rigs should omit it unless they are deliberately probing another value,
/// and `assert_lease_ttl_single_source` in tools/gates.sh fails the build if
/// one reappears. docs/self-hosting.md's table is checked against it by
/// `the_documented_lease_ttl_is_the_one_we_ship`.
const DEFAULT_LEASE_TTL_MS: u64 = 5_000;

/// The binaries `flintctl` starts — the orphan sweep's allowlist. Every
/// co-processor binary in [`COPROC_FAMILIES`] belongs here too: a seat the
/// sweep cannot see survives `stop` and then holds its port against the
/// next `start`.
const FLEET_BINARIES: [&str; 7] = [
    "flint-server",
    "flint-proxy",
    "flint-controlplane",
    "flint-controller",
    "flint-agent",
    "flint-backup",
    "flint-vec",
];

/// Kill fleet processes belonging to THIS inventory that the pidfiles do
/// not know about.
///
/// Why this is needed: pidfiles record only the most recent start, so a
/// `start` that runs while a fleet is already up orphans the earlier set —
/// `stop` then leaves it running forever. (Observed on the playground: a
/// controller from a previous start survived two upgrade cycles. Harmless
/// there because controllers are epoch-fenced and safe to run concurrently
/// — but an orphaned NODE holding a port or a data dir is not harmless.)
///
/// Scoped twice over, because a stray `kill -9` is worse than a stray
/// process: a match requires the command line to name one of OUR binaries
/// AND to carry this inventory's statedir. A second fleet on the same host
/// (different statedir) is untouched, and so is an editor or tail that
/// merely has the path open.
///
/// Caveat: a fully plaintext fleet (`tls off`, `client-tls off`) can leave
/// the proxy with no statedir-derived path in its arguments; that one is
/// only reachable through its pidfile. Every packaged/production fleet is
/// TLS-on, where all five carry it.
/// Sweep every machine the inventory places a seat on — an orphan on host C
/// is exactly as harmful as one here, and rather harder to notice.
fn sweep_orphans(inv: &Inventory) -> usize {
    let mut killed = 0;
    for r in all_runners(inv) {
        if r.is_remote() {
            let argv = vec![
                format!("{}/flintctl", inv.bins),
                "host-sweep".into(),
                inv.statedir.clone(),
            ];
            // A HOST THAT COULD NOT BE ASKED IS NOT A HOST WITH NO ORPHANS,
            // and this folded both into the same 0. There was no `else` at
            // all, so an unreachable host, a missing remote flintctl or an
            // ssh that timed out contributed nothing and said nothing — and
            // `stop`'s only summary line is `if swept > 0`, so the whole
            // command printed exactly what a clean fleet prints.
            //
            // `stop` gets this right three lines up: its remote arm matches on
            // the result and prints "[host] stop failed: {e}". The asymmetry
            // was the bug — the same call, in the same loop, one arm reporting
            // and one silent.
            //
            // The unparseable case is the same failure wearing a success:
            // `unwrap_or(0)` turned "host-sweep printed something unexpected"
            // into "host-sweep found nothing". Both now say so.
            match r.output(&argv) {
                // `output()` returns Err only when the ssh BINARY cannot be
                // spawned; an ssh that could not reach the host still returns
                // Ok with a non-zero status and empty stdout. So the status is
                // the check that actually fires for an unreachable host, and
                // the original code looked at neither.
                Ok(out) if !out.status.success() => eprintln!(
                    "  [{}] host-sweep exited {} ({}) — orphans there are \
                     UNKNOWN, not zero",
                    r.label(),
                    out.status
                        .code()
                        .map_or("by signal".into(), |c| c.to_string()),
                    String::from_utf8_lossy(&out.stderr)
                        .trim()
                        .lines()
                        .next_back()
                        .unwrap_or("no stderr")
                ),
                Ok(out) => {
                    let raw = String::from_utf8_lossy(&out.stdout);
                    match raw.trim().parse::<usize>() {
                        Ok(n) => {
                            if n > 0 {
                                eprintln!("  swept {n} orphan(s) on {}", r.label());
                            }
                            killed += n;
                        }
                        Err(_) => eprintln!(
                            "  [{}] host-sweep did not return a count ({:?}) — \
                             orphans there are UNKNOWN, not zero",
                            r.label(),
                            raw.trim().chars().take(60).collect::<String>()
                        ),
                    }
                }
                Err(e) => eprintln!(
                    "  [{}] host-sweep failed: {e} — orphans there are \
                     UNKNOWN, not zero",
                    r.label()
                ),
            }
        } else {
            killed += local_sweep_orphans(&inv.statedir);
        }
    }
    killed
}

/// Kill every seat THIS machine's pidfiles name.
fn local_stop_all(statedir: &str) {
    match std::fs::read_dir(format!("{statedir}/pids")) {
        Ok(entries) => {
            for e in entries.flatten() {
                let name = e
                    .file_name()
                    .to_string_lossy()
                    .trim_end_matches(".pid")
                    .to_string();
                local_kill_pidfile(statedir, &name);
                println!("stopped {name}");
                eprintln!("  stopped {name}");
            }
        }
        // Missing pidfiles is exactly when the sweep matters most (the
        // directory was wiped, or a start never recorded), so fall through
        // rather than returning early.
        Err(_) => eprintln!("  no pidfiles — sweeping by process instead"),
    }
}

fn local_sweep_orphans(statedir: &str) -> usize {
    let Ok(out) = Command::new("ps").args(["-eo", "pid=,args="]).output() else {
        return 0;
    };
    let me = std::process::id();
    let mut killed = 0;
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let Some((pid, args)) = line.trim().split_once(char::is_whitespace) else {
            continue;
        };
        let Ok(pid) = pid.trim().parse::<u32>() else {
            continue;
        };
        // Same exclusion as pids_matching: every remote `flintctl host-*`
        // argv carries the statedir, so a sweep that did not skip flintctl
        // would kill the very command performing the sweep.
        if pid == me || args.contains("flintctl") || !args.contains(statedir) {
            continue;
        }
        if !FLEET_BINARIES.iter().any(|b| args.contains(b)) {
            continue;
        }
        let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
        eprintln!("  swept orphan pid {pid} (not in pidfiles)");
        killed += 1;
    }
    killed
}

fn internal_args(inv: &Inventory) -> Vec<String> {
    if !inv.tls {
        return Vec::new();
    }
    let d = &inv.statedir;
    vec![
        "--internal-ca".into(),
        format!("{d}/certs/ca.crt"),
        "--internal-cert".into(),
        format!("{d}/certs/int.crt"),
        "--internal-key".into(),
        format!("{d}/certs/int.key"),
    ]
}

/// `flintctl reload`: re-read the config file and PUSH the hot-reloadable
/// tunables to the RUNNING fleet — no restart. Node knobs go over the mesh
/// via FLINTCONFIG; proxy near-cache via PROXYCACHE. Restart-only knobs
/// (async-queue-cap, controller timing) are reported as needing stop/start.
/// A node that doesn't answer is warned, not fatal — reload is best-effort
/// convergence, `status` shows the truth.
fn reload(inv: &Inventory) {
    let tls = tls_client(inv);
    let node_kv: [(&str, Option<String>); 7] = [
        ("wal-fsync-ms", inv.wal_fsync_ms.map(|v| v.to_string())),
        ("lag-soft-ms", inv.lag_soft_ms.map(|v| v.to_string())),
        ("lag-hard-ms", inv.lag_hard_ms.map(|v| v.to_string())),
        (
            "min-replicas-to-write",
            inv.min_replicas.map(|v| v.to_string()),
        ),
        // Hot-reloadable for the same reason the lag caps are: turning a
        // namespace evictable is a policy decision an operator makes on a
        // running fleet, and the alternative is a per-seat FLINTCONFIG to
        // every member with correctness resting on remembering them all.
        ("evictable-ns", inv.evictable_ns.clone()),
        // Reload pushes only what the inventory SAYS. flintctl's
        // pair-member default is applied at spawn, not here: a reload
        // that silently re-imposed it would overwrite a value an
        // operator had just set live through FLINTCONFIG.
        (
            "widowed-grace-ms",
            inv.widowed_grace_ms.map(|v| v.to_string()),
        ),
        ("max-conns", inv.max_conns.map(|v| v.to_string())),
    ];
    for pair in &inv.pairs {
        for node in pair {
            for (k, v) in node_kv.iter() {
                if let Some(val) = v {
                    match call(node, &tls, &["FLINTCONFIG", k, val]) {
                        Ok(Value::Simple(_)) => println!("  {node}: {k}={val}"),
                        other => {
                            eprintln!("  {node}: FLINTCONFIG {k} rejected: {}", reply_err(&other))
                        }
                    }
                }
            }
        }
    }
    if inv.cache_ttl_ms.is_some() || inv.cache_max_bytes.is_some() {
        // PROXYCACHE needs both; the compiled defaults fill an unset one.
        let ttl = inv.cache_ttl_ms.unwrap_or(300).to_string();
        let maxb = inv.cache_max_bytes.unwrap_or(256 * 1024 * 1024).to_string();
        for i in 0..inv.proxies.len() {
            let proxy = &proxy_dial(inv, i);
            // BUG-0128: the CP, not just the inventory. Unauthenticated
            // here means PROXYCACHE is refused on any gated fleet and the
            // near-cache silently keeps whatever settings it had.
            if let Ok(Some(tok)) = admin_token(inv) {
                let _ = call(proxy, &tls, &["AUTH", &tok]);
            }
            match call(proxy, &tls, &["PROXYCACHE", &ttl, &maxb]) {
                Ok(Value::Simple(_)) => println!("  {proxy}: cache ttl={ttl}ms max={maxb}B"),
                other => eprintln!("  {proxy}: PROXYCACHE rejected: {}", reply_err(&other)),
            }
        }
    }
    let mut restart_only = Vec::new();
    if inv.async_queue_cap.is_some() {
        restart_only.push("async-queue-cap");
    }
    // Named when set to other than the default, as the keys above are when
    // set at all.
    if !inv.streams {
        restart_only.push("streams");
    }
    if !inv.chunked_strings {
        restart_only.push("chunked-strings");
    }
    if !inv.stream_groups {
        restart_only.push("stream-groups");
    }
    if !inv.reserve_coproc_rows {
        restart_only.push("reserve-coproc-rows");
    }
    if !inv.vec_filters {
        restart_only.push("vec-filters");
    }
    if inv.coproc_ft {
        restart_only.push("coproc-ft");
    }
    if inv.ctl_poll_ms.is_some() || inv.ctl_confirm.is_some() {
        restart_only.push("controller timing (poll-ms/confirm)");
    }
    if inv.ctl_lease_ttl_ms.is_some() {
        restart_only.push("lease-ttl-ms (node restart — ADR-0018)");
    }
    if !restart_only.is_empty() {
        println!(
            "note: {} not hot-reloadable — apply with stop/start",
            restart_only.join(", ")
        );
    }
    println!("== reload complete (hot knobs pushed to the running fleet)");
}

/// Node (flint-server) operator tunables from the inventory — durability,
/// RPO, and admission knobs. Absent keys leave the binary's default, so
/// this never changes behaviour it wasn't explicitly told to.
///
/// `replicated` says whether this seat lives in a pair that HAS a peer. It
/// decides one thing — the widowed grace — and it has to be decided here
/// rather than in the server, because the server cannot know its own
/// topology: a lone flint-server and a pair member that has just lost its
/// peer look identical from inside the process. flintctl reads the
/// inventory, so it is the only component that can tell them apart.
fn node_tuning_args(inv: &Inventory, replicated: bool) -> Vec<String> {
    let mut a = Vec::new();
    let mut push = |flag: &str, v: String| a.extend([flag.to_string(), v]);
    if let Some(v) = inv.wal_fsync_ms {
        push("--wal-fsync-ms", v.to_string());
    }
    if let Some(v) = inv.lag_soft_ms {
        push("--lag-soft-ms", v.to_string());
    }
    if let Some(v) = inv.lag_hard_ms {
        push("--lag-hard-ms", v.to_string());
    }
    if let Some(v) = inv.min_replicas {
        push("--min-replicas-to-write", v.to_string());
    }
    if let Some(v) = &inv.evictable_ns {
        push("--evictable-ns", v.clone());
    }
    // The widowed grace, ON BY DEFAULT for a seat that has a peer.
    //
    // This is the one tunable flintctl turns on rather than merely passing
    // through, because leaving it off has no safe reading. With no live
    // replica the lag cap cannot fire — `lag_ms` is None, the write path
    // falls through, and the master accepts writes nothing is copying, with
    // no bound at all. Measured before this existed: a default pair whose
    // replica was frozen took 539 writes in ~4s with zero replicas. Every
    // shipped cluster was in that state, because the only guard against it
    // (min-replicas-to-write) defaults to 0 and nothing set it.
    //
    // 10s matches the published RPO envelope on purpose: the doc promises at
    // most ten seconds' worth of acked writes at risk, and this is what makes
    // that true in the widowed case instead of aspirational. A pair that
    // wants a different trade sets `widowed-grace-ms` explicitly; 0 turns it
    // off and restores the old unbounded behaviour.
    //
    // Not applied to a single-member pair: with no peer ever, the grace would
    // shed every write once it expired, which is a standalone node being
    // punished for a redundancy it was never configured to have.
    match (inv.widowed_grace_ms, replicated) {
        (Some(v), _) => push("--widowed-grace-ms", v.to_string()),
        (None, true) => push("--widowed-grace-ms", DEFAULT_WIDOWED_GRACE_MS.to_string()),
        (None, false) => {}
    }
    // ADR-0018: the write lease is the NODE's to renew (against the CP via
    // its --journal target), not the controller's to push. Same inventory
    // key as always; it now lands here. Only replicated pairs are leased —
    // a standalone node has no successor to be fenced against — and 0
    // disables, matching the server's own default.
    if replicated {
        push(
            "--lease-ttl-ms",
            inv.ctl_lease_ttl_ms
                .unwrap_or(DEFAULT_LEASE_TTL_MS)
                .to_string(),
        );
        // Every CP seat, not just the journal target: a renewer pinned to
        // one seat fences the fleet when exactly that seat dies (the
        // -LEADER redirect can only be followed from a seat that answers).
        push("--lease-cp", cp_dial_all(inv));
    }
    if let Some(v) = inv.max_conns {
        push("--max-conns", v.to_string());
    }
    if let Some(v) = inv.async_queue_cap {
        push("--async-queue-cap", v.to_string());
    }
    // A switch, with no value (ADR-0052 D6).
    if inv.streams {
        a.push("--streams".to_string());
    }
    // A switch, with no value (ADR-0056 D4).
    if inv.chunked_strings {
        a.push("--chunked-strings".to_string());
    }
    // A switch, with no value (ADR-0057 D5).
    if inv.stream_groups {
        a.push("--stream-groups".to_string());
    }
    // A switch, with no value (BUG-0265).
    if inv.reserve_coproc_rows {
        a.push("--reserve-coproc-rows".to_string());
    }
    a
}

/// Proxy operator tunables: near-cache defaults + admission.
fn proxy_tuning_args(inv: &Inventory) -> Vec<String> {
    let mut a = Vec::new();
    let mut push = |flag: &str, v: String| a.extend([flag.to_string(), v]);
    if let Some(v) = inv.cache_ttl_ms {
        push("--cache-ttl-ms", v.to_string());
    }
    if let Some(v) = inv.cache_max_bytes {
        push("--cache-max-bytes", v.to_string());
    }
    if let Some(v) = inv.max_conns {
        push("--max-conns", v.to_string());
    }
    if let Some(v) = inv.fanout_timeout_ms {
        push("--fanout-timeout-ms", v.to_string());
    }
    if let Some(v) = inv.proxy_workers {
        push("--workers", v.to_string());
    }
    a
}

/// Wait until the controller journals `Supervised` (auto-failover armed)
/// for every pair, with events newer than `since_ms`. "Operation complete"
/// from flintctl MEANS the fleet is supervised again — a freshly rerolled
/// controller refuses to auto-promote a pair it has not yet observed
/// converged (the degraded-window gate), so returning earlier would leave a
/// window where a master kill goes unanswered.
fn wait_supervised(inv: &Inventory, n_pairs: usize, since_ms: u64) {
    let tls = tls_client(inv);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut armed = std::collections::HashSet::new();
        if let Ok(Value::Bulk(Some(raw))) = call_cp(inv, &tls, &["CPJOURNALREAD", "500"]) {
            for line in String::from_utf8_lossy(&raw).lines() {
                if line.contains("\"kind\":\"Supervised\"")
                    && let Some(at) = line
                        .split("\"at_ms\":")
                        .nth(1)
                        .and_then(|r| r.split(',').next())
                        .and_then(|v| v.trim().parse::<u64>().ok())
                    && at >= since_ms
                    && let Some(subj) = line
                        .split("\"subject\":\"")
                        .nth(1)
                        .and_then(|r| r.split('"').next())
                {
                    armed.insert(subj.to_string());
                }
            }
        }
        if (0..n_pairs).all(|i| armed.contains(&format!("g{i}"))) {
            eprintln!("  supervision armed for {n_pairs} pair(s)");
            return;
        }
        if Instant::now() > deadline {
            eprintln!(
                "  WARNING: supervision not confirmed within 30s (journal may be unavailable); auto-failover may lag"
            );
            return;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ---------- commands ----------

fn mint_certs(inv: &Inventory) {
    let d = format!("{}/certs", inv.statedir);
    std::fs::create_dir_all(&d).expect("certs dir");
    let sh = |cmd: &str| {
        let ok = Command::new("sh")
            .args(["-c", cmd])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(ok, "cert step failed: {cmd}");
    };
    sh(&format!(
        "openssl req -x509 -newkey rsa:2048 -nodes -keyout {d}/ca.key -out {d}/ca.crt -days 365 \
         -subj /CN=flint-internal-ca -addext basicConstraints=critical,CA:TRUE 2>/dev/null"
    ));
    resign_leaves(&d, &sh, &inv.edge_sans);
    harden_key_modes(&d);
    eprintln!("  minted internal CA + component cert + edge cert (keys 0600)");
}

/// Copy the minted certs to every OTHER machine in the fleet.
///
/// This is a file copy rather than a PKI exercise because the mesh does not
/// use per-host identities: every component presents the same `int` leaf, and
/// internal dials verify a FIXED name (`flint_tls::INTERNAL_SNI`) instead of
/// the address they connected to. So a node on another continent needs the
/// same three files and nothing else.
///
/// The edge cert is different — clients DO verify the address they dialed —
/// but its SANs come from the inventory's `edge-san` lines, so it too is
/// correct everywhere once minted. It only goes to proxy hosts, which are the
/// only seats that serve it.
///
/// The co-processor leaf is the same story one more time: server-auth only by
/// design (ADR-0010 D2), so it goes to co-processor hosts and nowhere else.
/// Which cert files belong on `r`, with their modes.
///
/// Split out as a PURE function so the answer can be asserted without a fleet.
/// That matters more here than the tidiness suggests: push_certs skips every
/// non-remote runner, and the local drills have nothing else, so on a laptop
/// this code does not run AT ALL. The co-processor leaf was missing from it
/// for a whole release and every drill stayed green, because on loopback all
/// the seats share one certs dir and the file the seat wanted was simply
/// already there. A table this small should not need a 12-host fleet to check.
fn cert_manifest(inv: &Inventory, r: &Runner) -> Vec<(&'static str, &'static str)> {
    // The mesh trio, everywhere: internal dials verify a FIXED name, so one
    // leaf is correct on every host.
    let mut out = vec![("ca.crt", "644"), ("int.crt", "644"), ("int.key", "600")];
    // The edge pair, to proxy hosts, only when clients speak TLS.
    if inv.client_tls && (0..inv.proxies.len()).any(|i| &proxy_runner(inv, i) == r) {
        out.push(("edge.crt", "644"));
        out.push(("edge.key", "600"));
    }
    // The co-processor leaf, to co-processor hosts. NOT gated on client_tls
    // the way the edge pair is: this is a MESH leaf, the seat is spawned with
    // --internal-cert pointing at it whenever a co-processor is declared, and
    // push_certs only runs when tls is on at all. Omitting it is not a
    // degraded mode — the seat panics on the missing file at startup and every
    // family command then answers -COPROCUNAVAIL, which reads like a routing
    // fault and is not one.
    if (0..inv.coprocs.len()).any(|i| &coproc_runner(inv, i) == r) {
        out.push(("coproc.crt", "644"));
        out.push(("coproc.key", "600"));
    }
    out
}

fn push_certs(inv: &Inventory) {
    let d = format!("{}/certs", inv.statedir);
    for r in all_runners(inv) {
        if !r.is_remote() {
            continue;
        }
        for (f, mode) in cert_manifest(inv, &r) {
            if let Err(e) = r.send_file(&format!("{d}/{f}"), &format!("{d}/{f}"), mode) {
                die(&format!("distributing {f} to {}: {e}", r.label()));
            }
        }
        eprintln!("  certs -> {}", r.label());
    }
}

/// The side path `push-bins --stage` unpacks into (OPS-0259).
///
/// Unpacking straight into `bins` ARMS the new binaries at the moment it
/// stages them. `supervise.sh` restarts a dead seat through `flintctl start`,
/// which spawns from the inventory's `bins`, so from the instant staging lands
/// a seat that dies comes back one version ahead of the fleet -- one of N,
/// with nothing recording it.
///
/// THE WINDOW IS NOT THE ROLL. It is every check BETWEEN staging and the roll,
/// and in `roll-fleet.sh` five of those can abort: the lease take, the unit
/// exec-bit check, the control-plane state-format guard, the packaging tag
/// check and the pre-roll read. An abort leaves `bins` ahead of the fleet
/// INDEFINITELY, not for the length of a roll.
///
/// What a side path actually buys is separating USING the new binaries from
/// ARMING them, which is the defect underneath the window. BUG-0128's pre-roll
/// check has to run the new flintctl -- "against the binary that will do the
/// rolling" -- and without a side path the only way to run it is to install it
/// where the supervisor spawns from. The two acts are one act.
fn staged_bins(bins: &str) -> String {
    format!("{bins}.next")
}

/// Where the swap parks the outgoing dir, for the width of one rename.
///
/// DELIBERATELY NOT `bins.rc<N>`, and that is a safety property rather than a
/// naming preference. `roll-fleet.sh` leaves no `bin.rc<previous>` behind, the
/// playground runbook says so, and OPS-0264 is why it matters: swapping a
/// directory back bypasses the state-format floor that `roll-fleet.sh`
/// enforces, and once ADR-0032 step 2's writer has shipped, a control plane
/// rolled below that floor reads its registry as empty and commits the empty
/// one back. A version-named copy left by every roll would put that one `mv`
/// away, and `prune-rollbacks.sh` globs exactly `bin.rc*` -- so it would be
/// curated by a tool that knows nothing about the floor.
///
/// The name is therefore fixed rather than versioned, exists only between the
/// two renames, and is removed on the way out. Rollback stays what the runbook
/// says it is: re-roll the previous tag, through the checks.
fn displaced_bins(bins: &str) -> String {
    format!("{bins}.prev")
}

/// `flintctl push-bins <tarball> [--stage]`: stage a release bundle into every
/// host's bins dir, or -- with `--stage` -- into the side path beside it.
///
/// `upgrade` rolls whatever is at `bins`; it does not fetch. On a single host
/// that staging is a manual `tar x`, and this is the same act for a fleet.
/// THE DEFAULT IS UNCHANGED on purpose: `docs/self-hosting.md` documents the
/// manual unpack into `bins`, and a `push-bins` that quietly stopped writing
/// there would turn every existing caller's next `upgrade` into a silent
/// re-roll of the version already running.
///
/// Note the ordering hazard it inherits: the orchestrator's OWN flintctl is
/// among the binaries replaced, so a release that fixes a bug in the roll path
/// cannot roll itself out with the broken one. Unpack first, then upgrade.
/// `--stage` does not weaken that -- it MOVES it, to `activate-bins`, which is
/// the last thing a roll does before it rolls.
fn push_bins(inv: &Inventory, tarball: &str, dest: &str) {
    assert!(
        std::path::Path::new(tarball).exists(),
        "no such bundle: {tarball}"
    );
    for r in all_runners(inv) {
        let staged = format!(
            "/tmp/{}",
            std::path::Path::new(tarball)
                .file_name()
                .map(|f| f.to_string_lossy().to_string())
                .unwrap_or_else(|| "flint-bundle.tar.gz".into())
        );
        if r.is_remote()
            && let Err(e) = r.send_file(tarball, &staged, "644")
        {
            die(&format!("staging bundle on {}: {e}", r.label()));
        }
        let src = if r.is_remote() {
            staged
        } else {
            tarball.to_string()
        };
        // The side path does not exist until the first staged roll, and tar
        // will not create it. Harmless for the default destination, which is
        // the dir this command has always written into.
        let mk = vec!["mkdir".to_string(), "-p".to_string(), dest.to_string()];
        match r.output(&mk) {
            Ok(out) if out.status.success() => {}
            Ok(out) => die(&format!(
                "creating {dest} on {}: {}",
                r.label(),
                String::from_utf8_lossy(&out.stderr).trim()
            )),
            Err(e) => die(&format!("creating {dest} on {}: {e}", r.label())),
        }
        let argv = vec![
            "tar".to_string(),
            "xzf".to_string(),
            src,
            "-C".to_string(),
            dest.to_string(),
        ];
        match r.output(&argv) {
            Ok(out) if out.status.success() => eprintln!("  {dest} -> {}", r.label()),
            Ok(out) => die(&format!(
                "unpacking on {}: {}",
                r.label(),
                String::from_utf8_lossy(&out.stderr).trim()
            )),
            Err(e) => die(&format!("unpacking on {}: {e}", r.label())),
        }
    }
}

/// The swap, as one command per host rather than three round trips.
///
/// Positional arguments, never interpolated: `$1` bins, `$2` staged, `$3`
/// displaced. An inventory path reaches this from a file an operator edits.
///
/// THE RECOVERY ARM IS FOR A PREVIOUS RUN, not this one. If a swap died
/// between the two renames, `bins` does not exist and the real binaries are
/// sitting in the displaced dir -- so a blind `rm -rf "$3"` here would destroy
/// the only copy on the box. It restores instead, which also makes the command
/// idempotent in the direction that matters.
///
/// AND IT RUNS FIRST, ahead of the two refusals. Written the other way round
/// -- refuse, then recover -- a host whose swap was interrupted and whose
/// staged dir has since gone stays a host with NO bins dir at all, and the
/// supervisor there can spawn nothing. Recovering is free and correct whether
/// or not this run can go on to arm anything, so the command leaves the box in
/// the best state it can reach before deciding whether it can do its job.
///
/// THE CARRY-OVER LOOP IS NOT HOUSEKEEPING; IT IS WHY THIS IS SAFE AT ALL.
/// `tar x` into the bins dir OVERWRITES BUT NEVER DELETES, and deployments
/// depend on that: the playground's `/opt/flint/bin` holds 21 files of which
/// **7 are not in any bundle** -- `lego` and `le-deploy` renew the edge cert,
/// `playground-reaper` and `playground-approve` are the ExecStart of live
/// units. A directory swap is a REPLACEMENT, so a swap that did not carry
/// them over would delete them, and the first sign would be units failing
/// 203/EXEC and a cert that stops renewing. The runbook's staging assert --
/// "nothing present before is missing after" -- is the exact property this
/// preserves, and it is preserved deliberately rather than inherited.
///
/// The staged copy always wins: only names ABSENT from it are carried. A loop
/// that copied unconditionally would overwrite the new binaries with the old
/// ones and roll nothing, which is the failure this is one character away
/// from and the reason the test below has a control for it.
const SWAP_BINS_SH: &str = r#"
set -e
if [ ! -d "$1" ] && [ -d "$3" ]; then
  echo "$1 is missing and $3 exists: an earlier swap died between renames; restoring" >&2
  mv "$3" "$1"
fi
[ -d "$2" ] || { echo "no staged bins at $2" >&2; exit 1; }
[ -d "$1" ] || { echo "no bins dir at $1" >&2; exit 1; }
for p in "$1"/* "$1"/.[!.]* "$1"/..?*; do
  [ -e "$p" ] || [ -L "$p" ] || continue
  f=${p##*/}
  if [ ! -e "$2/$f" ] && [ ! -L "$2/$f" ]; then
    cp -R -p "$p" "$2/$f"
  fi
done
rm -rf "$3"
mv "$1" "$3"
if ! mv "$2" "$1"; then
  mv "$3" "$1"
  echo "could not move $2 onto $1; $1 restored unchanged" >&2
  exit 1
fi
rm -rf "$3"
"#;

/// `flintctl activate-bins [--version-tag <tag>]`: swap the staged bins into
/// place on every host, the last act before a roll.
///
/// This is the half of OPS-0259 that `push-bins --stage` makes possible. The
/// staged dir is USABLE from the moment it lands -- the roll's pre-roll checks
/// run `<bins>.next/flintctl` -- and becomes ARMED only here, immediately
/// before `upgrade` rolls the seats that will run it. Everything that can
/// abort a roll has already had its say by then, so an abort leaves the side
/// path inert instead of leaving the supervisor holding a version the fleet is
/// not running.
///
/// IT ASKS THE STAGED BINARY, not `--version-tag`. The tag is a label the
/// operator typed; the binary is what the fleet will run. Same reasoning as
/// `assert_cp_can_read_its_state`, and the same reason it is worth doing at
/// all: this is the last point where a wrong bundle costs nothing.
///
/// VERIFY EVERY HOST BEFORE MOVING ANY OF THEM. The failure worth ordering
/// against is the likely one -- a host that was never staged, or staged from a
/// different bundle -- and it is entirely knowable before the first rename. A
/// fleet half-swapped over THAT would be this command's own doing. A fleet
/// half-swapped because the fourth host's disk went read-only is not something
/// any ordering prevents, so the swap loop names the hosts it has already
/// armed rather than pretending the set is atomic.
fn activate_bins(inv: &Inventory, want: Option<&str>) {
    let next = staged_bins(&inv.bins);
    let prev = displaced_bins(&inv.bins);
    let runners = all_runners(inv);

    for r in &runners {
        let argv = vec![format!("{next}/flintctl"), "--build-version".to_string()];
        let got = match r.output(&argv) {
            Ok(out) if out.status.success() => {
                String::from_utf8_lossy(&out.stdout).trim().to_string()
            }
            Ok(out) => die(&format!(
                "no usable staged flintctl at {next} on {}: {} — run push-bins --stage first",
                r.label(),
                String::from_utf8_lossy(&out.stderr).trim()
            )),
            Err(e) => die(&format!("asking {next}/flintctl on {}: {e}", r.label())),
        };
        match want {
            Some(tag) if got != tag => die(&format!(
                "staged flintctl at {next} on {} reports {got}, not {tag} — refusing to \
                 arm a build this roll did not ask for",
                r.label()
            )),
            _ => eprintln!("  staged {got} on {}", r.label()),
        }
    }

    let mut armed: Vec<String> = Vec::new();
    for r in &runners {
        let argv = vec![
            "sh".to_string(),
            "-c".to_string(),
            SWAP_BINS_SH.to_string(),
            "sh".to_string(),
            inv.bins.clone(),
            next.clone(),
            prev.clone(),
        ];
        match r.output(&argv) {
            Ok(out) if out.status.success() => {
                eprintln!("  armed {} on {}", inv.bins, r.label());
                armed.push(r.label());
            }
            Ok(out) => die(&format!(
                "arming {} on {}: {}{}",
                inv.bins,
                r.label(),
                String::from_utf8_lossy(&out.stderr).trim(),
                partial(&armed)
            )),
            Err(e) => die(&format!(
                "arming {} on {}: {e}{}",
                inv.bins,
                r.label(),
                partial(&armed)
            )),
        }
    }
}

/// Name the hosts already armed when a swap fails part-way.
///
/// A bare failure here reads as "nothing happened", and the fleet it leaves is
/// the one thing the operator most needs told: some hosts spawn the new build
/// and the rest spawn the old one, which is precisely OPS-0259's state made
/// permanent. Saying which is the difference between a recovery and a search.
fn partial(armed: &[String]) -> String {
    if armed.is_empty() {
        return String::new();
    }
    format!(
        "\n  ALREADY ARMED, and still armed: {}\n  \
         Those hosts will spawn the staged build; the rest will not. Re-run \
         activate-bins once the cause is fixed — it is idempotent per host.",
        armed.join(", ")
    )
}

/// (Re-)sign the LEAF certs — the mesh cert (int) and the edge cert — from
/// the existing CA, fresh keypairs each time. Used at bootstrap and by
/// `rotate-certs` (ADR-0006 D4): overwriting int.crt/int.key in place makes
/// each component's hot-reload watcher pick up the new leaf, no restart. The
/// CA is untouched, so old and new leaves both verify during the roll.
/// 0600 on every private key in the certs dir, 0700 on the dir itself.
///
/// docs/security.md promises `certs/int.key` is "mode 0600, inside a
/// root-only statedir". Nothing set it. `cert_manifest` DECLARES the mode and
/// only `push_certs` applies it, and push_certs skips every non-remote
/// runner -- so the mode reached the copies on other hosts and never the
/// originals here. On a single-host deployment, which is what the AMI's
/// first-boot and the quickstart both produce, it reached nothing at all, and
/// every key was left at the umask: `-rw-r--r--`.
///
/// `ca.key` is the one that matters most and was never covered even on a
/// fleet, because it is deliberately not in the manifest -- the CA key stays
/// on the orchestrator and is pushed nowhere. Anyone who can read it can mint
/// a leaf the entire mesh trusts, since internal dials verify a fixed name
/// rather than a per-host identity.
///
/// A failure here is fatal rather than a warning. The alternative is writing
/// a world-readable CA key and printing the line that says we minted one,
/// which is the shape of every defect in docs/bugs that took longest to find.
fn harden_key_modes(d: &str) {
    use std::os::unix::fs::PermissionsExt;
    let entries = match std::fs::read_dir(d) {
        Ok(e) => e,
        Err(e) => die(&format!("reading {d} to secure its keys: {e}")),
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|s| s.to_str()) != Some("key") {
            continue;
        }
        if let Err(e) = std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)) {
            die(&format!("securing {}: {e}", p.display()));
        }
    }
    if let Err(e) = std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)) {
        die(&format!("securing {d}: {e}"));
    }
}

fn resign_leaves(d: &str, sh: &dyn Fn(&str), edge_sans: &[String]) {
    // THE KEY THIS NEEDS, CHECKED BEFORE ANYTHING IS TOUCHED.
    //
    // `rotate_certs` guards on ca.crt, which is the wrong file: signing needs
    // ca.key, and there are real boxes that hold one and not the other. Both
    // Flint ops boxes carry ca.crt + int.crt + int.key so the agent can dial
    // the mesh, and deliberately no ca.key — they are observers, not the
    // certificate authority.
    //
    // Run there before this guard existed, `rotate-certs` did the worst
    // available thing. Step one below overwrites int.key and succeeds; step
    // two needs ca.key and fails; the assert in `sh` panics. What is left is a
    // fresh private key beside the OLD certificate, which the hot-reload
    // watcher picks up within ~2s — so the box loses its mesh identity and
    // cannot dial the fleet to say so. Reproduced with openssl directly before
    // this was written: step 1 exit 0, step 2 exit 1, modulus mismatch.
    assert!(
        std::path::Path::new(&format!("{d}/ca.key")).exists(),
        "no CA private key at {d}/ca.key — this box holds the CA certificate \
         but cannot sign with it, so it is not where certs get rotated. \
         Rotating from here would replace the leaf KEY and then fail to \
         re-sign the leaf CERT, leaving a mismatched pair the watcher reloads."
    );

    // STAGED, then moved into place. The guard above closes the cause we know
    // about; staging closes the ones we do not — a full disk, an openssl that
    // is not there, a bad SAN in edge_sans — all of which used to leave a
    // half-rotated directory because every step wrote its final filename.
    //
    // The residual window is two renames rather than several seconds of
    // openssl, and renames within a directory are atomic per file. A watcher
    // that polls between the key and the cert still sees a mismatched pair;
    // it is microseconds instead of seconds, and the next poll is correct.
    // Closing that fully needs the components to load a single bundle, which
    // is a format change and not this fix.
    let stage = format!("{d}/.rotate");
    sh(&format!("rm -rf {stage} && mkdir -p {stage}"));
    sh(&format!(
        "openssl req -newkey rsa:2048 -nodes -keyout {stage}/int.key -out {stage}/int.csr \
         -subj /CN=flint-internal 2>/dev/null"
    ));
    // -CAserial is EXPLICIT, not left to -CAcreateserial's default. The default
    // is meant to be the CA path with .crt swapped for .srl, but LibreSSL (what
    // /usr/bin/openssl is on macOS) drops the directory and writes `.srl` into
    // the CURRENT DIRECTORY instead. Every bootstrap — every drill, every
    // quickstart — silently littered the repo root with a dotfile, and on a
    // real deployment it lands in whatever directory the operator happened to
    // be standing in. Naming the path removes the implementation difference.
    sh(&format!(
        "printf 'subjectAltName=DNS:flint-internal\\nextendedKeyUsage=serverAuth,clientAuth\\nbasicConstraints=CA:FALSE' > {stage}/ext.cnf && \
         openssl x509 -req -in {stage}/int.csr -CA {d}/ca.crt -CAkey {d}/ca.key \
         -CAcreateserial -CAserial {d}/ca.srl \
         -out {stage}/int.crt -days 365 -extfile {stage}/ext.cnf 2>/dev/null"
    ));
    sh(&format!(
        "openssl req -newkey rsa:2048 -nodes -keyout {stage}/edge.key -out {stage}/edge.csr \
         -subj /CN=flint-edge 2>/dev/null"
    ));
    sh(&format!(
        "printf 'subjectAltName={sans}\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE' > {stage}/edge-ext.cnf && \
         openssl x509 -req -in {stage}/edge.csr -CA {d}/ca.crt -CAkey {d}/ca.key \
         -CAcreateserial -CAserial {d}/ca.srl \
         -out {stage}/edge.crt -days 365 -extfile {stage}/edge-ext.cnf 2>/dev/null",
        sans = edge_san_list(edge_sans),
    ));
    mint_coproc_leaf(d, &stage, sh);

    // The mirror: the mesh leaf must KEEP clientAuth, or every internal dial
    // stops working. Same helper, opposite verdict — the pair is the point.
    let mesh = flint_tls::cert_eku(&format!("{stage}/int.crt"))
        .expect("mesh leaf unreadable/unparseable immediately after minting it");
    assert!(
        mesh.server_auth && mesh.client_auth,
        "mesh leaf must be serverAuth,clientAuth (got server_auth={}, client_auth={}); \
         without clientAuth every internal dial stops working.",
        mesh.server_auth,
        mesh.client_auth
    );

    // EVERY CHECK HAS PASSED; only now do these become the fleet's identity.
    //
    // The EKU asserts above used to run against the LIVE files, so a
    // wrong-EKU mint panicked with the bad certificate already in place and
    // already reloading. They read the staged copies now, which turns the same
    // assert from a post-mortem into a gate.
    for leaf in ["int", "edge", "coproc"] {
        sh(&format!(
            "mv {stage}/{leaf}.key {d}/{leaf}.key && mv {stage}/{leaf}.crt {d}/{leaf}.crt"
        ));
    }
    sh(&format!("rm -rf {stage}"));
    // Both callers land here: mint_certs (ca.key is already on disk by now)
    // and rotate_certs, which rewrites int.key under live traffic.
    harden_key_modes(d);
}

/// Mint the co-processor leaf into `stage`, signed by the CA in `d`, and
/// assert the EKU the mint produced. Shared by `resign_leaves` (bootstrap and
/// rotate-certs) and `ensure_coproc_leaf` (BUG-0217), so the security property
/// below is created in one place.
fn mint_coproc_leaf(d: &str, stage: &str, sh: &dyn Fn(&str)) {
    // The co-processor leaf (ADR-0010 step 1). SAN flint-internal like the mesh
    // leaf — the proxy verifies it on an internal dial at INTERNAL_SNI — but
    // `serverAuth` ONLY, no `clientAuth`. That absence IS the isolation
    // guarantee: a node's mutual-TLS verifier refuses a serverAuth-only leaf as
    // a client certificate, so a co-processor holding this leaf cannot dial the
    // mesh as a member. Nothing consumes it yet (the PROXYCHAN arm is step 2);
    // it is minted now because "a certificate and a test" is the whole of step
    // 1, and the mint is where the security property is either created or lost.
    sh(&format!(
        "openssl req -newkey rsa:2048 -nodes -keyout {stage}/coproc.key -out {stage}/coproc.csr \
         -subj /CN=flint-coproc 2>/dev/null"
    ));
    sh(&format!(
        "printf 'subjectAltName=DNS:flint-internal\\nextendedKeyUsage=serverAuth\\nbasicConstraints=CA:FALSE' > {stage}/coproc-ext.cnf && \
         openssl x509 -req -in {stage}/coproc.csr -CA {d}/ca.crt -CAkey {d}/ca.key \
         -CAcreateserial -CAserial {d}/ca.srl \
         -out {stage}/coproc.crt -days 365 -extfile {stage}/coproc-ext.cnf 2>/dev/null"
    ));

    // Assert the EKU the mint PRODUCED, not the recipe it was asked to run
    // (ADR-0010 D2: "the mint recipe becomes security-critical"). A co-processor
    // leaf accidentally minted by copying the mesh line above would serve
    // correctly and every server-side handshake would still pass, silently
    // keeping the clientAuth that must never be here. Fail the mint instead —
    // on bootstrap, on every rotate-certs, and on a leaf minted alone for a
    // fleet that lacked one (BUG-0217), since all three route through here.
    let coproc = flint_tls::cert_eku(&format!("{stage}/coproc.crt"))
        .expect("co-processor leaf unreadable/unparseable immediately after minting it");
    assert!(
        coproc.server_auth && !coproc.client_auth,
        "co-processor leaf minted with the WRONG EKU (server_auth={}, client_auth={}); \
         it must be serverAuth-ONLY. A clientAuth bit here is exactly the hole \
         ADR-0010 D2 exists to close — it would let a co-processor dial the mesh as a \
         member. Fix the coproc-ext.cnf line above; do not relax this assert.",
        coproc.server_auth,
        coproc.client_auth
    );
}

/// BUG-0217: give a fleet that declares a co-processor the leaf it is spawned
/// with, when the fleet has none.
///
/// A fleet bootstrapped before the leaf existed (public `2973016`, 2026-08-11)
/// has no `coproc.crt`, and `flintctl` spawns a co-processor with
/// `--internal-cert <statedir>/certs/coproc.crt` on a TLS fleet, so the seat
/// panics on the missing file and every `VEC.` command answers
/// -COPROCUNAVAIL. The playground was such a fleet: ADR-0050 step 4's three
/// inventory lines and `upgrade` would have started a seat that could not
/// run. The only other way to the leaf, `rotate-certs`, re-signs EVERY leaf,
/// the edge one included, and the playground's edge certificate was not
/// issued by the fleet's CA.
///
/// So this mints that one leaf, where the CA key is, and copies it to the
/// remote co-processor hosts only. The mesh and edge leaves are not touched.
/// Without a CA key here nothing is minted. `upgrade` (`refuse`) then stops
/// before a seat is touched if a co-processor would run on this host, which
/// could not start; `start`, which the supervisor runs to restart any dead
/// seat, only warns, so the other seats still come back.
fn ensure_coproc_leaf(inv: &Inventory, refuse: bool) {
    if !inv.tls || inv.coprocs.is_empty() {
        return;
    }
    let d = format!("{}/certs", inv.statedir);
    let have = |f: &str| std::path::Path::new(&format!("{d}/{f}")).exists();
    if have("coproc.crt") && have("coproc.key") {
        return;
    }
    if !have("ca.key") {
        let here = (0..inv.coprocs.len()).any(|i| !coproc_runner(inv, i).is_remote());
        let why = format!(
            "the inventory declares a co-processor and {d} has no co-processor leaf \
             (coproc.crt), nor the CA key to mint one, so a co-processor started here \
             cannot run. Run this from the host that bootstrapped the fleet, which holds \
             ca.key (BUG-0217)."
        );
        if refuse && here {
            die(&format!("{why} Nothing was changed."));
        }
        eprintln!("  WARNING: {why}");
        return;
    }
    let sh = |cmd: &str| {
        let ok = Command::new("sh")
            .args(["-c", cmd])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(ok, "cert step failed: {cmd}");
    };
    let stage = format!("{d}/.coproc-mint");
    sh(&format!("rm -rf {stage} && mkdir -p {stage}"));
    mint_coproc_leaf(&d, &stage, &sh);
    sh(&format!(
        "mv {stage}/coproc.key {d}/coproc.key && mv {stage}/coproc.crt {d}/coproc.crt && rm -rf {stage}"
    ));
    harden_key_modes(&d);
    for i in 0..inv.coprocs.len() {
        let r = coproc_runner(inv, i);
        if !r.is_remote() {
            continue;
        }
        for (f, mode) in [("coproc.crt", "644"), ("coproc.key", "600")] {
            if let Err(e) = r.send_file(&format!("{d}/{f}"), &format!("{d}/{f}"), mode) {
                die(&format!("distributing {f} to {}: {e}", r.label()));
            }
        }
    }
    eprintln!(
        "  minted the co-processor leaf, which this fleet lacked (BUG-0217); no other leaf changed"
    );
}

/// The edge cert's SAN list: loopback always, plus every `edge-san` entry —
/// IPs as IP: entries, everything else as DNS:.
fn edge_san_list(extra: &[String]) -> String {
    let mut sans = vec!["IP:127.0.0.1".to_string(), "DNS:localhost".to_string()];
    for e in extra {
        let e = e.trim();
        if e.is_empty() {
            continue;
        }
        if e.parse::<std::net::IpAddr>().is_ok() {
            sans.push(format!("IP:{e}"));
        } else {
            sans.push(format!("DNS:{e}"));
        }
    }
    sans.join(",")
}

/// `flintctl rotate-certs`: re-sign the leaf certs from the CA in place; the
/// running components' TLS watchers reload within a poll. No restart, no CA
/// change (CA rotation stays a runbook).
fn rotate_certs(inv: &Inventory) {
    let d = format!("{}/certs", inv.statedir);
    assert!(
        std::path::Path::new(&format!("{d}/ca.crt")).exists(),
        "no CA at {d}/ca.crt — is this a `tls on` cluster?"
    );
    // And the key, which is the one signing actually needs. Checked here as
    // well as in resign_leaves so this message names the COMMAND the operator
    // ran while the other names the step. An ops box holds ca.crt and no
    // ca.key on purpose.
    assert!(
        std::path::Path::new(&format!("{d}/ca.key")).exists(),
        "no CA private key at {d}/ca.key — this box can verify the fleet's certs \
         but cannot sign new ones. Rotate from the box that bootstrapped the \
         cluster; rotating here would break this box's own mesh identity."
    );
    let sh = |cmd: &str| {
        let ok = Command::new("sh")
            .args(["-c", cmd])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(ok, "cert step failed: {cmd}");
    };
    resign_leaves(&d, &sh, &inv.edge_sans);
    println!("re-signed mesh + edge leaf certs from the CA; components hot-reload within ~2s");
}

/// Proxy liveness: does it ANSWER, through its own front door.
///
/// This used to fall back to a bare `TcpStream::connect` on a client-TLS
/// fleet, under the reasoning that "flintctl is not an edge client — real
/// encrypted traffic is verified by the drills". That stopped being true
/// when `verify --probe` learned to speak the edge (#102), and the fallback
/// was measuring the wrong thing in the meantime: a TCP accept proves
/// something holds the port, not that a proxy serves. An edge whose cert had
/// expired, whose TLS handshake failed, or which was wedged short of RESP
/// read as UP.
///
/// That mattered because FIVE of the six callers ask "is it serving":
/// `verify`'s `proxy up` assertion, both `status` renderings, `roll_edge`'s
/// "did not serve after the binary swap", and `start`'s wait-for-ready. On a
/// TLS-edge fleet every one of them was answering the weaker question, so
/// `roll_edge` could accept a proxy that had never served.
///
/// The sixth caller — `start` deciding whether to spawn — is the reason to
/// be careful rather than the reason not to fix it. It is left on this same
/// predicate deliberately: if a proxy holds the port but will not answer,
/// `start` SHOULD notice and say so, which is what it already did on every
/// plaintext fleet. Making the two fleet kinds agree is the point.
///
/// PROXYSTATS answers a Bulk when ungated; once the CP pushes an admin
/// digest (ADR-0006 D4) it answers -NOAUTH pre-auth. EITHER proves the proxy
/// is up and serving — only a failure to get a reply means down.
fn proxy_up(inv: &Inventory, i: usize) -> bool {
    // Resolved here rather than by the caller: passing an address in is what
    // let the BIND address reach the liveness check in the first place.
    let proxy = &proxy_dial(inv, i);
    let tls = edge_tls_client(inv);
    // ASK AS THE OPERATOR WHEN THE TOKEN IS KNOWN (BUG-0264). The -NOAUTH
    // below proves the proxy is up, but the proxy counts it as a refused
    // operator command: `flint_proxy_admin_denied_total`, errors{NOAUTH} and
    // the throttled "operator command REFUSED" line, all of which exist to
    // show someone probing the operator surface of a public port (ops
    // OPS-0163). `status`, `verify` and `start` (the supervisor's, every
    // minute) each refused once per proxy: 2,641 a day on the playground on
    // 2026-10-15, the whole of both counters, so a real probe was invisible.
    // Presented the way `proxystats_field` already does. A WRONGPASS means
    // the proxy holds an older digest than the CP (a rotation in flight), so
    // it falls through to the pre-auth probe, which still proves it serving.
    // Any other answer is the same verdict the pre-auth probe would reach:
    // LOADING (BUG-0211) or no reply is not up.
    if let Some(tok) = liveness_admin_token(inv) {
        match call_seq_on(
            proxy,
            &tls,
            &[&["AUTH", tok.as_str()], &["PROXYSTATS"]],
            Duration::from_millis(1500),
            inv.client_tls,
        ) {
            Ok(Value::Bulk(_)) => return true,
            Err(e) if is_wrongpass_error(&e.to_string()) => {}
            _ => return false,
        }
    }
    match call_seq_on(
        proxy,
        &tls,
        &[&["PROXYSTATS"]],
        Duration::from_millis(1500),
        inv.client_tls,
    ) {
        Ok(Value::Bulk(_)) => true,
        // -NOAUTH PROVES THE PROXY IS SERVING: only a live proxy that has
        // received the CP's admin digest can refuse this way (ADR-0006 D4).
        //
        // It arrives as Err, not Ok(Value::Error). `call_seq_on` turns any
        // RESP error into an io::Error, so the `Ok(Value::Error(..))` arm
        // this replaces was DEAD CODE from the moment proxy_up moved off
        // `call` — which returned the error as a value. Every fleet with an
        // admin token then read its own proxy as down: bootstrap failed,
        // `status` said DOWN, and `roll_edge` aborted the upgrade. The
        // playground was untouched only because its inventory sets no
        // admin-token, so its proxy answers with a Bulk.
        //
        // Matched on the message because that is the only place the error
        // survives; `is_noauth_error` exists so the shape is testable
        // without a live proxy.
        Err(e) if is_noauth_error(&e.to_string()) => true,
        _ => false,
    }
}

/// What a proxy answers PROXYSTATS, for a message that must say why it is
/// not up. A CP-fed proxy without its first snapshot answers LOADING
/// (BUG-0211), which `proxy_up` rightly reads as not up.
fn proxy_probe_error(inv: &Inventory, i: usize) -> String {
    match call_seq_on(
        &proxy_dial(inv, i),
        &edge_tls_client(inv),
        &[&["PROXYSTATS"]],
        Duration::from_millis(1500),
        inv.client_tls,
    ) {
        Ok(_) => "PROXYSTATS, now".into(),
        Err(e) => e.to_string(),
    }
}

/// Does this transport error carry a RESP `-NOAUTH` reply?
///
/// Separated from [`proxy_up`] purely so it can be tested: the branch it
/// guards was silently unreachable for two releases, and a predicate with
/// no test is how that happened twice.
fn is_noauth_error(msg: &str) -> bool {
    msg.trim_start_matches('-')
        .trim_start()
        .starts_with("NOAUTH")
}

/// Does this transport error carry a RESP `-WRONGPASS` reply? The proxy's
/// answer to an admin token it holds no digest for (BUG-0264).
fn is_wrongpass_error(msg: &str) -> bool {
    msg.trim_start_matches('-')
        .trim_start()
        .starts_with("WRONGPASS")
}

/// The token [`proxy_up`] presents, looked up at most ONCE per process and
/// fleet, failures included (BUG-0264).
///
/// [`admin_token`] does not memoise a failure, on purpose: `upgrade` must
/// re-ask after it restarts the CP. A liveness check is the wrong place to
/// pay that. `start` polls `proxy_up` every 150 ms against a 10 s deadline,
/// and on a Raft CP that is down a failed lookup spends its whole rotation
/// budget (about 8 s), so re-asking per poll would turn "the CP is down" into
/// "the proxy never came up". Nothing here depends on the token: without one
/// the pre-auth probe answers exactly as it did before, at the cost of one
/// counted refusal. So a failure is remembered as "no token" for the rest of
/// the process. Keyed on the CP addresses, like `admin_token`, so unit tests
/// sharing a process do not hand each other's fleets an answer.
fn liveness_admin_token(inv: &Inventory) -> Option<String> {
    type Memo = std::collections::HashMap<String, Option<String>>;
    static MEMO: std::sync::OnceLock<std::sync::Mutex<Memo>> = std::sync::OnceLock::new();
    let key = cp_dial_all(inv);
    let memo = MEMO.get_or_init(Default::default);
    if let Ok(m) = memo.lock()
        && let Some(hit) = m.get(&key)
    {
        return hit.clone();
    }
    let got = admin_token(inv).ok().flatten();
    if let Ok(mut m) = memo.lock() {
        m.insert(key, got.clone());
    }
    got
}

fn start_pair_nodes(inv: &Inventory, pair: &[String], gi: usize) {
    let d = &inv.statedir;
    let cp = cp_dial(inv, 0);
    let tls = tls_client(inv);
    // The fleet's OWN view of who is master outranks inventory order. After a
    // failover the promoted node is the file's pair[1]; starting the dead
    // pair[0] bare would boot an ex-master claiming the lineage — the
    // controller fences it (no split-brain), but the pair then sits degraded
    // forever: a fenced replica that never resyncs, writes THROTTLED below
    // min-replicas. So ask the live members first, and only fall back to
    // inventory order when nobody is up (a cold start of the whole pair).
    let roles: Vec<Option<String>> = pair.iter().map(|a| info_field(a, &tls, "role:")).collect();
    let live_master = pair
        .iter()
        .zip(&roles)
        .find(|(_, r)| r.as_deref() == Some("master"))
        .map(|(a, _)| a.clone());
    for (i, addr) in pair.iter().enumerate() {
        let port = port_of(addr);
        // A live seat keeps its process; respawning it would lose the port
        // race AND overwrite its pidfile with the corpse's pid, so every
        // later stop/kill through that pidfile would aim at nothing.
        //
        // `role:loading` lands here too, and that is the point: since #176 a
        // seat SAYS it is coming up instead of leaving the question to a
        // failed dial. Note it says so about ITSELF, over the wire, which is
        // the one report that works when this flintctl and that seat are on
        // different machines.
        if let Some(role) = &roles[i] {
            eprintln!("  {} already up ({role})", node_seat_name(port));
            continue;
        }
        // Below the dial there is still a real window: from exec until the
        // listener binds, a starting seat has a live process and a closed
        // port, and reads exactly like a dead one.
        //
        // Treating that as absent is destructive here rather than merely
        // wasteful: the branch below WIPES the data dir before respawning,
        // so a `start` issued while a node is coming up deletes the work in
        // progress. Run on an interval it never converges. A supervise timer
        // did exactly that to the playground's replica — four restarts in
        // four minutes, never serving, healthy again the moment one `start`
        // ran alone (docs/bugs/0004-start-replaces-a-starting-seat.md). That
        // window used to be the whole full sync; #176 cut it to the
        // milliseconds before the bind, and this guard is what covers what
        // is left.
        //
        // So: a seat with a process is this seat's, and `start` leaves it
        // be. If it is genuinely wedged rather than starting, that is what
        // `stop` then `start` is for — an operator decision, not one made
        // once a minute by a timer that cannot tell the difference.
        if seat_alive(
            &runner_for(inv, addr),
            "flint-server",
            &node_data_dir(d, port),
        ) {
            eprintln!(
                "  {} STARTING (process up, not serving yet) — left alone",
                node_seat_name(port)
            );
            continue;
        }
        let replica_of = match &live_master {
            // Dead seat rejoining a live lineage: same contract as roll_node —
            // its replication cursor may be an ex-master's and its suffix may
            // have diverged, so it must not tail from its data as-is. The
            // MARKER (not a wipe, #187) leaves the decision to the server:
            // rewind to a local snapshot the master vouches for (cheap, and
            // what keeps the failover RTO independent of dataset size), or
            // discard and full-sync when no safe snapshot exists — the exact
            // behaviour the wipe used to force every time.
            Some(m) => {
                if let Err(e) = mark_reseed_node(
                    inv,
                    &runner_for(inv, addr),
                    port,
                    &format!("superseded copy rejoining the lineage held by {m}"),
                ) {
                    die(&format!(
                        "marking {} for re-seed before rejoin: {e}",
                        node_seat_name(port)
                    ));
                }
                Some(m.clone())
            }
            None if i > 0 => Some(pair[0].clone()),
            None => None,
        };
        let mut args = vec![
            "--port".to_string(),
            port.to_string(),
            // Reachable from the other host of the pair, not just this one.
            "--bind".into(),
            host_of(addr).to_string(),
            "--engine".into(),
            "rocks".into(),
            "--data-dir".into(),
            node_data_dir(d, port),
            "--journal".into(),
            cp.clone(),
        ];
        if let Some(m) = replica_of {
            args.extend(["--replica-of".into(), m]);
        }
        // Where THIS pair's masters snapshot on this host (the controller's
        // FLINTSNAPSHOT cadence writes {snapshot-root}/g{i} locally on
        // whichever member is master). A marked seat rewinds from here.
        args.extend(["--rewind-snaps".into(), format!("{d}/snaps/g{gi}")]);
        args.extend(internal_args(inv));
        args.extend(node_tuning_args(inv, pair.len() > 1));
        spawn_node(inv, addr, &args, &[]);
        // The master must be up before its replicas dial in.
        if i == 0 && live_master.is_none() {
            std::thread::sleep(Duration::from_millis(700));
        }
    }
    reconcile_cold_start(inv, pair, &tls, live_master.is_none());
}

/// After a COLD start, check that inventory order was actually right.
///
/// The loop above falls back to position when nothing is up: `pair[0]` is
/// started bare and the rest get `--replica-of pair[0]`. If the pair last
/// failed over, the durable roles are the reverse of that — and a node's
/// manifest outranks the flag, correctly, because a flag must never be able
/// to demote a master holding the newest data. The two safety rules compose
/// into a fleet that replicates nothing:
///
///   `pair[0]`, durable replica, started bare  -> replica of NOBODY
///   `pair[1]`, durable master, given the flag -> "ignoring --replica-of"
///
/// and `status` looks structurally fine — both up, roles coherent, epochs
/// agreed. Only `live_replicas 0` gives it away. Seen on the playground:
/// a `stop`/`start` for an unrelated address change left the pair with no
/// replication and no error, on a fleet that had failed over weeks earlier.
///
/// So once the seats are serving, ask them who is master and repair if the
/// answer is not `pair[0]`. Costs one extra probe on the common path, where
/// the assumption holds and nothing is rolled.
fn reconcile_cold_start(
    inv: &Inventory,
    pair: &[String],
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    was_cold: bool,
) {
    if !was_cold || pair.len() < 2 {
        return;
    }
    // WAIT UNTIL EVERY MEMBER IS SERVING, NOT MERELY ANSWERING (BUG-0174).
    //
    // This used to poll `role:` and stop as soon as every member returned
    // SOMETHING. But a node answers FLINTINFO from inside its load (#176)
    // with `role:loading` and `loading:1`, and `Some("loading")` satisfied
    // that exit. So a master still loading its dataset read as "no master",
    // this function gave up, and the pair was left exactly as the comment
    // above describes: `pair[0]` a replica of NOBODY, `status` healthy, one
    // copy. The controller could not rescue it — decision-only, it picks
    // the legitimate master, and there was one. It went unnoticed because
    // `cold_start_roles` seeds 200 keys, which load before the probe; a real
    // dataset does not, so production hit this on cold starts of failed-over
    // pairs that the drill almost never did.
    //
    // `wait_pong` is the existing readiness test and keys on `loading:1`,
    // which the server names as the field every consumer keys on — and it
    // already reads a pre-#176 node (no such field) as ready, so a rolling
    // upgrade is unaffected. The budget is `node_ready_budget`: the comment
    // here always said "the same budget the rest of `start` gives a seat",
    // while the loop hardcoded 10 s against start's 15 s. Now it is the same.
    let budget = node_ready_budget(inv);
    let mut unready: Vec<&String> = Vec::new();
    for a in pair {
        if !wait_pong(a, tls, budget) {
            unready.push(a);
        }
    }
    if !unready.is_empty() {
        // Not ready inside the budget: the roles are not decided, so neither
        // is the master, and re-seeding against a guess could wipe the member
        // holding the newest data. Refuse — but SAY what that leaves.
        eprintln!(
            "  WARNING: {} still loading after {}s, so the pair's master cannot be decided and it is NOT being repaired.",
            unready
                .iter()
                .map(|a| a.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            budget.as_secs()
        );
        eprintln!(
            "           If this pair had failed over, it may now be replicating NOTHING while `status` shows it healthy — check `live_replicas`, and raise `node-ready-s` for a large dataset."
        );
        return;
    }
    let roles: Vec<Option<String>> = pair.iter().map(|a| info_field(a, tls, "role:")).collect();
    let Some(master) = pair
        .iter()
        .zip(&roles)
        .find(|(_, r)| r.as_deref() == Some("master"))
        .map(|(a, _)| a.clone())
    else {
        // Every member is serving and none is master: a genuine absence of
        // lineage, not a load still in progress. Re-seeding blind against no
        // lineage would be worse than leaving it visible — so leave it, but
        // make it visible. This used to say "left for the controller", which
        // was not true: a decision-only controller attaches nobody. It also
        // does not claim that NOTHING will repair it: an armed ops agent
        // detects this state from the master's `live_replicas:0` and pages, and
        // arming `ReattachReplica` would make it repair it. That is another
        // component's configuration, so this says only what `start` knows.
        eprintln!(
            "  WARNING: every member of the pair is serving and none is master after cold start — the pair is NOT replicating, and `start` is not repairing it."
        );
        return;
    };
    if master == pair[0] {
        return;
    }
    eprintln!(
        "  durable roles disagree with inventory order: {master} is master, not {}",
        pair[0]
    );
    for addr in pair.iter().filter(|a| **a != master) {
        eprintln!("  re-seeding {addr} as a replica of {master}");
        if let Err(e) = roll_node(inv, addr, &master, &[], &None, Rejoin::Reseed) {
            die(&format!("re-seeding {addr} onto {master}: {e}"));
        }
    }
}

/// Argument builders, one per fleet role.
///
/// These exist so `start` and `upgrade` cannot construct a process
/// differently: an upgrade that respawns the proxy with a subtly different
/// argv is a config change disguised as a version bump, and it would show up
/// as behaviour nobody chose. One builder, two callers.
/// One CP call that FOLLOWS THE LEADER. A single-seat CP never redirects and
/// this is exactly `call`. A Raft follower answers `-LEADER <addr>`; during
/// an election every seat answers "no leader elected yet". Mutating through
/// `call(&inv.cp[0], ...)` therefore breaks the moment seat 1 is not the
/// leader — which after the FIRST leader failover is the steady state, and
/// the failure would read as "the CP rejected the command" rather than as
/// mis-routing. Every flintctl CP call goes through here so that cannot
/// happen; the hop/retry budget is small because elections settle in
/// hundreds of milliseconds.
fn call_cp(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    args: &[&str],
) -> std::io::Result<Value> {
    let seats: Vec<String> = (0..inv.cp.len()).map(|i| cp_dial(inv, i)).collect();
    let mut target = seats[0].clone();
    let mut last: std::io::Result<Value> = Err(std::io::Error::other("unreached"));
    for attempt in 0..24 {
        // Patience on EVERY retry path, not only "no leader": right after a
        // leader dies, survivors keep advertising the DEAD seat until the
        // election converges, so a redirect can point at a corpse. The first
        // version slept only on "no leader elected" and burned its whole
        // attempt budget ping-ponging stale redirects inside the election
        // window — found by ctl_cpha_drill killing the leader.
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(350));
        }
        last = call(&target, tls, args);
        match &last {
            Ok(Value::Error(e)) if e.starts_with("LEADER ") => {
                target = e["LEADER ".len()..].trim().to_string();
            }
            Ok(Value::Error(e)) if e.contains("no leader elected") => {}
            // A dead seat: rotate to the next one rather than giving up —
            // with a single seat this falls through and returns the error.
            Err(_) if seats.len() > 1 => {
                let pos = seats.iter().position(|a| *a == target).unwrap_or(0);
                target = seats[(pos + 1) % seats.len()].clone();
            }
            _ => return last,
        }
    }
    last
}

/// The seat name for CP `i` — `cp` alone, `cp-n1..N` for a Raft group.
///
/// ONE definition, because this is a pidfile name and two spellings of it
/// means one caller stopping a seat the other never started. `roll_edge`
/// used the literal "cp" against a three-seat fleet: `stop_seat` looked for
/// `cp.pid`, found nothing, reported the process already gone, and then
/// failed `wait_port_free` because the real `cp-n1` was alive and holding
/// the port. The abort read "port still bound after the process was gone",
/// which is exactly what it looks like when you kill the wrong thing.
fn cp_seat_name(inv: &Inventory, i: usize) -> String {
    if inv.cp.len() == 1 {
        "cp".to_string()
    } else {
        format!("cp-n{}", i + 1)
    }
}

/// The single-seat CP state dir. ONE SPELLING, here, because `launch` has to
/// ask whether it exists independently of what the inventory currently says —
/// which `cp_seat_state` cannot answer, since its whole job is to follow the
/// seat count (BUG-0145). `seat_names_drill` caught the hand-spelled copy.
fn cp_state_single(statedir: &str) -> String {
    format!("{statedir}/cp-state")
}

/// The Raft CP state dir for seat `i`. Same reason as `cp_state_single`.
fn cp_state_raft(statedir: &str, i: usize) -> String {
    format!("{statedir}/cp-state-n{}", i + 1)
}

/// The state dir for CP seat `i`, matching `cp_seat_args`.
fn cp_seat_state(inv: &Inventory, i: usize) -> String {
    let d = &inv.statedir;
    if inv.cp.len() == 1 {
        cp_state_single(d)
    } else {
        cp_state_raft(d, i)
    }
}

/// Arguments for CP seat `i`. One `cp` line in the inventory is the
/// single-node CP, unchanged. THREE lines are a Raft group: node ids are
/// 1-based inventory order, the raft port is the client port + 10 (the
/// controlplane_ha drill's convention, now a flintctl contract — open it in
/// the security group), and each seat gets its own state dir so co-located
/// drill seats cannot share one.
fn cp_seat_args(inv: &Inventory, i: usize) -> Vec<String> {
    let seat = &inv.cp[i];
    let mut args = vec![
        "--port".to_string(),
        port_of(seat).to_string(),
        // Bind the address the inventory tells everyone else to dial. On a
        // loopback fleet this is 127.0.0.1 and nothing changes; on a fleet
        // with real addresses it is the difference between a control plane
        // and an unreachable process.
        "--bind".into(),
        host_of(seat).to_string(),
        // cp_seat_state, not a second copy of its rule. This function and that
        // one have to agree exactly -- the liveness probe matches the `--state`
        // token spelled HERE -- and the way they stop agreeing is one of them
        // being edited. Same argument as cp_seat_name, one field over.
        "--state".into(),
        cp_seat_state(inv, i),
    ];
    if inv.cp.len() > 1 {
        let peers = inv
            .cp
            .iter()
            .enumerate()
            .map(|(j, a)| format!("{}={}:{}", j + 1, host_of(a), port_of(a) + 10))
            .collect::<Vec<_>>()
            .join(",");
        let clients = inv
            .cp
            .iter()
            .enumerate()
            .map(|(j, a)| format!("{}={a}", j + 1))
            .collect::<Vec<_>>()
            .join(",");
        args.extend([
            "--raft".into(),
            "--node-id".into(),
            (i + 1).to_string(),
            "--raft-port".into(),
            (port_of(seat) + 10).to_string(),
            "--peers".into(),
            peers,
            "--client-addrs".into(),
            clients,
        ]);
    }
    args.extend(internal_args(inv));
    if inv.placed_tenants {
        args.push("--placed-tenants".into());
    }
    if let Some(tok) = &inv.admin_token {
        // ADR-0006 D4: the admin token lives in the CP and is pushed to
        // proxies as a digest; rotate it later with `flintctl rotate-admin`.
        args.extend(["--admin-token".to_string(), tok.clone()]);
    }
    args
}

fn proxy_args(inv: &Inventory, i: usize) -> Vec<String> {
    let proxy = &inv.proxies[i];
    // The inventory addr's HOST is the bind address (0.0.0.0 serves external
    // clients — the marketplace shape; 127.0.0.1 stays the loopback default).
    //
    // The ADVERTISE address is the proxy's IDENTITY, and identity has exactly
    // one definition — proxy_dial. Three places used to compute it separately:
    // here, bootstrap's CPADDPROXY, and verify's declared list. Two of them
    // said "advertise else BIND", which on a fleet where the proxy has its own
    // machine means the useless `0.0.0.0:7379`, and the third said proxy_dial.
    // A 7-host bootstrap then came up completely healthy and failed its own
    // verify: `["0.0.0.0:7379"] registered but not in the inventory` alongside
    // `["172.31.64.235:7379"] declared but never registered` — the same seat,
    // under two names. #103 was this failure in another costume.
    let bind_host = proxy
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or("127.0.0.1");
    let advertise = proxy_dial(inv, i);
    let mut args = vec![
        "--port".to_string(),
        port_of(proxy).to_string(),
        "--bind".to_string(),
        bind_host.to_string(),
        "--control-plane".into(),
        // ALL seats, comma-joined: the proxy rotates to the next on watch
        // failure, so no single CP host's loss can stop snapshot delivery.
        // Each proxy STARTS at a different seat (rotation of the list) so
        // steady-state watch load also spreads.
        {
            let n = inv.cp.len();
            (0..n)
                .map(|k| cp_dial(inv, (i + k) % n))
                .collect::<Vec<_>>()
                .join(",")
        },
        "--advertise".into(),
        advertise,
    ];
    args.extend(internal_args(inv));
    args.extend(proxy_tuning_args(inv));
    if let Some(families) = families_arg(inv) {
        args.extend(["--families".to_string(), families]);
        // The CALLBACK half of ADR-0010 D6. A family command's durable write
        // goes co-processor -> PROXYCHAN -> this proxy's EDGE, so the
        // co-processor has to be handed a reachable edge address; the proxy
        // refuses to mint a channel without one and every VEC.* answers
        // -COPROCUNAVAIL. It cannot be derived from the accept socket (the
        // inbound peer is not an edge), which is why it is a flag — and
        // `advertise` is already exactly this address: the proxy's identity
        // IS its edge.
        args.extend(["--edge-advertise".to_string(), proxy_dial(inv, i)]);
    }
    if inv.client_tls {
        // ADR-0006 D2: the packaged default is an encrypted front door.
        args.extend([
            "--tls-cert".to_string(),
            format!("{}/certs/edge.crt", inv.statedir),
            "--tls-key".to_string(),
            format!("{}/certs/edge.key", inv.statedir),
        ]);
    }
    args
}

fn agent_args(inv: &Inventory) -> Option<Vec<String>> {
    let agent = inv.agent.as_ref()?;
    let d = &inv.statedir;
    let mut args = vec![
        "--control-plane".to_string(),
        cp_dial(inv, 0),
        "--metrics-port".into(),
        port_of(agent).to_string(),
        // The host half of `agent <addr>` used to be parsed and dropped, so
        // an inventory naming a routable address still got a loopback
        // listener and said nothing about it. Honour the whole address: an
        // off-box scraper cannot reach 127.0.0.1, and the operator's fix
        // was to edit the line that already existed.
        "--metrics-bind".into(),
        host_of(agent).to_string(),
        "--journal".into(),
        format!("{d}/shadow.jsonl"),
    ];
    if let Some(cap) = inv.capacity_bytes {
        args.extend(["--node-capacity-bytes".into(), cap.to_string()]);
    }
    if let Some(billing) = &inv.billing {
        args.extend(["--billing".to_string(), billing.clone()]);
        if let Some(days) = inv.billing_retain_days {
            args.extend(["--billing-retain-days".into(), days.to_string()]);
        }
    }
    // Edge trust for the agent's own PROXY* dials — the agent is a SEPARATE
    // consumer of the edge and has to be told, which is the whole hazard
    // `edge_trust_path` exists to contain. (This comment had drifted onto
    // the billing block above it, so the one line documenting the hazard was
    // attached to unrelated code.)
    if inv.client_tls {
        args.extend(["--edge-ca".into(), edge_trust_path(inv)]);
    }
    // ops ADR-0050 D2: each vector co-processor, so the agent reports how
    // full its index is against the overall cap. Dialled over the mesh with
    // the internal args below, the listener a co-processor serves FLINTINFO
    // on. A wildcard address is refused at parse time (BUG-0140), so this is
    // always dialable. An agent older than the flag ignores it: it reads the
    // flags it asks for, and refuses only a bare leading word.
    for (_, addr) in &inv.coprocs {
        args.extend(["--coproc".into(), addr.clone()]);
    }
    // ADR-0011's D8 amendment: the backup schedule's status port, so the
    // agent pages when the newest set proven restorable is older than its
    // bound. Only when a backup seat runs: a port nothing serves would read
    // as a dark seat and page. Ignored by an agent older than the flag, as
    // `--coproc` is.
    if inv.backup_to.is_some()
        && let Some(addr) = &inv.backup_listen
    {
        args.extend(["--backup".into(), addr.clone()]);
    }
    args.extend(internal_args(inv));
    Some(args)
}

/// DO NOT ADD `--recover-nodes` HERE without reading
/// docs/bugs/0025-recovery-completes-a-flip-onto-a-destination-that-never-imported.md.
///
/// Its absence looks like an oversight and is currently the only thing keeping
/// a data-loss path shut. `recover_migrations` is gated on a non-empty
/// recover-nodes list, and its rule for a frozen source — "the destination's
/// Importing record is gone, therefore the destination owns the slot,
/// therefore complete the flip" — is an inference from an absence that THREE
/// different situations write, two of them the same function call. Completing
/// the flip makes the source purge every row of the slot.
///
/// Measured: an acked write present on the source and absent on the
/// destination is gone from both nodes within seconds, with the controller
/// logging success and slot_cutover_recovery_drill.sh still passing (it
/// asserts the source redirects, and never reads a key from the destination).
///
/// BUG-0024's fix list recommends making a rolled-back cutover unfreeze the
/// source. Do that from the DESTINATION, which knows it aborted — it can call
/// FLINTSLOTABORT itself. The controller only infers, and this is the wrong
/// place to act on an inference. Enabling recovery is safe once it observes
/// the destination instead of deducing it; tools/gates.sh asserts this line
/// stays out until then.
fn controller_args(inv: &Inventory) -> Vec<String> {
    let pairs_spec = inv
        .pairs
        .iter()
        .map(|p| p.join(","))
        .collect::<Vec<_>>()
        .join(";");
    let d = &inv.statedir;
    let mut args = vec![
        "--pairs".to_string(),
        pairs_spec,
        "--id".into(),
        "ctl".into(),
        // RTO timing knobs — inventory-tunable (config edit + restart).
        "--poll-ms".into(),
        inv.ctl_poll_ms.unwrap_or(100).to_string(),
        "--confirm".into(),
        inv.ctl_confirm.unwrap_or(3).to_string(),
        "--journal".into(),
        cp_dial(inv, 0),
        "--snapshot-root".into(),
        format!("{d}/snaps"),
        // Option B: cutovers commit ownership truth to the CP.
        "--commit-cp".into(),
        cp_dial(inv, 0),
    ];
    // BUG-0142. Passed only when the inventory asks, so an inventory that says
    // nothing gets exactly what it got before: no deadband, hence no planner.
    if let Some(d) = inv.rebalance_deadband {
        args.extend(["--rebalance-deadband".to_string(), d.to_string()]);
    }
    if inv.rebalance_execute {
        args.push("--rebalance-execute".to_string());
    }
    args.extend(internal_args(inv));
    args
}

/// The backup seat's argv (ADR-0011 D8), None unless `backup-to` is set.
///
/// The pair LIST goes through verbatim — the seat asks each pair which
/// member is master at run time, so a failover between backups needs no
/// reroll. A pair-set change does (see the expand/decommission sites),
/// exactly as the controller does.
fn backup_args(inv: &Inventory) -> Option<Vec<String>> {
    let to = inv.backup_to.as_ref()?;
    let d = &inv.statedir;
    let pairs_spec = inv
        .pairs
        .iter()
        .map(|p| p.join(","))
        .collect::<Vec<_>>()
        .join(";");
    // Seat 0's state dir, whatever it is called at this seat count —
    // `cp_seat_state` owns that, and this had its own copy of the same
    // if/else until 2026-09-14. Seat 1 by choice, not by accident: the file
    // is Raft-replicated, so its copy is as legitimate as any, and the
    // manifest records which one was taken.
    let cp_state = cp_seat_state(inv, 0);
    let mut args = vec![
        "schedule".to_string(),
        "--pairs".into(),
        pairs_spec,
        "--cp-state".into(),
        cp_state,
        "--to".into(),
        to.clone(),
        "--every".into(),
        inv.backup_every.clone().unwrap_or_else(|| "24h".into()),
        // Its OWN snapshot root, never the controller's: FLINTSNAPSHOT
        // repoints <root>/LATEST and spare-restore seeds from whatever
        // LATEST names.
        "--snap-root".into(),
        format!("{d}/backup-snaps"),
        "--status-file".into(),
        format!("{d}/logs/backup-status"),
    ];
    if let Some(v) = &inv.backup_verify_every {
        args.extend(["--verify-every".into(), v.clone()]);
    }
    if let Some(v) = &inv.backup_rehearse_every {
        args.extend(["--rehearse-every".into(), v.clone()]);
    }
    if let Some(k) = inv.backup_keep {
        args.extend(["--keep".into(), k.to_string()]);
    }
    if inv.tls {
        args.extend(["--tls".into(), format!("{d}/certs")]);
    }
    // ADR-0011's D8 amendment: a failure streak's start and end go to the
    // journal, where the daily review reads, and the age an alert reads is
    // served on the status port when the inventory names one.
    if !inv.cp.is_empty() {
        args.extend(["--journal".into(), cp_dial(inv, 0)]);
    }
    if let Some(addr) = &inv.backup_listen {
        args.extend(["--listen".into(), addr.clone()]);
    }
    Some(args)
}

fn start_backup(inv: &Inventory) {
    if let Some(args) = backup_args(inv) {
        spawn(inv, &backup_runner(inv), "backup", "flint-backup", &args);
    }
}

fn start_controller(inv: &Inventory) {
    spawn(
        inv,
        &controller_runner(inv),
        "controller",
        "flint-controller",
        &controller_args(inv),
    );
}

/// First-time bring-up: mint certs, spawn, REGISTER the topology.
fn bootstrap(inv: &Inventory) {
    launch(inv, true);
}

/// Reboot path (idempotent boot, marketplace first-boot re-runs): spawn
/// every process against EXISTING state — no cert minting, no registry
/// writes (CPADDPAIR/CPADDPROXY append; re-running them would duplicate
/// topology). The CP state file, node data dirs, and certs carry the
/// fleet's memory.
fn start(inv: &Inventory) {
    launch(inv, false);
}

fn launch(inv: &Inventory, register: bool) {
    // A SINGLE-SEAT CONTROL PLANE CANNOT BE GROWN IN PLACE (BUG-0145).
    //
    // `cp_seat_args` gives a lone seat no `--raft`, no `--node-id` and no
    // `--peers` — there is no `else` on that branch. It is not a one-member
    // Raft group that could accept joiners; it is a different mode, and
    // `cp-state` holds a different FORMAT from `cp-state-n1`. So the two
    // names are not two spellings of one directory, and editing one `cp` line
    // into three is not a topology change this code can carry out.
    //
    // Nothing refused it. The count assert passes (1 or 3, and 3 is what you
    // now have), `cp_seat_name` then looks for `cp-n1` where `cp` is running,
    // finds nothing, and every step downstream behaves as though the seat
    // were absent: a duplicate is spawned on the live seat's port, and
    // BUG-0144 reports that as a successful start.
    //
    // THE EXPENSIVE BRANCH IS A REBOOT, which is the path `start` takes and
    // the one `boot.sh` is documented to use. The old seat is gone, so three
    // Raft seats come up with EMPTY state while the fleet's ownership truth —
    // Option B commits cutovers to the CP — sits orphaned in `cp-state`.
    //
    // Checked HERE, at the top of the one function both `bootstrap` and
    // `start` go through, and before anything is spawned: after the first
    // spawn the pidfile damage is already done. The condition is knowable
    // exactly, so the message says what is true rather than reporting a name
    // mismatch and leaving the reader to work out why.
    //
    // Both present is NOT refused. That is a half-finished migration someone
    // is in the middle of, and guessing which half is live would be a worse
    // answer than letting them proceed.
    {
        let d = &inv.statedir;
        let single_dir = cp_state_single(d);
        let raft_dir = cp_state_raft(d, 0);
        let single = std::path::Path::new(&single_dir).exists();
        let raft = std::path::Path::new(&raft_dir).exists();
        if inv.cp.len() > 1 && single && !raft {
            die(&format!(
                "a single-seat control plane cannot be grown in place; its state is not Raft state.\n  \
                 {single_dir} exists (single-seat format) and the inventory now names {} cp seats.\n  \
                 A lone seat runs with no --raft/--node-id/--peers, so cp-state and cp-state-n1 hold \
                 different formats — the seats this would start cannot read what is there.\n  \
                 Starting anyway would spawn a duplicate on the live seat's port, or, after a reboot, \
                 bring up an empty Raft group while the fleet's ownership truth stays in cp-state.\n  \
                 Stand up the Raft group on its own statedir and migrate, or put the inventory back to one `cp` line.",
                inv.cp.len()
            ));
        }
        if inv.cp.len() == 1 && raft && !single {
            die(&format!(
                "a Raft control plane cannot be shrunk in place; its state is not single-seat state.\n  \
                 {raft_dir} exists (Raft format) and the inventory now names one cp seat.\n  \
                 The same asymmetry in reverse: a lone seat would look for cp-state, find nothing, \
                 and start empty beside a group that still holds the topology."
            ));
        }
    }
    let d = &inv.statedir;
    for sub in ["logs", "pids", "snaps"] {
        std::fs::create_dir_all(format!("{d}/{sub}")).expect("statedir");
    }
    // Remote hosts need the same skeleton before anything writes a log or a
    // pidfile into it.
    for r in all_runners(inv) {
        if r.is_remote() {
            let dirs: Vec<String> = ["logs", "pids", "snaps"]
                .iter()
                .map(|sub| format!("{d}/{sub}"))
                .collect();
            let mut argv = vec!["mkdir".to_string(), "-p".to_string()];
            argv.extend(dirs);
            // The STATUS too: a mkdir refused for permissions, or an ssh that
            // never landed, both return Ok here and were accepted. The failure
            // then surfaced further down as a spawn that could not write its
            // pidfile, which names the wrong step (BUG-0102).
            match r.output(&argv) {
                Ok(out) if !out.status.success() => die(&format!(
                    "preparing statedir on {}: exit {} ({})",
                    r.label(),
                    out.status
                        .code()
                        .map_or("by signal".into(), |c| c.to_string()),
                    String::from_utf8_lossy(&out.stderr)
                        .trim()
                        .lines()
                        .next_back()
                        .unwrap_or("no stderr")
                )),
                Ok(_) => {}
                Err(e) => die(&format!("preparing statedir on {}: {e}", r.label())),
            }
        }
    }
    eprintln!(
        "== {} into {d} (tls {})",
        if register { "bootstrap" } else { "start" },
        if inv.tls { "on" } else { "off" }
    );
    if register && inv.tls {
        mint_certs(inv);
        push_certs(inv);
    } else {
        ensure_coproc_leaf(inv, false);
    }
    let tls = tls_client(inv);

    // 1. Control plane — every seat (one for the single-node CP, three for
    // Raft), then the registry (proxies + pairs).
    // Every role below spawns ONLY if its seat is not already serving. On a
    // partially-live fleet (a start right after a failover, a boot unit
    // re-running) the respawned duplicate loses the port race and dies — but
    // not before overwriting the live seat's pidfile with its own pid, after
    // which every stop/kill through that pidfile aims at a corpse. The
    // controller is worse: it has no port to lose, so the duplicate LIVES,
    // and the pair gets two supervisors.
    for i in 0..inv.cp.len() {
        let seat = &cp_dial(inv, i);
        // Shared with roll_edge. Two spellings of a pidfile name is how the
        // roll came to stop a seat this never started.
        let name = cp_seat_name(inv, i);
        if matches!(call(seat, &tls, &["PING"]), Ok(Value::Simple(s)) if s == "PONG") {
            eprintln!("  {name} already up");
            continue;
        }
        // Same rule as the pair nodes: a failed dial does not mean absent.
        // A Raft seat replaying its log answers nothing until it is ready,
        // and spawning beside it gives the duplicate a lost port race and a
        // clobbered pidfile — after which every stop aims at a corpse.
        // cp_seat_state, NOT the literal. `pids_in_ps` matches the ident as a
        // whole TOKEN, and a three-seat CP runs with `--state
        // <statedir>/cp-state-n1`, so `<statedir>/cp-state` matches none of
        // them: the guard was inert on exactly the topology it was written
        // for, and the duplicate it exists to prevent was one slow log replay
        // away. One seat spells it `cp-state` and cp_seat_state returns that,
        // so the single-node path is unchanged.
        if seat_alive(
            &cp_runner(inv, i),
            "flint-controlplane",
            &cp_seat_state(inv, i),
        ) {
            eprintln!("  {name} STARTING (process up, not answering yet) — left alone");
            continue;
        }
        spawn(
            inv,
            &runner_for(inv, seat),
            &name,
            "flint-controlplane",
            &cp_seat_args(inv, i),
        );
    }
    // A TIMEOUT HERE HAS TWO CAUSES AND THEY LOOK IDENTICAL FROM wait_pong.
    // Either the seat never really started — spawn returned, the process died
    // at once, and this is just counting to ten — or it started and something
    // blocked it. "control plane seat <addr> up" said neither, and that is the
    // whole of what an operator got.
    //
    // The budget is not the problem and must not be raised to quiet this. CP
    // spawn to first PONG was MEASURED at 23-27 ms on an idle box and 29-64 ms
    // under twelve burners on eight cores, with whole-fleet bootstrap at 1.25 s
    // end to end (ops session, 2026-08-20). Ten seconds is ~370x the idle need.
    // A seat that has not answered by then is not slow, so a larger number
    // would only postpone the same silence.
    //
    // So say which case it is. `seat_alive` is the same check used above to
    // decide whether to respawn, and the seat's own stderr is the only place
    // the reason can be.
    for i in 0..inv.cp.len() {
        let seat = &cp_dial(inv, i);
        if wait_pong(seat, &tls, Duration::from_secs(10)) {
            continue;
        }
        let name = cp_seat_name(inv, i);
        let alive = seat_probe(
            &runner_for(inv, seat),
            "flint-controlplane",
            &cp_seat_state(inv, i),
        );
        let log = format!("{d}/logs/{name}.log");
        let tail = std::fs::read_to_string(&log)
            .map(|t| {
                t.lines()
                    .rev()
                    .take(8)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join("\n      ")
            })
            .unwrap_or_else(|e| format!("<{log} unreadable: {e}>"));
        match alive {
            Some(true) => panic!(
                "control plane seat {seat} ({name}) did not answer PING in 10s, but its \
                 PROCESS IS RUNNING — it started and something is holding it. Not a slow \
                 start: 10s is ~370x the measured 23-27ms spawn-to-PONG.\n  last of \
                 {log}:\n  {tail}"
            ),
            Some(false) => panic!(
                "control plane seat {seat} ({name}) did not answer PING in 10s and NO \
                 PROCESS IS RUNNING — it exited or never execed, and this wait was counting \
                 to ten against nothing.\n  last of {log}:\n  {tail}"
            ),
            // THE THIRD CAUSE. Naming either of the two above here would be a
            // guess with a fact's grammar, and the guess this code made was
            // the confident one.
            None => panic!(
                "control plane seat {seat} ({name}) did not answer PING in 10s, and WHETHER \
                 ANYTHING IS RUNNING THERE IS UNKNOWN — the host could not be asked (see \
                 the line above). The seat may be wedged or may never have started; this \
                 wait cannot tell, and neither can the log below if the machine is \
                 unreachable.\n  last of {log}:\n  {tail}"
            ),
        }
    }
    // A Raft group that answers PING has not necessarily ELECTED: prove a
    // leader exists before registering anything, or the registration calls
    // spend their retry budget on the election instead of on real failures.
    if inv.cp.len() > 1 {
        assert!(
            matches!(call_cp(inv, &tls, &["PING"]), Ok(Value::Simple(_))),
            "raft CP elected a leader"
        );
        eprintln!("  cp: {} raft seats up, leader elected", inv.cp.len());
    }
    if register {
        for i in 0..inv.proxies.len() {
            // The registry is what clients and portals dial, so it holds the
            // proxy's identity — same definition as the --advertise it was
            // started with and the address verify expects. One function.
            let adv = proxy_dial(inv, i);
            must("register proxy", call_cp(inv, &tls, &["CPADDPROXY", &adv]));
        }
        // Families go in the REGISTRY, not just on the proxy's command line.
        // The proxy takes its route table from CPSNAPSHOT element 7 whenever
        // the element is present, so a CP-fed proxy REPLACES whatever
        // `--families` gave it — a static flag alone survives exactly until
        // the first snapshot lands, which is why a co-processor spawned by
        // the inventory still answered "unknown command". Registering here
        // also means a proxy added later learns the family without a
        // restart, the same way it learns pairs.
        if let Some(families) = families_arg(inv) {
            for entry in families.split(';') {
                if let Some((prefix, addrs)) = entry.split_once('=') {
                    must(
                        "register family",
                        call_cp(inv, &tls, &["CPFAMILY", prefix, addrs]),
                    );
                }
            }
        }
        // Initial pairs carry the even slot split as EXPLICIT level-1
        // routing state; expansion pairs later join with "-" (no range) so
        // capacity never re-routes unmigrated slots.
        let n = inv.pairs.len();
        for (i, pair) in inv.pairs.iter().enumerate() {
            let start = i * 16384 / n;
            let end = (i + 1) * 16384 / n - 1;
            must(
                "register pair",
                call_cp(
                    inv,
                    &tls,
                    &["CPADDPAIR", &pair.join(","), &format!("{start}-{end}")],
                ),
            );
        }
        eprintln!(
            "  registry: {} proxies, {} pairs",
            inv.proxies.len(),
            inv.pairs.len()
        );
    }

    // 2. Data plane.
    for (gi, pair) in inv.pairs.iter().enumerate() {
        start_pair_nodes(inv, pair, gi);
    }
    // A PAIR must answer, not a POSITION. `pair[0]` is the member as WRITTEN
    // IN THE INVENTORY, and nothing keeps that member master: the playground
    // declares `pair …:7002,…:7001` and 7001 has held mastership since the
    // 2026-08-18 failover, so demanding a PONG from pair[0] demanded it from
    // the REPLICA — and the panic called that member "master", which sent the
    // investigation at the wrong node for several minutes (docs/bugs/0032).
    //
    // It was also FATAL, and `start` is the wrong verb to be fatal here: a
    // seat that is down is start's INPUT, not an error. flint-supervise runs
    // this every two minutes precisely to restore stopped seats, so panicking
    // on a stopped seat disabled the mechanism that exists to fix it — six
    // panics in eleven minutes, and the pair stayed single-copy throughout.
    //
    // So: at least one member must answer. One member down while the other
    // serves is the normal shape of a fleet mid-recovery and is reported, not
    // fatal. No member answering is a real finding and keeps its exit.
    for (gi, pair) in inv.pairs.iter().enumerate() {
        // Stop at the first member that answers: the common post-failover
        // case is that the SECOND one does, and paying the full budget on the
        // first would add ten seconds to every supervise tick.
        let live = pair
            .iter()
            .find(|m| wait_pong(m, &tls, Duration::from_secs(10)));
        match live {
            Some(m) if m == &pair[0] => eprintln!("  pair {gi}: {m} answering"),
            Some(m) => eprintln!(
                "  pair {gi}: {m} answering ({} did not, which is normal after a failover)",
                pair[0]
            ),
            None => {
                eprintln!(
                    "FAIL: pair {gi} has no reachable member — tried {}. This is not a \
                     stopped seat; nothing in the pair is serving.",
                    pair.join(", ")
                );
                std::process::exit(1);
            }
        }
    }

    // 3a. Co-processors, BEFORE the proxies that route to them (ADR-0010).
    // Ordering is not cosmetic: a proxy that admits a family command before
    // the seat is listening answers the tenant with a connection error, and
    // the family path has no retry of its own.
    for i in 0..inv.coprocs.len() {
        let bin =
            coproc_bin(coproc_family(inv, i)).expect("inventory parse rejected unknown families");
        let seat = coproc_seat_name(inv, i);
        if seat_alive(&coproc_runner(inv, i), bin, &coproc_vec_dir(inv, i)) {
            eprintln!("  {seat} already up");
            continue;
        }
        spawn(
            inv,
            &coproc_runner(inv, i),
            &seat,
            bin,
            &coproc_args(inv, i),
        );
    }

    // 3. Routing plane.
    for i in 0..inv.proxies.len() {
        // The inventory addr's HOST is the bind address (0.0.0.0 serves
        // external clients — the marketplace shape; 127.0.0.1 stays the
        // loopback default). The ADVERTISE address is what the proxy
        // reports of itself (subset identity): the proxy-advertise line
        // when declared, else the bind line — must match what bootstrap
        // registered.
        if proxy_up(inv, i) {
            eprintln!("  {} already up", proxy_seat_name(inv, i));
            continue;
        }
        // And again for the routing plane: PROXYSTATS goes unanswered while
        // the proxy is binding and pulling its first CP snapshot.
        if seat_alive(&proxy_runner(inv, i), "flint-proxy", &proxy_dial(inv, i)) {
            eprintln!(
                "  {} STARTING (process up, not serving yet) — left alone",
                proxy_seat_name(inv, i)
            );
            continue;
        }
        spawn(
            inv,
            &proxy_runner(inv, i),
            &proxy_seat_name(inv, i),
            "flint-proxy",
            &proxy_args(inv, i),
        );
    }

    for i in 0..inv.proxies.len() {
        // Liveness probe = PROXYSTATS (answered pre-auth); a CP-fed proxy
        // replies -NOAUTH to PING until a tenant authenticates. Plaintext:
        // the client port is not part of the internal mesh.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if proxy_up(inv, i) {
                break;
            }
            assert!(Instant::now() < deadline, "{}", proxy_down_help(inv, i));
            std::thread::sleep(Duration::from_millis(150));
        }
    }

    // 4. Supervision + observability.
    let ctl_since = now_ms();
    let mut ctl_started = false;
    if inv.controller {
        if seat_alive(
            &controller_runner(inv),
            "flint-controller",
            &format!("{d}/snaps"),
        ) {
            eprintln!("  controller already up");
        } else {
            start_controller(inv);
            ctl_started = true;
        }
    }
    // Optional fleet-agent add-on: the `agent <addr>` inventory key starts
    // a flint-agent binary if one sits in the bins dir. The agent (fleet
    // metering/insights/automation) is not part of this repository; without
    // the binary the key simply has nothing to start.
    if inv.agent.is_some() {
        if seat_alive(
            &agent_runner(inv),
            "flint-agent",
            &format!("{d}/shadow.jsonl"),
        ) {
            eprintln!("  agent already up");
        } else {
            spawn(
                inv,
                &agent_runner(inv),
                "agent",
                "flint-agent",
                &agent_args(inv).expect("agent args"),
            );
        }
    }

    if inv.backup_to.is_some() {
        if seat_alive(
            &backup_runner(inv),
            "flint-backup",
            &format!("{d}/backup-snaps"),
        ) {
            eprintln!("  backup seat already up");
        } else {
            start_backup(inv);
        }
    }

    // Only a controller started HERE emits fresh Supervised events; waiting
    // on one that was already up would time out into a spurious warning.
    if ctl_started {
        wait_supervised(inv, inv.pairs.len(), ctl_since);
    }
    eprintln!(
        "== {} complete",
        if register { "bootstrap" } else { "start" }
    );
    status(inv);
}

/// Reconcile the cluster's three views of itself and report disagreement.
///
/// A cluster can be wrong in ways no single component notices, because each
/// one is internally consistent. The control plane's registry, a node's own
/// manifest, and the proxy's routing table are three separate beliefs about
/// the same fleet, and the interesting failures are the disagreements —
/// a promotion the proxy never heard about, a pair with two masters, a
/// half-finished canary leaving mixed builds.
///
/// So the proxy's view is probed BEHAVIOURALLY rather than read out of it.
/// What matters is not what it thinks the topology is, but whether the
/// commands that depend on that belief actually work. `DBSIZE` and `SCAN`
/// touch every master; either failing means the proxy is holding a stale
/// map. That is exactly the shape of the bug this command was written for:
/// after a failover, keyed traffic recovered while fan-out stayed pointed
/// at the dead node, and every drill stayed green.
fn verify(inv: &Inventory, args: &[String]) {
    let probe = args
        .iter()
        .position(|a| a == "--probe")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // BUG-0069: a deliberate half-applied rollout is a state an operator may
    // be moving THROUGH, so the refusal has an escape hatch. It is a flag and
    // not the default because divergent eviction policy is the one shape
    // nothing else surfaces at deploy time.
    let allow_mismatch = args.iter().any(|a| a == "--allow-evictable-mismatch");
    // BUG-0074: refusing writes rather than running single-copy is a real
    // posture, just an expensive one, so it has an escape hatch like the
    // eviction guard's.
    let allow_blocking = args.iter().any(|a| a == "--allow-blocking-min-replicas");
    let problems = verify_checks(inv, probe.as_deref(), true, allow_mismatch, allow_blocking);
    println!();
    if problems.is_empty() {
        println!(
            "VERIFY OK: {} pair(s), {} proxy(ies) — all views agree",
            inv.pairs.len(),
            inv.proxies.len()
        );
    } else {
        println!("VERIFY FAILED: {} problem(s)", problems.len());
        for p in &problems {
            println!("  - {p}");
        }
        std::process::exit(1);
    }
}

/// Run the reconciliation after an operation that changed the cluster, and
/// REFUSE to report success if the result does not hold together.
///
/// The whole point of the previous commit's findings is that a check nobody
/// runs is a check that does not exist: both bugs it was written for
/// survived because every drill was green and nothing looked. So expansion,
/// failover and slot moves end here, and a cluster that does not reconcile
/// makes the command that produced it fail.
fn verify_after(inv: &Inventory, op: &str) {
    // An operation's own follow-up verify tolerates the mismatch: `roll` walks
    // members one at a time, and a refusal here would fail the very roll that
    // is converging them. The roll-grace window below is what makes that safe
    // rather than permissive -- a member older than the window is not mid-roll.
    //
    // AND IT RETRIES, because a one-shot check of a CONVERGENCE property, run
    // the instant the operation that starts convergence returns, is a race by
    // construction (BUG-0096).
    //
    // `launch` waits for PONG, and PONG means ALIVE, not SERVING: since #176 a
    // node binds and answers from INSIDE its load, so a replica can be
    // answering while `role:` still reads `loading`. `verify` correctly calls
    // that pair SINGLE-COPY -- "every member up, but 0 of 1 streaming" -- so
    // `flintctl bootstrap` could exit 1 on a healthy cluster that simply had
    // not finished loading yet. Observed on a gate run whose only change was
    // Markdown:
    //
    //     pair 0  127.0.0.1:7702  loading  epoch    (blank)
    //     verify: bootstrap left the cluster INCONSISTENT
    //
    // This is BUG-0064's conflation and f9c194d's race, one level down.
    // f9c194d fixed it in `decommission_drill.sh` and 36435a8 audited "all 18
    // drills that call verify" -- but bootstrap calls verify HERE, inside
    // flintctl, where no drill-level audit could reach it. Every operator's
    // first command carried it.
    //
    // RETRYING VERIFY IS THE RIGHT WAIT, in that fix's own words, "because
    // verify IS the assertion -- no separate readiness signal to drift out of
    // agreement with it". Bounded, and still a failure if it never converges;
    // success returns on the first clean pass, so a converged cluster pays
    // nothing.
    const CONVERGE_SECS: u64 = 30;
    let deadline = Instant::now() + Duration::from_secs(CONVERGE_SECS);
    let mut problems = verify_checks(inv, None, false, true, true);
    let mut waited = false;
    while !problems.is_empty() && Instant::now() < deadline {
        waited = true;
        std::thread::sleep(Duration::from_millis(500));
        problems = verify_checks(inv, None, false, true, true);
    }
    if problems.is_empty() {
        if waited {
            // SAY THAT IT WAITED. A convergence that took time is not the same
            // event as one that was already done, and collapsing them hides a
            // cluster that is getting slower to converge until the day it
            // stops.
            println!("verify: {op} left the cluster consistent (after waiting for it to converge)");
        } else {
            println!("verify: {op} left the cluster consistent");
        }
        return;
    }
    if waited {
        eprintln!("verify: {op} still INCONSISTENT after {CONVERGE_SECS}s of waiting to converge:");
    } else {
        eprintln!("verify: {op} left the cluster INCONSISTENT:");
    }
    for p in &problems {
        eprintln!("  - {p}");
    }
    eprintln!(
        "flintctl: run `flintctl -f <inventory> verify` for detail; the operation itself may have\n         partially applied, so inspect before retrying."
    );
    std::process::exit(1);
}

/// The checks themselves. Returns the problems found; prints per-check
/// lines only when `loud`, so the post-step form stays quiet on success.
fn verify_checks(
    inv: &Inventory,
    probe: Option<&str>,
    loud: bool,
    allow_evictable_mismatch: bool,
    allow_blocking_min_replicas: bool,
) -> Vec<String> {
    let tls = tls_client(inv);
    let mut problems: Vec<String> = Vec::new();
    let mut note = |ok: bool, label: &str, detail: String| {
        if loud {
            println!(
                "  {} {label}{}",
                if ok { "ok  " } else { "FAIL" },
                if detail.is_empty() {
                    String::new()
                } else {
                    format!("  {detail}")
                }
            );
        }
        if !ok {
            problems.push(format!("{label}: {detail}"));
        }
    };
    let head = |t: &str| {
        if loud {
            println!("{t}");
        }
    };

    head("== control plane");
    for i in 0..inv.cp.len() {
        let seat = cp_dial(inv, i);
        let ok = matches!(call(&seat, &tls, &["PING"]), Ok(Value::Simple(s)) if s == "PONG");
        note(ok, "reachable", seat);
    }

    head("== pairs: one master each, coherent epochs, one build");
    let mut builds: BTreeSet<String> = BTreeSet::new();
    // BUG-0074: MIN-REPLICAS THAT CANNOT SURVIVE A FAILOVER.
    //
    // After a failover the survivors are `members - 1`, and one of them IS the
    // new master, so live replicas = `members - 2`. A gate above that number
    // does not shed writes occasionally -- it sheds EVERY write after EVERY
    // failover, until the dead seat rejoins. On a two-member pair
    // min-replicas=1 therefore means a guaranteed write outage per failover,
    // lasting a rewind at best and a full re-seed at worst (BUG-0071 measured
    // 94.2 s of one).
    //
    // That is a real posture -- "never accept a write that is not on two
    // copies" -- and the server deliberately honours whatever value it is
    // given. What was missing is anyone saying so at DEPLOY, while the fleet
    // is still being shaped: the number is chosen once and its consequence
    // arrives at the worst possible moment, months later.
    //
    // Read from the LIVE seat rather than the inventory: the value is
    // hot-reloadable through FLINTCONFIG, so the inventory is what was asked
    // for and FLINTINFO is what is true.
    for (i, pair) in inv.pairs.iter().enumerate() {
        if pair.len() < 2 {
            continue;
        }
        let survivable = pair.len().saturating_sub(2);
        for addr in pair {
            let Some(mr) = info_field(addr, &tls, "min_replicas_to_write:")
                .and_then(|v| v.parse::<usize>().ok())
            else {
                continue; // down or too old to report: a different problem, reported elsewhere
            };
            if mr <= survivable {
                continue;
            }
            let detail = format!(
                "pair {i}: {addr} has min-replicas-to-write {mr}, but a {}-member pair leaves \
                 {survivable} live replica(s) after a failover — so EVERY failover sheds every \
                 write until the dead seat rejoins. Set min-replicas-to-write {survivable} or \
                 lower, add a member, or bound the exposure with widowed-grace-ms instead",
                pair.len()
            );
            if allow_blocking_min_replicas {
                if loud {
                    println!(
                        "  --   min-replicas {detail} (ALLOWED by --allow-blocking-min-replicas)"
                    );
                }
            } else {
                note(false, "min-replicas survivability", detail);
            }
        }
    }

    // BUG-0069: EVICTION POLICY AGREEMENT. `evictable_ns_agree` already exists
    // on the node and FLINTINFO already reports it, but a detector is not a
    // guard -- it tells an operator afterwards, and until this there was no
    // deploy step for it to refuse at. The value is a namespace list (per
    // TENANT) while the switch was per SEAT, so nothing composed them.
    //
    // Held back for a member inside the roll window, exactly as PAIR_KNOBS
    // drift is: `roll` converges the two sides one at a time and passes
    // through a legitimate disagreement on its way. Refusing there would
    // strand a fleet with one seat converted, which is the failure this
    // check would otherwise cause rather than prevent.
    for (i, pair) in inv.pairs.iter().enumerate() {
        if pair.len() < 2 {
            continue;
        }
        let seen: Vec<(String, Option<String>, Option<u64>)> = pair
            .iter()
            .map(|addr| {
                (
                    addr.clone(),
                    info_field(addr, &tls, "evictable_ns:"),
                    info_field(addr, &tls, "uptime_ms:").and_then(|v| v.parse::<u64>().ok()),
                )
            })
            .collect();
        // Only compare members that ANSWERED. A seat that is down is a
        // different problem, already reported above, and treating its silence
        // as an empty list would invent a mismatch.
        let answered: Vec<&(String, Option<String>, Option<u64>)> =
            seen.iter().filter(|(_, v, _)| v.is_some()).collect();
        if answered.len() < 2 {
            continue;
        }
        let base = answered[0].1.as_deref().unwrap_or("");
        let Some(other) = answered[1..]
            .iter()
            .find(|(_, v, _)| v.as_deref().unwrap_or("") != base)
        else {
            continue;
        };
        // uptime unknown counts as YOUNG: a build that does not report it
        // cannot be told mid-roll from settled, and guessing "settled" turns
        // an unreadable fleet into a failed deploy.
        let young = answered
            .iter()
            .any(|(_, _, up)| up.is_none_or(|u| u < roll_grace_ms()));
        let detail = format!(
            "pair {i}: {}={} {}={} -- divergent eviction POLICY: one side \
             reclaims while the other fills to -QUOTA",
            answered[0].0,
            if base.is_empty() { "(none)" } else { base },
            other.0,
            match other.1.as_deref() {
                Some("") | None => "(none)",
                Some(v) => v,
            }
        );
        if young {
            if loud {
                println!(
                    "  --   evictable-ns {detail} (held back: a member is inside the roll window)"
                );
            }
        } else if allow_evictable_mismatch {
            if loud {
                println!("  --   evictable-ns {detail} (ALLOWED by --allow-evictable-mismatch)");
            }
        } else {
            note(false, "evictable-ns agreement", detail);
        }
    }

    for (i, pair) in inv.pairs.iter().enumerate() {
        let mut masters = Vec::new();
        let mut down = Vec::new();
        for addr in pair {
            match info_field(addr, &tls, "role:") {
                Some(role) => {
                    if role == "master" {
                        masters.push(addr.clone());
                    }
                    if let Some(b) = info_field(addr, &tls, "build:") {
                        builds.insert(b);
                    }
                }
                None => down.push(addr.clone()),
            }
        }
        let label = format!("pair {i}");
        match masters.len() {
            1 => note(true, &label, format!("master {}", masters[0])),
            0 => note(false, &label, format!("NO master; down: {down:?}")),
            // The invariant epoch fencing exists to make impossible. If this
            // ever prints, two nodes are accepting writes for the same slots.
            _ => note(
                false,
                &label,
                format!("SPLIT BRAIN: {} masters {masters:?}", masters.len()),
            ),
        }
        // A declared member that is not there is a FAILURE, not a footnote.
        //
        // This line used to read `master X (1 down)` and count as ok, so a
        // pair running on ONE node reported `VERIFY OK — all views agree`.
        // The playground ran that way for five days: its replica hit a WAL
        // gap on 2026-08-01, correctly marked itself for re-seed and exited,
        // and nothing restarted it. The agent recommended AttachReplica 963
        // times into the shadow journal; the watch that a human actually
        // reads said OK the whole time, because a green summary line beats a
        // parenthetical every time.
        //
        // Single-copy is exactly the state this command exists to surface:
        // the inventory declares two members, reality has one, and until it
        // is fixed there is no failover target and one disk holds the only
        // copy. Operations that end in `verify_after` now refuse to report
        // success while a fleet is in it.
        note(
            down.is_empty(),
            &format!("pair {i} fully staffed"),
            if down.is_empty() {
                format!("{} member(s) up", pair.len())
            } else {
                format!("SINGLE-COPY: {down:?} down — no failover target, one copy on one disk")
            },
        );
        // Present is not the same as attached, and the check above only
        // knows about present. BUG-0008: both members of a failed-over pair
        // came up serving, with correct roles and agreed epochs, and
        // replicated nothing — so `fully staffed` said `2 member(s) up` and
        // was telling the truth about the wrong thing. The fleet was
        // single-copy with nobody down.
        //
        // Ask the master how many replicas are actually streaming. That is
        // the number the phrase "no failover target, one copy on one disk"
        // was always about.
        if pair.len() > 1 && masters.len() == 1 {
            let attached: usize = info_field(&masters[0], &tls, "live_replicas:")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            let want = pair.len() - 1;
            note(
                attached >= want,
                &format!("pair {i} replicating"),
                if attached >= want {
                    format!("{attached} replica(s) streaming from {}", masters[0])
                } else {
                    format!(
                        "SINGLE-COPY: every member up, but {attached} of {want} streaming \
                         from {} — one disk holds the only copy",
                        masters[0]
                    )
                },
            );
        }
    }
    note(
        builds.len() <= 1,
        "single build across the fleet",
        format!("{builds:?}"),
    );

    // BUG-0159: THE ONE COMPONENT THIS COMMAND COULD NOT SEE THE ABSENCE OF.
    // Everything else here is probed by dialling it; the controller has no
    // listener by design, so the only evidence it is running is the row it
    // pushes to the CP. Until this section `verify` never asked, so a fleet
    // with pairs up, a reachable CP and NO controller answered every question
    // correctly and passed — while nothing would promote a replica when a
    // master died. Observed on the playground: `status` said
    // `controller NONE REPORTING` and `verify` said OK, and both were right.
    head("== controller (reported by the CP, never probed)");
    if !inv.controller {
        note(
            true,
            "not declared",
            "this inventory runs no controller, so no master is promoted automatically".into(),
        );
    } else {
        // THREE STATES, AND COLLAPSING THEM IS THE TRAP. `None` from every
        // seat means nothing could be ASKED; `Some([])` means a CP answered
        // and knows of none. They are not the same fact, and only one is a
        // controller problem.
        //
        // AN EMPTY ANSWER IS WAITED OUT RATHER THAN BELIEVED, because
        // `verify_after` runs seconds after `upgrade`, `expand`, `swap` and
        // `roll` — exactly when "asked, and none yet" is both true and
        // meaningless. A CP that just restarted holds no rows at all until
        // the controller's next tick.
        let deadline = Instant::now() + CONTROLLER_REGISTER_WINDOW;
        let mut answered;
        let mut raw = Vec::<String>::new();
        loop {
            answered = false;
            raw.clear();
            for i in 0..inv.cp.len() {
                if let Some(rows) = cpinfo_controllers(&cp_dial(inv, i), &tls) {
                    answered = true;
                    raw.extend(rows);
                }
            }
            let live_yet = raw
                .iter()
                .filter_map(|r| parse_controller_row(r))
                .any(|r| r.live);
            if live_yet || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_secs(2));
        }
        let parsed: Vec<ControllerRow> =
            raw.iter().filter_map(|r| parse_controller_row(r)).collect();
        let live: Vec<&ControllerRow> = parsed.iter().filter(|r| r.live).collect();
        let waited = CONTROLLER_REGISTER_WINDOW.as_secs();
        if !answered {
            note(
                false,
                "controller state is unknown",
                "no control plane answered, so this says nothing either way — the reachability \
                 failure above is the finding, not an absent controller"
                    .into(),
            );
        } else if parsed.is_empty() && !raw.is_empty() {
            note(
                false,
                "controller rows are readable",
                format!(
                    "the CP answered with {} row(s) this build cannot parse: {raw:?}",
                    raw.len()
                ),
            );
        } else if parsed.is_empty() {
            note(
                false,
                "a controller is registered",
                format!(
                    "no controller registered with any control plane in {waited}s — this fleet \
                     does NOT fail over: a dead master stays dead until an operator promotes one"
                ),
            );
        } else if live.is_empty() {
            let newest = parsed.iter().map(|r| r.age_ms).min().unwrap_or(0) / 1000;
            note(
                false,
                "a controller is reporting",
                format!(
                    "{} row(s) and every one is STALE, the newest {newest}s ago — a controller \
                     registered and stopped, which is the same outage as none at all",
                    parsed.len()
                ),
            );
        } else {
            note(
                true,
                "a controller is reporting",
                format!("{} ({}s ago)", live[0].id, live[0].age_ms / 1000),
            );
            // A ROLL LEAVES A SECOND LIVE ROW, so this is reported and not
            // failed. Rows are keyed by `host:pid`, and the REPLACED
            // controller's row stays `live` for CONTROLLER_STALE_MS (90s)
            // after its process is gone. Two live rows minutes apart is the
            // duplicate-controller condition the map exists to reveal; two
            // live rows seconds after a roll is just the roll.
            if live.len() > 1 && loud {
                println!(
                    "  --   {} live rows ({}). After a roll the replaced controller's row stays \
                     live for 90s; if this persists, two controllers supervise one fleet.",
                    live.len(),
                    live.iter()
                        .map(|r| r.id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            // The controller rolls with the fleet and reports its build
            // through the same `flint_build::version` the nodes do, so the
            // strings are comparable. Skipped when no node answered, because
            // then the fleet set is empty and every build "mismatches".
            if !builds.is_empty() {
                let stale_build: Vec<String> = live
                    .iter()
                    .filter(|r| !builds.contains(&r.build))
                    .map(|r| format!("{}={}", r.id, r.build))
                    .collect();
                note(
                    stale_build.is_empty(),
                    "controller build matches the fleet",
                    if stale_build.is_empty() {
                        live[0].build.clone()
                    } else {
                        format!("{stale_build:?} against the fleet's {builds:?}")
                    },
                );
            }
        }
    }

    // The inventory's declared `capacity` against the disk each node actually
    // has. Nodes already report disk_total_bytes (the headroom guard samples
    // statvfs), so this costs nothing and works on a multi-machine fleet,
    // where a single agent could not stat a remote node's filesystem.
    //
    // OVER-declaring is the failure that matters: the capacity model sizes
    // expansion off this number, so a fleet claiming more disk than it has
    // stays quiet through the pressure that should have triggered
    // ExpandCluster. The playground declared 1.6 TB on a 436 GB disk — an
    // i4i.2xlarge figure left behind on an i4i.large — and nothing noticed
    // for weeks, because a wrong constant looks exactly like a right one.
    //
    // Under-declaring is deliberate headroom, so it is reported, not failed.
    if let Some(declared) = inv.capacity_bytes {
        for pair in &inv.pairs {
            for addr in pair {
                let Some(total) = info_field(addr, &tls, "disk_total_bytes:")
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|t| *t > 0)
                else {
                    continue; // node down, or an engine with no disk to report
                };
                let gib = |b: u64| b as f64 / (1024.0 * 1024.0 * 1024.0);
                if declared > total {
                    note(
                        false,
                        "declared capacity fits the disk",
                        format!(
                            "{addr}: inventory says {:.0} GiB, the filesystem is {:.0} GiB — \
                             capacity pressure will fire late or never",
                            gib(declared),
                            gib(total)
                        ),
                    );
                } else if declared * 10 < total * 9 {
                    note(
                        true,
                        "declared capacity fits the disk",
                        format!(
                            "{addr}: {:.0} of {:.0} GiB declared (headroom held back)",
                            gib(declared),
                            gib(total)
                        ),
                    );
                } else {
                    note(
                        true,
                        "declared capacity fits the disk",
                        format!("{addr}: {:.0} GiB", gib(total)),
                    );
                }
            }
        }
    }

    // Anti-affinity. Checked here rather than at bootstrap because every
    // topology-changing verb already ends in verify, so one implementation
    // gates bootstrap, expand, add-replica and swap-node alike.
    head("== failure domains");
    if inv.zones.is_empty() {
        if loud {
            println!(
                "  --   not declared. Add `zone <host> <name>` lines and a pair whose\n\
                 \x20      members share a domain becomes a FAILED verify instead of a\n\
                 \x20      surprise (docs/self-hosting.md)."
            );
        }
    } else {
        for (i, pair) in inv.pairs.iter().enumerate() {
            let placed: Vec<(String, Option<&String>)> = pair
                .iter()
                .map(|a| {
                    let h = host_of(a).to_string();
                    let z = inv.zones.get(&h);
                    (h, z)
                })
                .collect();
            // Fail closed on a partial declaration: knowing SOME of the
            // topology is the state that looks safe and is not.
            let unzoned: Vec<&str> = placed
                .iter()
                .filter(|(_, z)| z.is_none())
                .map(|(h, _)| h.as_str())
                .collect();
            if !unzoned.is_empty() {
                note(
                    false,
                    &format!("pair {i} every member has a zone"),
                    format!(
                        "no `zone` line for {} — partial declaration is refused, \
                         because it reads as anti-affinity without being one",
                        unzoned.join(", ")
                    ),
                );
                continue;
            }
            let zones: Vec<&str> = placed
                .iter()
                .filter_map(|(_, z)| z.map(|s| s.as_str()))
                .collect();
            let distinct = zones.iter().collect::<std::collections::HashSet<_>>().len();
            let shown: Vec<String> = placed
                .iter()
                .map(|(h, z)| format!("{h} ({})", z.map(|s| s.as_str()).unwrap_or("?")))
                .collect();
            note(
                distinct == zones.len(),
                &format!("pair {i} members are in distinct failure domains"),
                shown.join(" + "),
            );
        }
    }

    // BUG-0266: EVERY DECLARED CO-PROCESSOR ANSWERS. verify had no section
    // for them, so a dead flint-vec left it green while every tenant's VEC.*
    // failed, and ops verify-watch, which pages on a failed verify, said
    // nothing. Asked the way `status` and `upgrade` ask: its own FLINTINFO
    // over the mesh. Before the proxies, as `start` orders them, because a
    // proxy routes the family to this seat.
    if !inv.coprocs.is_empty() {
        head("== co-processors");
    }
    for (fam, addr) in &inv.coprocs {
        let failed = match call(addr, &tls, &["FLINTINFO"]) {
            Ok(Value::Bulk(Some(_))) => None,
            Ok(other) => Some(format!("FLINTINFO answered {other:?}")),
            Err(e) => Some(e.to_string()),
        };
        note(
            failed.is_none(),
            "co-processor up",
            match failed {
                None => format!("{fam} {addr}"),
                Some(why) => format!(
                    "{fam} {addr} does not answer ({why}): every {fam}* command fails until it does"
                ),
            },
        );
    }

    head("== proxies");
    // BUG-0141: this reported `inv.proxies[i]`, the BIND line, beside a
    // `proxy_up` decided against `proxy_dial` — a different address. Same
    // defect BUG-0139 fixed in the `status` row and did not look for here.
    for i in 0..inv.proxies.len() {
        note(proxy_up(inv, i), "proxy up", proxy_dial(inv, i));
    }

    // The CP's proxy registry must contain exactly the proxies this inventory
    // declares, under the identity they run with (advertise when set).
    //
    // Registrations are append-only, so a fleet re-bootstrapped after its
    // identity changed — bind address one time, DNS name the next — carries
    // BOTH rows forever with nothing marking which is live. Tenant placement
    // shuffle-shards across that list, so a new tenant can be handed a name no
    // running proxy answers to and then fail authentication at the edge with a
    // byte-correct token. That happened on the playground and took a digest
    // comparison to diagnose, because nothing logs it.
    let declared: Vec<String> = (0..inv.proxies.len())
        .map(|i| probe_target(inv, i))
        .collect();
    match call_cp(inv, &tls, &["CPPROXIES"]) {
        Ok(Value::Bulk(Some(raw))) => {
            let listed: Vec<String> = String::from_utf8_lossy(&raw)
                .split(',')
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect();
            let strays: Vec<&String> = listed.iter().filter(|r| !declared.contains(r)).collect();
            let missing: Vec<&String> = declared.iter().filter(|d| !listed.contains(d)).collect();
            note(
                strays.is_empty(),
                "registry has no stray proxies",
                if strays.is_empty() {
                    format!("{} registered", listed.len())
                } else {
                    format!(
                        "{strays:?} registered but not in the inventory — tenants placed there \
                         get -WRONGPASS; retire with `flintctl retire-proxy <addr>`"
                    )
                },
            );
            note(
                missing.is_empty(),
                "every declared proxy is registered",
                if missing.is_empty() {
                    String::new()
                } else {
                    format!("{missing:?} declared but never registered")
                },
            );
        }
        other => note(false, "CPPROXIES", format!("{other:?}")),
    }

    // The data-plane probe needs a tenant credential; without one the
    // structural checks above still run, but the checks that actually catch
    // a stale routing table cannot. Say so rather than imply a clean bill.
    match (probe, inv.proxies.first()) {
        (Some(spec), Some(_)) => {
            let (tenant, token) = spec.split_once(':').unwrap_or((spec, ""));
            // Dial the ADVERTISE address over EDGE tls — what a tenant dials,
            // with the trust a tenant uses. Probing the bind address in
            // plaintext tested a path no client takes.
            let target = probe_target(inv, 0);
            let edge = edge_tls_client(inv);
            let proxy = &target;
            head(&format!(
                "== data plane through {proxy} as {tenant} ({})",
                if edge.is_some() {
                    "client-tls"
                } else {
                    "plaintext"
                }
            ));
            let t = Duration::from_secs(10);
            // Each probe is its own authenticated session; call_seq returns
            // the LAST reply, which is the one being asserted on.
            match call_seq_on(proxy, &edge, &[&["AUTH", token], &["PING"]], t, true) {
                Ok(Value::Simple(ref r)) if r == "PONG" => note(true, "auth + ping", String::new()),
                other => note(false, "auth + ping", format!("{other:?}")),
            }
            // DBSIZE fans out to EVERY master: one stale entry fails it.
            //
            // It is also the O(keys) class — the node walks every metadata
            // row — so it gets a budget sized for that, not the 10 s the
            // cheap probes use. The client budget must EXCEED the proxy's
            // own fan-out timeout (60 s by default, `fanout-timeout-ms`):
            // whoever gives up first writes the error, and the proxy's
            // version names the pair that was slow while ours would say
            // only "timeout". Scale run 19 was diagnosable in one pass
            // precisely because the proxy answered first.
            let t_fanout = Duration::from_secs(90);
            match call_seq_on(
                proxy,
                &edge,
                &[&["AUTH", token], &["DBSIZE"]],
                t_fanout,
                true,
            ) {
                Ok(Value::Integer(n)) => note(
                    true,
                    "DBSIZE fan-out reaches every master",
                    format!("{n} keys"),
                ),
                other => note(false, "DBSIZE fan-out", format!("{other:?}")),
            }
            // SCAN only OPENS the cursor: the first batch comes from the
            // first master, so a pair three deep can be dead and this still
            // succeeds — observed exactly that while testing. DBSIZE above
            // is the check that touches every master. Labelled for what it
            // actually proves, because a green line that reads "reaches
            // every master" while one is dead is worse than no check.
            match call_seq_on(proxy, &edge, &[&["AUTH", token], &["SCAN", "0"]], t, true) {
                Ok(Value::Array(Some(_))) => note(true, "SCAN opens a cursor", String::new()),
                other => note(false, "SCAN opens a cursor", format!("{other:?}")),
            }
            // A write read back and cleaned up: the keyed path end to end.
            // A write read back and cleaned up: the keyed path end to end —
            // for EVERY PAIR, not for whichever one a single key happened to
            // hash to (#170).
            //
            // This check used to write exactly one key. One key is one slot on
            // one pair, so a pair that could not take a write at all still
            // passed as long as `__verify__:<pid>` hashed somewhere else — and
            // the DBSIZE fan-out above walks the master LIST without checking
            // role, so it stayed green too. That combination is what made the
            // first 10 TB run so confusing: two checks called the fleet healthy
            // while a quarter of it was refusing keyed writes (#167/#168).
            //
            // So synthesise one key per pair using the SAME slot hash and
            // default-owner function the proxy routes with, and report which
            // pair failed. Attribution is by the DEFAULT slot map: a live
            // migration exception can move a slot off its default owner, so a
            // failure names the pair the key belongs to by default — the
            // failure itself is always real, only the label could be off
            // mid-migration, which the message says.
            let npairs = inv.pairs.len();
            let mut probe: Vec<Option<String>> = vec![None; npairs];
            let mut have = 0usize;
            let mut n: u32 = 0;
            while have < npairs && n < 200_000 {
                let k = format!("__verify__:{}:{n}", std::process::id());
                let slot = flint_slot::slot_for_key(k.as_bytes());
                if let Some(p) = flint_slot::default_pair(slot, &[], npairs)
                    && p < npairs
                    && probe[p].is_none()
                {
                    probe[p] = Some(k);
                    have += 1;
                }
                n += 1;
            }
            let mut bad: Vec<String> = Vec::new();
            for (i, key) in probe.iter().enumerate() {
                let Some(k) = key else {
                    // No key found for this pair: a search failure, not a
                    // fleet failure. Say so rather than quietly skipping it.
                    bad.push(format!("pair {i}: no probe key synthesised"));
                    continue;
                };
                let got = call_seq_on(
                    proxy,
                    &edge,
                    &[&["AUTH", token], &["SET", k, "1"], &["GET", k]],
                    t,
                    true,
                );
                if !matches!(got, Ok(Value::Bulk(Some(ref b))) if b == b"1") {
                    bad.push(format!("pair {i}: {got:?}"));
                }
                let _ = call_seq_on(proxy, &edge, &[&["AUTH", token], &["DEL", k]], t, true);
            }
            note(
                bad.is_empty(),
                &format!("write/read round trip on all {npairs} pair(s)"),
                if bad.is_empty() {
                    String::new()
                } else {
                    format!("{} (pair by default slot map)", bad.join("; "))
                },
            );
            // Inline command support: `redis-cli --pipe` and telnet debugging
            // both depend on it, and it failed silently when absent.
            note(
                probe_inline(proxy, token, &edge),
                "inline command accepted",
                String::new(),
            );
        }
        (None, _) => {
            println!("== data plane  SKIPPED (pass --probe <tenant>:<token> to include it)")
        }
        (_, None) => println!("== data plane  SKIPPED (no proxy in the inventory)"),
    }

    problems
}

/// Send one inline (non-RESP) command and see whether the proxy honours it.
/// Written by hand because every other path here speaks RESP.
fn probe_inline(proxy: &str, token: &str, tls: &Option<Arc<flint_tls::ClientConfig>>) -> bool {
    use std::io::{Read, Write};
    let Ok(mut s) = flint_tls::connect_edge(proxy, tls) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(3)));
    if s.write_all(format!("AUTH {token}\r\nPING\r\n").as_bytes())
        .is_err()
    {
        return false;
    }
    let mut buf = [0u8; 256];
    let mut seen = Vec::new();
    for _ in 0..3 {
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                seen.extend_from_slice(&buf[..n]);
                if seen
                    .windows(7)
                    .any(|w| w == b"+PONG\r\n".get(..7).unwrap_or(w))
                {
                    break;
                }
                if seen.ends_with(b"+PONG\r\n") {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    seen.ends_with(b"+PONG\r\n") || seen.windows(6).any(|w| w == b"+PONG\r")
}

fn status(inv: &Inventory) {
    let tls = tls_client(inv);
    // Every CP seat, not just the first: with a Raft group, "cp[0] answers"
    // hides a dead follower until the NEXT failure makes it a lost quorum.
    // ADR-0014 D1: `status` used to print `cp <addr> up` beside pair nodes
    // reporting `build v0.1.0-rc.33`. Three of five seat kinds carried no
    // stamp, and `upgrade` rolls all five — so the tiers that CHANGE during
    // an upgrade were the tiers nothing could identify.
    let mut controller_rows: Vec<String> = Vec::new();
    for i in 0..inv.cp.len() {
        let seat = &cp_dial(inv, i);
        let ok = matches!(call(seat, &tls, &["PING"]), Ok(Value::Simple(s)) if s == "PONG");
        let build = match cpinfo_field(seat, &tls, "build:") {
            Ok(Some(b)) => flint_build::display(&b, env!("CARGO_PKG_VERSION")).to_string(),
            Ok(None) => "-".into(),
            Err(e) => format!("<unreadable: {e}>"),
        };
        println!(
            "cp        {seat}  {:<6} build {build}",
            if ok { "up" } else { "DOWN" }
        );
        // The controller has no listener, so it is not a row we can probe —
        // it is a row the CP repeats back to us. Collected here and printed
        // after the seats it supervises.
        if let Some(lines) = cpinfo_controllers(seat, &tls) {
            controller_rows.extend(lines);
        }
    }
    for (i, pair) in inv.pairs.iter().enumerate() {
        for addr in pair {
            match info_field(addr, &tls, "role:") {
                Some(role) => {
                    // THREE renderings, not two (BUG-0131). A number; `none`,
                    // which is `human_unknown` turning the sentinel back for a
                    // MASTER with no live replica; and `n/a` for a REPLICA,
                    // which does not render the field at all because it has no
                    // outbound replicas to be behind.
                    //
                    // `n/a` RATHER THAN BLANK, and that is not cosmetic: this
                    // row is parsed POSITIONALLY -- `$10 seq_lag, $12
                    // live_replicas` in both failover_bystander_drill and
                    // failover_churn_drill -- and an empty value collapses
                    // under awk's field splitting, shifting $10 onto
                    // `live_replicas` and losing $12 entirely. A column that
                    // disappears is not a narrower column.
                    let lag_raw = info_field(addr, &tls, "seq_lag:");
                    let lag = lag_raw.as_deref().map_or("n/a", human_unknown);
                    let live = info_field(addr, &tls, "live_replicas:").unwrap_or_default();
                    let epoch = info_field(addr, &tls, "role_epoch:").unwrap_or_default();
                    let reported = info_field(addr, &tls, "build:").unwrap_or_default();
                    let build = flint_build::display(&reported, env!("CARGO_PKG_VERSION"));
                    println!(
                        "pair {i}    {addr}  {role:<7} epoch {epoch:<7} build {build:<10} seq_lag {lag:<5} live_replicas {live}"
                    );
                }
                None => println!("pair {i}    {addr}  DOWN"),
            }
        }
    }
    for i in 0..inv.proxies.len() {
        // The proxy's client port is plaintext (frontend TLS is separate
        // from the internal mesh): probe it without the mesh cert.
        let up = proxy_up(inv, i);
        // BUG-0083: "-" now means the proxy answered and named no build.
        // A failure to ASK says so instead, rather than hiding behind the
        // same dash.
        let build = match proxystats_field(inv, i, "build:") {
            Ok(Some(b)) => flint_build::display(&b, env!("CARGO_PKG_VERSION")).to_string(),
            Ok(None) => "-".into(),
            Err(e) => format!("<unreadable: {e}>"),
        };
        // BUG-0139: this printed `inv.proxies[i]`, the BIND line, beside an
        // up/DOWN that `proxy_up` had decided against `proxy_dial` — a
        // different string. On the playground that meant reporting
        // `0.0.0.0:7379 up` having actually probed `try.crestwayai.com:7379`,
        // so the row named an address it never tested and hid the one that
        // carries the tenant-facing DNS and cert.
        println!(
            "proxy     {}  {:<6} build {build}",
            proxy_dial(inv, i),
            if up { "up" } else { "DOWN" }
        );
    }
    // ops ADR-0050 D4: each co-processor, from its own FLINTINFO over the
    // mesh, so a roll's verdict (ops roll-fleet.sh) can see the build that
    // `upgrade` asserted. A failure to ask is said, never a dash: unknown is
    // not "no build".
    for (fam, addr) in &inv.coprocs {
        let (up, build) = match call(addr, &tls, &["FLINTINFO"]) {
            Ok(Value::Bulk(Some(raw))) => {
                let body = String::from_utf8_lossy(&raw).into_owned();
                let reported = body
                    .split(['\r', '\n'])
                    .find_map(|l| l.strip_prefix("build:"))
                    .map(|b| b.trim().to_string())
                    .filter(|b| !b.is_empty());
                let shown = match reported {
                    Some(b) => flint_build::display(&b, env!("CARGO_PKG_VERSION")).to_string(),
                    None => "-".into(),
                };
                (true, shown)
            }
            Ok(other) => (true, format!("<unreadable: FLINTINFO answered {other:?}>")),
            Err(e) => (false, format!("<unreadable: {e}>")),
        };
        println!(
            "coproc    {fam} {addr}  {:<6} build {build}",
            if up { "up" } else { "DOWN" }
        );
    }
    // Printed even when empty is NOT an option here: an absent controller
    // row means the CP has heard from nobody, which during a roll is the
    // difference between "supervised" and "not". Say so rather than
    // rendering nothing and letting silence read as fine.
    if controller_rows.is_empty() {
        println!("controller          NONE REPORTING  (no controller has registered with the CP)");
    } else {
        for row in controller_rows {
            println!("controller  {row}");
        }
    }
    // Optional fleet-agent add-on: the `agent <addr>` inventory key starts
    // a flint-agent binary if one sits in the bins dir. The agent (fleet
    // metering/insights/automation) is not part of this repository; without
    // the binary the key simply has nothing to start.
    if let Some(agent) = &inv.agent {
        // BUG-0139: `http://0.0.0.0:9464/metrics` is not a URL anyone can
        // open. A wildcard `agent` line also means the agent runs HERE —
        // is_local_host is true for it, so agent_runner placed it on the
        // orchestrator — which makes loopback both correct and reachable
        // from wherever this status was run.
        let shown = if is_wildcard_host(host_of(agent)) {
            format!("127.0.0.1:{}", port_of(agent))
        } else {
            agent.clone()
        };
        println!("agent     metrics http://{shown}/metrics");
    }
}

/// Knobs that MUST agree between the members of a pair (ADR-0014 D2).
///
/// Every one of these is read from a node's own arguments, so a roll that
/// updated one member and not the other leaves a pair that behaves one way
/// while its survivor behaves another — visible only during the failover
/// that needed it. Nothing in the fleet compared them before this.
///
/// Deliberately excludes everything that is STATE rather than
/// configuration: role, epoch, seq_lag, live_replicas, sst_bytes, disk_*,
/// and every counter. Those differ between a master and its replica by
/// definition, and listing them here would produce drift on every healthy
/// pair — a red that means nothing is a red nobody reads.
const PAIR_KNOBS: &[&str] = &[
    // Divergent eviction policy across a pair is the BUG-0069 condition:
    // one side reclaims while the other fills to -QUOTA. It belongs here
    // and not only in verify, so a fleet that drifts AFTER deploy is
    // reported rather than only refused at the gate.
    "evictable_ns:",
    "lag_soft_ms:",
    "lag_hard_ms:",
    "min_replicas_to_write:",
    "widowed_grace_ms:",
    "fullsync_max:",
    "wal_fsync_ms:",
    "max_conns:",
];

/// Below this, a difference is assumed to be a roll in progress rather
/// than drift. `upgrade` restarts one member at a time and waits for it to
/// converge, so a seat younger than this may legitimately not match its
/// partner yet.
///
/// The ADR names the failure this avoids: a check whose red means "unlucky
/// timing" is a check people re-run instead of read. Suppressing here
/// costs a delayed report; not suppressing costs the report's credibility.
/// Overridable with FLINT_ROLL_GRACE_MS so a drill can exercise both sides
/// of the boundary without a two-minute sleep — the same shrink the
/// rotation drill applies to its drain window.
fn roll_grace_ms() -> u64 {
    std::env::var("FLINT_ROLL_GRACE_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(120_000)
}

fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// One JSON document describing the whole fleet (ADR-0014 D2).
///
/// Rendered from the same dials the human `status` uses, so the two cannot
/// disagree. `--json` rather than a daemon or a port: the AMI already ships
/// flintctl, a new listener would be attack surface for questions flintctl
/// can already ask, and the time-series surface is the exporter.
fn status_json(inv: &Inventory) {
    let tls = tls_client(inv);
    let mut out = String::from("{\n");

    out.push_str("  \"cp\": [\n");
    let mut controllers: Vec<String> = Vec::new();
    // Did any CP actually answer? Not "is one configured" — see below.
    let mut answered = false;
    for i in 0..inv.cp.len() {
        let seat = &cp_dial(inv, i);
        let up = matches!(call(seat, &tls, &["PING"]), Ok(Value::Simple(s)) if s == "PONG");
        let build = cpinfo_field(seat, &tls, "build:");
        let build_err = match &build {
            Err(e) => format!(", \"build_error\": {}", json_str(e)),
            Ok(_) => String::new(),
        };
        out.push_str(&format!(
            "    {{\"addr\": {}, \"up\": {}, \"build\": {}{build_err}}}{}\n",
            json_str(seat),
            up,
            build
                .ok()
                .flatten()
                .map(|b| json_str(&b))
                .unwrap_or("null".into()),
            if i + 1 < inv.cp.len() { "," } else { "" }
        ));
        if let Some(rows) = cpinfo_controllers(seat, &tls) {
            answered = true;
            controllers.extend(rows);
        }
    }
    out.push_str("  ],\n");

    // Controllers are reported by the CP, not probed: no listener, by
    // design. `null` vs `[]` is load-bearing — null means no CP could be
    // reached to ask, [] means one was and knows of none, and during a
    // roll those mean very different things.
    //
    // The condition used to be `inv.cp.is_empty()`, which is not that
    // distinction: it asks whether a CP was CONFIGURED, not whether one
    // ANSWERED. A fleet with a CP in its inventory that was down reported
    // `controllers: []` — "asked, and there are none" — during exactly the
    // control-plane outage when a reader most needs to know the answer is
    // unavailable rather than empty. Found by the positive control on
    // journal_head: pointing an inventory at a dead CP showed
    // `journal_head: null` beside `controllers: []`, and only one of them
    // could be right.
    if !answered {
        out.push_str("  \"controllers\": null,\n");
    } else {
        out.push_str("  \"controllers\": [");
        out.push_str(
            &controllers
                .iter()
                .map(|r| json_str(r))
                .collect::<Vec<_>>()
                .join(", "),
        );
        out.push_str("],\n");
    }

    let mut drift: Vec<String> = Vec::new();
    let mut suppressed: Vec<String> = Vec::new();
    out.push_str("  \"pairs\": [\n");
    for (i, pair) in inv.pairs.iter().enumerate() {
        out.push_str(&format!("    {{\"pair\": {i}, \"members\": [\n"));
        // Field maps per member, kept for the drift comparison below.
        let mut seen: Vec<(String, Option<std::collections::BTreeMap<String, String>>)> =
            Vec::new();
        for (m, addr) in pair.iter().enumerate() {
            let fields = flintinfo_all(addr, &tls);
            match &fields {
                Some(f) => {
                    let mut kv: Vec<String> = f
                        .iter()
                        .map(|(k, v)| format!("{}: {}", json_str(k), json_str(v)))
                        .collect();
                    kv.sort();
                    out.push_str(&format!(
                        "      {{\"addr\": {}, \"up\": true, {}}}{}\n",
                        json_str(addr),
                        kv.join(", "),
                        if m + 1 < pair.len() { "," } else { "" }
                    ));
                }
                None => out.push_str(&format!(
                    "      {{\"addr\": {}, \"up\": false}}{}\n",
                    json_str(addr),
                    if m + 1 < pair.len() { "," } else { "" }
                )),
            }
            seen.push((addr.clone(), fields));
        }
        out.push_str(&format!(
            "    ]}}{}\n",
            if i + 1 < inv.pairs.len() { "," } else { "" }
        ));

        // THE CHECK NO PER-NODE VIEW CAN DO. Compare every member against
        // the first that answered.
        let live: Vec<_> = seen
            .iter()
            .filter_map(|(a, f)| f.as_ref().map(|f| (a, f)))
            .collect();
        if live.len() > 1 {
            // Why a difference might not be reportable. THREE states, not
            // two: reported, held back because a member is mid-roll, and
            // held back because we cannot tell — a node predating
            // ADR-0014 D2 serves no `uptime_ms` at all.
            //
            // That third case was silently folded into the second. Every
            // fleet older than this change would have had ALL drift
            // suppressed with no trace, and `drift: []` read as "clean"
            // when it meant "not evaluated". Found by running it against
            // the rc.37 playground and noticing `uptime_ms: ['-','-']`
            // rather than by reading the code — the values happened to
            // match, so the empty array looked right.
            let unknown_uptime = live.iter().any(|(_, f)| f.get("uptime_ms").is_none());
            let young = live.iter().any(|(_, f)| {
                f.get("uptime_ms")
                    .and_then(|v| v.parse::<u64>().ok())
                    .is_some_and(|u| u < roll_grace_ms())
            });
            let hold = unknown_uptime || young;
            let (base_addr, base) = live[0];
            for (addr, f) in &live[1..] {
                for knob in PAIR_KNOBS {
                    let k = knob.trim_end_matches(':');
                    let (a, b) = (base.get(k), f.get(k));
                    if a.is_some() && a != b {
                        let note = if unknown_uptime {
                            " (NOT EVALUATED: a member reports no uptime_ms — it predates \
                             ADR-0014 D2, so a roll cannot be told from drift. Roll the \
                             fleet to a build that reports it.)"
                        } else {
                            " (held back: a member has been up less than a roll window)"
                        };
                        let row = format!(
                            "pair {i} {k}: {base_addr}={} {addr}={}{}",
                            a.map(String::as_str).unwrap_or("-"),
                            b.map(String::as_str).unwrap_or("-"),
                            if hold { note } else { "" }
                        );
                        if hold {
                            // Emitted, not discarded. A suppression nobody
                            // can see is indistinguishable from a clean
                            // fleet, which is the whole failure this
                            // report exists to avoid.
                            suppressed.push(row);
                        } else {
                            drift.push(row);
                        }
                    }
                }
            }
        }
    }
    out.push_str("  ],\n");

    out.push_str("  \"proxies\": [\n");
    for i in 0..inv.proxies.len() {
        // BUG-0083: `build: null` means the proxy named no build. A read
        // that failed carries `build_error` instead, so a consumer can tell
        // the two apart -- ADR-0014's status surface is parsed by things
        // that cannot ask a follow-up question.
        let build = proxystats_field(inv, i, "build:");
        let build_err = match &build {
            Err(e) => format!(", \"build_error\": {}", json_str(e)),
            Ok(_) => String::new(),
        };
        out.push_str(&format!(
            "    {{\"addr\": {}, \"up\": {}, \"build\": {}{build_err}}}{}\n",
            // BUG-0141: `addr` named the BIND line beside an `up` decided
            // against proxy_dial. Machine-readable output makes that worse
            // than the human row: a consumer cannot see the discrepancy.
            json_str(&proxy_dial(inv, i)),
            proxy_up(inv, i),
            build
                .ok()
                .flatten()
                .map(|b| json_str(&b))
                .unwrap_or("null".into()),
            if i + 1 < inv.proxies.len() { "," } else { "" }
        ));
    }
    out.push_str("  ],\n");

    // ADR-0014 D2 named "the fleet-journal head" among what this document
    // carries. It was never built and never recorded as dropped — the
    // as-built note simply stopped mentioning it, so the ADR claimed
    // something the code did not do. Same shape as the signing step that
    // left with release.yml: nothing wrong at any one step, and no single
    // diff that said a capability was going.
    //
    // Lines are emitted as STRINGS, not spliced in as raw JSON, even though
    // each is a JSON object. #116 was two JSON objects on one journal line;
    // splicing would let one malformed line make the whole status document
    // unparseable, which is a bad trade for saving the caller a `fromjson`.
    //
    // First CP that answers wins. They serve the same journal, and asking
    // all of them would concatenate duplicates into a fake history.
    match inv
        .cp
        .iter()
        .find_map(|s| journal_head(s, &tls, JOURNAL_HEAD_N))
    {
        Some(lines) => {
            out.push_str("  \"journal_head\": [");
            out.push_str(
                &lines
                    .iter()
                    .map(|l| json_str(l))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            out.push_str("],\n");
        }
        // null, not []: no CP could be asked. An empty array here would say
        // the fleet has done nothing, which during a control-plane outage is
        // the most misleading thing this document could report.
        None => out.push_str("  \"journal_head\": null,\n"),
    }

    out.push_str("  \"drift\": [");
    out.push_str(
        &drift
            .iter()
            .map(|d| json_str(d))
            .collect::<Vec<_>>()
            .join(", "),
    );
    // `drift: []` is only trustworthy when this is empty too. A caller
    // gating on drift alone would read "not evaluated" as "clean".
    out.push_str("],\n  \"drift_not_evaluated\": [");
    out.push_str(
        &suppressed
            .iter()
            .map(|d| json_str(d))
            .collect::<Vec<_>>()
            .join(", "),
    );
    out.push_str("]\n}\n");
    print!("{out}");
    // Exit 0 even with drift: this is a REPORT, and ADR-0014 is explicit
    // that D2 does not reconcile. A caller that wants to gate reads the
    // array — which is why it is always present, empty when clean, rather
    // than omitted.
}

/// Every `key: value` line of one node's FLINTINFO. `None` when the node
/// did not answer — distinct from an empty map, which would mean it
/// answered with nothing.
fn flintinfo_all(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
) -> Option<std::collections::BTreeMap<String, String>> {
    let Ok(Value::Bulk(Some(raw))) = call(addr, tls, &["FLINTINFO"]) else {
        return None;
    };
    Some(
        String::from_utf8_lossy(&raw)
            .split(['\r', '\n'])
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
            .collect(),
    )
}

fn tenant_add(inv: &Inventory, rest: &[String]) {
    let tls = tls_client(inv);
    if let Some(ns) = rest.get(2) {
        ready_namespace(inv, &tls, ns, "tenant add");
    }
    let mut args = vec!["CPADDTENANT"];
    let strs: Vec<&str> = rest.iter().map(|s| s.as_str()).collect();
    args.extend(strs);
    match call_cp(inv, &tls, &args) {
        Ok(Value::Simple(s)) => println!("{s}"),
        other => fail("tenant add failed", &other),
    }
}

/// `tenant add-on-pair <name> <token> <ns> <pair> [k]`: a tenant whose every
/// slot lives on one pair, so its transactions and scripts may span slots
/// (ADR-0053). `<pair>` is a pair's index in the inventory or one of its
/// members; the CP numbers pairs in the order bootstrap and `expand` added
/// them, which is the inventory's.
fn tenant_add_on_pair(inv: &Inventory, rest: &[String]) {
    const USAGE: &str = "usage: tenant add-on-pair <name> <token> <ns> <pair> [k]";
    if !(4..=5).contains(&rest.len()) {
        die(USAGE);
    }
    let pair = pair_index(inv, &rest[3]).to_string();
    let tls = tls_client(inv);
    ready_namespace(inv, &tls, &rest[2], "tenant add-on-pair");
    let mut args = vec!["CPADDTENANTONPAIR", &rest[0], &rest[1], &rest[2], &pair];
    if let Some(k) = rest.get(4) {
        args.push(k);
    }
    match call_cp(inv, &tls, &args) {
        Ok(Value::Simple(s)) => println!("{s}"),
        other => fail("tenant add-on-pair failed", &other),
    }
}

/// The namespaces placed on one pair (CPPLACED). A control plane from before
/// placement answers `unknown`, and has none.
fn placed_namespaces(inv: &Inventory, tls: &Option<Arc<flint_tls::ClientConfig>>) -> Vec<String> {
    match call_cp(inv, tls, &["CPPLACED"]) {
        Ok(Value::Array(Some(rows))) => rows
            .into_iter()
            .filter_map(|r| match r {
                Value::Bulk(Some(b)) => String::from_utf8_lossy(&b)
                    .split(' ')
                    .next()
                    .map(String::from),
                _ => None,
            })
            .collect(),
        Ok(Value::Error(e)) if e.contains("unknown") => Vec::new(),
        other => fail("CPPLACED failed", &other),
    }
}

/// Retire a proxy registration the inventory no longer declares.
///
/// The counterpart to what `verify` reports. Registrations are append-only,
/// so a re-bootstrapped fleet whose proxy identity changed keeps both rows,
/// and tenant placement can shuffle-shard onto the dead one — a tenant that
/// then answers -WRONGPASS at every edge with a byte-correct token.
///
/// Deliberately NOT automatic. `start` runs on every boot, and silently
/// deleting registry rows on boot is the kind of helpfulness that removes a
/// proxy someone meant to keep. verify names it; the operator retires it.
fn retire_proxy(inv: &Inventory, addr: &str) {
    let tls = tls_client(inv);
    let declared: Vec<String> = (0..inv.proxies.len())
        .map(|i| probe_target(inv, i))
        .collect();
    if declared.iter().any(|d| d == addr) {
        die(&format!(
            "refusing: {addr} IS declared in this inventory — retiring it would strip a live \
             proxy from every tenant subset. Remove the proxy line first if that is the intent."
        ));
    }
    match call_cp(inv, &tls, &["CPDELPROXY", addr]) {
        Ok(Value::Simple(s)) => println!("{s}"),
        other => fail("retire-proxy failed", &other),
    }
}

/// Remove a tenant end to end:
/// 1. look up its namespace (the record dies with the delete);
/// 2. revoke the record at the CP (CPDELTENANT): auth dies on the next
///    snapshot push, and the ns's slot-exception rows retire with it;
/// 3. wipe the namespace (`wipe_namespace`), unless another tenant shares it.
///
/// A wipe that fails is reported, and the tenant stays removed. Re-running
/// this cannot finish it, because the record that named the namespace is
/// gone; `tenant wipe <ns>` does (BUG-0260). Until then `tenant add` refuses
/// the namespace, so no new tenant reads what is left in it.
fn tenant_remove(inv: &Inventory, name: &str) {
    let tls = tls_client(inv);
    let tenants = tenant_namespaces(inv, &tls, "tenant remove");
    let Some(ns) = tenants
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, ns)| ns.clone())
    else {
        die(&format!(
            "tenant remove failed: no such tenant {name:?}. If an earlier `tenant remove \
             {name}` printed WIPE FAILED, finish it with `flintctl tenant wipe <its namespace>`."
        ))
    };
    match call_cp(inv, &tls, &["CPDELTENANT", name]) {
        Ok(Value::Simple(s)) => eprintln!("== {s}"),
        other => fail("tenant remove failed", &other),
    }
    if let Some(other) = holder_of(&tenants, &ns, Some(name)) {
        // The wipe would delete the keys of a tenant that still uses them.
        eprintln!("  ns {ns} kept: tenant {other} shares it");
        eprintln!("== tenant {name} removed (ns {ns} kept)");
        return;
    }
    // Exit 0 either way: the tenant IS removed. A script tells a partial
    // removal by its WIPE FAILED or FORGET FAILED line, as ops' playground
    // reaper does.
    if wipe_namespace(inv, &tls, &ns) {
        eprintln!("== tenant {name} removed (ns {ns})");
    } else {
        eprintln!(
            "== tenant {name} removed, but ns {ns} is NOT fully wiped. Finish it with \
             `flintctl tenant wipe {ns}`; until then `tenant add` refuses ns {ns}."
        );
    }
}

/// `tenant wipe <ns>`: wipe a namespace that no tenant holds. It finishes a
/// `tenant remove` whose wipe failed (BUG-0260). It refuses a namespace a
/// tenant holds, whose keys are that tenant's, and exits non-zero until
/// every pair and co-processor has confirmed.
fn tenant_wipe(inv: &Inventory, ns: &str) {
    let tls = tls_client(inv);
    if let Some(holder) = holder_of(&tenant_namespaces(inv, &tls, "tenant wipe"), ns, None) {
        die(&format!(
            "refusing: namespace {ns} is tenant {holder}'s, and a wipe would delete its keys. \
             `tenant remove` wipes a namespace once its last tenant is removed."
        ));
    }
    if !wipe_namespace(inv, &tls, ns) {
        die(&format!(
            "ns {ns} is NOT fully wiped. Re-run `flintctl tenant wipe {ns}` once what failed \
             above answers."
        ));
    }
    eprintln!("== ns {ns} wiped");
}

/// Wipe namespace `ns`: its keys on every pair master (FLINTNS + FLUSHALL)
/// and its index on every co-processor (BUG-0255), which the keys' wipe does
/// not reach. Each step is reported, a step that fails does not stop the
/// others, and every step is idempotent. True when every pair and
/// co-processor confirmed.
fn wipe_namespace(inv: &Inventory, tls: &Option<Arc<flint_tls::ClientConfig>>, ns: &str) -> bool {
    let mut complete = true;
    for (i, members) in inv.pairs.iter().enumerate() {
        // A pair with no master `die`d here, part-way through the pairs and
        // before any co-processor was asked (BUG-0260).
        let wiped = master_of(members, tls, &format!("pair {i}")).and_then(|master| {
            // ONE connection for both: FLINTNS pins this connection's
            // namespace, FLUSHALL then wipes exactly that namespace (a fresh
            // connection would wipe the default ns instead).
            match call_seq(
                &master,
                tls,
                &[&["FLINTNS", ns], &["FLUSHALL"]],
                Duration::from_secs(30),
            ) {
                Ok(_) => Ok(master),
                Err(e) => Err(format!("{master}: {e}")),
            }
        });
        match wiped {
            Ok(master) => eprintln!("  pair {i} ({master}): ns {ns} wiped"),
            Err(why) => {
                complete = false;
                eprintln!(
                    "  pair {i}: ns {ns} WIPE FAILED: {}",
                    why.replace('\n', "\n    ")
                );
            }
        }
    }
    for (addr, forgot) in coproc_forget(inv, tls, ns) {
        match forgot {
            Forgot::Sets(n) => eprintln!("  coproc {addr}: ns {ns} forgotten ({n} set(s))"),
            Forgot::NotRunning => eprintln!("  coproc {addr}: not running, so it holds nothing"),
            Forgot::Failed(e) => {
                complete = false;
                eprintln!(
                    "  coproc {addr}: FORGET FAILED ({e}); its index of ns {ns} stays in its \
                     memory until it restarts, or until `tenant wipe {ns}` or a `tenant add` \
                     on ns {ns} asks again"
                );
            }
        }
    }
    complete
}

/// Every tenant's name and namespace, from the control plane (CPTENANTS).
/// `what` is the command asking, so a failure is reported as that command's.
fn tenant_namespaces(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    what: &str,
) -> Vec<(String, String)> {
    match call_cp(inv, tls, &["CPTENANTS"]) {
        Ok(Value::Bulk(Some(raw))) => parse_tenant_namespaces(&String::from_utf8_lossy(&raw)),
        other => fail(&format!("{what} failed"), &other),
    }
}

/// CPTENANTS answers a line per tenant that starts `<name> <ns>`.
fn parse_tenant_namespaces(listing: &str) -> Vec<(String, String)> {
    listing
        .lines()
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            Some((it.next()?.to_string(), it.next()?.to_string()))
        })
        .collect()
}

/// A tenant other than `except` whose namespace is `ns`. The control plane
/// lets tenants that are not placed share a namespace, and its keys are then
/// all of theirs.
fn holder_of<'a>(
    tenants: &'a [(String, String)],
    ns: &str,
    except: Option<&str>,
) -> Option<&'a str> {
    tenants
        .iter()
        .find(|(name, n)| n == ns && Some(name.as_str()) != except)
        .map(|(name, _)| name.as_str())
}

/// What a co-processor said when asked to forget a namespace.
enum Forgot {
    /// It dropped this many sets (0 when it held none).
    Sets(i64),
    /// Nothing listens at its address. Its index lives only in its memory, so
    /// a co-processor that is not running holds none.
    NotRunning,
    /// It could not say, and why.
    Failed(String),
}

/// Ask every co-processor the inventory declares to forget namespace `ns`
/// (BUG-0255, `FLINTNSDROP`, over the mesh). A co-processor keeps its index
/// of a namespace in memory, which the namespace's wipe does not reach, and
/// a namespace name can be given to a new tenant: until the co-processor
/// restarted, the new tenant read the old one's vectors and their META.
fn coproc_forget(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    ns: &str,
) -> Vec<(String, Forgot)> {
    inv.coprocs
        .iter()
        .map(|(_, addr)| {
            let forgot = match call_seq(addr, tls, &[&["FLINTNSDROP", ns]], Duration::from_secs(10))
            {
                Ok(Value::Integer(n)) => Forgot::Sets(n),
                Ok(other) => Forgot::Failed(format!("answered {other:?}")),
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => Forgot::NotRunning,
                // A co-processor from before BUG-0255 reads any frame that is
                // not FLINTINFO as a malformed FLINTFAM.
                Err(e) if e.to_string().contains("FLINTFAM <token>") => Forgot::Failed(
                    "it predates FLINTNSDROP (BUG-0255); upgrade or restart it".into(),
                ),
                Err(e) => Forgot::Failed(e.to_string()),
            };
            (addr.clone(), forgot)
        })
        .collect()
}

/// Before a tenant is given namespace `ns`, make sure no co-processor still
/// holds an index of it from a tenant removed before (BUG-0255). Refuses the
/// add when one cannot say: the alternative is a tenant that may read another
/// tenant's vectors.
fn forget_before_add(inv: &Inventory, tls: &Option<Arc<flint_tls::ClientConfig>>, ns: &str) {
    for (addr, forgot) in coproc_forget(inv, tls, ns) {
        match forgot {
            Forgot::Sets(0) | Forgot::NotRunning => {}
            Forgot::Sets(n) => {
                eprintln!("  coproc {addr}: forgot {n} set(s) it still held for ns {ns}")
            }
            Forgot::Failed(e) => die(&format!(
                "refusing to add a tenant on namespace {ns}: co-processor {addr} could not \
                 forget it ({e}). It may still hold vectors of a tenant removed from {ns}, \
                 which the new tenant would read (BUG-0255). Re-run when it answers, or \
                 restart it: its index is rebuilt from durable rows."
            )),
        }
    }
}

/// Before a tenant is given namespace `ns`, make sure nothing a removed
/// tenant left in it is there for the new one to read. A namespace another
/// tenant holds is shared on purpose and left alone: what is in it is that
/// tenant's too. Otherwise the add is refused while:
/// - a pair master holds keys in `ns`. A `tenant remove` whose wipe failed
///   leaves them (BUG-0260). flintctl does not wipe them here: whether they
///   are wanted is the operator's to say, with `tenant wipe`;
/// - a pair has no master, or its master cannot count, since either could
///   hold such keys;
/// - a co-processor cannot forget `ns` (`forget_before_add`, BUG-0255).
fn ready_namespace(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    ns: &str,
    what: &str,
) {
    if holder_of(&tenant_namespaces(inv, tls, what), ns, None).is_some() {
        return;
    }
    for (i, members) in inv.pairs.iter().enumerate() {
        let master = master_of(members, tls, &format!("pair {i}")).unwrap_or_else(|why| {
            refuse_namespace(
                ns,
                &format!(
                    "pair {i} has no master to say whether it holds keys in it: {}",
                    why.replace('\n', "\n    ")
                ),
            )
        });
        match call_seq(
            &master,
            tls,
            &[&["FLINTNS", ns], &["DBSIZE"]],
            Duration::from_secs(30),
        ) {
            Ok(Value::Integer(0)) => {}
            Ok(Value::Integer(n)) => refuse_namespace(
                ns,
                &format!(
                    "pair {i} ({master}) still holds {n} key(s) in it. A tenant removed from \
                     {ns} left them, because its wipe did not finish. If nothing in {ns} is \
                     wanted, `flintctl tenant wipe {ns}` clears it"
                ),
            ),
            Ok(other) => refuse_namespace(
                ns,
                &format!("pair {i} ({master}) answered DBSIZE with {other:?}"),
            ),
            Err(e) => refuse_namespace(
                ns,
                &format!("pair {i} ({master}) could not count its keys in it ({e})"),
            ),
        }
    }
    forget_before_add(inv, tls, ns);
}

fn refuse_namespace(ns: &str, why: &str) -> ! {
    die(&format!(
        "refusing to add a tenant on namespace {ns}: {why}. A new tenant there would read a \
         removed tenant's keys (BUG-0260)."
    ))
}

fn expand(inv: &Inventory, inventory_path: &str, pair_spec: &str) {
    let tls = tls_client(inv);
    let pair: Vec<String> = pair_spec.split(',').map(String::from).collect();
    eprintln!("== expand: new pair {pair_spec}");
    // The new pair's group index: appended after the existing pairs, which
    // is where the controller reroll will number it.
    start_pair_nodes(inv, &pair, inv.pairs.len());
    assert!(
        wait_pong(&pair[0], &tls, Duration::from_secs(10)),
        "new master up"
    );
    // "-": the new pair owns no slots yet — capacity joins without
    // re-routing; migration (controller rebalance) moves slots later.
    must(
        "register new pair",
        call_cp(inv, &tls, &["CPADDPAIR", pair_spec, "-"]),
    );
    // Persist to the inventory, then reroll the controller with the new
    // pair list. Controllers are STATELESS (ADR-0004): restarting one is a
    // non-event — it re-derives everything from the nodes' manifests.
    let mut raw = std::fs::read_to_string(inventory_path).expect("inventory");
    raw.push_str(&format!("pair {pair_spec}\n"));
    std::fs::write(inventory_path, raw).expect("inventory update");
    let mut inv2 = inv.clone();
    inv2.pairs.push(pair);
    if inv.controller {
        let t0 = now_ms();
        kill_pidfile(inv, &controller_runner(inv), "controller");
        start_controller(&inv2);
        wait_supervised(&inv2, inv2.pairs.len(), t0);
        // The backup seat pins the SAME pair list; reroll it with the
        // controller or every later set silently omits the change.
        if inv2.backup_to.is_some() {
            kill_pidfile(inv, &backup_runner(inv), "backup");
            start_backup(&inv2);
        }
        eprintln!(
            "  controller rerolled with {} pairs (stateless: a non-event)",
            inv2.pairs.len()
        );
    }
    eprintln!("== expand complete");
}

/// Add a replica to a pair (ADR-0005 D7 topology knob): spawn a fresh
/// replica of the pair's master, wait for it to converge, then CPSETPAIR to
/// append it to the pair's membership. Pure capacity: it owns nothing new,
/// serves reads for tenants that opted into replica reads. Reroll the
/// controller so it supervises the wider member set.
fn add_replica(inv: &Inventory, inventory_path: &str, pair_ref: &str, new: &str) {
    let tls = tls_client(inv);
    // pair_ref is a pair index or any current member address.
    let pair_idx = match pair_ref.parse::<usize>() {
        Ok(i) if i < inv.pairs.len() => i,
        _ => inv
            .pairs
            .iter()
            .position(|p| p.iter().any(|a| a == pair_ref))
            .unwrap_or_else(|| panic!("{pair_ref} is not a pair index or a known member")),
    };
    let master = master_of(&inv.pairs[pair_idx], &tls, &format!("pair {pair_idx}"))
        .unwrap_or_else(|why| die(&why));
    eprintln!("== add-replica: {new} -> pair {pair_idx} (master {master})");

    let d = &inv.statedir;
    let port = port_of(new);
    let mut args = vec![
        "--port".to_string(),
        port.to_string(),
        "--bind".into(),
        host_of(new).to_string(),
        "--engine".into(),
        "rocks".into(),
        "--data-dir".into(),
        node_data_dir(d, port),
        "--journal".into(),
        cp_dial(inv, 0),
        "--replica-of".into(),
        master.clone(),
    ];
    args.extend(internal_args(inv));
    // Spawned with --replica-of: a pair member by construction.
    args.extend(node_tuning_args(inv, true));
    spawn_node(inv, new, &args, &[]);
    assert!(
        wait_pong(new, &tls, node_ready_budget(inv)),
        "new replica up"
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut mark = None;
    while !has_caught_up(new, &master, &tls, &mut mark) {
        assert!(Instant::now() < deadline, "new replica never converged");
        std::thread::sleep(Duration::from_millis(300));
    }
    eprintln!("  new replica converged");

    let mut members = inv.pairs[pair_idx].clone();
    members.push(new.to_string());
    must(
        "CPSETPAIR",
        call(
            &cp_dial(inv, 0),
            &tls,
            &["CPSETPAIR", &pair_idx.to_string(), &members.join(",")],
        ),
    );

    let raw = std::fs::read_to_string(inventory_path).expect("inventory");
    let updated = raw.replace(
        &format!("pair {}", inv.pairs[pair_idx].join(",")),
        &format!("pair {}", members.join(",")),
    );
    std::fs::write(inventory_path, updated).expect("inventory update");
    // The mirror of decommission's call: a pair that just grew back past one
    // member has a peer again, so the existing node — which may have been
    // spawned alone, with the grace off — must start honouring it.
    reconcile_widowed_grace(inv, &members, &tls);
    if inv.controller {
        let t0 = now_ms();
        let mut inv2 = inv.clone();
        inv2.pairs[pair_idx] = members;
        kill_pidfile(inv, &controller_runner(inv), "controller");
        start_controller(&inv2);
        wait_supervised(&inv2, inv2.pairs.len(), t0);
        // The backup seat pins the SAME pair list; reroll it with the
        // controller or every later set silently omits the change.
        if inv2.backup_to.is_some() {
            kill_pidfile(inv, &backup_runner(inv), "backup");
            start_backup(&inv2);
        }
    }
    eprintln!(
        "== add-replica complete: pair {pair_idx} now has an extra replica for D7 read fan-out"
    );
}

fn swap_node(inv: &Inventory, inventory_path: &str, bad: &str, new: &str) {
    let tls = tls_client(inv);
    let Some(pair_idx) = inv.pairs.iter().position(|p| p.iter().any(|a| a == bad)) else {
        panic!("{bad} is not in any pair in the inventory");
    };
    // Refuse to swap a live master out from under the pair: kill/demote it
    // first (the controller will promote the survivor), then swap the seat.
    if info_field(bad, &tls, "role:").as_deref() == Some("master") {
        panic!("{bad} is currently a live MASTER; fail it over first, then swap");
    }
    let master = master_of(&inv.pairs[pair_idx], &tls, &format!("pair {pair_idx}"))
        .unwrap_or_else(|why| die(&why));
    eprintln!("== swap: {bad} -> {new} (pair {pair_idx}, master {master})");

    // Fresh replica on the replacement seat (spawn-a-fresh-node model).
    let d = &inv.statedir;
    let port = port_of(new);
    let mut args = vec![
        "--port".to_string(),
        port.to_string(),
        "--bind".into(),
        host_of(new).to_string(),
        "--engine".into(),
        "rocks".into(),
        "--data-dir".into(),
        node_data_dir(d, port),
        "--journal".into(),
        cp_dial(inv, 0),
        "--replica-of".into(),
        master.clone(),
    ];
    args.extend(internal_args(inv));
    // Spawned with --replica-of: a pair member by construction.
    args.extend(node_tuning_args(inv, true));
    spawn_node(inv, new, &args, &[]);
    assert!(
        wait_pong(new, &tls, node_ready_budget(inv)),
        "replacement up"
    );

    // Wait for full convergence before the seat changes hands.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut mark = None;
    while !has_caught_up(new, &master, &tls, &mut mark) {
        assert!(Instant::now() < deadline, "replacement never converged");
        std::thread::sleep(Duration::from_millis(300));
    }
    eprintln!("  replacement converged");

    // The pair id is the stable identity; membership floats.
    let new_members: Vec<String> = inv.pairs[pair_idx]
        .iter()
        .map(|a| if a == bad { new.to_string() } else { a.clone() })
        .collect();
    must(
        "CPSETPAIR",
        call(
            &cp_dial(inv, 0),
            &tls,
            &["CPSETPAIR", &pair_idx.to_string(), &new_members.join(",")],
        ),
    );
    kill_pidfile(inv, &runner_for(inv, bad), &node_seat_name(port_of(bad)));

    // Persist + reroll the controller onto the new membership.
    let raw = std::fs::read_to_string(inventory_path).expect("inventory");
    let updated = raw.replace(
        &format!("pair {}", inv.pairs[pair_idx].join(",")),
        &format!("pair {}", new_members.join(",")),
    );
    std::fs::write(inventory_path, updated).expect("inventory update");
    if inv.controller {
        let t0 = now_ms();
        let mut inv2 = inv.clone();
        inv2.pairs[pair_idx] = new_members;
        kill_pidfile(inv, &controller_runner(inv), "controller");
        start_controller(&inv2);
        wait_supervised(&inv2, inv2.pairs.len(), t0);
        // The backup seat pins the SAME pair list; reroll it with the
        // controller or every later set silently omits the change.
        if inv2.backup_to.is_some() {
            kill_pidfile(inv, &backup_runner(inv), "backup");
            start_backup(&inv2);
        }
    }
    eprintln!(
        "== swap complete: pair {pair_idx} seat replaced, registry + inventory updated (supervision armed)"
    );
}

// ---------- canary upgrade ----------

fn epoch_counter(epoch: &str) -> Option<u32> {
    epoch
        .trim()
        .trim_matches(|c| c == '(' || c == ')')
        .split(',')
        .nth(1)
        .and_then(|c| c.trim().parse().ok())
}

// Disallowed while replicas roll: ANY role transition. During the master
// phase the promote/demote we issue are expected; Detected/SelfFenced/
// SpareRestored still mean something else broke.
//
// At module scope rather than inside `upgrade` so the gate they configure can
// be tested against them directly. A test that redeclared its own copy would
// keep passing after a kind was added or removed here, which is the failure
// this whole change is about.
const REPLICA_PHASE_DISALLOWED: &[&str] = &[
    "Detected",
    "PromoteIssued",
    "Promoted",
    "Demoted",
    "SelfFenced",
    "SpareRestored",
];
const MASTER_PHASE_DISALLOWED: &[&str] = &["Detected", "SelfFenced", "SpareRestored"];

/// A transition THIS roll is the cause of, and therefore expects to see.
///
/// The master phase takes a pair's master down on purpose. The controller,
/// doing exactly its job, notices that seat unreachable and journals
/// `Detected` — and the gate below then aborted the upgrade on a transition
/// the upgrade had itself produced (OPS-0027). Under CI load the seat stays
/// down long enough to clear "confirmed across required ticks", so it trips
/// there and almost nowhere else.
///
/// The answer is NOT to stop disallowing `Detected`: an uncontrolled failover
/// racing a controlled one is the real thing this gate exists to catch, and
/// dropping the kind would give that up. Bound it instead, which is the shape
/// c134191 already used for the same problem one caller over.
///
/// Three things must all hold, and each one is load-bearing:
///   - the KIND is the one the roll causes (`Detected`, never `SelfFenced` or
///     `SpareRestored` — the roll does not cause those, so they stay fatal);
///   - the SUBJECT is the pair this roll just took down, so another pair
///     failing over during the window is still an abort;
///
/// THE WINDOW IS THE SCAN'S OWN, and there is no second one. The first cut of
/// this carried a `since_ms` of its own, opened after the seat was stopped,
/// on the reasoning that the fenced demote/drain/promote before it should be
/// quiet. That reasoning was wrong and the gate said so within one run:
///
///     UPGRADE ABORTED after pair 0 master roll: unexpected Detected in the
///     fleet journal: {"at_ms":...,"kind":"Detected","subject":"g0",
///     "cause":"master unreachable, confirmed across required ticks"}
///
/// The line provably matched on kind and on subject, so by elimination the
/// only condition that could have rejected it was the window: under load the
/// DRAIN itself makes the old master unreachable for long enough that the
/// controller confirms it before the roll ever reaches the kill. The transient
/// begins at the demote, not at the stop.
///
/// Re-adding a second window would also be dishonest arithmetic. The caller
/// passes the same phase start to both, so `at >= expected.since_ms` could
/// never be false once the scan's own filter had let the line through — a
/// condition that cannot fail, dressed as a bound. One window, named once.
struct ExpectedTransition<'a> {
    kind: &'a str,
    subject: String,
}

/// Journal gate: no event of a disallowed kind since `since_ms`. The fleet
/// journal is the abort signal — an unexpected role transition mid-roll
/// means the fleet is fighting something else; stop adding variables.
fn journal_clean(
    inv: &Inventory,
    since_ms: u64,
    disallowed: &[&str],
    expected: Option<&ExpectedTransition>,
) -> Result<(), String> {
    let tls = tls_client(inv);
    let Ok(Value::Bulk(Some(raw))) = call_cp(inv, &tls, &["CPJOURNALREAD", "500"]) else {
        // FAIL CLOSED: an upgrade must not roll blind. If the journal is
        // unreadable we cannot distinguish "quiet fleet" from "on fire".
        return Err("fleet journal unreachable — refusing to roll without the gate".into());
    };
    scan_journal(
        String::from_utf8_lossy(&raw).lines(),
        since_ms,
        disallowed,
        expected,
    )
}

/// The gate's decision, split from its I/O so the exemption above can be
/// tested. The bug this guards is a WRONGLY WIDENED exemption, which is
/// invisible in a passing roll and only shows up as a real failover being
/// swallowed — so the tests below assert what still aborts, not just what
/// passes.
fn scan_journal<'a>(
    lines: impl Iterator<Item = &'a str>,
    since_ms: u64,
    disallowed: &[&str],
    expected: Option<&ExpectedTransition>,
) -> Result<(), String> {
    for line in lines {
        let at = line
            .split("\"at_ms\":")
            .nth(1)
            .and_then(|r| r.split(',').next())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(0);
        if at < since_ms {
            continue;
        }
        for kind in disallowed {
            if !line.contains(&format!("\"kind\":\"{kind}\"")) {
                continue;
            }
            if let Some(x) = expected
                && *kind == x.kind
                && line.contains(&format!("\"subject\":\"{}\"", x.subject))
            {
                // SAY IT. A silently swallowed transition reads, later,
                // exactly like a gate that never ran.
                eprintln!(
                    "  expected {kind} for {} — this roll took that master down",
                    x.subject
                );
                continue;
            }
            // CARRY THE NUMBERS. The previous version of this said only
            // "unexpected Detected", which is a statement of surprise, not
            // evidence -- working out WHY an exemption had not applied meant
            // converting an epoch out of the payload by hand and correlating
            // it against batched CI output. Say what was expected and what
            // the window was, so the next occurrence is readable in one pass.
            let ctx = match expected {
                Some(x) => format!(
                    " (expected only {} for {}, at_ms >= {since_ms}; this event is at_ms {at})",
                    x.kind, x.subject
                ),
                None => format!(" (no transition is expected here; window at_ms >= {since_ms})"),
            };
            return Err(format!(
                "unexpected {kind} in the fleet journal:{ctx} {line}"
            ));
        }
    }
    Ok(())
}

/// How stale the operator-facing metric surface may be and still gate a roll.
///
/// The agent sweeps about once a second, so this is roughly fifteen sweeps.
/// Deliberately not tight: this gate exists to catch a surface that has
/// STOPPED, not to police jitter on a loaded box, and a flaky abort halfway
/// through a fleet roll is worse than a generous window.
const SURFACE_MAX_AGE_MS: u64 = 15_000;

/// The shortest phase in which a sweep can be REQUIRED to have landed.
///
/// The agent sweeps about once a second, and `upgrade --soak-ms 500` is a real
/// invocation -- canary_drill's `--nodes-only` step is one. Demanding a sweep
/// inside a window shorter than the sweep interval would abort rolls whose
/// surface is working perfectly, so below this floor the freshness budget is
/// all there is, and `say_gates` says which of the two it got.
const SURFACE_SWEEP_MS: u64 = 3_000;

/// What the surface gate found — an enum so a fleet with NO surface cannot be
/// rendered as a fleet whose surface passed.
///
/// This is not a `Result<(), String>` on purpose. An inventory with no `agent`
/// line has no operator-facing surface, which is true of most drill fleets and
/// is not a failure; reporting it as a clean gate would be precisely the
/// "check that cannot fail" this repo keeps cataloguing. The caller has to
/// name which of the two it got.
#[derive(Debug)]
enum Surface {
    /// Present, carrying this fleet's seats, and fresh.
    Verified {
        age_ms: u64,
        seats: usize,
        /// A sweep COMPLETED inside this phase's own window -- the surface was
        /// arriving while the phase ran, not merely present when it ended.
        swept_in_window: bool,
    },
    /// No `agent` line in the inventory: there is nothing to gate on.
    NotConfigured,
}

/// Surface gate (ADR-0043): the operator-facing metric surface is present,
/// carries this fleet's own seats, and is fresh.
///
/// `journal_clean` above answers "is anything WRONG". This answers the
/// question that gate cannot: "is anything ARRIVING". A blank surface passes
/// a soak — nothing on it is red — and OPS-0198 is the local proof that the
/// operator-facing surface can go blank while reading healthy. ADR-0041
/// states the rule for a publisher; a gate is the same statement one step
/// downstream.
///
/// WHY THE AGENT IS ALIVE AT EVERY GATE SITE. `upgrade` goes canary ->
/// replicas -> masters -> `roll_edge`, and `roll_edge` is what rolls the
/// agent. Every gate site is in the node phases, so the surface is stable
/// across all of them. A gate site added AFTER `roll_edge` would be sampling
/// a surface this roll is itself restarting, and would have to WAIT for it
/// rather than refuse — do not copy this call there without that change.
fn surface_fresh(inv: &Inventory, since_ms: u64, now: u64) -> Result<Surface, String> {
    let Some(agent) = inv.agent.as_deref() else {
        return Ok(Surface::NotConfigured);
    };
    let body = metrics_get(agent)?;
    let seats: Vec<&str> = inv.pairs.iter().flatten().map(String::as_str).collect();
    scan_surface(&body, &seats, since_ms, now, SURFACE_MAX_AGE_MS)
}

/// GET the exposition. Raw, because flintctl has no HTTP client and one
/// scrape does not justify a dependency — the same reason `call_cp` speaks
/// RESP by hand.
///
/// FAILS CLOSED, like the journal gate: a surface we cannot read is not a
/// surface that is fine.
fn metrics_get(addr: &str) -> Result<String, String> {
    let refuse = |what: String| format!("{what} — refusing to roll without the surface gate");
    let budget = Duration::from_secs(3);
    // BOUNDED CONNECT, and `tools/gates.sh` was right to refuse the first
    // version of this line. A bare `TcpStream::connect` has no timeout of its
    // own, so an agent host that is blackholed rather than refusing -- a
    // partition, a security-group change, a hung NIC -- parks this call for
    // the kernel's SYN-retry budget, minutes, no matter what read timeout is
    // set after it. That is BUG-0122/0123/0124's family, and here it would
    // land as a GATE THAT HANGS A ROLL INSTEAD OF FAILING IT: the same shape
    // as BUG-0134 one layer up, and the opposite of what this gate is for.
    //
    // `&None` because the agent's exposition is plain HTTP, so this returns
    // `Stream::Plain` and negotiates no TLS.
    let mut s = flint_tls::connect_within(addr, &None, budget)
        .map_err(|e| refuse(format!("metric surface unreachable at {addr}: {e}")))?;
    let _ = s.set_read_timeout(Some(budget));
    let _ = s.set_write_timeout(Some(budget));
    // `Connection: close` so the body ends at EOF; the agent sends it back
    // and drops the stream, so there is no keep-alive to time out against.
    s.write_all(
        format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .map_err(|e| {
        refuse(format!(
            "metric surface at {addr} accepted but would not take a request: {e}"
        ))
    })?;
    let mut raw = String::new();
    s.read_to_string(&mut raw).map_err(|e| {
        refuse(format!(
            "metric surface at {addr} answered nothing readable: {e}"
        ))
    })?;
    let Some((head, body)) = raw.split_once("\r\n\r\n") else {
        return Err(refuse(format!(
            "metric surface at {addr} answered {} bytes with no header break",
            raw.len()
        )));
    };
    let status = head.lines().next().unwrap_or("");
    if !status.starts_with("HTTP/1.1 200") {
        return Err(refuse(format!(
            "metric surface at {addr} answered {status:?}"
        )));
    }
    Ok(body.to_string())
}

/// Read one gauge out of an exposition.
///
/// ANCHORED ON THE WHOLE NAME. `flint_agent_budget_used` is a prefix of
/// `flint_agent_budget_used_by_kind`, so a bare `starts_with` reads the wrong
/// series the day someone adds a longer name — the same way the drill's
/// `build="v2"` count read 10 when a second series arrived carrying that
/// label. A series is its name plus its labels, not a prefix of a line.
fn gauge(body: &str, name: &str) -> Option<u64> {
    body.lines().filter(|l| !l.starts_with('#')).find_map(|l| {
        let rest = l.strip_prefix(name)?;
        let v = rest.strip_prefix(' ')?;
        v.trim().parse::<f64>().ok().map(|f| f as u64)
    })
}

/// The surface gate's DECISION, split from its I/O the way `scan_journal` is
/// split from `journal_clean`, so the whole refusal table is testable without
/// a fleet, an agent or a clock.
fn scan_surface(
    body: &str,
    seats: &[&str],
    since_ms: u64,
    now: u64,
    max_age_ms: u64,
) -> Result<Surface, String> {
    if body.trim().is_empty() {
        return Err(
            "the metric surface answered 200 with an EMPTY body: the exporter is up and \
             publishing nothing, which is the state a soak reads as healthy"
                .into(),
        );
    }
    // PRESENT AND ZERO, not "not 1". An exposition without this line is not
    // this agent's surface — a truncated body, a different process on the
    // port, a future rename — and treating a missing staleness flag as
    // "not stale" is the whole error this gate exists to refuse.
    match gauge(body, "flint_agent_sweep_stale") {
        None => {
            return Err(
                "the metric surface carries no flint_agent_sweep_stale: it cannot say whether \
                 what it is serving is current, so it cannot gate a roll"
                    .into(),
            );
        }
        Some(1) => {
            return Err(
                "the metric surface says flint_agent_sweep_stale 1: every series it is \
                 serving is from an earlier sweep, because the current one could not reach \
                 the control plane (OPS-0214)"
                    .into(),
            );
        }
        Some(_) => {}
    }
    // The agent OMITS this until a sweep has completed, rather than publishing
    // a 0 that would read as 1970 (ADR-0041). Absent therefore means "no sweep
    // has ever reached the fleet", which is a refusal and not an age.
    let Some(at) = gauge(body, "flint_agent_sweep_completed_at_ms") else {
        return Err(
            "the metric surface carries no flint_agent_sweep_completed_at_ms: no sweep has \
             ever reached the fleet, so there is nothing to be fresh"
                .into(),
        );
    };
    if at > now.saturating_add(max_age_ms) {
        return Err(format!(
            "the metric surface reports its last sweep at {at} ms, {} ms in the FUTURE against \
             this host's clock ({now} ms) — a skew that large would make any staleness check \
             pass forever",
            at - now
        ));
    }
    let age_ms = now.saturating_sub(at);
    if age_ms > max_age_ms {
        return Err(format!(
            "the metric surface is {age_ms} ms stale (budget {max_age_ms} ms): it is still \
             answering, and what it answers is from before this roll"
        ));
    }
    // THIS FLEET'S OWN SEATS. `flint_node_up` is emitted for every node of
    // every pair unconditionally -- unlike flint_node_build_info, which is
    // omitted for a seat with no build and would therefore go quiet in
    // exactly the case worth catching. Same discipline as staging-roll.sh:
    // the series must be present under our dimension, not merely present.
    let missing: Vec<&str> = seats
        .iter()
        .copied()
        .filter(|a| !body.contains(&format!("flint_node_up{{node=\"{a}\"")))
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "the metric surface is fresh but does not carry {} of this fleet's {} seats \
             ({}): it is describing a different fleet, has stopped describing part of this \
             one, or spells these seats differently than the inventory does -- the agent \
             reads them back from the control plane, which flintctl configured from this \
             same file, so a spelling difference is itself worth knowing about",
            missing.len(),
            seats.len(),
            missing.join(", ")
        ));
    }
    // PRESENT ACROSS THE WINDOW, not merely present at the end of it. This is
    // the clause the criterion actually asks for -- "verified present for the
    // WHOLE soak" -- and freshness alone does not supply it: a surface that
    // froze the instant the phase began still reads fresh under any budget
    // wider than the phase, which every useful budget is.
    //
    // `since_ms` is when this phase began, in the same unix-ms clock the agent
    // stamps its sweeps with, so a sweep completing at or after it is direct
    // evidence the surface was arriving WHILE the phase ran.
    //
    // REQUIRED ONLY WHEN THE WINDOW COULD CONTAIN A SWEEP. See
    // SURFACE_SWEEP_MS: a 500 ms phase cannot be asked for a sweep the agent
    // was never going to make in it. Below the floor this degrades to the
    // freshness check, and `say_gates` prints which one was obtained rather
    // than letting the weaker reading pass for the stronger.
    let window = now.saturating_sub(since_ms);
    let swept_in_window = at >= since_ms;
    if window >= SURFACE_SWEEP_MS && !swept_in_window {
        return Err(format!(
            "the metric surface is fresh but its last sweep completed at {at} ms, BEFORE \
             this phase began at {since_ms} ms -- nothing arrived during the {window} ms \
             the phase ran. \"Fresh\" here only means the budget is wider than the phase"
        ));
    }
    Ok(Surface::Verified {
        age_ms,
        seats: seats.len(),
        swept_in_window,
    })
}

/// BOTH gates, in one call, so a gate site cannot be added with only one of
/// them. That is not hypothetical tidiness: the journal gate has three call
/// sites today and each one was written by hand, which is how a fourth would
/// arrive missing the surface.
///
/// Returns the surface's verdict so the caller can SAY which gates ran.
fn roll_gate(
    inv: &Inventory,
    since_ms: u64,
    disallowed: &[&str],
    expected: Option<&ExpectedTransition>,
) -> Result<Surface, String> {
    journal_clean(inv, since_ms, disallowed, expected)?;
    // THE SAME WINDOW both gates judge. `since_ms` is when this phase began;
    // the journal gate scans events at or after it, and the surface gate asks
    // whether a sweep landed in it.
    surface_fresh(inv, since_ms, now_ms())
}

/// One line saying what actually gated, printed at every site.
///
/// `NotConfigured` is LOUD. A fleet that quietly lost its `agent` line would
/// otherwise roll on a gate that silently did nothing, and read afterwards
/// exactly like a fleet whose surface was verified.
fn say_gates(s: &Surface) {
    match s {
        Surface::Verified {
            age_ms,
            seats,
            swept_in_window: true,
        } => eprintln!(
            "  gates clean: journal quiet, metric surface swept during this phase \
             ({age_ms}ms old) carrying {seats} seat(s)"
        ),
        // SAID DIFFERENTLY ON PURPOSE. This is the weaker reading -- present
        // and fresh, but the phase was too short to require a sweep inside it
        // -- and a log that spelled both the same way would let the weaker one
        // be read as the criterion being met.
        Surface::Verified {
            age_ms,
            seats,
            swept_in_window: false,
        } => eprintln!(
            "  gates clean: journal quiet, metric surface fresh ({age_ms}ms old) carrying \
             {seats} seat(s) — phase shorter than a sweep, so no sweep was required in it"
        ),
        Surface::NotConfigured => eprintln!(
            "  gates clean: journal quiet. NO SURFACE GATE — this inventory has no `agent` \
             line, so ADR-0043's surface check did not run"
        ),
    }
}

/// What `roll_node` does when the seat is NOT an observed live replica.
///
/// This was a `wipe: bool`, and the bool could not express the third case.
/// `false` did not mean "do not reseed" — it meant "reseed unless the seat
/// happens to look like a replica", and the fallback was silent. Fine for
/// `upgrade`, which wants a best effort. Disqualifying for anything that has
/// to PROMISE the seat's data survives, because the observation and the
/// action are separated by a kill and the controller can promote the seat in
/// between (ADR-0035 D1).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Rejoin {
    /// Always mark for reseed. A dead seat or an ex-master: the lineage is
    /// unknown, and the marker is the only honest contract.
    Reseed,
    /// Warm when the seat IS an observed live replica, reseed-marker when it
    /// is not. What an upgrade wants: roll everything, best effort each.
    WarmIfReplica,
    /// Warm or NOTHING. Refuses instead of falling back, so a caller that
    /// needs the data kept cannot be handed a reseed it did not ask for.
    WarmOnly,
}

/// Roll one node to the new build: kill, respawn on the SAME data dir (an
/// upgrade is a binary swap + warm restart, never a resync) as a replica of
/// `master`, then wait for the build stamp and full convergence.
fn roll_node(
    inv: &Inventory,
    addr: &str,
    master: &str,
    envs: &[(String, String)],
    expect_build: &Option<String>,
    rejoin: Rejoin,
) -> Result<(), String> {
    let tls = tls_client(inv);
    let d = &inv.statedir;
    let port = port_of(addr);
    // Warm restart is only trusted for a seat OBSERVED as a live replica
    // right now: a replica's history is a prefix of the master's by
    // construction, so its binary can be swapped and the tail resumes.
    // Anything else — dead seat, unknown lineage, (ex-)master — resyncs
    // fresh. (Checking after the respawn is a race against the controller
    // fencing a returning zombie; checking BEFORE the kill is not.)
    let observed_replica = info_field(addr, &tls, "role:").as_deref() == Some("replica");
    let wipe = match rejoin {
        Rejoin::Reseed => true,
        Rejoin::WarmIfReplica => !observed_replica,
        // BEFORE `stop_seat`, and that ordering is the whole guarantee: a
        // refusal after the kill would leave the seat DOWN, turning a
        // conservative "I will not do this" into an outage. The existing
        // code already computed the decision here for its own reason (a
        // post-respawn check races the controller fencing a zombie), which
        // is what makes the refusal free.
        Rejoin::WarmOnly => {
            if !observed_replica {
                let saw = info_field(addr, &tls, "role:");
                return Err(format!(
                    "{addr} does not report role:replica (reads {}), so a warm re-attach \
                     cannot promise its data survives — REFUSING rather than marking it \
                     for reseed. Nothing was stopped; the seat is still running. If this \
                     seat should be reseeded onto {master}, that is `restart-node` and it \
                     is a different decision (ADR-0035 D1, D4)",
                    saw.as_deref().unwrap_or("nothing")
                ));
            }
            false
        }
    };
    stop_seat(
        inv,
        &runner_for(inv, addr),
        &node_seat_name(port),
        "flint-server",
        &node_data_dir(d, port),
        Some(port),
    )?;
    if wipe {
        // Ex-masters NEVER warm-rejoin, even durably demoted: their
        // replication cursor is an ex-master's (not a tail position) and
        // their unreplicated suffix may have diverged from the new lineage.
        // The MARKER (not a wipe, #187/#190) hands the server the same
        // contract with a cheap continuation: rewind to a local snapshot the
        // master vouches for, or discard and full-sync when none exists —
        // the exact behaviour the wipe used to force every time. Soak run 29
        // measured the difference this path makes: its chaos driver restarts
        // seats through restart-node -> HERE, so every mid-soak rejoin was
        // still a full re-seed (97 files, 73s of shed writes) while the
        // bring-up's `start` path rewound in under a second.
        std::thread::sleep(Duration::from_millis(300));
        mark_reseed_node(
            inv,
            &runner_for(inv, addr),
            port,
            &format!("superseded copy rejoining the lineage held by {master}"),
        )?;
    }
    let mut args = vec![
        "--port".to_string(),
        port.to_string(),
        "--bind".into(),
        host_of(addr).to_string(),
        "--engine".into(),
        "rocks".into(),
        "--data-dir".into(),
        node_data_dir(d, port),
        "--journal".into(),
        cp_dial(inv, 0),
        "--replica-of".into(),
        master.to_string(),
    ];
    // The pair's snapshot dir on this seat's host, so a marked rejoin can
    // rewind (same plumbing as start_pair_nodes).
    if let Some(gi) = inv.pairs.iter().position(|p| p.iter().any(|a| a == addr)) {
        args.extend(["--rewind-snaps".into(), format!("{d}/snaps/g{gi}")]);
    }
    args.extend(internal_args(inv));
    // Spawned with --replica-of: a pair member by construction.
    args.extend(node_tuning_args(inv, true));
    spawn_node(inv, addr, &args, envs);
    if !wait_pong(addr, &tls, node_ready_budget(inv)) {
        return Err(format!("{addr} did not come back after the binary swap"));
    }
    if let Some(want) = expect_build {
        // BUG-0083, node half. This was
        //
        //     let got = info_field(addr, &tls, "build:").unwrap_or_default();
        //     if &got != want { return Err(format!("{addr} reports build {got:?} ...")) }
        //
        // and `unwrap_or_default()` turned a FAILED READ into `""`, so the
        // roll aborted saying `reports build "", expected "v0.1.0-rc.67"`.
        // That is not merely undifferentiated like the proxy half was -- it
        // is FALSE. The node reported nothing; the sentence quotes it saying
        // the empty string, and sends the reader hunting a build-stamping
        // defect on a node that was never successfully asked.
        //
        // Three outcomes, same as `proxystats_field`, through the same tested
        // classifier.
        let got = match call(addr, &tls, &["FLINTINFO"]) {
            Ok(v) => field_from_reply(&v, "build:"),
            Err(e) => Err(format!("could not read FLINTINFO: {e}")),
        };
        match got {
            Ok(Some(g)) if &g == want => {}
            Ok(Some(g)) => {
                return Err(format!("{addr} reports build {g:?}, expected {want:?}"));
            }
            Ok(None) => {
                return Err(format!(
                    "{addr} answered FLINTINFO but named no build, expected {want:?}"
                ));
            }
            Err(e) => {
                return Err(format!(
                    "{addr} could not be asked for its build: {e}. This is a FAILED \
                     READ, not a node reporting the wrong build (BUG-0083)"
                ));
            }
        }
    }
    // Converged again (warm restart: the tail resumes from its own data).
    // Under LIVE write load seq_lag hovers above zero by design (writes
    // keep arriving between acks), so convergence here is sequence lag zero
    // OR time lag comfortably inside the healthy band. The master-phase
    // DRAIN check stays strictly seq_lag==0 — writes are fenced off there.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut mark = None;
    loop {
        // The seat rolled, not only the pair's freshest replica (BUG-0305).
        let seat = has_caught_up(addr, master, &tls, &mut mark);
        let seq0 = info_field(master, &tls, "seq_lag:").as_deref() == Some("0");
        let time_ok = info_field(master, &tls, "lag_ms:")
            .and_then(|v| v.parse::<u64>().ok())
            .is_some_and(|ms| ms < 500);
        if seat && (seq0 || time_ok) {
            return Ok(());
        }
        if Instant::now() > deadline {
            // NAME THE CAUSE, not just the symptom. This message used to be the
            // whole of what a failed soak reported, and "never reconverged"
            // reads as "the replica is up and behind" -- one of two very
            // different states. On 2026-08-27 it was the other one: the seat had
            // EXITED on a purged WAL (BUG-0062), and the real cause sat in a
            // seat log on another host that nobody opens without a reason to.
            // The reason belongs here.
            //
            // Everything above polls the MASTER's view of its replica and never
            // asks the replica anything, so the one question that separates the
            // two states -- is it still there? -- was never put. Asked once, at
            // the deadline, where its cost is nothing.
            let lag = info_field(master, &tls, "seq_lag:").unwrap_or_else(|| "?".into());
            let lag_ms = info_field(master, &tls, "lag_ms:").unwrap_or_else(|| "?".into());
            // The replica is asked ONCE, here. See `reconverge_failure`.
            let alive = info_field(addr, &tls, "last_applied:");
            return Err(reconverge_failure(
                addr,
                master,
                alive.as_deref(),
                &lag,
                &lag_ms,
            ));
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// A member's place in the pair's stream: its role epoch, then its replication
/// cursor. `None` unless it answers as a replica.
fn replica_position(addr: &str, tls: &Option<Arc<flint_tls::ClientConfig>>) -> Option<(u32, u64)> {
    if info_field(addr, tls, "role:").as_deref() != Some("replica") {
        return None;
    }
    Some((
        info_field(addr, tls, "role_epoch:").and_then(|e| epoch_counter(&e))?,
        info_field(addr, tls, "last_applied:")?.parse().ok()?,
    ))
}

/// How far behind a seat may run and still count as caught up.
const CAUGHT_UP_WITHIN: Duration = Duration::from_secs(2);

/// Whether `seat` holds everything `master` did a moment ago: called in a
/// loop, it marks where the master stands and answers true once the seat has
/// passed the mark. A mark not reached in [`CAUGHT_UP_WITHIN`] is taken again.
///
/// ASKED OF THE SEAT (BUG-0305). The master's `seq_lag` and `lag_ms` describe
/// its FRESHEST replica, so on a pair of three they read zero while the seat
/// being waited for has nothing. And against a mark, not the master's present
/// position, which under live writes no replica is ever at.
fn has_caught_up(
    seat: &str,
    master: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    mark: &mut Option<(u64, Instant)>,
) -> bool {
    let at = replica_position(seat, tls).map(|(_, at)| at);
    if matches!((at, *mark), (Some(at), Some((m, _))) if at >= m) {
        return true;
    }
    if mark.is_none_or(|(_, taken)| taken.elapsed() >= CAUGHT_UP_WITHIN) {
        *mark = info_field(master, tls, "latest_seq:")
            .and_then(|v| v.parse().ok())
            .map(|m| (m, Instant::now()));
    }
    false
}

/// The member to hand `old_master`'s role to: the replica that holds the most
/// (BUG-0305), first in the inventory among equals.
///
/// Not one that follows another replica of the pair, as the third member did
/// after a planned failover by an older flintctl: its cursor counts in that
/// replica's numbering, so nothing here can say how far it has got.
fn handover_target(
    pair: &[String],
    old_master: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
) -> Option<String> {
    freshest(
        pair.iter()
            .filter(|a| *a != old_master)
            .filter(|a| {
                let up = info_field(a, tls, "replica_of:");
                !up.is_some_and(|up| up != old_master && pair.contains(&up))
            })
            .filter_map(|a| Some((a.clone(), replica_position(a, tls)?))),
    )
}

fn freshest(members: impl Iterator<Item = (String, (u32, u64))>) -> Option<String> {
    members
        .reduce(|best, m| if m.1 > best.1 { m } else { best })
        .map(|(a, _)| a)
}

/// The loss-critical failover core, shared by `upgrade` and `failover`:
/// fence at an epoch above everything either member has seen, then DEMOTE
/// the old master FIRST (it stops acking writes), DRAIN (its replica
/// applies every acked write), commit the CPFENCE record (ADR-0018), and
/// only THEN PROMOTE the new master.
/// Demote-first is what makes it lossless — a promote-first window lets the
/// old master ack writes the new lineage never contains; the no-master gap
/// between demote and promote is absorbed by the proxy's retry budget
/// (latency, not loss). The drain also guarantees the promotion target is
/// caught up, so a lagging replica never freezes an incomplete dataset.
/// Returns the promoted epoch counter.
fn controlled_failover(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    pair: &[String],
    old_master: &str,
    new_master: &str,
) -> u32 {
    // BEFORE ANYTHING IS DEMOTED: a target that is far behind would hold the
    // pair without a master for as long as it takes to drain, and past the
    // drain's deadline leave it with none.
    let mut mark = None;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !has_caught_up(new_master, old_master, tls, &mut mark) {
        if Instant::now() >= deadline {
            die(&format!(
                "{new_master} is not keeping up with {old_master} (at {}, the master was at {}), \
                 and it is the furthest-on replica of the pair. Nothing was demoted; \
                 {old_master} is still the master.",
                info_field(new_master, tls, "last_applied:").unwrap_or_else(|| "?".into()),
                mark.map_or_else(|| "?".into(), |(m, _)| m.to_string()),
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let next = pair
        .iter()
        .filter_map(|a| info_field(a, tls, "role_epoch:"))
        .filter_map(|e| epoch_counter(&e))
        .max()
        .unwrap_or(1)
        + 1;
    // TELL THE CONTROLLER THE GAP IS PLANNED (BUG-0207), before the demote
    // opens it. Without this the controller sees two replicas for `confirm`
    // ticks and promotes the old master into the gap, and the promotion below
    // lands at the same role epoch. Best effort: an older CP refuses the verb,
    // and then the handover proceeds exactly as it did before the fix.
    let hold = HandoverHold::take(inv, tls, old_master);
    match call(old_master, tls, &["FLINTDEMOTE", "0", &next.to_string()]) {
        Ok(Value::Simple(_)) => {}
        Ok(Value::Error(e)) if e.starts_with("FENCED") => {}
        other => {
            hold.release();
            fail(&format!("demotion of {old_master} failed"), &other)
        }
    }
    let drain_start = Instant::now();
    let drain_deadline = drain_start + Duration::from_secs(30);
    let floor = handover_drain_floor();
    loop {
        let lag = info_field(old_master, tls, "seq_lag:");
        // THE TARGET'S OWN CURSOR, not only the master's view (BUG-0305):
        // `seq_lag` is the freshest replica's, and on a pair of three that may
        // be the member NOT being promoted. The master takes no writes now, so
        // where it ends is fixed.
        let ends = info_field(old_master, tls, "latest_seq:").and_then(|v| v.parse::<u64>().ok());
        let at = replica_position(new_master, tls).map(|(_, at)| at);
        let drained = matches!((at, ends), (Some(at), Some(ends)) if at >= ends);
        if lag.as_deref() == Some("0") && drained && drain_start.elapsed() >= floor {
            break;
        }
        // Refreshed only while the old master ANSWERS: a master that died
        // mid-handover is a real outage, and the controller should have it
        // within one hold, not at this loop's deadline.
        if lag.is_some() {
            hold.refresh();
        }
        if Instant::now() >= drain_deadline {
            hold.release();
            panic!(
                "replica never drained the demoted master {old_master}'s tail: {new_master} is \
                 at {at:?} and the master ends at {ends:?}"
            );
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    hold.refresh();
    // ADR-0018: the fencing record commits BEFORE the promotion, exactly as
    // the controller does. This is NOT the best-effort hint CPPROMOTED was —
    // it is what makes the promotion stick: the new master's own lease
    // renewals are answered against this record, so an unrecorded promotion
    // gets -SUPERSEDED and re-fences within a renewal interval. CPFENCE also
    // bumps the CP version and wakes watching proxies, subsuming CPPROMOTED's
    // notify role (#91) — which matters MORE on this planned path, where the
    // demoted old master stays up and the only reactive signal a proxy gets
    // is -READONLY on a write it already accepted.
    //
    // Mandatory, deliberately inverting the old "a CP that is down must
    // never make a maintenance failover fail": under CP-held leases a
    // promotion the CP never recorded is not a failover, it is a ~ttl/3
    // write window followed by a fence. Failing HERE is safe — the pair is
    // demoted and drained, nothing is lost, and the controller (or a re-run)
    // completes the handoff once the CP is reachable again.
    match call_cp(inv, tls, &["CPFENCE", new_master]) {
        Ok(Value::Simple(_)) => {}
        other => {
            // The message promises the controller will finish the handoff, so
            // it must not be left standing down behind our hold.
            hold.release();
            fail(
                &format!(
                    "CPFENCE {new_master} did not commit — refusing to promote without \
                     a fencing record (the pair is demoted and drained; re-run once \
                     the CP is reachable, or the controller will finish the handoff)"
                ),
                &other,
            )
        }
    }
    match call(
        new_master,
        tls,
        &["FLINTPROMOTE", "0", &(next + 1).to_string()],
    ) {
        Ok(Value::Simple(_)) => {}
        other => {
            hold.release();
            fail(
                &format!("promotion of {new_master} at (0,{}) failed", next + 1),
                &other,
            )
        }
    }
    // THE OTHER MEMBERS FOLLOW IT (BUG-0305). The controller tells them when
    // the promotion is its own (BUG-0076), and nothing told them when it was
    // this one: on a pair of three the third member went on following the
    // demoted master. The old master is not told here, because it is restarted
    // as a replica of the new one next. As in the controller, this moves an
    // address and decides nothing, so a member that declines does not fail a
    // promotion that has already happened.
    for other in pair.iter().filter(|a| *a != old_master && *a != new_master) {
        match call(other, tls, &["FLINTFOLLOW", new_master]) {
            Ok(Value::Simple(_)) => eprintln!("  {other} now follows {new_master}"),
            Ok(v) => eprintln!("  {other} declined to follow {new_master}: {v:?}"),
            Err(e) => eprintln!("  {other} could not be told to follow {new_master}: {e}"),
        }
    }
    hold.release();
    next + 1
}

/// The shortest the drain may take, 0 unless `FLINT_HANDOVER_DRAIN_FLOOR_MS`
/// says otherwise (BUG-0207). A drill knob, like FLINT_ROLL_GRACE_MS: on a
/// laptop the drain finishes in milliseconds, inside the controller's
/// `confirm` window, so the race the hold exists for cannot be reproduced on
/// demand without holding the gap open. `handover_hold_drill` sets it.
fn handover_drain_floor() -> Duration {
    Duration::from_millis(
        std::env::var("FLINT_HANDOVER_DRAIN_FLOOR_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
    )
}

/// How long one handover hold lasts (BUG-0207). Short on purpose and
/// refreshed while the drain makes progress, so a `flintctl` that dies holding
/// one keeps the controller off the pair for seconds, not for the drain's
/// 30-second deadline.
const HANDOVER_HOLD_MS: u64 = 5_000;

/// A planned handover's hold on the control plane (`CPHANDOVER`, BUG-0207):
/// while it is live the controller does not promote into the gap between the
/// demote and the promote. Every method is best effort. If the CP would not
/// take the hold (an older CP refuses the verb), the handover goes ahead as
/// it did before the fix, and refresh and release cost nothing.
struct HandoverHold<'a> {
    inv: &'a Inventory,
    tls: &'a Option<Arc<flint_tls::ClientConfig>>,
    member: &'a str,
    held: bool,
    refreshed: std::cell::Cell<Instant>,
}

impl<'a> HandoverHold<'a> {
    fn take(
        inv: &'a Inventory,
        tls: &'a Option<Arc<flint_tls::ClientConfig>>,
        member: &'a str,
    ) -> Self {
        let held = Self::send(inv, tls, member, HANDOVER_HOLD_MS);
        if !held {
            eprintln!(
                "  note: the control plane took no handover hold for {member} (an older CP?), \
                 so the controller may fail this pair over during the handover (BUG-0207)"
            );
        }
        HandoverHold {
            inv,
            tls,
            member,
            held,
            refreshed: std::cell::Cell::new(Instant::now()),
        }
    }

    /// Extend the hold, at most once a second.
    fn refresh(&self) {
        if self.held && self.refreshed.get().elapsed() >= Duration::from_secs(1) {
            Self::send(self.inv, self.tls, self.member, HANDOVER_HOLD_MS);
            self.refreshed.set(Instant::now());
        }
    }

    /// End the hold: the handover is done, or failed and the controller is
    /// the one to finish it.
    fn release(&self) {
        if self.held {
            Self::send(self.inv, self.tls, self.member, 0);
        }
    }

    fn send(
        inv: &Inventory,
        tls: &Option<Arc<flint_tls::ClientConfig>>,
        member: &str,
        ms: u64,
    ) -> bool {
        matches!(
            call_cp(inv, tls, &["CPHANDOVER", member, &ms.to_string()]),
            Ok(Value::Simple(_))
        )
    }
}

/// `flintctl failover <node>`: a graceful, epoch-fenced handoff of a LIVE
/// master to its replica — the same demote→drain→promote core the upgrade
/// uses — after which the ex-master rejoins as a fresh replica of the new
/// master (wipe + checkpoint resync, the demote contract). No build change.
/// The one clean way to hand off a master on demand: run it before taking a
/// master out for maintenance or `decommission-node`.
/// Resolve a pair reference (index or any member address) to its live
/// master address.
/// How long to wait for a pair to have a master before saying it has none.
///
/// 10 s, matching the budget the cold-start probe already used. A promotion is
/// hundreds of milliseconds; this is ~20x that, so it covers a failover in
/// flight without hiding a pair that is genuinely down.
const MASTER_PROBE_ATTEMPTS: u32 = 40;
const MASTER_PROBE_INTERVAL: Duration = Duration::from_millis(250);

/// A pair's master, waited for rather than sampled once.
///
/// FOUND BY THE M2 SOAK AT KILL 449 (BUG-0119). Four call sites did a
/// single-pass `find` over a pair's members and panicked if neither answered
/// `role: master` at that instant:
///
///     restart 172.31.74.168:7001: panicked at flint-ctl/src/main.rs
///     pair 0 has no reachable master
///
/// The status block taken moments later said `172.31.78.236:7002 master epoch
/// (0,214)`. There WAS a master. It was mid-transition when the question was
/// asked, and a promotion takes hundreds of milliseconds — so "no master right
/// now" is a TRANSIENT, and a single probe is a coin toss weighted by how
/// recently something failed over.
///
/// The cold-start path already knew this and gave the same probe a 40 x 250 ms
/// budget before degrading. This is that budget, shared, so the four sites
/// stop disagreeing with the fifth.
///
/// AND IT RETURNS Err RATHER THAN PANICKING. A panic in an operator tool
/// prints a backtrace hint and no remedy; the error below names every member
/// and what each one answered, which is the difference between "the pair is
/// gone" and "you asked during a failover" (ADR-0028).
fn master_of(
    members: &[String],
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    what: &str,
) -> Result<String, String> {
    let mut roles: Vec<Option<String>> = Vec::new();
    for attempt in 0..MASTER_PROBE_ATTEMPTS {
        roles = members
            .iter()
            .map(|a| info_field(a, tls, "role:"))
            .collect();
        if let Some((addr, _)) = members
            .iter()
            .zip(&roles)
            .find(|(_, r)| r.as_deref() == Some("master"))
        {
            return Ok(addr.clone());
        }
        if attempt + 1 < MASTER_PROBE_ATTEMPTS {
            std::thread::sleep(MASTER_PROBE_INTERVAL);
        }
    }
    Err(no_master_message(members, &roles, what))
}

/// The refusal text, split from the probing so it can be tested without a
/// fleet.
///
/// ADR-0028: a failure names only what it OBSERVED. The panic this replaces
/// named a conclusion -- "no reachable master" -- and nothing it saw, so an
/// operator could not tell a pair that is GONE from one they asked about
/// during a failover. That is the difference between paging someone and
/// running the command again.
fn no_master_message(members: &[String], roles: &[Option<String>], what: &str) -> String {
    let seen = members
        .iter()
        .zip(roles)
        .map(|(a, r)| {
            format!(
                "\n      {a}  role: {}",
                r.as_deref().unwrap_or("<unreadable>")
            )
        })
        .collect::<String>();
    format!(
        "{what} has no reachable master after {}s. What each member answered:{seen}\n\
         A promotion may be in flight -- the controller resolves that on its own, and\n\
         `status` will show a master once it has. This is NOT the same as the pair\n\
         being gone, and re-running is the right response to it.",
        MASTER_PROBE_ATTEMPTS * MASTER_PROBE_INTERVAL.as_millis() as u32 / 1000
    )
}

fn pair_master(
    inv: &Inventory,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    pair_ref: &str,
) -> String {
    let idx = pair_index(inv, pair_ref);
    master_of(&inv.pairs[idx], tls, &format!("pair {idx}")).unwrap_or_else(|why| die(&why))
}

/// A pair named by its inventory index or by any of its members.
fn pair_index(inv: &Inventory, pair_ref: &str) -> usize {
    match pair_ref.parse::<usize>() {
        Ok(i) if i < inv.pairs.len() => i,
        _ => inv
            .pairs
            .iter()
            .position(|p| p.iter().any(|a| a == pair_ref))
            .unwrap_or_else(|| panic!("{pair_ref} is not a pair index or a known member")),
    }
}

/// `flintctl migrate-slots <ns> <lo-hi> <src> <dest>`: move a contiguous
/// slot range of ONE namespace from src's master to dest's master — the
/// same epoch-fenced FLINTMIGRATEIN cutover the auto-rebalancer uses, then
/// committed to the CP (CPSETSLOT) so every proxy (cold-started ones
/// included) routes it from the snapshot, not from -MOVED discovery. A live
/// writer sees a brief -TRYAGAIN / -MOVED bridge per slot, never loss.
/// Operator control for capacity moves the size-policy rebalancer would not
/// make on its own.
fn migrate_slots(inv: &Inventory, ns: &str, range: &str, src: &str, dest: &str) {
    let tls = tls_client(inv);
    let (lo, hi) = range
        .split_once('-')
        .and_then(|(a, b)| Some((a.parse::<u16>().ok()?, b.parse::<u16>().ok()?)))
        .unwrap_or_else(|| panic!("range must be lo-hi, e.g. 8000-8191 (got {range:?})"));
    assert!(lo <= hi, "range lo must be <= hi ({lo}-{hi})");
    assert!(hi < 16384, "slots are 0..16383 (got hi={hi})");
    if placed_namespaces(inv, &tls).iter().any(|p| p == ns) {
        die(&format!(
            "refusing: namespace {ns} belongs to a tenant placed on one pair (ADR-0053). \
             Its transactions span its slots, and a slot of it on another pair would \
             split them; a placed tenant does not move in this release"
        ));
    }
    let src_master = pair_master(inv, &tls, src);
    let dest_master = pair_master(inv, &tls, dest);
    assert!(
        src_master != dest_master,
        "src and dest resolve to the same master ({src_master}); nothing to move"
    );
    eprintln!(
        "== migrate-slots {ns} {lo}-{hi}: {src_master} -> {dest_master} ({} slot(s))",
        hi - lo + 1
    );
    let mut moved = 0u32;
    for slot in lo..=hi {
        match call_slow(
            &dest_master,
            &tls,
            &[
                "FLINTMIGRATEIN",
                &src_master,
                &slot.to_string(),
                &dest_master,
                ns,
            ],
            Duration::from_secs(120),
        ) {
            Ok(Value::Simple(_)) => {
                // Option B: commit ownership truth to the CP so proxies route
                // it from the snapshot. Best-effort — the -MOVED bridge still
                // routes correctly until the row lands, and CPSETSLOT is
                // idempotent to re-set.
                match call(
                    &cp_dial(inv, 0),
                    &tls,
                    &["CPSETSLOT", ns, &slot.to_string(), &dest_master],
                ) {
                    Ok(Value::Simple(_)) => {}
                    other => eprintln!(
                        "  warn: CPSETSLOT {ns}/{slot} not committed: {} (the -MOVED bridge still routes)",
                        reply_err(&other)
                    ),
                }
                moved += 1;
            }
            other => fail(
                &format!("migrate {ns}/{slot} {src_master}->{dest_master} failed"),
                &other,
            ),
        }
    }
    eprintln!("== migrate-slots complete: {moved} slot(s) now owned by {dest_master}");
    status(inv);
}

fn failover(inv: &Inventory, node: &str) {
    let tls = tls_client(inv);
    let Some(pair_idx) = inv.pairs.iter().position(|p| p.iter().any(|a| a == node)) else {
        panic!("{node} is not in any pair in the inventory");
    };
    let pair = &inv.pairs[pair_idx];
    if info_field(node, &tls, "role:").as_deref() != Some("master") {
        panic!("{node} is not the live master of pair {pair_idx}; nothing to fail over");
    }
    let new_master = handover_target(pair, node, &tls).unwrap_or_else(|| {
        panic!("pair {pair_idx} has no reachable replica to promote; add one first")
    });
    eprintln!("== failover: pair {pair_idx}, {node} -> {new_master}");
    let promoted = controlled_failover(inv, &tls, pair, node, &new_master);
    eprintln!("  {node} demoted + drained; {new_master} promoted at (0,{promoted})");
    // The ex-master rejoins as a fresh replica of the NEW master — no build
    // change (empty envs), wipe = the demote contract.
    if let Err(e) = roll_node(inv, node, &new_master, &[], &None, Rejoin::Reseed) {
        panic!("ex-master {node} failed to rejoin as a replica: {e}");
    }
    eprintln!("== failover complete: {new_master} is master; {node} rejoined as replica");
    status(inv);
}

/// `flintctl decommission-node <addr> [--force] [--drain-ms N]`: drop ONE
/// member from its pair, leaving the pair running on its remaining node(s).
/// The inverse of `add-replica`. Refuses a live master (fail it over
/// first), the pair's last node (that is a whole shard — out of scope), or
/// a removal that would drop the pair below the master's
/// min-replicas-to-write and freeze writes (unless --force). Drains traffic
/// gracefully first: a time-bounded `drain_ms` wait (default 5000) during
/// which the node stays up and serving while proxies route off it, then it
/// is stopped.
fn decommission_node(
    inv: &Inventory,
    inventory_path: &str,
    addr: &str,
    force: bool,
    drain_ms: u64,
) {
    let tls = tls_client(inv);
    let Some(pair_idx) = inv.pairs.iter().position(|p| p.iter().any(|a| a == addr)) else {
        panic!("{addr} is not in any pair in the inventory");
    };
    let members = inv.pairs[pair_idx].clone();
    if members.len() <= 1 {
        panic!(
            "{addr} is the last node in pair {pair_idx} — that is the whole shard, \
             not a single-node decommission (out of scope)"
        );
    }
    if info_field(addr, &tls, "role:").as_deref() == Some("master") {
        panic!(
            "{addr} is the live MASTER of pair {pair_idx}; run \
             `flintctl -f <inv> failover {addr}` first, then decommission it"
        );
    }
    // min-replicas guard: what live replica count remains, vs what the
    // master needs to accept writes?
    let master =
        &master_of(&members, &tls, &format!("pair {pair_idx}")).unwrap_or_else(|why| die(&why));
    let min_repl: u32 = info_field(master, &tls, "min_replicas_to_write:")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let live_replicas: u32 = info_field(master, &tls, "live_replicas:")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let addr_live = info_field(addr, &tls, "role:").as_deref() == Some("replica");
    let after = if addr_live {
        live_replicas.saturating_sub(1)
    } else {
        live_replicas
    };
    if min_repl > 0 && after < min_repl && !force {
        panic!(
            "removing {addr} would leave pair {pair_idx} with {after} live replica(s), \
             below min-replicas-to-write={min_repl}: the master would FREEZE writes. \
             Add a replacement first, or pass --force to proceed anyway."
        );
    }
    eprintln!("== decommission-node: draining {addr} out of pair {pair_idx}");
    let remaining: Vec<String> = members.iter().filter(|a| *a != addr).cloned().collect();
    // GRACEFUL DRAIN, in order: remove the node from the topology FIRST
    // (proxies stop routing replica-reads to it on the next snapshot), let
    // that converge while the node is STILL UP AND SERVING, and only THEN
    // stop it — so no read, not even one the proxy would otherwise absorb
    // and retry on the master, ever hits a dying node. Writes never touch a
    // replica, so they are unaffected throughout. Bounded; the snapshot
    // push is sub-second, so a few seconds covers several cycles.
    must(
        "CPSETPAIR",
        call(
            &cp_dial(inv, 0),
            &tls,
            &["CPSETPAIR", &pair_idx.to_string(), &remaining.join(",")],
        ),
    );
    eprintln!("  draining {drain_ms}ms for proxies to route off {addr} (still serving)");
    std::thread::sleep(Duration::from_millis(drain_ms));
    kill_pidfile(inv, &runner_for(inv, addr), &node_seat_name(port_of(addr)));
    let raw = std::fs::read_to_string(inventory_path).expect("inventory");
    let updated = raw.replace(
        &format!("pair {}", members.join(",")),
        &format!("pair {}", remaining.join(",")),
    );
    std::fs::write(inventory_path, updated).expect("inventory update");
    // The pair just got smaller. If it is down to one node, that node is no
    // longer waiting on a peer and must stop behaving as though it were.
    reconcile_widowed_grace(inv, &remaining, &tls);
    if inv.controller {
        let t0 = now_ms();
        let mut inv2 = inv.clone();
        inv2.pairs[pair_idx] = remaining;
        kill_pidfile(inv, &controller_runner(inv), "controller");
        start_controller(&inv2);
        wait_supervised(&inv2, inv2.pairs.len(), t0);
        // The backup seat pins the SAME pair list; reroll it with the
        // controller or every later set silently omits the change.
        if inv2.backup_to.is_some() {
            kill_pidfile(inv, &backup_runner(inv), "backup");
            start_backup(&inv2);
        }
    }
    eprintln!(
        "== decommission-node complete: {addr} removed; pair {pair_idx} runs on its remaining node(s)"
    );
    status(inv);
}

/// Canary upgrade: one replica first, soak against the fleet journal, then
/// the remaining replicas, then masters LAST via an epoch-fenced controlled
/// failover (promote the already-upgraded replica, demote the old master,
/// warm-restart it on the new build as a replica). Any unexpected journal
/// transition aborts the roll — already-upgraded nodes stay (roll forward).
/// Does this control plane predate `CPFENCE`?
///
/// Split out of `upgrade` so the decision can be tested without a fleet. The
/// branch it guards rolls the control plane, and reproducing its true case
/// needs a CP binary older than CPFENCE — which no drill on this box can
/// currently produce, so without this the branch is reasoned about and never
/// executed. A branch that cannot run looks exactly like one that works.
///
/// Only the literal "unknown command" reply counts. In particular a
/// TRANSPORT error must not: a CP that is briefly unreachable is the
/// transient case `controlled_failover`'s refusal already handles correctly,
/// and treating it as "old" would restart a healthy control plane because of
/// a network blip.
fn cp_lacks_cpfence(reply: &std::io::Result<Value>) -> bool {
    matches!(reply, Ok(Value::Error(e)) if e.contains("unknown control-plane command"))
}

/// Is this seat ALREADY on the target build?
///
/// BUG-0087. `upgrade` rolled every seat unconditionally — right for a fresh
/// roll, wrong for a PARTIALLY rolled fleet, which is exactly when someone
/// re-runs it. A roll that died half-way is the case an operator meets at
/// 02:00, and re-running to move two straggling seats cost a failover, and a
/// write interruption, on every pair in the fleet.
///
/// Skipping what is already there makes the command IDEMPOTENT, which is the
/// property recovery actually wants: run it again and it does only what is
/// left.
///
/// **A FAILED READ IS NOT A MATCH** (BUG-0083). Unreadable answers `false`,
/// so the seat is rolled. That is the conservative direction here and the
/// direction is worth stating: an unnecessary roll is wasteful, while a
/// skipped seat that was actually behind leaves the fleet SPLIT — the exact
/// state this command exists to leave behind.
///
/// No `--version-tag` is never a match either. There is nothing to compare
/// against, so every seat rolls, which is the behaviour that shipped.
fn already_on(
    addr: &str,
    tls: &Option<Arc<flint_tls::ClientConfig>>,
    target: &Option<String>,
) -> bool {
    let Some(want) = target else { return false };
    matches!(info_field(addr, tls, "build:"), Some(got) if &got == want)
}

/// The record a roll leaves in the FLEET JOURNAL (ADR-0036).
///
/// A roll that stops half-way leaves the fleet running two builds, and until
/// these events existed nothing recorded what the roll was FOR. An agent
/// could see the split and could not tell whether the stragglers had never
/// been offered the new build or had been offered it and refused — opposite
/// responses, identical fleet.
///
/// Written to the journal rather than to a file because the writer is HERE,
/// on the fleet host, and the reader is an agent on an ops box. The control
/// plane is the one thing both already have.
///
/// Best-effort by construction: `flint_journal::emit` swallows its errors, so
/// a journal that cannot be reached slows nothing and aborts no roll.
struct Roll {
    id: String,
    cp: String,
    tls: Option<Arc<flint_tls::ClientConfig>>,
}

impl Roll {
    fn new(inv: &Inventory, target: &str) -> Self {
        Self {
            id: format!("{}-{target}", now_ms()),
            cp: cp_dial(inv, 0),
            tls: tls_client(inv),
        }
    }

    fn say(&self, kind: flint_journal::EventKind, cause: Option<&str>, detail: String) {
        flint_journal::emit(
            &self.cp,
            &self.tls,
            &flint_journal::Event {
                at_ms: now_ms(),
                actor: "flintctl:upgrade".into(),
                kind,
                subject: self.id.clone(),
                epoch: None,
                cause: cause.map(str::to_string),
                detail: Some(detail),
            },
        );
    }

    fn started(&self, planned: &[String]) {
        self.say(
            flint_journal::EventKind::RollStarted,
            None,
            planned.join(","),
        );
    }

    /// BEFORE the seat is touched. A driver that dies in the next
    /// millisecond must leave a record saying it tried, for the same reason
    /// the agent's intent log is write-ahead — and `attempted` is the field
    /// the whole safety decision turns on.
    fn attempting(&self, seat: &str) {
        self.say(
            flint_journal::EventKind::RollSeat,
            Some("attempted"),
            seat.to_string(),
        );
    }

    fn converged(&self, seat: &str) {
        self.say(
            flint_journal::EventKind::RollSeat,
            Some("converged"),
            seat.to_string(),
        );
    }

    fn finished(&self, state: &str) {
        self.say(
            flint_journal::EventKind::RollFinished,
            None,
            state.to_string(),
        );
    }
}

/// Abort a roll: SAY SO in the journal, then exit.
///
/// Every abort path goes through here, and that is a safety property rather
/// than tidiness. A roll that exits without a `RollFinished` is
/// indistinguishable from one whose driver was killed, and the agent may
/// finish the latter. The canary-soak abort is the case that proves it: it
/// leaves the canary on the NEW build and every other seat untouched — which
/// is exactly the shape `roll::can_finish` calls safe — so an abort that said
/// nothing would hand the whole fleet to a build the soak had just rejected.
fn roll_abort(roll: &Roll, code: i32) -> ! {
    roll.finished("aborted");
    std::process::exit(code)
}

/// The oldest release whose control plane can read a JSON state file.
///
/// ADR-0032 splits the format change across two releases so the READER ships a
/// release ahead of the WRITER. v0.1.0-rc.73 carries the tolerant reader; the
/// writer shipped in v0.1.0-rc.74. Every binary older than the floor has only
/// the line parser, and that parser does not FAIL on JSON -- its outer `match`
/// ends in a catch-all, a JSON file matches no arm, and the load succeeds with
/// an EMPTY registry which the next commit writes over the real one.
///
/// WHY THIS IS A CONSTANT AND NOT DERIVED, which is worth stating because the
/// obvious objection is that the same fact now lives in three places (the
/// playground runbook, `roll-fleet.sh`, and here). The check is a claim about
/// what an OLD binary can do, and an old binary cannot be asked: rc.72 has no
/// flag that reports its format support, and nothing we add to the state file
/// changes what it does with one. A backward compatibility floor has to be
/// asserted from outside the binaries it describes. What CAN be done about the
/// three copies is make them agree, and the ops gate asserts exactly that.
const CP_STATE_FLOOR: &str = "v0.1.0-rc.73";

/// Order two `vX.Y.Z[-rc.N]` tags. `None` when either cannot be parsed, which
/// callers must treat as "cannot tell" rather than as either answer.
///
/// NEVER a string comparison: "v0.1.0-rc.9" sorts ABOVE "v0.1.0-rc.73"
/// lexically, and single-digit tags are exactly what an emergency rollback
/// reaches for. A release with no `-rc.` suffix outranks every rc of the same
/// version, which is what an rc SERIES means.
fn version_at_or_above(v: &str, floor: &str) -> Option<bool> {
    fn parse(s: &str) -> Option<(u64, u64, u64, u64)> {
        let s = s.strip_prefix('v')?;
        let (core, rc) = match s.split_once("-rc.") {
            Some((c, r)) => (c, r.parse::<u64>().ok()?),
            // No rc suffix is the final release, which is above every rc of
            // the same version.
            None => (s, u64::MAX),
        };
        let mut it = core.split('.');
        let a = it.next()?.parse::<u64>().ok()?;
        let b = it.next()?.parse::<u64>().ok()?;
        let c = it.next()?.parse::<u64>().ok()?;
        if it.next().is_some() {
            return None;
        }
        Some((a, b, c, rc))
    }
    Some(parse(v)? >= parse(floor)?)
}

/// Does this path hold a serde-JSON registry rather than the old line format?
///
/// One byte is enough and is what the ops-side guard reads: `encode()` writes
/// `serde_json::to_string_pretty`, which always opens with `{`. `None` means
/// there is no file, which is not the same as "not JSON" -- a control plane
/// that has never committed has nothing to lose, and the caller says so.
fn cp_state_is_json(path: &str) -> Option<bool> {
    let bytes = std::fs::read(path).ok()?;
    Some(bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{'))
}

/// What to do about the control plane's state file, given the two facts the
/// caller can gather. Separated from the doing so the MATRIX is testable: the
/// action ends in `process::exit`, and a decision nobody can exercise is how a
/// guard ends up refusing the wrong half.
#[derive(Debug, PartialEq, Eq)]
enum CpStateDecision {
    /// Nothing to protect: not single-node, no state file, or still the line
    /// format. The common case, and it must stay free.
    Proceed,
    /// The file is JSON and the staged binary cannot be shown to read it.
    Refuse(String),
}

/// `is_json` is `None` when there is no file at all -- which is NOT the same
/// as "not JSON": a control plane that has never committed has nothing to
/// lose. `staged` is what the staged binary says its build is, `None` when it
/// would not say.
fn cp_state_decide(
    is_json: Option<bool>,
    staged: Option<&str>,
    formats: Option<&str>,
) -> CpStateDecision {
    if is_json != Some(true) {
        return CpStateDecision::Proceed;
    }
    // ASK BEFORE GUESSING. A binary that answers `--state-formats` has told us
    // what it can read, which settles the question for every build that has
    // the flag -- including locally built ones, whose version is the crate's
    // `0.0.1` and orders against nothing. The version comparison below is the
    // fallback for binaries that predate the flag, and those are exactly the
    // ones whose release tags DO parse.
    if let Some(f) = formats {
        if f.split_whitespace().any(|w| w == "json") {
            return CpStateDecision::Proceed;
        }
        return CpStateDecision::Refuse(
            "a build that reports it cannot read the json state format".to_string(),
        );
    }
    match staged {
        Some(v) => match version_at_or_above(v, CP_STATE_FLOOR) {
            Some(true) => CpStateDecision::Proceed,
            Some(false) => CpStateDecision::Refuse(format!("{v}, which is below {CP_STATE_FLOOR}")),
            // Cannot be ordered against the floor. A guard that cannot tell
            // must not claim either answer -- below the floor the file is
            // destroyed silently, so the unproven case refuses.
            None => CpStateDecision::Refuse(format!(
                "{v}, which this cannot order against {CP_STATE_FLOOR}"
            )),
        },
        None => CpStateDecision::Refuse(
            "unreadable (the staged control plane did not report a build version)".to_string(),
        ),
    }
}

/// REFUSE TO PUT A PRE-FLOOR CONTROL PLANE IN FRONT OF A JSON STATE FILE
/// (BUG-0167).
///
/// `roll-fleet.sh` has guarded this since OPS-0265, and that covers the
/// playground because that is how it is rolled. It does NOT cover this path --
/// which is the one every release's notes hand operators, verbatim: unpack
/// into the inventory's bins dir, then
/// `flintctl -f <inventory> upgrade --manifest manifest.json --version-tag <tag>`
/// -- nor `ctl.sh upgrade` on the box, which comes through here too.
///
/// (The command is backticked because rustdoc reads a bare `<inventory>` as an
/// HTML tag and `-D warnings` makes that an error. It cost this change a gate.)
///
/// THE COST SITS ON THE DANGEROUS PATH ONLY. A fleet whose state file is still
/// the line format reads one byte and returns; there is nothing to protect
/// yet. The check engages only once a writer-carrying build has committed.
///
/// SINGLE-NODE ONLY, AND THAT NEGATIVE IS LOAD-BEARING. `raft.rs` never
/// references `state::State` or `load_or_new` and its store has persisted
/// serde JSON since it was written, so an HA control plane was never at risk.
/// Refusing one would block a recovery that was always safe.
///
/// IT ASKS THE STAGED BINARY, not `--version-tag`. The tag is a label the
/// operator typed; the binary is what will run. That is the same reasoning the
/// build-stamp assertion below already applies -- while flintctl was the only
/// source of the stamp, asserting the value it had just injected proved
/// nothing about which binary was staged.
fn assert_cp_can_read_its_state(inv: &Inventory) {
    if inv.cp.len() != 1 {
        return;
    }
    let path = cp_state_single(&inv.statedir);
    let is_json = cp_state_is_json(&path);
    // Only pay for the execs once the file is one we would refuse over.
    let bin = format!("{}/flint-controlplane", inv.bins);
    let ask = |flag: &str| -> Option<String> {
        std::process::Command::new(&bin)
            .arg(flag)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let (formats, staged) = if is_json == Some(true) {
        // A binary that predates the flag exits non-zero or prints nothing,
        // and `ask` turns both into None -- which is the fallback, not an
        // answer. An older binary that ignores unknown flags and starts
        // serving cannot happen here: it would not exit, and `output()`
        // waits, which is why the flag is handled before any listener binds.
        (ask("--state-formats"), ask("--build-version"))
    } else {
        (None, None)
    };

    let what = match cp_state_decide(is_json, staged.as_deref(), formats.as_deref()) {
        CpStateDecision::Proceed => return,
        CpStateDecision::Refuse(what) => what,
    };

    if std::env::var("FLINT_ROLL_ALLOW_CP_FORMAT").as_deref() == Ok("1") {
        eprintln!("== WARNING: rolling anyway (FLINT_ROLL_ALLOW_CP_FORMAT=1)");
        eprintln!("   {path} is JSON and the staged control plane is {what}.");
        eprintln!("   If it cannot read that file it will load an EMPTY registry and");
        eprintln!("   overwrite it on the next commit. Convert the file back to the");
        eprintln!("   line format BEFORE that binary starts.");
        return;
    }
    eprintln!("== UPGRADE REFUSED: the staged control plane may not be able to read");
    eprintln!("   {path}, which is already JSON.");
    eprintln!("   staged binary: {what}");
    eprintln!("   A control plane older than {CP_STATE_FLOOR} does not reject that file --");
    eprintln!("   it loads an EMPTY registry, comes up looking healthy, and the next");
    eprintln!("   commit writes that over the real one (ADR-0032, BUG-0167).");
    eprintln!("   Roll a build at or after {CP_STATE_FLOOR}, or convert the state file back");
    eprintln!("   to the line format by hand first -- there is no tool for that -- then:");
    eprintln!("   FLINT_ROLL_ALLOW_CP_FORMAT=1 flintctl ... upgrade ...");
    std::process::exit(2);
}

fn upgrade(inv: &Inventory, version_tag: Option<String>, soak_ms: u64, nodes_only: bool) {
    // FIRST, before a seat is touched and before the roll record exists: a
    // refusal here must leave the fleet and the journal exactly as they were.
    assert_cp_can_read_its_state(inv);
    // Also before a seat is touched: a co-processor line on a fleet with no
    // co-processor leaf would start a seat that cannot run (BUG-0217).
    ensure_coproc_leaf(inv, true);
    let tls = tls_client(inv);
    // Kept for binaries built before the tag was compiled in: release builds
    // now bake FLINT_RELEASE_TAG, which OUTRANKS this variable, so on a
    // current bundle the injection is inert and `expect` below compares
    // against what the binary itself says. That matters — while flintctl was
    // the only source of the stamp, setting the variable and then asserting
    // the value it had just set proved nothing about which binary had
    // actually been staged. Rolling ONTO an older build still needs it, so
    // it stays until the fleet's floor is past the change.
    let envs: Vec<(String, String)> = version_tag
        .iter()
        .map(|t| ("FLINT_BUILD_VERSION".to_string(), t.clone()))
        .collect();
    let expect = version_tag.clone();

    // ADR-0036. The record starts before anything is touched, so a driver
    // killed one second in still leaves a fleet that can say what it was for.
    // No version tag means no target to record; the roll is a binary swap to
    // whatever is staged, and inventing a target here would be a guess the
    // agent would then act on.
    let roll = version_tag.as_deref().map(|t| Roll::new(inv, t));
    if let Some(r) = &roll {
        let planned: Vec<String> = inv.pairs.iter().flatten().cloned().collect();
        r.started(&planned);
    }

    // PRECONDITION: the CP must already speak the verbs the MASTER phase
    // needs, because the phase that rolls the CP runs after it.
    //
    // `upgrade` goes canary -> replicas -> masters -> roll_edge, and
    // roll_edge is what rolls the control plane. The master phase calls
    // controlled_failover, which commits a CPFENCE record before promoting.
    // So on any fleet whose CP predates CPFENCE, the master phase depends on
    // a command that only exists after a phase that has not run yet -- and
    // the roll stops halfway with the pair DEMOTED AND DRAINED:
    //
    //     CPFENCE 172.31.64.94:7001 did not commit -- refusing to promote
    //     without a fencing record: ERR unknown control-plane command
    //
    // Observed on the playground's rc.51 -> rc.52 roll. The refusal is
    // correct and stays; the defect is that the dependency is discovered
    // after the fleet has been mutated instead of before it is touched.
    //
    // Checked with a BARE `CPFENCE`, which is side-effect free by
    // construction: the handler's arity check returns `ERR CPFENCE <addr>`
    // and returns before it proposes anything (controlplane/src/ha.rs). A CP
    // that does not know the verb answers `unknown control-plane command`
    // instead, and the two are trivially distinguishable. Probing with a real
    // address would commit a fencing record as a side effect of asking a
    // question, which is not a check, it is a mutation with an opinion.
    if !nodes_only {
        let probe = call_cp(inv, &tls, &["CPFENCE"]);
        if cp_lacks_cpfence(&probe) {
            // ROLL THE CP FIRST rather than refusing. There is no CP-only verb
            // to send an operator to — `--nodes-only` does the exact opposite,
            // leaving the CP on the old binary — so a refusal would name a
            // remedy the tool does not offer. The manual workaround is a hand
            // stop-and-respawn with the seat's own argv, which is exactly what
            // the primitives below do.
            //
            // Additive on purpose: roll_edge still rolls the CP at the end, so
            // a crossing upgrade restarts it twice. That is one extra restart
            // of a seat this command already restarts, and a Raft group keeps
            // serving while a minority is down — cheaper than reordering a
            // sequence whose current order is reasoned about in roll_edge's
            // own header.
            eprintln!(
                "== control plane FIRST: this CP does not know CPFENCE, which the \
                 master phase requires"
            );
            for i in 0..inv.cp.len() {
                let seat = cp_dial(inv, i);
                let name = cp_seat_name(inv, i);
                if let Err(e) = stop_seat(
                    inv,
                    &cp_runner(inv, i),
                    &name,
                    "flint-controlplane",
                    &cp_seat_state(inv, i),
                    Some(port_of(&seat)),
                ) {
                    eprintln!("== UPGRADE ABORTED rolling {name} (pairs untouched): {e}");
                    if let Some(r) = &roll {
                        roll_abort(r, 3)
                    } else {
                        std::process::exit(3)
                    };
                }
                spawn_env(
                    inv,
                    &cp_runner(inv, i),
                    &name,
                    "flint-controlplane",
                    &cp_seat_args(inv, i),
                    &envs,
                );
                if !wait_pong(&seat, &tls, Duration::from_secs(15)) {
                    eprintln!("== UPGRADE ABORTED: {name} did not answer after the binary swap");
                    if let Some(r) = &roll {
                        roll_abort(r, 3)
                    } else {
                        std::process::exit(3)
                    };
                }
                eprintln!("  {name} rolled");
            }
            // THE CHECK THAT KEEPS THIS HONEST. If the STAGED binary is also
            // too old, continuing walks straight into the half-roll this
            // exists to prevent — pair demoted and drained, which is the state
            // the playground was actually left in.
            let after = call_cp(inv, &tls, &["CPFENCE"]);
            if matches!(&after, Ok(Value::Error(e)) if e.contains("unknown control-plane command"))
            {
                eprintln!(
                    "== UPGRADE ABORTED: the control plane still does not know CPFENCE \
                     after rolling it onto the staged binary."
                );
                eprintln!(
                    "   The staged bundle predates CPFENCE, so the master phase can never \
                     succeed. Stage a newer release. The pairs have not been touched."
                );
                if let Some(r) = &roll {
                    roll_abort(r, 4)
                } else {
                    std::process::exit(4)
                };
            }
            eprintln!("  control plane speaks CPFENCE; continuing with the pairs");
        }
    }

    // Observe roles now: replicas roll first, masters last.
    let mut masters: Vec<String> = Vec::new();
    let mut replicas: Vec<(String, String)> = Vec::new(); // (replica, its master)
    for pair in &inv.pairs {
        let m = pair
            .iter()
            .find(|a| info_field(a, &tls, "role:").as_deref() == Some("master"))
            .unwrap_or_else(|| panic!("pair without a reachable master; heal before upgrading"))
            .clone();
        for a in pair {
            if *a != m {
                replicas.push((a.clone(), m.clone()));
            }
        }
        masters.push(m);
    }
    let (canary, canary_master) = replicas
        .first()
        .cloned()
        .expect("need at least one replica");

    eprintln!(
        "== upgrade: canary {canary} first, soak {soak_ms}ms, then {} more replica(s), masters last",
        replicas.len() - 1
    );
    let t0 = now_ms();
    // THE SOAK STAYS EVEN WHEN THE ROLL IS SKIPPED. The canary's job is two
    // things: prove the build starts, and then watch the fleet for a window.
    // A canary already holding the target has proved the first — the build IS
    // running there — and has proved nothing about the second, so the soak is
    // not the part to skip. Recording `attempting`/`converged` for a seat
    // this roll never touched would be a lie the agent then reads.
    if already_on(&canary, &tls, &expect) {
        eprintln!("  canary {canary} already on the target build — not re-rolled (BUG-0087)");
    } else {
        if let Some(r) = &roll {
            r.attempting(&canary);
        }
        if let Err(e) = roll_node(
            inv,
            &canary,
            &canary_master,
            &envs,
            &expect,
            Rejoin::WarmIfReplica,
        ) {
            panic!("CANARY FAILED (fleet untouched beyond the canary): {e}");
        }
        if let Some(r) = &roll {
            r.converged(&canary);
        }
        eprintln!("  canary {canary} on new build, reconverged");
    }
    eprintln!("  soaking {soak_ms}ms");
    std::thread::sleep(Duration::from_millis(soak_ms));
    match roll_gate(inv, t0, REPLICA_PHASE_DISALLOWED, None) {
        Ok(s) => say_gates(&s),
        Err(e) => {
            eprintln!("== UPGRADE ABORTED at canary soak: {e}");
            eprintln!("   canary stays on the new build (roll forward after diagnosis)");
            if let Some(r) = &roll {
                roll_abort(r, 3)
            } else {
                std::process::exit(3)
            };
        }
    }

    for (r, m) in replicas.iter().skip(1) {
        if already_on(r, &tls, &expect) {
            eprintln!("  replica {r} already on the target build — skipped");
            continue;
        }
        let t = now_ms();
        // Re-resolve the pair's CURRENT master: roles may have moved since
        // upgrade start (that is exactly what the gate aborts on — but a
        // roll step must never sync against a captured-stale master).
        let pair = inv
            .pairs
            .iter()
            .find(|p| p.iter().any(|a| a == r))
            .expect("replica belongs to a pair");
        let m_now = pair
            .iter()
            .find(|a| info_field(a, &tls, "role:").as_deref() == Some("master"))
            .cloned()
            .unwrap_or_else(|| m.clone());
        if let Some(rl) = &roll {
            rl.attempting(r);
        }
        if let Err(e) = roll_node(inv, r, &m_now, &envs, &expect, Rejoin::WarmIfReplica) {
            // Same outcome as a failed journal check below — the roll
            // stopped part-way — so it reports the same way. Panicking here
            // gave the one MORE likely failure the worse exit code.
            eprintln!("== UPGRADE ABORTED at {r}: {e}");
            if let Some(r) = &roll {
                roll_abort(r, 3)
            } else {
                std::process::exit(3)
            };
        }
        match roll_gate(inv, t, REPLICA_PHASE_DISALLOWED, None) {
            Ok(s) => say_gates(&s),
            Err(e) => {
                eprintln!("== UPGRADE ABORTED after {r}: {e}");
                if let Some(r) = &roll {
                    roll_abort(r, 3)
                } else {
                    std::process::exit(3)
                };
            }
        }
        if let Some(rl) = &roll {
            rl.converged(r);
        }
        eprintln!("  replica {r} rolled");
    }

    eprintln!("== masters last (fenced controlled failover per pair)");
    for (i, pair) in inv.pairs.iter().enumerate() {
        // THE EXPENSIVE SKIP, and the reason BUG-0087 is worth fixing rather
        // than noting. A master cannot be warm-restarted onto a new build —
        // its replica has to be promoted first — so every pair in this loop
        // costs a fenced failover and a real write interruption. A pair whose
        // master already holds the target needs none of it, and re-running
        // the command used to buy one per pair regardless.
        //
        // The saving is per-pair rather than global for the same reason: a
        // pair whose master IS behind still pays, and a roll that died before
        // this phase legitimately fails over everything.
        let old_master = &masters[i];
        if already_on(old_master, &tls, &expect) {
            eprintln!("  pair {i}: master {old_master} already on the target — no failover");
            continue;
        }
        let t = now_ms();
        let Some(new_master) = handover_target(pair, old_master, &tls) else {
            eprintln!(
                "== UPGRADE ABORTED at pair {i}: no replica answers, so {old_master} has nobody \
                 to hand over to. It is still the master."
            );
            if let Some(r) = &roll {
                roll_abort(r, 3)
            } else {
                std::process::exit(3)
            };
        };
        // The loss-critical demote->drain->promote core (shared with the
        // `failover` verb).
        let promoted = controlled_failover(inv, &tls, pair, old_master, &new_master);
        eprintln!(
            "  pair {i}: {old_master} demoted + drained; {new_master} promoted at (0,{promoted})"
        );
        if let Some(rl) = &roll {
            rl.attempting(old_master);
        }
        if let Err(e) = roll_node(inv, old_master, &new_master, &envs, &expect, Rejoin::Reseed) {
            eprintln!("== UPGRADE ABORTED after pair {i} failover, respawning {old_master}: {e}");
            if let Some(r) = &roll {
                roll_abort(r, 3)
            } else {
                std::process::exit(3)
            };
        }
        // CONVERGED is recorded after the phase check below, not after
        // `roll_node` returns: a seat that came back and then tripped the
        // journal gate has not converged, and recording it as though it had
        // would tell the agent a seat is done that the roll itself refused.
        // `attempted` is already on the record either way, which is what the
        // safety decision reads.
        // `g{i}` is the controller's label for this pair, and the index is
        // the same one: controller_args builds --pairs from inv.pairs in
        // order, and the controller splits that spec and enumerates it into
        // `g{i}`. This loop enumerates inv.pairs too. If that ever stops
        // being true the exemption starts excusing another pair's failover,
        // which is the one outcome this gate must never produce.
        let expected = ExpectedTransition {
            kind: "Detected",
            subject: format!("g{i}"),
        };
        match roll_gate(inv, t, MASTER_PHASE_DISALLOWED, Some(&expected)) {
            Ok(s) => say_gates(&s),
            Err(e) => {
                eprintln!("== UPGRADE ABORTED after pair {i} master roll: {e}");
                if let Some(r) = &roll {
                    roll_abort(r, 3)
                } else {
                    std::process::exit(3)
                };
            }
        }
        if let Some(rl) = &roll {
            rl.converged(old_master);
        }
        eprintln!("  pair {i}: old master rolled, tailing the new one warm");
    }
    if nodes_only {
        // TERMINAL, and it must be. `--nodes-only` leaves the edge on the old
        // binary DELIBERATELY, which is a fleet running two builds — the exact
        // shape the half-rolled detector fires on. Returning without a
        // terminal state would leave the record reading `in-flight` forever
        // over a split the operator chose, and ADR-0036's whole decision turns
        // on `in-flight` meaning a roll that stopped before it meant to.
        if let Some(r) = &roll {
            r.finished("completed: nodes only, edge left on the old build by request");
        }
        eprintln!(
            "== upgrade complete (DATA PLANE ONLY, --nodes-only): the proxy, control plane, \
             controller and agent are STILL RUNNING THE OLD BINARY"
        );
        status(inv);
        return;
    }
    roll_edge(inv, &envs, &expect);
    if let Some(r) = &roll {
        r.finished("completed");
    }
    eprintln!("== upgrade complete (whole fleet)");
    status(inv);
}

/// Roll everything that is not a pair node: controller, agent, control
/// plane, co-processors, proxies.
///
/// These have no role to hand over, so each is a stop-and-respawn rather than
/// a failover. Order is chosen so the client-facing hop moves last, over a
/// fleet that is already new: controller and agent first (nothing depends on
/// them for serving), then the control plane (proxies hold a routing cache
/// and reconnect their watch), then the proxies.
///
/// This phase is the difference between an upgrade and a deploy. Without it
/// `upgrade` rolls the two pair nodes and reports success — which is exactly
/// what would have happened shipping rc.12, whose entire point was two fixes
/// in the PROXY. A release that cannot deliver a proxy fix is not a release.
fn roll_edge(inv: &Inventory, envs: &[(String, String)], expect_build: &Option<String>) {
    let d = &inv.statedir;
    let tls = tls_client(inv);
    let die_on = |seat: &str, e: String| -> ! {
        eprintln!("== UPGRADE ABORTED rolling {seat}: {e}");
        eprintln!("   the data plane is already on the new build (roll forward)");
        std::process::exit(3);
    };
    // ADR-0014 D1. Pair nodes have been build-asserted since #105; these
    // three seats could not be, because they carried no stamp — so this
    // function's own abort message ("the data plane is already on the new
    // build") named the one tier it could see. A half-completed edge roll
    // was indistinguishable from a finished one.
    //
    // Skipped without --version-tag, exactly like the node assertion: there
    // is nothing to compare against, and inventing an expectation would
    // make a source build unrollable.
    // BUG-0083: three outcomes, not two. A read that FAILED is now its own
    // case and says which failure it was, instead of arriving as the same
    // `None` a proxy sends when it genuinely names no build. The abort still
    // happens -- a roll that cannot be verified must not report success --
    // but it can now be diagnosed from the log it leaves, which is exactly
    // what the failing gate run could not do.
    let assert_build = |seat: &str, got: Result<Option<String>, String>| {
        let Some(want) = expect_build else { return };
        let got = match got {
            Ok(got) => got,
            Err(e) => die_on(
                seat,
                format!(
                    "could not be asked for its build: {e}. This is a FAILED READ, \
                     not a proxy reporting no build -- retry the roll, and if it \
                     persists the cause is now named (BUG-0083)"
                ),
            ),
        };
        match got {
            Some(got) if &got == want => eprintln!("  {seat} reports {got}"),
            Some(got) => die_on(
                seat,
                format!(
                    "reports build {got:?}, expected {want:?} — the binary it restarted from is not the one that was staged"
                ),
            ),
            None => die_on(
                seat,
                "came up but would not report a build. Either it predates ADR-0014 D1 \
                 (roll it once more, from a binary that stamps) or it is not answering \
                 the info command at all — both mean this roll cannot be verified"
                    .into(),
            ),
        }
    };

    if inv.controller {
        eprintln!("== controller");
        if let Err(e) = stop_seat(
            inv,
            &controller_runner(inv),
            "controller",
            "flint-controller",
            &format!("{d}/snaps"),
            None,
        ) {
            die_on("controller", e);
        }
        spawn_env(
            inv,
            &controller_runner(inv),
            "controller",
            "flint-controller",
            &controller_args(inv),
            envs,
        );
    }

    if let Some(args) = agent_args(inv) {
        eprintln!("== agent");
        if let Err(e) = stop_seat(
            inv,
            &agent_runner(inv),
            "agent",
            "flint-agent",
            &format!("{d}/shadow.jsonl"),
            inv.agent.as_deref().map(port_of),
        ) {
            die_on("agent", e);
        }
        spawn_env(inv, &agent_runner(inv), "agent", "flint-agent", &args, envs);
    }

    eprintln!("== control plane");
    // EVERY seat, one at a time, under the name bootstrap gave it.
    //
    // This rolled only inv.cp[0] and always called it "cp". On a Raft group
    // that is the wrong name (bootstrap writes cp-n1/n2/n3), so the stop
    // aimed at a pidfile nobody wrote, decided the seat was already gone,
    // and then timed out waiting for a port its still-living process held.
    // Even had it worked, two of three seats would have kept the old binary
    // and the build gate would not have noticed, because it only ever asked
    // cp[0] — a mixed-build control plane reported as a finished roll.
    //
    // Sequential is the point: a Raft group keeps serving while a minority
    // is down, so one seat at a time is what makes this a rolling upgrade
    // instead of a control-plane outage. Each seat must answer AND report
    // the new build before the next one is touched.
    for i in 0..inv.cp.len() {
        let seat = cp_dial(inv, i);
        let name = cp_seat_name(inv, i);
        if let Err(e) = stop_seat(
            inv,
            &cp_runner(inv, i),
            &name,
            "flint-controlplane",
            &cp_seat_state(inv, i),
            Some(port_of(&seat)),
        ) {
            die_on(&name, e);
        }
        spawn_env(
            inv,
            &cp_runner(inv, i),
            &name,
            "flint-controlplane",
            &cp_seat_args(inv, i),
            envs,
        );
        if !wait_pong(&seat, &tls, Duration::from_secs(15)) {
            die_on(&name, "did not answer after the binary swap".into());
        }
        assert_build(&name, cpinfo_field(&seat, &tls, "build:"));
    }

    if inv.backup_to.is_some() {
        eprintln!("== backup seat");
        if let Err(e) = stop_seat(
            inv,
            &backup_runner(inv),
            "backup",
            "flint-backup",
            &format!("{d}/backup-snaps"),
            None,
        ) {
            die_on("backup", e);
        }
        if let Some(args) = backup_args(inv) {
            spawn_env(
                inv,
                &backup_runner(inv),
                "backup",
                "flint-backup",
                &args,
                envs,
            );
        }
    }

    // Co-processors (ops ADR-0050 D4), after the control plane and BEFORE the
    // proxies that route to them, the order `start` uses. This loop did not
    // exist: an upgrade rolled every other seat and left each co-processor on
    // whatever binary first started it, and a `coproc` line added to the
    // inventory waited for a `start` nobody runs on a live fleet. A seat that
    // is not running is started here, so the next roll brings it up, and the
    // proxies rolled below are given the family that routes to it.
    //
    // Its index is derived (ADR-0017 D3): the new process rebuilds each
    // namespace from its durable rows on first touch, answering -LOADING
    // meanwhile, so the swap costs vector reads a rebuild and loses nothing.
    for i in 0..inv.coprocs.len() {
        let bin =
            coproc_bin(coproc_family(inv, i)).expect("inventory parse rejected unknown families");
        let seat = coproc_seat_name(inv, i);
        let addr = inv.coprocs[i].1.clone();
        eprintln!("== co-processor {seat}");
        if let Err(e) = stop_seat(
            inv,
            &coproc_runner(inv, i),
            &seat,
            bin,
            &coproc_vec_dir(inv, i),
            Some(port_of(&addr)),
        ) {
            die_on(&seat, e);
        }
        spawn_env(
            inv,
            &coproc_runner(inv, i),
            &seat,
            bin,
            &coproc_args(inv, i),
            envs,
        );
        // Its FLINTINFO is the build it reports, so one question proves both
        // that it serves and what it is.
        let ask = || match call(&addr, &tls, &["FLINTINFO"]) {
            Ok(Value::Bulk(Some(raw))) => Ok(String::from_utf8_lossy(&raw)
                .split(['\r', '\n'])
                .find_map(|l| l.strip_prefix("build:"))
                .map(|b| b.trim().to_string())),
            Ok(other) => Err(format!("FLINTINFO answered {other:?}")),
            Err(e) => Err(e.to_string()),
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut got = ask();
        while got.is_err() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(150));
            got = ask();
        }
        if let Err(e) = &got {
            die_on(&seat, format!("did not answer after the binary swap: {e}"));
        }
        assert_build(&seat, got);
        eprintln!("  {seat} rolled and serving");
    }

    // BUG-0205: the control plane's family table is what every proxy routes
    // by. Its CPSNAPSHOT replaces a proxy's `--families` the moment one lands,
    // and families reached the CP only at bootstrap. So a co-processor the
    // inventory gained was started above and given to the proxies below, and
    // `VEC.*` still answered "unknown command". Make the CP say what the
    // inventory says, before the proxies roll: register what is declared,
    // clear what no longer is.
    match sync_families(inv, &tls) {
        Ok(summary) => eprintln!("== co-processor families on the control plane: {summary}"),
        Err(e) => die_on("the control plane's family table", e),
    }

    eprintln!("== proxies last (clients see one blip, over an already-new fleet)");
    for i in 0..inv.proxies.len() {
        let seat = proxy_seat_name(inv, i);
        // Identity is the ADVERTISE address: it is what this proxy was
        // started with and is unique per proxy, so the match cannot stray
        // onto a sibling. Same definition as proxy_args uses, or the match
        // would look for an argv that was never written.
        let ident = proxy_dial(inv, i);
        if let Err(e) = stop_seat(
            inv,
            &proxy_runner(inv, i),
            &seat,
            "flint-proxy",
            &ident,
            Some(proxy_port(inv, i)),
        ) {
            die_on(&seat, e);
        }
        spawn_env(
            inv,
            &proxy_runner(inv, i),
            &seat,
            "flint-proxy",
            &proxy_args(inv, i),
            envs,
        );
        // A CP-fed proxy is up once it has its first control-plane
        // snapshot: before that it answers LOADING (BUG-0211), and the
        // build read below would have nothing to authenticate against.
        let deadline = Instant::now() + Duration::from_secs(15);
        while !proxy_up(inv, i) {
            if Instant::now() > deadline {
                die_on(
                    &seat,
                    format!(
                        "did not serve after the binary swap (it answers: {})",
                        proxy_probe_error(inv, i)
                    ),
                );
            }
            std::thread::sleep(Duration::from_millis(150));
        }
        assert_build(&seat, proxystats_field(inv, i, "build:"));
        eprintln!("  {seat} rolled and serving");
    }

    // The controller last, because it is the only seat whose build arrives
    // by REGISTRATION rather than by asking. It re-registers on startup, so
    // a rolled controller has already reported by the time the proxies are
    // done — but give it a bounded wait rather than assuming that ordering
    // holds on a slower machine.
    //
    // This is the seat the recorded failure happened to: "a controller from
    // a previous start survived two upgrade cycles". Two cycles, because
    // nothing could be asked what build it was. If the CP now reports a
    // controller on the OLD build, that orphan is still running.
    if inv.controller && expect_build.is_some() {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            // Every CP, not just the first. The controller registry is
            // node-local in both control planes — a controller names ONE
            // --commit-cp — so on a 3-seat Raft fleet asking cp[0] alone
            // reports nothing whenever the controller happens to be pointed
            // at cp[1], and this gate would time out on a healthy fleet.
            // `status --json` already unions across seats; this now matches.
            let rows: Vec<String> = inv
                .cp
                .iter()
                .filter_map(|c| cpinfo_controllers(c, &tls))
                .flatten()
                .collect();
            let want = expect_build.as_deref().unwrap_or_default();
            let live: Vec<&String> = rows.iter().filter(|r| r.contains(" live ")).collect();
            let all_new =
                !live.is_empty() && live.iter().all(|r| r.contains(&format!("build={want}")));
            if all_new {
                eprintln!("  controller reports {want} ({} live)", live.len());
                if live.len() > 1 {
                    eprintln!(
                        "  NOTE {} live controllers registered — expected one. \
                         They are epoch-fenced so the fleet is safe, but a duplicate \
                         supervisor is how an orphan survived two rolls unnoticed.",
                        live.len()
                    );
                }
                break;
            }
            if Instant::now() > deadline {
                for r in &rows {
                    eprintln!("   controller {r}");
                }
                die_on(
                    "controller",
                    format!(
                        "no live controller reported build {want} within 45s. Either the \
                         rolled controller cannot reach the CP to register, or an OLD \
                         controller is still running (see rows above)"
                    ),
                );
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}

fn stop(inv: &Inventory) {
    // Each host keeps its OWN pids dir, so "stop the fleet" means asking
    // every machine to stop what it is holding. Reading only the local
    // directory would leave remote seats running while reporting success.
    for r in all_runners(inv) {
        if r.is_remote() {
            let argv = vec![
                format!("{}/flintctl", inv.bins),
                "host-stop-all".into(),
                inv.statedir.clone(),
            ];
            // THE STATUS, NOT JUST THE Err. `output()` returns Err only when
            // the ssh BINARY cannot be spawned; an ssh that never reached the
            // host returns Ok with a non-zero status and no stdout. So this
            // arm's error branch fires for the one failure that never happens
            // in the field, and the common one — unreachable host, missing
            // remote flintctl, sudo refused — printed nothing at all, because
            // there were no stdout lines to loop over.
            //
            // "stop the fleet" reporting success while a remote seat keeps
            // serving is the failure this whole function exists to prevent:
            // its own opening comment says reading only the local directory
            // "would leave remote seats running while reporting success".
            match r.output(&argv) {
                Ok(out) if !out.status.success() => eprintln!(
                    "  [{}] host-stop-all exited {} ({}) — seats there may \
                     STILL BE RUNNING",
                    r.label(),
                    out.status
                        .code()
                        .map_or("by signal".into(), |c| c.to_string()),
                    String::from_utf8_lossy(&out.stderr)
                        .trim()
                        .lines()
                        .next_back()
                        .unwrap_or("no stderr")
                ),
                Ok(out) => {
                    for line in String::from_utf8_lossy(&out.stdout).lines() {
                        eprintln!("  [{}] {line}", r.label());
                    }
                }
                Err(e) => eprintln!("  [{}] could not run stop: {e}", r.label()),
            }
        } else {
            local_stop_all(&inv.statedir);
        }
    }
    let swept = sweep_orphans(inv);
    if swept > 0 {
        eprintln!("  {swept} orphan(s) swept — a start had run over a live fleet");
    }
}

/// What `host-spawn` should do about the login session it may be running in
/// (BUG-0161).
///
/// A seat inherits the cgroup of whatever spawned it. The remote runner reaches
/// a host over ssh and runs `sudo -n flintctl host-spawn`, so the seat lands in
/// `user.slice/user-<uid>.slice/session-<n>.scope`: a login that ends with the
/// ssh command, and one `loginctl terminate-session` (or a host configured with
/// `KillUserProcesses=yes`) away from killing the seat. On 2026-09-17 the ops
/// agent repaired the playground's replica exactly this way and left it in
/// `session-8534.scope`, already `closing`.
///
/// `ctl.sh` solved this on 2026-08-09 for an operator running flintctl by hand,
/// by handing the whole command to systemd. The remote path does not go through
/// `ctl.sh`, so that fix reached the call site that prompted it and not the one
/// the agent uses. It lives here, on the target, because every remote spawn
/// passes through `host-spawn` whoever called it.
#[derive(Debug, PartialEq)]
enum SessionEscape {
    /// Spawn in place: not inside a login session, not a cgroup host at all,
    /// or not inside one any more.
    Spawn,
    /// Re-run this `host-spawn` under a transient systemd unit.
    ReExec,
    /// Inside a login session and unable to leave it. Spawn anyway, and say
    /// where the seat will live and why it could not be moved.
    Warn(String),
}

/// This process's cgroup path, from the text of `/proc/self/cgroup`. cgroup v2
/// has one `0::<path>` line; a v1 or hybrid host lists a line per controller,
/// and systemd's own hierarchy is the `name=systemd` one.
fn own_cgroup(text: &str) -> Option<&str> {
    let mut v1 = None;
    for line in text.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(id), Some(ctl), Some(path)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if id == "0" && ctl.is_empty() {
            return Some(path);
        }
        if ctl == "name=systemd" {
            v1 = Some(path);
        }
    }
    v1
}

/// The EFFECTIVE uid: the second field of `/proc/self/status`'s `Uid:` line
/// (real, effective, saved, filesystem). Under `sudo -n` the real uid is the
/// ssh user's and the effective one is 0, so reading the first field would
/// call every remote spawn unprivileged. Read rather than asked for, because
/// this crate has no libc binding and the question only arises on Linux.
fn effective_uid(status: &str) -> Option<u32> {
    status
        .lines()
        .find_map(|l| l.strip_prefix("Uid:"))
        .and_then(|rest| rest.split_whitespace().nth(1))
        .and_then(|uid| uid.parse().ok())
}

fn on_path(bin: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join(bin).is_file()))
}

/// The decision, with no I/O in it, so every branch can be tested on any
/// machine. `cgroup` is the text of `/proc/self/cgroup`, absent where there is
/// none; `escaped` is true for the run that `host_spawn_under_systemd` started.
fn session_escape(
    cgroup: Option<&str>,
    euid: Option<u32>,
    systemd_booted: bool,
    systemd_run_on_path: bool,
    escaped: bool,
) -> SessionEscape {
    let Some(path) = cgroup.and_then(own_cgroup) else {
        return SessionEscape::Spawn;
    };
    if !path.starts_with("/user.slice") {
        return SessionEscape::Spawn;
    }
    if escaped {
        // Re-run under systemd and STILL in a user slice. Spawning is the lesser
        // harm: re-running again would recurse, each level holding a transient
        // unit open under --wait.
        return SessionEscape::Warn(format!(
            "{path}, even after re-running under systemd; not re-running again"
        ));
    }
    let why = if euid != Some(0) {
        "not root, and only root can hand a unit to the system manager (inventory: `ssh-sudo on`)"
    } else if !systemd_booted {
        "systemd is not running on this host"
    } else if !systemd_run_on_path {
        "no systemd-run on PATH"
    } else {
        return SessionEscape::ReExec;
    };
    SessionEscape::Warn(format!("{path}: {why}"))
}

/// `host-spawn`'s own arguments with `--escaped` inserted after the four
/// positionals, which is where its parser reads flags.
fn escaped_argv(a: &[String]) -> Vec<String> {
    let cut = a.len().min(4);
    let mut argv = a[..cut].to_vec();
    argv.push("--escaped".into());
    argv.extend(a[cut..].iter().cloned());
    argv
}

/// Run this `host-spawn` again under systemd, and exit with its status.
///
/// The flags are `ctl.sh`'s. Every roll of the playground has used them since
/// 2026-08-09, and on the rc.73 roll they put all six seats under
/// `system.slice`. `Type=oneshot` makes the unit complete when flintctl
/// returns. `KillMode=process` makes completing it leave alone the seat it just
/// started; without it, systemd kills the seat, which is the failure that cost
/// a day on 2026-08-06. `--wait --pipe` hands the orchestrator the stdout and
/// exit status it would otherwise have had, and `--quiet` keeps systemd-run's
/// own status lines out of them.
///
/// `--escaped` marks the re-run so it cannot re-run again. It is an argument
/// and not an environment variable because the seat inherits this process's
/// environment. An older flintctl on the target skips it, as its parser
/// already skips any flag it does not know before `--`.
fn host_spawn_under_systemd(name: &str, a: &[String]) -> ! {
    let me = std::env::current_exe().unwrap_or_else(|e| {
        die(&format!(
            "host-spawn: cannot find my own binary to re-run under systemd: {e}"
        ))
    });
    let tag: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "-_.".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    let status = Command::new("systemd-run")
        .arg(format!("--unit=flint-spawn-{tag}-{}", std::process::id()))
        .arg(format!("--description=flintctl host-spawn {name}"))
        .args([
            "--property=Type=oneshot",
            "--property=KillMode=process",
            "--collect",
            "--wait",
            "--pipe",
            "--quiet",
        ])
        .arg(me)
        .arg("host-spawn")
        .args(escaped_argv(a))
        .status()
        .unwrap_or_else(|e| die(&format!("host-spawn: systemd-run did not start: {e}")));
    std::process::exit(status.code().unwrap_or(1))
}

/// The per-host half of the remote runner.
///
/// These run ON the machine they are about, invoked over ssh by an
/// orchestrating flintctl, and they take their parameters on the command line
/// rather than from an inventory — a data host has no reason to hold the
/// fleet's inventory file, and giving it one would create a second copy of the
/// truth to drift.
///
/// They deliberately call the SAME functions the local path calls. That is the
/// whole design: `wait_port_free` is only meaningful executed on the host
/// whose port it is, and a second implementation over ssh would be free to be
/// subtly different — which is precisely how rc.15 shipped a port check that
/// could never pass on Linux.
fn host_command(cmd: &str, a: &[String]) -> ! {
    let need = |i: usize, what: &str| -> String {
        a.get(i)
            .unwrap_or_else(|| die(&format!("{cmd}: missing {what}")))
            .clone()
    };
    match cmd {
        "host-spawn" => {
            let (statedir, bins, name, bin) = (
                need(0, "statedir"),
                need(1, "bins"),
                need(2, "name"),
                need(3, "bin"),
            );
            let mut envs = Vec::new();
            let mut args = Vec::new();
            let mut escaped = false;
            let mut i = 4;
            while i < a.len() {
                match a[i].as_str() {
                    "--escaped" => {
                        escaped = true;
                        i += 1;
                    }
                    "--env" => {
                        if let Some((k, v)) = a.get(i + 1).and_then(|kv| kv.split_once('=')) {
                            envs.push((k.to_string(), v.to_string()));
                        }
                        i += 2;
                    }
                    "--" => {
                        args.extend(a[i + 1..].iter().cloned());
                        break;
                    }
                    _ => i += 1,
                }
            }
            let cgroup = std::fs::read_to_string("/proc/self/cgroup").ok();
            let status = std::fs::read_to_string("/proc/self/status").ok();
            match session_escape(
                cgroup.as_deref(),
                status.as_deref().and_then(effective_uid),
                std::path::Path::new("/run/systemd/system").is_dir(),
                on_path("systemd-run"),
                escaped,
            ) {
                SessionEscape::Spawn => {}
                SessionEscape::ReExec => host_spawn_under_systemd(&name, a),
                SessionEscape::Warn(why) => {
                    eprintln!("  [{name}] WILL DIE WITH ITS LOGIN SESSION: {why} (BUG-0161)")
                }
            }
            for sub in ["logs", "pids", "snaps"] {
                let _ = std::fs::create_dir_all(format!("{statedir}/{sub}"));
            }
            local_spawn_env(&statedir, &bins, &name, &bin, &args, &envs);
            println!("pid recorded in {statedir}/pids/{name}.pid");
            std::process::exit(0)
        }
        "host-stop-seat" => {
            let port = a.get(4).and_then(|p| p.parse::<u16>().ok());
            match local_stop_seat(
                &need(0, "statedir"),
                &need(1, "name"),
                &need(2, "bin"),
                &need(3, "ident"),
                port,
            ) {
                Ok(()) => std::process::exit(0),
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(1)
                }
            }
        }
        "host-kill-pidfile" => {
            local_kill_pidfile(&need(0, "statedir"), &need(1, "name"));
            std::process::exit(0)
        }
        "host-stall-seat" => {
            let ms: u64 = need(3, "ms")
                .parse()
                .unwrap_or_else(|_| die("host-stall-seat: ms"));
            match local_stall_seat(&need(0, "name"), &need(1, "bin"), &need(2, "ident"), ms) {
                Ok(()) => std::process::exit(0),
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(1)
                }
            }
        }
        "host-stop-all" => {
            local_stop_all(&need(0, "statedir"));
            std::process::exit(0)
        }
        "host-mark-reseed" => {
            match local_mark_reseed(&need(0, "statedir"), &need(1, "name"), &need(2, "why")) {
                Ok(()) => std::process::exit(0),
                Err(e) => die(&e),
            }
        }
        "host-wipe-node" => match local_wipe_node(&need(0, "statedir"), &need(1, "name")) {
            Ok(()) => std::process::exit(0),
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1)
            }
        },
        "host-sweep" => {
            println!("{}", local_sweep_orphans(&need(0, "statedir")));
            std::process::exit(0)
        }
        "host-port-free" => {
            let port: u16 = need(0, "port")
                .parse()
                .unwrap_or_else(|_| die("host-port-free: port"));
            let ms: u64 = a.get(1).and_then(|m| m.parse().ok()).unwrap_or(15_000);
            match wait_port_free(port, Duration::from_millis(ms)) {
                Ok(()) => std::process::exit(0),
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(1)
                }
            }
        }
        other => die(&format!("unknown host command {other:?}")),
    }
}

/// This flintctl's own build stamp — same definition every Flint binary uses.
fn build_version() -> String {
    flint_build::version(env!("CARGO_PKG_VERSION"))
}

/// Verbs that CHANGE a fleet. A binary that is not a release build may run
/// these only against an inventory that declares itself disposable.
///
/// The read-only verbs are deliberately absent: diagnosing a cluster with
/// whatever flintctl is to hand is exactly when `status` and `verify` matter,
/// and neither can break anything.
const MUTATING: &[&str] = &[
    "bootstrap",
    "start",
    "stop",
    "reload",
    "upgrade",
    "push-bins",
    "activate-bins",
    "kill-node",
    "stall-node",
    "restart-node",
    "reattach-node",
    "expand",
    "swap-node",
    "add-replica",
    "decommission-node",
    "migrate-slots",
    "failover",
    "retire-proxy",
    "rotate-admin",
    "rotate-certs",
    "proxy-cache",
    "tenant",
    "tenant-reads",
    "tenant-cache",
    "tenant-async",
    "tenant-federate",
    "tenant-quota",
];

/// The guard that makes a fast build channel safe to have at all.
///
/// The release bundle is the artifact contract — manifest sha256, public_sha,
/// format_break, `upgrade --version-tag`, the compiled-in stamp — and all of
/// it exists so that what is running is identifiable. A source-built binary
/// has none of that, which is fine for a cluster that exists for one chaos
/// run and is deleted afterwards, and not fine anywhere else. A convenient
/// path gets reused: without this, the same command that rolls a throwaway
/// fleet rolls the playground, and nothing says otherwise until afterwards.
///
/// Enforced HERE rather than in the script that generates the inventory,
/// because a guard you can step around by invoking the tool directly is a
/// convention, not a guard. Only possible because a binary can now say what
/// it is: before the release tag was compiled in, every build looked alike.
/// A real fleet does not get a plaintext mesh by leaving a line out.
///
/// `docs/security.md` says "the internal mesh is mutually authenticated TLS,
/// everywhere... there is no plaintext internal hop to turn off". That was
/// true of every fleet anyone had deployed and false of the code: `tls` is a
/// plain bool defaulting to false, and `internal_args` returns an EMPTY
/// argument list when it is off, so seats spawn with no CA, no cert and no
/// key. Omitting one line from a hand-written inventory produced exactly the
/// thing the page said could not be turned off (BUG-0111).
///
/// Scoped to `bootstrap` on purpose, for two reasons. It is where the posture
/// is chosen and where the CA is minted, so it is the last moment the choice
/// is still free. And gating every mutating verb would strand a fleet that
/// predates this guard: `stop` is mutating too, and refusing to stop a
/// plaintext cluster helps nobody.
///
/// `disposable on` is exempt because it means the same thing here as it does
/// for `require_release_or_disposable` — a cluster that exists for one run
/// and is deleted after. Every drill in tools/ declares it, so this guard
/// costs them nothing.
/// Split out as a PURE function so the four combinations can be asserted
/// without a fleet, the same reason `cert_manifest` is one. The interesting
/// case is the third: `disposable on` with no TLS must stay ALLOWED, because
/// all 88 drill inventories are exactly that shape and a guard that broke
/// them would be reverted rather than fixed.
fn bootstrap_would_be_plaintext(inv: &Inventory, cmd: &str) -> bool {
    cmd == "bootstrap" && !inv.tls && !inv.disposable
}

fn require_tls_unless_disposable(inv: &Inventory, cmd: &str) {
    if !bootstrap_would_be_plaintext(inv, cmd) {
        return;
    }
    die(concat!(
        "refusing `bootstrap`: the inventory does not declare `tls on`, so ",
        "every internal hop -- replication, migration, cutover, proxy to ",
        "backend, proxy to control plane, and the Raft RPCs between ",
        "control-plane seats -- would run in plaintext, and the mesh would ",
        "authenticate nobody.\n",
        "\n",
        "Add to the inventory:\n",
        "\n",
        "      tls on\n",
        "      client-tls on\n",
        "\n",
        "`tls on` mints an internal CA and gives every component the same ",
        "leaf, so distribution is a file copy rather than a PKI exercise. ",
        "`client-tls on` is the separate question of the tenant-facing edge, ",
        "and is worth turning on at the same time for anything but a ",
        "loopback trial.\n",
        "\n",
        "If this IS a loopback trial or a cluster you will delete, say so ",
        "with `disposable on` and this guard steps aside.",
    ));
}

fn require_release_or_disposable(inv: &Inventory, cmd: &str) {
    if !MUTATING.contains(&cmd) {
        return;
    }
    let v = build_version();
    if flint_build::is_release(&v) || inv.disposable {
        return;
    }
    die(&format!(
        "refusing `{cmd}`: this flintctl reports build {v:?}, which is not a release, \
         and the inventory does not declare `disposable on`.\n\
         \n\
         A source or CI-artifact build carries no manifest, no sha256 and no \
         version anyone can check, so it may only mutate a fleet that exists to \
         be thrown away. Read-only commands (status, verify) are always allowed.\n\
         \n\
         Pick the one that matches what you are doing:\n\
         \n\
         * Trying Flint out, or running a fleet you will delete — add \
         `disposable on` to the inventory.\n\
         \n\
         * Self-hosting for real from source — stamp the build with the version \
         you are deploying:\n\
         \n      FLINT_RELEASE_TAG=v0.1.0 cargo build --release --features flint-server/rocks\n\
         \n  The tag is baked in at compile time, so every binary reports it \
         and `verify` can hold the whole fleet to one build.\n\
         \n\
         * Running a published release bundle — deploy it as-is; it carries the \
         tag, the manifest and the sha256s."
    ));
}

/// Deliberately a map, not a manual: every verb, one line each, and a pointer
/// to where the detail lives. The module header above is the full reference.
const USAGE: &str = "\
flintctl — drive a Flint cluster from one inventory file.

    flintctl -f <inventory> <command> [args...]
    flintctl --version | --help

Lifecycle    bootstrap  start  stop  status [--json]  verify [--probe <t>:<tok>]
Topology     expand  add-replica  swap-node  decommission-node  migrate-slots
Failure      failover <node>  kill-node <node>  stall-node <node> <ms>
             restart-node <node>
Tenants      tenant add|add-on-pair|remove  tenant-quota  tenant-reads  tenant-cache
             tenant-async  tenant-federate
Edge         retire-proxy  proxy-cache
Secrets      rotate-certs  rotate-admin
Releases     push-bins <tarball> [--stage]  activate-bins [--version-tag <tag>]
             upgrade --version-tag <tag>
Config       reload            (edit the inventory; pushes hot knobs, no restart)

A minimal inventory:

    statedir ./state
    bins ./target/release
    tls on
    disposable on          # required for a source build; drop it for a release
    cp 127.0.0.1:7500
    pair 127.0.0.1:7001,127.0.0.1:7002
    proxy 127.0.0.1:7379
    controller on

Guide: docs/self-hosting.md   Failure model: docs/failover.md";

fn main() {
    let argv: Vec<String> = std::env::args().collect();
    // Ask the binary what it is without starting anything. `--version`/`-V` are
    // aliases because that is what an operator types first, and answering it
    // with `panic!("usage: flintctl -f <inventory> ...")` reads as "this tool
    // is broken" on the very first command of an evaluation.
    if argv
        .iter()
        .any(|a| a == "--build-version" || a == "--version" || a == "-V")
    {
        println!("{}", build_version());
        return;
    }
    if argv.iter().any(|a| a == "--help" || a == "-h") || argv.len() == 1 {
        println!("{USAGE}");
        return;
    }
    // Host-side commands come with no inventory: dispatch before requiring -f.
    if let Some(cmd) = argv.get(1).filter(|c| c.starts_with("host-")) {
        host_command(&cmd.clone(), &argv[2..]);
    }
    let inv_path = argv
        .iter()
        .position(|a| a == "-f")
        .and_then(|i| argv.get(i + 1))
        .unwrap_or_else(|| {
            die("no inventory: flintctl -f <inventory> <command>  (--help for the map)")
        })
        .clone();
    let inv = parse_inventory(&inv_path);
    let cmd_at = argv
        .iter()
        .position(|a| a == "-f")
        .map(|i| i + 2)
        .unwrap_or(1);
    let cmd = argv.get(cmd_at).map(|s| s.as_str()).unwrap_or("status");
    let rest: Vec<String> = argv.iter().skip(cmd_at + 1).cloned().collect();
    require_release_or_disposable(&inv, cmd);
    require_tls_unless_disposable(&inv, cmd);

    match cmd {
        "bootstrap" => {
            bootstrap(&inv);
            verify_after(&inv, "bootstrap");
        }
        "start" => start(&inv),
        // Fault injection and its inverse. `kill-node` is the abrupt loss of
        // one seat — no drain, no demote — which is what a chaos run needs
        // and what a real crash looks like. `restart-node` brings the seat
        // back the only way an ex-member safely returns: wiped and re-seeded
        // from whoever is master NOW, which may not be who it was before.
        //
        // They live here rather than in the chaos harness because the
        // harness has no idea which machine a seat is on; flintctl does, and
        // routes both through the same Runner the rest of the fleet uses.
        "kill-node" => {
            let addr = rest.first().expect("usage: kill-node <addr>");
            let port = port_of(addr);
            let d = &inv.statedir;
            match stop_seat(
                &inv,
                &runner_for(&inv, addr),
                &node_seat_name(port),
                "flint-server",
                &node_data_dir(d, port),
                Some(port),
            ) {
                Ok(()) => println!("killed {addr}"),
                Err(e) => die(&format!("kill-node {addr}: {e}")),
            }
        }
        // The bounded pause. Where `kill-node` is the abrupt loss of a seat,
        // this is the seat that is still there and cannot answer — the
        // alive-but-slow master the controller holds for --slow-promote-ms,
        // and the lagging replica an RPO bound is only exercised against.
        // Until this existed, that condition could be produced on a local
        // cluster and NOWHERE on a real fleet (BUG-0126).
        "stall-node" => {
            let addr = rest.first().expect("usage: stall-node <addr> <ms>");
            let ms: u64 = rest
                .get(1)
                .and_then(|m| m.parse().ok())
                .unwrap_or_else(|| die("usage: stall-node <addr> <ms>"));
            let port = port_of(addr);
            let d = &inv.statedir;
            match stall_seat(
                &inv,
                &runner_for(&inv, addr),
                &node_seat_name(port),
                "flint-server",
                &node_data_dir(d, port),
                ms,
            ) {
                Ok(()) => println!("stalled {addr} for {ms}ms, resumed"),
                Err(e) => die(&format!("stall-node {addr}: {e}")),
            }
        }
        "restart-node" => {
            let addr = rest.first().expect("usage: restart-node <addr>");
            let tls = tls_client(&inv);
            let master = pair_master(&inv, &tls, addr);
            if &master == addr {
                die(&format!(
                    "{addr} is currently MASTER of its pair — restarting it as a replica of \
                     itself is meaningless; fail it over first"
                ));
            }
            match roll_node(&inv, addr, &master, &[], &None, Rejoin::Reseed) {
                Ok(()) => println!("restarted {addr} as a replica of {master}"),
                Err(e) => die(&format!("restart-node {addr}: {e}")),
            }
        }
        // The repair for a DETACHED PAIR: every member up, epochs agreeing,
        // and no replica streaming. `restart-node` is the wrong verb for it —
        // it marks the seat for reseed unconditionally, which is right for a
        // dead seat whose lineage is unknown and wrong for a member that is
        // sitting there holding good data and merely not tailing.
        //
        // The distinction is not cosmetic. A marked rejoin rewinds to a
        // snapshot the master vouches for, or full-syncs when none exists, so
        // an unreplicated suffix is discarded either way. A warm re-attach
        // keeps the data dir and resumes the tail, which is sound precisely
        // because a replica's history is a prefix of the master's.
        //
        // REFUSES rather than falling back (ADR-0035 D1). A caller that
        // needed the data kept must not be handed a reseed instead.
        "reattach-node" => {
            let addr = rest.first().expect("usage: reattach-node <addr>");
            let tls = tls_client(&inv);
            let master = pair_master(&inv, &tls, addr);
            if &master == addr {
                die(&format!(
                    "{addr} is currently MASTER of its pair — re-attaching it to itself is \
                     meaningless; fail it over first"
                ));
            }
            match roll_node(&inv, addr, &master, &[], &None, Rejoin::WarmOnly) {
                Ok(()) => println!("re-attached {addr} to master {master} (data dir kept)"),
                Err(e) => die(&format!("reattach-node {addr}: {e}")),
            }
        }
        "push-bins" => {
            let stage = rest.iter().any(|a| a == "--stage");
            let tarball = rest
                .iter()
                .find(|a| !a.starts_with("--"))
                .expect("usage: push-bins <bundle.tar.gz> [--stage]");
            let dest = if stage {
                staged_bins(&inv.bins)
            } else {
                inv.bins.clone()
            };
            push_bins(&inv, tarball, &dest);
        }
        "activate-bins" => {
            let want = rest
                .iter()
                .position(|a| a == "--version-tag")
                .and_then(|i| rest.get(i + 1))
                .cloned();
            activate_bins(&inv, want.as_deref());
        }
        "status" => {
            if rest.iter().any(|a| a == "--json") {
                status_json(&inv)
            } else {
                status(&inv)
            }
        }
        "retire-proxy" => {
            let addr = rest.first().expect("usage: retire-proxy <addr>");
            retire_proxy(&inv, addr);
        }
        "verify" => verify(&inv, &rest),
        "tenant" => match rest.first().map(|s| s.as_str()) {
            Some("add") => tenant_add(&inv, &rest[1..]),
            Some("add-on-pair") => tenant_add_on_pair(&inv, &rest[1..]),
            Some("remove") => {
                let name = rest.get(1).expect("usage: tenant remove <name>");
                tenant_remove(&inv, name);
            }
            Some("wipe") => {
                let ns = rest.get(1).expect("usage: tenant wipe <ns>");
                tenant_wipe(&inv, ns);
            }
            _ => panic!(
                "usage: tenant add <name> <token> <ns> [k] | \
                 tenant add-on-pair <name> <token> <ns> <pair> [k] | tenant remove <name> | \
                 tenant wipe <ns>"
            ),
        },
        "expand" => {
            let spec = rest.first().expect("usage: expand <a,b[,c]>");
            expand(&inv, &inv_path, spec);
            // The inventory on disk grew; re-read it so the check sees the
            // pair that was just added rather than the old shape.
            verify_after(&parse_inventory(&inv_path), "expand");
        }
        "swap-node" => {
            let (bad, new) = (
                rest.first().expect("usage: swap-node <bad> <new>"),
                rest.get(1).expect("usage: swap-node <bad> <new>"),
            );
            swap_node(&inv, &inv_path, bad, new);
            verify_after(&parse_inventory(&inv_path), "swap-node");
        }
        "add-replica" => {
            let (pair, new) = (
                rest.first()
                    .expect("usage: add-replica <pair-idx|member> <new>"),
                rest.get(1)
                    .expect("usage: add-replica <pair-idx|member> <new>"),
            );
            add_replica(&inv, &inv_path, pair, new);
            verify_after(&parse_inventory(&inv_path), "add-replica");
        }
        "reload" => reload(&inv),
        "migrate-slots" => {
            let (ns, range, src, dest) = (
                rest.first()
                    .expect("usage: migrate-slots <ns> <lo-hi> <src> <dest>"),
                rest.get(1)
                    .expect("usage: migrate-slots <ns> <lo-hi> <src> <dest>"),
                rest.get(2)
                    .expect("usage: migrate-slots <ns> <lo-hi> <src> <dest>"),
                rest.get(3)
                    .expect("usage: migrate-slots <ns> <lo-hi> <src> <dest>"),
            );
            migrate_slots(&inv, ns, range, src, dest);
            verify_after(&inv, "migrate-slots");
        }
        "failover" => {
            let node = rest.first().expect("usage: failover <node-addr>");
            failover(&inv, node);
            verify_after(&inv, "failover");
        }
        "decommission-node" => {
            let addr = rest
                .first()
                .expect("usage: decommission-node <node-addr> [--force] [--drain-ms N]");
            let force = rest.iter().any(|a| a == "--force");
            let drain_ms = rest
                .iter()
                .position(|a| a == "--drain-ms")
                .and_then(|i| rest.get(i + 1))
                .and_then(|v| v.parse().ok())
                .unwrap_or(5000);
            decommission_node(&inv, &inv_path, addr, force, drain_ms);
            verify_after(&parse_inventory(&inv_path), "decommission-node");
        }
        "tenant-reads" => {
            let (name, mode) = (
                rest.first().expect("usage: tenant-reads <name> <on|off>"),
                rest.get(1).expect("usage: tenant-reads <name> <on|off>"),
            );
            let tls = tls_client(&inv);
            match call_cp(&inv, &tls, &["CPTENANTREADS", name, mode]) {
                Ok(Value::Simple(s)) => println!("{s}"),
                other => fail("tenant-reads failed", &other),
            }
        }
        // Async write-queue opt-in (ADR-0005 D4, the 'a' flag): the hot-key
        // write mitigation, operator-set here or tenant-set via the portal.
        "tenant-async" => {
            let (name, mode) = (
                rest.first().expect("usage: tenant-async <name> <on|off>"),
                rest.get(1).expect("usage: tenant-async <name> <on|off>"),
            );
            let tls = tls_client(&inv);
            match call_cp(&inv, &tls, &["CPTENANTASYNC", name, mode]) {
                Ok(Value::Simple(s)) => println!("{s}"),
                other => fail("tenant-async failed", &other),
            }
        }
        // Federation flag (ADR-0007, plumbing today): marks the tenant and
        // rides the snapshot; routing semantics arrive with the fleet map.
        "tenant-federate" => {
            let (name, mode) = (
                rest.first()
                    .expect("usage: tenant-federate <name> <on|off>"),
                rest.get(1).expect("usage: tenant-federate <name> <on|off>"),
            );
            let tls = tls_client(&inv);
            match call_cp(&inv, &tls, &["CPTENANTFEDERATE", name, mode]) {
                Ok(Value::Simple(s)) => println!("{s}"),
                other => fail("tenant-federate failed", &other),
            }
        }
        // Tenant quotas (M5): fleet ops/s + storage bytes; 0 = unlimited.
        "tenant-quota" => {
            let (name, ops, bytes) = (
                rest.first()
                    .expect("usage: tenant-quota <name> <ops_per_sec> <max_bytes>"),
                rest.get(1)
                    .expect("usage: tenant-quota <name> <ops_per_sec> <max_bytes>"),
                rest.get(2)
                    .expect("usage: tenant-quota <name> <ops_per_sec> <max_bytes>"),
            );
            let tls = tls_client(&inv);
            match call_cp(&inv, &tls, &["CPTENANTQUOTA", name, ops, bytes]) {
                Ok(Value::Simple(s)) => println!("{s}"),
                other => fail("tenant-quota failed", &other),
            }
        }
        // Push the near-cache knobs (PROXYCACHE <ttl_ms> <max_bytes>) to
        // EVERY proxy in the inventory — the per-proxy runtime setting,
        // fleet-applied. Presents the inventory admin token when the fleet
        // is gated.
        // Rotate the FLEET ADMIN token (ADR-0006 D4): the CP mints the
        // successor, keeps both valid, and the agent retires the old one
        // once it has rolled through the fleet. Prints the new token ONCE.
        // Re-sign the mesh/edge LEAF certs from the CA (ADR-0006 D4);
        // running components hot-reload with no restart. CA rotation is a
        // runbook, not this verb.
        "rotate-certs" => rotate_certs(&inv),
        "rotate-admin" => {
            let tls = tls_client(&inv);
            match call_cp(&inv, &tls, &["CPADMINROTATE"]) {
                Ok(Value::Bulk(Some(t))) => {
                    println!("{}", String::from_utf8_lossy(&t));
                    eprintln!(
                        "  new admin token minted; both old and new work until the agent retires the old one"
                    );
                }
                other => fail("rotate-admin failed", &other),
            }
        }
        "proxy-cache" => {
            let (ttl, maxb) = (
                rest.first()
                    .expect("usage: proxy-cache <ttl_ms> <max_bytes>"),
                rest.get(1)
                    .expect("usage: proxy-cache <ttl_ms> <max_bytes>"),
            );
            let tls = tls_client(&inv);
            for i in 0..inv.proxies.len() {
                let proxy = &proxy_dial(&inv, i);
                // BUG-0128: the CP, not just the inventory. A failed
                // LOOKUP is fatal here rather than silently unauthenticated,
                // because this verb MUTATES the near-cache: sending
                // PROXYCACHE with no token gets a refusal that reads like the
                // command was wrong.
                match admin_token(&inv) {
                    Ok(Some(tok)) => match call(proxy, &tls, &["AUTH", &tok]) {
                        Ok(Value::Simple(_)) => {}
                        other => fail(
                            &format!("proxy-cache: admin auth to {proxy} failed"),
                            &other,
                        ),
                    },
                    Ok(None) => {}
                    Err(why) => die(&format!(
                        "proxy-cache: no admin token could be presented, because {why}"
                    )),
                }
                match call(proxy, &tls, &["PROXYCACHE", ttl, maxb]) {
                    Ok(Value::Simple(_)) => println!("{proxy}: cache ttl={ttl}ms max={maxb}B"),
                    other => fail(&format!("proxy-cache: {proxy} rejected"), &other),
                }
            }
        }
        // Proxy near-cache consent for a tenant (ADR-0005 D6). The cache's
        // TTL/size knobs are per-proxy runtime settings (PROXYCACHE); this
        // records the tenant's acceptance of TTL-bounded stale reads.
        "tenant-cache" => {
            let (name, mode) = (
                rest.first().expect("usage: tenant-cache <name> <on|off>"),
                rest.get(1).expect("usage: tenant-cache <name> <on|off>"),
            );
            let tls = tls_client(&inv);
            match call_cp(&inv, &tls, &["CPTENANTCACHE", name, mode]) {
                Ok(Value::Simple(s)) => println!("{s}"),
                other => fail("tenant-cache failed", &other),
            }
        }
        "upgrade" => {
            let tag = rest
                .iter()
                .position(|a| a == "--version-tag")
                .and_then(|i| rest.get(i + 1))
                .cloned();
            let soak: u64 = rest
                .iter()
                .position(|a| a == "--soak-ms")
                .and_then(|i| rest.get(i + 1))
                .and_then(|v| v.parse().ok())
                .unwrap_or(3000);
            // Release-manifest guard: the canary path's safety net is that
            // any node can roll back or forward freely, which an on-disk
            // FORMAT BREAK destroys. A manifest declaring one refuses the
            // fast path unless the operator explicitly acknowledges the
            // migration-release runbook.
            if let Some(mf) = rest
                .iter()
                .position(|a| a == "--manifest")
                .and_then(|i| rest.get(i + 1))
            {
                let body = std::fs::read_to_string(mf)
                    .unwrap_or_else(|e| panic!("cannot read manifest {mf}: {e}"));
                let breaks = body.split("\"format_break\"").nth(1).is_some_and(|rest| {
                    rest.trim_start()
                        .trim_start_matches(':')
                        .trim_start()
                        .starts_with("true")
                });
                if breaks && !rest.iter().any(|a| a == "--allow-format-break") {
                    panic!(
                        "REFUSED: manifest {mf} declares format_break=true — this release \
                         cannot roll back and must ship via the migration runbook, not the \
                         canary fast path. Re-run with --allow-format-break only if you are \
                         executing that runbook."
                    );
                }
            }
            let nodes_only = rest.iter().any(|a| a == "--nodes-only");
            upgrade(&inv, tag, soak, nodes_only);
        }
        "stop" => stop(&inv),
        other => {
            panic!(
                "unknown command {other:?} (bootstrap|start|status|reload|tenant|tenant-reads|tenant-cache|tenant-async|tenant-federate|tenant-quota|rotate-admin|rotate-certs|proxy-cache|expand|swap-node|add-replica|migrate-slots|failover|decommission-node|upgrade|stop)"
            )
        }
    }
}

/// Both literals below are a CROSS-CRATE CONTRACT with the control plane.
///
/// They are emitted by `flint-controlplane`'s `ha.rs`, which now defines them
/// as `ERR_UNKNOWN_CP_COMMAND` and `ERR_CPFENCE_ARITY` and pins them with its
/// own test — this crate cannot import them without taking a dependency on
/// the whole Raft stack. These tests fix what THIS side matches; that test
/// fixes what the other side sends. Both are needed: pinning only here would
/// keep passing while a reworded CP message silently reclassified every
/// fleet, which is the failure mode a reviewer flagged.
#[cfg(test)]
mod cpfence_probe_tests {
    use super::*;

    /// node-env is engine tuning with no CLI flag, so the ONLY thing standing
    /// between an operator and an unreachable knob is this parse. A key that is
    /// silently dropped looks exactly like a key that had no effect, and the
    /// fleet it is set on is the one nobody can attach a debugger to.
    /// BUG-0305: the member that holds the most, the inventory's order among
    /// equals, and never a higher cursor from an older epoch.
    #[test]
    fn a_handover_goes_to_the_member_that_holds_the_most() {
        let pick = |m: &[(&str, (u32, u64))]| {
            super::freshest(m.iter().map(|(a, at)| (a.to_string(), *at)))
        };
        assert_eq!(
            pick(&[("b", (1, 50)), ("c", (1, 100))]).as_deref(),
            Some("c")
        );
        assert_eq!(
            pick(&[("b", (1, 100)), ("c", (1, 100))]).as_deref(),
            Some("b")
        );
        assert_eq!(
            pick(&[("b", (1, 900)), ("c", (2, 100))]).as_deref(),
            Some("c")
        );
        assert_eq!(pick(&[]), None);
    }

    #[test]
    fn node_env_parses_repeats_and_ignores_a_line_with_no_equals() {
        let dir = std::env::temp_dir().join(format!("flint-nodeenv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmpdir");
        let path = dir.join("inv.flint");
        std::fs::write(
            &path,
            "statedir /tmp/flint-nodeenv-test\n\
             cp 127.0.0.1:7500\n\
             pair 127.0.0.1:7001,127.0.0.1:7002\n\
             node-env FLINT_BG_JOBS=6\n\
             node-env FLINT_LEVEL_BASE_MB=256\n\
             node-env malformed_no_equals\n",
        )
        .expect("write inventory");

        let inv = parse_inventory(path.to_str().expect("utf8 path"));
        std::fs::remove_dir_all(&dir).ok();

        // Both well-formed lines survive, in order, and the malformed one is
        // dropped rather than stored as a key with an empty value — which would
        // reach the seat as `--env malformed_no_equals=` and be worse than
        // absent.
        assert_eq!(
            inv.node_env,
            vec![
                ("FLINT_BG_JOBS".to_string(), "6".to_string()),
                ("FLINT_LEVEL_BASE_MB".to_string(), "256".to_string()),
            ],
            "node-env did not round-trip"
        );
    }

    /// The invariant [`spawn_node`] exists to hold: nothing else starts a node.
    ///
    /// The parse test above proves the flag is READ. It passed while the value
    /// reached exactly one of the four places a `flint-server` is started, so
    /// it would have gone on passing while `upgrade` dropped the tuning off
    /// every seat it rolled. A round-trip test of a parser cannot see that;
    /// the defect is in who calls whom.
    ///
    /// Checked against the source because the alternative is a live fleet, and
    /// the thing being asserted is structural. Note the assertion is an
    /// EQUALITY against the full list of spawn sites, not "no bad ones found":
    /// a matcher that quietly stopped matching -- a rename, a rustfmt change
    /// that moves the binary onto the call line -- would report an empty list,
    /// and "found no offenders" and "found nothing at all" are the same
    /// output. Requiring `spawn_node` to be present makes the matcher prove it
    /// still works before it is allowed to certify anything.
    #[test]
    fn only_spawn_node_starts_a_node_seat() {
        let src = include_str!("main.rs");
        let lines: Vec<&str> = src.lines().collect();
        let mut current_fn = "<top level>";
        let mut spawn_sites: Vec<&str> = Vec::new();
        for (i, line) in lines.iter().enumerate() {
            if let Some(rest) = line
                .strip_prefix("fn ")
                .or_else(|| line.strip_prefix("pub fn "))
            {
                current_fn = rest.split(['(', '<']).next().unwrap_or(rest);
            }
            if line.trim() != "\"flint-server\"," {
                continue;
            }
            // Which call is this literal an argument to? `stop_seat` and
            // `seat_alive` name the same binary and are not spawns.
            let opener = lines[i.saturating_sub(10)..i].iter().rev().find_map(|l| {
                let l = l.trim_end();
                if l.ends_with("spawn_env(") || l.ends_with("spawn(") {
                    Some("spawn")
                } else if l.ends_with("stop_seat(") || l.ends_with("seat_alive(") {
                    Some("stop")
                } else {
                    None
                }
            });
            if opener == Some("spawn") {
                spawn_sites.push(current_fn);
            }
        }
        assert_eq!(
            spawn_sites,
            vec!["spawn_node"],
            "every flint-server spawn must go through spawn_node, or node-env \
             silently stops applying on that path (an empty list here means the \
             matcher broke, not that the code is clean)"
        );
    }

    /// The reply that stopped the playground's rc.51 -> rc.52 roll halfway,
    /// with the pair demoted and drained (BUG-0018).
    #[test]
    fn an_old_control_plane_is_detected() {
        let reply = Ok(Value::Error("ERR unknown control-plane command".into()));
        assert!(cp_lacks_cpfence(&reply));
    }

    /// THE CONTROL THAT MATTERS. A current CP answers the bare probe with an
    /// ARITY error, because the handler checks its argument before it
    /// proposes anything — which is what makes the probe side-effect free.
    /// Reading that as "old" would roll the control plane of every healthy
    /// fleet on every upgrade.
    #[test]
    fn a_current_control_plane_answers_with_an_arity_error_and_is_not_old() {
        let reply = Ok(Value::Error("ERR CPFENCE <addr>".into()));
        assert!(!cp_lacks_cpfence(&reply));
    }

    /// An unreachable CP is NOT an old one. This is the transient case
    /// `controlled_failover`'s existing refusal handles; restarting a
    /// control plane over a network blip would be a self-inflicted outage.
    #[test]
    fn a_transport_error_is_not_an_old_control_plane() {
        let reply: std::io::Result<Value> = Err(std::io::Error::other("connection refused"));
        assert!(!cp_lacks_cpfence(&reply));
    }

    /// And neither is any other error the CP might return, e.g. the NOPAIR
    /// the handler gives for an address it does not recognise.
    #[test]
    fn an_unrelated_error_is_not_an_old_control_plane() {
        let reply = Ok(Value::Error(
            "NOPAIR address is not a member of any registered pair".into(),
        ));
        assert!(!cp_lacks_cpfence(&reply));
        let ok = Ok(Value::Simple("OK fenced 127.0.0.1:7001".into()));
        assert!(!cp_lacks_cpfence(&ok));
    }
}

#[cfg(test)]
mod port_free_tests {
    use super::*;
    use std::net::TcpListener;

    /// The case that actually broke: a FREE port must be reported free.
    ///
    /// The first version probed 0.0.0.0:P and 127.0.0.1:P while still holding
    /// the first listener. On Linux those overlap, so the second bind failed
    /// and the check could never pass — every roll would abort its canary
    /// after killing the seat. macOS permits the overlap, so all the shell
    /// drills (which only ever run on the dev laptop) went green.
    ///
    /// This test lives here because `cargo test` runs on LINUX in the release
    /// pipeline. That is the only gate in this repo that sees the platform the
    /// fleet actually runs on.
    #[test]
    fn a_free_port_is_reported_free() {
        let port = {
            let probe = TcpListener::bind(("127.0.0.1", 0)).expect("ephemeral port");
            probe.local_addr().expect("local addr").port()
            // probe dropped here: the port is now genuinely free
        };
        assert!(
            wait_port_free(port, Duration::from_secs(2)).is_ok(),
            "a free port must be reported free — if this fails on Linux and passes on macOS, \
             the check is binding overlapping addresses and conflicting with itself"
        );
    }

    /// And a HELD port must not be, or the check is decorative.
    #[test]
    fn a_held_port_is_not_reported_free() {
        let held = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = held.local_addr().expect("local addr").port();
        let err = wait_port_free(port, Duration::from_millis(400))
            .expect_err("a port with a live listener must not be reported free");
        assert!(
            err.contains(&port.to_string()),
            "the error should name the port: {err}"
        );
        drop(held);
        assert!(
            wait_port_free(port, Duration::from_secs(2)).is_ok(),
            "once released, the port must be reported free"
        );
    }
}

#[cfg(test)]
mod lease_ttl_single_source_tests {
    use super::*;

    /// The documentation is the last remaining copy of DEFAULT_LEASE_TTL_MS,
    /// so check it mechanically rather than by remembering.
    ///
    /// #182: when ADR-0018 moved the default from 3000 to 5000, three test
    /// rigs kept their own hardcoded values (the AWS chaos/soak fleet at
    /// 4000, two drills at 3000) and nothing noticed for weeks — every chaos
    /// result was quietly measured on a fleet fenced tighter than any
    /// customer's. The rigs no longer carry the number at all; an inventory
    /// that omits `lease-ttl-ms` inherits the constant. These two strings are
    /// what is left, and a stale doc is how the next person re-learns the
    /// wrong number.
    #[test]
    fn the_documented_lease_ttl_is_the_one_we_ship() {
        let want = format!("lease-ttl-ms {DEFAULT_LEASE_TTL_MS}");
        for (what, text) in [
            (
                "docs/self-hosting.md",
                include_str!("../../../docs/self-hosting.md"),
            ),
            ("this crate's usage header", include_str!("main.rs")),
        ] {
            assert!(
                text.contains(&want),
                "{what} does not say `{want}` — DEFAULT_LEASE_TTL_MS moved and \
                 the documentation did not follow it"
            );
        }
    }
}

#[cfg(test)]
mod proxy_liveness_tests {
    use super::*;

    /// The exact string `call_seq_on` produces for a -NOAUTH reply, taken
    /// from a live admin-gated proxy rather than invented: it answers
    /// "NOAUTH admin token required for this command", and call_seq_on
    /// wraps that verbatim into an io::Error.
    ///
    /// This test is the positive control the branch never had. proxy_up
    /// matched `Ok(Value::Error(..))` for two releases while call_seq_on
    /// could only ever return `Err`, so the arm was dead and every
    /// admin-token fleet read its own proxy as down. Nothing failed at
    /// compile time and no test noticed.
    #[test]
    fn a_noauth_refusal_is_recognised_as_a_serving_proxy() {
        assert!(is_noauth_error(
            "NOAUTH admin token required for this command"
        ));
        assert!(is_noauth_error("-NOAUTH admin token required"));
        // Nothing else may pass. A connection refused or a timeout means
        // the proxy is genuinely unreachable, and treating either as "up"
        // would invert the check this protects.
        assert!(!is_noauth_error("Connection refused (os error 61)"));
        assert!(!is_noauth_error("timed out"));
        assert!(!is_noauth_error("WRONGPASS invalid token"));
        assert!(!is_noauth_error(""));
    }

    // ---- BUG-0264: the liveness check is not a refused operator command ----

    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A proxy with the admin gate engaged, as the real one answers it:
    /// PROXYSTATS needs `AUTH <token>` first, a pre-auth PROXYSTATS is
    /// refused with the live proxy's exact -NOAUTH and COUNTED (the
    /// `admin_denied` counter this bug is about), and a token it holds no
    /// digest for gets -WRONGPASS. `loading` answers LOADING to everything,
    /// as a proxy with no control-plane snapshot does (BUG-0211).
    fn gated_proxy(token: &'static str, loading: bool) -> (String, Arc<AtomicUsize>) {
        let l = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let addr = l.local_addr().expect("addr").to_string();
        let refused = Arc::new(AtomicUsize::new(0));
        let counter = refused.clone();
        std::thread::spawn(move || {
            for conn in l.incoming() {
                let Ok(mut s) = conn else { continue };
                let counter = counter.clone();
                std::thread::spawn(move || {
                    let (mut authed, mut buf, mut chunk) = (false, Vec::new(), [0u8; 4096]);
                    loop {
                        match decode(&buf) {
                            Ok(Decoded::Complete(v, used)) => {
                                buf.drain(..used);
                                let args: Vec<String> = match v {
                                    Value::Array(Some(items)) => items
                                        .into_iter()
                                        .filter_map(|i| match i {
                                            Value::Bulk(Some(b)) => {
                                                Some(String::from_utf8_lossy(&b).into_owned())
                                            }
                                            _ => None,
                                        })
                                        .collect(),
                                    _ => Vec::new(),
                                };
                                let cmd = args.first().map(|a| a.to_ascii_uppercase());
                                let reply = if loading {
                                    "-LOADING no control-plane snapshot yet\r\n".to_string()
                                } else if cmd.as_deref() == Some("AUTH") {
                                    if args.get(1).map(String::as_str) == Some(token) {
                                        authed = true;
                                        "+OK\r\n".to_string()
                                    } else {
                                        "-WRONGPASS invalid token\r\n".to_string()
                                    }
                                } else if cmd.as_deref() == Some("PROXYSTATS") && authed {
                                    "$10\r\nbuild:test\r\n".to_string()
                                } else {
                                    counter.fetch_add(1, Ordering::SeqCst);
                                    "-NOAUTH admin token required for this command\r\n".to_string()
                                };
                                if s.write_all(reply.as_bytes()).is_err() {
                                    return;
                                }
                            }
                            Ok(Decoded::NeedMore) => match s.read(&mut chunk) {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                            },
                            Err(_) => return,
                        }
                    }
                });
            }
        });
        (addr, refused)
    }

    /// One inventory per case, each with its OWN unreachable CP port: the
    /// liveness token is memoised per CP, so a shared CP would hand one
    /// case another's token. Nothing listens on these ports, so a CP lookup
    /// fails fast and reads as "no token".
    fn liveness_inv(proxy: &str, cp_port: u16, token: Option<&str>) -> Inventory {
        let tag = format!("{}-{cp_port}", std::process::id());
        let dir = std::env::temp_dir().join(format!("flint-pxlive-{tag}"));
        std::fs::create_dir_all(&dir).expect("tmpdir");
        let path = dir.join("inv.flint");
        let tok = token
            .map(|t| format!("admin-token {t}\n"))
            .unwrap_or_default();
        std::fs::write(
            &path,
            format!(
                "statedir {}\ncp 127.0.0.1:{cp_port}\npair 127.0.0.1:7001,127.0.0.1:7002\nproxy {proxy}\n{tok}",
                dir.display()
            ),
        )
        .expect("write inventory");
        parse_inventory(path.to_str().expect("utf8 path"))
    }

    /// THE BUG. With the token known, the check authenticates and the proxy
    /// refuses nothing. Against the pre-auth-only `proxy_up` this reads up
    /// too, but counts one refusal per call, which is what made 2,641 a day.
    #[test]
    fn a_known_token_is_presented_and_the_proxy_refuses_nothing() {
        let (addr, refused) = gated_proxy("the-token", false);
        let inv = liveness_inv(&addr, 1, Some("the-token"));
        for _ in 0..3 {
            assert!(proxy_up(&inv, 0), "a serving proxy read as down");
        }
        assert_eq!(
            refused.load(Ordering::SeqCst),
            0,
            "the liveness check was refused as an operator command"
        );
    }

    /// No token to present (an ungated fleet, or a CP that cannot be asked):
    /// the pre-auth probe answers as before, and its -NOAUTH still proves up.
    #[test]
    fn without_a_token_the_refusal_still_proves_the_proxy_up() {
        let (addr, refused) = gated_proxy("the-token", false);
        let inv = liveness_inv(&addr, 2, None);
        assert!(
            proxy_up(&inv, 0),
            "the pre-auth probe's -NOAUTH must still read as up"
        );
        assert_eq!(refused.load(Ordering::SeqCst), 1);
    }

    /// A rotation in flight: the proxy holds an older digest than the token
    /// flintctl was given. WRONGPASS must not read as down; it falls back to
    /// the pre-auth probe.
    #[test]
    fn a_token_the_proxy_does_not_hold_yet_falls_back_and_reads_up() {
        let (addr, refused) = gated_proxy("the-new-token", false);
        let inv = liveness_inv(&addr, 3, Some("the-old-token"));
        assert!(
            proxy_up(&inv, 0),
            "WRONGPASS from a rotating proxy read as down"
        );
        assert_eq!(
            refused.load(Ordering::SeqCst),
            1,
            "the fallback is the pre-auth probe, counted once"
        );
    }

    /// LOADING is not up whichever way the proxy is asked (BUG-0211), and a
    /// port with nothing behind it is not up either.
    #[test]
    fn a_loading_or_absent_proxy_is_not_up_either_way() {
        let (addr, _) = gated_proxy("the-token", true);
        assert!(
            !proxy_up(&liveness_inv(&addr, 4, Some("the-token")), 0),
            "LOADING read as up, with a token"
        );
        assert!(
            !proxy_up(&liveness_inv(&addr, 5, None), 0),
            "LOADING read as up, without one"
        );
        let closed = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let gone = closed.local_addr().expect("addr").to_string();
        drop(closed);
        assert!(
            !proxy_up(&liveness_inv(&gone, 6, Some("the-token")), 0),
            "an absent proxy read as up"
        );
    }

    /// WRONGPASS is recognised from the string call_seq_on produces, and
    /// nothing else is: a NOAUTH or a timeout must not trigger the fallback
    /// as if it were a rotation.
    #[test]
    fn only_a_wrongpass_reply_is_a_rotation() {
        assert!(is_wrongpass_error("WRONGPASS invalid token"));
        assert!(is_wrongpass_error("-WRONGPASS invalid token"));
        assert!(!is_wrongpass_error(
            "NOAUTH admin token required for this command"
        ));
        assert!(!is_wrongpass_error("LOADING no control-plane snapshot yet"));
        assert!(!is_wrongpass_error("timed out"));
    }
}

#[cfg(test)]
mod cp_seat_liveness_tests {
    use super::*;
    use std::io::Write;

    fn inv_from(body: &str, name: &str) -> Inventory {
        let p = std::env::temp_dir().join(format!("flint-cpseat-{name}.flint"));
        let mut f = std::fs::File::create(&p).expect("write inventory");
        f.write_all(body.as_bytes()).expect("write inventory");
        parse_inventory(p.to_str().expect("utf8 path"))
    }

    /// What a three-seat control plane actually looks like in `ps`. The
    /// `--state` token is the one `cp_seat_args` spells, which is the whole
    /// point: the probe and the spawn have to agree on it.
    fn ps_for(inv: &Inventory) -> String {
        inv.cp
            .iter()
            .enumerate()
            .map(|(i, _)| {
                format!(
                    "  {} /opt/flint/bin/flint-controlplane --port 750{i} --bind 10.0.0.1 \
                     --state {}",
                    2000 + i,
                    cp_seat_state(inv, i)
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// THE REGRESSION. `launch` probed every CP seat with the LITERAL
    /// `<statedir>/cp-state`, and `pids_in_ps` matches an ident as a whole
    /// TOKEN. A three-seat CP runs with `--state <statedir>/cp-state-n1`, so
    /// the literal matched NONE of them: the probe answered "no process" for
    /// three live seats.
    ///
    /// That answer is the dangerous one. It is the guard that stops `launch`
    /// spawning a duplicate beside a seat that is up but still replaying its
    /// Raft log and therefore not yet answering PING — and the comment at that
    /// call site says what a duplicate costs: "a lost port race and a
    /// clobbered pidfile — after which every stop aims at a corpse".
    ///
    /// Inert on exactly the topology it was written for, and invisible on
    /// every fleet to date because one seat spells the dir `cp-state` and
    /// every inventory in packaging/ has one `cp` line.
    #[test]
    fn the_old_literal_ident_matches_no_seat_of_a_three_seat_cp() {
        let inv = inv_from(
            "statedir /var/lib/flint\nbins /opt/flint/bin\n\
             cp 10.0.0.1:7500\ncp 10.0.0.2:7500\ncp 10.0.0.1:7501\n\
             pair 10.0.0.1:7001,10.0.0.2:7002\n",
            "three",
        );
        assert_eq!(inv.cp.len(), 3, "inventory should carry three cp seats");
        let ps = ps_for(&inv);

        let old = format!("{}/cp-state", inv.statedir);
        assert!(
            pids_in_ps(&ps, "flint-controlplane", &old, None).is_empty(),
            "the literal must be shown NOT to match — that is the defect"
        );

        for i in 0..inv.cp.len() {
            assert_eq!(
                pids_in_ps(&ps, "flint-controlplane", &cp_seat_state(&inv, i), None).len(),
                1,
                "seat {} must be found by its own state dir",
                i + 1
            );
        }
    }

    /// And the single-seat path is unchanged: there `cp_seat_state` IS the
    /// literal, so a fix that broke it would have gone unnoticed by every
    /// fleet we run.
    #[test]
    fn one_seat_still_matches_and_the_two_spellings_agree() {
        let inv = inv_from(
            "statedir /var/lib/flint\nbins /opt/flint/bin\n\
             cp 10.0.0.1:7500\npair 10.0.0.1:7001,10.0.0.2:7002\n",
            "one",
        );
        assert_eq!(cp_seat_state(&inv, 0), "/var/lib/flint/cp-state");
        assert_eq!(
            pids_in_ps(
                &ps_for(&inv),
                "flint-controlplane",
                &cp_seat_state(&inv, 0),
                None
            )
            .len(),
            1
        );
    }

    /// ADR-0053: the control plane may place a tenant, on every seat, unless
    /// the inventory says `placed-tenants off`. On by default from the
    /// release after the one that introduced placement.
    #[test]
    fn placed_tenants_reach_every_control_plane_seat_unless_off() {
        let base = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\ncp 10.0.0.2:7500\ncp 10.0.0.1:7501\n\
                    pair 10.0.0.1:7001,10.0.0.2:7002\n";
        let default = inv_from(base, "placed-default");
        let on = inv_from(&format!("{base}placed-tenants on\n"), "placed-on");
        let off = inv_from(&format!("{base}placed-tenants off\n"), "placed-off");
        for i in 0..3 {
            let has =
                |inv: &Inventory| cp_seat_args(inv, i).iter().any(|a| a == "--placed-tenants");
            assert!(has(&default) && has(&on));
            assert!(!has(&off));
        }
    }

    /// ADR-0052 D6: every data seat, master and replica alike, may create a
    /// stream unless the inventory says `streams off`. On by default from
    /// the release after the one that introduced streams.
    #[test]
    fn streams_reach_every_data_seat_unless_off() {
        let base = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\npair 10.0.0.1:7001,10.0.0.2:7002\n";
        let default = inv_from(base, "streams-default");
        let on = inv_from(&format!("{base}streams on\n"), "streams-on");
        let off = inv_from(&format!("{base}streams off\n"), "streams-off");
        for replicated in [true, false] {
            let has = |inv: &Inventory| {
                node_tuning_args(inv, replicated)
                    .iter()
                    .any(|a| a == "--streams")
            };
            assert!(has(&default) && has(&on));
            assert!(!has(&off));
        }
    }

    /// ADR-0056 D4: every data seat, master and replica alike, stores a long
    /// string in chunks unless the inventory says `chunked-strings off`. On
    /// by default from the release after the one that introduced them.
    #[test]
    fn chunked_strings_reach_every_data_seat_unless_off() {
        let base = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\npair 10.0.0.1:7001,10.0.0.2:7002\n";
        let default = inv_from(base, "chunked-default");
        let on = inv_from(&format!("{base}chunked-strings on\n"), "chunked-on");
        let off = inv_from(&format!("{base}chunked-strings off\n"), "chunked-off");
        for replicated in [true, false] {
            let has = |inv: &Inventory| {
                node_tuning_args(inv, replicated)
                    .iter()
                    .any(|a| a == "--chunked-strings")
            };
            assert!(has(&default) && has(&on));
            assert!(!has(&off));
        }
    }

    /// ADR-0057 D5: every data seat, master and replica alike, may create a
    /// consumer group unless the inventory says `stream-groups off`. On by
    /// default from the release after the one that introduced groups.
    #[test]
    fn stream_groups_reach_every_data_seat_unless_off() {
        let base = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\npair 10.0.0.1:7001,10.0.0.2:7002\n";
        let default = inv_from(base, "groups-default");
        let on = inv_from(&format!("{base}stream-groups on\n"), "groups-on");
        let off = inv_from(&format!("{base}stream-groups off\n"), "groups-off");
        for replicated in [true, false] {
            let has = |inv: &Inventory| {
                node_tuning_args(inv, replicated)
                    .iter()
                    .any(|a| a == "--stream-groups")
            };
            assert!(has(&default) && has(&on));
            assert!(!has(&off));
        }
    }

    /// BUG-0265: every data seat reserves the co-processor's rows unless the
    /// inventory says `reserve-coproc-rows off`. On by default from the
    /// release after the one that introduced it.
    #[test]
    fn reserve_coproc_rows_reaches_every_data_seat_unless_off() {
        let base = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\npair 10.0.0.1:7001,10.0.0.2:7002\n";
        let default = inv_from(base, "reserve-default");
        let on = inv_from(&format!("{base}reserve-coproc-rows on\n"), "reserve-on");
        let off = inv_from(&format!("{base}reserve-coproc-rows off\n"), "reserve-off");
        for replicated in [true, false] {
            let has = |inv: &Inventory| {
                node_tuning_args(inv, replicated)
                    .iter()
                    .any(|a| a == "--reserve-coproc-rows")
            };
            assert!(has(&default) && has(&on));
            assert!(!has(&off));
        }
    }

    /// The probe reads the `--state` token that `cp_seat_args` writes. They
    /// were two copies of one rule and this pins them to one.
    #[test]
    fn spawn_args_and_the_probe_spell_the_state_dir_identically() {
        for body in [
            "statedir /var/lib/flint\nbins /opt/flint/bin\ncp 10.0.0.1:7500\n\
             pair 10.0.0.1:7001,10.0.0.2:7002\n",
            "statedir /var/lib/flint\nbins /opt/flint/bin\n\
             cp 10.0.0.1:7500\ncp 10.0.0.2:7500\ncp 10.0.0.1:7501\n\
             pair 10.0.0.1:7001,10.0.0.2:7002\n",
        ] {
            let inv = inv_from(body, "agree");
            for i in 0..inv.cp.len() {
                let args = cp_seat_args(&inv, i);
                let at = args
                    .iter()
                    .position(|a| a == "--state")
                    .expect("--state is passed");
                assert_eq!(
                    args[at + 1],
                    cp_seat_state(&inv, i),
                    "cp {} of {}: spawn and probe must spell it the same",
                    i + 1,
                    inv.cp.len()
                );
            }
        }
    }
}

#[cfg(test)]
mod cert_manifest_tests {
    use super::*;
    use std::io::Write;

    /// Write an inventory and parse it, so the test exercises the same path a
    /// fleet does rather than hand-building an Inventory whose fields could
    /// drift away from the parser.
    fn inv_from(body: &str, name: &str) -> Inventory {
        let p = std::env::temp_dir().join(format!("flint-certman-{name}.flint"));
        let mut f = std::fs::File::create(&p).expect("write inventory");
        f.write_all(body.as_bytes()).expect("write inventory");
        parse_inventory(p.to_str().expect("utf8 path"))
    }

    /// THE REGRESSION. A co-processor host must receive the co-processor leaf.
    ///
    /// It did not, for a whole release: push_certs had a case for the mesh
    /// trio (everywhere) and the edge pair (proxy hosts) and none for the
    /// co-processor. flintctl mints the leaf and then spawns the seat with
    /// --internal-cert pointing at a file that was never sent, so the seat
    /// panics at startup and every family command answers -COPROCUNAVAIL.
    /// Found on a 12-host fleet on 2026-08-16; invisible to every local drill,
    /// because on loopback all the seats share one certs dir and the file the
    /// seat wanted happened to be sitting there already.
    #[test]
    fn a_coproc_host_gets_the_coproc_leaf() {
        let inv = inv_from(
            "statedir /var/lib/flint\n\
             bins /opt/flint/bin\n\
             tls on\n\
             ssh-user ec2-user\n\
             cp 10.0.0.1:7500\n\
             pair 10.0.0.2:7001,10.0.0.3:7002\n\
             proxy 0.0.0.0:7379\n\
             proxy-host 10.0.0.4\n\
             coproc VEC. 10.0.0.5:7411\n",
            "coproc",
        );
        let files: Vec<&str> = cert_manifest(&inv, &coproc_runner(&inv, 0))
            .into_iter()
            .map(|(f, _)| f)
            .collect();
        assert!(
            files.contains(&"coproc.crt") && files.contains(&"coproc.key"),
            "a co-processor host must get its leaf; got {files:?}"
        );
        // The KEY must not be world-readable: it is an identity, and the mesh
        // trio next to it already gets this right for int.key.
        let mode = cert_manifest(&inv, &coproc_runner(&inv, 0))
            .into_iter()
            .find(|(f, _)| *f == "coproc.key")
            .map(|(_, m)| m);
        assert_eq!(mode, Some("600"), "the co-processor key must be 600");
    }

    /// ADR-0049 D2: each co-processor seat keeps quantized vectors in its own
    /// directory, so two seats on one host cannot share (and lock each other
    /// out of) one.
    #[test]
    fn each_coproc_seat_gets_its_own_vec_dir() {
        let inv = inv_from(
            "statedir /var/lib/flint\n\
             bins /opt/flint/bin\n\
             cp 10.0.0.1:7500\n\
             pair 10.0.0.2:7001,10.0.0.3:7002\n\
             proxy 0.0.0.0:7379\n\
             coproc VEC. 10.0.0.5:7411\n\
             coproc VEC. 10.0.0.5:7412\n",
            "vecdir",
        );
        let dir = |i| {
            let a = coproc_args(&inv, i);
            let at = a
                .iter()
                .position(|x| x == "--vec-dir")
                .expect("--vec-dir passed");
            a[at + 1].clone()
        };
        assert_eq!(dir(0), "/var/lib/flint/vec-7411");
        assert_eq!(dir(1), "/var/lib/flint/vec-7412");
    }

    /// ops ADR-0050 D2 and BUG-0203: the overall cap reaches the seat only
    /// when the inventory sets it, and every seat is told where to listen.
    #[test]
    fn a_coproc_seat_gets_its_bind_and_the_overall_cap_only_when_set() {
        let base = "statedir /var/lib/flint\n\
                    bins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\n\
                    pair 10.0.0.2:7001,10.0.0.3:7002\n\
                    proxy 0.0.0.0:7379\n\
                    coproc VEC. 127.0.0.1:7411\n";
        let flag = |a: &[String], f: &str| a.iter().position(|x| x == f).map(|i| a[i + 1].clone());
        let off = coproc_args(&inv_from(base, "capoff"), 0);
        assert_eq!(flag(&off, "--bind").as_deref(), Some("127.0.0.1"));
        assert_eq!(flag(&off, "--index-mem-total-bytes"), None);
        let on = coproc_args(
            &inv_from(
                &format!("{base}coproc-index-total-bytes 8589934592\n"),
                "capon",
            ),
            0,
        );
        assert_eq!(
            flag(&on, "--index-mem-total-bytes").as_deref(),
            Some("8589934592")
        );
    }

    /// ADR-0059: vector filters reach every co-processor unless the
    /// inventory says `vec-filters off`, and either way the seat is told, so
    /// rc.84's `flint-vec`, whose own default is off, is told too.
    #[test]
    fn vec_filters_reach_a_coproc_seat_unless_off() {
        let base = "statedir /var/lib/flint\n\
                    bins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\n\
                    pair 10.0.0.2:7001,10.0.0.3:7002\n\
                    proxy 0.0.0.0:7379\n\
                    coproc VEC. 127.0.0.1:7411\n";
        let flags = |extra: &str, tag: &str| -> Vec<String> {
            coproc_args(&inv_from(&format!("{base}{extra}"), tag), 0)
                .into_iter()
                .filter(|a| a.contains("vec-filters"))
                .collect()
        };
        assert_eq!(flags("", "vfdefault"), ["--vec-filters"], "on by default");
        assert_eq!(flags("vec-filters on\n", "vfon"), ["--vec-filters"]);
        assert_eq!(flags("vec-filters off\n", "vfoff"), ["--no-vec-filters"]);
    }

    /// ADR-0060: `coproc-ft on` gives each `VEC.` seat `--ft`, and every
    /// proxy an `FT.` family on the same seats in the same order; off, as by
    /// default, neither.
    #[test]
    fn coproc_ft_turns_on_ft_create_and_ft_is_routed_either_way() {
        let base = "statedir /var/lib/flint\n\
                    bins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\n\
                    pair 10.0.0.2:7001,10.0.0.3:7002\n\
                    proxy 0.0.0.0:7379\n\
                    coproc VEC. 127.0.0.1:7411\n\
                    coproc VEC. 127.0.0.1:7412\n";
        let off = inv_from(base, "ftoff");
        assert!(!coproc_args(&off, 0).iter().any(|a| a == "--ft"));
        // Routed while off, so an index made while it was on can still be
        // written and dropped, and its guarded prefixes never strand.
        assert_eq!(
            families_arg(&off).as_deref(),
            Some("VEC.=127.0.0.1:7411,127.0.0.1:7412;FT.=127.0.0.1:7411,127.0.0.1:7412")
        );
        let on = inv_from(&format!("{base}coproc-ft on\n"), "fton");
        assert!(coproc_args(&on, 0).iter().any(|a| a == "--ft"));
        assert_eq!(
            families_arg(&on).as_deref(),
            Some("VEC.=127.0.0.1:7411,127.0.0.1:7412;FT.=127.0.0.1:7411,127.0.0.1:7412")
        );
    }

    /// BUG-0227: `start` decides a co-processor is running by an exact token of
    /// its argv, so that token has to be one `coproc_args` puts there. The
    /// seat name was not: a live seat read as dead, `start` died beside it,
    /// and under flint-supervise that left the proxies and the controller
    /// unsupervised every minute.
    #[test]
    fn start_finds_a_running_coproc_by_a_token_its_argv_carries() {
        let inv = inv_from(
            "statedir /var/lib/flint\n\
             bins /opt/flint/bin\n\
             cp 10.0.0.1:7500\n\
             pair 10.0.0.2:7001,10.0.0.3:7002\n\
             proxy 0.0.0.0:7379\n\
             coproc VEC. 127.0.0.1:7420\n",
            "alive",
        );
        let ps = format!(
            "4242 /opt/flint/bin/flint-vec {}\n",
            coproc_args(&inv, 0).join(" ")
        );
        assert_eq!(
            pids_in_ps(&ps, "flint-vec", &coproc_vec_dir(&inv, 0), None),
            vec![4242]
        );
        assert!(
            pids_in_ps(&ps, "flint-vec", &coproc_seat_name(&inv, 0), None).is_empty(),
            "the seat name is not an argv token; probing with it is the defect"
        );
    }

    /// BUG-0226: the co-processor dials the edge back, so it trusts what every
    /// other edge dialler trusts: `edge-trust` when declared, else the
    /// internal CA. It was handed the internal CA always.
    #[test]
    fn a_coproc_seat_trusts_the_edge_the_inventory_names() {
        let base = "statedir /var/lib/flint\n\
                    bins /opt/flint/bin\n\
                    tls on\n\
                    client-tls on\n\
                    cp 10.0.0.1:7500\n\
                    pair 10.0.0.2:7001,10.0.0.3:7002\n\
                    proxy 0.0.0.0:7379\n\
                    coproc VEC. 127.0.0.1:7420\n";
        let flag = |a: &[String], f: &str| a.iter().position(|x| x == f).map(|i| a[i + 1].clone());
        let own = coproc_args(&inv_from(base, "edgeown"), 0);
        assert_eq!(
            flag(&own, "--edge-ca").as_deref(),
            Some("/var/lib/flint/certs/ca.crt")
        );
        let public = coproc_args(
            &inv_from(
                &format!("{base}edge-trust /etc/pki/tls/certs/ca-bundle.crt\n"),
                "edgepub",
            ),
            0,
        );
        assert_eq!(
            flag(&public, "--edge-ca").as_deref(),
            Some("/etc/pki/tls/certs/ca-bundle.crt")
        );
        assert!(public.iter().any(|a| a == "--client-tls"));
    }

    /// ops ADR-0050 D2: the agent is told every co-processor, and a fleet
    /// without one passes it nothing.
    #[test]
    fn the_agent_is_told_each_coproc_and_nothing_without_one() {
        let base = "statedir /var/lib/flint\n\
                    bins /opt/flint/bin\n\
                    cp 10.0.0.1:7500\n\
                    pair 10.0.0.2:7001,10.0.0.3:7002\n\
                    proxy 0.0.0.0:7379\n\
                    agent 127.0.0.1:9464\n";
        let coprocs = |a: &[String]| {
            a.windows(2)
                .filter(|w| w[0] == "--coproc")
                .map(|w| w[1].clone())
                .collect::<Vec<_>>()
        };
        let none = agent_args(&inv_from(base, "agentnocoproc")).expect("an agent line");
        assert!(coprocs(&none).is_empty());
        let one = agent_args(&inv_from(
            &format!("{base}coproc VEC. 127.0.0.1:7420\n"),
            "agentcoproc",
        ))
        .expect("an agent line");
        assert_eq!(coprocs(&one), vec!["127.0.0.1:7420".to_string()]);
    }

    /// ...and ONLY a co-processor host. The leaf is server-auth only by design
    /// (ADR-0010 D2) precisely so a co-processor cannot dial the mesh as a
    /// peer; shipping it to every host would quietly hand that isolation away
    /// while every test still passed.
    #[test]
    fn other_hosts_do_not_get_the_coproc_leaf() {
        let inv = inv_from(
            "statedir /var/lib/flint\n\
             bins /opt/flint/bin\n\
             tls on\n\
             ssh-user ec2-user\n\
             cp 10.0.0.1:7500\n\
             pair 10.0.0.2:7001,10.0.0.3:7002\n\
             proxy 0.0.0.0:7379\n\
             proxy-host 10.0.0.4\n\
             coproc VEC. 10.0.0.5:7411\n",
            "other",
        );
        for addr in ["10.0.0.1:7500", "10.0.0.2:7001", "10.0.0.4:7379"] {
            let files: Vec<&str> = cert_manifest(&inv, &runner_for(&inv, addr))
                .into_iter()
                .map(|(f, _)| f)
                .collect();
            assert!(
                !files.contains(&"coproc.key"),
                "{addr} must NOT hold the co-processor leaf; got {files:?}"
            );
            // Positive control: the same call DOES return the mesh trio, so a
            // vacuously-empty manifest cannot make the assertion above pass.
            assert!(
                files.contains(&"int.key"),
                "{addr} should still get the mesh leaf; got {files:?}"
            );
        }
    }

    /// A fleet with no co-processor is unchanged — the manifest is exactly the
    /// mesh trio, so this fix cannot have widened what an ordinary host holds.
    #[test]
    fn a_fleet_without_a_coproc_ships_only_the_mesh_trio() {
        let inv = inv_from(
            "statedir /var/lib/flint\n\
             bins /opt/flint/bin\n\
             tls on\n\
             ssh-user ec2-user\n\
             cp 10.0.0.1:7500\n\
             pair 10.0.0.2:7001,10.0.0.3:7002\n\
             proxy 0.0.0.0:7379\n\
             proxy-host 10.0.0.4\n",
            "nocoproc",
        );
        let files: Vec<&str> = cert_manifest(&inv, &runner_for(&inv, "10.0.0.4:7379"))
            .into_iter()
            .map(|(f, _)| f)
            .collect();
        assert_eq!(files, vec!["ca.crt", "int.crt", "int.key"]);
    }
}

#[cfg(test)]
mod ops_0027_tests {
    use super::*;

    fn ev(at: u64, kind: &str, subject: &str) -> String {
        format!(
            "{{\"at_ms\":{at},\"actor\":\"controller:ctl\",\"kind\":\"{kind}\",\
             \"subject\":\"{subject}\",\"cause\":\"master unreachable, confirmed\"}}"
        )
    }

    fn expect_g(subject: &str) -> ExpectedTransition<'static> {
        ExpectedTransition {
            kind: "Detected",
            subject: subject.to_string(),
        }
    }

    fn scan(lines: &[String], since: u64, x: Option<&ExpectedTransition>) -> Result<(), String> {
        scan_journal(
            lines.iter().map(|s| s.as_str()),
            since,
            MASTER_PHASE_DISALLOWED,
            x,
        )
    }

    // THE BUG: the roll takes pair 0's master down, the controller journals
    // Detected for g0, and the upgrade aborted on its own doing.
    #[test]
    fn the_rolls_own_detected_is_expected() {
        let x = expect_g("g0");
        assert!(
            scan(&[ev(150, "Detected", "g0")], 50, Some(&x)).is_ok(),
            "the transition this roll caused must not abort it"
        );
    }

    // THE REGRESSION THE FIRST FIX SHIPPED WITH. A second window opened after
    // the seat was stopped, and under load the DRAIN makes the master
    // unreachable before that -- so the real occurrence fell in the gap and
    // aborted anyway. Any event inside the phase window counts, however early.
    #[test]
    fn a_detected_during_the_drain_is_still_the_rolls_own() {
        let x = expect_g("g0");
        assert!(
            scan(&[ev(51, "Detected", "g0")], 50, Some(&x)).is_ok(),
            "the transient begins at the demote, not at the kill"
        );
    }

    // EVERY ONE OF THESE MUST STILL ABORT. A widened exemption is invisible in
    // a green roll -- it shows only as a real failover being swallowed -- so
    // these are the assertions that protect the guard.
    #[test]
    fn another_pair_failing_over_still_aborts() {
        let x = expect_g("g0");
        assert!(
            scan(&[ev(150, "Detected", "g1")], 50, Some(&x)).is_err(),
            "g1 failing over while g0 is rolled is the race the gate exists for"
        );
    }

    #[test]
    fn other_disallowed_kinds_are_never_excused() {
        let x = expect_g("g0");
        for kind in ["SelfFenced", "SpareRestored"] {
            assert!(
                scan(&[ev(150, kind, "g0")], 50, Some(&x)).is_err(),
                "{kind} is not something the roll causes, so it stays fatal"
            );
        }
    }

    #[test]
    fn without_an_expectation_nothing_is_excused() {
        assert!(
            scan(&[ev(150, "Detected", "g0")], 50, None).is_err(),
            "the replica phase and the pre-roll gate must not inherit the exemption"
        );
    }

    // The window is the SCAN's, and it is still a window: an event from before
    // this pair's phase is another phase's business and is not read at all.
    #[test]
    fn events_before_the_phase_window_are_not_read() {
        let x = expect_g("g1");
        assert!(
            scan(&[ev(10, "SelfFenced", "g1")], 50, Some(&x)).is_ok(),
            "a fatal kind BEFORE the window must be skipped by the window, not excused \
             by the exemption -- if this fails the filter is broken"
        );
    }

    // The abort message is evidence, not surprise. Working out why an
    // exemption had not applied once meant converting an epoch by hand out of
    // the payload; an untested diagnostic rots silently, so assert it carries
    // the numbers a reader needs.
    #[test]
    fn the_abort_message_says_what_was_expected_and_when() {
        let x = expect_g("g0");
        let err = scan(&[ev(150, "Detected", "g1")], 50, Some(&x)).expect_err("must abort");
        for needle in ["Detected", "g0", "at_ms >= 50", "at_ms 150"] {
            assert!(
                err.contains(needle),
                "abort message is missing {needle:?}: {err}"
            );
        }
    }

    // POSITIVE CONTROL for the harness: if `ev` stopped producing a line the
    // scanner recognises, every assertion above would pass by matching
    // nothing, and this file would report a guard it never tested.
    #[test]
    fn the_fixture_is_actually_seen_by_the_scanner() {
        let err = scan(&[ev(150, "Detected", "g0")], 50, None).expect_err("fixture must trip");
        assert!(
            err.contains("Detected") && err.contains("g0"),
            "the scanner reported something else entirely: {err}"
        );
    }

    // And that at_ms parses: a fixture whose timestamp never parses reads as
    // 0, lands before every since_ms, and is skipped -- which would make the
    // window tests above vacuous.
    #[test]
    fn the_fixtures_timestamp_is_parsed() {
        assert!(
            scan(&[ev(150, "Detected", "g0")], 200, None).is_ok(),
            "an event at 150 must be skipped when since_ms is 200; if this \
             fails the at_ms parse is broken and the window tests prove nothing"
        );
    }
}

/// BUG-0062's observability half. The old failure text was a single string for
/// two different states, so a soak reported "never reconverged" for a seat that
/// had exited — and the investigation went to lag numbers, which were fine,
/// before anyone opened the seat log where the answer was.
#[cfg(test)]
mod reconverge_message_tests {
    use super::human_unknown;

    /// BUG-0095. The sentinel is a WIRE convention, and this is where it stops
    /// being one. A person reading `flintctl status` sees a table, and
    /// `seq_lag -1` in a table reads as a quantity.
    #[test]
    fn the_wire_sentinel_becomes_a_word_for_a_person() {
        assert_eq!(human_unknown("-1"), "none");
        // Everything else passes through untouched -- including values that
        // merely CONTAIN the sentinel's characters, and the zero that must
        // never be confused with it.
        for v in ["0", "1", "-10", "-1.0", "12", "", "none", "-11"] {
            assert_eq!(
                human_unknown(v),
                v,
                "only the exact sentinel is translated; `{v}` is a reading"
            );
        }
    }

    use super::reconverge_failure;

    /// The distinction the old message could not make.
    #[test]
    fn a_dead_replica_and_a_lagging_one_do_not_read_alike() {
        let dead = reconverge_failure("10.0.0.1:7001", "10.0.0.2:7002", None, "12", "900");
        let slow = reconverge_failure("10.0.0.1:7001", "10.0.0.2:7002", Some("41"), "12", "900");
        assert_ne!(dead, slow);
        assert!(dead.contains("IS NOT ANSWERING"), "{dead}");
        assert!(slow.contains("falling behind, not dead"), "{slow}");
    }

    /// A dead seat must send the reader to the log that names the cause, since
    /// that is the step nobody took.
    #[test]
    fn the_dead_branch_points_at_the_seats_own_log() {
        let m = reconverge_failure("a:1", "b:2", None, "5", "700");
        assert!(m.contains("that seat's own log"), "{m}");
        assert!(
            m.contains("purged WAL"),
            "the two known causes should be named so the reader knows what to grep: {m}"
        );
    }

    /// The lagging branch must carry the MAGNITUDE. "Behind" is not actionable;
    /// "behind by 12 sequences" and "behind by 900ms" are.
    #[test]
    fn the_live_branch_carries_the_numbers() {
        let m = reconverge_failure("a:1", "b:2", Some("41"), "12", "900");
        for needle in ["last_applied=41", "seq_lag=12", "lag_ms=900"] {
            assert!(m.contains(needle), "missing {needle} in: {m}");
        }
    }

    /// Both branches must still name the pair, which is what makes the message
    /// greppable in a multi-pair fleet's log.
    #[test]
    fn both_branches_name_the_addresses() {
        for m in [
            reconverge_failure("a:1", "b:2", None, "?", "?"),
            reconverge_failure("a:1", "b:2", Some("9"), "?", "?"),
        ] {
            assert!(m.contains("a:1") && m.contains("b:2"), "{m}");
        }
    }
}

#[cfg(test)]
mod tls_guard_tests {
    use super::{Inventory, bootstrap_would_be_plaintext};

    fn inv(tls: bool, disposable: bool) -> Inventory {
        Inventory {
            tls,
            disposable,
            ..Default::default()
        }
    }

    #[test]
    fn only_a_real_fleet_without_tls_is_refused() {
        // The defect: `tls` is a bool defaulting to false, so omitting one
        // line from a hand-written inventory produced a plaintext mesh while
        // docs/security.md said there was no plaintext hop to turn off.
        assert!(bootstrap_would_be_plaintext(
            &inv(false, false),
            "bootstrap"
        ));

        // Every drill in tools/ is this shape -- 88 of them, all declaring
        // `disposable on` and none declaring tls. A guard that caught these
        // would be turned off rather than satisfied.
        assert!(!bootstrap_would_be_plaintext(
            &inv(false, true),
            "bootstrap"
        ));

        assert!(!bootstrap_would_be_plaintext(
            &inv(true, false),
            "bootstrap"
        ));
        assert!(!bootstrap_would_be_plaintext(&inv(true, true), "bootstrap"));

        // Scoped to bootstrap: gating every mutating verb would strand a
        // fleet that predates the guard, because `stop` is mutating too and
        // refusing to stop a plaintext cluster helps nobody.
        for cmd in ["start", "stop", "upgrade", "roll-node", "status"] {
            assert!(
                !bootstrap_would_be_plaintext(&inv(false, false), cmd),
                "{cmd} must not be gated"
            );
        }
    }
}

#[cfg(test)]
mod key_mode_tests {
    use super::harden_key_modes;
    use std::os::unix::fs::PermissionsExt;

    fn mode(p: &std::path::Path) -> u32 {
        std::fs::metadata(p).expect("stat").permissions().mode() & 0o777
    }

    /// The defect was a private key at the umask -- `-rw-r--r--` -- while
    /// docs/security.md said 0600. So the assertion is on the MODE BITS,
    /// starting from a file deliberately created world-readable: a test that
    /// only checked "0600 after" would pass against a umask that happened to
    /// be 077 on the machine running it, and prove nothing on the machines
    /// where it matters.
    #[test]
    fn every_private_key_ends_at_0600_and_certs_stay_readable() {
        let d = std::env::temp_dir().join(format!("flint-keymode-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).expect("temp dir");
        for (name, m) in [
            ("ca.key", 0o644),
            ("int.key", 0o644),
            ("edge.key", 0o600),
            ("ca.crt", 0o644),
        ] {
            let f = d.join(name);
            std::fs::write(&f, b"x").expect("write");
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(m)).expect("chmod");
        }
        assert_eq!(mode(&d.join("ca.key")), 0o644, "precondition: starts open");

        harden_key_modes(d.to_str().expect("utf-8 temp path"));

        // ca.key is the one that was never covered even on a fleet: it is
        // deliberately absent from cert_manifest, so push_certs never carried
        // a mode to it, on any deployment shape.
        assert_eq!(mode(&d.join("ca.key")), 0o600);
        assert_eq!(mode(&d.join("int.key")), 0o600);
        assert_eq!(
            mode(&d.join("edge.key")),
            0o600,
            "already-tight stays tight"
        );
        // Certificates are public by nature and several readers expect them.
        assert_eq!(mode(&d.join("ca.crt")), 0o644, "certs must NOT be clamped");
        assert_eq!(mode(&d), 0o700, "the directory itself, not just the files");

        std::fs::remove_dir_all(&d).expect("cleanup");
    }
}

#[cfg(test)]
mod node_env_tests {
    use super::SEAT_ENV_NAMES;

    /// THE LIST IS A SNAPSHOT OF ANOTHER CRATE, so something has to notice
    /// when that crate moves. flintctl does not link `flint-storage` or
    /// `flint-server` -- it spawns them -- so this reads their SOURCE.
    ///
    /// A source scan is a weak instrument and it is used deliberately: the
    /// alternative is a stale list that warns about a real knob (training the
    /// operator to ignore the warning) or stays quiet about a typo (the
    /// failure this exists to catch). Both are silent; a failing test is not.
    #[test]
    fn node_env_names_match_the_seat() {
        use std::collections::BTreeSet;
        let mut found: BTreeSet<String> = BTreeSet::new();
        for rel in ["../flint-storage/src", "../flint-server/src"] {
            // CARGO_MANIFEST_DIR is the CRATE root, not its src. The first
            // version joined "src" first and resolved to
            // crates/flint-ctl/flint-storage/src, which does not exist -- the
            // scan read nothing and the capability assert below caught it on
            // the first run, which is the only reason it is not still wrong.
            let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(rel);
            let dir = dir.canonicalize().unwrap_or(dir);
            let mut stack = vec![dir];
            while let Some(d) = stack.pop() {
                let Ok(rd) = std::fs::read_dir(&d) else {
                    continue;
                };
                for e in rd.flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        stack.push(p);
                        continue;
                    }
                    if p.extension().is_none_or(|x| x != "rs") {
                        continue;
                    }
                    let Ok(src) = std::fs::read_to_string(&p) else {
                        continue;
                    };
                    let mut rest = src.as_str();
                    while let Some(i) = rest.find("\"FLINT_") {
                        rest = &rest[i + 1..];
                        if let Some(end) = rest.find('"') {
                            let name = &rest[..end];
                            if name
                                .chars()
                                .all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit())
                            {
                                found.insert(name.to_string());
                            }
                        }
                    }
                }
            }
        }
        // CAPABILITY: a scan that finds nothing would certify any list.
        assert!(
            found.len() >= 8,
            "the source scan found only {found:?} -- it is reading the wrong \
             directories, and would certify any list"
        );
        let listed: BTreeSet<String> = SEAT_ENV_NAMES.iter().map(|s| s.to_string()).collect();
        let missing: Vec<&String> = found.difference(&listed).collect();
        let extra: Vec<&String> = listed.difference(&found).collect();
        assert!(
            missing.is_empty(),
            "a seat reads these and SEAT_ENV_NAMES does not list them, so \
             flintctl would warn about a real knob: {missing:?}"
        );
        assert!(
            extra.is_empty(),
            "SEAT_ENV_NAMES lists these and no seat reads them, so a typo of \
             one would pass unwarned: {extra:?}"
        );
    }
}

#[cfg(test)]
mod build_read_tests {
    use super::field_from_reply;
    use flint_resp::Value;

    fn bulk(s: &str) -> Value {
        Value::Bulk(Some(s.as_bytes().to_vec()))
    }

    /// The happy path, and the only one the old code got right.
    #[test]
    fn a_named_field_is_returned() {
        let r = bulk("role:proxy\r\nbuild:v0.1.0-rc.67\r\n");
        assert_eq!(
            field_from_reply(&r, "build:")
                .expect("a well-formed bulk reply is not a read failure")
                .as_deref(),
            Some("v0.1.0-rc.67")
        );
    }

    /// BUG-0083's core distinction. The seat ANSWERED and has no such field:
    /// that is `Ok(None)`, a fact about the seat. Every case below is `Err`,
    /// a fact about the READ. The old code returned `None` for all four.
    #[test]
    fn answered_without_the_field_is_not_the_same_as_a_failed_read() {
        let answered = bulk("role:proxy\r\nuptime_ms:12\r\n");
        assert_eq!(field_from_reply(&answered, "build:"), Ok(None));

        // -NOAUTH: the seat replied, and refused.
        let refused = Value::Error("NOAUTH admin token required for this command".into());
        let e = field_from_reply(&refused, "build:")
            .expect_err("an error reply must not be reported as a seat naming no build");
        assert!(
            e.contains("NOAUTH"),
            "the refusal must survive into the message: {e}"
        );

        // A reply of an unexpected shape is also not "no build".
        for odd in [Value::Integer(1), Value::Bulk(None), Value::Array(None)] {
            assert!(
                field_from_reply(&odd, "build:").is_err(),
                "{odd:?} must not be reported as a seat naming no build"
            );
        }
    }

    /// The property the fix exists for, stated as one assertion: no failure
    /// may be indistinguishable from `Ok(None)`. This is the test that fails
    /// against the pre-BUG-0083 code, where every arm collapsed to `None`.
    #[test]
    fn no_failure_is_reported_as_a_seat_naming_no_field() {
        let answered_no_field = field_from_reply(&bulk("role:proxy\r\n"), "build:");
        assert_eq!(answered_no_field, Ok(None));

        let failures = [
            Value::Error("NOAUTH admin token required".into()),
            Value::Integer(0),
            Value::Bulk(None),
        ];
        for f in &failures {
            assert_ne!(
                field_from_reply(f, "build:"),
                answered_no_field,
                "{f:?} is indistinguishable from a seat that named no build -- \
                 this is exactly BUG-0083, where roll_edge aborted a completed \
                 roll and the log could not say why"
            );
        }
    }
}

#[cfg(test)]
mod no_master_message_tests {
    use super::*;

    /// FOUND BY THE M2 SOAK AT KILL 449. `restart-node` panicked with "pair 0
    /// has no reachable master" while `status`, moments later, reported
    /// `172.31.78.236:7002 master epoch (0,214)`. There WAS a master; it was
    /// mid-transition when the question was asked.
    ///
    /// The panic named a CONCLUSION and nothing it observed, so it read as
    /// "this pair is gone" when the truth was "you asked during a failover".
    /// This pins the difference: every member appears, with what it answered.
    #[test]
    fn the_refusal_names_every_member_and_what_it_answered() {
        let members = vec!["10.0.0.1:7001".to_string(), "10.0.0.2:7002".to_string()];
        let roles = vec![None, Some("replica".to_string())];
        let m = no_master_message(&members, &roles, "pair 0");

        assert!(
            m.contains("10.0.0.1:7001  role: <unreadable>"),
            "a member we could not reach must say so, not vanish: {m}"
        );
        assert!(
            m.contains("10.0.0.2:7002  role: replica"),
            "a member that answered must show WHAT it answered: {m}"
        );
        // The remedy, because a refusal an operator cannot act on is a panic
        // with better grammar.
        assert!(m.contains("re-running is the right response"), "{m}");
        assert!(m.contains("NOT the same as the pair"), "{m}");
    }

    /// The budget is in the text, so the reader knows how long it waited
    /// rather than assuming it asked once -- which is what it used to do.
    #[test]
    fn the_refusal_states_how_long_it_waited() {
        let m = no_master_message(&["a:1".to_string()], &[None], "pair 7");
        assert!(
            m.contains("pair 7 has no reachable master after 10s"),
            "{m}"
        );
    }
}

#[cfg(test)]
mod stall_seat_tests {
    use super::{local_stall_seat, signal_pids};
    use std::process::Command;
    use std::time::{Duration, Instant};

    /// A process's state letter from ps: `T` is stopped, anything else is not.
    fn state_of(pid: u32) -> String {
        let out = Command::new("ps")
            .args(["-o", "state=", "-p", &pid.to_string()])
            .output()
            .expect("ps");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// Poll rather than sleep a fixed interval. Signal delivery is prompt but
    /// not instantaneous, and a fixed sleep here would be exactly the kind of
    /// timing-sensitive assertion that produces a drill nobody trusts.
    fn wait_until(pid: u32, stopped: bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if state_of(pid).starts_with('T') == stopped {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    #[test]
    fn a_stopped_process_is_really_stopped_and_really_resumes() {
        let mut child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        assert!(wait_until(pid, false), "the child should start out running");

        signal_pids(&[pid], "-STOP");
        assert!(
            wait_until(pid, true),
            "after -STOP the child should be in state T, was {:?}",
            state_of(pid)
        );

        // The half that matters. A freeze nobody can undo is worse than a
        // kill: the process keeps its port and stays in ps, so anything that
        // checks liveness by looking calls it healthy.
        signal_pids(&[pid], "-CONT");
        assert!(
            wait_until(pid, false),
            "after -CONT the child should be running again, was {:?}",
            state_of(pid)
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn an_unbounded_freeze_is_refused() {
        // 0 and "longer than the cap" are the two shapes that would leave a
        // seat stopped for as long as anyone forgot about it.
        for ms in [0u64, 60_001, u64::MAX] {
            let e = local_stall_seat("node-7001", "flint-server", "/nowhere/node-7001", ms)
                .expect_err("an out-of-range stall must be refused");
            assert!(e.contains("unbounded freeze"), "{e}");
        }
    }

    /// The positive control for the verification itself: a running process
    /// that was never signalled must be reported as NOT stopped. Without this,
    /// a `wait_all_stopped` that returned Ok unconditionally would pass every
    /// other test in this module.
    #[test]
    fn the_stop_check_can_actually_fail() {
        let mut child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        let laggards = super::wait_all_stopped(&[pid], Duration::from_millis(200))
            .expect_err("a running process must not be reported as stopped");
        assert_eq!(laggards, vec![pid]);
        // And it flips once the process really is stopped.
        signal_pids(&[pid], "-STOP");
        assert!(super::wait_all_stopped(&[pid], Duration::from_secs(5)).is_ok());
        signal_pids(&[pid], "-CONT");
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn a_stall_that_found_no_process_is_an_error_not_a_success() {
        // BUG-0126 in one assertion: the failure was reporting a stall that
        // never happened. Silence here would reproduce it exactly.
        let e = local_stall_seat("node-7001", "flint-server", "/nowhere/node-7001", 50)
            .expect_err("stalling a seat that is not running must fail");
        assert!(
            e.contains("refusing to report a stall that did not happen"),
            "{e}"
        );
    }
}

/// BUG-0128. Where the fleet admin token comes from when the inventory has
/// none.
///
/// The network branch is the drill's job (`tools/admin_gated_proxy_drill.sh`
/// stands up a gated fleet, strips the inventory line and rolls it). These
/// pin the two decisions that are made BEFORE any dial, plus the one that
/// matters most and is the easiest for a later refactor to erase: a CP that
/// could not be asked is an ERROR, not "there is no token".
#[cfg(test)]
mod admin_token_tests {
    use super::*;

    fn inv_from(body: &str, tag: &str) -> Inventory {
        let dir = std::env::temp_dir().join(format!("flint-admtok-{}-{tag}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmpdir");
        let path = dir.join("inv.flint");
        std::fs::write(&path, body).expect("write inventory");
        parse_inventory(path.to_str().expect("utf8 path"))
    }

    /// The inventory's own token short-circuits, and the proof is that the CP
    /// here is a port nothing listens on: a lookup would return `Err`, so
    /// `Ok(Some(..))` can only mean it never dialled.
    #[test]
    fn an_inventory_token_is_used_without_asking_the_cp() {
        let inv = inv_from(
            "statedir /tmp/flint-admtok-a\n\
             cp 127.0.0.1:1\n\
             admin-token from-the-inventory\n\
             pair 127.0.0.1:7001,127.0.0.1:7002\n",
            "a",
        );
        assert_eq!(
            admin_token(&inv),
            Ok(Some("from-the-inventory".to_string())),
            "the inventory's token must be used as-is"
        );
    }

    /// A CP is always there to ask, so `admin_token` never has to invent an
    /// answer for a fleet without one.
    ///
    /// Pinned because the function relies on it — `call_cp` indexes
    /// `inv.cp[0]` — and because the alternative it replaced was a guard
    /// returning `Ok(None)`, which would have told a caller "this fleet has
    /// no admin token" about a fleet whose configuration cannot exist. If the
    /// parser is ever relaxed to allow a proxy-only inventory, this fails and
    /// `admin_token` needs the branch back.
    #[test]
    fn an_inventory_with_no_cp_line_is_refused_by_the_parser() {
        let dir = std::env::temp_dir().join(format!("flint-admtok-{}-b", std::process::id()));
        std::fs::create_dir_all(&dir).expect("tmpdir");
        let path = dir.join("inv.flint");
        std::fs::write(
            &path,
            "statedir /tmp/flint-admtok-b\n\
             pair 127.0.0.1:7001,127.0.0.1:7002\n",
        )
        .expect("write inventory");
        let p = path.to_str().expect("utf8 path").to_string();
        let got = std::panic::catch_unwind(move || parse_inventory(&p));
        assert!(
            got.is_err(),
            "parse_inventory accepted an inventory with no cp line; \
             admin_token's debug_assert and call_cp's cp[0] both rest on it"
        );
    }

    /// A CP that cannot be reached must NOT come back as `Ok(None)`.
    ///
    /// ADR-0028 O4, and the whole reason this function returns three things.
    /// `Ok(None)` means "this fleet has no admin token", and a caller acts on
    /// it by presenting nothing — which is right for an ungated fleet and, on
    /// a gated one, produces a `-NOAUTH` whose message would then blame the
    /// proxy for a lookup that never happened. Collapsing these two is
    /// exactly the shape of the bug this function was written for.
    #[test]
    fn a_control_plane_that_cannot_be_asked_is_an_error() {
        // Port 1 refuses immediately, and a ONE-seat CP has nothing to
        // rotate to, so `call_cp` returns on the first attempt: this test
        // costs no wall-clock. That is also the measurement the doc comment
        // on `admin_token` cites for the single-seat case.
        let inv = inv_from(
            "statedir /tmp/flint-admtok-c\n\
             cp 127.0.0.1:1\n\
             pair 127.0.0.1:7001,127.0.0.1:7002\n",
            "c",
        );
        let got = admin_token(&inv);
        assert!(
            matches!(got, Err(ref e) if e.contains("CPADMINTOKEN")),
            "an unreachable CP must be an error naming the command, got {got:?}"
        );
    }
}

/// ADR-0043's refusal table. The gate exists to tell "nothing is wrong" from
/// "nothing is arriving", so every test below is a surface that a check
/// looking only for red would have passed.
#[cfg(test)]
mod adr_0043_surface_tests {
    use super::*;

    const NOW: u64 = 1_700_000_000_000;
    const BUDGET: u64 = 15_000;
    /// A phase long enough that a sweep is REQUIRED to have landed inside it.
    const SINCE_LONG: u64 = NOW - 10_000;
    /// A phase shorter than the agent's sweep interval, where one is not.
    const SINCE_SHORT: u64 = NOW - 2_000;

    /// A healthy exposition: two seats up, a sweep that just completed.
    fn healthy(at_ms: u64, stale: u8) -> String {
        format!(
            "# HELP flint_node_up whether the seat answered\n\
             # TYPE flint_node_up gauge\n\
             flint_node_up{{node=\"127.0.0.1:6920\",pair=\"0\"}} 1\n\
             flint_node_up{{node=\"127.0.0.1:6921\",pair=\"0\"}} 1\n\
             flint_agent_sweep_completed_at_ms {at_ms}\n\
             flint_agent_sweep_stale {stale}\n"
        )
    }

    fn seats() -> Vec<&'static str> {
        vec!["127.0.0.1:6920", "127.0.0.1:6921"]
    }

    /// POSITIVE CONTROL. Every refusal below is satisfied by a function that
    /// refuses everything, so one surface has to be allowed through.
    #[test]
    fn a_fresh_dimensioned_surface_gates() {
        match scan_surface(&healthy(NOW - 900, 0), &seats(), SINCE_LONG, NOW, BUDGET) {
            Ok(Surface::Verified {
                age_ms,
                seats,
                swept_in_window,
            }) => {
                assert_eq!(age_ms, 900);
                assert_eq!(seats, 2);
                assert!(swept_in_window, "a sweep landed inside this phase");
            }
            other => panic!("refused a healthy surface: {:?}", other.err()),
        }
    }

    /// THE CASE THE WHOLE ADR IS ABOUT. 200 OK, no red, nothing there.
    #[test]
    fn an_empty_body_is_not_a_quiet_fleet() {
        let e = scan_surface("   \n", &seats(), SINCE_LONG, NOW, BUDGET)
            .expect_err("empty body must refuse");
        assert!(e.contains("EMPTY"), "{e}");
    }

    /// A missing staleness flag must not read as "not stale" -- that is the
    /// absence-is-zero error one level up from what it guards.
    #[test]
    fn a_surface_that_cannot_say_whether_it_is_current_is_refused() {
        let body = healthy(NOW - 900, 0).replace("flint_agent_sweep_stale 0\n", "");
        let e = scan_surface(&body, &seats(), SINCE_LONG, NOW, BUDGET)
            .expect_err("no stale flag must refuse");
        assert!(e.contains("flint_agent_sweep_stale"), "{e}");
    }

    /// OPS-0214 exactly: the port answers, the body is last sweep's.
    #[test]
    fn a_surface_serving_an_earlier_sweep_is_refused() {
        let e = scan_surface(&healthy(NOW - 900, 1), &seats(), SINCE_LONG, NOW, BUDGET)
            .expect_err("stale=1 must refuse");
        assert!(e.contains("earlier sweep"), "{e}");
    }

    /// The agent omits the timestamp until a sweep completes (ADR-0041), so
    /// absent means "never reached the fleet", not "age zero".
    #[test]
    fn a_surface_that_has_never_swept_is_refused() {
        let body = healthy(0, 0)
            .lines()
            .filter(|l| !l.starts_with("flint_agent_sweep_completed_at_ms"))
            .collect::<Vec<_>>()
            .join("\n");
        let e = scan_surface(&body, &seats(), SINCE_LONG, NOW, BUDGET)
            .expect_err("no sweep must refuse");
        assert!(e.contains("no sweep has ever reached the fleet"), "{e}");
    }

    #[test]
    fn a_surface_older_than_the_budget_is_refused() {
        let e = scan_surface(
            &healthy(NOW - BUDGET - 1, 0),
            &seats(),
            SINCE_LONG,
            NOW,
            BUDGET,
        )
        .expect_err("stale beyond budget must refuse");
        assert!(e.contains("stale"), "{e}");
    }

    /// A clock skew large enough to make `now - at` underflow would make the
    /// freshness check pass forever, which is a check that cannot fail.
    #[test]
    fn a_timestamp_in_the_future_is_refused_rather_than_read_as_fresh() {
        let e = scan_surface(
            &healthy(NOW + BUDGET + 1, 0),
            &seats(),
            SINCE_LONG,
            NOW,
            BUDGET,
        )
        .expect_err("a future sweep must refuse");
        assert!(e.contains("FUTURE"), "{e}");
    }

    /// Fresh, current, and about somebody else's fleet -- or about half of
    /// ours. The seat that vanished is the one worth naming.
    #[test]
    fn a_surface_missing_one_of_our_seats_is_refused_and_names_it() {
        let body = healthy(NOW - 900, 0)
            .replace("flint_node_up{node=\"127.0.0.1:6921\",pair=\"0\"} 1\n", "");
        let e = scan_surface(&body, &seats(), SINCE_LONG, NOW, BUDGET)
            .expect_err("a missing seat must refuse");
        assert!(e.contains("127.0.0.1:6921"), "{e}");
        assert!(
            !e.contains("127.0.0.1:6920"),
            "it named the seat that IS there: {e}"
        );
    }

    /// A SERIES IS NOT A PREFIX OF A LINE. `flint_agent_budget_used` is a
    /// prefix of `flint_agent_budget_used_by_kind`, and the drill's own
    /// `build="v2"` count has gone stale twice from exactly this. If `gauge`
    /// matched on prefix, the longer series' value would answer for the
    /// shorter one.
    #[test]
    fn a_longer_series_name_does_not_answer_for_a_shorter_one() {
        let body = format!(
            "flint_agent_sweep_stale_seconds_total 99\n{}",
            healthy(NOW - 900, 0)
        );
        match scan_surface(&body, &seats(), SINCE_LONG, NOW, BUDGET) {
            Ok(Surface::Verified { .. }) => {}
            other => panic!("a longer name was read as the flag: {:?}", other.err()),
        }
        assert_eq!(gauge(&body, "flint_agent_sweep_stale"), Some(0));
    }

    /// THE CLAUSE THE CRITERION ACTUALLY ASKS FOR. A surface that stopped the
    /// instant the phase began is still "fresh" against any budget wider than
    /// the phase -- and every useful budget is wider than the phase.
    #[test]
    fn a_surface_that_stopped_when_the_phase_began_is_refused_though_it_reads_fresh() {
        let frozen = healthy(SINCE_LONG - 1, 0);
        // It really is inside the freshness budget: this is not a staleness
        // refusal wearing a different name.
        const { assert!(NOW - (SINCE_LONG - 1) < BUDGET) };
        let e = scan_surface(&frozen, &seats(), SINCE_LONG, NOW, BUDGET)
            .expect_err("a surface that arrived nothing during the phase must refuse");
        assert!(e.contains("BEFORE this phase began"), "{e}");
    }

    /// And the floor, without which `upgrade --soak-ms 500` would abort on a
    /// surface that is working perfectly.
    #[test]
    fn a_phase_shorter_than_a_sweep_does_not_require_one_inside_it() {
        match scan_surface(
            &healthy(SINCE_SHORT - 500, 0),
            &seats(),
            SINCE_SHORT,
            NOW,
            BUDGET,
        ) {
            Ok(Surface::Verified {
                swept_in_window, ..
            }) => assert!(
                !swept_in_window,
                "no sweep landed in the window; it must not claim one did"
            ),
            other => panic!(
                "a short phase must fall back to freshness: {:?}",
                other.err()
            ),
        }
    }

    /// An inventory with no agent has no surface, and that must be a distinct
    /// answer rather than a pass -- `say_gates` prints it loudly.
    #[test]
    fn no_agent_line_is_not_configured_rather_than_verified() {
        let inv = Inventory {
            agent: None,
            ..Default::default()
        };
        match surface_fresh(&inv, SINCE_LONG, NOW) {
            Ok(Surface::NotConfigured) => {}
            other => panic!("expected NotConfigured, got {:?}", other.err()),
        }
    }
}

#[cfg(test)]
mod cp_dial_tests {
    use super::*;
    use std::io::Write;

    fn inv_from(body: &str, name: &str) -> Inventory {
        let p = std::env::temp_dir().join(format!("flint-cpdial-{name}.flint"));
        let mut f = std::fs::File::create(&p).expect("write inventory");
        f.write_all(body.as_bytes()).expect("write inventory");
        parse_inventory(p.to_str().expect("utf8 path"))
    }

    const SINGLE: &str = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                          cp 0.0.0.0:7500\npair 10.0.0.1:7001,10.0.0.1:7002\n";

    /// With no `cp-host` the line is used exactly as written. This is the
    /// compatibility half of BUG-0138: every co-located fleet, which is every
    /// fleet that exists today, must compose byte for byte what it did before.
    #[test]
    fn no_cp_host_is_the_line_verbatim() {
        let inv = inv_from(SINGLE, "verbatim");
        assert_eq!(cp_dial(&inv, 0), "0.0.0.0:7500");
        assert_eq!(cp_dial_all(&inv), "0.0.0.0:7500");
    }

    /// `cp-host` names the machine and the PORT still comes from the `cp`
    /// line, so the bind port and the dial port cannot drift apart.
    #[test]
    fn cp_host_substitutes_the_host_and_keeps_the_port() {
        let inv = inv_from(&format!("{SINGLE}cp-host 10.0.0.9\n"), "substitute");
        assert_eq!(cp_dial(&inv, 0), "10.0.0.9:7500");
    }

    /// Positional with the `cp` lines, like `proxy-host`, and a seat with no
    /// `cp-host` of its own keeps its own line rather than borrowing another's.
    #[test]
    fn cp_host_is_positional_and_partial() {
        let body = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                    cp 0.0.0.0:7500\ncp 0.0.0.0:7501\ncp 10.0.0.3:7502\n\
                    cp-host 10.0.0.1\ncp-host 10.0.0.2\n\
                    pair 10.0.0.1:7001,10.0.0.1:7002\n";
        let inv = inv_from(body, "positional");
        assert_eq!(
            cp_dial_all(&inv),
            "10.0.0.1:7500,10.0.0.2:7501,10.0.0.3:7502"
        );
    }

    /// THE REGRESSION for BUG-0139. `cp-host` states which machine runs the
    /// seat, so PLACEMENT has to move with it. It did not: placement derived
    /// the host from the `cp` line, and for the wildcard that makes `cp-host`
    /// necessary in the first place that always resolves LOCAL. The result
    /// was a key whose meaning the code did not honour — the CP spawned on
    /// the orchestrator while every seat was told to dial somewhere else.
    #[test]
    fn cp_host_moves_placement_and_dial_together() {
        let inv = inv_from(
            &format!("{SINGLE}ssh-user ec2-user\ncp-host 10.0.0.9\n"),
            "place",
        );
        assert_eq!(cp_dial(&inv, 0), "10.0.0.9:7500");
        let r = cp_runner(&inv, 0);
        assert!(
            matches!(r, Runner::Ssh { .. }),
            "cp-host names another machine, so the seat belongs there, not here; got {r:?}"
        );
    }

    /// The compatibility half, and the reason the spawn refusal is safe to
    /// apply only to remote spawns: with no `cp-host`, a wildcard `cp` still
    /// places the seat on the orchestrator, where a loopback dial reaches it.
    #[test]
    fn a_wildcard_cp_with_no_cp_host_stays_local() {
        let inv = inv_from(SINGLE, "stayslocal");
        assert_eq!(cp_runner(&inv, 0), Runner::Local);
    }

    #[test]
    fn wildcard_hosts_are_exactly_those_naming_no_machine() {
        for h in ["0.0.0.0", "::", "[::]", ""] {
            assert!(is_wildcard_host(h), "{h:?} names no machine");
        }
        for h in ["127.0.0.1", "10.0.0.9", "localhost", "try.crestwayai.com"] {
            assert!(!is_wildcard_host(h), "{h:?} names a machine");
        }
    }

    fn argv(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// THE REGRESSION. A wildcard reaching a remote seat is what BUG-0138 is;
    /// the check must see it through every flag that carries a CP address,
    /// including one buried in a `--lease-cp` list.
    #[test]
    fn a_wildcard_cp_target_is_caught_on_every_flag() {
        for flag in ["--journal", "--lease-cp", "--control-plane", "--commit-cp"] {
            let a = argv(&["--port", "7002", flag, "0.0.0.0:7500", "--engine", "rocks"]);
            assert_eq!(
                wildcard_cp_target(&a),
                Some((flag.to_string(), "0.0.0.0:7500".to_string())),
                "{flag} carries a CP address and must be checked"
            );
        }
        let listed = argv(&["--lease-cp", "10.0.0.1:7500,0.0.0.0:7501,10.0.0.3:7502"]);
        assert_eq!(
            wildcard_cp_target(&listed),
            Some(("--lease-cp".into(), "0.0.0.0:7501".into())),
            "a wildcard hiding mid-list still points a renewer at nothing"
        );
        assert_eq!(
            wildcard_cp_target(&argv(&["--journal", "[::]:7500"])),
            Some(("--journal".into(), "[::]:7500".into()))
        );
    }

    /// The other half, and the reason the check can be trusted: it must not
    /// fire on what a healthy remote spawn actually carries. `--journal` is
    /// OVERLOADED — the agent's is a file path — and a resolved address, a
    /// bare `--bind 0.0.0.0` (which is a bind and belongs on the wildcard),
    /// and a lone trailing flag must all pass.
    #[test]
    fn resolved_targets_and_the_agents_file_journal_pass() {
        for a in [
            argv(&["--journal", "10.0.0.9:7500", "--lease-cp", "10.0.0.9:7500"]),
            argv(&["--journal", "/var/lib/flint/shadow.jsonl"]),
            argv(&["--port", "7002", "--bind", "0.0.0.0", "--engine", "rocks"]),
            argv(&["--metrics-bind", "0.0.0.0:9464"]),
            argv(&["--journal"]),
            argv(&[]),
        ] {
            assert_eq!(wildcard_cp_target(&a), None, "false positive on {a:?}");
        }
    }
}

/// BUG-0142: the capacity loop's last step, and the pair of knobs it needs.
#[cfg(test)]
mod bug_0142_rebalance_inventory_tests {
    use super::*;

    fn inv_with(deadband: Option<f64>, execute: bool) -> Inventory {
        Inventory {
            statedir: "/tmp/x".into(),
            cp: vec!["127.0.0.1:7500".into()],
            pairs: vec![vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into()]],
            rebalance_deadband: deadband,
            rebalance_execute: execute,
            ..Default::default()
        }
    }

    /// THE DEFAULT IS UNCHANGED BEHAVIOUR. An inventory that says nothing must
    /// produce exactly the argv it produced before this key existed -- neither
    /// flag -- because every fleet in the field is that inventory.
    #[test]
    fn an_inventory_that_says_nothing_passes_neither_flag() {
        let a = controller_args(&inv_with(None, false));
        assert!(!a.iter().any(|x| x == "--rebalance-deadband"), "{a:?}");
        assert!(!a.iter().any(|x| x == "--rebalance-execute"), "{a:?}");
    }

    /// A deadband alone PLANS and does not execute -- the controller logs the
    /// moves. That is a real configuration: it is how an operator looks at
    /// what the rebalancer would do before letting it do it.
    #[test]
    fn a_deadband_alone_plans_without_executing() {
        let a = controller_args(&inv_with(Some(0.2), false));
        let i = a
            .iter()
            .position(|x| x == "--rebalance-deadband")
            .expect("deadband");
        assert_eq!(a[i + 1], "0.2");
        assert!(!a.iter().any(|x| x == "--rebalance-execute"), "{a:?}");
    }

    #[test]
    fn both_together_arm_the_loop() {
        let a = controller_args(&inv_with(Some(0.2), true));
        assert!(a.iter().any(|x| x == "--rebalance-deadband"), "{a:?}");
        assert!(a.iter().any(|x| x == "--rebalance-execute"), "{a:?}");
    }
}

#[cfg(test)]
mod session_escape_tests {
    use super::*;

    // Verbatim from the playground on 2026-09-17: the replica the ops agent
    // repaired, and the same seat after `ctl.sh restart-node` moved it.
    const IN_A_SESSION: &str = "0::/user.slice/user-1000.slice/session-8534.scope\n";
    const UNDER_SYSTEMD: &str = "0::/system.slice/flint-ctl-3323467.service\n";
    const V1_IN_A_SESSION: &str = "12:pids:/user.slice/user-1000.slice/session-3.scope\n\
                                   1:name=systemd:/user.slice/user-1000.slice/session-3.scope\n";

    fn warning(e: SessionEscape) -> String {
        match e {
            SessionEscape::Warn(w) => w,
            other => panic!("expected a warning, got {other:?}"),
        }
    }

    #[test]
    fn the_playground_case_re_runs_under_systemd() {
        assert_eq!(
            session_escape(Some(IN_A_SESSION), Some(0), true, true, false),
            SessionEscape::ReExec
        );
    }

    #[test]
    fn a_seat_already_under_systemd_spawns_in_place() {
        // What makes the re-run terminate: systemd-run puts it here.
        assert_eq!(
            session_escape(Some(UNDER_SYSTEMD), Some(0), true, true, true),
            SessionEscape::Spawn
        );
        assert_eq!(
            session_escape(Some(UNDER_SYSTEMD), Some(0), true, true, false),
            SessionEscape::Spawn
        );
    }

    #[test]
    fn a_host_with_no_cgroups_spawns_in_place() {
        assert_eq!(
            session_escape(None, None, false, false, false),
            SessionEscape::Spawn
        );
    }

    #[test]
    fn unprivileged_in_a_session_warns_names_the_scope_and_the_remedy() {
        let w = warning(session_escape(
            Some(IN_A_SESSION),
            Some(1000),
            true,
            true,
            false,
        ));
        assert!(w.contains("session-8534.scope"), "{w}");
        assert!(w.contains("ssh-sudo on"), "{w}");
    }

    #[test]
    fn each_missing_precondition_is_named_rather_than_failing_the_spawn() {
        let w = warning(session_escape(
            Some(IN_A_SESSION),
            Some(0),
            false,
            true,
            false,
        ));
        assert!(w.contains("systemd is not running"), "{w}");
        let w = warning(session_escape(
            Some(IN_A_SESSION),
            Some(0),
            true,
            false,
            false,
        ));
        assert!(w.contains("no systemd-run"), "{w}");
    }

    #[test]
    fn a_re_run_still_in_a_session_warns_instead_of_recursing() {
        let w = warning(session_escape(
            Some(IN_A_SESSION),
            Some(0),
            true,
            true,
            true,
        ));
        assert!(w.contains("not re-running again"), "{w}");
    }

    #[test]
    fn a_v1_host_is_read_from_the_systemd_hierarchy_not_a_controller() {
        assert_eq!(
            own_cgroup(V1_IN_A_SESSION),
            Some("/user.slice/user-1000.slice/session-3.scope")
        );
        assert_eq!(
            session_escape(Some(V1_IN_A_SESSION), Some(0), true, true, false),
            SessionEscape::ReExec
        );
    }

    #[test]
    fn a_malformed_cgroup_line_is_skipped_not_fatal() {
        assert_eq!(
            own_cgroup("garbage\n0::/user.slice/x.scope\n"),
            Some("/user.slice/x.scope")
        );
    }

    #[test]
    fn under_sudo_the_effective_uid_is_root_though_the_real_one_is_not() {
        // `sudo -n` from ec2-user: real 1000, effective 0. Reading the first
        // field would call every remote spawn unprivileged and never escape.
        assert_eq!(
            effective_uid("Name:\tflintctl\nUid:\t1000\t0\t0\t0\n"),
            Some(0)
        );
        assert_eq!(effective_uid("Uid:\t0\t1000\t1000\t1000\n"), Some(1000));
        assert_eq!(effective_uid("Name:\tflintctl\n"), None);
    }

    #[test]
    fn the_re_run_marks_itself_where_the_parser_reads_flags() {
        let a: Vec<String> = [
            "/s",
            "/b",
            "node-7001",
            "flint-server",
            "--env",
            "K=V",
            "--",
            "--port",
            "7001",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let v = escaped_argv(&a);
        assert_eq!(
            v[..5],
            ["/s", "/b", "node-7001", "flint-server", "--escaped"]
        );
        assert_eq!(v[5..], a[4..]);
        // A seat argument after `--` must never be taken for the marker.
        assert_eq!(v.iter().filter(|x| *x == "--escaped").count(), 1);
    }
}

/// BUG-0167: the ordering and the format probe behind the upgrade refusal.
///
/// The refusal itself ends in `process::exit`, so what is tested here is the
/// two questions it asks. They are the parts that can be wrong quietly: an
/// ordering that inverts, and a probe that calls a missing file "not JSON".
#[cfg(test)]
mod cp_state_floor_tests {
    use super::{
        CP_STATE_FLOOR, CpStateDecision, cp_state_decide, cp_state_is_json, version_at_or_above,
    };

    fn refused(d: &CpStateDecision) -> bool {
        matches!(d, CpStateDecision::Refuse(_))
    }

    #[test]
    fn a_binary_that_states_it_reads_json_settles_it_without_a_version() {
        // THE CASE THAT BROKE EVERY LOCAL BUILD. A control plane built from
        // source reports the crate version `0.0.1`, which orders against
        // nothing -- so before the flag existed this read as "cannot tell"
        // and refused, which would have blocked every drill and every
        // developer. Asking the binary settles it, whatever its version says.
        assert_eq!(
            cp_state_decide(Some(true), Some("0.0.1"), Some("line json")),
            CpStateDecision::Proceed
        );
        assert_eq!(
            cp_state_decide(Some(true), None, Some("line json")),
            CpStateDecision::Proceed
        );
        // And the answer OUTRANKS a version that would have been refused:
        // what the binary says it can do is better evidence than its tag.
        assert_eq!(
            cp_state_decide(Some(true), Some("v0.1.0-rc.72"), Some("line json")),
            CpStateDecision::Proceed
        );
    }

    #[test]
    fn a_binary_that_states_it_cannot_read_json_is_refused_on_its_own_word() {
        let d = cp_state_decide(Some(true), Some("v0.9.9-rc.1"), Some("line"));
        assert!(refused(&d), "{d:?}");
        // Even though its version is far above the floor: the flag is the
        // better evidence in both directions, or it is not evidence at all.
        assert!(matches!(
            cp_state_decide(Some(true), Some("v9.0.0"), Some("line")),
            CpStateDecision::Refuse(_)
        ));
    }

    #[test]
    fn no_answer_falls_back_to_the_version_rather_than_to_a_guess() {
        // A binary predating the flag says nothing, and those are exactly the
        // ones whose release tags parse -- so the fallback is the version.
        assert_eq!(
            cp_state_decide(Some(true), Some("v0.1.0-rc.74"), None),
            CpStateDecision::Proceed
        );
        assert!(refused(&cp_state_decide(
            Some(true),
            Some("v0.1.0-rc.72"),
            None
        )));
    }

    #[test]
    fn a_line_format_file_or_none_at_all_costs_nothing() {
        // The common case, and the one that must stay free: a fleet that has
        // not migrated has nothing to protect, whatever is staged.
        assert_eq!(
            cp_state_decide(Some(false), None, None),
            CpStateDecision::Proceed
        );
        assert_eq!(
            cp_state_decide(Some(false), Some("v0.1.0-rc.1"), None),
            CpStateDecision::Proceed
        );
        assert_eq!(cp_state_decide(None, None, None), CpStateDecision::Proceed);
        assert_eq!(
            cp_state_decide(None, Some("v0.1.0-rc.1"), None),
            CpStateDecision::Proceed
        );
    }

    #[test]
    fn json_plus_a_build_at_or_above_the_floor_rolls() {
        // THE ARM THAT MATTERS MOST. A guard that blocks the fixed release is
        // worse than the bug it closes.
        assert_eq!(
            cp_state_decide(Some(true), Some(CP_STATE_FLOOR), None),
            CpStateDecision::Proceed
        );
        assert_eq!(
            cp_state_decide(Some(true), Some("v0.1.0-rc.74"), None),
            CpStateDecision::Proceed
        );
        assert_eq!(
            cp_state_decide(Some(true), Some("v0.2.0"), None),
            CpStateDecision::Proceed
        );
    }

    #[test]
    fn json_plus_an_older_build_is_refused_and_says_which() {
        let d = cp_state_decide(Some(true), Some("v0.1.0-rc.72"), None);
        assert!(refused(&d), "{d:?}");
        match d {
            CpStateDecision::Refuse(w) => {
                assert!(w.contains("v0.1.0-rc.72"), "names the build: {w}");
                assert!(w.contains(CP_STATE_FLOOR), "names the floor: {w}");
            }
            _ => unreachable!(),
        }
        // And the single-digit trap, through the decision rather than the
        // comparison, so a special case in one cannot hide it in the other.
        assert!(refused(&cp_state_decide(
            Some(true),
            Some("v0.1.0-rc.9"),
            None
        )));
    }

    #[test]
    fn json_plus_a_build_it_cannot_order_refuses_rather_than_guessing() {
        // Below the floor the file is destroyed silently, so "cannot tell"
        // has to refuse. A skip needs positive evidence of what it skips.
        assert!(refused(&cp_state_decide(Some(true), None, None)));
        assert!(refused(&cp_state_decide(Some(true), Some("unknown"), None)));
        assert!(refused(&cp_state_decide(Some(true), Some(""), None)));
    }

    #[test]
    fn a_single_digit_rc_is_below_a_two_digit_one() {
        // THE TRAP THIS EXISTS FOR. As strings "v0.1.0-rc.9" sorts ABOVE
        // "v0.1.0-rc.73", and single-digit tags are what an emergency
        // rollback reaches for -- so a lexical compare would wave through
        // exactly the roll this refuses.
        assert_eq!(
            version_at_or_above("v0.1.0-rc.9", CP_STATE_FLOOR),
            Some(false)
        );
        assert_eq!(
            version_at_or_above("v0.1.0-rc.72", CP_STATE_FLOOR),
            Some(false)
        );
        assert!(
            !"v0.1.0-rc.9".lt(CP_STATE_FLOOR),
            "the string compare really does invert; that is the point"
        );
    }

    #[test]
    fn the_floor_itself_and_everything_above_it_passes() {
        // A guard that blocks the fixed release is worse than the bug: it
        // gets met by deleting the guard, at 2am, by someone who needs it.
        assert_eq!(
            version_at_or_above(CP_STATE_FLOOR, CP_STATE_FLOOR),
            Some(true)
        );
        assert_eq!(
            version_at_or_above("v0.1.0-rc.74", CP_STATE_FLOOR),
            Some(true)
        );
        assert_eq!(
            version_at_or_above("v0.1.0-rc.100", CP_STATE_FLOOR),
            Some(true)
        );
        assert_eq!(
            version_at_or_above("v0.2.0-rc.1", CP_STATE_FLOOR),
            Some(true)
        );
        assert_eq!(
            version_at_or_above("v1.0.0-rc.1", CP_STATE_FLOOR),
            Some(true)
        );
    }

    #[test]
    fn a_final_release_outranks_every_rc_of_its_own_version() {
        // What an rc SERIES means: v0.1.0 is the release those rcs led to.
        assert_eq!(version_at_or_above("v0.1.0", "v0.1.0-rc.73"), Some(true));
        assert_eq!(version_at_or_above("v0.1.0-rc.73", "v0.1.0"), Some(false));
        assert_eq!(version_at_or_above("v0.1.0", "v0.1.0"), Some(true));
    }

    #[test]
    fn unparseable_is_cannot_tell_and_never_an_answer() {
        // The caller refuses on None. Returning `false` here would be a
        // refusal for the wrong reason; returning `true` would wave through
        // a build nobody has ordered. Neither is an answer this can give.
        assert_eq!(version_at_or_above("", CP_STATE_FLOOR), None);
        assert_eq!(version_at_or_above("unknown", CP_STATE_FLOOR), None);
        assert_eq!(
            version_at_or_above("0.1.0-rc.73", CP_STATE_FLOOR),
            None,
            "no leading v"
        );
        assert_eq!(
            version_at_or_above("v0.1-rc.73", CP_STATE_FLOOR),
            None,
            "not three parts"
        );
        assert_eq!(
            version_at_or_above("v0.1.0.1-rc.73", CP_STATE_FLOOR),
            None,
            "four parts"
        );
        assert_eq!(
            version_at_or_above("v0.1.0-rc.x", CP_STATE_FLOOR),
            None,
            "rc is not a number"
        );
    }

    #[test]
    fn the_probe_tells_json_from_the_line_format_and_from_absence() {
        let d = std::env::temp_dir().join(format!("flint-0167-{}", std::process::id()));
        std::fs::create_dir_all(&d).expect("temp dir for the probe fixture");
        let p = d.join("cp-state");
        let path = p.to_string_lossy().to_string();

        // Absent is NOT "not JSON": a control plane that has never committed
        // has nothing to lose, and the caller distinguishes them.
        let _ = std::fs::remove_file(&p);
        assert_eq!(cp_state_is_json(&path), None);

        std::fs::write(&p, "version 42\nproxy 127.0.0.1:7500\n")
            .expect("write the line-format fixture");
        assert_eq!(cp_state_is_json(&path), Some(false));

        std::fs::write(&p, "{\n  \"version\": 42\n}\n").expect("write the json fixture");
        assert_eq!(cp_state_is_json(&path), Some(true));

        // `to_string_pretty` does not indent the opening brace, but a file
        // that has been through anything else might.
        std::fs::write(&p, "\n  {\"version\": 42}\n").expect("write the indented json fixture");
        assert_eq!(cp_state_is_json(&path), Some(true));

        // Empty is not JSON, and must not panic on the first byte.
        std::fs::write(&p, "").expect("write the empty fixture");
        assert_eq!(cp_state_is_json(&path), Some(false));

        std::fs::remove_dir_all(&d).expect("clean up the probe fixture");
    }

    #[test]
    fn the_floor_is_the_release_that_carried_the_tolerant_reader() {
        // Pinned deliberately. This constant is a claim about which releases
        // can read a JSON state file, and it is asserted from outside the
        // binaries it describes because an old binary cannot be asked. If it
        // moves, the runbook and roll-fleet.sh have to move with it -- the
        // ops gate asserts those agree, and this is the copy it compares to.
        assert_eq!(CP_STATE_FLOOR, "v0.1.0-rc.73");
    }
}

/// OPS-0259 candidate 3: a seat that starts says which build it started, and
/// saying so must not break the supervisor that reads the same line.
#[cfg(test)]
mod side_path_tests {
    use super::*;

    /// Run SWAP_BINS_SH exactly as `activate_bins` runs it.
    fn swap(bins: &str, next: &str, prev: &str) -> std::process::Output {
        std::process::Command::new("sh")
            .args(["-c", SWAP_BINS_SH, "sh", bins, next, prev])
            .output()
            .expect("sh")
    }

    fn scratch(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("flint-swap-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).expect("scratch");
        d
    }

    fn plant(dir: &std::path::Path, name: &str, body: &str) -> String {
        let p = dir.join(name);
        std::fs::create_dir_all(&p).expect("mkdir");
        std::fs::write(p.join("flintctl"), body).expect("write");
        p.to_string_lossy().to_string()
    }

    fn marker(path: &str) -> Option<String> {
        std::fs::read_to_string(std::path::Path::new(path).join("flintctl")).ok()
    }

    #[test]
    fn stage_and_displace_sit_beside_the_bins_dir() {
        assert_eq!(staged_bins("/opt/flint/bin"), "/opt/flint/bin.next");
        assert_eq!(displaced_bins("/opt/flint/bin"), "/opt/flint/bin.prev");
        // A relative bins dir is what every test inventory and the quickstart
        // use, and the side path has to land beside it rather than at a root.
        assert_eq!(staged_bins("./target/release"), "./target/release.next");
    }

    /// THE CONTROL THAT MATTERS, and it is about a name.
    ///
    /// `prune-rollbacks.sh` selects rollback copies with `ls -d "$DIR/$NAME".rc*`
    /// and reconstructs them as `$NAME.rc$v`. Nothing in this repository can
    /// run that script, so this asserts the property the script depends on:
    /// the displaced dir must not look like a rollback copy.
    ///
    /// Why it is a safety property rather than tidiness: OPS-0264. A
    /// version-named directory left behind by every roll makes rolling back
    /// one `mv` away, and that path skips the state-format floor
    /// `roll-fleet.sh` enforces — which, once ADR-0032 step 2's writer has
    /// shipped, is the difference between a rollback and an emptied registry.
    #[test]
    fn the_displaced_dir_is_not_a_rollback_copy() {
        let d = displaced_bins("/opt/flint/bin");
        assert!(
            !d.starts_with("/opt/flint/bin.rc"),
            "{d} would be swept up by prune-rollbacks.sh's bin.rc* glob"
        );
        // And it is not version-named at all, so it cannot accumulate one per
        // roll and cannot be mistaken for a copy of any particular release.
        for tag in ["v0.1.0-rc.74", "rc74", "74"] {
            assert!(!d.contains(tag), "{d} names a version ({tag})");
        }
    }

    #[test]
    fn the_swap_arms_the_staged_dir_and_keeps_nothing() {
        let d = scratch("ok");
        let bins = plant(&d, "bin", "OLD");
        let next = plant(&d, "bin.next", "NEW");
        let prev = d.join("bin.prev").to_string_lossy().to_string();

        let out = swap(&bins, &next, &prev);
        assert!(
            out.status.success(),
            "{:?}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(marker(&bins).as_deref(), Some("NEW"));
        assert!(!std::path::Path::new(&next).exists(), "staged dir survived");
        // No copy kept: the whole point of the fixed name.
        assert!(
            !std::path::Path::new(&prev).exists(),
            "a rollback copy was left behind"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn nothing_staged_leaves_the_live_bins_untouched() {
        let d = scratch("nostage");
        let bins = plant(&d, "bin", "OLD");
        let next = d.join("bin.next").to_string_lossy().to_string();
        let prev = d.join("bin.prev").to_string_lossy().to_string();

        let out = swap(&bins, &next, &prev);
        assert!(!out.status.success(), "a missing stage must not succeed");
        assert!(String::from_utf8_lossy(&out.stderr).contains("no staged bins"));
        assert_eq!(marker(&bins).as_deref(), Some("OLD"), "the live bins moved");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The arm that exists for a PREVIOUS run, not this one.
    ///
    /// A swap killed between its two renames leaves no `bins` and the real
    /// binaries in the displaced dir. A blind `rm -rf "$3"` at the top — the
    /// obvious way to clear stale residue — would destroy the only copy on the
    /// box, turning a recoverable interruption into a host with no binaries.
    #[test]
    fn a_swap_that_died_between_renames_is_restored_not_deleted() {
        let d = scratch("recover");
        // The exact state a kill between `mv bin bin.prev` and `mv bin.next bin`
        // leaves: no bins, the old binaries parked, the new ones still staged.
        let prev = plant(&d, "bin.prev", "OLD");
        let next = plant(&d, "bin.next", "NEW");
        let bins = d.join("bin").to_string_lossy().to_string();
        assert!(!std::path::Path::new(&bins).exists());

        let out = swap(&bins, &next, &prev);
        assert!(
            out.status.success(),
            "{:?}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stderr).contains("restoring"));
        assert_eq!(
            marker(&bins).as_deref(),
            Some("NEW"),
            "the swap did not complete"
        );
        assert!(!std::path::Path::new(&prev).exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The same interruption with NOTHING staged, which is what fixes the
    /// ORDER of the two arms.
    ///
    /// This run cannot arm anything and must fail. The question is what it
    /// leaves behind: written as "refuse, then recover" the box keeps no bins
    /// dir at all and its supervisor can spawn nothing, which is a worse state
    /// than the interrupted swap started from. Recovering first costs nothing
    /// and is right either way.
    #[test]
    fn the_restore_runs_before_the_staged_check_can_abort() {
        let d = scratch("recover-nostage");
        let prev = plant(&d, "bin.prev", "OLD");
        let next = d.join("bin.next").to_string_lossy().to_string();
        let bins = d.join("bin").to_string_lossy().to_string();

        let out = swap(&bins, &next, &prev);
        assert!(!out.status.success(), "there is nothing to arm");
        assert!(String::from_utf8_lossy(&out.stderr).contains("no staged bins"));
        // THE POINT: it failed, and the box still has its binaries where the
        // supervisor looks for them.
        assert_eq!(
            marker(&bins).as_deref(),
            Some("OLD"),
            "the box was left with no bins dir"
        );
        assert!(
            !std::path::Path::new(&prev).exists(),
            "the displaced dir was left behind"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_stale_displaced_dir_does_not_block_a_normal_swap() {
        let d = scratch("stale");
        let bins = plant(&d, "bin", "OLD");
        let next = plant(&d, "bin.next", "NEW");
        let prev = plant(&d, "bin.prev", "RUBBISH");

        let out = swap(&bins, &next, &prev);
        assert!(
            out.status.success(),
            "{:?}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(marker(&bins).as_deref(), Some("NEW"));
        assert!(!std::path::Path::new(&prev).exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// THE DEFECT THAT WOULD HAVE TAKEN THE PLAYGROUND DOWN.
    ///
    /// `tar x` into the bins dir overwrites but never deletes, and that is not
    /// an accident of tar -- deployments rely on it. The playground's
    /// `/opt/flint/bin` holds 21 files of which 7 come from no bundle:
    /// `lego` and `le-deploy` renew the edge certificate, `playground-reaper`
    /// and `playground-approve` are the ExecStart targets of live units. A
    /// directory swap REPLACES rather than merges, so the obvious
    /// implementation deletes all seven, and the first sign is units dying
    /// 203/EXEC and a certificate that quietly stops renewing.
    #[test]
    fn the_swap_keeps_files_the_bundle_does_not_ship() {
        let d = scratch("carry");
        let bins = plant(&d, "bin", "OLD");
        let next = plant(&d, "bin.next", "NEW");
        let prev = d.join("bin.prev").to_string_lossy().to_string();
        // The live extras, by name, so a reader sees what is at stake.
        for extra in ["lego", "le-deploy", "playground-reaper", "flintctl.rc69"] {
            std::fs::write(std::path::Path::new(&bins).join(extra), extra).expect("extra");
        }
        // And a directory, because `le-deploy` is not the only shape a bins
        // dir holds and `cp` needs to be told to recurse.
        let sub = std::path::Path::new(&bins).join("hooks");
        std::fs::create_dir_all(&sub).expect("subdir");
        std::fs::write(sub.join("renew.sh"), "hook").expect("hook");

        let out = swap(&bins, &next, &prev);
        assert!(
            out.status.success(),
            "{:?}",
            String::from_utf8_lossy(&out.stderr)
        );

        for extra in ["lego", "le-deploy", "playground-reaper", "flintctl.rc69"] {
            let p = std::path::Path::new(&bins).join(extra);
            assert!(p.exists(), "{extra} was deleted by the swap");
            assert_eq!(std::fs::read_to_string(&p).expect("read extra"), extra);
        }
        assert!(
            std::path::Path::new(&bins).join("hooks/renew.sh").exists(),
            "a directory the bundle does not ship was not carried over"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    /// THE CONTROL FOR THAT CARRY-OVER, and it is the one that matters.
    ///
    /// A loop that copied unconditionally rather than only the absent names
    /// would put the OLD binaries back over the new ones. Every assertion
    /// above would still pass -- the extras survive either way -- and the
    /// roll would install the version it was replacing while reporting
    /// success.
    #[test]
    fn the_staged_copy_wins_over_the_one_it_replaces() {
        let d = scratch("carry-control");
        let bins = plant(&d, "bin", "OLD");
        let next = plant(&d, "bin.next", "NEW");
        let prev = d.join("bin.prev").to_string_lossy().to_string();
        // A name present in BOTH, which is every binary in the bundle.
        std::fs::write(std::path::Path::new(&bins).join("flint-server"), "OLD").expect("w");
        std::fs::write(std::path::Path::new(&next).join("flint-server"), "NEW").expect("w");

        let out = swap(&bins, &next, &prev);
        assert!(
            out.status.success(),
            "{:?}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            marker(&bins).as_deref(),
            Some("NEW"),
            "flintctl was rolled back"
        );
        assert_eq!(
            std::fs::read_to_string(std::path::Path::new(&bins).join("flint-server"))
                .expect("read flint-server"),
            "NEW",
            "the carry-over overwrote a staged binary with the one it replaces"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    /// `activate-bins` changes a fleet, so a source build must not be able to
    /// run it against a real inventory. Forgetting this is silent: the verb
    /// works, and the guard that was supposed to stop it simply is not there.
    #[test]
    fn activate_bins_is_a_mutating_verb() {
        assert!(MUTATING.contains(&"activate-bins"));
        assert!(MUTATING.contains(&"push-bins"), "the control");
    }
}

#[cfg(test)]
mod started_line_tests {
    use super::started_line;

    /// `supervise.sh`, exactly, as OPS-0275 left it:
    ///     _pid="${_line##*(pid }"   # longest prefix through the last "(pid "
    ///     _pid="${_pid%%)*}"        # longest suffix from the FIRST ')'
    ///     case "$_pid" in '' | *[!0-9]*) UNREADABLE ;; esac
    ///
    /// `None` models that refusal. The parse used to end
    /// `_pid="${_pid//[^0-9]/}"`, and removing that scrub is what OPS-0275
    /// changed; the control below records what the scrub did to a mis-ordered
    /// line, because that is why the ordering is not a matter of taste.
    fn supervisor_reads_pid(line: &str) -> Option<String> {
        let after = match line.rfind("(pid ") {
            Some(i) => &line[i + "(pid ".len()..],
            None => line,
        };
        let upto = match after.find(')') {
            Some(i) => &after[..i],
            None => after,
        };
        if upto.is_empty() || !upto.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        Some(upto.to_string())
    }

    #[test]
    fn the_supervisor_can_still_read_the_pid() {
        let l = started_line("node-7001", 12345, Some("v0.1.0-rc.74".into()));
        assert_eq!(supervisor_reads_pid(&l).as_deref(), Some("12345"), "{l}");
        let u = started_line("cp", 987, None);
        assert_eq!(supervisor_reads_pid(&u).as_deref(), Some("987"), "{u}");
    }

    #[test]
    fn the_broken_ordering_really_would_have_broken_it() {
        // THE CONTROL. Without it the test above would pass against a format
        // that had never been at risk. Putting the build INSIDE the parens is
        // the obvious way to write this line, and the supervisor then reads
        // "12345, build v0.1.0-rc.74" where it expects a pid.
        let naive = "  started node-7001 (pid 12345, build v0.1.0-rc.74)";
        assert_eq!(
            supervisor_reads_pid(naive),
            None,
            "the naive ordering was supposed to be unreadable"
        );

        // WHAT IT USED TO COST, kept because it is the reason the ordering
        // still matters. Until OPS-0275 the parse ended `${_pid//[^0-9]/}`,
        // which scrubbed that same string into ten plausible digits instead of
        // visible garbage. `kill -0` fails on it, so the supervisor printed
        // `<- ALREADY GONE` against a seat that was ALIVE, in the tick right
        // after a restart -- exactly when that output is read to decide
        // whether the restart worked. Measured under bash by the cache session
        // against both orderings. OPS-0275 removed the scrub and counts an
        // unreadable pid separately from a dead one, so a mis-ordered line now
        // costs a liveness check rather than a confident wrong answer.
        let scrubbed: String = "12345, build v0.1.0-rc.74"
            .chars()
            .filter(char::is_ascii_digit)
            .collect();
        assert_eq!(scrubbed, "1234501074");
    }

    #[test]
    fn a_binary_that_will_not_say_is_reported_as_unknown_not_omitted() {
        // Silence is what this change exists to remove, so an unanswered
        // binary is still a line that says something.
        let l = started_line("cp", 1, None);
        assert!(l.ends_with("build unknown"), "{l}");
        assert!(l.contains("(pid 1)"), "{l}");
    }

    #[test]
    fn the_line_still_matches_what_the_supervisor_counts_and_greps() {
        // supervise.sh counts with `grep -c '^  started '` and start_guard_drill
        // greps for `started node-<port>`; both are prefix/substring matches
        // that the suffix must not disturb.
        let l = started_line("node-7002", 42, Some("v0.1.0-rc.74".into()));
        assert!(l.starts_with("  started "), "{l}");
        assert!(l.contains("started node-7002"), "{l}");
    }
}

#[cfg(test)]
mod tenant_namespace_tests {
    use super::*;

    #[test]
    fn the_listing_gives_each_tenants_namespace() {
        let listing = "acme acme 0 0 0 512 0 0 0 - 2\r\nbeta shared 0 0 0 0 0 0 0 - 2\r\n\r\n";
        assert_eq!(
            parse_tenant_namespaces(listing),
            vec![
                ("acme".to_string(), "acme".to_string()),
                ("beta".to_string(), "shared".to_string()),
            ]
        );
    }

    /// BUG-0260: `tenant remove` keeps a namespace another tenant still
    /// uses, and `tenant wipe` and `tenant add` treat a held one as that
    /// tenant's.
    #[test]
    fn a_namespace_is_held_by_any_tenant_but_the_one_leaving() {
        let t = |a: &str, b: &str| (a.to_string(), b.to_string());
        let tenants = vec![t("acme", "acme"), t("beta", "shared"), t("gamma", "shared")];
        assert_eq!(holder_of(&tenants, "acme", None), Some("acme"));
        assert_eq!(holder_of(&tenants, "acme", Some("acme")), None);
        assert_eq!(holder_of(&tenants, "shared", Some("beta")), Some("gamma"));
        assert_eq!(holder_of(&tenants, "gone", None), None);
    }
}

#[cfg(test)]
mod backup_args_tests {
    use super::*;
    use std::io::Write;

    fn inv_from(body: &str, name: &str) -> Inventory {
        let p = std::env::temp_dir().join(format!("flint-backupargs-{name}.flint"));
        let mut f = std::fs::File::create(&p).expect("write inventory");
        f.write_all(body.as_bytes()).expect("write inventory");
        parse_inventory(p.to_str().expect("utf8 path"))
    }

    const BASE: &str = "statedir /var/lib/flint\nbins /opt/flint/bin\n\
                        cp 10.0.0.9:7500\npair 10.0.0.1:7001,10.0.0.1:7002\n\
                        backup-to s3://bucket/fleet\n";

    fn after<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        let i = args.iter().position(|a| a == flag)?;
        args.get(i + 1).map(String::as_str)
    }

    /// ADR-0011's D8 amendment: the seat journals its failure streaks to the
    /// control plane, and serves its status where the inventory says.
    #[test]
    fn backup_listen_gives_the_seat_its_status_port_and_the_journal_always_rides() {
        let inv = inv_from(&format!("{BASE}backup-listen 10.0.0.20:7430\n"), "listen");
        let a = backup_args(&inv).expect("backup-to is set");
        assert_eq!(after(&a, "--listen"), Some("10.0.0.20:7430"), "{a:?}");
        assert_eq!(after(&a, "--journal"), Some("10.0.0.9:7500"), "{a:?}");
    }

    /// The agent reads the port only when a backup seat serves it.
    #[test]
    fn the_agent_is_pointed_at_the_status_port_only_when_a_seat_serves_it() {
        let agent = "agent 10.0.0.30:9090\n";
        let with = inv_from(
            &format!("{BASE}{agent}backup-listen 10.0.0.20:7430\n"),
            "agent-with",
        );
        let a = agent_args(&with).expect("agent is set");
        assert_eq!(after(&a, "--backup"), Some("10.0.0.20:7430"), "{a:?}");
        let body = format!(
            "{}{agent}backup-listen 10.0.0.20:7430\n",
            BASE.replace("backup-to s3://bucket/fleet\n", "")
        );
        let a = agent_args(&inv_from(&body, "agent-noseat")).expect("agent is set");
        assert!(!a.iter().any(|x| x == "--backup"), "{a:?}");
    }

    /// Without the key there is no port: nothing listens that the operator
    /// did not place. The journal still gets the streaks.
    #[test]
    fn no_backup_listen_no_status_port() {
        let a = backup_args(&inv_from(BASE, "nolisten")).expect("backup-to is set");
        assert!(!a.iter().any(|x| x == "--listen"), "{a:?}");
        assert_eq!(after(&a, "--journal"), Some("10.0.0.9:7500"), "{a:?}");
    }
}
