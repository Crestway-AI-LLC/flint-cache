// SPDX-License-Identifier: Elastic-2.0
//! flint-controller (v0): the meta trio's DECISION LOGIC.
//!
//! Discovery-based and STATELESS about roles: every tick it re-observes all
//! nodes of a pair and derives the current truth (who is master, at what
//! epoch, is the replica converged) rather than tracking role state
//! internally. That has two payoffs:
//!   - Correctness is a pure function of observed reality, so a controller
//!     that missed an event simply rediscovers it next tick.
//!   - Multiple controllers can run concurrently for HA: they all observe
//!     the same reality and reach the same conclusions, and every action is
//!     epoch-fenced by the data nodes' manifests — a duplicate or racing
//!     decision is rejected with -FENCED, never corrupts. Redundant work is
//!     the only cost, which a future Raft coordinator removes.
//!
//! Per tick:
//!   - legitimate master = reachable node claiming `role:master` with the
//!     highest epoch;
//!   - any OTHER node claiming master is a zombie → FLINTDEMOTE it;
//!   - if no master is reachable but a survivor exists and the pair was
//!     sequence-converged (seq_lag==0) recently → FLINTPROMOTE the survivor;
//!   - a survivor that was NOT recently converged is a degraded-window
//!     failure → refuse and page (spare/S3 recovery is deferred).
//!
//! Push leases: the controller renews the master's lease each tick
//! (CPLEASE, self-renewed at the CP per ADR-0018); a master that cannot renew self-fences on
//! TTL expiry on its own.
//!
//! Managed mode (--manage-slots PORT:DIR,...): the controller also SUPERVISES
//! nodes — bootstraps the pair and respawns a dead non-master slot as a
//! fresh replica of the current master (spawn-a-fresh-node spare model),
//! owning the whole failover cycle. --nodes (addresses only) is
//! decision-only, for when node lifecycle is external.
//!
//! Multi-pair: one controller drives N pairs (a group), each with its own
//! failover state, ticked independently every sweep. Pairs are separated by
//! ';'. Equal-epoch ties in master selection break to the lowest address so
//! concurrent controllers in the HA set agree (ADR-0004).
//!
//! Usage:
//!   flint-controller --nodes 127.0.0.1:6460,127.0.0.1:6470 [--id A]
//!   flint-controller --pairs "a1,b1;a2,b2" [--id A]
//!   flint-controller --manage-slots 6460:/data/a,6470:/data/b [--id A]
//!   flint-controller --manage-pairs "6500:/d/a,6501:/d/b;6510:/d/c,6511:/d/d"
//!   common: [--poll-ms 100] [--confirm 3] [--max-stale-ms 5000]
//!           [--slow-promote-ms 4000]  (patience for a listening-but-slow master)
//!
//! No lease flags: ADR-0018 moved the write lease to the CP. Masters renew
//! their own lease (CPLEASE) against the CP they already journal to; this
//! process only commits the fencing record (CPFENCE) before it promotes.

// The rebalance planner + balance-policy seam lives in the shared
// `flint-balance` library so the managed plane reuses the same
// metric-agnostic planner (fed a different load metric). Aliased to
// `planner` to keep call sites unchanged.
// BUG-0276: a log line that cannot be written is dropped, not a panic.
#![deny(clippy::print_stderr, clippy::print_stdout)]

#[macro_use]
extern crate flint_log;

use flint_balance as planner;

use std::io::{Read, Write};
use std::process::Command;
use std::time::{Duration, Instant};

use flint_resp::{Decoded, Value, decode, encode};

/// A node the controller supervises (managed mode): its port and data dir.
struct Slot {
    port: u16,
    dir: String,
}

fn server_bin() -> String {
    arg("--server-bin").unwrap_or_else(|| {
        format!(
            "{}/../../target/release/flint-server",
            env!("CARGO_MANIFEST_DIR")
        )
    })
}

fn kill_port(port: u16) {
    let _ = Command::new("pkill")
        .args(["-9", "-f", &format!("flint-server --port {port}")])
        .status();
}

/// Launch a flint-server for `slot`. `master` = None spawns a fresh master
/// (bootstrap only); Some(addr) spawns a fresh replica of that master. The
/// data dir is wiped first — "spawn a fresh node" always seeds from scratch
/// (full sync), never resurrects stale bytes. Returns the child so the
/// supervisor can reap it on the next respawn (no defunct accumulation).
fn spawn_slot(
    bin: &str,
    slot: &Slot,
    master: Option<&str>,
    min_replicas: u32,
    restore_from: Option<&str>,
) -> std::process::Child {
    kill_port(slot.port);
    let _ = std::fs::remove_dir_all(&slot.dir);
    let mut cmd = Command::new(bin);
    cmd.args([
        "--port",
        &slot.port.to_string(),
        "--engine",
        "rocks",
        "--data-dir",
        &slot.dir,
    ]);
    if let Some(m) = master {
        cmd.args(["--replica-of", m]);
    }
    if let Some(root) = restore_from {
        cmd.args(["--restore-from", root]);
    }
    // Spawned nodes report their own transitions to the same journal.
    if let Some(Some(j)) = JOURNAL_TARGET.get() {
        cmd.args(["--journal", j]);
    }
    // Every managed node carries the write-quorum gate: roles float, so a
    // replica promoted after a kill must also shed writes while widowed.
    if min_replicas > 0 {
        cmd.args(["--min-replicas-to-write", &min_replicas.to_string()]);
    }
    cmd.stderr(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .spawn()
        .expect("spawn flint-server")
}

fn arg(name: &str) -> Option<String> {
    std::env::args().skip_while(|a| a != name).nth(1)
}

fn arg_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    arg(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Internal-mesh mutual-TLS client config (--internal-* triple), set once at
/// startup; every controller→node dial goes through internal_connect, so the
/// control loop speaks mutual TLS to an mTLS data plane and plaintext
/// otherwise — one dial path.
static INTERNAL_CLIENT: std::sync::OnceLock<
    Option<std::sync::Arc<flint_tls::ReloadableClientConfig>>,
> = std::sync::OnceLock::new();

/// How long any controller dial may take before it gives up (BUG-0124).
///
/// The controller's own probes bounded the REPLY and left the DIAL on
/// flint-tls's `CONNECT_BACKSTOP` — 3 s, a ceiling on a blackholed peer rather
/// than a latency budget. `observe()` dials up to three times against one node
/// (FLINTINFO, then PING, then `socket_open`), so a node whose SYNs went
/// unanswered cost a single observation **up to 6.5 s**.
///
/// That lands directly on RTO. Detection latency is the front half of failover,
/// and it was hostage to a timeout chosen for a different purpose: measured in
/// `soak-20260908T043150Z`, detection tracked the stalled host at r = 0.984
/// over 391 kills, worst 3452 ms against a p50 of 567 ms.
///
/// 800 ms matches the read timeout `call` already sets, and it is deliberately
/// LOOSER than the 500 ms this same file already gives `socket_open` to decide
/// whether a node is socket-alive. A dial budget longer than the liveness
/// threshold the controller judges by was the inconsistency; this cannot be too
/// tight without `socket_open` having been too tight first.
const CONNECT_BUDGET: Duration = Duration::from_millis(800);

fn internal_connect(addr: &str) -> std::io::Result<flint_tls::Stream> {
    flint_tls::connect_reloadable_within(
        addr,
        INTERNAL_CLIENT.get().unwrap_or(&None),
        CONNECT_BUDGET,
    )
}

/// Fleet-journal target (--journal `<cp-addr>`). Best-effort, detached: the
/// control loop's decisions never wait on the journal.
static JOURNAL_TARGET: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();

fn journal_event(
    actor: &str,
    kind: flint_journal::EventKind,
    subject: &str,
    epoch: Option<String>,
    cause: &str,
) {
    let Some(Some(target)) = JOURNAL_TARGET.get().cloned() else {
        return;
    };
    flint_journal::emit_detached(
        target,
        INTERNAL_CLIENT
            .get()
            .cloned()
            .unwrap_or(None)
            .map(|r| r.current()),
        flint_journal::Event {
            at_ms: flint_journal::now_ms(),
            actor: format!("controller:{actor}"),
            kind,
            subject: subject.to_string(),
            epoch,
            cause: Some(cause.to_string()),
            detail: None,
        },
    );
}

/// Milliseconds left on a planned handover's hold for the pair holding `addr`
/// (BUG-0207), or `None` when the CP cannot say. An old CP answers an error for
/// the unknown verb and an unreachable one answers nothing; both are `None`,
/// which the caller reads as "no hold". The answer to a known verb is an
/// INTEGER, so its type is what tells the two apart. Follows one `-LEADER` hop,
/// as the CPFENCE call does: an HA control plane keeps holds on its leader.
fn handover_hold_ms(cp: &str, addr: &str) -> Option<u64> {
    let mut reply = call(cp, &[b"CPHANDOVER", addr.as_bytes()]);
    if let Ok(Value::Error(e)) = &reply
        && let Some(leader) = e.strip_prefix("LEADER ")
    {
        reply = call(leader.trim(), &[b"CPHANDOVER", addr.as_bytes()]);
    }
    match reply {
        Ok(Value::Integer(n)) => u64::try_from(n).ok(),
        _ => None,
    }
}

fn call(addr: &str, args: &[&[u8]]) -> std::io::Result<Value> {
    let mut stream = internal_connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_millis(800)))?;
    stream.set_write_timeout(Some(Duration::from_millis(800)))?;
    let frame = Value::Array(Some(
        args.iter().map(|a| Value::Bulk(Some(a.to_vec()))).collect(),
    ));
    let mut out = Vec::new();
    encode(&frame, &mut out);
    stream.write_all(&out)?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        match decode(&buf) {
            Ok(Decoded::Complete(v, _)) => return Ok(v),
            Ok(Decoded::NeedMore) => {
                let n = stream.read(&mut chunk)?;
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

#[derive(Debug, Clone)]
struct Node {
    addr: String,
    reachable: bool,
    /// What THIS poll saw, when it saw nothing good — the FLINTINFO error, the
    /// PING outcome, the socket state. Empty on a healthy poll.
    ///
    /// OPS-0181. `observe` discarded the io::Error and kept only the booleans
    /// derived from it, so a promotion could report that no master was
    /// reachable and never what "unreachable" had meant: a refused connect, a
    /// reset, and an 800 ms read timeout are three different faults with three
    /// different causes, and all three arrived here as `reachable = false`.
    why: String,
    /// The process still accepts TCP connections even if the app did not
    /// answer FLINTINFO/PING — i.e. ALIVE but slow, not dead. Only meaningful
    /// when `reachable` is false; true whenever `reachable` is true.
    socket_alive: bool,
    role: String, // "master" | "replica" | "loading" | "" (unknown/unreachable)
    /// The node is up and answering but has no store behind it yet — a fresh
    /// replica inside its initial full sync (#176, FLINTINFO `loading:1`).
    ///
    /// ALIVE, and deliberately counted as reachable: that is the whole point
    /// of #176, and it is what stops this controller respawning a seat that
    /// is busy syncing. But NOT a candidate for anything — see
    /// [`Node::promotable`].
    loading: bool,
    epoch: u32,
    live_replicas: u32,
    seq_lag: Option<u64>,
    /// Age of the oldest unacked write, and the soft cap it is measured
    /// against. Both `None` when no replica is live (FLINTINFO renders `-1`
    /// since BUG-0095, the word "none" before it — either way not a `u64`).
    /// See [`Node::converged`] for why the pair is carried.
    lag_ms: Option<u64>,
    lag_soft_ms: Option<u64>,
    /// How far this copy has got, two ways (BUG-0305). `last_applied` is a
    /// replica's cursor, counted in its master's sequence numbers;
    /// `latest_seq` is the copy's own. Which one places it in the pair's
    /// stream depends on whether it last served or followed: see [`held`].
    latest_seq: Option<u64>,
    last_applied: Option<u64>,
    /// The address it follows (`replica_of:`), `None` for `-`.
    follows: Option<String>,
}

/// The lag band to fall back on when a seat does not report `lag_soft_ms`
/// (a pre-#191 build). Matches both the server's shipped `--lag-soft-ms` and
/// flintctl's rejoin wait, so an old seat is judged by the number it was
/// almost certainly running.
const FALLBACK_LAG_SOFT_MS: u64 = 500;

impl Node {
    /// Is this node's replication CAUGHT UP ENOUGH to treat the pair as
    /// converged?
    ///
    /// Not `seq_lag == 0`. That is an equality against a moving target, and
    /// under sustained writes the target never stops moving: measured on a
    /// 5-host fleet (2026-08-15) with a continuous writer through the edge,
    /// the master's `seq_lag` sampled 82–151 across ten consecutive 1s
    /// samples and was never once 0. Everything downstream of "converged"
    /// therefore froze the moment load began — including `last_insync`, the
    /// memory the degraded-window gate falls back on — and a master killed
    /// five seconds into the load burst left the pair refusing to promote its
    /// healthy in-sync replica 137 ticks running, write-dead until a human
    /// ran `flintctl start`.
    ///
    /// So ask the question the product already answers elsewhere: is
    /// replication INSIDE ITS HEALTHY BAND? Below the soft lag cap the master
    /// is not even delaying writes — by the write path's own definition
    /// replication is keeping up. `flintctl`'s rejoin wait made the same
    /// judgement first ("under LIVE write load seq_lag hovers above zero by
    /// design") and hardcoded 500 ms; this reads the seat's OWN
    /// `lag_soft_ms` instead, so an operator who retunes the cap through
    /// FLINTCONFIG retunes this with it and there is no second copy of the
    /// number to drift.
    ///
    /// `seq_lag == 0` still qualifies on its own: an idle pair reports lag_ms
    /// none, and idle is the most converged a pair can be.
    fn converged(&self) -> bool {
        if self.live_replicas < 1 {
            return false;
        }
        if self.seq_lag == Some(0) {
            return true;
        }
        let band = self.lag_soft_ms.unwrap_or(FALLBACK_LAG_SOFT_MS);
        self.lag_ms.is_some_and(|ms| ms < band)
    }

    /// May this node be handed a lineage?
    ///
    /// Since #176 a fresh replica answers the moment it starts, from inside
    /// its initial full sync, with `role:loading` and no epoch — so on the
    /// survivor rule alone ("reachable node with the highest epoch") a pair
    /// whose master died while its partner was re-seeding would promote a
    /// node holding a PARTIAL copy at epoch 0. Before #176 that pair simply
    /// had no reachable node and paged, which is the correct outcome and the
    /// one this preserves.
    ///
    /// The syncing node still counts as reachable everywhere else — for
    /// redundancy repair, for the dark-pair bootstrap, for `slow` detection
    /// — because it IS alive, and treating it as a corpse is the bug #176
    /// fixed. It is unpromotable, not absent.
    fn promotable(&self) -> bool {
        self.reachable && !self.loading
    }
}

/// Does a process still accept TCP connections on this address? A plain,
/// non-TLS connect answers "is the port open" at the KERNEL level: a
/// CPU-starved master whose app cannot answer FLINTINFO still reads as alive
/// here, because the kernel completes the handshake without the process being
/// scheduled. A dead process refuses (or resets) the connection; a partitioned
/// one times out. Either non-alive case falls through to the fast promote.
fn socket_open(addr: &str) -> bool {
    use std::net::ToSocketAddrs;
    let Ok(mut addrs) = addr.to_socket_addrs() else {
        return false;
    };
    addrs.any(|sa| std::net::TcpStream::connect_timeout(&sa, Duration::from_millis(500)).is_ok())
}

/// Should the pair promote now? A master that REFUSES the connection is a dead
/// process — promote after `confirm` ticks (fast, RTO-critical, the killed-
/// master path every chaos drill exercises; a refused connect returns instantly
/// so the streak accrues at the poll rate). A master whose socket still accepts
/// connections but whose app times out is ALIVE but slow (CPU starvation, a
/// compaction burst); promoting away from it just flaps, and on a uniformly-
/// loaded fleet the target is equally slow. Hold it for `slow_promote` of
/// WALL-CLOCK — not ticks: observe() blocks on the timeouts of an unresponsive
/// node, so ticks no longer run at the poll rate and a tick count would mis-time
/// the escape by an order of magnitude. `slow_elapsed` is how long the pair has
/// been in the alive-but-slow state.
fn should_promote(
    slow: bool,
    no_master_streak: u32,
    confirm: u32,
    slow_elapsed: Option<Duration>,
    slow_promote: Duration,
) -> bool {
    if slow {
        slow_elapsed.is_some_and(|e| e >= slow_promote)
    } else {
        no_master_streak >= confirm
    }
}

/// The pair's own master, self-fenced but still serving its replica (#168).
///
/// flint-server flips a master to read-only when its lease goes unrenewed, and
/// FLINTINFO renders `role:` FROM that read-only flag — so anything that
/// starves renewals past the TTL (under ADR-0018, losing the CP; before it,
/// a controller stall) leaves a pair with no master-CLAIMER even
/// though nothing died and nothing diverged. That state is self-perpetuating:
/// `last_converged` only advances while a legitimate master exists, so once
/// every master fences, the degraded-window gate refuses forever and the pair
/// never takes another write without an operator. Measured on a healthy
/// 2-pair fleet: a 10s controller stall took it to zero masters, and it was
/// still at zero 45s after the controller came back.
///
/// So recognise the state instead of paging on it. A reachable node at the
/// top epoch reporting `live_replicas >= 1` with `seq_lag == 0` has a replica
/// ATTACHED AND CAUGHT UP — and a replica still following this node cannot
/// itself have been promoted, so there is no successor to split-brain
/// against. Promoting it is the same master resuming, not a degraded-window
/// gamble, and the epoch bump fences any stale lineage exactly as an ordinary
/// promotion does.
///
/// Deliberately strict, because this bypasses a data-safety gate: the node
/// must hold the TOP epoch among reachable nodes (never an ex-master that a
/// successor has already superseded) and its replica must be exactly caught
/// up (`seq_lag == 0`, not merely draining), so "in sync" is observed, not
/// assumed.
/// The highest epoch anywhere in one poll's states — the number a promotion
/// is derived from (`top_epoch(..) + 1`) and the number a fence is issued at.
///
/// Split out of `tick` so BUG-0042's mechanism can be stated as a test rather
/// than as prose. `tick` polls the pair SEQUENTIALLY —
/// `self.nodes.iter().map(observe)` — one network round-trip per node, so the
/// states in a single vector are read at different instants. A poll that
/// straddles another controller's promotion therefore mixes a STALE role (the
/// winner had not yet claimed master when it was read) with a FRESH epoch (the
/// other member's had already advanced), and the promotion epoch comes from
/// the fresh half while "is there a master?" is answered from the stale one.
///
/// That is not a bug in this function. It is where the two facts that have to
/// agree stop agreeing, and naming it is what BUG-0042 needs before anyone
/// decides whether to guard it.
/// A reachable node claiming master at or above `top` — the reason to abandon
/// a promotion that was decided from an older read (BUG-0042).
///
/// `>= top` rather than "any master": a master claiming a LOWER epoch has been
/// superseded, and promoting past it is the correct action, not a race. Only a
/// claim at or above the epoch the proposal was going to be built on means the
/// decision was made against a pair that has since acquired one.
fn master_holds_top_epoch(states: &[Node], top: u32) -> Option<&Node> {
    states
        .iter()
        .find(|n| n.reachable && n.role == "master" && n.epoch >= top)
}

fn top_epoch(states: &[Node]) -> u32 {
    states.iter().map(|n| n.epoch).max().unwrap_or(0)
}

fn insync_lineage_holder(states: &[Node]) -> Option<&Node> {
    let top = states
        .iter()
        .filter(|n| n.promotable())
        .map(|n| n.epoch)
        .max()?;
    states
        .iter()
        .find(|n| n.promotable() && n.epoch == top && n.live_replicas >= 1 && n.seq_lag == Some(0))
}

/// The member this controller last OBSERVED holding the pair's full lineage,
/// still reachable but no longer claiming to be master (#171).
///
/// [`insync_lineage_holder`] asks "is someone RIGHT NOW provably holding the
/// full lineage", and to answer yes it needs a live replica: `live_replicas >=
/// 1 && seq_lag == Some(0)`. That question is UNANSWERABLE for a pair whose
/// master died or self-fenced and whose partner has not re-attached — FLINTINFO
/// renders `seq_lag` as the unknown sentinel whenever no live replica is
/// attached (`-1` since BUG-0095, the string "none" before it),
/// so BOTH members report `live_replicas 0` with an unknown `seq_lag` and
/// nothing can
/// satisfy it. The gate then refuses a pair that is sitting there intact, on
/// every tick, forever. Measured on the 5 TB scale run: two pairs of four
/// permanently write-dead with every node alive and holding its data.
///
/// So REMEMBER rather than re-derive. `remembered` is the member this
/// controller last watched hold the whole lineage — a legitimate master with a
/// caught-up replica, or the survivor it promoted itself. If that member is
/// still reachable AND at the top epoch, promoting it cannot lose an
/// acknowledged write: it had everything at the last observation, and this
/// branch only runs when the pair has NO master, so nothing can have advanced
/// past it since.
///
/// This is strictly MORE information than the live predicate, not weaker
/// fencing. A survivor that was never observed in sync — the genuine degraded
/// window, where the pair's data may only exist on a node we cannot reach —
/// matches nothing here and still pages.
fn remembered_lineage_holder<'a>(
    states: &'a [Node],
    remembered: &[(String, u32)],
) -> Option<&'a Node> {
    if remembered.is_empty() {
        return None;
    }
    let top = states
        .iter()
        .filter(|n| n.promotable())
        .map(|n| n.epoch)
        .max()?;
    // Any remembered member will do — master or the replica that was
    // following it (#191). On a plain master death the master's own entry is
    // a corpse and matches nothing; the replica's entry is the one that
    // saves the pair.
    //
    // A remembered member that has since been WIPED and is re-seeding is not
    // that member any more: it is loading, so it is not promotable, and the
    // memory of what it once held does not travel with the address (#176).
    remembered.iter().find_map(|(addr, epoch)| {
        states
            .iter()
            .find(|n| n.promotable() && n.epoch == top && n.epoch >= *epoch && &n.addr == addr)
    })
}

/// How much of the pair's stream `n` holds, in the numbering its last master
/// wrote (BUG-0305). A replica's cursor counts in that numbering already. The
/// master's own copy, fenced and now calling itself a replica, holds its
/// `latest_seq`: a self-fence flips it read-only and leaves `last_applied`
/// naming a position from some earlier life as a replica.
///
/// `None` ranks below any that can be placed: a build that reports neither
/// number, or a replica following another REPLICA of the pair, whose cursor
/// counts in that one's numbering and can be compared with nobody's here.
fn held(n: &Node, states: &[Node], last_master: Option<&(String, u32)>) -> Option<u64> {
    let chained = n.follows.as_ref().is_some_and(|up| {
        last_master.is_some_and(|(m, _)| m != up) && states.iter().any(|o| o.addr == *up)
    });
    if chained {
        return None;
    }
    let was_master = last_master.is_some_and(|(a, e)| *a == n.addr && *e == n.epoch)
        || (n.live_replicas > 0 && n.follows.is_none());
    if was_master {
        n.latest_seq
    } else {
        n.last_applied
    }
}

/// Which survivor to promote: the highest epoch, then the copy that holds the
/// most, then the lowest address.
///
/// The middle term is BUG-0305. Without it a pair of three whose master died
/// promoted whichever replica had the lower address, and one that was behind
/// took the pair back to where it stood, losing every acknowledged write the
/// other replica held; that one was then re-seeded from it.
///
/// The address still settles equal copies, so controllers in an HA set agree
/// (ADR-0004). Two that read a copy still draining its socket could differ;
/// `confirm` ticks after the master's death is far longer than that, and the
/// fencing record and the same-epoch fence rule settle it if they do.
fn freshest_survivor<'a>(
    states: &'a [Node],
    last_master: Option<&(String, u32)>,
) -> Option<&'a Node> {
    states.iter().filter(|n| n.promotable()).max_by_key(|n| {
        (
            n.epoch,
            held(n, states, last_master),
            std::cmp::Reverse(n.addr.as_str()),
        )
    })
}

/// ADR-0018 moved lease renewal OUT of the controller entirely. The renewer
/// that lived here (#168's decoupling) kept the fence anchored to this one
/// process: five scale runs in a row turned some flavour of controller
/// silence into a fleet-wide self-fence of healthy masters (#168, #171,
/// #172). Masters now renew their own lease against the control plane
/// (CPLEASE), and this controller's contribution to fencing is exactly one
/// write: CPFENCE, committed durably BEFORE any FLINTPROMOTE, which the old
/// master's next renewal trips over. Controller death now costs failover
/// capability while it lasts — and nothing else.
fn observe(addr: &str) -> Node {
    let mut node = Node {
        addr: addr.to_string(),
        reachable: false,
        socket_alive: false,
        why: String::new(),
        role: String::new(),
        loading: false,
        epoch: 0,
        live_replicas: 0,
        seq_lag: None,
        lag_ms: None,
        lag_soft_ms: None,
        latest_seq: None,
        last_applied: None,
        follows: None,
    };
    // MATCH, NOT `let ... else`, so the reason survives (OPS-0181). The
    // binding form discarded the io::Error, which is the one thing that says
    // WHICH failure this was. The control flow is unchanged: anything that is
    // not a non-null bulk reply takes the same path it always did.
    let info = call(addr, &[b"FLINTINFO"]);
    let raw = match info {
        Ok(Value::Bulk(Some(raw))) => raw,
        other => {
            let cause = match &other {
                Err(e) => e.to_string(),
                Ok(v) => format!("unexpected reply {v:?}"),
            };
            // Distinguish "down" from "up but FLINTINFO hiccup" with a PING.
            node.reachable = matches!(call(addr, &[b"PING"]), Ok(Value::Simple(s)) if s == "PONG");
            // App unresponsive: is the process DEAD (connection refused) or ALIVE
            // but slow (socket still accepts)? The promote decision needs this to
            // avoid flapping a starved-but-listening master to death.
            node.socket_alive = node.reachable || socket_open(addr);
            node.why = format!(
                "FLINTINFO {cause}; PING {}; socket {}",
                if node.reachable { "ok" } else { "no" },
                if node.socket_alive { "open" } else { "closed" }
            );
            return node;
        }
    };
    node.reachable = true;
    node.socket_alive = true;
    apply_flintinfo(&mut node, &String::from_utf8_lossy(&raw));
    node
}

/// Fold a FLINTINFO body into a [`Node`].
///
/// Split out of [`observe`] so it can be driven without a socket: what a
/// controller decides about a pair is a pure function of these lines, and the
/// one property that matters most -- an UNKNOWN lag must never read as a
/// converged one -- is otherwise only observable through a live fleet.
fn apply_flintinfo(node: &mut Node, body: &str) {
    for line in body.split(['\r', '\n']).filter(|l| !l.is_empty()) {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        match k {
            "role" => node.role = v.to_string(),
            // Only an explicit 1 means loading. A seat from a build before
            // #176 has no such line, and during a rolling upgrade it must
            // keep reading exactly as it did before.
            "loading" => node.loading = v == "1",
            "live_replicas" => node.live_replicas = v.parse().unwrap_or(0),
            // UNKNOWN IS A PARSE FAILURE, DELIBERATELY. All three render
            // `-1` with no live replica (BUG-0095 -- the word "none" before
            // it), and every one of them is a `u64` here, so an unsigned
            // parse rejects the sentinel and `parse().ok()` remains the whole
            // "unknown" handling. That is load-bearing rather than lucky:
            // widening any of these to a signed type would silently turn "no
            // replica" into a lag of minus one, which `converged` would then
            // read as better than caught up.
            "seq_lag" => node.seq_lag = v.parse().ok(),
            "lag_ms" => node.lag_ms = v.parse().ok(),
            "lag_soft_ms" => node.lag_soft_ms = v.parse().ok(),
            "latest_seq" => node.latest_seq = v.parse().ok(),
            "last_applied" => node.last_applied = v.parse().ok(),
            "replica_of" => node.follows = (v != "-").then(|| v.to_string()),
            "role_epoch" => {
                node.epoch = v
                    .trim_matches(|c| c == '(' || c == ')')
                    .split(',')
                    .nth(1)
                    .and_then(|c| c.parse().ok())
                    .unwrap_or(0);
            }
            _ => {}
        }
    }
}

/// Read-only knobs shared by every pair this controller drives.
struct Config {
    poll: Duration,
    confirm: u32,
    /// Patience for a master that still accepts TCP connections but whose app
    /// is unresponsive (slow, not dead) before promoting anyway. Far longer
    /// than `poll * confirm` so a compaction burst or a CPU-starved node does
    /// not flap. See `required_no_master_ticks`.
    slow_promote: Duration,
    max_stale: Duration,
    min_replicas: u32,
    /// Positive enables the rebalance planner. The value is the deadband
    /// fraction — imbalance below it is left alone. Without
    /// --rebalance-execute the plan is only logged (dry run).
    rebalance_deadband: f64,
    /// Execute planned moves (FLINTMIGRATEIN cutovers) instead of logging.
    rebalance_execute: bool,
    /// Executor pacing: at most this many slots ship per rebalance cycle;
    /// convergence happens over several observe→plan→move cycles.
    max_slots_per_cycle: usize,
    /// Control plane to COMMIT slot-ownership truth to after each
    /// successful cutover (Option B: CPSETSLOT `<ns>` `<slot>` `<new-owner>`).
    /// None = no CP (static drills): proxies learn via -MOVED as before.
    commit_cp: Option<String>,
    /// Nodes to run MIGRATION RECOVERY over (separate from failover, since
    /// these are independent masters, not a pair). On restart the controller
    /// observes their in-flight migration records and resumes or rolls back.
    recover_nodes: Vec<String>,
    /// Snapshot root directory (any mounted path; S3 via mount/sync on the
    /// same layout). Enables BOTH the schedule (periodic FLINTSNAPSHOT on
    /// each managed master into `<root>`/`<pair-label>`/) and disaster restore
    /// (whole-pair loss -> spawn a spare seeded from LATEST, which asserts
    /// mastership in a bumped generation).
    snapshot_root: Option<String>,
    snapshot_interval: Duration,
    /// How the rebalancer scores pair load. Open stack: `size` (balance by
    /// data). The private plane ships a `traffic` policy (balance by
    /// ops/second) behind the same `BalancePolicy` seam. Selected by
    /// --balance-policy; unknown names fail fast at startup.
    balance_policy: Box<dyn planner::BalancePolicy>,
    bin: String,
    id: String,
}

/// Clears a pair's `snapshot_inflight` flag on drop, INCLUDING on unwind.
///
/// The flag exists so at most one snapshot is in flight per pair. Clearing it
/// with a trailing statement made "at most one" mean "at most one, ever" the
/// first time the thread panicked, because the scheduler only starts a snapshot
/// when it can swap the flag from false. A pair that stops snapshotting stops
/// producing rewind candidates, and a rejoin with no candidate past the branch
/// point takes the full re-seed (BUG-0071).
struct SnapshotInflightGuard(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for SnapshotInflightGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

/// One replica set the controller drives, with its own failover state. The
/// controller ticks each pair independently every sweep; a group is just N
/// pairs. Decision-only pairs have empty `slots` (external node lifecycle);
/// managed pairs are supervised (bootstrap + spare respawn).
struct Pair {
    label: String,
    nodes: Vec<String>,
    slots: Vec<Slot>,
    managed: bool,
    last_converged: Instant,
    converged_ever: bool,
    no_master_streak: u32,
    /// What the ticks behind `no_master_streak` actually SAW, newest last.
    ///
    /// OPS-0181: a production failover whose trigger nothing recorded. The
    /// controller promotes on `no_master_streak >= confirm` — three polls
    /// about 300 ms apart — and logged only the outcome, `PROMOTED … at
    /// (0,65)`. Nothing said which node was polled, what came back, or why,
    /// and nothing else can stand in: the finest-grained view the ops lane
    /// has is a Prometheus scrape tens of seconds wide, so a 300 ms event is
    /// invisible to it by construction. The controller is the only possible
    /// witness.
    ///
    /// Filled ONLY on the no-master path, so a healthy fleet allocates
    /// nothing. Capped, because the alive-but-slow path holds for
    /// `slow_promote` of wall-clock and would otherwise grow a string per
    /// tick for minutes.
    no_master_ticks: Vec<String>,
    /// When the pair first had no legit master but a node still ACCEPTING TCP
    /// (alive-but-slow). Wall-clock, not ticks: observe() blocks on an
    /// unresponsive node's probe timeouts, so the loop is observe-bound rather
    /// than poll-bound, and a tick count would badly mis-time the escalation.
    slow_since: Option<Instant>,
    /// One "detected" journal per outage, not one per tick.
    outage_announced: bool,
    /// A planned handover's hold (BUG-0207): ask the CP again no sooner than
    /// this, so a held pair costs one CP round trip a second, not one a tick.
    hold_recheck_at: Option<Instant>,
    /// One "holding" log line per hold, not one per tick.
    hold_announced: bool,
    slot_miss: Vec<u32>,
    slot_cooldown: Vec<Instant>,
    slot_child: Vec<Option<std::process::Child>>,
    last_page: Option<Instant>,
    /// Consecutive ticks with ZERO reachable nodes; bootstrap/restore only
    /// past `confirm` — a transient double-blip must not wipe live nodes.
    dark_streak: u32,
    last_snapshot: Instant,
    /// (addr, epoch) of every member last OBSERVED holding the full lineage:
    /// a legitimate master AND the caught-up replica following it, or the
    /// survivor this controller promoted. Read only by the degraded-window
    /// gate, to recover a pair whose lineage holder is alive but has lost its
    /// replica (#171) — the case `insync_lineage_holder` structurally cannot
    /// answer.
    ///
    /// A LIST, not one member, because remembering only the master is useless
    /// in the case that matters: when the master dies, the remembered holder
    /// is the corpse (#191).
    last_insync: Vec<(String, u32)>,
    /// (addr, epoch) of the master last seen serving, or promoted by this
    /// controller. It says whose own sequence numbers the replicas' cursors
    /// count in, which is what [`held`] compares by.
    last_master: Option<(String, u32)>,
    /// A scheduled snapshot of this pair is still running on its own thread.
    /// At most one in flight per pair; the SWEEP never waits on it (#172).
    snapshot_inflight: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl Pair {
    fn new(label: String, nodes: Vec<String>, slots: Vec<Slot>, managed: bool) -> Self {
        let n = slots.len();
        Self {
            label,
            nodes,
            managed,
            last_converged: Instant::now(),
            converged_ever: false,
            no_master_streak: 0,
            no_master_ticks: Vec::new(),
            slow_since: None,
            outage_announced: false,
            hold_recheck_at: None,
            hold_announced: false,
            slot_miss: vec![0; n],
            slot_cooldown: vec![Instant::now(); n],
            slot_child: (0..n).map(|_| None).collect(),
            last_page: None,
            dark_streak: 0,
            last_snapshot: Instant::now(),
            last_insync: Vec::new(),
            last_master: None,
            snapshot_inflight: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            slots,
        }
    }

    fn decision(label: String, nodes: Vec<String>) -> Self {
        Self::new(label, nodes, Vec::new(), false)
    }

    fn managed(label: String, slots: Vec<Slot>) -> Self {
        let nodes = slots
            .iter()
            .map(|s| format!("127.0.0.1:{}", s.port))
            .collect();
        Self::new(label, nodes, slots, true)
    }

    /// Reap the previous child in slot `i` before recording the new one, so a
    /// long-running supervisor never accumulates defunct processes.
    fn reap(&mut self, i: usize, child: std::process::Child) {
        if let Some(mut old) = self.slot_child[i].replace(child) {
            let _ = old.kill();
            let _ = old.wait();
        }
    }

    /// Observe this pair's load for the rebalance planner: the reachable
    /// master's TOTAL key count across ALL namespaces (summed from
    /// FLINTSLOTSTATS — DBSIZE is namespace-scoped since tenancy, so it
    /// would read 0 on a node whose data lives in tenant namespaces), plus
    /// that master's address (the endpoint the executor ships from/to).
    fn observe_fill(
        &self,
        policy: &dyn planner::BalancePolicy,
    ) -> Option<(planner::PairLoad, String)> {
        for addr in &self.nodes {
            let n = observe(addr);
            if n.reachable && n.role == "master" {
                // The policy maps the master's per-slot stats to the single
                // load number the planner balances on. `size` (open default)
                // sums key counts; other policies weigh the same stats
                // differently without changing the planner. A placed
                // tenant's keys count (ADR-0053): they fill the pair as any
                // others do, and a pair full of one must not be sent more.
                // `execute_move` is what leaves them where they are.
                let fill = policy.pair_load(&slot_stats(addr));
                return Some((
                    planner::PairLoad {
                        label: self.label.clone(),
                        fill,
                    },
                    addr.clone(),
                ));
            }
        }
        None
    }

    /// Page at most every 2s per pair, so a persistently degraded pair does
    /// not spam the log or (via a blocking sleep) starve the other pairs.
    fn page(&mut self, msg: std::fmt::Arguments) {
        if self
            .last_page
            .is_none_or(|t| t.elapsed() > Duration::from_secs(2))
        {
            elog!("{msg}");
            self.last_page = Some(Instant::now());
        }
    }

    /// One observe→decide pass for this pair.
    fn tick(&mut self, cfg: &Config) {
        let states: Vec<Node> = self.nodes.iter().map(|a| observe(a)).collect();

        // Managed bootstrap / disaster restore: nothing reachable for
        // `confirm` ticks → launch slot0 as master (seeded from the latest
        // snapshot when one exists — whole-pair loss), rest as fresh
        // replicas of it. Confirm-gated: a transient blip where both nodes
        // miss one poll must not wipe live processes.
        if self.managed && states.iter().all(|n| !n.reachable) {
            self.dark_streak += 1;
            if self.dark_streak < cfg.confirm {
                return;
            }
            self.dark_streak = 0;
            let snap_dir = cfg
                .snapshot_root
                .as_ref()
                .map(|r| format!("{r}/{}", self.label));
            let restore = snap_dir
                .as_deref()
                .filter(|d| std::path::Path::new(d).join("LATEST").exists());
            if let Some(root) = restore {
                elog!(
                    "[{}][{}] WHOLE PAIR DARK — restoring spare from snapshot root {root}",
                    cfg.id,
                    self.label
                );
            } else {
                elog!("[{}][{}] bootstrapping managed pair", cfg.id, self.label);
            }
            let c0 = spawn_slot(&cfg.bin, &self.slots[0], None, cfg.min_replicas, restore);
            self.reap(0, c0);
            let master_addr = self.nodes[0].clone();
            std::thread::sleep(Duration::from_millis(600));
            for i in 1..self.slots.len() {
                let c = spawn_slot(
                    &cfg.bin,
                    &self.slots[i],
                    Some(&master_addr),
                    cfg.min_replicas,
                    None,
                );
                self.reap(i, c);
            }
            std::thread::sleep(Duration::from_millis(400));
            return;
        }

        let masters: Vec<&Node> = states
            .iter()
            .filter(|n| n.reachable && n.role == "master")
            .collect();
        let max_epoch = top_epoch(&states);

        // Legitimate master = reachable master with the highest epoch; ties
        // broken by LOWEST address so every controller in the HA set picks
        // the same winner (ADR-0004 tie-break, applied identically here and
        // in the fence rule below).
        let legit = masters
            .iter()
            .max_by_key(|n| (n.epoch, std::cmp::Reverse(n.addr.as_str())))
            .copied();

        if let Some(legit) = legit {
            let legit_addr = legit.addr.clone();
            let legit_converged = legit.converged();
            self.last_master = Some((legit_addr.clone(), legit.epoch));
            self.no_master_streak = 0;
            self.no_master_ticks.clear();
            self.slow_since = None;
            self.outage_announced = false;
            self.hold_recheck_at = None;
            self.hold_announced = false;
            // Snapshot schedule (Tier-0, design.md §2.9): a periodic durable
            // checkpoint of each managed master into <root>/<pair-label>/.
            // This is what makes whole-pair loss survivable (spare restore
            // above) instead of a total-loss page.
            //
            // OFF THE SWEEP THREAD (#172). This used to run inline with a
            // 30s call_slow budget — and on a loaded fleet a snapshot USES
            // that budget, so one snapshot round blinded the controller for
            // up to pairs x 30s: no probes, no promotions, no CPCONTROLLER
            // registration. That is the "controller goes silent for ~50s"
            // signature from scale runs 12 and 14 — the sweep was not dead,
            // it was in here, and every local drill missed it because a
            // loopback snapshot of a toy dataset is instant. The sweep now
            // only SCHEDULES: the call runs on its own thread, one in
            // flight per pair, and the interval is measured schedule-to-
            // schedule (a failing snapshot retries next interval instead of
            // hammering every tick — logged either way).
            if let Some(root) = &cfg.snapshot_root
                && self.last_snapshot.elapsed() >= cfg.snapshot_interval
                && !self
                    .snapshot_inflight
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                self.last_snapshot = Instant::now();
                let dir = format!("{root}/{}", self.label);
                let addr = legit_addr.clone();
                let id = cfg.id.clone();
                let label = self.label.clone();
                let inflight = std::sync::Arc::clone(&self.snapshot_inflight);
                std::thread::spawn(move || {
                    // BUG-0073. The reset must survive an UNWIND, so it is a
                    // guard rather than a trailing statement.
                    //
                    // It used to be the last line of this closure. A panic
                    // anywhere above it -- in call_slow's parse, in
                    // journal_event's I/O, in a poisoned lock -- skipped it,
                    // and `snapshot_inflight` stayed true forever. The
                    // scheduler's `swap(true)` then sees true on every tick and
                    // this pair NEVER SNAPSHOTS AGAIN, silently: no snapshots
                    // looks exactly like an interval that has not elapsed.
                    //
                    // The cost is not a missing metric. try_rewind needs a
                    // snapshot at or after the branch point; without one the
                    // next failover takes the full re-seed, which is BUG-0071's
                    // 94.2 s write blackout at min-replicas-to-write=1. One
                    // panic converts every later failover for that pair into
                    // the worst case.
                    let _reset = SnapshotInflightGuard(inflight);
                    match call_slow(
                        &addr,
                        &[b"FLINTSNAPSHOT", dir.as_bytes()],
                        Duration::from_secs(30),
                    ) {
                        Ok(Value::Simple(reply)) => journal_event(
                            &id,
                            flint_journal::EventKind::SnapshotTaken,
                            &addr,
                            None,
                            &format!("scheduled snapshot into {dir}: {reply}"),
                        ),
                        other => {
                            elog!("[{id}][{label}] snapshot on {addr} failed: {other:?}")
                        }
                    }
                });
            }
            // Any other reachable master-claimer is a zombie: fence it.
            for m in &masters {
                if m.addr != legit_addr {
                    fence(&cfg.id, &m.addr, max_epoch + 1);
                }
            }
            if legit_converged {
                if !self.converged_ever {
                    // First convergence this process-life: auto-failover is
                    // now armed for this pair. Journaled so orchestration
                    // (flintctl) can wait for supervision instead of hoping.
                    journal_event(
                        &cfg.id,
                        flint_journal::EventKind::Supervised,
                        &self.label,
                        None,
                        "pair observed converged; auto-failover armed",
                    );
                }
                self.last_converged = Instant::now();
                self.converged_ever = true;
                // Remember WHO held it. The degraded-window gate needs this
                // later, when this same node may be alive but replica-less and
                // therefore unable to prove the same thing about itself (#171).
                //
                // BOTH SIDES, not just the master (#191). Remembering only the
                // master makes the memory useless in the case it exists for:
                // on a plain master death the remembered holder IS the corpse,
                // so `remembered_lineage_holder` finds nothing reachable and
                // the gate refuses a pair whose healthy in-sync replica is
                // sitting right there. Measured: 137 consecutive refusals with
                // the replica up the whole time.
                //
                // The replica is a sound entry precisely because this branch
                // ran: the pair was observed converged, so the replica held
                // everything the master had at that observation. Promoting it
                // can still lose writes the master acked afterwards — but that
                // is ordinary async-replication failover, bounded by the same
                // published RPO as any promotion, and the epoch bump fences
                // the old master exactly as one does. What it is NOT is the
                // degraded window this gate guards against, where the pair's
                // data may only exist on a node nobody can reach.
                self.last_insync = vec![(legit_addr.clone(), legit.epoch)];
                self.last_insync.extend(
                    states
                        .iter()
                        .filter(|n| n.reachable && n.addr != legit_addr && n.role == "replica")
                        .map(|n| (n.addr.clone(), legit.epoch)),
                );
            }

            // Redundancy repair (managed): a non-master slot dead for
            // `confirm` ticks is respawned as a FRESH replica of the current
            // master. A cooldown after a respawn avoids thrash while it syncs.
            if self.managed {
                for i in 0..self.slots.len() {
                    let slot_addr = format!("127.0.0.1:{}", self.slots[i].port);
                    if slot_addr == legit_addr {
                        self.slot_miss[i] = 0;
                        continue;
                    }
                    let reachable = states
                        .iter()
                        .find(|n| n.addr == slot_addr)
                        .is_some_and(|n| n.reachable);
                    if reachable || Instant::now() < self.slot_cooldown[i] {
                        if reachable {
                            self.slot_miss[i] = 0;
                        }
                        continue;
                    }
                    self.slot_miss[i] += 1;
                    if self.slot_miss[i] >= cfg.confirm {
                        elog!(
                            "[{}][{}] slot :{} dead — respawning as fresh replica of {legit_addr}",
                            cfg.id,
                            self.label,
                            self.slots[i].port
                        );
                        let c = spawn_slot(
                            &cfg.bin,
                            &self.slots[i],
                            Some(&legit_addr),
                            cfg.min_replicas,
                            None,
                        );
                        self.reap(i, c);
                        self.slot_miss[i] = 0;
                        self.slot_cooldown[i] = Instant::now() + Duration::from_secs(20);
                    }
                }
            }
            return;
        }

        // No reachable master. A master that still ACCEPTS connections but whose
        // app is unresponsive is alive-but-slow, not dead: promoting away from it
        // just flaps (and on a uniformly-loaded fleet the target is equally slow).
        // Require far more confirmation for that case than for a dead process.
        self.no_master_streak += 1;
        // RECORD THE TICK (OPS-0181). Every node's own account of this poll,
        // so the promotion below can say what it was made of. `why` is empty
        // for a node that answered, which is itself the finding when a pair
        // has no master and every member replied.
        {
            const MAX_TICKS: usize = 12;
            let seen = states
                .iter()
                .map(|n| {
                    if n.why.is_empty() {
                        format!("{} role:{:?} epoch:{}", n.addr, n.role, n.epoch)
                    } else {
                        format!("{} {}", n.addr, n.why)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            self.no_master_ticks
                .push(format!("t{}: {seen}", self.no_master_streak));
            // Keep the FIRST tick and the most recent ones: the first is where
            // the fault began, and dropping it to make room for the hundredth
            // slow-path tick would discard the only one that says what started
            // this.
            if self.no_master_ticks.len() > MAX_TICKS {
                self.no_master_ticks.remove(1);
            }
        }
        let slow = states.iter().any(|n| !n.reachable && n.socket_alive);
        if slow {
            self.slow_since.get_or_insert_with(Instant::now);
        } else {
            self.slow_since = None;
        }
        let slow_elapsed = self.slow_since.map(|t| t.elapsed());
        if !should_promote(
            slow,
            self.no_master_streak,
            cfg.confirm,
            slow_elapsed,
            cfg.slow_promote,
        ) {
            return;
        }
        // A PLANNED HANDOVER IS NOT AN OUTAGE (BUG-0207). `flintctl`'s
        // controlled failover demotes the old master, drains and only then
        // promotes, so its no-master gap is longer than `confirm` ticks; on
        // every roll from rc.76 to rc.79 this controller promoted the
        // just-demoted master into that gap and the roll then promoted the new
        // one at the SAME role epoch. The handover now takes a hold on the CP
        // before it demotes, and this asks for it before announcing an outage.
        //
        // FAILS OPEN: an old CP (unknown verb), an unreachable one, or no
        // `--commit-cp` at all reads as "no hold" -- a CP that cannot be asked
        // must never stop a failover. The streak is kept, so when the hold ends
        // with still no master this promotes on the next tick, as before.
        if let Some(cp) = &cfg.commit_cp {
            if self.hold_recheck_at.is_some_and(|t| Instant::now() < t) {
                return;
            }
            let member = self.nodes.first().cloned().unwrap_or_default();
            match handover_hold_ms(cp, &member) {
                Some(ms) if ms > 0 => {
                    if !self.hold_announced {
                        self.hold_announced = true;
                        elog!(
                            "[{}][{}] holding: a planned handover is in progress on this pair (CP hold, {ms} ms left) -- not promoting into its gap",
                            cfg.id,
                            self.label
                        );
                    }
                    self.hold_recheck_at =
                        Some(Instant::now() + Duration::from_millis(ms.min(1_000)));
                    return;
                }
                _ => {
                    if self.hold_announced {
                        elog!(
                            "[{}][{}] the handover's hold ended with no master on the pair -- resuming failover",
                            cfg.id,
                            self.label
                        );
                    }
                    self.hold_announced = false;
                    self.hold_recheck_at = None;
                }
            }
        }
        if !self.outage_announced {
            self.outage_announced = true;
            journal_event(
                &cfg.id,
                flint_journal::EventKind::Detected,
                &self.label,
                None,
                if slow {
                    "master unresponsive but still listening — slow past patience window"
                } else {
                    "master unreachable, confirmed across required ticks"
                },
            );
        }

        // Degraded-window gate: only auto-promote a recently-converged pair —
        // UNLESS the pair is holding its own self-fenced master with a
        // caught-up replica (#168). That pair is provably in sync, and
        // refusing it is precisely what turns a few seconds of controller
        // unavailability into a permanent, fleet-wide write outage: no master
        // means no convergence, and no convergence means this gate refuses
        // forever.
        if !self.converged_ever || self.last_converged.elapsed() > cfg.max_stale {
            match insync_lineage_holder(&states) {
                Some(h) => {
                    elog!(
                        "[{}][{}] no master-claimer, but {} holds the top epoch with a caught-up replica — self-fenced, recovering it (#168)",
                        cfg.id,
                        self.label,
                        h.addr
                    );
                    journal_event(
                        &cfg.id,
                        flint_journal::EventKind::Detected,
                        &self.label,
                        None,
                        "self-fenced master still serving a caught-up replica: recovering, not a degraded window",
                    );
                }
                // Nobody can prove it RIGHT NOW. Fall back to what this
                // controller already watched happen (#171): a replica-less
                // lineage holder cannot satisfy the live predicate however
                // intact it is, and refusing it turns a pair that is sitting
                // there whole into a permanent write outage.
                None => match remembered_lineage_holder(&states, &self.last_insync) {
                    Some(h) => {
                        elog!(
                            "[{}][{}] no master-claimer and no PROVABLE in-sync node, but {} is the member last observed holding the lineage and still holds the top epoch — recovering it (#171)",
                            cfg.id,
                            self.label,
                            h.addr
                        );
                        journal_event(
                            &cfg.id,
                            flint_journal::EventKind::Detected,
                            &self.label,
                            None,
                            "lineage holder alive but replica-less: recovering on the last observation, not a degraded window",
                        );
                    }
                    None => {
                        let (id, label, ms) = (cfg.id.clone(), self.label.clone(), cfg.max_stale);
                        // SAY WHICH of the two refusals this is. They call for
                        // opposite responses — one needs a spare or an S3
                        // restore, the other needs whichever remembered member
                        // is down brought back — and the message used to
                        // report both as "no member was ever observed holding
                        // the lineage", which was simply false whenever
                        // last_insync held a dead master (#191).
                        let why = if self.last_insync.is_empty() {
                            "no member was ever observed holding the lineage".to_string()
                        } else {
                            format!(
                                "the member(s) observed holding it are not reachable at the top epoch now [{}]",
                                self.last_insync
                                    .iter()
                                    .map(|(a, e)| format!("{a}@{e}"))
                                    .collect::<Vec<_>>()
                                    .join(" ")
                            )
                        };
                        self.page(format_args!(
                            "[{id}][{label}] no master and pair not converged within {ms:?}, and {why} — REFUSING (degraded window; needs spare/S3). PAGE."
                        ));
                        self.no_master_streak = 0;
                        return;
                    }
                },
            }
        }

        // Survivor = PROMOTABLE node with the highest epoch, then the copy
        // that holds the most (BUG-0305), ties by lowest address
        // (deterministic across the HA set). Promotable rather than
        // merely reachable because a node re-seeding from scratch answers
        // now (#176) while holding a partial copy at epoch 0 — see
        // `Node::promotable`.
        let Some(survivor) = freshest_survivor(&states, self.last_master.as_ref()) else {
            let (id, label) = (cfg.id.clone(), self.label.clone());
            self.page(format_args!(
                "[{id}][{label}] no promotable node in the pair — cannot fail over. PAGE."
            ));
            self.no_master_streak = 0;
            return;
        };

        // RE-READ BEFORE ACTING, BECAUSE THE DECISION WAS MADE ON AN OLDER ONE
        // (BUG-0042).
        //
        // `states` came from the top of this tick, and `tick` polls the pair
        // SEQUENTIALLY -- one network round-trip per node -- so the two
        // members were not even read at the same instant. Between that poll
        // and here sit `confirm` ticks of patience, a journal write and,
        // shortly, a CPFENCE with up to three attempts and a leader hop. A
        // peer controller can win the whole promotion inside that window, and
        // nothing above would notice: "there is no master" is answered from
        // the old read, and no predicate over those bytes can see a master
        // that appeared after they were taken.
        //
        // So ask again. This is deliberately BEFORE the CPFENCE: that record
        // durably names the survivor as its pair's master-of-record and the
        // real master's next renewal trips over it, so abandoning after it
        // would fence a healthy master to avoid a redundant promotion.
        //
        // It NARROWS the window rather than closing it -- a promotion landing
        // between this read and the FLINTPROMOTE still gets through, which is
        // the bounded transient ADR-0004 permits. Closing it entirely would
        // mean promoting at the epoch the proposal was VALIDATED against, a
        // much larger change.
        //
        // Silent on #168 and #171: both recover a node that reads
        // `role:replica` at the top epoch -- self-fenced, alive -- and a
        // re-read still shows `replica`. This refuses only a pair that has
        // acquired a master-CLAIMER since the decision was taken.
        let recheck: Vec<Node> = self.nodes.iter().map(|a| observe(a)).collect();
        if let Some(m) = master_holds_top_epoch(&recheck, max_epoch) {
            elog!(
                "[{}][{}] abandoning the promotion of {}: {} claims master at epoch {} on a re-read, so the decision was taken against a pair that has since acquired one",
                cfg.id,
                self.label,
                survivor.addr,
                m.addr,
                m.epoch
            );
            journal_event(
                &cfg.id,
                flint_journal::EventKind::Detected,
                &self.label,
                None,
                "a master appeared between the decision and the promotion: abandoned, not fenced",
            );
            self.no_master_streak = 0;
            return;
        }

        let next = max_epoch + 1;
        // THE FENCING RECORD, BEFORE THE PROMOTION (ADR-0018). CPFENCE
        // durably names the survivor as its pair's master-of-record; the old
        // master's next CPLEASE renewal trips over it (-SUPERSEDED) and
        // fences within a renewal interval, even if this controller never
        // reaches it. A promotion whose record cannot commit does NOT happen:
        // promoting without it would reopen the split-brain window the lease
        // exists to close. This inverts ADR-0004's "failover must not depend
        // on the CP" — deliberately, and argued in the ADR: the CP has a
        // quorum under it; this process, as five scale runs proved, does not.
        if let Some(cp) = &cfg.commit_cp {
            let mut fenced = false;
            for _ in 0..3 {
                // An HA control plane serves lease writes only at its
                // LEADER; a follower answers `-LEADER <addr>`. Follow one
                // hop per attempt, fresh each time (leadership moves).
                let mut reply = call(cp, &[b"CPFENCE", survivor.addr.as_bytes()]);
                if let Ok(Value::Error(e)) = &reply
                    && let Some(leader) = e.strip_prefix("LEADER ")
                {
                    reply = call(leader.trim(), &[b"CPFENCE", survivor.addr.as_bytes()]);
                }
                if matches!(reply, Ok(Value::Simple(_))) {
                    fenced = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            if !fenced {
                let (id, label) = (cfg.id.clone(), self.label.clone());
                self.page(format_args!(
                    "[{id}][{label}] cannot commit the fencing record (CPFENCE {} at {cp}) — REFUSING to promote without it. PAGE.",
                    survivor.addr
                ));
                self.no_master_streak = 0;
                return;
            }
        }
        // WHAT THE STREAK WAS MADE OF, before the outcome (OPS-0181).
        //
        // Emitted here rather than beside the PROMOTED line so it survives a
        // promotion that FAILS: "we decided to promote and could not" needs
        // the evidence at least as much as a promotion that worked, and the
        // arms below return early on several paths.
        //
        // Three strings on a path that only runs when a promotion is already
        // happening. The RTO-critical work is the FLINTPROMOTE call under it.
        if !self.no_master_ticks.is_empty() {
            elog!(
                "[{}][{}] no master for {}/{} ticks ({}) — promoting {}",
                cfg.id,
                self.label,
                self.no_master_streak,
                cfg.confirm,
                self.no_master_ticks.join(" | "),
                survivor.addr
            );
        }
        match call(
            &survivor.addr,
            &[b"FLINTPROMOTE", b"0", next.to_string().as_bytes()],
        ) {
            Ok(Value::Simple(s)) => {
                elog!(
                    "[{}][{}] PROMOTED {} at (0,{next}): {s}",
                    cfg.id,
                    self.label,
                    survivor.addr
                );
                journal_event(
                    &cfg.id,
                    flint_journal::EventKind::PromoteIssued,
                    &survivor.addr,
                    Some(format!("(0,{next})")),
                    "epoch-fenced promotion of the freshest survivor",
                );
                // The proxies were already told: CPFENCE (above) bumps the
                // CP's version and wakes every proxy parked in CPWATCH,
                // subsuming the CPPROMOTED hint this arm used to send after
                // the promote (#91 → ADR-0018). The push now precedes the
                // promotion instead of trailing it, and it is durable.
                self.converged_ever = false; // new master has no replica yet
                // ...but it IS the lineage holder as of right now, and it will
                // not be able to demonstrate that until a replica re-attaches.
                // Without this the pair is unrecoverable for exactly that
                // window if the fresh master then fences (#171).
                // REPLACES the list rather than appending: the pair's lineage
                // restarts here, and the member this promotion just fenced
                // must never be remembered as a holder at the new epoch.
                self.last_insync = vec![(survivor.addr.clone(), next)];
                self.last_master = Some((survivor.addr.clone(), next));
                self.no_master_streak = 0;
                // TELL THE OTHER MEMBERS WHERE THE ROLE WENT (BUG-0076).
                //
                // Nothing else does. A replica reads --replica-of once, at
                // startup, so on a pair of three the survivor that was neither
                // killed nor promoted goes on dialling the DEAD master
                // forever: every member up, right roles, right epochs, and the
                // pair quietly running single-copy. On a two-member pair this
                // was invisible, because the only other member is the one
                // `restart-node` brings back with a freshly computed master --
                // the re-point was a side effect of a restart that every
                // survivor happened to get.
                //
                // Best-effort and unordered: this moves an ADDRESS, not a
                // decision. Whether that copy may resume from its cursor is
                // still the new master's FLINTSYNC attach guard's call, which
                // refuses anything past the promotion fence and sends it to a
                // re-seed. A member that is down or refuses is no worse off
                // than before this existed -- it is exactly where BUG-0076
                // left every one of them -- so a failure here is logged and
                // never allowed to fail the promotion that already succeeded.
                for other in states.iter().filter(|n| n.addr != survivor.addr) {
                    match call(&other.addr, &[b"FLINTFOLLOW", survivor.addr.as_bytes()]) {
                        Ok(Value::Simple(_)) => elog!(
                            "[{}][{}] re-pointed {} at {}",
                            cfg.id,
                            self.label,
                            other.addr,
                            survivor.addr
                        ),
                        Ok(v) => elog!(
                            "[{}][{}] {} declined to follow {}: {v:?}",
                            cfg.id,
                            self.label,
                            other.addr,
                            survivor.addr
                        ),
                        Err(e) => elog!(
                            "[{}][{}] {} unreachable to re-point ({e}); it re-points when \
                             flintctl restarts it",
                            cfg.id,
                            self.label,
                            other.addr
                        ),
                    }
                }
            }
            // -FENCED here means another controller already promoted at this
            // or a higher epoch: the desired outcome exists, so it's fine.
            Ok(Value::Error(e)) if e.starts_with("FENCED") => {
                elog!(
                    "[{}][{}] promotion fenced (another controller won): {e}",
                    cfg.id,
                    self.label
                );
                self.no_master_streak = 0;
            }
            other => elog!(
                "[{}][{}] promotion of {} failed: {other:?}",
                cfg.id,
                self.label,
                survivor.addr
            ),
        }
    }
}

/// Parse "PORT:DIR,PORT:DIR" into a pair's slots.
fn parse_slots(spec: &str) -> Vec<Slot> {
    spec.split(',')
        .map(|pair| {
            let (p, d) = pair.split_once(':').expect("PORT:DIR");
            Slot {
                port: p.parse().expect("port"),
                dir: d.to_string(),
            }
        })
        .collect()
}

/// Build the pairs from CLI. Single-pair flags (--nodes / --manage-slots) are
/// preserved; multi-pair flags (--pairs / --manage-pairs) separate pairs with
/// ';'. A group is expressed as several pairs to one controller.
fn build_pairs() -> Vec<Pair> {
    if let Some(spec) = arg("--manage-pairs") {
        return spec
            .split(';')
            .enumerate()
            .map(|(i, p)| Pair::managed(format!("g{i}"), parse_slots(p)))
            .collect();
    }
    if let Some(spec) = arg("--manage-slots") {
        return vec![Pair::managed("g0".into(), parse_slots(&spec))];
    }
    if let Some(spec) = arg("--pairs") {
        return spec
            .split(';')
            .enumerate()
            .map(|(i, p)| Pair::decision(format!("g{i}"), p.split(',').map(String::from).collect()))
            .collect();
    }
    if let Some(spec) = arg("--nodes") {
        return vec![Pair::decision(
            "g0".into(),
            spec.split(',').map(String::from).collect(),
        )];
    }
    Vec::new()
}

/// The build stamp this controller registers with the CP (ADR-0014 D1).
/// One definition for every Flint binary; see the flint-build crate.
fn build_version() -> String {
    flint_build::version(env!("CARGO_PKG_VERSION"))
}

fn main() {
    // The controller has NO LISTENER and must not gain one — a supervisor
    // that accepts connections is a supervisor that can be asked to do
    // things, and its safety today rests on being unreachable. So this flag
    // is the only way to interrogate the file directly, and the running
    // process reports itself by REGISTERING with the CP instead (below).
    if std::env::args().any(|a| a == "--build-version") {
        olog!("{}", build_version());
        return;
    }
    // Internal-mesh mutual TLS toward the nodes (the controller is a client
    // everywhere — it has no listener). Same both-or-none-plus-ca gating as
    // the other components.
    match (
        arg("--internal-ca"),
        arg("--internal-cert"),
        arg("--internal-key"),
    ) {
        (Some(ca), Some(cert), Some(key)) => {
            let _ = INTERNAL_CLIENT.set(Some(
                flint_tls::ReloadableClientConfig::watch(&ca, &cert, &key)
                    .expect("build internal TLS client config"),
            ));
        }
        (None, None, None) => {
            let _ = INTERNAL_CLIENT.set(None);
        }
        _ => panic!("--internal-ca, --internal-cert, --internal-key must be given together"),
    }
    let _ = JOURNAL_TARGET.set(arg("--journal"));
    // Resolve the rebalance policy up front so an unknown name is a startup
    // error, not a silent fallback to the wrong metric.
    let policy_name = arg("--balance-policy").unwrap_or_else(|| "size".into());
    let balance_policy = planner::policy_by_name(&policy_name).unwrap_or_else(|| {
        elog!("unknown --balance-policy '{policy_name}' (open stack ships: size)");
        std::process::exit(2);
    });

    let cfg = Config {
        // 100ms, halved from 200 on 2026-08-02. Detection is poll x confirm
        // and it dominates the client-visible failover stall — measured at
        // ~70% of it. On 7 EC2 hosts through the proxy edge, 30 kills per
        // setting: 200:3 gave p50 644ms / worst 753ms over 15 promotions,
        // 100:2 gave p50 317ms / worst 322ms over 18. This lands between
        // them at ~430ms (loopback 100:3 measured 433 and 467ms p50).
        //
        // CONFIRM STAYS AT 3, deliberately. confirm is the tolerance for a
        // transient miss — a dropped probe, a GC pause, a busy host — and
        // 100:2 was never tested where that tolerance can fail: every
        // "zero spurious promotions" number came from an idle loopback
        // soak. Halving the interval keeps all three misses required; it
        // only shortens the window they must occur in.
        poll: Duration::from_millis(arg_or("--poll-ms", 100)),
        confirm: arg_or("--confirm", 3),
        // A dead master (connection refused) still promotes on poll*confirm.
        // This is only the tolerance for a master that is LISTENING but slow —
        // 4s rides out compaction bursts and CPU starvation without flapping,
        // while still failing over a genuinely hung-but-listening process.
        slow_promote: Duration::from_millis(arg_or("--slow-promote-ms", 4_000)),
        max_stale: Duration::from_millis(arg_or("--max-stale-ms", 5_000)),
        // Lease TTL handed to each master per renewal. Generous vs the poll
        // interval so transient controller unavailability never trips a
        // healthy master; a master self-fences only after this long with NO
        // controller (of any in the HA set) reaching it. 0 disables leases.

        // How stale the decision loop's published view may get before the
        // renewer stops renewing. Generous on purpose: it must comfortably
        // cover a SLOW sweep (the thing decoupling exists to survive) while
        // still bounding a decision loop that has died outright, so the lease
        // keeps its partition guarantee. 30s is ~10x the default lease and
        // ~2x the worst observed sweep on the 4-pair scale fleet.
        // Passed to every managed node so a promoted-then-widowed master
        // sheds writes (Redis min-replicas-to-write). 0 = disabled.
        min_replicas: arg("--min-replicas-to-write")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        rebalance_deadband: arg("--rebalance-deadband")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.0),
        rebalance_execute: std::env::args().any(|a| a == "--rebalance-execute"),
        max_slots_per_cycle: arg_or("--max-slots-per-cycle", 4),
        commit_cp: arg("--commit-cp"),
        recover_nodes: arg("--recover-nodes")
            .map(|s| s.split(',').map(String::from).collect())
            .unwrap_or_default(),
        snapshot_root: arg("--snapshot-root"),
        snapshot_interval: Duration::from_millis(arg_or("--snapshot-interval-ms", 30_000)),
        balance_policy,
        bin: server_bin(),
        id: arg("--id").unwrap_or_else(|| "ctl".into()),
    };

    let mut pairs = build_pairs();
    assert!(
        !pairs.is_empty() || !cfg.recover_nodes.is_empty(),
        "need --nodes/--pairs, --manage-slots/--manage-pairs, or --recover-nodes"
    );

    elog!(
        "[{}] flint-controller: {} pair(s) recover-nodes={} poll={:?} confirm={} balance-policy={}",
        cfg.id,
        pairs.len(),
        cfg.recover_nodes.len(),
        cfg.poll,
        cfg.confirm,
        cfg.balance_policy.name(),
    );

    // ADR-0014 D1: say what we are, since nobody can ask. Once at startup
    // and every REGISTER_EVERY thereafter — the CP's staleness window is
    // three of these, so one missed report is a hiccup and three is a
    // process that is gone.
    //
    // Registering repeatedly rather than once is what makes an ORPHANED
    // controller visible: the recorded failure is one surviving two upgrade
    // cycles unnoticed, and a single startup announcement would have gone
    // just as unnoticed the moment the CP restarted.
    const REGISTER_EVERY: Duration = Duration::from_secs(30);
    let identity = format!(
        "{}:{}",
        std::process::Command::new("hostname")
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|| "unknown".into()),
        std::process::id()
    );
    let register = |cfg: &Config| {
        // Best effort, exactly like CPPROMOTED: supervision must never
        // depend on the CP being up, and a controller that cannot announce
        // itself is still a controller that must keep supervising.
        if let Some(cp) = &cfg.commit_cp {
            let _ = call(
                cp,
                &[
                    b"CPCONTROLLER",
                    identity.as_bytes(),
                    build_version().as_bytes(),
                ],
            );
        }
    };
    register(&cfg);

    let mut last_rebalance = Instant::now();
    let mut last_recover = Instant::now();
    let mut last_register = Instant::now();
    loop {
        std::thread::sleep(cfg.poll);
        if last_register.elapsed() > REGISTER_EVERY {
            last_register = Instant::now();
            register(&cfg);
        }
        for pair in pairs.iter_mut() {
            pair.tick(&cfg);
        }

        // Migration recovery: reconcile in-flight moves left by an
        // interruption (a restart mid-cutover). Cheap when nothing is in
        // flight (one FLINTMIGRATIONS per node returning empty).
        if !cfg.recover_nodes.is_empty() && last_recover.elapsed() > Duration::from_secs(2) {
            last_recover = Instant::now();
            recover_migrations(&cfg);
        }

        // Rebalance: every 5s, observe each pair's fill and derive the
        // deterministic-hysteresis plan. Dry-run logs it; with
        // --rebalance-execute, the FIRST move of the plan is executed this
        // cycle (bounded slots, serial cutovers) and the next cycle re-plans
        // from fresh fills — convergence by repeated small steps, with the
        // deadband stopping the loop at balance.
        if cfg.rebalance_deadband > 0.0 && last_rebalance.elapsed() > Duration::from_secs(5) {
            last_rebalance = Instant::now();
            let placed = placed_namespaces(&cfg);
            let observed: Vec<(planner::PairLoad, String)> = pairs
                .iter()
                .filter_map(|p| p.observe_fill(&*cfg.balance_policy))
                .collect();
            if observed.len() >= 2 {
                let loads: Vec<planner::PairLoad> =
                    observed.iter().map(|(l, _)| l.clone()).collect();
                let masters: std::collections::HashMap<String, String> = observed
                    .iter()
                    .map(|(l, m)| (l.label.clone(), m.clone()))
                    .collect();
                let fills: Vec<(String, u64)> =
                    loads.iter().map(|l| (l.label.clone(), l.fill)).collect();
                let plan = planner::plan_moves(&loads, cfg.rebalance_deadband);
                match plan.first() {
                    None => elog!(
                        "[{}] rebalance: balanced within deadband {:.2} — fills={fills:?}",
                        cfg.id,
                        cfg.rebalance_deadband
                    ),
                    Some(_) if !cfg.rebalance_execute => {
                        for m in &plan {
                            elog!(
                                "[{}] rebalance PLAN (dry-run): move ~{} load from {} to {} — fills={fills:?}",
                                cfg.id,
                                m.approx,
                                m.from,
                                m.to
                            );
                        }
                    }
                    Some(m) => match &placed {
                        // The first move that has something to move: a pair
                        // whose excess is a placed tenant's has none, and
                        // must not hold up the moves behind it.
                        Some(placed) => {
                            for m in &plan {
                                if execute_move(&cfg, m, &masters, &fills, placed) {
                                    break;
                                }
                            }
                        }
                        None => elog!(
                            "[{}] rebalance: move {}->{} deferred — the control plane could \
                             not say which tenants are placed on one pair (ADR-0053)",
                            cfg.id,
                            m.from,
                            m.to
                        ),
                    },
                }
            }
        }
    }
}

fn reachable(addr: &str) -> bool {
    matches!(call(addr, &[b"PING"]), Ok(Value::Simple(s)) if s == "PONG")
}

/// Like `call` but with a long read timeout, for driving a blocking
/// FLINTMIGRATEIN (which streams a whole slot) during recovery.
fn call_slow(addr: &str, args: &[&[u8]], timeout: Duration) -> std::io::Result<Value> {
    let mut stream = internal_connect(addr)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(Duration::from_millis(800)))?;
    let frame = Value::Array(Some(
        args.iter().map(|a| Value::Bulk(Some(a.to_vec()))).collect(),
    ));
    let mut out = Vec::new();
    encode(&frame, &mut out);
    stream.write_all(&out)?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        match decode(&buf) {
            Ok(Decoded::Complete(v, _)) => return Ok(v),
            Ok(Decoded::NeedMore) => {
                let n = stream.read(&mut chunk)?;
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

/// True if `addr` reports any in-flight migration record. Errors count as
/// busy — when in doubt, don't start another move.
fn has_inflight_migration(addr: &str) -> bool {
    match call(addr, &[b"FLINTMIGRATIONS"]) {
        Ok(Value::Array(Some(rows))) => !rows.is_empty(),
        _ => true,
    }
}

/// The namespaces of tenants placed on one pair (ADR-0053), which are never
/// moved slot by slot: a placed tenant lives whole on its pair, and one slot
/// of it elsewhere would split the transactions it relies on across pairs.
/// Asked of the control plane each cycle. With no control plane configured
/// there are none; one that predates placement answers `unknown command`
/// and has none either. `None` when it cannot be asked: the caller then
/// makes no move, since the slot moved might be a placed tenant's.
fn placed_namespaces(cfg: &Config) -> Option<std::collections::HashSet<String>> {
    let Some(cp) = &cfg.commit_cp else {
        return Some(std::collections::HashSet::new());
    };
    match call(cp, &[b"CPPLACED"]) {
        Ok(Value::Array(Some(rows))) => Some(
            rows.into_iter()
                .filter_map(|r| match r {
                    Value::Bulk(Some(b)) => String::from_utf8_lossy(&b)
                        .split(' ')
                        .next()
                        .map(String::from),
                    _ => None,
                })
                .collect(),
        ),
        Ok(Value::Error(e)) if e.contains("unknown") => Some(std::collections::HashSet::new()),
        _ => None,
    }
}

/// `stats` without the units of placed tenants (ADR-0053).
fn movable(
    stats: Vec<((String, u16), u64)>,
    placed: &std::collections::HashSet<String>,
) -> Vec<((String, u16), u64)> {
    stats
        .into_iter()
        .filter(|((ns, _), _)| !placed.contains(ns))
        .collect()
}

/// Per-(namespace, slot) key counts from a master (FLINTSLOTSTATS:
/// "slot count ns" bulks) — the migration unit is (ns, slot).
fn slot_stats(addr: &str) -> Vec<((String, u16), u64)> {
    let Ok(Value::Array(Some(rows))) = call(addr, &[b"FLINTSLOTSTATS"]) else {
        return Vec::new();
    };
    rows.into_iter()
        .filter_map(|r| {
            let Value::Bulk(Some(b)) = r else {
                return None;
            };
            let line = String::from_utf8_lossy(&b).into_owned();
            let mut parts = line.split(' ');
            let slot: u16 = parts.next()?.parse().ok()?;
            let n: u64 = parts.next()?.parse().ok()?;
            let ns = parts.next()?.to_string();
            Some(((ns, slot), n))
        })
        .collect()
}

/// Execute ONE planned pair-level move: pick the donor slots (deterministic,
/// bounded by max_slots_per_cycle) and drive serial FLINTMIGRATEIN cutovers
/// on the destination master. Gates: skip the cycle if either side already
/// has an in-flight migration (recovery or a concurrent controller owns it —
/// the fenced records make duplicates collapse, but not-starting is cheaper
/// than being fenced). Serial one-move-per-cycle IS the pacing: the next
/// cycle re-observes fills and re-plans, and the deadband ends the loop.
///
/// `false` when the donor has nothing movable (its excess is a placed
/// tenant's, ADR-0053), so the caller tries the plan's next move; `true`
/// ends the cycle, as every other outcome did before placement.
fn execute_move(
    cfg: &Config,
    m: &planner::Move,
    masters: &std::collections::HashMap<String, String>,
    fills: &[(String, u64)],
    placed: &std::collections::HashSet<String>,
) -> bool {
    let (Some(src), Some(dst)) = (masters.get(&m.from), masters.get(&m.to)) else {
        return true;
    };
    if has_inflight_migration(src) || has_inflight_migration(dst) {
        elog!(
            "[{}] rebalance: move {}->{} deferred — a migration is already in flight",
            cfg.id,
            m.from,
            m.to
        );
        return true;
    }
    let stats = movable(slot_stats(src), placed);
    let units = planner::select_units(&stats, m.approx, cfg.max_slots_per_cycle);
    if units.is_empty() {
        return false;
    }
    elog!(
        "[{}] rebalance EXECUTE: ~{} load {}({src}) -> {}({dst}), units {units:?} — fills={fills:?}",
        cfg.id,
        m.approx,
        m.from,
        m.to
    );
    for (ns, slot) in units {
        match call_slow(
            dst,
            &[
                b"FLINTMIGRATEIN",
                src.as_bytes(),
                slot.to_string().as_bytes(),
                dst.as_bytes(),
                ns.as_bytes(),
            ],
            Duration::from_secs(120),
        ) {
            Ok(Value::Simple(s)) => {
                elog!(
                    "[{}] rebalance: {ns}/{slot} {}->{}: {s}",
                    cfg.id,
                    m.from,
                    m.to
                );
                // Option B: the cutover is durable on the nodes; now commit
                // the ownership truth to the CP so every proxy (including
                // cold-started ones) routes it from the snapshot, not from
                // -MOVED discovery. Best-effort: on failure the -MOVED
                // bridge still routes correctly and the next cycle retries
                // nothing (the CP row is idempotent to re-set).
                // Resolution note: the CP matches `dst` against its
                // REGISTERED pair members, so pairs must be registered by
                // the nodes' advertise addresses (flintctl does). A form
                // mismatch (hostname vs IP) fails the commit — logged
                // below; the -MOVED bridge still routes until fixed.
                if let Some(cp) = &cfg.commit_cp {
                    let r = call(
                        cp,
                        &[
                            b"CPSETSLOT",
                            ns.as_bytes(),
                            slot.to_string().as_bytes(),
                            dst.as_bytes(),
                        ],
                    );
                    elog!(
                        "[{}] rebalance: CPSETSLOT {ns}/{slot} -> {dst}: {r:?}",
                        cfg.id
                    );
                }
            }
            other => {
                // Stop the cycle; recovery reconciles any half-done state and
                // the next cycle re-plans from observed reality.
                elog!(
                    "[{}] rebalance: {ns}/{slot} move failed ({other:?}) — yielding to recovery",
                    cfg.id
                );
                return true;
            }
        }
    }
    true
}

/// One in-flight migration record observed on a node.
struct InFlight {
    node: String,
    slot: u16,
    peer: String,
    ns: String,
}

/// Reconcile migrations interrupted by a restart. Observing the two
/// participants' durable records is enough to decide (ADR-0004: every
/// structural state is observable from manifests):
///   - a destination still Importing S from source O  -> RESUME (re-drive the
///     move; if O is gone, roll back so the dest stops redirecting to it);
///   - a source Migrating S to dest D whose Importing is already gone (D owns
///     it — the flip half-completed) -> COMPLETE (tell O to answer -MOVED);
///     if D is gone entirely, unfreeze O so it serves the slot again.
fn recover_migrations(cfg: &Config) {
    let mut importing: Vec<InFlight> = Vec::new();
    let mut migrating: Vec<InFlight> = Vec::new();
    // Destinations that started an import and said so when they gave up
    // (docs/bugs/0025). Without this the only signal was the ABSENCE of an
    // Importing record, which a completed flip writes just as readily.
    let mut aborted: Vec<InFlight> = Vec::new();
    for node in &cfg.recover_nodes {
        let Ok(Value::Array(Some(rows))) = call(node, &[b"FLINTMIGRATIONS"]) else {
            continue;
        };
        for row in rows {
            let Value::Bulk(Some(b)) = row else { continue };
            let line = String::from_utf8_lossy(&b);
            let parts: Vec<&str> = line.split(' ').collect();
            let [slot, phase, peer, ns] = parts.as_slice() else {
                continue;
            };
            let Ok(slot) = slot.parse::<u16>() else {
                continue;
            };
            let rec = InFlight {
                node: node.clone(),
                slot,
                peer: peer.to_string(),
                ns: ns.to_string(),
            };
            match *phase {
                "importing" => importing.push(rec),
                "migrating" => migrating.push(rec),
                "aborted" => aborted.push(rec),
                _ => {}
            }
        }
    }
    if importing.is_empty() && migrating.is_empty() && aborted.is_empty() {
        return;
    }

    for rec in &importing {
        let (dest, src) = (&rec.node, &rec.peer);
        if reachable(src) {
            elog!(
                "[{}] recovery: resuming import of slot {} into {dest} from {src}",
                cfg.id,
                rec.slot
            );
            let r = call_slow(
                dest,
                &[
                    b"FLINTMIGRATEIN",
                    src.as_bytes(),
                    rec.slot.to_string().as_bytes(),
                    dest.as_bytes(),
                    rec.ns.as_bytes(),
                ],
                Duration::from_secs(120),
            );
            elog!(
                "[{}] recovery: resume of slot {} -> {r:?}",
                cfg.id,
                rec.slot
            );
        } else {
            elog!(
                "[{}] recovery: source {src} unreachable — aborting import of slot {} at {dest}",
                cfg.id,
                rec.slot
            );
            let _ = call(
                dest,
                &[
                    b"FLINTSLOTABORT",
                    rec.slot.to_string().as_bytes(),
                    rec.ns.as_bytes(),
                ],
            );
        }
    }

    for rec in &migrating {
        let (src, dest) = (&rec.node, &rec.peer);
        // If the dest is still importing this slot, the resume loop owns it.
        if importing
            .iter()
            .any(|i| &i.node == dest && i.slot == rec.slot)
        {
            continue;
        }
        // THE DESTINATION SAID IT GAVE UP (docs/bugs/0025). Completing the flip
        // here purges every row on the source and hands the slot to a node
        // holding a partial copy at best. This branch used to be reached by
        // inference — "the dest has no Importing record, therefore it owns the
        // slot" — and an abort writes that same absence. Measured before the
        // marker existed: an acked write on the source, absent on the dest,
        // gone from both within seconds with this loop logging success.
        if aborted
            .iter()
            .any(|a| &a.node == dest && a.slot == rec.slot)
        {
            elog!(
                "[{}] recovery: dest {dest} ABORTED slot {} — unfreezing {src} \
                 instead of completing the flip",
                cfg.id,
                rec.slot
            );
            let _ = call(
                src,
                &[
                    b"FLINTSLOTABORT",
                    rec.slot.to_string().as_bytes(),
                    rec.ns.as_bytes(),
                ],
            );
            // Clear the destination's marker too, or it redirects its own
            // clients to the source forever.
            let _ = call(
                dest,
                &[
                    b"FLINTSLOTABORT",
                    rec.slot.to_string().as_bytes(),
                    rec.ns.as_bytes(),
                ],
            );
            continue;
        }
        if reachable(dest) {
            elog!(
                "[{}] recovery: completing flip of slot {} — {src} -> Moved to {dest}",
                cfg.id,
                rec.slot
            );
            let _ = call(
                src,
                &[
                    b"FLINTSLOTMOVED",
                    rec.slot.to_string().as_bytes(),
                    dest.as_bytes(),
                    rec.ns.as_bytes(),
                ],
            );
        } else {
            elog!(
                "[{}] recovery: dest {dest} gone — unfreezing slot {} on {src}",
                cfg.id,
                rec.slot
            );
            let _ = call(
                src,
                &[
                    b"FLINTSLOTABORT",
                    rec.slot.to_string().as_bytes(),
                    rec.ns.as_bytes(),
                ],
            );
        }
    }

    // An Aborted marker whose source is no longer frozen has done its job and
    // is now only redirecting the destination's clients. Clear it.
    for rec in &aborted {
        let (dest, src) = (&rec.node, &rec.peer);
        if migrating
            .iter()
            .any(|m| &m.node == src && m.slot == rec.slot)
        {
            continue; // handled above, or will be next cycle
        }
        elog!(
            "[{}] recovery: clearing stale abort marker for slot {} on {dest} \
             (source {src} is not frozen for it)",
            cfg.id,
            rec.slot
        );
        let _ = call(
            dest,
            &[
                b"FLINTSLOTABORT",
                rec.slot.to_string().as_bytes(),
                rec.ns.as_bytes(),
            ],
        );
    }
}

fn fence(id: &str, zombie: &str, epoch: u32) {
    match call(
        zombie,
        &[b"FLINTDEMOTE", b"0", epoch.to_string().as_bytes()],
    ) {
        Ok(Value::Simple(s)) => elog!("[{id}] FENCED {zombie} at (0,{epoch}): {s}"),
        Ok(Value::Error(e)) if e.starts_with("FENCED") => {
            elog!("[{id}] fence of {zombie} already done by a peer: {e}")
        }
        other => elog!("[{id}] fence of {zombie} failed: {other:?}"),
    }
}

#[cfg(test)]
mod tests {

    /// ADR-0053: a placed tenant's units are never offered to a move.
    #[test]
    fn placed_tenants_are_left_out_of_the_moves() {
        let stats = vec![
            (("jobs".to_string(), 5), 40),
            (("shared".to_string(), 5), 3),
            (("jobs".to_string(), 900), 7),
            (("shared".to_string(), 12), 2),
        ];
        let placed: std::collections::HashSet<String> = ["jobs".to_string()].into();
        let kept = super::movable(stats.clone(), &placed);
        assert_eq!(
            kept,
            vec![
                (("shared".to_string(), 5), 3),
                (("shared".to_string(), 12), 2)
            ]
        );
        let none = std::collections::HashSet::new();
        assert_eq!(super::movable(stats.clone(), &none), stats);
    }

    /// BUG-0124: the dial budget has to keep WORST-CASE DETECTION inside the
    /// exit budget, because detection latency is the front half of RTO.
    ///
    /// `observe()` dials a node up to three times when it does not answer —
    /// FLINTINFO, then PING, then `socket_open` — so one observation of a node
    /// whose SYNs go unanswered costs `2 * dial + 500 ms`, and the promote
    /// decision needs `confirm` of them.
    ///
    /// This is the arithmetic that made the fix worth making at ANY exit
    /// budget. On flint-tls's 3 s backstop the worst case is 19.8 s, which
    /// overruns not just the old 3 s exit but the 10 s one that replaced it —
    /// so a blackholed host could breach the budget no matter which number was
    /// written down.
    #[test]
    fn worst_case_detection_stays_inside_the_exit_budget() {
        const EXIT_BUDGET: Duration = Duration::from_secs(10);
        const CONFIRM: u32 = 3; // the shipped --confirm
        const POLL: Duration = Duration::from_millis(100); // the shipped --poll-ms
        const SOCKET_OPEN_BUDGET: Duration = Duration::from_millis(500);

        // FLINTINFO + PING + socket_open, all against a node that never answers.
        let worst_observe = CONNECT_BUDGET * 2 + SOCKET_OPEN_BUDGET;
        let worst_detect = (worst_observe + POLL) * CONFIRM;

        assert!(
            worst_detect < EXIT_BUDGET,
            "worst-case detection {worst_detect:?} reaches the {EXIT_BUDGET:?} exit \
             budget on dials alone"
        );

        // The regression this guards: inheriting the backstop puts it at 19.8s.
        let unbounded = (flint_tls::CONNECT_BACKSTOP * 2 + SOCKET_OPEN_BUDGET + POLL) * CONFIRM;
        assert!(
            unbounded > EXIT_BUDGET,
            "if the backstop no longer overruns the exit budget this test has \
             stopped demonstrating why CONNECT_BUDGET exists"
        );

        // And it must stay looser than the liveness threshold this file already
        // judges by, or socket_open was the thing that was too tight.
        assert!(
            CONNECT_BUDGET >= SOCKET_OPEN_BUDGET,
            "a dial budget TIGHTER than socket_open's own {SOCKET_OPEN_BUDGET:?} \
             would give up before the check that decides socket-liveness"
        );
    }

    /// BUG-0073. The flag must be clear after the thread UNWINDS, not merely
    /// after it returns.
    ///
    /// Shown to fail before it was believed: with the reset as a trailing
    /// statement (the shape this replaced) the flag stays set, the scheduler's
    /// `swap(true)` never succeeds again, and the pair stops snapshotting for
    /// the life of the process -- which turns its next failover into
    /// BUG-0071's full re-seed.
    #[test]
    fn a_panicking_snapshot_thread_still_clears_the_inflight_flag() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        let flag = Arc::new(AtomicBool::new(false));
        // The scheduler starts a snapshot by swapping false -> true, so model
        // that rather than asserting on a flag nothing ever set.
        assert!(
            !flag.swap(true, Ordering::SeqCst),
            "fixture: the flag must start clear or the test proves nothing"
        );
        let f = Arc::clone(&flag);
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {})); // the panic is the fixture, not noise
        let h = std::thread::spawn(move || {
            let _reset = super::SnapshotInflightGuard(f);
            panic!("call_slow blew up mid-snapshot");
        });
        let joined = h.join();
        std::panic::set_hook(prev);
        assert!(
            joined.is_err(),
            "the fixture did not actually panic, so the unwind path was never taken"
        );
        assert!(
            !flag.load(Ordering::SeqCst),
            "a panicking snapshot thread left inflight set: this pair never snapshots again"
        );
    }

    /// The ordinary path clears it too -- the control for the test above, which
    /// would pass just as well against a guard that cleared the flag eagerly
    /// and did nothing useful.
    #[test]
    fn a_normal_snapshot_thread_clears_the_inflight_flag() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        let flag = Arc::new(AtomicBool::new(false));
        assert!(!flag.swap(true, Ordering::SeqCst));
        let f = Arc::clone(&flag);
        std::thread::spawn(move || {
            let _reset = super::SnapshotInflightGuard(f);
        })
        .join()
        .expect("no panic here");
        assert!(
            !flag.load(Ordering::SeqCst),
            "the ordinary path left inflight set"
        );
    }

    /// And it must be held for the WHOLE body: a guard dropped early re-arms
    /// the scheduler while a snapshot is still running, which is the
    /// concurrent-snapshot storm the flag exists to prevent.
    #[test]
    fn the_guard_is_not_clear_until_it_drops() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        let flag = Arc::new(AtomicBool::new(true));
        {
            let _reset = super::SnapshotInflightGuard(Arc::clone(&flag));
            assert!(
                flag.load(Ordering::SeqCst),
                "the flag cleared while the guard was still alive"
            );
        }
        assert!(!flag.load(Ordering::SeqCst), "the flag survived the guard");
    }

    use super::*;

    /// A node as `observe` would report it.
    fn node(addr: &str, epoch: u32, live_replicas: u32, seq_lag: Option<u64>) -> Node {
        Node {
            addr: addr.into(),
            reachable: true,
            socket_alive: true,
            // Reachable, so nothing to explain: `why` carries a reason only
            // for a poll that failed (OPS-0181).
            why: String::new(),
            // Every node in this state reports role:replica — that IS the bug
            // signature (#168): FLINTINFO renders role from the read-only flag,
            // so a self-fenced master calls itself a replica.
            role: "replica".into(),
            loading: false,
            epoch,
            live_replicas,
            seq_lag,
            // Idle by default: the lineage tests are about who holds what,
            // not about lag. The band itself is exercised by converged_*.
            lag_ms: None,
            lag_soft_ms: Some(500),
            latest_seq: None,
            last_applied: None,
            follows: None,
        }
    }

    /// BUG-0305: the survivor that holds the most, not the lowest address.
    #[test]
    fn the_survivor_that_holds_the_most_is_promoted() {
        let replica = |addr: &str, epoch, at| Node {
            last_applied: at,
            latest_seq: Some(9_999), // its own numbering, never compared
            follows: Some("m:1".into()),
            ..node(addr, epoch, 0, None)
        };
        let pick = |s: &[Node], m: Option<(&str, u32)>| {
            let m = m.map(|(a, e)| (a.to_string(), e));
            freshest_survivor(s, m.as_ref()).map(|n| n.addr.clone())
        };
        let behind = replica("b:1", 1, Some(50));
        let ahead = replica("c:1", 1, Some(100));
        assert_eq!(pick(&[behind, ahead], None).as_deref(), Some("c:1"));

        let (b, c) = (replica("b:1", 1, Some(100)), replica("c:1", 1, Some(100)));
        assert_eq!(pick(&[c, b], None).as_deref(), Some("b:1"), "equal copies");

        let (b, c) = (replica("b:1", 2, Some(5)), replica("c:1", 1, Some(100)));
        assert_eq!(
            pick(&[b, c], None).as_deref(),
            Some("b:1"),
            "the epoch first"
        );

        let (b, c) = (replica("b:1", 1, None), replica("c:1", 1, Some(1)));
        assert_eq!(
            pick(&[b, c], None).as_deref(),
            Some("c:1"),
            "unknown is last"
        );

        // Following b, not the master: its cursor is in b's numbering.
        let chained = Node {
            follows: Some("b:1".into()),
            ..replica("c:1", 1, Some(900))
        };
        let s = [replica("b:1", 1, Some(100)), chained];
        assert_eq!(pick(&s, Some(("m:1", 1))).as_deref(), Some("b:1"));

        // The master itself, self-fenced: its cursor is from an earlier life,
        // and its own numbering is the one the replica's cursor counts in.
        let fenced = || Node {
            latest_seq: Some(200),
            last_applied: Some(3),
            ..node("m:1", 1, 0, None)
        };
        let s = [replica("b:1", 1, Some(150)), fenced()];
        assert_eq!(pick(&s, Some(("m:1", 1))).as_deref(), Some("m:1"));
        let s = [replica("b:1", 1, Some(200)), fenced()];
        assert_eq!(
            pick(&s, Some(("m:1", 1))).as_deref(),
            Some("b:1"),
            "drained"
        );
    }

    /// A node reporting a live replica that is BEHIND by `lag_ms` — what
    /// every master looks like under sustained write load.
    fn loaded(addr: &str, epoch: u32, seq_lag: u64, lag_ms: u64) -> Node {
        Node {
            role: "master".into(),
            lag_ms: Some(lag_ms),
            ..node(addr, epoch, 1, Some(seq_lag))
        }
    }

    /// BUG-0095. A master with no live replica renders `seq_lag:-1` and
    /// `lag_ms:-1` since the sentinel change, and the word "none" before it.
    /// Both must fold to `None` -- an UNKNOWN lag, never a small one.
    ///
    /// The hazard is specific and one type-change away: `Node::seq_lag` and
    /// `lag_ms` are `u64`, so the unsigned parse is what rejects `-1`. Widen
    /// either to a signed type and "no replica" becomes a lag of minus one,
    /// which `converged` reads as BETTER than caught up, and the controller
    /// promotes a member holding nothing.
    #[test]
    fn the_unknown_sentinel_does_not_parse_as_a_lag() {
        let body = "role:master\r\nloading:0\r\nrole_epoch:(0,3)\r\n\
                    live_replicas:0\r\nacked_seq:-1\r\nseq_lag:-1\r\n\
                    lag_ms:-1\r\nlag_soft_ms:500\r\n";
        let mut n = node("a:1", 0, 9, Some(9));
        apply_flintinfo(&mut n, body);

        assert_eq!(n.seq_lag, None, "-1 must read as unknown, not as a lag");
        assert_eq!(n.lag_ms, None, "-1 must read as unknown, not as a lag");
        assert_eq!(n.live_replicas, 0);
        assert_eq!(n.epoch, 3, "the rest of the body must still be read");
        assert!(
            !n.converged(),
            "a member with no live replica is not converged; an unknown lag \
             read as a small one is how a controller promotes a member that \
             holds nothing"
        );

        // CONTROL. Every assertion above passes just as well if
        // `apply_flintinfo` silently did nothing -- the fields start as the
        // defaults it would leave. Feed a body that IS converged and require
        // the opposite answer.
        let mut ok = node("a:1", 0, 0, None);
        apply_flintinfo(
            &mut ok,
            "role:master\r\nlive_replicas:1\r\nseq_lag:0\r\nlag_ms:4\r\nlag_soft_ms:500\r\n",
        );
        assert_eq!(ok.seq_lag, Some(0));
        assert!(
            ok.converged(),
            "a caught-up master must still read as converged, or the check \
             above is just observing a function that never runs"
        );
    }

    /// #191: the measured fleet state. A master under a continuous writer
    /// sampled seq_lag 82-151 over ten consecutive seconds and never 0, so an
    /// equality gate never fires and everything downstream of "converged"
    /// freezes the moment load starts — including the memory the
    /// degraded-window gate falls back on.
    #[test]
    fn sustained_load_still_counts_as_converged() {
        let under_load = loaded("a:1", 3, 137, 40);
        assert!(
            under_load.seq_lag != Some(0),
            "the premise of the bug is that seq_lag is NOT zero here"
        );
        assert!(under_load.converged(), "40ms lag is inside a 500ms band");
    }

    /// The band is the seat's OWN soft cap, so an operator who retunes it
    /// through FLINTCONFIG retunes this with it — no second copy of 500 to
    /// drift out of step with the write path.
    #[test]
    fn converged_band_follows_the_seats_own_soft_cap() {
        let mut n = loaded("a:1", 3, 137, 400);
        assert!(n.converged(), "400ms is inside the default 500ms band");
        n.lag_soft_ms = Some(100);
        assert!(!n.converged(), "400ms is outside a retuned 100ms band");
    }

    /// Genuinely behind is still not converged: the relaxation must not
    /// quietly become "anything with a replica attached".
    #[test]
    fn badly_lagging_replica_is_not_converged() {
        assert!(!loaded("a:1", 3, 90_000, 9_000).converged());
        let mut widowed = loaded("a:1", 3, 0, 0);
        widowed.live_replicas = 0;
        assert!(!widowed.converged(), "no replica can never be converged");
    }

    /// An idle pair reports lag_ms none with seq_lag 0 — the most converged a
    /// pair can be. It must not regress into "lag unknown, so no".
    #[test]
    fn idle_pair_is_converged_on_seq_lag_alone() {
        let mut idle = loaded("a:1", 3, 0, 0);
        idle.lag_ms = None;
        assert!(idle.converged());
    }

    /// A seat too old to report lag_soft_ms is judged by the number it was
    /// almost certainly running, not by "unknown band, so refuse".
    #[test]
    fn missing_soft_cap_falls_back_to_the_shipped_band() {
        let mut old = loaded("a:1", 3, 137, 40);
        old.lag_soft_ms = None;
        assert!(old.converged());
        old.lag_ms = Some(FALLBACK_LAG_SOFT_MS);
        assert!(
            !old.converged(),
            "the fallback is a bound, not a rubber stamp"
        );
    }

    /// #191, the half that made the outage permanent: on a plain master death
    /// the remembered holder IS the corpse. Remembering the caught-up replica
    /// too is what lets the pair recover itself instead of paging 137 times.
    #[test]
    fn remembered_replica_recovers_the_pair_when_the_master_dies() {
        let mut states = vec![node("a:1", 3, 0, None), node("b:2", 3, 0, None)];
        states[0].reachable = false; // the master died
        let remembered = vec![("a:1".to_string(), 3u32), ("b:2".to_string(), 3u32)];
        // Master-only memory finds nothing — that is the measured outage.
        assert!(remembered_lineage_holder(&states, &remembered[..1]).is_none());
        assert_eq!(
            remembered_lineage_holder(&states, &remembered).map(|n| n.addr.as_str()),
            Some("b:2")
        );
    }

    /// BUG-0042: a poll that straddles another controller's promotion proposes
    /// an epoch the fence cannot refuse, and does so by construction.
    ///
    /// `tick` reads the pair with `self.nodes.iter().map(observe)` — one
    /// network round-trip per node, sequentially. A promotion landing between
    /// those two reads leaves this controller holding a MIXED view: the winner
    /// as it was BEFORE it claimed master, and the other member as it is AFTER,
    /// with its epoch already advanced.
    ///
    /// Both halves then feed the same decision. "Is there a master?" is
    /// answered from the stale role and says no; the promotion epoch is
    /// `top_epoch + 1` and comes from the FRESH epoch. `FLINTPROMOTE` refuses
    /// only `next <= current`, so a proposal built on the winner's own new
    /// epoch is strictly above it and is accepted — a second real promotion of
    /// the same survivor, which is what the 16-vCPU run recorded as
    /// `promotions at higher epoch: 1`.
    ///
    /// This test asserts the state and the arithmetic, NOT that the behaviour
    /// is wrong. Whether a controller with a stale role view should propose at
    /// all is the open design question, and #168/#171 deliberately re-promote
    /// a master that is alive and self-fenced — so a blanket refusal would
    /// break the recovery this product depends on. When a guard is chosen,
    /// this is the shape it has to refuse.
    #[test]
    fn a_straddled_poll_proposes_an_epoch_the_fence_cannot_refuse() {
        // Winner read BEFORE it claimed master: still `replica`, epoch 1.
        // Other member read AFTER: also `replica`, and already at epoch 2.
        let installed = 2; // what the winning controller actually promoted at
        let straddled = vec![node("a:1", 1, 0, None), node("b:2", installed, 0, None)];
        assert!(
            !straddled.iter().any(|n| n.role == "master"),
            "the premise of the bug: this controller sees no master-claimer, \
             which is what sends it down the promote path at all"
        );

        let next = top_epoch(&straddled) + 1;
        assert!(
            next > installed,
            "a proposal of {next} against an installed {installed} passes \
             `next <= current`, so the fence cannot refuse it"
        );

        // CONTROL. The assertion above holds for any state whose top epoch is
        // the installed one, including a poll that did NOT straddle -- so on
        // its own it says nothing about staleness. An UNstraddled poll sees the
        // winner claiming master and never reaches the promote path, which is
        // the difference the bug is about.
        let clean = vec![
            Node {
                role: "master".into(),
                ..node("a:1", installed, 1, Some(0))
            },
            node("b:2", installed, 0, None),
        ];
        assert!(
            clean.iter().any(|n| n.reachable && n.role == "master"),
            "an unstraddled poll has a master-claimer, and `tick` returns \
             before the promote path -- the epoch arithmetic is never reached"
        );
        assert_eq!(
            top_epoch(&clean),
            installed,
            "and both members agree on the epoch once the poll does not straddle"
        );
    }

    /// BUG-0042's guard: the re-read abandons only when the pair has actually
    /// acquired a master-claimer, and is silent on the two recoveries that
    /// depend on promoting a node which reads `replica`.
    #[test]
    fn the_re_read_abandons_on_a_new_master_and_not_on_a_self_fenced_one() {
        let top = 2;

        // A peer controller won the promotion while this one was deciding.
        let acquired = vec![
            Node {
                role: "master".into(),
                ..node("a:1", top, 1, Some(0))
            },
            node("b:2", top, 0, None),
        ];
        assert_eq!(
            master_holds_top_epoch(&acquired, top).map(|n| n.addr.as_str()),
            Some("a:1"),
            "a master at the epoch the proposal was to be built on must stop it"
        );

        // #168/#171: nobody CLAIMS master, because the holder self-fenced when
        // its lease lapsed. Same epoch, same liveness -- and this is the state
        // the product depends on being able to recover, so the guard must not
        // see it.
        let self_fenced = vec![node("a:1", top, 1, Some(0)), node("b:2", top, 0, None)];
        assert!(
            master_holds_top_epoch(&self_fenced, top).is_none(),
            "a self-fenced holder reads `replica`; refusing here would turn a \
             few seconds of controller unavailability into a write outage"
        );

        // A SUPERSEDED master is not a reason to stop. It claims master at an
        // epoch a successor has already passed, and promoting past it is the
        // correct action -- which is why the test is `>= top` rather than
        // "any master".
        let stale = vec![
            Node {
                role: "master".into(),
                ..node("a:1", top - 1, 1, Some(0))
            },
            node("b:2", top, 0, None),
        ];
        assert!(
            master_holds_top_epoch(&stale, top).is_none(),
            "an ex-master below the top epoch must not block its own replacement"
        );

        // And an UNREACHABLE master claims nothing this controller can act on.
        let gone = vec![
            Node {
                role: "master".into(),
                reachable: false,
                ..node("a:1", top, 1, Some(0))
            },
            node("b:2", top, 0, None),
        ];
        assert!(
            master_holds_top_epoch(&gone, top).is_none(),
            "an unreachable node's last known role is not a live claim"
        );
    }

    #[test]
    fn self_fenced_master_with_caught_up_replica_is_recoverable() {
        // The exact fleet state a controller stall leaves behind: nobody claims
        // master, but one node is still streaming to a caught-up replica.
        let states = vec![node("a:1", 3, 1, Some(0)), node("b:2", 3, 0, None)];
        assert_eq!(
            insync_lineage_holder(&states).map(|n| n.addr.as_str()),
            Some("a:1")
        );
    }

    /// #171: the lineage holder is alive but replica-less, so it reports
    /// live_replicas 0 / seq_lag unknown and cannot prove anything about itself.
    /// The controller watched it hold the lineage; that observation is what
    /// makes promoting it safe.
    #[test]
    fn replica_less_lineage_holder_is_recovered_from_memory() {
        let states = vec![node("a:1", 3, 0, None), node("b:2", 2, 0, None)];
        // The live predicate cannot help here — that is the bug.
        assert!(insync_lineage_holder(&states).is_none());
        let remembered = ("a:1".to_string(), 3u32);
        assert_eq!(
            remembered_lineage_holder(&states, std::slice::from_ref(&remembered))
                .map(|n| n.addr.as_str()),
            Some("a:1")
        );
    }

    /// The genuine degraded window must STILL refuse. A survivor this
    /// controller never observed holding the lineage may be missing writes that
    /// only exist on a node it cannot reach, and guessing there is the one
    /// thing the gate exists to prevent.
    #[test]
    fn never_observed_survivor_still_refuses() {
        let states = vec![node("a:1", 3, 0, None), node("b:2", 2, 0, None)];
        assert!(remembered_lineage_holder(&states, &[]).is_none());
        let someone_else = ("c:3".to_string(), 3u32);
        assert!(remembered_lineage_holder(&states, std::slice::from_ref(&someone_else)).is_none());
    }

    /// Being remembered is not enough: a remembered member that is NOT at the
    /// top reachable epoch has been overtaken, and promoting it would discard
    /// the newer lineage sitting right there.
    #[test]
    fn remembered_but_overtaken_does_not_qualify() {
        let states = vec![node("a:1", 2, 0, None), node("b:2", 5, 0, None)];
        let remembered = ("a:1".to_string(), 2u32);
        assert!(remembered_lineage_holder(&states, std::slice::from_ref(&remembered)).is_none());
    }

    /// An unreachable remembered member cannot be promoted, however perfect its
    /// record — this is the host-loss case, and it must page.
    #[test]
    fn remembered_but_unreachable_does_not_qualify() {
        let mut states = vec![node("a:1", 3, 0, None), node("b:2", 3, 0, None)];
        states[0].reachable = false;
        let remembered = ("a:1".to_string(), 3u32);
        assert!(remembered_lineage_holder(&states, std::slice::from_ref(&remembered)).is_none());
    }

    /// #176: a node that answers from INSIDE its initial full sync is alive,
    /// and must be treated as alive — but it holds a partial copy at epoch 0,
    /// so it is not a survivor. Before #176 it was unreachable and this pair
    /// paged; the point of this test is that it still does.
    #[test]
    fn a_syncing_node_is_alive_but_not_promotable() {
        let mut syncing = node("b:2", 0, 0, None);
        syncing.role = "loading".into();
        syncing.loading = true;
        // The premise: it IS reachable. Without this the test would pass for
        // the old reason (nothing answered) rather than the new one.
        assert!(syncing.reachable, "a loading node answers — that is #176");
        assert!(!syncing.promotable(), "and holds no lineage to promote");

        let mut dead_master = node("a:1", 4, 0, None);
        dead_master.reachable = false;
        dead_master.socket_alive = false;
        let states = vec![dead_master, syncing];

        // Neither gate may hand this pair to the node that is re-seeding.
        assert!(insync_lineage_holder(&states).is_none());
        let remembered = [("a:1".to_string(), 4u32), ("b:2".to_string(), 4u32)];
        assert!(
            remembered_lineage_holder(&states, &remembered).is_none(),
            "being remembered does not survive a wipe — the copy is gone"
        );
        // And the survivor rule itself: PROMOTABLE finds nobody, where
        // REACHABLE would have found the half-seeded node at epoch 0.
        assert!(states.iter().any(|n| n.reachable), "the premise again");
        assert!(!states.iter().any(|n| n.promotable()));
    }

    #[test]
    fn genuinely_degraded_pair_is_not_recoverable() {
        // No live replica anywhere: this IS a degraded window (the survivor
        // cannot prove it holds the data), so the gate must still refuse and
        // page rather than gamble.
        let states = vec![node("a:1", 3, 0, None), node("b:2", 3, 0, None)];
        assert!(insync_lineage_holder(&states).is_none());
    }

    #[test]
    fn lagging_replica_does_not_qualify() {
        // Attached but NOT caught up: "in sync" must be observed, not assumed.
        let states = vec![node("a:1", 3, 1, Some(42))];
        assert!(insync_lineage_holder(&states).is_none());
    }

    #[test]
    fn superseded_ex_master_never_qualifies() {
        // A stale ex-master at a LOWER epoch with a lingering follower must not
        // be resurrected — a successor already holds the lineage.
        let states = vec![node("old:1", 2, 1, Some(0)), node("new:2", 5, 0, None)];
        assert!(insync_lineage_holder(&states).is_none());
    }

    #[test]
    fn unreachable_node_never_qualifies() {
        let mut down = node("a:1", 9, 1, Some(0));
        down.reachable = false;
        let states = vec![down, node("b:2", 3, 0, None)];
        assert!(insync_lineage_holder(&states).is_none());
    }

    #[test]
    fn dead_master_promotes_on_confirm_ticks() {
        // A refused connection (dead) escalates on the streak alone — fast,
        // RTO-critical, the killed-master path every chaos drill exercises.
        assert!(!should_promote(
            false,
            2,
            3,
            None,
            Duration::from_millis(4000)
        ));
        assert!(should_promote(
            false,
            3,
            3,
            None,
            Duration::from_millis(4000)
        ));
    }

    #[test]
    fn slow_master_waits_for_wall_clock_not_ticks() {
        // A listening-but-slow master ignores the streak entirely: it escalates
        // only once it has been slow for slow_promote of WALL-CLOCK, however many
        // (slow, timeout-bound) ticks that took. This is the whole fix — a
        // starved master is held, not flapped, and the knob means real time.
        let sp = Duration::from_millis(4000);
        assert!(!should_promote(
            true,
            999,
            3,
            Some(Duration::from_millis(3999)),
            sp
        ));
        assert!(should_promote(
            true,
            1,
            3,
            Some(Duration::from_millis(4000)),
            sp
        ));
    }

    #[test]
    fn slow_master_with_no_elapsed_never_promotes() {
        // Just entered the slow state (slow_since not yet set): never promote on
        // the same tick.
        assert!(!should_promote(
            true,
            100,
            3,
            None,
            Duration::from_millis(4000)
        ));
    }

    #[test]
    fn socket_open_true_for_a_listener_false_for_a_closed_port() {
        // The slow-vs-dead primitive: a bound listener answers "alive" at the
        // kernel level even without accept()ing (a SIGSTOPped master is exactly
        // this); a port with nothing on it is refused.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr").to_string();
        assert!(
            socket_open(&addr),
            "a bound listener must read as socket-alive"
        );

        // Bind then drop to get an address nothing is listening on.
        let closed = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
            l.local_addr().expect("local addr").to_string()
        };
        assert!(!socket_open(&closed), "a closed port must read as dead");
    }
}

#[cfg(test)]
mod promote_evidence_tests {
    use super::*;

    /// OPS-0181: an unreachable node must say WHICH unreachable it was.
    ///
    /// The failover this comes from left `PROMOTED 172.31.64.94:7001 at
    /// (0,65)` and nothing else. Three consecutive polls had failed and the
    /// only surviving record of them was the count. A refused connect, a
    /// reset mid-reply and an 800 ms read timeout are three different faults
    /// with three different causes, and all three used to arrive as
    /// `reachable = false`.
    #[test]
    fn an_unreachable_node_records_which_failure_it_was() {
        // Port 1 refuses immediately on every platform this runs on, so the
        // test costs no wall-clock and exercises the refused-connect arm
        // rather than a timeout.
        let n = observe("127.0.0.1:1");
        assert!(!n.reachable, "port 1 must not be reachable");
        assert!(
            !n.why.is_empty(),
            "an unreachable node must record why; this emptiness IS the bug"
        );
        assert!(
            n.why.contains("FLINTINFO"),
            "the reason must name the call that failed, got {:?}",
            n.why
        );
        assert!(
            n.why.contains("PING no") && n.why.contains("socket closed"),
            "the reason must carry the PING and socket outcomes the promote \
             decision is actually made on, got {:?}",
            n.why
        );
    }

    /// A node that ANSWERS records nothing, so the tick line stays readable
    /// and an empty `why` keeps its meaning: this node was fine.
    ///
    /// The positive control for the test above — without it, a `why` that was
    /// unconditionally populated would pass that assertion while destroying
    /// the distinction the line depends on.
    #[test]
    fn a_healthy_poll_records_no_reason() {
        let mut n = Node {
            addr: "127.0.0.1:7001".into(),
            reachable: true,
            socket_alive: true,
            why: String::new(),
            role: String::new(),
            loading: false,
            epoch: 0,
            live_replicas: 0,
            seq_lag: None,
            lag_ms: None,
            lag_soft_ms: None,
            latest_seq: None,
            last_applied: None,
            follows: None,
        };
        apply_flintinfo(&mut n, "role:master\nrole_epoch:0,65\n");
        assert_eq!(n.role, "master");
        assert!(
            n.why.is_empty(),
            "a node that answered must leave `why` empty, or the promotion \
             line cannot tell a silent node from a talkative one"
        );
    }
}
