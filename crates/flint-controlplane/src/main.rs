// SPDX-License-Identifier: Elastic-2.0
//! flint-controlplane (v1): the global control plane's tenant-registry +
//! snapshot-push half (design.md §2.2).
//!
//! Holds DURABLE INTENT only — what cannot be re-derived by observing data
//! nodes: the tenant registry (token, namespace, shuffle-shard proxy
//! subset), the proxy fleet, and group topology. Every mutation bumps a
//! version and persists atomically before it is observable. Never on the
//! data path: proxies serve from their last-pushed table if the control
//! plane is down (its outage pauses onboarding, not traffic).
//!
//! Snapshot push (the xDS pattern over RESP framing): a proxy subscribes
//! with `CPWATCH <its-addr> <last-version>`; the connection is hijacked and
//! the control plane pushes a filtered snapshot — the shared pair topology
//! plus ONLY that proxy's assigned tenants — whenever the version advances,
//! reading an ACK per push. The filtering is the sub-group boundary
//! (design.md §2.1): a proxy never holds tokens it does not serve.
//!
//! Admin API (RESP):
//!   `CPADDPROXY <addr>`                     register a fleet member
//!   `CPDELPROXY <addr>`                     retire a registration (and drop
//!                                           it from every tenant subset)
//!   `CPADDPAIR <a,b[,c]>`                   register a replica set
//!   `CPADDTENANT <name> <token> <ns> [k]`   add tenant; subset = shuffle
//!                                           shard of k (default 2) proxies
//!   `CPADDTENANTONPAIR <name> <token> <ns> <pair> [k]`
//!                                           add a tenant placed on one pair
//!                                           (ADR-0053); needs --placed-tenants
//!   `CPPLACED`                              placed tenants, `ns pair` each
//!   `CPSETSUBSET <name> <p1,p2|*|->`        override subset: an explicit
//!                                           list, `*` = every registered
//!                                           proxy, `-` = NONE (drain). The
//!                                           reply says which, because `-`
//!                                           reads like "all" and means the
//!                                           opposite: a tenant set to `-`
//!                                           is served nowhere and answers
//!                                           -WRONGPASS at every edge.
//!   CPINFO                                  build, registry version, counts,
//!                                           and the controllers that have
//!                                           registered (ADR-0014 D1)
//!   `CPCONTROLLER <host:pid> <build>`       a controller announcing itself;
//!                                           it has no listener, so this is
//!                                           the only way its build reaches
//!                                           `status` without ssh
//!   `CPMYSTATUS <token>`                    TENANT-scoped self-view: quota,
//!                                           usage, flags, own endpoint,
//!                                           service build (ADR-0014 D3)
//!   `CPSNAPSHOT <proxy-addr>`               one-shot filtered snapshot
//!   CPSUBSETS                               list tenant -> proxy subset
//!                                           (names and addresses; no tokens)
//!
//! v1 scope: single node, durable file state (the serialized form is the
//! future Raft snapshot). openraft ×3 HA is the follow-on; so are deltas
//! (full snapshots are fine at this state size), token rotation, and DNS
//! publication of subsets.
//!
//! Usage: flint-controlplane --port 7500 --state /path/state

// BUG-0276: a log line that cannot be written is dropped, not a panic.
#![deny(clippy::print_stderr, clippy::print_stdout)]

#[macro_use]
extern crate flint_log;

mod ha;
mod raft;
mod registry;
mod state;
mod tenant;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use flint_resp::{Decoded, Value, decode, encode};
use state::{State, canonical_members, clean, shuffle_shard};

/// Whether this control plane may create a tenant placed on one pair
/// (ADR-0053): `--placed-tenants`. Off by default in the release that first
/// reads placement, so a rollback to one that predates it can never meet a
/// placed tenant. A release that predates it would route such a tenant's
/// keys across every pair, away from where they are.
pub(crate) static PLACED_TENANTS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The `<pair>` of `CPADDTENANTONPAIR`, checked. `None` for `CPADDTENANT`.
pub(crate) fn placement_arg(placed: bool, raw: Option<String>) -> Result<Option<usize>, String> {
    if !placed {
        return Ok(None);
    }
    if !PLACED_TENANTS.load(std::sync::atomic::Ordering::Relaxed) {
        return Err(
            "placed tenants are off: start the control plane with --placed-tenants \
                    (ADR-0053)"
                .into(),
        );
    }
    match raw.and_then(|v| v.parse::<usize>().ok()) {
        Some(p) => Ok(Some(p)),
        None => {
            Err("CPADDTENANTONPAIR <name> <token> <ns> <pair> [k]: <pair> is a pair index".into())
        }
    }
}

/// A placed tenant's namespace is its alone (ADR-0053): its keys all live
/// on its pair, and a second tenant spread across pairs in the same
/// namespace would put some of them elsewhere. And its pair must exist.
pub(crate) fn placement_allowed<'a>(
    pair: Option<usize>,
    ns: &str,
    pairs: usize,
    tenants: impl Iterator<Item = &'a crate::tenant::Tenant>,
) -> Result<(), String> {
    if let Some(p) = pair
        && p >= pairs
    {
        return Err(format!("no pair {p}: the fleet has {pairs}"));
    }
    for t in tenants.filter(|t| t.ns == ns) {
        if pair.is_some() {
            return Err(format!(
                "namespace {ns} is already tenant {}'s: a placed tenant's namespace is its alone",
                t.name
            ));
        }
        if t.pair.is_some() {
            return Err(format!(
                "namespace {ns} belongs to placed tenant {}, whose keys all live on one pair",
                t.name
            ));
        }
    }
    Ok(())
}

fn arg(name: &str) -> Option<String> {
    std::env::args().skip_while(|a| a != name).nth(1)
}

/// State + a condvar so watch threads sleep until a mutation bumps the
/// version instead of polling.
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    /// Fleet-journal file (append-only JSONL beside --state). Observability,
    /// not intent: outside the durability contract of the registry.
    journal_path: String,
    /// Latest metered resident bytes per tenant NAME (CPTENANTUSAGE, set by
    /// the agent's metering sweep each interval). In-memory ONLY — telemetry
    /// for CPMYUSAGE/console reads, never persisted, never versioned.
    usage: Mutex<std::collections::HashMap<String, u64>>,
    /// The LEASE FAST PATH (ADR-0018): master-of-record mirror + renewal
    /// telemetry, under its OWN lock. CPLEASE touches only this — never
    /// `state` — so a renewal can never queue behind a snapshot being
    /// serialized or a commit being fsynced. A renewal that waits past the
    /// TTL is indistinguishable from a partition to the master holding it,
    /// and CP OVERLOAD must not be able to fence the fleet. Writes (CPFENCE,
    /// adoption) go through `state` first for durability, then here; lock
    /// order is always state -> leases, never both held for a renewal.
    leases: Mutex<LeaseFast>,
}

/// See `Shared::leases`. `entries` mirrors `State::leases`; the ring holds
/// the last 128 renewal latencies (µs) for CPINFO's `lease_p99_us` — the
/// gauge that says whether the isolation above is actually holding.
#[derive(Default)]
struct LeaseFast {
    entries: Vec<(Vec<String>, String, u64)>,
    renewals_total: u64,
    lat_us: Vec<u32>,
    lat_idx: usize,
}

/// Re-derive the fast mirror from the applied state (ADR-0032 step 4).
///
/// THE MIRROR IS A COPY, NOT A SECOND LEDGER. Every mutating arm used to patch
/// `lf.entries` in its own way beside the change it made to `st.leases` — a
/// repoint here, a push there, an increment in the third — which is three
/// chances to write the record and forget the cache, and BUG-0151 is what one
/// of them cost: a repoint that updated the durable row while the control
/// plane kept answering CPLEASE out of the stale one.
///
/// CALLED UNDER THE STATE LOCK, in the documented order (state -> leases), so
/// two mutations cannot interleave and leave the mirror describing neither:
/// whoever holds `state` decides what the mirror says next. A renewal takes
/// only `leases` and never both, so the isolation that makes CPLEASE a fast
/// path is unchanged — this copies a handful of rows while holding a lock the
/// renewal path does not want.
fn publish_lease_mirror(shared: &Shared, st: &State) {
    if let Ok(mut lf) = shared.leases.lock() {
        lf.entries = st.leases.clone();
    }
}

impl LeaseFast {
    fn record_latency(&mut self, us: u32) {
        if self.lat_us.len() < 128 {
            self.lat_us.push(us);
        } else {
            self.lat_us[self.lat_idx % 128] = us;
        }
        self.lat_idx = (self.lat_idx + 1) % 128;
    }
    fn p99_us(&self) -> u32 {
        if self.lat_us.is_empty() {
            return 0;
        }
        let mut v = self.lat_us.clone();
        v.sort_unstable();
        v[(v.len() * 99 / 100).min(v.len() - 1)]
    }
}

fn ok() -> Value {
    Value::Simple("OK".into())
}

fn err(msg: &str) -> Value {
    Value::Error(format!("ERR {msg}"))
}

/// `CPHANDOVER`'s answer (BUG-0207), shared by both control planes: the query
/// is an integer (milliseconds left, 0 for none), so a caller tells "no hold"
/// from "this CP does not know the verb" by the reply's TYPE.
pub(crate) fn handover_value(r: Result<state::HandoverReply, String>) -> Value {
    match r {
        Ok(state::HandoverReply::Remaining(ms)) => {
            Value::Integer(i64::try_from(ms).unwrap_or(i64::MAX))
        }
        Ok(state::HandoverReply::Set(ms)) => Value::Simple(format!("OK hold {ms}")),
        Ok(state::HandoverReply::Cleared) => Value::Simple("OK cleared".into()),
        Err(e) => Value::Error(e),
    }
}

fn handle(shared: &Shared, args: &[Vec<u8>]) -> Value {
    let cmd = args
        .first()
        .map(|c| c.to_ascii_uppercase())
        .unwrap_or_default();
    let text = |i: usize| -> Option<String> {
        args.get(i)
            .and_then(|r| std::str::from_utf8(r).ok())
            .map(String::from)
    };
    match cmd.as_slice() {
        b"PING" => Value::Simple("PONG".into()),
        b"CPADDPROXY" => {
            let Some(addr) = text(1).filter(|a| clean(a)) else {
                return err("CPADDPROXY <addr>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // THE CONDITION STAYS IN DISPATCH, the change does not. Calling
            // apply_mutation unconditionally would be correct -- AddProxy
            // re-checks containment -- and would still commit, bump the
            // version and wake every proxy's watch loop for a no-op.
            if !st.proxies.contains(&addr) {
                st.apply_mutation(registry::Mutation::AddProxy(addr));
                match st.commit() {
                    Ok(_) => {}
                    Err(e) => return err(&format!("persist: {e}")),
                }
                shared.changed.notify_all();
            }
            ok()
        }
        b"CPDELPROXY" => {
            let Some(addr) = text(1) else {
                return err("CPDELPROXY <addr>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.proxies.iter().any(|p| p == &addr) {
                return err(&format!("no such proxy {addr}"));
            };
            // ADR-0030 LIVED HERE, and this is the line that closes it. The
            // retire-and-refill was two implementations of one verb: the first
            // version of that fix went into `Mutation::DelProxy` alone, six
            // unit tests passed, and THIS path -- the one
            // `subset_ratchet_drill` exercises -- did nothing at all. Both were
            // then maintained side by side, agreeing, with nothing able to
            // report them drifting again.
            //
            // Now there is one. A retired proxy must not linger in any
            // tenant's subset and the hole it leaves must be refilled, and
            // what that sentence means is `Mutation::DelProxy`.
            st.apply_mutation(registry::Mutation::DelProxy(addr.clone()));
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            Value::Simple(format!("OK retired {addr}"))
        }
        b"CPADDPAIR" => {
            let Some(pair) = text(1).as_deref().and_then(canonical_members) else {
                return err("CPADDPAIR <a,b[,c]> [start-end|-]");
            };
            // Optional slot range: level-1 routing state. "-" (or absent) =
            // unranged; an EXPANSION pair should pass "-" so joining adds
            // capacity without re-routing unmigrated slots.
            let range = text(2).as_deref().and_then(state::parse_range);
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // Same shape as CPADDPROXY: the dedupe decides whether anything
            // happens, `AddPair` decides what happening means -- including
            // padding `ranges` so the two vectors stay the same length.
            if !st.pairs.contains(&pair) {
                st.apply_mutation(registry::Mutation::AddPair { nodes: pair, range });
                match st.commit() {
                    Ok(_) => {}
                    Err(e) => return err(&format!("persist: {e}")),
                }
                shared.changed.notify_all();
            }
            ok()
        }
        // Replace pair <idx>'s membership (node swap). The pair id is the
        // stable identity (slot ranges are positional); membership floats.
        b"CPSETPAIR" => {
            let (Some(idx), Some(nodes)) = (
                text(1).and_then(|v| v.parse::<usize>().ok()),
                text(2).as_deref().and_then(canonical_members),
            ) else {
                return err("CPSETPAIR <idx> <a,b[,c]>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // THE INDEX IS CHECKED, NOTHING IS READ OUT. This used to clone
            // the old membership so the fast mirror could be repointed from it
            // by hand; the mirror is re-derived now (ADR-0032 step 4), and
            // `SetPair` takes the old row's identity from the state itself.
            if idx >= st.pairs.len() {
                return err("no such pair index");
            }
            st.apply_mutation(registry::Mutation::SetPair { idx, nodes });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            // The mirror is re-derived, not repointed a second time: BUG-0151
            // was this arm updating `st.leases` and leaving `lf.entries`
            // naming the old membership, and a copy cannot disagree with what
            // it copies. `apply_mutation` still knows nothing about the cache.
            publish_lease_mirror(shared, &st);
            drop(st);
            shared.changed.notify_all();
            ok()
        }
        b"CPADDTENANT" | b"CPADDTENANTONPAIR" => {
            let placed = cmd.as_slice() == b"CPADDTENANTONPAIR";
            let usage = if placed {
                "CPADDTENANTONPAIR <name> <token> <ns> <pair> [k]"
            } else {
                "CPADDTENANT <name> <token> <ns> [k]"
            };
            let (Some(name), Some(token), Some(ns)) = (text(1), text(2), text(3)) else {
                return err(usage);
            };
            if !clean(&name) || !clean(&token) || !clean(&ns) {
                return err("invalid name/token/ns (space-free, <=128 chars)");
            }
            let pair = match placement_arg(placed, text(4)) {
                Ok(p) => p,
                Err(e) => return err(&e),
            };
            let k: usize = text(if placed { 5 } else { 4 })
                .and_then(|v| v.parse().ok())
                .unwrap_or(2);
            // ADR-0006 D1: only the DIGEST is stored/pushed; the plaintext
            // dies with this request.
            let token = flint_tls::sha256_hex(token.as_bytes());
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if st.tenants.contains_key(&name) {
                return err("tenant exists");
            }
            if st.tenants.values().any(|t| t.token == token) {
                return err("token already in use");
            }
            if let Err(e) = placement_allowed(pair, &ns, st.pairs.len(), st.tenants.values()) {
                return err(&e);
            }
            let subset = shuffle_shard(&name, &st.proxies, k);
            let reply = format!("OK tenant {name} ns {ns} subset [{}]", subset.join(","));
            // The eleven field defaults were written out here AND in
            // `Mutation::AddTenant`. Two literals of "what a new tenant is" is
            // how BUG-0152's pair of flags came to be written in one place and
            // not the other.
            st.apply_mutation(registry::Mutation::AddTenant {
                name,
                token,
                ns,
                subset,
                pair,
            });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            Value::Simple(reply)
        }
        b"CPDELTENANT" => {
            // Remove a tenant: the record (auth revoked on the next snapshot
            // push — proxies drop the grant) and its namespace's slot-map
            // exception rows (a dead ns must not pin slot ownership). DATA
            // is not touched here — the CP holds no data; `flintctl tenant
            // remove` follows with a namespace wipe on the pairs.
            let Some(name) = text(1) else {
                return err("CPDELTENANT <name>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // Read the namespace WITHOUT removing: the reply needs it, and
            // `DelTenant` is what decides that removing a tenant also retires
            // its namespace's slot-map exception rows.
            let Some(ns) = st.tenants.get(&name).map(|t| t.ns.clone()) else {
                return err("no such tenant");
            };
            st.apply_mutation(registry::Mutation::DelTenant { name: name.clone() });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            drop(st);
            if let Ok(mut usage) = shared.usage.lock() {
                usage.remove(&name);
            }
            shared.changed.notify_all();
            Value::Simple(format!("OK removed {name} ns {ns}"))
        }
        b"CPSETSUBSET" => {
            let (Some(name), Some(subset)) = (text(1), text(2)) else {
                return err("CPSETSUBSET <name> <p1,p2|*|->");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            let all: Vec<String> = st.proxies.clone();
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            // Resolving the `-` / `*` / list spelling is DISPATCH's job: it is
            // the wire syntax this transport accepts, and the Raft path never
            // sees it. What the resolved list MEANS is SetSubset.
            let subset: Vec<String> = match subset.as_str() {
                "-" => Vec::new(),
                "*" => all,
                list => list.split(',').map(String::from).collect(),
            };
            let placed = subset.len();
            st.apply_mutation(registry::Mutation::SetSubset { name, subset });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            // Say what happened. `+OK` after setting a subset to `-` looks
            // identical to `+OK` after placing the tenant everywhere, and the
            // two differ by "serves nowhere".
            Value::Simple(if placed == 0 {
                "OK subset = NONE — this tenant is DRAINED and will answer -WRONGPASS at every edge"
                    .to_string()
            } else {
                format!("OK subset = {placed} proxy(ies)")
            })
        }
        // Option B: record slot-ownership truth at cutover. Owner may be a
        // pair INDEX or any member address (resolved here) — stored as the
        // index so routing follows that pair's failovers automatically.
        b"CPSETSLOT" => {
            let (Some(ns), Some(slot), Some(owner)) = (
                text(1),
                text(2).and_then(|v| v.parse::<u16>().ok()),
                text(3),
            ) else {
                return err("CPSETSLOT <ns> <slot> <pair-idx|member-addr>");
            };
            // flint_slot::SLOT_COUNT without taking the dep for one constant.
            if slot >= 16384 {
                return err("slot out of range");
            }
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            let pair: Option<u16> = owner.parse::<u16>().ok().or_else(|| {
                st.pairs
                    .iter()
                    .position(|p| p.contains(&owner))
                    .map(|i| i as u16)
            });
            let Some(pair) = pair.filter(|p| (*p as usize) < st.pairs.len()) else {
                return err("owner is neither a pair index nor a member address");
            };
            st.apply_mutation(registry::Mutation::SetSlotOwner { ns, slot, pair });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // SHARP EDGE (documented, not guarded — the CP cannot see data
        // placement): clearing a row makes routing fall back to the range
        // default. Safe ONLY after the slot's data moved back, or as part
        // of a consolidation that rewrites the pair range to cover the
        // exception. Clearing while data sits on the excepted pair SPLITS
        // ownership: reads answer nil from the wrong pair, writes land
        // there. Operator-invoked only; automation must use the future
        // consolidation op.
        b"CPCLEARSLOT" => {
            let (Some(ns), Some(slot)) = (text(1), text(2).and_then(|v| v.parse::<u16>().ok()))
            else {
                return err("CPCLEARSLOT <ns> <slot>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // ASK FIRST, THEN APPLY. The refusal is this transport's --
            // a client that cleared nothing deserves an error, while a Raft
            // entry cannot mean different things depending on what it found --
            // so the predicate lives in tenant.rs and both callers use it
            // rather than main.rs keeping a second copy of the coverage test.
            if !crate::tenant::covers_slot(&st.exceptions, &ns, slot) {
                return err("no such exception");
            }
            st.apply_mutation(registry::Mutation::ClearSlotOwner { ns, slot });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // The queryable ownership truth: "ns lo hi pair" per RUN.
        // ADR-0053: the placed tenants, one `ns pair` line each. Read by the
        // controller and by `flintctl migrate-slots`, which must not move a
        // placed tenant's slots one at a time.
        b"CPPLACED" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            Value::Array(Some(crate::tenant::placed_lines(st.tenants.values())))
        }
        b"CPSLOTS" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            Value::Array(Some(
                st.exceptions
                    .iter()
                    .map(|(ns, lo, hi, pair)| {
                        Value::Bulk(Some(format!("{ns} {lo} {hi} {pair}").into_bytes()))
                    })
                    .collect(),
            ))
        }
        // The consolidation sweep, cron-able: merge adjacent runs and drop
        // rows redundant against the default ranges. Replies with the row
        // count that remains.
        b"CPCONSOLIDATE" => {
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            st.apply_mutation(registry::Mutation::ConsolidateSlots);
            let rows = st.exceptions.len();
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            Value::Integer(rows as i64)
        }
        // Federation flag (ADR-0007, plumbing): marks the tenant as served
        // by a dedicated multi-cluster proxy group. Rides the snapshot as
        // 'f'; no routing consequence until the fleet-map work lands.
        // Async write-queue opt-in (ADR-0005 D4) — the hot-key write
        // mitigation, operator-set. Pushed to the proxy as the 'a' flag on
        // the next snapshot; applies to client connections authed after it.
        b"CPTENANTASYNC" => {
            let (Some(name), Some(mode)) = (text(1), text(2)) else {
                return err("CPTENANTASYNC <name> <on|off>");
            };
            let on = match mode.as_str() {
                "on" => true,
                "off" => false,
                _ => return err("CPTENANTASYNC <name> <on|off>"),
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::SetAsyncWrites { name, on });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        b"CPTENANTFEDERATE" => {
            let (Some(name), Some(mode)) = (text(1), text(2)) else {
                return err("CPTENANTFEDERATE <name> <on|off>");
            };
            let on = match mode.as_str() {
                "on" => true,
                "off" => false,
                _ => return err("CPTENANTFEDERATE <name> <on|off>"),
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::SetFederated { name, on });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // Replica-read opt-in for a tenant (ADR-0005 D7). Pushed to the
        // proxy on the next snapshot; writes stay on the master regardless.
        b"CPTENANTREADS" => {
            let (Some(name), Some(mode)) = (text(1), text(2)) else {
                return err("CPTENANTREADS <name> <on|off>");
            };
            let on = match mode.as_str() {
                "on" => true,
                "off" => false,
                _ => return err("CPTENANTREADS <name> <on|off>"),
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::SetReplicaReads { name, on });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // Proxy near-cache opt-in for a tenant (ADR-0005 D6): the tenant
        // accepts TTL-bounded stale reads from the proxy's local cache.
        // The cache's TTL/size are the PROXY operator's runtime knobs
        // (PROXYCACHE); this flag is the tenant's consent.
        b"CPTENANTCACHE" => {
            let (Some(name), Some(mode)) = (text(1), text(2)) else {
                return err("CPTENANTCACHE <name> <on|off>");
            };
            let on = match mode.as_str() {
                "on" => true,
                "off" => false,
                _ => return err("CPTENANTCACHE <name> <on|off>"),
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::SetLocalCache { name, on });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // Tenant quotas (M5): fleet ops/s + storage bytes; 0 = unlimited.
        // The rate reaches proxies pre-divided by subset size (tenant.rs);
        // the bytes cap is the metering loop's input, not the proxy's.
        b"CPTENANTQUOTA" => {
            let (Some(name), Some(ops), Some(bytes)) = (
                text(1),
                text(2).and_then(|v| v.parse::<u64>().ok()),
                text(3).and_then(|v| v.parse::<u64>().ok()),
            ) else {
                return err("CPTENANTQUOTA <name> <ops_per_sec> <max_bytes>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::SetQuota {
                name,
                ops_per_sec: ops,
                max_bytes: bytes,
            });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // Co-processor command families (ADR-0010 D1): the CP is the fleet's
        // single source for the family route table (proxies otherwise only get
        // it from the static --families flag). Prefix uppercased so state is
        // canonical; endpoints are opaque host:port strings the proxy dials.
        b"CPFAMILY" => {
            let (Some(prefix), Some(addrs)) = (text(1), text(2)) else {
                return err("CPFAMILY <prefix> <host:port[,host:port]>");
            };
            let prefix = prefix.to_ascii_uppercase();
            let endpoints: Vec<String> = addrs
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if prefix.is_empty() || endpoints.is_empty() {
                return err("CPFAMILY <prefix> <host:port[,host:port]>");
            }
            if !crate::tenant::valid_family_prefix(&prefix) {
                return err(
                    "CPFAMILY <prefix> must be printable ASCII without spaces, '=', ';' or ','",
                );
            }
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            st.apply_mutation(registry::Mutation::SetFamily { prefix, endpoints });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        b"CPFAMILYCLEAR" => {
            let Some(prefix) = text(1) else {
                return err("CPFAMILYCLEAR <prefix>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            st.apply_mutation(registry::Mutation::ClearFamily {
                prefix: prefix.to_ascii_uppercase(),
            });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        b"CPFAMILIES" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let body = st
                .families
                .iter()
                .map(|(p, a)| format!("{p} {}", a.join(",")))
                .collect::<Vec<_>>()
                .join("\n");
            Value::Bulk(Some(body.into_bytes()))
        }
        // The metering loop's storage verdict (M5): flips the 'q' flag the
        // proxies shed writes on. Operator-invocable too (support cases).
        b"CPTENANTOVERQUOTA" => {
            let (Some(name), Some(mode)) = (text(1), text(2)) else {
                return err("CPTENANTOVERQUOTA <name> <on|off>");
            };
            let on = match mode.as_str() {
                "on" => true,
                "off" => false,
                _ => return err("CPTENANTOVERQUOTA <name> <on|off>"),
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::SetOverQuota { name, on });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        b"CPROTATETOKEN" => {
            let (Some(name), Some(new)) = (text(1), text(2)) else {
                return err("CPROTATETOKEN <name> <new-token>");
            };
            if !clean(&new) {
                return err("invalid token");
            }
            let new = flint_tls::sha256_hex(new.as_bytes());
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if st
                .tenants
                .values()
                .any(|t| t.token == new || t.prev_token.as_deref() == Some(new.as_str()))
            {
                return err("token already in use");
            }
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::RotateToken { name, new });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            Value::Simple("OK rotated (both tokens valid until CPDROPPREV)".into())
        }
        b"CPDROPPREV" => {
            let Some(name) = text(1) else {
                return err("CPDROPPREV <name>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if !st.tenants.contains_key(&name) {
                return err("no such tenant");
            }
            st.apply_mutation(registry::Mutation::DropPrev { name });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // The registered proxy fleet, comma-joined — the exporter's poll list.
        // Agent-set usage gauge (metering sweep): latest resident bytes per
        // tenant. Telemetry, in-memory, unversioned.
        b"CPTENANTUSAGE" => {
            let (Some(name), Some(bytes)) = (text(1), text(2).and_then(|v| v.parse::<u64>().ok()))
            else {
                return err("CPTENANTUSAGE <name> <bytes>");
            };
            if let Ok(mut usage) = shared.usage.lock() {
                usage.insert(name, bytes);
            }
            ok()
        }
        // Tenant-scoped self-service view (console v1): the TOKEN is the
        // credential — a tenant can read exactly its own row, nothing else.
        // Reply: "name ns ops_per_sec max_bytes over_quota resident_bytes".
        b"CPMYUSAGE" => {
            let Some(token) = text(1) else {
                return err("CPMYUSAGE <token>");
            };
            let token = flint_tls::sha256_hex(token.as_bytes());
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let Some(t) = st
                .tenants
                .values()
                .find(|t| t.token == token || t.prev_token.as_deref() == Some(token.as_str()))
            else {
                return Value::Error("WRONGPASS invalid token".into());
            };
            let bytes = shared
                .usage
                .lock()
                .ok()
                .and_then(|u| u.get(&t.name).copied())
                .unwrap_or(0);
            Value::Bulk(Some(
                format!(
                    "{} {} {} {} {} {} {} {} {}\r\n",
                    t.name,
                    t.ns,
                    t.ops_per_sec,
                    t.max_bytes,
                    t.over_quota as u8,
                    bytes,
                    t.replica_reads as u8,
                    t.local_cache as u8,
                    t.async_writes as u8
                )
                .into_bytes(),
            ))
        }
        b"CPMYSTATUS" => {
            // ADR-0014 D3. CPMYCONFIG is a SETTER and CPMYUSAGE returns a
            // bare positional line; a tenant had no way to ask "what is my
            // quota, which flags am I on, what am I connected to". The
            // console's /api/overview answers some of it for the SaaS path
            // only, so self-hosted and marketplace tenants had nothing.
            //
            // Same token-digest lookup as CPMYUSAGE — no new
            // authentication path, and the scoping is therefore the one
            // already in use rather than a second implementation of it.
            let Some(token) = text(1) else {
                return err("CPMYSTATUS <token>");
            };
            let token = flint_tls::sha256_hex(token.as_bytes());
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let Some(t) = st
                .tenants
                .values()
                .find(|t| t.token == token || t.prev_token.as_deref() == Some(token.as_str()))
            else {
                return Value::Error("WRONGPASS invalid token".into());
            };
            let bytes = shared
                .usage
                .lock()
                .ok()
                .and_then(|u| u.get(&t.name).copied())
                .unwrap_or(0);
            // The BODY is `tenant::my_status_body`, shared with the raft
            // dispatcher. It was inline here and NOWHERE in ha.rs, which is
            // BUG-0148: a tenant on a replicated control plane got `unknown
            // command` for the one command ADR-0014 gives them.
            Value::Bulk(Some(crate::tenant::my_status_body(
                t,
                bytes,
                &build_version(),
            )))
        }
        // Tenant SELF-ROTATION (ADR-0006 D3): the CURRENT token is the
        // credential; the CP MINTS the successor (tenants never choose
        // secrets), stores only its digest, and returns the plaintext ONCE
        // — the caller's copy is the only copy. The old token stays valid
        // (dual-version window) until the rotation loop observes it
        // drained and drops it. A rotation already in flight is refused:
        // the window holds exactly two tokens.
        b"CPMYROTATE" => {
            let Some(token) = text(1) else {
                return err("CPMYROTATE <current-token>");
            };
            let digest = flint_tls::sha256_hex(token.as_bytes());
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // The MAP KEY, not `t.name`: `RotateToken` finds its tenant by
            // key, and the entry this lookup matched is the one to rotate.
            let Some((name, t)) = st.tenants.iter().find(|(_, t)| t.token == digest) else {
                return Value::Error(
                    "WRONGPASS invalid token (rotation needs the CURRENT token)".into(),
                );
            };
            if t.prev_token.is_some() {
                return err("rotation in progress; previous token not yet drained");
            }
            let name = name.clone();
            let new_plain = flint_tls::mint_token();
            let new_digest = flint_tls::sha256_hex(new_plain.as_bytes());
            st.apply_mutation(registry::Mutation::RotateToken {
                name,
                new: new_digest,
            });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            Value::Bulk(Some(new_plain.into_bytes()))
        }
        // Tenant SELF-SERVICE config (portal): the token is the credential;
        // a tenant may toggle exactly the two consent knobs that are ITS
        // choice by contract (ADR-0005: replica reads, near-cache) — never
        // quotas, never another tenant. Pushed to proxies like any change.
        b"CPMYCONFIG" => {
            let (Some(token), Some(setting), Some(mode)) = (text(1), text(2), text(3)) else {
                return err("CPMYCONFIG <token> <replica-reads|near-cache|async-writes> <on|off>");
            };
            let token = flint_tls::sha256_hex(token.as_bytes());
            let on = match mode.as_str() {
                "on" => true,
                "off" => false,
                _ => {
                    return err(
                        "CPMYCONFIG <token> <replica-reads|near-cache|async-writes> <on|off>",
                    );
                }
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            let Some(name) = st
                .tenants
                .iter()
                .find(|(_, t)| t.token == token || t.prev_token.as_deref() == Some(token.as_str()))
                .map(|(name, _)| name.clone())
            else {
                return Value::Error("WRONGPASS invalid token".into());
            };
            let mutation = match setting.as_str() {
                "replica-reads" => registry::Mutation::SetReplicaReads { name, on },
                "near-cache" => registry::Mutation::SetLocalCache { name, on },
                // The tenant's OWN latency trade (ADR-0005 D4): coalesce
                // its batchable writes through the node queue.
                "async-writes" => registry::Mutation::SetAsyncWrites { name, on },
                _ => return err("unknown setting (replica-reads|near-cache|async-writes)"),
            };
            st.apply_mutation(mutation);
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            ok()
        }
        // Tenant metering view (M5): one "name ns ops_per_sec max_bytes
        // over_quota" line per tenant — the agent's sweep input. Tokens are
        // deliberately NOT included (this surface feeds metering, not auth).
        b"CPTENANTS" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let usage = shared.usage.lock().ok();
            let mut out = String::new();
            for t in st.tenants.values() {
                let bytes = usage
                    .as_ref()
                    .and_then(|u| u.get(&t.name).copied())
                    .unwrap_or(0);
                out.push_str(&format!(
                    "{} {} {} {} {} {} {} {} {} {} {}\r\n",
                    t.name,
                    t.ns,
                    t.ops_per_sec,
                    t.max_bytes,
                    t.over_quota as u8,
                    bytes,
                    t.replica_reads as u8,
                    t.local_cache as u8,
                    t.prev_token.as_deref().unwrap_or("-"),
                    t.federated as u8,
                    t.async_writes as u8
                ));
            }
            Value::Bulk(Some(out.into_bytes()))
        }
        // Fleet admin token: current (returned to the mesh-authenticated
        // agent so it can present it to proxies) — this port is the mTLS CP
        // surface, so the caller is already an operator.
        b"CPADMINTOKEN" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            match &st.admin_token {
                Some(t) => Value::Bulk(Some(t.clone().into_bytes())),
                None => Value::Bulk(None),
            }
        }
        // Rotate the fleet admin token (ADR-0006 D4): mint the successor,
        // current -> previous, return the new plaintext ONCE. Both remain
        // valid (proxies get both digests) until the agent retires prev.
        b"CPADMINROTATE" => {
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            if st.admin_prev.is_some() {
                return err("admin rotation in progress; previous token not yet retired");
            }
            let new_plain = flint_tls::mint_token();
            let prev = st.admin_token.clone();
            st.apply_mutation(registry::Mutation::SetAdmin {
                token: Some(new_plain.clone()),
                prev,
            });
            match st.commit() {
                Ok(_) => {}
                Err(e) => return err(&format!("persist: {e}")),
            }
            shared.changed.notify_all();
            Value::Bulk(Some(new_plain.into_bytes()))
        }
        // Retire the previous admin token (the agent calls this once it has
        // adopted current across the fleet — drop-on-adoption).
        b"CPADMINPREV" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            Value::Integer(st.admin_prev.is_some() as i64)
        }
        b"CPADMINDROPPREV" => {
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // The condition stays here, as in CPADDPROXY: dropping a prev
            // that is not there must not commit, bump or wake anyone.
            if st.admin_prev.is_some() {
                let token = st.admin_token.clone();
                st.apply_mutation(registry::Mutation::SetAdmin { token, prev: None });
                match st.commit() {
                    Ok(_) => {}
                    Err(e) => return err(&format!("persist: {e}")),
                }
                shared.changed.notify_all();
            }
            ok()
        }
        b"CPPROXIES" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            Value::Bulk(Some(st.proxies.join(",").into_bytes()))
        }
        // The read-back `CPSETSUBSET` never had. See `state::subsets_spec`
        // for why this and not `CPSNAPSHOT`: that one carries tokens.
        b"CPSUBSETS" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let spec = crate::state::subsets_spec(
                st.tenants.values().map(|t| (t.name.as_str(), &t.subset)),
            );
            Value::Bulk(Some(spec.into_bytes()))
        }
        // DNS subset publication: render the authoritative zone data for the
        // tenant->proxy-subset mapping. Each tenant resolves to ONLY its
        // shuffle-shard subset — DNS is how clients land on their sub-group
        // without a bootstrap service. Output is standard zone A records;
        // pushing them to a provider (Route53 etc.) is an integration on
        // top of this rendering.
        b"CPDNSZONE" => {
            let Some(suffix) = text(1).filter(|z| clean(z)) else {
                return err("CPDNSZONE <zone-suffix>");
            };
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let zone = state::dns_zone(
                &suffix,
                st.tenants.values().map(|t| (t.name.as_str(), &t.subset)),
            );
            Value::Bulk(Some(zone.into_bytes()))
        }
        // Fleet journal (flint-journal): typed state-transition events from
        // every component. Append is a single pre-serialized JSON line.
        b"CPJOURNAL" => {
            let Some(line) = text(1) else {
                return err("CPJOURNAL <event-json>");
            };
            match flint_journal::append_line(&shared.journal_path, &line) {
                Ok(()) => ok(),
                Err(e) => err(&format!("journal append: {e}")),
            }
        }
        b"CPJOURNALREAD" => {
            // CPJOURNALREAD <n> [KINDS <kind,kind,...>]
            //
            // ADR-0018 item 1. See the twin arm in ha.rs for the full
            // reasoning; the short version is that filtering happens BEFORE
            // the tail, so a consumer's horizon is sized by the volume of
            // what it reasons about rather than by total fleet chatter, and
            // an unknown kind is an ERROR because for a budget counter an
            // empty result reads as "no actions taken" — full budget, act
            // freely — which removes the guard instead of degrading it.
            let kinds = match flint_journal::parse_kinds_arg(text(2).as_deref(), text(3).as_deref())
            {
                Ok(k) => k,
                Err(e) => return err(&e),
            };
            let n = text(1).and_then(|v| v.parse().ok()).unwrap_or(50);
            let lines = flint_journal::tail_kinds(&shared.journal_path, n, &kinds);
            Value::Bulk(Some(lines.join("\n").into_bytes()))
        }
        b"CPINFO" => {
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let cdr = arg("--internal-cert")
                .as_deref()
                .and_then(flint_tls::cert_days_remaining)
                // BUG-0095: a number, not the word `none`. The exporter emits
                // only values that parse, so this series used to be present
                // while a certificate was readable and absent when it was not.
                .unwrap_or(flint_tls::CERT_DAYS_UNKNOWN);
            // `version:` was NEVER a software version — it is the registry
            // generation counter that drives CPWATCH, sitting in an
            // operator-visible response right next to cert_days_remaining
            // and reading exactly like a build. ADR-0014 D1 renames it to
            // registry_version: and adds the real one.
            //
            // The old key stays for one release as an ALIAS, because
            // CPWATCH clients parse it: the rename is the point, breaking
            // the watch protocol to achieve it is not. Emitting both is
            // also what lets a mixed fleet roll in either order.
            //
            // controller_build is what the CONTROLLER last registered
            // (CPCONTROLLER). It has no listener and must not gain one, so
            // its build is as fresh as the last thing it said — and a
            // controller that has said nothing since a roll is itself the
            // signal, which is why the timestamp travels with it.
            let controllers = st.controller_line();
            // Lease telemetry from the FAST lock, taken after `st` is
            // locked — same state -> leases order every writer uses, so
            // CPINFO cannot deadlock against CPFENCE/adoption.
            let (lr, lp99) = shared
                .leases
                .lock()
                .map(|lf| (lf.renewals_total, lf.p99_us()))
                .unwrap_or((0, 0));
            Value::Bulk(Some(
                format!(
                    "build:{}\r\nregistry_version:{}\r\nversion:{}\r\nproxies:{}\r\npairs:{}\r\ntenants:{}\r\nslot_exceptions:{}\r\nlease_renewals_total:{lr}\r\nlease_p99_us:{lp99}\r\ncert_days_remaining:{cdr}\r\n{controllers}",
                    build_version(),
                    st.version,
                    st.version,
                    st.proxies.len(),
                    st.pairs.len(),
                    st.tenants.len(),
                    st.exceptions.len()
                )
                .into_bytes(),
            ))
        }
        b"CPLEASE" => {
            // `CPLEASE <addr>` — a serving master renewing its own write
            // lease (ADR-0018). THE FAST PATH: touches Shared::leases only,
            // never `state`, so it cannot queue behind a snapshot or a
            // commit — a renewal delayed past the TTL fences a healthy
            // master, so overload isolation here is a safety property, not
            // a performance nicety. Adoption (a pair with no record yet) is
            // the one slow case and takes the state lock exactly once per
            // pair lifetime.
            let Some(addr) = text(1) else {
                return err("CPLEASE <addr>");
            };
            let t0 = std::time::Instant::now();
            {
                let Ok(mut lf) = shared.leases.lock() else {
                    return err("lease lock");
                };
                if let Some(i) = lease_row_index(&lf.entries, &addr) {
                    let master = lf.entries[i].1.clone();
                    lf.renewals_total += 1;
                    let us = t0.elapsed().as_micros().min(u128::from(u32::MAX)) as u32;
                    lf.record_latency(us);
                    return if master == addr {
                        Value::Simple("OK".into())
                    } else {
                        // A promotion is on record over this node. Refusal is
                        // the FAST fence: the caller flips read-only now
                        // instead of waiting out its TTL.
                        Value::Error(format!("SUPERSEDED {master}"))
                    };
                }
            }
            // No record: first touch. Adopt — durably, because a CP restart
            // that forgot a fencing record would let a healed old master
            // adopt itself back while its successor serves. Membership is
            // the guard: an address the registry does not know is refused.
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // MEMBERSHIP IS THE GUARD, and only the guard: the row this arm
            // used to clone out for the mirror is published from the applied
            // state instead (ADR-0032 step 4).
            if !st.pairs.iter().any(|p| p.contains(&addr)) {
                return Value::Error(
                    "NOPAIR address is not a member of any registered pair".into(),
                );
            }
            // A LOST ADOPTION RACE ENDS HERE. Two first touches for one pair
            // can both miss the fast mirror above, which is read under a
            // different lock, and the loser used to push a SECOND durable row
            // behind the winner's. `LeaseAdopt` refuses to, so dispatch must
            // not commit, or mirror, a row the mutation did not write: answer
            // from the record that won, as the fast path would a moment later.
            if let Some(i) = lease_row_index(&st.leases, &addr) {
                let master = st.leases[i].1.clone();
                drop(st);
                if let Ok(mut lf) = shared.leases.lock() {
                    lf.renewals_total += 1;
                }
                return if master == addr {
                    Value::Simple("OK".into())
                } else {
                    Value::Error(format!("SUPERSEDED {master}"))
                };
            }
            st.apply_mutation(registry::Mutation::LeaseAdopt { addr: addr.clone() });
            if let Err(e) = st.commit() {
                st.leases.pop();
                return err(&format!("persist: {e}"));
            }
            publish_lease_mirror(shared, &st);
            drop(st);
            if let Ok(mut lf) = shared.leases.lock() {
                // The row itself came from the mirror publish above; this is
                // the renewal COUNTER, which is telemetry and not state.
                lf.renewals_total += 1;
            }
            Value::Simple("OK".into())
        }
        b"CPFENCE" => {
            // `CPFENCE <addr>` — commit `addr` as its pair's master-of-record
            // BEFORE it is promoted (ADR-0018). This is the fencing write the
            // old master's next CPLEASE trips over (-SUPERSEDED), and it is
            // durable for the same reason adoption is. Also bumps the version
            // so watching proxies wake and re-probe — subsuming CPPROMOTED's
            // hint role on the promotion path.
            let Some(addr) = text(1) else {
                return err("CPFENCE <addr>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            // MEMBERSHIP IS THE GUARD, and only the guard: the row this arm
            // used to clone out for the mirror is published from the applied
            // state instead (ADR-0032 step 4).
            if !st.pairs.iter().any(|p| p.contains(&addr)) {
                return Value::Error(
                    "NOPAIR address is not a member of any registered pair".into(),
                );
            }
            // `Fence` resolves the row by CONTAINMENT, matching what CPLEASE
            // reads by. This arm once used member EQUALITY while the renewal
            // path found "the first entry whose members contain the caller" --
            // so with two rows for one pair the fence updated one and the
            // renewal read the other, and a freshly promoted master was told
            // it had been superseded by the peer it had just replaced
            // (BUG-0065). Symmetric keys mean the write and the read cannot
            // land on different rows, whatever is in the table.
            st.apply_mutation(registry::Mutation::Fence { addr: addr.clone() });
            // READ THE GENERATION BACK rather than predicting it: the mirror
            // below must carry what the record now says, and `Fence` is what
            // decides that. Membership was checked under this same lock, so a
            // missing row is unreachable -- and still an error, not a panic
            // that would poison the state lock for every later request.
            let Some(g) = lease_row_index(&st.leases, &addr).map(|i| st.leases[i].2) else {
                return err("fence recorded no lease row");
            };
            // ONE bump, from commit(), where there used to be two. `Fence`
            // sets the promoted hint the second bump existed to publish, and
            // the Raft path has always bumped once for this verb; every caller
            // relies only on the bump waking proxies parked in CPWATCH.
            if let Err(e) = st.commit() {
                return err(&format!("persist: {e}"));
            }
            // The mirror is the durable rows, copied. The containment key
            // that used to be spelled here as well is now asked once, inside
            // `Fence` -- three agreeing spellings of one lookup was how
            // BUG-0150 hid in the first place.
            publish_lease_mirror(shared, &st);
            drop(st);
            shared.changed.notify_all();
            Value::Simple(format!("OK fenced {addr} gen {g}"))
        }
        b"CPPROMOTED" => {
            // The controller reporting a promotion it just completed. This
            // does NOT set routing: it bumps a generation so the next
            // snapshot wakes every watching proxy and names the pair worth
            // re-probing. Authority stays with the epoch-fenced nodes, so a
            // wrong or replayed hint costs one probe and cannot misroute.
            let Some(addr) = text(1) else {
                return err("CPPROMOTED <addr>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            st.apply_mutation(registry::Mutation::Promoted { addr: addr.clone() });
            let next = st.promoted.as_ref().map_or(0, |(_, g)| *g);
            // Bump the version so watch() stops waiting. No commit(): the
            // hint is deliberately not durable (tenant::promote_hint), so
            // this is the one verb whose bump dispatch owns directly.
            st.version += 1;
            drop(st);
            shared.changed.notify_all();
            Value::Simple(format!("OK promoted {addr} gen {next}"))
        }
        b"CPCONTROLLER" => {
            // `CPCONTROLLER <host:pid> <build>` — the controller telling us
            // what it is (ADR-0014 D1). It has no listener, so registration
            // is the only way its build can reach `status` without ssh.
            //
            // Does NOT bump st.version and does NOT commit: this is
            // observability, not registry state. Waking every watching
            // proxy because a controller said hello would make a heartbeat
            // into fleet-wide work, and persisting it would let a stamp
            // outlive the process it describes.
            let (Some(id), Some(build)) = (text(1), text(2)) else {
                return err("CPCONTROLLER <host:pid> <build>");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            state::record_controller(&mut st.controllers, &id, &build, now);
            Value::Simple(format!("OK {id} {build}"))
        }
        b"CPHANDOVER" => {
            // `CPHANDOVER <addr> [ttl_ms]` (BUG-0207) — a planned handover
            // telling the controller its no-master gap is not an outage. Like
            // CPCONTROLLER: no commit, no version bump, nothing a proxy
            // watches. `state::handover` holds the rules; see it.
            let Some(addr) = text(1) else {
                return err("CPHANDOVER <addr> [ttl_ms]");
            };
            let Ok(mut st) = shared.state.lock() else {
                return err("state lock");
            };
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let st = &mut *st;
            handover_value(state::handover(
                &mut st.handovers,
                &st.pairs,
                &addr,
                text(2).as_deref(),
                now,
            ))
        }
        b"CPSNAPSHOT" => {
            let Some(proxy) = text(1) else {
                return err("CPSNAPSHOT <proxy-addr>");
            };
            let Ok(st) = shared.state.lock() else {
                return err("state lock");
            };
            let (v, pairs, tenants, admin, exc, promo) = st.snapshot_for(&proxy);
            let families = crate::tenant::families_spec(&st.families);
            snapshot_frame(v, &pairs, &tenants, &admin, &exc, &promo, &families)
        }
        _ => err("unknown control-plane command"),
    }
}

#[allow(clippy::too_many_arguments)]
fn snapshot_frame(
    version: u64,
    pairs: &str,
    tenants: &str,
    admin: &str,
    exc: &str,
    promo: &str,
    families: &str,
) -> Value {
    Value::Array(Some(vec![
        Value::Bulk(Some(b"SNAPSHOT".to_vec())),
        Value::Integer(version as i64),
        Value::Bulk(Some(pairs.as_bytes().to_vec())),
        Value::Bulk(Some(tenants.as_bytes().to_vec())),
        // ADR-0006 D4: "curdigest,prevdigest" — a 5th element; pre-D4
        // proxies index elements 2/3 and ignore it.
        Value::Bulk(Some(admin.as_bytes().to_vec())),
        // Option B: slot-ownership exceptions ("ns:slot:pair;..."), the
        // 6th element; older proxies ignore it, older CPs omit it.
        Value::Bulk(Some(exc.as_bytes().to_vec())),
        // 7th element (index 6): the promotion hint ("<addr>|<gen>", empty if
        // none). Same compatibility contract as the 6th: older proxies ignore
        // it, older CPs omit it, and a proxy that never sees one simply keeps
        // its pre-existing reactive rediscovery.
        Value::Bulk(Some(promo.as_bytes().to_vec())),
        // 8th element (index 7): the co-processor family route table (ADR-0010
        // D1), `PREFIX=addr;...`. ALWAYS emitted so the CP is authoritative —
        // an empty string CLEARS the proxy's table (how DEL of the last family
        // lands), distinct from an ABSENT element (older CP -> leave it alone).
        // Older proxies index 0..6 and ignore it, so appending is safe.
        Value::Bulk(Some(families.as_bytes().to_vec())),
    ]))
}

/// How long a CPWATCH may sit with nothing to push before it writes a
/// keepalive (BUG-0202).
///
/// A watch sent nothing while there was nothing to push, so two failures
/// looked like silence. A watch whose proxy had gone kept its thread and its
/// socket until the next version bump made it write and fail, and an idle
/// fleet can go days without one: the playground's CP reached 534 threads
/// in 40 hours. And a proxy could not tell an idle seat from a dead one, so
/// it abandoned a quiet seat after ten silent 30 s reads (BUG-0081), every
/// five minutes per proxy, each abandoned watch one more leak.
///
/// A keepalive answers both. Written to a proxy that has gone, it fails, and
/// the watch returns. Read by a proxy, it is a read, which is what resets
/// the proxy's idle count. Well inside that proxy's 30 s read timeout.
pub(crate) const WATCH_KEEPALIVE: Duration = Duration::from_secs(10);

/// The keepalive: a simple string, not an array. Every proxy's watch, back
/// to the first, acts only on a `SNAPSHOT` array and drops any other frame
/// it decodes, while any bytes at all count as the seat being alive. So a
/// proxy from before this reads it as liveness and nothing else.
pub(crate) const KEEPALIVE_FRAME: &[u8] = b"+KEEPALIVE\r\n";

/// CPWATCH `<proxy-addr>` `<last-version>`: hijack the connection and push a
/// filtered snapshot whenever the version advances past what the proxy has
/// ACKed. Push -> ACK -> wait-for-change -> push..., and a keepalive every
/// `keepalive` with nothing to push ([`WATCH_KEEPALIVE`]).
fn watch(
    mut stream: flint_tls::Stream,
    shared: &Shared,
    proxy: String,
    mut acked: u64,
    keepalive: Duration,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    // Bounded, so a keepalive to a peer that stopped reading cannot hold the
    // thread either.
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    // Delta suppression: the last view actually sent. A version bump whose
    // FILTERED view for this proxy is unchanged (someone else's tenant
    // changed) is acknowledged locally without a wire push — with shuffle
    // sharding most mutations touch a small subset of proxies, so most
    // pushes are no-ops. State is tiny, so suppress-identical beats
    // computing diffs.
    // The promotion hint is part of the view ON PURPOSE. A promotion changes
    // nothing else a proxy can see -- same pairs, same tenants -- so leaving
    // it out would let delta suppression swallow exactly the push this
    // feature exists to deliver, and the failure would look like "the hint
    // never arrived" rather than "the hint was discarded here".
    // families (ADR-0010) is GLOBAL, not per-proxy, but it is a pushed field,
    // so it MUST be in this tuple or a family-only change is silently
    // suppressed — the exact trap the promotion hint carries a warning about.
    let mut last_view: Option<(String, String, String, String, String, String)> = None;
    loop {
        // Wait until there is something newer than the proxy has ACKed, or
        // until a keepalive is due. The keepalive is written outside the
        // state lock: a write can block, and nothing else may wait on it.
        let due = Instant::now() + keepalive;
        let next = {
            let Ok(mut st) = shared.state.lock() else {
                return Ok(());
            };
            loop {
                if st.version > acked {
                    let (v, pairs, tenants, admin, exc, promo) = st.snapshot_for(&proxy);
                    let families = crate::tenant::families_spec(&st.families);
                    break Some((v, pairs, tenants, admin, exc, promo, families));
                }
                let left = due.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break None;
                }
                let Ok((guard, _timeout)) = shared
                    .changed
                    .wait_timeout(st, left.min(Duration::from_millis(500)))
                else {
                    return Ok(());
                };
                st = guard;
            }
        };
        let Some((v, pairs, tenants, admin, exc, promo, families)) = next else {
            stream.write_all(KEEPALIVE_FRAME)?;
            continue;
        };
        if last_view.as_ref()
            == Some(&(
                pairs.clone(),
                tenants.clone(),
                admin.clone(),
                exc.clone(),
                promo.clone(),
                families.clone(),
            ))
        {
            elog!("watch {proxy}: suppressed push at version {v} (view unchanged)");
            acked = v;
            continue;
        }
        let mut out = Vec::new();
        encode(
            &snapshot_frame(v, &pairs, &tenants, &admin, &exc, &promo, &families),
            &mut out,
        );
        stream.write_all(&out)?;
        last_view = Some((pairs, tenants, admin, exc, promo, families));
        // Read the ACK (Array ["ACK", <version>]).
        loop {
            match decode(&buf) {
                Ok(Decoded::Complete(frame, used)) => {
                    buf.drain(..used);
                    if let Value::Array(Some(items)) = frame
                        && let [Value::Bulk(Some(tag)), Value::Bulk(Some(raw))] = items.as_slice()
                        && tag.eq_ignore_ascii_case(b"ACK")
                        && let Some(n) = std::str::from_utf8(raw).ok().and_then(|s| s.parse().ok())
                    {
                        acked = n;
                    }
                    break;
                }
                Ok(Decoded::NeedMore) => {
                    let n = stream.read(&mut chunk)?;
                    if n == 0 {
                        return Ok(());
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                Err(_) => return Ok(()),
            }
        }
    }
}

fn serve(mut stream: flint_tls::Stream, shared: Arc<Shared>) -> std::io::Result<()> {
    let mut buf: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut chunk = [0u8; 8 * 1024];
    let mut out: Vec<u8> = Vec::with_capacity(4 * 1024);
    loop {
        let mut consumed = 0;
        out.clear();
        loop {
            match decode(&buf[consumed..]) {
                Ok(Decoded::Complete(frame, used)) => {
                    consumed += used;
                    let Some(args) = frame_to_args(frame) else {
                        encode(&err("protocol: expected array of bulk strings"), &mut out);
                        stream.write_all(&out)?;
                        return Ok(());
                    };
                    // CPWATCH hijacks the connection.
                    if args
                        .first()
                        .is_some_and(|c| c.eq_ignore_ascii_case(b"CPWATCH"))
                    {
                        let proxy = args
                            .get(1)
                            .and_then(|r| std::str::from_utf8(r).ok())
                            .unwrap_or("")
                            .to_string();
                        let last: u64 = args
                            .get(2)
                            .and_then(|r| std::str::from_utf8(r).ok())
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(0);
                        if proxy.is_empty() {
                            encode(&err("CPWATCH <proxy-addr> [last-version]"), &mut out);
                            stream.write_all(&out)?;
                            return Ok(());
                        }
                        buf.drain(..consumed);
                        stream.write_all(&out)?;
                        return watch(stream, &shared, proxy, last, WATCH_KEEPALIVE);
                    }
                    let reply = handle(&shared, &args);
                    encode(&reply, &mut out);
                }
                Ok(Decoded::NeedMore) => break,
                Err(_) => {
                    encode(&err("protocol error"), &mut out);
                    stream.write_all(&out)?;
                    return Ok(());
                }
            }
        }
        if consumed > 0 {
            buf.drain(..consumed);
            if !out.is_empty() {
                stream.write_all(&out)?;
            }
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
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

/// The --internal-* triple in the server role: the config every
/// control-plane listener (single-node client port, HA client port, Raft
/// RPC port) accepts with — peers and proxies must present a CA-signed
/// cert. None = plaintext.
fn internal_server_config() -> Option<Arc<flint_tls::ReloadableServerConfig>> {
    match (
        arg("--internal-ca"),
        arg("--internal-cert"),
        arg("--internal-key"),
    ) {
        (Some(ca), Some(cert), Some(key)) => Some(
            flint_tls::ReloadableServerConfig::watch(&ca, &cert, &key)
                .expect("build internal TLS server config"),
        ),
        (None, None, None) => None,
        _ => panic!("--internal-ca, --internal-cert, --internal-key must be given together"),
    }
}

/// The same triple in the client role — the Raft RPC dialer. Hot-reloading
/// like the listeners: each RPC dial snapshots the current leaf.
fn internal_client_config() -> Option<Arc<flint_tls::ReloadableClientConfig>> {
    match (
        arg("--internal-ca"),
        arg("--internal-cert"),
        arg("--internal-key"),
    ) {
        (Some(ca), Some(cert), Some(key)) => Some(
            flint_tls::ReloadableClientConfig::watch(&ca, &cert, &key)
                .expect("build internal TLS client config"),
        ),
        _ => None,
    }
}

/// The build stamp surfaced in CPINFO (ADR-0014 D1). One definition for
/// every Flint binary; see the flint-build crate for why it is not written
/// out here.
fn build_version() -> String {
    flint_build::version(env!("CARGO_PKG_VERSION"))
}

/// The ONE key that resolves a pair's lease row, used by the renewal read and
/// by both of the fence's writes.
///
/// It exists as a function because it did not, and the three sites drifted:
/// the renewal found "the first row whose members contain the caller" while
/// the fence updated "the row whose member vector EQUALS this pair". With two
/// rows for one pair — which `CPADDPAIR`'s equality dedupe allowed, since
/// `a,b` and `b,a` were two pairs to it and one to every containment check —
/// the fence wrote one row and the renewal read the other. A freshly promoted
/// master was then told it had been superseded by the peer it had just
/// replaced, and fenced itself read-only mid-roll (BUG-0065).
///
/// Returning an INDEX rather than a reference is deliberate: the fence needs a
/// mutable borrow of the same row it just located, and an index survives the
/// borrow ending.
use crate::tenant::lease_row_index;

fn main() -> std::io::Result<()> {
    // Before --raft dispatch: asking a binary what it is must not depend on
    // which mode it would have started in.
    if std::env::args().any(|a| a == "--build-version") {
        olog!("{}", build_version());
        return Ok(());
    }
    // WHAT THIS BINARY CAN READ, ASKED DIRECTLY (BUG-0167).
    //
    // A roller about to put this binary in front of an existing state file
    // needs to know whether it can read it. Before this flag the only way to
    // ask was to compare the build version against a floor -- which works for
    // a release, whose tag is baked in, and not for anything else: a locally
    // built control plane reports the crate version `0.0.1`, which cannot be
    // ordered against `v0.1.0-rc.73` at all, so every developer build and
    // every drill read as "cannot tell" and was refused.
    //
    // Answering for itself removes the guess for every binary that has this
    // flag. It cannot remove it for the ones that do not -- a compatibility
    // floor about OLDER binaries has to be asserted from outside them, since
    // rc.72 will never answer anything -- but it does mean the next format
    // change needs no new constant anywhere.
    if std::env::args().any(|a| a == "--state-formats") {
        // Space-separated, one line, oldest first. `line` is the hand-written
        // format every release before rc.73 wrote; `json` is ADR-0032 step 2.
        olog!("line json");
        return Ok(());
    }
    let port: u16 = arg("--port").and_then(|p| p.parse().ok()).unwrap_or(7500);
    let path = arg("--state").unwrap_or_else(|| "./flint-cp-state".into());
    // ADR-0053: set before either dispatcher can serve a verb.
    PLACED_TENANTS.store(
        std::env::args().any(|a| a == "--placed-tenants"),
        std::sync::atomic::Ordering::Relaxed,
    );

    // HA mode: --raft with --node-id / --raft-port / --peers / --client-addrs
    // runs a Raft-replicated node (openraft); otherwise the durable
    // single-node path below.
    if std::env::args().any(|a| a == "--raft") {
        return run_raft(port, path);
    }

    let mut state = State::load_or_new(path.clone().into());
    // Seed the fleet admin token on first boot (ADR-0006 D4). Once in
    // state it rotates via CPADMINROTATE; the flag is ignored thereafter.
    if state.admin_token.is_none()
        && let Some(t) = arg("--admin-token")
    {
        let prev = state.admin_prev.clone();
        state.apply_mutation(registry::Mutation::SetAdmin {
            token: Some(t),
            prev,
        });
        let _ = state.commit();
    }
    elog!(
        "flint-controlplane: state {path} (version {}, {} proxies, {} pairs, {} tenants)",
        state.version,
        state.proxies.len(),
        state.pairs.len(),
        state.tenants.len()
    );
    let lease_seed = LeaseFast {
        entries: state.leases.clone(),
        ..Default::default()
    };
    let shared = Arc::new(Shared {
        state: Mutex::new(state),
        changed: Condvar::new(),
        journal_path: format!("{path}.journal"),
        usage: Mutex::new(std::collections::HashMap::new()),
        leases: Mutex::new(lease_seed),
    });
    let internal_tls = internal_server_config();
    // See the note on flint-server's --bind: loopback stays the default so
    // every existing single-host fleet is untouched, but a control plane that
    // can only be reached from its own machine cannot serve proxies, a
    // controller or an agent living anywhere else.
    let bind = arg("--bind").unwrap_or_else(|| "127.0.0.1".into());
    let listener = TcpListener::bind((bind.as_str(), port))?;
    elog!(
        "flint-controlplane listening on {bind}:{port} ({})",
        if internal_tls.is_some() {
            "internal mTLS"
        } else {
            "plaintext"
        }
    );
    let mut accepts = flint_log::AcceptFailures::new("flint-controlplane");
    for stream in listener.incoming() {
        let stream = match stream {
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
        let shared = Arc::clone(&shared);
        // Snapshot per accept: a rotated leaf serves the next connection.
        let internal_tls = internal_tls.as_ref().and_then(|r| r.current());
        std::thread::spawn(move || {
            let conn = match flint_tls::accept(stream, &internal_tls) {
                Ok(c) => c,
                Err(e) => {
                    elog!("internal tls accept: {e}");
                    return;
                }
            };
            let _ = serve(conn, shared);
        });
    }
    Ok(())
}

/// --raft entry: build a tokio runtime and run the Raft node + client
/// server. Bridges our blocking main into openraft's async world.
fn run_raft(port: u16, state_path: String) -> std::io::Result<()> {
    let node_id: u64 = arg("--node-id")
        .and_then(|v| v.parse().ok())
        .expect("--raft requires --node-id <n>");
    let raft_port: u16 = arg("--raft-port")
        .and_then(|v| v.parse().ok())
        .expect("--raft requires --raft-port <port>");
    let peers = arg("--peers").expect("--raft requires --peers \"1=addr,2=addr,...\"");
    let clients =
        arg("--client-addrs").expect("--raft requires --client-addrs \"1=addr,2=addr,...\"");
    // The address peers DIAL this node at, and the interface both Raft
    // listeners bind. --bind is the same flag the single-node path honours;
    // on a loopback fleet it defaults to 127.0.0.1 and nothing changes.
    let bind_host = arg("--bind").unwrap_or_else(|| "127.0.0.1".into());
    let raft_addr = format!("{bind_host}:{raft_port}");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    // One --internal-* triple covers all three surfaces of an HA node: the
    // Raft RPC listener + dialer (peer↔peer) and the client port (proxies
    // and admin).
    let tls_server = internal_server_config();
    let tls_client = internal_client_config();
    rt.block_on(async move {
        let ha = ha::start(
            node_id,
            &raft_addr,
            &bind_host,
            raft_port,
            state_path.into(),
            &peers,
            &clients,
            tls_server.clone(),
            tls_client,
        )
        .await?;
        let ha = std::sync::Arc::new(ha);
        // Bring the cluster up (idempotent; lowest node id initializes).
        {
            let ha = std::sync::Arc::clone(&ha);
            tokio::spawn(async move {
                ha.maybe_initialize().await;
            });
        }
        ha::run_client(ha, port, bind_host, tls_server).await
    })
}

/// Wire-level tests for the `CPJOURNALREAD` kind filter (ADR-0018 item 1).
///
/// These call `handle` directly rather than dialing a control plane. That is
/// the point: the behaviour being protected is a SAFETY guard's input, and a
/// check that only runs against live infrastructure is a check nobody runs.
/// `handle` is synchronous and `Shared` is cheap, so there is no excuse for
/// the command surface to be untested.
#[cfg(test)]
mod cpjournalread_filter_tests {
    use super::*;
    use flint_journal::{Event, EventKind};

    struct Tmp(std::path::PathBuf);
    impl Tmp {
        fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static N: AtomicU64 = AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "flint-cpjr-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&p).expect("scratch dir for the journal fixture");
            Self(p)
        }
        fn journal(&self) -> String {
            self.0.join("j.jsonl").to_string_lossy().into_owned()
        }
    }
    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn shared(journal_path: String) -> Shared {
        Shared {
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            journal_path,
            usage: Mutex::new(std::collections::HashMap::new()),
            leases: Mutex::new(LeaseFast::default()),
        }
    }

    fn seed(path: &str) {
        let mut body = String::new();
        let mut push = |at: u64, kind: EventKind| {
            let e = Event {
                at_ms: at,
                actor: "test".into(),
                kind,
                subject: format!("s{at}"),
                epoch: None,
                cause: None,
                detail: None,
            };
            body.push_str(&serde_json::to_string(&e).expect("event serializes"));
            body.push('\n');
        };
        push(1, EventKind::ActionExecuted);
        for i in 0..300u64 {
            push(100 + i, EventKind::Detected);
        }
        push(9_000, EventKind::ActionVerified);
        std::fs::write(path, body).expect("write the journal fixture");
    }

    fn call(sh: &Shared, args: &[&str]) -> Value {
        let a: Vec<Vec<u8>> = args.iter().map(|s| s.as_bytes().to_vec()).collect();
        handle(sh, &a)
    }

    fn body(v: &Value) -> String {
        match v {
            Value::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("expected bulk, got {other:?}"),
        }
    }

    /// The filter reaches back PAST a flood that would otherwise fill the
    /// window — the 2026-08-17 shape, at the command surface.
    #[test]
    fn the_filter_sees_actions_a_flood_would_have_buried() {
        let t = Tmp::new();
        let p = t.journal();
        seed(&p);
        let sh = shared(p);

        let plain = body(&call(&sh, &["CPJOURNALREAD", "50"]));
        assert!(
            !plain.contains("ActionExecuted"),
            "precondition: the flood must bury it unfiltered, else this proves nothing"
        );

        let filtered = body(&call(
            &sh,
            &[
                "CPJOURNALREAD",
                "50",
                "KINDS",
                "ActionExecuted,ActionVerified",
            ],
        ));
        assert!(
            filtered.contains("ActionExecuted"),
            "the buried action surfaces"
        );
        assert!(filtered.contains("ActionVerified"));
        assert!(!filtered.contains("Detected"), "and the flood is excluded");
        assert_eq!(filtered.lines().count(), 2);
    }

    /// THE ONE THAT PROTECTS THE BUDGET. An unknown kind must be an error at
    /// the wire, because an empty bulk reads to tier2 as "no actions taken"
    /// — full budget — and nothing downstream can tell the two apart.
    #[test]
    fn an_unknown_kind_errors_rather_than_returning_no_rows() {
        let t = Tmp::new();
        let p = t.journal();
        seed(&p);
        let sh = shared(p);
        match call(&sh, &["CPJOURNALREAD", "50", "KINDS", "ActionExecutd"]) {
            Value::Error(e) => assert!(e.contains("ActionExecutd"), "must name it: {e}"),
            other => panic!("a typo returned rows instead of refusing: {other:?}"),
        }
        // ...and the same for a malformed narrow request, which must never
        // widen into an unfiltered read.
        assert!(matches!(
            call(&sh, &["CPJOURNALREAD", "50", "KINDS"]),
            Value::Error(_)
        ));
        assert!(matches!(
            call(&sh, &["CPJOURNALREAD", "50", "SINCE", "123"]),
            Value::Error(_)
        ));
    }

    /// Callers that predate the filter keep byte-identical behaviour.
    #[test]
    fn the_unfiltered_form_is_unchanged() {
        let t = Tmp::new();
        let p = t.journal();
        seed(&p);
        let sh = shared(p.clone());
        let got = body(&call(&sh, &["CPJOURNALREAD", "50"]));
        assert_eq!(got, flint_journal::tail(&p, 50).join("\n"));
        // And the documented default when n is absent.
        let dflt = body(&call(&sh, &["CPJOURNALREAD"]));
        assert_eq!(dflt.lines().count(), 50);
    }
}

#[cfg(test)]
mod lease_row_key_tests {
    use super::{canonical_members, lease_row_index};

    fn row(members: &[&str], master: &str, generation: u64) -> (Vec<String>, String, u64) {
        (
            members.iter().map(|s| (*s).to_string()).collect(),
            master.to_string(),
            generation,
        )
    }

    /// Membership, not vector identity — the renewal never knows which order
    /// the pair happened to be registered in.
    #[test]
    fn the_key_is_membership_not_member_order() {
        let rows = vec![row(&["b:2", "a:1"], "b:2", 3)];
        assert_eq!(lease_row_index(&rows, "a:1"), Some(0));
        assert_eq!(lease_row_index(&rows, "b:2"), Some(0));
        assert_eq!(lease_row_index(&rows, "c:3"), None);
    }

    /// BUG-0065. Two rows for ONE pair, which CPADDPAIR's equality dedupe used
    /// to allow: the fence wrote the row matching the member vector and the
    /// renewal read the FIRST row containing the caller. When those differed,
    /// a freshly promoted master was told its own demoted peer had superseded
    /// it. One key means both sides land on the same row by construction --
    /// the duplicate becomes stale rather than contradictory.
    #[test]
    fn a_duplicate_row_cannot_split_the_fence_from_the_renewal() {
        // Row 0 is the stale ordering still naming the OLD master; row 1 is
        // the one an equality-keyed fence would have picked.
        let mut rows = vec![
            row(&["a:1", "b:2"], "b:2", 3),
            row(&["b:2", "a:1"], "b:2", 3),
        ];

        // The fence promotes a:1 and resolves its row through the one key.
        let fenced = lease_row_index(&rows, "a:1").expect("fence finds a row");
        rows[fenced].1 = "a:1".to_string();
        rows[fenced].2 += 1;

        // The renewal from a:1 resolves through the SAME key, so it must see
        // the write that just happened -- not the other row.
        let renewed = lease_row_index(&rows, "a:1").expect("renewal finds a row");
        assert_eq!(renewed, fenced, "fence and renewal split across rows");
        assert_eq!(
            rows[renewed].1, "a:1",
            "the renewing master reads itself as master; anything else is a false SUPERSEDED"
        );
    }

    /// The demoted peer must still be told it lost, or a fence stops fencing.
    /// This is the assertion that would fail if the key were widened into
    /// "always answer OK".
    #[test]
    fn the_demoted_peer_still_reads_as_superseded() {
        let rows = vec![row(&["a:1", "b:2"], "a:1", 4)];
        let i = lease_row_index(&rows, "b:2").expect("row");
        assert_ne!(
            rows[i].1, "b:2",
            "b:2 was demoted and must not read itself as master"
        );
        assert_eq!(rows[i].1, "a:1");
    }

    /// The test above uses one function on both sides, so it cannot fail while
    /// that stays true -- which is exactly the point, and exactly why it proves
    /// nothing on its own. What actually holds BUG-0065 shut is STRUCTURAL:
    /// every site that resolves a lease row goes through `lease_row_index`. An
    /// inline member-vector comparison anywhere is the defect returning, so
    /// assert against the source rather than against behaviour a unit test
    /// cannot reach from here.
    #[test]
    fn no_site_resolves_a_lease_row_by_member_vector_equality() {
        // Only the PRODUCTION half of each file: this test names the forbidden
        // patterns as string literals, so scanning a test module matches the
        // test's own text. Found exactly that way on the first run.
        //
        // ALL FOUR control-plane sources, not just this one. The first version
        // read `include_str!("main.rs")` alone, and BUG-0150 is what that cost:
        // `m == &members` -- this test's OWN forbidden literal -- sat in
        // registry.rs, twice, in the raft state machine, while this test
        // passed. A guard that reads one of two implementations reports on the
        // one that was already correct.
        for (name, whole) in [
            ("main.rs", include_str!("main.rs")),
            ("registry.rs", include_str!("registry.rs")),
            ("ha.rs", include_str!("ha.rs")),
            ("state.rs", include_str!("state.rs")),
        ] {
            let src = whole.split("#[cfg(test)]").next().unwrap_or(whole);
            for pat in [
                "m == &members",
                ".leases.iter_mut().find(",
                ".leases.iter().find(",
                ".leases.iter().any(",
                ".entries.iter_mut().find(",
                ".entries.iter().find(",
            ] {
                assert!(
                    !src.contains(pat),
                    "{name} resolves a lease row by `{pat}` instead of \
                     tenant::lease_row_index(); an asymmetry between the fence's \
                     write key and the renewal's read key IS BUG-0065, and having it \
                     in only one of the two control planes IS BUG-0150"
                );
            }
        }
        // And the one key is actually used by every path that resolves a row:
        // three sites in the single-node dispatcher, both writes in the raft
        // state machine, and the raft renewal read.
        for (name, whole, least) in [
            ("main.rs", include_str!("main.rs"), 3usize),
            ("registry.rs", include_str!("registry.rs"), 2),
            ("ha.rs", include_str!("ha.rs"), 1),
        ] {
            let src = whole.split("#[cfg(test)]").next().unwrap_or(whole);
            let n = src.matches("lease_row_index(").count();
            assert!(
                n >= least,
                "{name} references lease_row_index() {n} times, expected at least \
                 {least} -- a site that stopped using the one key is the defect \
                 returning, and this count is what noticed"
            );
        }
    }

    /// The root fix: sorting at registration makes `a,b` and `b,a` one vector,
    /// so CPADDPAIR's `contains` dedupe rejects the second and no duplicate is
    /// ever created. Without the sort these compare unequal and both are kept.
    ///
    /// IT CALLS `canonical_members` NOW (BUG-0169). It used to sort two
    /// vectors itself and assert that sorting works, which is true of `sort`
    /// and says nothing about the control plane — the shape BUG-0146 is about,
    /// where six unit tests passed against the type while the product did
    /// nothing. The function under test is the one the dispatchers call.
    #[test]
    fn canonicalising_registration_collapses_reordered_pairs() {
        let ab = canonical_members("a:1,b:2").expect("valid membership");
        let ba = canonical_members("b:2,a:1").expect("valid membership");
        assert_eq!(
            ab, ba,
            "canonicalised, CPADDPAIR's contains-dedupe sees one pair"
        );
        // The control: without canonicalisation these ARE two different
        // vectors, which is the whole reason the function exists.
        let raw_ab: Vec<String> = "a:1,b:2".split(',').map(String::from).collect();
        let raw_ba: Vec<String> = "b:2,a:1".split(',').map(String::from).collect();
        assert_ne!(raw_ab, raw_ba, "unsorted, these are two different pairs");
    }

    /// `canonical_members` must reject exactly what the four call sites
    /// rejected before BUG-0169 moved the parse into it — no more.
    ///
    /// Widening the validation here would be a change to what the control
    /// plane answers, smuggled in behind a deduplication. `a,,b` parses to an
    /// empty member today and is accepted; that may well be worth refusing,
    /// and refusing it is not this change.
    #[test]
    fn canonical_members_accepts_and_refuses_what_clean_did() {
        assert!(canonical_members("").is_none(), "empty");
        assert!(canonical_members("a b").is_none(), "space");
        assert!(canonical_members(&"x".repeat(129)).is_none(), "over 128");
        assert_eq!(
            canonical_members("10.0.0.2:7001,10.0.0.1:7001"),
            Some(vec![
                "10.0.0.1:7001".to_string(),
                "10.0.0.2:7001".to_string()
            ])
        );
        // Unchanged behaviour, asserted so a later widening is a DECISION
        // rather than a side effect: an empty member survives, as it did.
        assert_eq!(
            canonical_members("a,,b"),
            Some(vec!["".to_string(), "a".to_string(), "b".to_string()]),
            "this is what the four sites did; changing it is its own bug"
        );
    }

    /// BUG-0169's structural half, in the style of the lease-row guard above:
    /// the invariant has ONE home and the dispatchers must not grow another.
    ///
    /// Before this, `main.rs` and `ha.rs` each wrote out `split(',')` then
    /// `.sort()` at `CPADDPAIR` and `CPSETPAIR` — four copies of BUG-0065's
    /// rule under four separate paragraphs re-deriving it. They agreed
    /// whenever anyone looked, and nothing made them: **BUG-0150 was `ha.rs`'s
    /// CPADDPAIR missing the sort that `main.rs` had**, found by a drill
    /// rather than by any of this.
    ///
    /// Both directions, because either alone certifies the wrong thing. The
    /// COUNT catches an arm that stopped canonicalising (BUG-0150's shape).
    /// The ABSENCE catches an arm that started doing it by hand again, which
    /// is how the copies appeared in the first place and which a count would
    /// read as healthy.
    #[test]
    fn membership_is_canonicalised_in_one_place_only() {
        for (name, whole, least) in [
            ("main.rs", include_str!("main.rs"), 2usize),
            ("ha.rs", include_str!("ha.rs"), 2),
        ] {
            // Production half only: this test names its own patterns, so
            // scanning the test module matches the test's own text.
            let src = whole.split("#[cfg(test)]").next().unwrap_or(whole);
            // COMMENTS STRIPPED BEFORE COUNTING, and both halves of that
            // sentence were learned by mutation.
            //
            // Counting the raw source passed a mutant that removed ha.rs's
            // CPADDPAIR call: a comment I had written two edits earlier, on
            // the line the call used to occupy, naming the function to explain
            // why the sort was gone, held the count at the threshold. The
            // guard read the explanation of the thing instead of the thing —
            // the trap `assert_cp_verbs_agree_across_paths` names in gates.sh.
            //
            // Requiring a `(` instead then failed on the CLEAN tree: the call
            // is `and_then(canonical_members)`, a function reference with no
            // paren of its own. A pattern narrow enough to exclude prose was
            // narrow enough to exclude the real call.
            let code: String = src
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            let n = code.matches("canonical_members").count();
            assert!(
                n >= least,
                "{name} calls canonical_members() {n} times, expected at least \
                 {least} (CPADDPAIR and CPSETPAIR) -- an arm that stopped \
                 canonicalising IS BUG-0150"
            );
            assert!(
                !code.contains(".sort()"),
                "{name} sorts in the dispatcher. Pair membership is \
                 canonicalised by state::canonical_members and nowhere else; a \
                 second copy here is what BUG-0169 removed, and the copies \
                 agreed right up until BUG-0150"
            );
        }
        // The control for the ABSENCE arm: it must be able to see a sort. A
        // pattern that matched nothing would certify both files by reading
        // neither, which is the failure the NOARMS arm of the verb-parity
        // check exists for.
        assert!(
            "let mut v: Vec<u8> = vec![]; v.sort();".contains(".sort()"),
            "the forbidden pattern cannot match a sort, so its absence proves nothing"
        );
    }

    /// BUG-0173. `err()` prepends `ERR `, so it is for the `ERR` class of
    /// replies and nothing else. A message that already starts with its own
    /// all-caps code — `NOPAIR`, `WRONGPASS`, `SUPERSEDED`, `LEADER` — comes
    /// out as `-ERR NOPAIR …`, which demotes the code to message text and
    /// disagrees with `ha.rs`, where the same refusals are written bare.
    /// That is exactly what happened: both single-node NOPAIR sites said
    /// `err("NOPAIR …")` while Raft said `Value::Error("NOPAIR …")`, so the
    /// same condition had two wire spellings depending on topology.
    ///
    /// SCOPE IS CHECKED, NOT ASSUMED. Scanning `main.rs` alone is complete
    /// only while `err()` exists nowhere else — BUG-0150's guard read
    /// `include_str!("main.rs")` while the literal it forbade sat in another
    /// file. So this asserts that too.
    #[test]
    fn err_is_not_given_a_message_that_carries_its_own_code() {
        let ha = include_str!("ha.rs");
        let ha_code = ha.split("#[cfg(test)]").next().unwrap_or(ha);
        assert!(
            !ha_code.contains("err(\""),
            "ha.rs has grown an err() call -- this guard scans main.rs only, \
             and that is complete only while the helper lives in one file"
        );

        let whole = include_str!("main.rs");
        let src = whole.split("#[cfg(test)]").next().unwrap_or(whole);
        // Comments stripped: a comment quoting `err("NOPAIR …")` to explain
        // this rule is prose, and a guard that reads its own explanation is
        // the trap the membership guard above documents at length.
        let code: String = src
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");

        let offenders = coded_err_calls(&code);
        assert!(
            offenders.is_empty(),
            "err() prepends `ERR `, so these hand a coded error a second \
             prefix and disagree with ha.rs: {offenders:?}. Return \
             Value::Error(\"CODE …\".into()) directly instead."
        );

        // THE CONTROL. Without it this passes for a detector that finds
        // nothing -- which is the failure class BUG-0146 is a record of.
        let planted = "return err(\"NOPAIR address is not a member of any pair\");";
        assert_eq!(
            coded_err_calls(planted),
            vec!["NOPAIR".to_string()],
            "the detector no longer sees the defect it was written for"
        );
        // And it must NOT fire on an ordinary lowercase message.
        assert!(
            coded_err_calls("return err(\"state lock\");").is_empty(),
            "the detector fires on ordinary messages -- widened past its rule"
        );
    }

    /// The first word of every `err("…")` message whose code is one `ha.rs`
    /// emits BARE. The code set is derived from the other dispatcher rather
    /// than guessed from syntax: a first attempt flagged any all-caps first
    /// word and fired on forty usage messages — `err("CPADDPROXY <addr>")`
    /// is correct, because `ha.rs` says `ERR CPADDPROXY <addr>` too. The
    /// defect is only ever a DISAGREEMENT, so only the other path can say
    /// which codes are bare.
    fn coded_err_calls(code: &str) -> Vec<String> {
        coded_err_calls_against(code, &bare_codes_in_ha())
    }

    /// Codes `ha.rs` writes without an `ERR ` prefix — the authority for
    /// which words are protocol codes rather than echoed verb names.
    fn bare_codes_in_ha() -> Vec<String> {
        let ha = include_str!("ha.rs");
        let src = ha.split("#[cfg(test)]").next().unwrap_or(ha);
        let code: String = src
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut out: Vec<String> = Vec::new();
        for (i, _) in code.match_indices("Value::Error(") {
            let rest = &code[i + "Value::Error(".len()..];
            let rest = rest.trim_start();
            let rest = rest.strip_prefix("format!(").unwrap_or(rest).trim_start();
            let Some(open) = rest.find('"') else { continue };
            if rest[..open].trim() != "" {
                continue;
            }
            let Some(close) = rest[open + 1..].find('"') else {
                continue;
            };
            let first = rest[open + 1..open + 1 + close]
                .split_whitespace()
                .next()
                .unwrap_or("");
            if first != "ERR"
                && first.len() >= 2
                && first
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
                && !out.contains(&first.to_string())
            {
                out.push(first.to_string());
            }
        }
        out
    }

    fn coded_err_calls_against(code: &str, codes: &[String]) -> Vec<String> {
        let mut out = Vec::new();
        for (i, _) in code.match_indices("err(") {
            // `err(` also matches the tail of other identifiers.
            let before = code[..i].chars().next_back().unwrap_or(' ');
            if before.is_alphanumeric() || before == '_' {
                continue;
            }
            let rest = &code[i + 4..];
            let rest = rest.strip_prefix('&').unwrap_or(rest);
            let rest = rest.strip_prefix("format!(").unwrap_or(rest);
            let Some(open) = rest.find('"') else { continue };
            if rest[..open].trim() != "" {
                continue;
            }
            let Some(close) = rest[open + 1..].find('"') else {
                continue;
            };
            let msg = &rest[open + 1..open + 1 + close];
            let first = msg.split_whitespace().next().unwrap_or("");
            if codes.iter().any(|c| c == first) {
                out.push(first.to_string());
            }
        }
        out
    }
}

/// ADR-0032 step 3 changed what two single-node verbs do, and both changes are
/// in what DISPATCH decides around a mutation rather than in the mutation, so
/// they are held here at the command surface and not in `apply_mutation`'s
/// unit tests.
#[cfg(test)]
mod dispatcher_side_effect_tests {
    /// BUG-0171. THE MUTATION IS SHARED; THE SIDE EFFECTS BESIDE IT ARE NOT.
    ///
    /// ADR-0032 made both dispatchers apply the same `Mutation`, and
    /// `assert_cp_verbs_agree_across_paths` guards that both serve the same
    /// verbs. Neither reaches what an arm does to state that is NOT registry
    /// state -- and the `usage` map is exactly that: per-node, in memory,
    /// keyed by tenant name, and untouched by any mutation.
    ///
    /// `CPDELTENANT` cleared it on the single-node path and not on the Raft
    /// one, so on a Raft control plane the map only ever grew and a tenant
    /// re-created under a deleted name read the old byte count until the next
    /// `CPTENANTUSAGE` report. Single-node correct, Raft wrong -- BUG-0152's
    /// direction, which BUG-0146 says cannot be learned from BUG-0148 and
    /// BUG-0150.
    ///
    /// THE INVARIANT, NOT THE INSTANCE. Asserting "ha.rs calls usage.remove"
    /// would pin the one call this bug fixed and say nothing about the next
    /// map, so this asserts the two dispatchers perform the same SET of
    /// operations on it.
    #[test]
    fn both_dispatchers_mutate_the_usage_map_the_same_way() {
        // Comments name calls too: a `usage.remove(` in prose would make the
        // sets agree on the strength of an explanation, which is how
        // BUG-0169's count guard first passed a mutant.
        fn ops(src: &str) -> Vec<&'static str> {
            let c: String = src
                .split("#[cfg(test)]")
                .next()
                .unwrap_or(src)
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            ["usage.insert(", "usage.remove(", "usage.clear("]
                .iter()
                .filter(|op| c.contains(*op))
                .copied()
                .collect()
        }
        let m = ops(include_str!("main.rs"));
        let h = ops(include_str!("ha.rs"));
        // The control first: a pattern matching nothing would certify both
        // files by reading neither, and both dispatchers DO write this map.
        assert!(
            !m.is_empty() && !h.is_empty(),
            "no usage-map operations found in either dispatcher (main={m:?} ha={h:?}) \
             -- the patterns moved, and this check examined nothing"
        );
        assert_eq!(
            m, h,
            "the dispatchers do different things to the usage map: main={m:?} ha={h:?}. \
             That map is not registry state, so no Mutation reconciles them -- \
             an operation in one arm and not the other is BUG-0171"
        );
    }
}

#[cfg(test)]
mod step3_dispatch_tests {
    use super::*;

    fn pair() -> Vec<String> {
        vec!["a:1".to_string(), "b:1".to_string()]
    }

    fn shared_with_one_pair() -> Shared {
        let st = State {
            pairs: vec![pair()],
            ..Default::default()
        };
        Shared {
            state: Mutex::new(st),
            changed: Condvar::new(),
            journal_path: String::new(),
            usage: Mutex::new(std::collections::HashMap::new()),
            leases: Mutex::new(LeaseFast::default()),
        }
    }

    fn call(sh: &Shared, args: &[&str]) -> Value {
        let a: Vec<Vec<u8>> = args.iter().map(|s| s.as_bytes().to_vec()).collect();
        handle(sh, &a)
    }

    /// THE LOST ADOPTION RACE, set up directly rather than raced: the winner's
    /// row is durable and its mirror push has not landed, which is the window a
    /// second first touch for the same pair falls into. The loser used to push
    /// a second durable row; `LeaseAdopt` will not, so dispatch must not commit
    /// or mirror one either.
    #[test]
    fn a_lost_adoption_answers_from_the_winning_row() {
        let sh = shared_with_one_pair();
        let before = {
            let mut st = sh.state.lock().expect("state lock");
            st.leases.push((pair(), "a:1".to_string(), 0));
            st.version
        };

        assert_eq!(
            call(&sh, &["CPLEASE", "b:1"]),
            Value::Error("SUPERSEDED a:1".into()),
            "the loser is told who won"
        );
        {
            let st = sh.state.lock().expect("state lock");
            assert_eq!(st.leases.len(), 1, "no second durable row for one pair");
            assert_eq!(st.version, before, "nothing written, so nothing committed");
        }
        assert!(
            sh.leases.lock().expect("lease lock").entries.is_empty(),
            "nothing mirrored that the record does not hold"
        );

        // The winner asking inside the same window is answered from that row.
        assert_eq!(call(&sh, &["CPLEASE", "a:1"]), Value::Simple("OK".into()));
    }

    /// ADR-0032 STEP 4: THE MIRROR IS A COPY OF THE RECORD, after every verb
    /// that touches a lease row. Asserted as equality with `st.leases` rather
    /// than as a spelling of what each arm used to patch by hand -- BUG-0151
    /// was precisely a patch that agreed with the record until it did not.
    #[test]
    fn every_lease_verb_leaves_the_mirror_equal_to_the_record() {
        let sh = shared_with_one_pair();
        let same = |what: &str| {
            let st = sh.state.lock().expect("state lock");
            let lf = sh.leases.lock().expect("lease lock");
            assert_eq!(
                lf.entries, st.leases,
                "mirror diverged from the record after {what}"
            );
        };

        // Adoption writes the first row.
        assert_eq!(call(&sh, &["CPLEASE", "a:1"]), Value::Simple("OK".into()));
        same("adoption");

        // A fence bumps the generation and moves the master.
        assert!(matches!(call(&sh, &["CPFENCE", "b:1"]), Value::Simple(_)));
        same("a fence");

        // A repoint replaces the membership the row is keyed by: the BUG-0151
        // shape, where the durable row moved and the cache did not.
        assert!(matches!(
            call(&sh, &["CPSETPAIR", "0", "a:1,c:1"]),
            Value::Simple(_)
        ));
        same("a repoint");
        {
            let st = sh.state.lock().expect("state lock");
            assert_eq!(
                st.leases[0].0,
                vec!["a:1".to_string(), "c:1".to_string()],
                "the repoint is what this asserts the mirror followed"
            );
        }
    }

    /// ONE BUMP PER FENCE, which is what Raft has always done. Single-node
    /// bumped twice: `commit()`, then an explicit increment to publish a hint
    /// that was set after the commit. `Fence` sets the hint before it, so the
    /// one bump publishes both the record and the hint.
    #[test]
    fn a_fence_bumps_the_version_once_and_carries_its_hint() {
        let sh = shared_with_one_pair();
        let before = sh.state.lock().expect("state lock").version;

        assert_eq!(
            call(&sh, &["CPFENCE", "b:1"]),
            Value::Simple("OK fenced b:1 gen 1".into())
        );
        let want = vec![(pair(), "b:1".to_string(), 1)];
        {
            let st = sh.state.lock().expect("state lock");
            assert_eq!(st.version, before + 1, "one bump, from commit()");
            assert_eq!(st.promoted, Some(("b:1".to_string(), 1)));
            assert_eq!(st.leases, want);
        }
        assert_eq!(
            sh.leases.lock().expect("lease lock").entries,
            want,
            "the mirror carries the generation the record holds"
        );
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn tenant(name: &str, ns: &str, pair: Option<usize>) -> crate::tenant::Tenant {
        crate::tenant::Tenant {
            name: name.into(),
            ns: ns.into(),
            pair,
            ..Default::default()
        }
    }

    /// ADR-0053: creating a placed tenant needs `--placed-tenants`, its pair
    /// must exist, and its namespace is its alone.
    #[test]
    fn a_placed_tenant_needs_the_flag_a_real_pair_and_its_own_namespace() {
        PLACED_TENANTS.store(false, Ordering::Relaxed);
        assert!(
            placement_arg(true, Some("1".into())).is_err_and(|e| e.contains("--placed-tenants"))
        );
        assert_eq!(
            placement_arg(false, Some("1".into())),
            Ok(None),
            "CPADDTENANT places nothing"
        );
        PLACED_TENANTS.store(true, Ordering::Relaxed);
        assert_eq!(placement_arg(true, Some("1".into())), Ok(Some(1)));
        assert!(placement_arg(true, Some("x".into())).is_err());
        assert!(placement_arg(true, None).is_err());
        PLACED_TENANTS.store(false, Ordering::Relaxed);

        let spread = tenant("a", "shared", None);
        let placed = tenant("b", "jobs", Some(0));
        let all = [spread, placed];
        assert!(
            placement_allowed(Some(2), "new", 2, all.iter())
                .is_err_and(|e| e.contains("no pair 2"))
        );
        assert!(
            placement_allowed(Some(1), "shared", 2, all.iter()).is_err(),
            "into a spread namespace"
        );
        assert!(
            placement_allowed(None, "jobs", 2, all.iter()).is_err(),
            "spread into a placed one"
        );
        assert!(
            placement_allowed(Some(1), "jobs", 2, all.iter()).is_err(),
            "two placed tenants"
        );
        assert_eq!(placement_allowed(Some(1), "new", 2, all.iter()), Ok(()));
        assert_eq!(
            placement_allowed(None, "shared", 2, all.iter()),
            Ok(()),
            "as before"
        );
    }
}

#[cfg(test)]
mod watch_keepalive_tests {
    use super::*;
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};

    fn shared() -> Arc<Shared> {
        Arc::new(Shared {
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            journal_path: String::new(),
            usage: Mutex::new(std::collections::HashMap::new()),
            leases: Mutex::new(LeaseFast::default()),
        })
    }

    /// BUG-0202. A watch with nothing to push writes keepalives, each a frame
    /// an older proxy drops, and once its proxy has gone it returns, freeing
    /// its thread and socket. Unfixed, it wrote nothing, and a watch whose
    /// proxy had gone waited for a version bump that an idle fleet may not
    /// see for days.
    #[test]
    fn an_idle_watch_keeps_alive_and_ends_when_its_proxy_goes() {
        let sh = shared();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let sh2 = Arc::clone(&sh);
        std::thread::spawn(move || {
            let (tcp, _) = listener.accept().expect("accept");
            let stream = flint_tls::accept(tcp, &None).expect("plaintext stream");
            // Everything is ACKed, so there is nothing to push: only keepalives.
            let acked = sh2.state.lock().expect("state").version;
            let ended = watch(
                stream,
                &sh2,
                "p:1".into(),
                acked,
                Duration::from_millis(100),
            );
            let _ = done_tx.send(ended.is_err());
        });
        let mut proxy = TcpStream::connect(addr).expect("connect");
        proxy
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        let mut got = Vec::new();
        let mut chunk = [0u8; 64];
        while got.len() < 2 * KEEPALIVE_FRAME.len() {
            let n = proxy
                .read(&mut chunk)
                .expect("a keepalive within the read timeout");
            assert!(n > 0, "the watch closed instead of keeping alive");
            got.extend_from_slice(&chunk[..n]);
        }
        assert_eq!(got, [KEEPALIVE_FRAME, KEEPALIVE_FRAME].concat());
        assert!(
            matches!(
                decode(KEEPALIVE_FRAME),
                Ok(Decoded::Complete(Value::Simple(ref s), _)) if s == "KEEPALIVE"
            ),
            "a simple string, which a proxy's watch drops: it acts only on SNAPSHOT arrays"
        );
        drop(proxy);
        let t0 = std::time::Instant::now();
        let failed = done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the watch returned after its proxy went");
        assert!(
            failed,
            "it returned because a keepalive could not be written"
        );
        assert!(t0.elapsed() < Duration::from_secs(5));
    }
}
