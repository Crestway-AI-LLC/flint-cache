// SPDX-License-Identifier: Elastic-2.0
//! Control-plane state: the durable intent nothing else can re-derive
//! (design.md §2.2) — tenant registry (token, namespace, proxy subset),
//! proxy fleet, group topology — plus a monotonic version stamped on every
//! mutation, which is what the snapshot-push protocol keys on.
//!
//! v1 durability: whole-state serialize -> temp file -> fsync -> rename on
//! every mutation. The state is tiny and low-churn by design, so atomic
//! full-file replacement is simpler and no less correct than a log. The
//! openraft ×3 deployment is the HA follow-on; the serialized form is the
//! future Raft snapshot format.
//!
//! Serialized format (line-based, space-delimited — namespaces and addrs
//! are validated space-free):
//!   version `<n>`
//!   proxy `<addr>`
//!   pair `<addr,addr[,addr]>`
//!   tenant `<name>` `<token>` `<ns>` `<proxyaddr,proxyaddr|->`

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;

pub use crate::tenant::Tenant;

/// The control plane's state. ONE TYPE (ADR-0032 step 1).
///
/// This was a second struct carrying the same eleven fields as
/// `registry::RegistryState`, with its own durable format, its own copy of the
/// snapshot renderer and its own `shuffle_shard` — the duplication that ADR
/// exists to remove. `State` is now the name the single-node path calls it by,
/// and nothing more: an alias, so `use state::State` still reads naturally at
/// the call sites that are about the single-node plane, while the type a
/// mutation means something to is the same on both paths.
///
/// What still lives in THIS file is the hand-written line format — the reader,
/// the writer and `commit` — because that is a property of the single-node
/// deployment rather than of the state. ADR-0032 step 2 replaces it with serde
/// and this file shrinks to nothing.
pub use crate::registry::RegistryState as State;

/// How long after its last report a controller is still believed present.
/// Three heartbeats: one missed report is a scheduling hiccup, three is a
/// process that is gone.
pub const CONTROLLER_STALE_MS: u64 = 90_000;

/// The controller registry, as a map from `<host:pid>` to `(build, last_seen_ms)`.
///
/// Node-local in BOTH control planes and never Rafted: a heartbeat is
/// observability, not registry state, and committing one would wake every
/// watching proxy because a controller said hello.
pub type Controllers = BTreeMap<String, (String, u64)>;

/// Record an announcement and forget the long-dead.
///
/// Shared by the single-node and HA control planes deliberately. These two
/// paths had already drifted once — ADR-0014 D1 landed the build stamp, the
/// registry_version rename and this registry on the single-node CP only, so
/// `flintctl upgrade` aborted at the control plane on any Raft fleet and
/// `status` showed it no controllers. Two copies of a rendering rule is how
/// that happens; one function with two callers is the fix that stays fixed.
pub fn record_controller(map: &mut Controllers, id: &str, build: &str, now: u64) {
    map.insert(id.to_string(), (build.to_string(), now));
    // Forget controllers that stopped reporting LONG ago (10x the stale
    // window), so a box replaced months back does not accumulate. Well past
    // STALE, which stays visible on purpose.
    let cutoff = now.saturating_sub(CONTROLLER_STALE_MS * 10);
    map.retain(|_, (_, at)| *at >= cutoff);
}

/// Planned-handover holds (BUG-0207): a pair's key -> the unix ms its hold ends.
///
/// `flintctl`'s controlled failover demotes the old master, drains, commits
/// CPFENCE and only then promotes, so for the length of the drain the pair has
/// no master. The controller promotes after `confirm` empty ticks -- 300 ms on
/// the playground -- and on every roll from rc.76 to rc.79 it did exactly
/// that: it promoted the just-demoted old master, and the roll then promoted
/// the new one at the SAME role epoch. A hold is how the handover tells the
/// controller "this gap is planned": the controller asks before promoting and
/// stands down while one is live.
///
/// Node-local in BOTH control planes and never Rafted, like [`Controllers`]:
/// it is a seconds-long advisory from a running process, and losing it (a CP
/// restart, a leader change) only puts the controller back to what it did
/// before this existed. In Raft mode it lives on the LEADER, the seat both
/// `flintctl` and the controller reach by following `-LEADER`.
pub type Handovers = BTreeMap<String, u64>;

/// The longest hold a handover may ask for. `flintctl` asks for seconds and
/// refreshes while it drains; this bound is what stops a caller that dies
/// holding one from keeping a pair unsupervised for longer than this.
pub const HANDOVER_MAX_MS: u64 = 60_000;

/// What `CPHANDOVER` did.
#[derive(Debug, PartialEq, Eq)]
pub enum HandoverReply {
    /// The query form: milliseconds left on the pair's hold, 0 for none.
    Remaining(u64),
    /// A hold was set (or refreshed) for this many milliseconds.
    Set(u64),
    /// The hold was cleared.
    Cleared,
}

/// `CPHANDOVER <addr> [ttl_ms]`, shared by the single-node and HA control
/// planes for the reason `record_controller` is: two copies drift.
///
/// `addr` names the pair by any member, and MEMBERSHIP IS THE GUARD, as for
/// CPFENCE: an address no registered pair holds is refused. With no `ttl` it
/// is a query. A `ttl` of 0 clears; anything else sets, capped at
/// [`HANDOVER_MAX_MS`]. Expired holds are dropped on every call.
pub fn handover(
    map: &mut Handovers,
    pairs: &[Vec<String>],
    addr: &str,
    ttl: Option<&str>,
    now: u64,
) -> Result<HandoverReply, String> {
    map.retain(|_, until| *until > now);
    let Some(pair) = pairs.iter().find(|p| p.iter().any(|m| m == addr)) else {
        return Err("NOPAIR address is not a member of any registered pair".into());
    };
    let mut members = pair.clone();
    members.sort();
    let key = members.join(",");
    let Some(ttl) = ttl else {
        let left = map.get(&key).map_or(0, |until| until.saturating_sub(now));
        return Ok(HandoverReply::Remaining(left));
    };
    let Ok(ms) = ttl.parse::<u64>() else {
        return Err("ERR CPHANDOVER <addr> [ttl_ms]: ttl_ms is not a whole number".into());
    };
    if ms == 0 {
        map.remove(&key);
        return Ok(HandoverReply::Cleared);
    }
    let ms = ms.min(HANDOVER_MAX_MS);
    map.insert(key, now + ms);
    Ok(HandoverReply::Set(ms))
}

/// Render one `controller:` line per registered controller.
///
/// Renders STALE rather than dropping the row. A controller that stopped
/// reporting is the single most interesting thing this surface can say, and
/// hiding it would restore the silence that let an orphaned controller
/// survive two upgrade cycles.
pub fn render_controllers(map: &Controllers) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut out = String::new();
    for (id, (build, at)) in map {
        let age = now.saturating_sub(*at);
        let state = if age > CONTROLLER_STALE_MS {
            "STALE"
        } else {
            "live"
        };
        out.push_str(&format!(
            "controller:{id} build={build} {state} last_seen_ms_ago={age}\r\n"
        ));
    }
    out
}

// `fnv1a` went with it. It was this file's private seed for the placement
// hash and had exactly one caller — the `shuffle_shard` copy above. Clippy's
// `-D dead-code` named it within the minute, which is the second time today
// that lint has found the tail of a move I thought was complete.

/// Deterministic subset placement. ONE implementation, in `registry.rs`
/// (ADR-0032).
///
/// There were two, byte-identical but for a comment, and they were reached by
/// different callers: `main.rs` used this file's copy and `ha.rs` used the
/// registry's, so the single-node and Raft planes placed tenants through two
/// functions that merely happened to agree. Nothing would have reported them
/// drifting — the ADR's own subject, and the reason this is re-exported rather
/// than kept.
pub use crate::registry::shuffle_shard;

/// Parse "a-b" into a slot range; "-" (or anything malformed) is None.
/// Validate the space-free tokens the line format depends on.
///
/// Both dispatchers used to carry a byte-identical private copy of this
/// (`main.rs` and `ha.rs`). It is here because [`canonical_members`] needs it
/// and both call that.
pub fn clean(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b','))
}

/// BUG-0065's invariant, in ONE place: pair membership is canonical.
///
/// The dedupe that decides whether a registration is new is vector EQUALITY,
/// and every lease lookup is membership CONTAINMENT. Unsorted, `CPADDPAIR a,b`
/// and `CPADDPAIR b,a` are TWO pairs to the dedupe and ONE pair to every
/// containment check — which is how a lease row written under one key is read
/// through another.
///
/// IT BELONGS IN THE HANDLER LAYER, NOT IN `apply()`, and that is load-bearing
/// rather than incidental: canonicalising inside the state machine would
/// change how already-committed log entries replay. So the invariant is owned
/// by whoever BUILDS the mutation — and there are four such places, two
/// dispatchers times `CPADDPAIR` and `CPSETPAIR`. Before BUG-0169 all four
/// wrote out `split(',')` then `.sort()` under four separate paragraphs
/// re-deriving the paragraph above.
///
/// THE HISTORY IS WHY THIS IS ONE FUNCTION. Two of those four sites have
/// already been the site of a miss: BUG-0150 was `ha.rs`'s `CPADDPAIR`
/// lacking the sort that `main.rs`'s had, and BUG-0151 was the `CPSETPAIR`
/// path. The copies agreed when anyone looked, and nothing made them.
///
/// Rejects exactly what the four sites rejected — no more, so that this is a
/// deduplication and not a change to what the control plane answers.
pub fn canonical_members(raw: &str) -> Option<Vec<String>> {
    if !clean(raw) {
        return None;
    }
    let mut members: Vec<String> = raw.split(',').map(String::from).collect();
    members.sort();
    Some(members)
}

pub fn parse_range(raw: &str) -> Option<(u16, u16)> {
    let (a, b) = raw.split_once('-')?;
    Some((a.trim().parse().ok()?, b.trim().parse().ok()?))
}

/// Render the tenant->subset mapping as DNS zone A records: each tenant
/// name resolves to ONLY its shuffle-shard subset's hosts. This is the
/// publication format (design.md §2.1) — pushing it to a DNS provider is an
/// integration on top. Proxies share one standard port in production, so A
/// records suffice; per-member ports would be SRV, deliberately out of v1.
/// The tenant -> proxy-subset mapping, one tenant per line:
/// `<tenant> <p1,p2,...>`. A tenant with an empty subset renders `-`, which
/// is a real state (`CPSETSUBSET <name> -`) and must not read as an absent
/// line.
///
/// **The read-back for `CPSETSUBSET`, which had none.** Subsets could be
/// written, shuffled on tenant creation, and published per-proxy inside
/// `CPSNAPSHOT` — but never listed. So "which proxies is this fleet actually
/// using" was answerable only by an audit, and a registered proxy in nobody's
/// subset was invisible capacity (roadmap M4, proxy scale-out).
///
/// **NO SECRETS, deliberately, and that is what makes this the right conduit
/// rather than `CPSNAPSHOT`.** A snapshot's tenant field carries raw TOKENS,
/// filtered to the subset precisely so a proxy never holds tokens it does not
/// serve; an agent polling it once per proxy would aggregate every token in
/// the fleet to answer a question about names. This renders names and
/// addresses only — strictly less than `CPTENANTS` on the same operator
/// surface already returns.
pub fn subsets_spec<'a>(tenants: impl Iterator<Item = (&'a str, &'a Vec<String>)>) -> String {
    let mut out = String::new();
    for (name, subset) in tenants {
        let members = if subset.is_empty() {
            "-".to_string()
        } else {
            subset.join(",")
        };
        out.push_str(&format!("{name} {members}\r\n"));
    }
    out
}

pub fn dns_zone<'a>(
    suffix: &str,
    tenants: impl Iterator<Item = (&'a str, &'a Vec<String>)>,
) -> String {
    let mut out = String::new();
    for (name, subset) in tenants {
        for member in subset {
            let host = member.split(':').next().unwrap_or(member);
            out.push_str(&format!("{name}.{suffix}. 30 IN A {host}\n"));
        }
    }
    out
}

/// ADR-0006 D1: the control plane holds tenant token DIGESTS, never plaintext.
///
/// A token that is not already 64 hex characters is from before that boundary
/// existed, and is hashed ON LOAD — one way, once. Applied by BOTH readers
/// since ADR-0032 step 2 moved the writer: the guarantee is "what `load_or_new`
/// returns never carries a plaintext tenant token", and which format the file
/// happened to be written in is not something that guarantee should depend on.
/// It was a closure inside the line parser, so the JSON path silently did not
/// have it, and the round-trip test caught that the hour the writer moved.
///
/// NOT the admin token, which is plaintext by design: the agent retrieves it
/// and the proxies are given only its digest.
fn digestify(t: String) -> String {
    if t.len() == 64 && t.bytes().all(|b| b.is_ascii_hexdigit()) {
        t
    } else {
        flint_tls::sha256_hex(t.as_bytes())
    }
}

/// Stop, naming the file, rather than run on an empty registry in its place.
fn refuse_to_start(path: &std::path::Path, why: &str) -> ! {
    panic!(
        "flint-controlplane: the registry {} {why}\n  \
         Refusing to start rather than run with an EMPTY registry, which every proxy \
         would be pushed and the next change would write over this file. Restore it \
         from a backup, or start against a different --state path.",
        path.display()
    )
}

/// Say a save was refused, at most once a minute: the caller is answered every
/// time, and a full disk is no place for a line per attempt.
fn log_refused_save(e: &std::io::Error) {
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let Ok(mut last) = LAST.lock() else { return };
    if last.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(60)) {
        *last = Some(std::time::Instant::now());
        elog!(
            "flint-controlplane: the registry could not be saved: {e} -- the change was \
             refused, and so is every change until a save succeeds"
        );
    }
}

impl State {
    pub fn load_or_new(path: PathBuf) -> Self {
        let mut s = State {
            path: Some(path.clone()),
            ..Default::default()
        };
        // NO FILE IS A NEW CONTROL PLANE. ANY OTHER FAILURE STOPS IT
        // (BUG-0304). Every read error used to be taken for a missing file, so
        // a file it could not open, or one damaged byte that is not UTF-8,
        // started an EMPTY registry: every proxy was pushed no pairs and no
        // tenants, and the next change wrote that over the real file.
        let raw = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return s,
            Err(e) => refuse_to_start(&path, &format!("cannot be read: {e}")),
        };
        let raw = match String::from_utf8(raw) {
            Ok(t) => t,
            Err(e) => refuse_to_start(&path, &format!("is damaged: {e}")),
        };
        // ADR-0032 STEP 2, THE READING HALF, SHIPPED A RELEASE AHEAD OF THE
        // WRITING HALF -- WHICH IS THE WHOLE POINT OF IT BEING HERE ALONE.
        //
        // The single-node path persists the hand-written line format below;
        // the Raft path persists `RegistryState` as serde JSON. ADR-0032
        // collapses those onto one, and the write side is the irreversible
        // move. What makes it safe to attempt is that every binary already in
        // the field can read what the new writer will produce, and the only
        // way to get there is to ship the reader on its own, first, with the
        // writer untouched.
        //
        // THE DIRECTION THAT NEEDS THE LEAD TIME IS THE BACKWARD ONE. A new
        // binary reading an old file has always worked and needs no ceremony.
        // The case that bites is an OLD binary handed a file a NEWER one
        // wrote: a rollback, a half-finished roll, or a drill fixture kept
        // across a version bump. Ship reader and writer in one release and
        // that is a one-way door.
        //
        // DETECTION IS THE LEADING BRACE, and it cannot collide. The line
        // format's first line is always `version <n>`, and every keyword it
        // accepts is lowercase ASCII, so nothing it has ever written begins
        // with `{`.
        if raw.trim_start().starts_with('{') {
            match serde_json::from_str::<crate::registry::RegistryState>(&raw) {
                Ok(mut reg) => {
                    // ONE TYPE, so there is nothing to convert (ADR-0032 step
                    // 1): the file parses straight into the state. Only the two
                    // things serde cannot carry are restored here.
                    //
                    // `path` is `#[serde(skip)]`, so a parsed state does not
                    // know where it came from and `commit()` would silently
                    // write nowhere. That is the dangerous direction — a
                    // control plane that loads, mutates, reports success and
                    // persists nothing — so it is restored before the value
                    // escapes this function.
                    reg.path = Some(path.clone());
                    // ADR-0006 D1, on this path as well — see `digestify`.
                    for t in reg.tenants.values_mut() {
                        t.token = digestify(std::mem::take(&mut t.token));
                        t.prev_token = t.prev_token.take().map(digestify);
                    }
                    // RANGES PADDED TO THE PAIR COUNT, because the two
                    // producers disagree about whether a range is optional.
                    // The line loader below pushes exactly one entry per `pair`
                    // line, so the vectors always match on that path;
                    // `ranges` is `#[serde(default)]`, so a snapshot written
                    // before ranges existed arrives empty. Leaving it would
                    // give a state whose two vectors disagree in length —
                    // legal for `serialize()`, which uses `.get(i)`, and a trap
                    // for any future reader that zips them.
                    if reg.ranges.len() < reg.pairs.len() {
                        reg.ranges.resize(reg.pairs.len(), None);
                    }
                    return reg;
                }
                // REFUSING TO START IS THE SAFE DIRECTION, and falling through
                // to the line parser is the unsafe one. That parser ignores
                // every keyword it does not recognise, so a damaged registry
                // would load as NO PAIRS AND NO TENANTS -- and the next
                // commit() would persist that emptiness over the real file.
                // An unreadable registry must stop the control plane, not be
                // silently replaced by an empty one.
                Err(e) => panic!(
                    "flint-controlplane: {} is registry JSON that will not parse: {e}\n  \
                     Refusing to start rather than load an EMPTY registry over it. The \
                     line-format parser ignores unknown keywords, so continuing here \
                     would read this file as no pairs and no tenants and the next commit \
                     would write that back. Restore the file from a backup, or start \
                     against a different --state path.",
                    path.display()
                ),
            }
        }
        // Not JSON, so it must be the line format, whose first line is always
        // `version <n>`. Anything else is a damaged file, and the parser below
        // skips every line it does not know, so it would load as empty.
        if !raw.is_empty() && !raw.starts_with("version ") {
            refuse_to_start(&path, "starts like neither registry format");
        }
        for line in raw.lines() {
            let mut parts = line.split(' ');
            match parts.next() {
                Some("version") => {
                    s.version = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
                }
                Some("proxy") => {
                    if let Some(a) = parts.next() {
                        s.proxies.push(a.to_string());
                    }
                }
                Some("pair") => {
                    if let Some(nodes) = parts.next() {
                        s.pairs.push(nodes.split(',').map(String::from).collect());
                        s.ranges.push(parts.next().and_then(parse_range));
                    }
                }
                Some("tenant") => {
                    if let (Some(name), Some(token), Some(ns), Some(subset)) =
                        (parts.next(), parts.next(), parts.next(), parts.next())
                    {
                        let subset = if subset == "-" {
                            Vec::new()
                        } else {
                            subset.split(',').map(String::from).collect()
                        };
                        let prev_token = parts
                            .next()
                            .and_then(|p| if p == "-" { None } else { Some(p.to_string()) });
                        let replica_reads = parts.next() == Some("1");
                        let local_cache = parts.next() == Some("1");
                        let ops_per_sec = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
                        let max_bytes = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
                        let over_quota = parts.next() == Some("1");
                        // A file written before BUG-0152 ends here, and both
                        // default to false -- which is exactly what it meant.
                        // A file written after is read by an older binary that
                        // simply stops asking. Appending is what makes the
                        // format change need no migration in either direction.
                        let federated = parts.next() == Some("1");
                        let async_writes = parts.next() == Some("1");
                        s.tenants.insert(
                            name.to_string(),
                            Tenant {
                                name: name.to_string(),
                                token: digestify(token.to_string()),
                                ns: ns.to_string(),
                                subset,
                                prev_token: prev_token.map(digestify),
                                replica_reads,
                                local_cache,
                                ops_per_sec,
                                max_bytes,
                                over_quota,
                                federated,
                                async_writes,
                                // The line format predates placement, and a
                                // placed tenant is only ever written as JSON.
                                pair: None,
                            },
                        );
                    }
                }
                Some("exc") => {
                    // 4-field run form "ns lo hi pair"; a legacy 3-field
                    // single "ns slot pair" loads as a width-1 run.
                    let f: Vec<&str> = parts.collect();
                    match f.as_slice() {
                        [ns, lo, hi, pair] => {
                            if let (Ok(lo), Ok(hi), Ok(pair)) =
                                (lo.parse(), hi.parse(), pair.parse())
                            {
                                s.exceptions.push((ns.to_string(), lo, hi, pair));
                            }
                        }
                        [ns, slot, pair] => {
                            if let (Ok(slot), Ok(pair)) = (slot.parse::<u16>(), pair.parse()) {
                                s.exceptions.push((ns.to_string(), slot, slot, pair));
                            }
                        }
                        _ => {}
                    }
                }
                Some("lease") => {
                    if let (Some(members), Some(master), Some(g)) =
                        (parts.next(), parts.next(), parts.next())
                        && let Ok(g) = g.parse()
                    {
                        s.leases.push((
                            members.split(',').map(String::from).collect(),
                            master.to_string(),
                            g,
                        ));
                    }
                }
                Some("admin") => {
                    s.admin_token = parts.next().filter(|v| *v != "-").map(String::from);
                    s.admin_prev = parts.next().filter(|v| *v != "-").map(String::from);
                }
                Some("family") => {
                    // "family <PREFIX> <addr,addr>" (ADR-0010 D1). Endpoints
                    // carry no spaces, so one field holds the comma list.
                    if let (Some(prefix), Some(addrs)) = (parts.next(), parts.next()) {
                        s.families.insert(
                            prefix.to_string(),
                            addrs.split(',').map(String::from).collect(),
                        );
                    }
                }
                _ => {}
            }
        }
        s
    }

    /// Encode the registry for the single-node durable file (ADR-0032 step 2).
    ///
    /// **Serde, as of 2026-09-18.** The hand-written line format this replaced
    /// carried ten of `Tenant`'s twelve fields, so `CPTENANTASYNC on` and
    /// `CPTENANTFEDERATE on` reverted on a control-plane restart (BUG-0152).
    /// A format that lists its fields by hand is a format that forgets one;
    /// serde cannot, and the exhaustive destructure in `load_or_new` makes a
    /// thirteenth field a compile error rather than a silent loss.
    ///
    /// **Pretty, deliberately.** The line format's one real virtue was that an
    /// operator could `cat` it during an incident, and the registry is small --
    /// proxies, pairs, tenants. Compact JSON would save bytes nobody is short
    /// of and cost the one property the old format had.
    ///
    /// **The reader still accepts both**, and must for at least one release
    /// after this one: a file written before today is the line format, and it
    /// migrates on the first commit after the upgrade, not at load.
    fn encode(&self) -> std::io::Result<String> {
        serde_json::to_string_pretty(self).map_err(std::io::Error::other)
    }

    /// Apply `m`, bump the version and persist atomically (temp + fsync +
    /// rename). Every durable mutation goes through here.
    ///
    /// SAVED FIRST, THEN TRUE (BUG-0302). The change is made to a copy, and
    /// the copy becomes the state only once it is on disk. It used to be made
    /// in place by the caller, before a `commit()` that could fail: the caller
    /// answered an error, and the refused change stayed in memory, was pushed
    /// to every proxy by the next look a watch took (within 500 ms), was
    /// answered OK if retried, and was gone after a restart.
    pub fn commit(&mut self, m: crate::registry::Mutation) -> std::io::Result<u64> {
        let mut next = self.clone();
        next.apply_mutation(m);
        next.version += 1;
        if let Err(e) = next.save() {
            log_refused_save(&e);
            return Err(e);
        }
        *self = next;
        Ok(self.version)
    }

    fn save(&self) -> std::io::Result<()> {
        if let Some(path) = &self.path {
            let tmp = path.with_extension("tmp");
            {
                let mut f = std::fs::File::create(&tmp)?;
                f.write_all(self.encode()?.as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, path)?;
        }
        Ok(())
    }

    // `admin_digests` used to live here as a method and is now
    // `tenant::admin_digests`, called only through `snapshot_tuple`. A
    // delegating wrapper was left behind first and clippy's `-D warnings`
    // caught it as dead within the minute: the one caller was the assembly
    // that moved. Left as a comment rather than a deprecated shim, because a
    // shim nothing calls is the same dead code with a longer name.
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The read-back renders every tenant, and its whole point is that a
    /// caller can subtract the union from `CPPROXIES`.
    #[test]
    fn subsets_spec_lists_every_tenant_and_its_members() {
        let a = vec!["p1:7379".to_string(), "p2:7379".to_string()];
        let b = vec!["p2:7379".to_string()];
        let spec = subsets_spec([("alpha", &a), ("beta", &b)].into_iter());
        assert_eq!(spec, "alpha p1:7379,p2:7379\r\nbeta p2:7379\r\n");

        // The consumer's arithmetic, asserted here because it is the reason
        // the command exists: p3 is registered and in nobody's subset.
        let union: std::collections::BTreeSet<&str> = spec
            .lines()
            .filter_map(|l| l.split_once(' '))
            .flat_map(|(_, m)| m.split(','))
            .filter(|m| *m != "-")
            .collect();
        let fleet = ["p1:7379", "p2:7379", "p3:7379"];
        let idle: Vec<&str> = fleet
            .iter()
            .copied()
            .filter(|p| !union.contains(p))
            .collect();
        assert_eq!(idle, vec!["p3:7379"]);
    }

    /// AN EMPTY SUBSET IS A STATE, NOT AN ABSENCE. `CPSETSUBSET <name> -`
    /// sets one, and a tenant rendered as a missing LINE would be
    /// indistinguishable from a tenant that does not exist — while a tenant
    /// rendered with an empty members field would split into a `""` member
    /// that no proxy address can equal but that still occupies the union.
    #[test]
    fn an_empty_subset_renders_a_line_with_a_dash() {
        let none: Vec<String> = Vec::new();
        let spec = subsets_spec([("orphan", &none)].into_iter());
        assert_eq!(spec, "orphan -\r\n");
        assert_eq!(spec.lines().count(), 1, "the tenant must still appear");
    }

    /// NO TENANTS IS AN EMPTY STRING, and the caller has to be able to tell
    /// that apart from a failed call. It cannot do that here — which is why
    /// the agent side returns Option and treats a transport failure as "did
    /// not ask", never as "nobody is using any proxy".
    #[test]
    fn no_tenants_renders_empty() {
        let spec = subsets_spec(std::iter::empty());
        assert_eq!(spec, "");
    }

    /// A test directory that lives exactly as long as the binding holds it.
    ///
    /// Removing the state FILE at the end of a test is not enough — the
    /// directory outlives the process and accumulates one per `cargo test`
    /// run, forever. Drop is also the only cleanup that survives a failing
    /// assertion: a tail `remove_dir_all` never runs on the panicking path,
    /// which is precisely when you re-run the test most.
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static N: AtomicU64 = AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "flint-cp-test-{tag}-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).expect("temp dir");
            Self(p)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn fleet(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("10.0.0.{i}:7000")).collect()
    }

    #[test]
    fn exceptions_are_subset_filtered_per_proxy() {
        use crate::registry::Mutation;
        let dir = TempDir::new("exc");
        let mut s = State::load_or_new(dir.0.join("state"));
        s.proxies = vec!["p1".into(), "p2".into()];
        s.pairs = vec![vec!["a:1".into()], vec!["b:1".into()]];
        s.ranges = vec![None, None];
        for (name, ns, subset) in [("t1", "acme", "p1"), ("t2", "bravo", "p2")] {
            s.tenants.insert(
                name.into(),
                Tenant {
                    name: name.into(),
                    token: flint_tls::sha256_hex(name.as_bytes()),
                    ns: ns.into(),
                    subset: vec![subset.into()],
                    prev_token: None,
                    replica_reads: false,
                    local_cache: false,
                    federated: false,
                    async_writes: false,
                    pair: None,
                    ops_per_sec: 0,
                    max_bytes: 0,
                    over_quota: false,
                },
            );
        }
        // Through `apply_mutation`, as CPSETSLOT, CPCLEARSLOT and CPCONSOLIDATE
        // now are (ADR-0032 step 3): the helpers this test used to call were a
        // second route to the same change, and it had no other caller left.
        let set = |s: &mut State, ns: &str, slot: u16, pair: u16| {
            s.apply_mutation(Mutation::SetSlotOwner {
                ns: ns.into(),
                slot,
                pair,
            })
        };
        // Slots 100/200: default owner is pair 0 (count-derived) — pointing
        // them at pair 1 is a real exception.
        set(&mut s, "acme", 100, 1);
        set(&mut s, "bravo", 200, 1);
        let (_, _, _, _, exc1, _) = s.snapshot_for("p1");
        let (_, _, _, _, exc2, _) = s.snapshot_for("p2");
        // Each proxy sees ONLY its served tenants' rows (R4 boundary).
        assert_eq!(exc1, "acme:100:1");
        assert_eq!(exc2, "bravo:200:1");
        // Adjacent same-pair commits COMPRESS into one run row.
        set(&mut s, "acme", 101, 1);
        set(&mut s, "acme", 102, 1);
        let (_, _, _, _, exc1, _) = s.snapshot_for("p1");
        assert_eq!(exc1, "acme:100-102:1");
        assert_eq!(s.exceptions.len(), 2, "one acme run + one bravo single");
        // An interior clear SPLITS the run. Coverage is asked first, as the
        // CPCLEARSLOT arm asks it before refusing, and asked again after.
        assert!(crate::tenant::covers_slot(&s.exceptions, "acme", 101));
        s.apply_mutation(Mutation::ClearSlotOwner {
            ns: "acme".into(),
            slot: 101,
        });
        assert!(!crate::tenant::covers_slot(&s.exceptions, "acme", 101));
        let (_, _, _, _, exc1, _) = s.snapshot_for("p1");
        assert_eq!(exc1, "acme:100:1;acme:102:1");
        // Committing a move BACK to the default owner self-retires the row
        // (the safe alternative to CPCLEARSLOT).
        set(&mut s, "acme", 100, 0);
        let (_, _, _, _, exc1, _) = s.snapshot_for("p1");
        assert_eq!(exc1, "acme:102:1");
        // Runs survive the line-format round-trip.
        s.version += 1;
        s.save().expect("save");
        let r = State::load_or_new(dir.0.join("state"));
        assert_eq!(
            r.exceptions,
            vec![
                ("acme".to_string(), 102, 102, 1),
                ("bravo".to_string(), 200, 200, 1)
            ]
        );
        // The sweep keeps both surviving rows: the count CPCONSOLIDATE replies.
        let mut s = r;
        s.apply_mutation(Mutation::ConsolidateSlots);
        assert_eq!(s.exceptions.len(), 2);
    }

    #[test]
    fn shuffle_shard_is_deterministic_and_order_independent() {
        let f1 = fleet(10);
        let mut f2 = fleet(10);
        f2.reverse();
        let a = shuffle_shard("tenant-a", &f1, 3);
        let b = shuffle_shard("tenant-a", &f2, 3);
        assert_eq!(a, b, "same tenant + same fleet => same subset");
        assert_eq!(a.len(), 3);
        // Distinct members.
        let mut d = a.clone();
        d.dedup();
        assert_eq!(d.len(), 3);
        // Different tenants usually get different subsets (spot check).
        let c = shuffle_shard("tenant-b", &f1, 3);
        assert_ne!(a, c, "expected different subsets for different tenants");
    }

    #[test]
    fn shuffle_shard_clamps_k_to_fleet() {
        let f = fleet(2);
        assert_eq!(shuffle_shard("t", &f, 5).len(), 2);
        assert!(shuffle_shard("t", &[], 3).is_empty());
    }

    /// EVERY FIELD DISTINGUISHABLE FROM ITS DEFAULT, which is the whole
    /// point. `state_roundtrips_through_disk` below sets every flag to
    /// `false`, so it round-trips a record made entirely of the LOADER'S
    /// DEFAULTS -- and a field the writer never emits loads as its default
    /// and compares equal. That fixture cannot detect a dropped field, and
    /// BUG-0152 is what it did not detect: `federated` and `async_writes`
    /// were absent from the line format for as long as the format existed,
    /// so `CPTENANTASYNC on` survived until the control plane restarted.
    ///
    /// Written as a WHOLE-STRUCT comparison rather than a list of asserts, so
    /// a field added to `Tenant` later is covered without anybody
    /// remembering to extend this.
    #[test]
    fn every_tenant_field_survives_the_line_format() {
        let dir = TempDir::new("allfields");
        let path = dir.0.join("state");
        let want = Tenant {
            name: "acme".into(),
            token: "d".repeat(64),
            ns: "acme-ns".into(),
            subset: vec!["p1:7000".into(), "p2:7000".into()],
            prev_token: Some("e".repeat(64)),
            replica_reads: true,
            local_cache: true,
            federated: true,
            async_writes: true,
            pair: Some(1),
            ops_per_sec: 4242,
            max_bytes: 1 << 31,
            over_quota: true,
        };

        let mut s = State::load_or_new(path.clone());
        s.proxies.push("p1:7000".into());
        s.proxies.push("p2:7000".into());
        s.tenants.insert(want.name.clone(), want.clone());
        s.version += 1;
        s.save().expect("save");

        let back = State::load_or_new(path);
        let got = back.tenants.get("acme").expect("the tenant reloads");
        assert_eq!(
            got, &want,
            "a tenant field did not survive the line format -- a field absent \
             from the writer loads as the loader's default, silently"
        );
    }

    // ADR-0032 step 2: the reader ships a release before the writer. These
    // four pin both halves of that -- that the new format is readable NOW, and
    // that nothing has started writing it yet.

    /// The OLD single-node writer, kept as a test fixture after ADR-0032
    /// step 2 replaced it (2026-09-18).
    ///
    /// The reader still has to accept this format -- every state file written
    /// before the upgrade is in it, and it migrates on the first commit after.
    /// Producing those files with the real former writer, rather than a
    /// hand-typed sample, is what stops the fixture drifting into a format
    /// nothing ever wrote: the sample would keep passing while the reader
    /// stopped matching reality.
    fn line_format(st: &crate::registry::RegistryState) -> String {
        let mut out = format!("version {}\n", st.version);
        if st.admin_token.is_some() || st.admin_prev.is_some() {
            out.push_str(&format!(
                "admin {} {}\n",
                st.admin_token.as_deref().unwrap_or("-"),
                st.admin_prev.as_deref().unwrap_or("-")
            ));
        }
        for p in &st.proxies {
            out.push_str(&format!("proxy {p}\n"));
        }
        for (i, pair) in st.pairs.iter().enumerate() {
            let range = match st.ranges.get(i).copied().flatten() {
                Some((a, b)) => format!("{a}-{b}"),
                None => "-".to_string(),
            };
            out.push_str(&format!("pair {} {range}\n", pair.join(",")));
        }
        for (members, master, g) in &st.leases {
            out.push_str(&format!("lease {} {master} {g}\n", members.join(",")));
        }
        for (ns, lo, hi, pair) in &st.exceptions {
            out.push_str(&format!("exc {ns} {lo} {hi} {pair}\n"));
        }
        for t in st.tenants.values() {
            let subset = if t.subset.is_empty() {
                "-".to_string()
            } else {
                t.subset.join(",")
            };
            out.push_str(&format!(
                "tenant {} {} {} {subset} {} {} {} {} {} {} {} {}\n",
                t.name,
                t.token,
                t.ns,
                t.prev_token.as_deref().unwrap_or("-"),
                t.replica_reads as u8,
                t.local_cache as u8,
                t.ops_per_sec,
                t.max_bytes,
                t.over_quota as u8,
                t.federated as u8,
                t.async_writes as u8,
                // APPENDED, and appended is the whole compatibility story
                // (BUG-0152). These two were written nowhere and loaded as
                // `false`, so `CPTENANTASYNC on` and `CPTENANTFEDERATE on`
                // held until the control plane restarted and then silently
                // reverted -- with the CP pushing the reverted configuration
                // out to the proxies.
                subset = subset
            ));
        }
        for (prefix, addrs) in &st.families {
            out.push_str(&format!("family {prefix} {}\n", addrs.join(",")));
        }
        out
    }

    fn a_full_registry() -> crate::registry::RegistryState {
        // EVERY FIELD NON-DEFAULT, deliberately. A field left at its default
        // is a field this test cannot tell from one the reader dropped --
        // BUG-0152 passed every test it had for exactly that reason.
        let mut tenants = BTreeMap::new();
        tenants.insert(
            "acme".to_string(),
            Tenant {
                name: "acme".into(),
                token: "d".repeat(64),
                ns: "acme-ns".into(),
                subset: vec!["p1:7000".into(), "p2:7000".into()],
                prev_token: Some("e".repeat(64)),
                replica_reads: true,
                local_cache: true,
                federated: true,
                async_writes: true,
                pair: None,
                ops_per_sec: 4242,
                max_bytes: 1 << 31,
                over_quota: true,
            },
        );
        let mut families = BTreeMap::new();
        families.insert(
            "VEC".to_string(),
            vec!["v1:7600".to_string(), "v2:7600".to_string()],
        );
        crate::registry::RegistryState {
            version: 77,
            proxies: vec!["p1:7000".into(), "p2:7000".into()],
            pairs: vec![
                vec!["a:7001".into(), "b:7001".into()],
                vec!["c:7001".into(), "d:7001".into()],
            ],
            ranges: vec![Some((0, 8191)), Some((8192, 16383))],
            tenants,
            exceptions: vec![("acme-ns".to_string(), 10u16, 20u16, 1u16)],
            leases: vec![(
                vec!["a:7001".to_string(), "b:7001".to_string()],
                "a:7001".to_string(),
                9,
            )],
            admin_token: Some("plain-admin".into()),
            admin_prev: Some("plain-prev".into()),
            families,
            // Not durable in either format; asserted absent below rather than
            // left unsaid, because "it did not survive" and "nobody set it"
            // look identical in a loaded struct.
            promoted: Some(("a:7001".to_string(), 3)),
            // Same category as `promoted` since ADR-0032 step 1 moved it here:
            // a live report from a process that may not be running. Set
            // non-default so that "did not survive" is distinguishable below.
            controllers: {
                let mut c = std::collections::BTreeMap::new();
                c.insert(
                    "h1:42".to_string(),
                    ("rc.73".to_string(), 1_700_000_000_u64),
                );
                c
            },
            // A live advisory, like `controllers`: set so its absence below
            // is a finding.
            handovers: {
                let mut h = std::collections::BTreeMap::new();
                h.insert("a:7001,b:7001".to_string(), 1_700_000_005_000_u64);
                h
            },
            // Deliberately None: the fixture is what a FILE holds, and a file
            // cannot know where it lives. `load_or_new` restores it from its
            // own argument, which the test below asserts.
            path: None,
        }
    }

    #[test]
    fn every_registry_field_survives_the_json_reader() {
        let dir = TempDir::new("jsonread");
        let path = dir.0.join("state");
        let want = a_full_registry();
        std::fs::write(&path, serde_json::to_string(&want).expect("encode")).expect("write");

        let got = State::load_or_new(path);

        assert_eq!(got.version, want.version, "version");
        assert_eq!(got.proxies, want.proxies, "proxies");
        assert_eq!(got.pairs, want.pairs, "pairs");
        assert_eq!(got.ranges, want.ranges, "ranges");
        assert_eq!(got.tenants, want.tenants, "tenants");
        assert_eq!(got.exceptions, want.exceptions, "exceptions");
        assert_eq!(got.leases, want.leases, "leases");
        assert_eq!(got.admin_token, want.admin_token, "admin_token");
        assert_eq!(got.admin_prev, want.admin_prev, "admin_prev");
        assert_eq!(got.families, want.families, "families");
        assert_eq!(
            got.promoted, None,
            "promoted is #[serde(skip)] in RegistryState and not persisted by the \
             line format either -- a loaded value would mean the durable formats \
             disagree about what is a live wakeup and what is a durable fact"
        );
        assert!(
            got.controllers.is_empty(),
            "controllers is #[serde(skip)] on purpose: a build stamp that \
             outlived the process reporting it is a claim about a controller \
             that may not be running, so a cold control plane must start \
             knowing nothing and relearn within one heartbeat"
        );
        assert!(
            got.handovers.is_empty(),
            "handovers is #[serde(skip)] on purpose (BUG-0207): a hold is a \
             seconds-long advisory from a running flintctl, and one that \
             outlived a CP restart would stand the controller down for a \
             handover nobody is doing"
        );
        // AND THE PATH MUST COME BACK, which is the one field whose absence is
        // silent and expensive. It is #[serde(skip)], so a state parsed from
        // JSON does not know where it came from -- and `commit()` with no path
        // writes NOWHERE and still returns Ok. A control plane that loads,
        // mutates, reports success and persists nothing is the failure this
        // assertion exists for.
        assert_eq!(
            got.path.as_deref(),
            Some(dir.0.join("state").as_path()),
            "the loaded state does not know where it came from, so commit() \
             would write nowhere and report success"
        );
    }

    #[test]
    fn a_plaintext_token_is_digested_on_load_from_either_format() {
        // THE GUARANTEE IS ABOUT `load_or_new`, NOT ABOUT A FORMAT. ADR-0006
        // D1 says the control plane holds digests; until the writer moved
        // (ADR-0032 step 2) that was enforced in the line parser alone, so the
        // JSON path had no such rule and nothing said so -- the round-trip
        // test only caught it because the writer changed underneath it.
        //
        // Both directions are asserted here, with the SAME token, so a future
        // reader cannot satisfy one and drop the other.
        let want = flint_tls::sha256_hex(b"plain-token");

        let dir = TempDir::new("digestify");
        let json = dir.0.join("as-json");
        let mut reg = a_full_registry();
        for t in reg.tenants.values_mut() {
            t.token = "plain-token".to_string();
            t.prev_token = Some("plain-token".to_string());
        }
        std::fs::write(&json, serde_json::to_string(&reg).expect("encode")).expect("write");
        let from_json = State::load_or_new(json);
        for t in from_json.tenants.values() {
            assert_eq!(t.token, want, "JSON: token digested on load");
            assert_eq!(
                t.prev_token.as_deref(),
                Some(want.as_str()),
                "JSON: previous token digested on load"
            );
        }

        let lines = dir.0.join("as-lines");
        std::fs::write(&lines, line_format(&reg)).expect("write");
        let from_lines = State::load_or_new(lines);
        for t in from_lines.tenants.values() {
            assert_eq!(t.token, want, "line format: token digested on load");
        }
    }

    #[test]
    fn the_writer_has_moved_and_an_old_file_migrates_on_first_commit() {
        // THE RELEASE BOUNDARY, CROSSED ON PURPOSE (ADR-0032 step 2). Until
        // 2026-09-18 this test asserted the opposite -- that `commit()` still
        // emitted the line format -- because the tolerant reader had to ship
        // one release AHEAD of the writer, and no test can see whether that
        // release actually went out. rc.73 shipped and was rolled, so the
        // door it held open has been closed deliberately rather than by
        // somebody not noticing it was there.
        //
        // What this asserts now is the migration, which is the part that can
        // still go wrong: an OLD file on disk, one commit, and every field is
        // still there afterwards.
        let dir = TempDir::new("writermoved");
        let path = dir.0.join("state");

        // Written by the OLD writer: the line format, produced here rather
        // than by a fixture string so the test cannot drift from what the
        // reader has to accept.
        let before = a_full_registry();
        std::fs::write(&path, line_format(&before)).expect("write the old format");

        let mut s = State::load_or_new(path.clone());
        s.version += 1;
        s.save().expect("save");

        let raw = std::fs::read_to_string(&path).expect("read back");
        assert!(
            raw.starts_with('{'),
            "the first commit after the upgrade must rewrite the file as JSON, \
             which is what `load_or_new`'s leading-brace discriminator reads. Got: {:?}",
            raw.chars().take(60).collect::<String>()
        );

        // EVERY FIELD, across the format change. The line format lost two of
        // Tenant's twelve (BUG-0152); a migration that lost one would leave a
        // thinner file and nothing would say so.
        let back = State::load_or_new(path);
        assert_eq!(back.pairs, before.pairs, "pairs across the migration");
        assert_eq!(back.ranges, before.ranges, "ranges across the migration");
        assert_eq!(back.tenants, before.tenants, "tenants across the migration");
        assert_eq!(back.proxies, before.proxies, "proxies across the migration");
        assert_eq!(back.leases, before.leases, "leases across the migration");
        assert_eq!(
            back.families, before.families,
            "families across the migration"
        );
        assert_eq!(
            back.exceptions, before.exceptions,
            "exceptions across the migration"
        );
        assert_eq!(back.admin_token, before.admin_token, "admin token");
        assert_eq!(back.admin_prev, before.admin_prev, "previous admin token");
    }

    #[test]
    fn a_registry_without_ranges_pads_to_the_pair_count() {
        // A snapshot written before `ranges` existed arrives empty, and the
        // line-format path always produces one entry per pair. Absorbing the
        // difference is what stops a future reader that zips the two vectors
        // from seeing a pair with no slot range at all.
        let dir = TempDir::new("noranges");
        let path = dir.0.join("state");
        let mut reg = a_full_registry();
        reg.ranges = Vec::new();
        std::fs::write(&path, serde_json::to_string(&reg).expect("encode")).expect("write");

        let got = State::load_or_new(path);
        // THE POPULATION FIRST. `ranges.len() == pairs.len()` is satisfied by
        // 0 == 0, which is what an EMPTY state gives -- so with the JSON reader
        // deleted outright this assertion passed while reading nothing at all.
        // Caught by mutating the branch away and watching this test stay green
        // beside two that went red.
        assert_eq!(
            got.pairs.len(),
            2,
            "the registry did not load, so the length comparison below would \
             compare 0 with 0 and pass without reading anything"
        );
        assert_eq!(
            got.ranges.len(),
            got.pairs.len(),
            "a pre-ranges registry left the two vectors disagreeing in length"
        );
        assert!(
            got.ranges.iter().all(|r| r.is_none()),
            "padding must be `unranged`, which proxies answer with count-derived \
             ranges -- inventing (0,0) would claim a pair owns nothing"
        );
    }

    #[test]
    #[should_panic(expected = "will not parse")]
    fn a_damaged_registry_refuses_rather_than_loading_empty() {
        // The line parser ignores keywords it does not know, so falling
        // through to it would read a damaged registry as no pairs and no
        // tenants -- and the next commit() would write that back over the
        // real file. The refusal is the point; this is the control for it.
        let dir = TempDir::new("damaged");
        let path = dir.0.join("state");
        std::fs::write(&path, "{\"version\": 7, \"pairs\": [[\"a:7001\"],").expect("write");
        let _ = State::load_or_new(path);
    }

    /// BUG-0304. Read errors other than "no such file" were taken for a new
    /// control plane, and so was damage the line parser skipped.
    #[test]
    fn only_a_missing_file_is_a_new_control_plane() {
        let dir = TempDir::new("unreadable");
        let path = dir.0.join("state");
        assert!(State::load_or_new(path.clone()).pairs.is_empty(), "no file");

        a_full_registry_at(&path);
        let good = std::fs::read(&path).expect("read");
        let refuses = |what: &str| {
            let p = path.clone();
            let got = std::panic::catch_unwind(move || State::load_or_new(p));
            assert!(got.is_err(), "{what}: loaded instead of refusing");
        };
        for (what, at) in [
            ("a byte that is not UTF-8", good.len() / 2),
            ("the first", 0),
        ] {
            let mut bad = good.clone();
            bad[at] = 0xff;
            std::fs::write(&path, &bad).expect("write");
            refuses(what);
        }
        std::fs::write(&path, vec![0u8; good.len()]).expect("write");
        refuses("a file of zeros, which is valid UTF-8");
        std::fs::remove_file(&path).expect("remove");
        std::fs::create_dir(&path).expect("mkdir");
        refuses("a path that cannot be read");
    }

    /// BUG-0302. A change whose save fails is not made.
    #[test]
    fn a_refused_save_leaves_the_state_as_it_was() {
        use crate::registry::Mutation;
        let dir = TempDir::new("refusedsave");
        let path = dir.0.join("state");
        let mut s = State::load_or_new(path.clone());
        s.commit(Mutation::AddProxy("p1:1".into())).expect("saved");
        std::fs::create_dir(path.with_extension("tmp")).expect("block the save");

        assert!(s.commit(Mutation::AddProxy("p2:1".into())).is_err());
        assert_eq!((s.version, s.proxies.len()), (1, 1), "nothing changed");
        assert_eq!(State::load_or_new(path.clone()).proxies, s.proxies);

        std::fs::remove_dir(path.with_extension("tmp")).expect("unblock");
        assert_eq!(s.commit(Mutation::AddProxy("p2:1".into())).ok(), Some(2));
        assert_eq!(State::load_or_new(path).proxies, s.proxies);
    }

    fn a_full_registry_at(path: &std::path::Path) {
        let mut s = a_full_registry();
        s.path = Some(path.to_path_buf());
        s.save().expect("save");
    }

    // `both_state_types_render_the_same_snapshot` was here and is DELETED,
    // deliberately, rather than carried forward green.
    //
    // It compared `State::snapshot_for` against `RegistryState::snapshot_for`
    // and was the guard that stopped the two assemblies becoming two again.
    // ADR-0032 step 1 made `State` an alias of `RegistryState`, so the test
    // would now compare a value with ITSELF: it cannot fail, and it cannot fail
    // for the best possible reason — the duplication it guarded is gone by
    // construction. Left in place it would read as coverage and be none, which
    // is the exact failure class this suite has spent the week removing.
    //
    // What replaced it is the type system. If the two ever diverge again it
    // will be because somebody reintroduced a second struct, and that is a
    // change nobody makes by accident.
    #[test]
    fn state_roundtrips_through_disk() {
        let dir = TempDir::new("roundtrip");
        let path = dir.0.join("state");

        let mut s = State::load_or_new(path.clone());
        s.proxies.push("p1:7000".into());
        s.proxies.push("p2:7000".into());
        s.pairs.push(vec!["a:1".into(), "b:1".into()]);
        s.tenants.insert(
            "acme".into(),
            Tenant {
                name: "acme".into(),
                token: "tok-acme".into(),
                ns: "acme".into(),
                subset: vec!["p1:7000".into()],
                prev_token: None,
                replica_reads: false,
                local_cache: false,
                federated: false,
                async_writes: false,
                pair: None,
                ops_per_sec: 0,
                max_bytes: 0,
                over_quota: false,
            },
        );
        s.version += 1;
        s.save().expect("save");

        let loaded = State::load_or_new(path.clone());
        assert_eq!(loaded.version, 1);
        assert_eq!(loaded.proxies, s.proxies);
        assert_eq!(loaded.pairs, s.pairs);
        // ADR-0006 D1: this token was written PLAINTEXT (straight into the
        // struct, bypassing the CPADDTENANT digest boundary) — load MIGRATES
        // it to its SHA-256 digest, one-way. The digest form then roundtrips
        // unchanged (64-hex is recognized as already-digested).
        let expected_digest = flint_tls::sha256_hex(b"tok-acme");
        assert_eq!(
            loaded.tenants.get("acme").map(|t| t.token.clone()),
            Some(expected_digest.clone())
        );
        let reloaded = State::load_or_new(path.clone());
        assert_eq!(
            reloaded.tenants.get("acme").map(|t| t.token.clone()),
            Some(expected_digest)
        );
    }

    #[test]
    fn snapshot_is_filtered_per_proxy() {
        let mut s = State::default();
        s.pairs.push(vec!["a:1".into(), "b:1".into()]);
        for (name, proxy) in [("t1", "p1"), ("t2", "p2"), ("t3", "p1")] {
            s.tenants.insert(
                name.into(),
                Tenant {
                    name: name.into(),
                    token: format!("tok-{name}"),
                    ns: name.into(),
                    subset: vec![proxy.into()],
                    prev_token: None,
                    replica_reads: false,
                    local_cache: false,
                    federated: false,
                    async_writes: false,
                    pair: None,
                    ops_per_sec: 0,
                    max_bytes: 0,
                    over_quota: false,
                },
            );
        }
        s.version = 7;
        let (v, pairs, tenants, _admin, _exc, _) = s.snapshot_for("p1");
        assert_eq!(v, 7);
        assert_eq!(pairs, "a:1,b:1");
        assert_eq!(tenants, "tok-t1=t1,tok-t3=t3");
        let (_, _, t2, _, _, _) = s.snapshot_for("p2");
        assert_eq!(t2, "tok-t2=t2", "p2 must not see p1's tokens");
    }
}

#[cfg(test)]
mod controller_registry_tests {
    use super::*;

    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    #[test]
    fn a_controller_that_stopped_reporting_reads_stale_not_absent() {
        // The failure this whole surface exists for: "a controller from a
        // previous start survived two upgrade cycles". Dropping the row
        // would restore exactly the silence that let it.
        let mut s = State::default();
        s.controllers
            .insert("box:1".into(), ("v0.1.0-rc.40".into(), now()));
        s.controllers.insert(
            "box:2".into(),
            ("v0.1.0-rc.33".into(), now() - CONTROLLER_STALE_MS - 5_000),
        );
        let out = s.controller_line();
        assert!(
            out.contains("controller:box:1 build=v0.1.0-rc.40 live"),
            "{out}"
        );
        assert!(
            out.contains("controller:box:2 build=v0.1.0-rc.33 STALE"),
            "the orphan must still be NAMED, and named as stale: {out}"
        );
    }

    #[test]
    fn two_controllers_are_both_reported() {
        // One slot would have overwritten the duplicate and hidden the
        // recorded bug inside the feature built to find it.
        let mut s = State::default();
        s.controllers
            .insert("box:1".into(), ("v0.1.0-rc.40".into(), now()));
        s.controllers
            .insert("box:2".into(), ("v0.1.0-rc.40".into(), now()));
        assert_eq!(
            s.controller_line().lines().count(),
            2,
            "a duplicate controller is the thing we are looking for"
        );
    }

    #[test]
    fn no_controllers_renders_nothing_rather_than_a_reassuring_line() {
        // An empty registry means "none has reported", which is NOT "none
        // is running" — a CP restarted a moment ago knows nothing yet.
        // Saying nothing is honest; a "controller: none" line would not be.
        assert_eq!(State::default().controller_line(), "");
    }

    fn pairs() -> Vec<Vec<String>> {
        vec![
            vec!["a:7001".into(), "b:7001".into()],
            vec!["c:7001".into(), "d:7001".into()],
        ]
    }

    #[test]
    fn a_handover_hold_is_set_queried_by_either_member_and_cleared() {
        let mut m = Handovers::new();
        let p = pairs();
        assert_eq!(
            handover(&mut m, &p, "a:7001", None, 1_000),
            Ok(HandoverReply::Remaining(0)),
            "no hold yet"
        );
        assert_eq!(
            handover(&mut m, &p, "a:7001", Some("5000"), 1_000),
            Ok(HandoverReply::Set(5_000))
        );
        // Either member names the pair: flintctl sets it on the old master and
        // the controller may ask about any member.
        assert_eq!(
            handover(&mut m, &p, "b:7001", None, 2_000),
            Ok(HandoverReply::Remaining(4_000))
        );
        assert_eq!(
            handover(&mut m, &p, "c:7001", None, 2_000),
            Ok(HandoverReply::Remaining(0)),
            "a hold is one pair's, not the fleet's"
        );
        // A refresh moves the deadline, which is how flintctl keeps a short
        // hold alive only while it is alive.
        assert_eq!(
            handover(&mut m, &p, "a:7001", Some("5000"), 3_000),
            Ok(HandoverReply::Set(5_000))
        );
        assert_eq!(
            handover(&mut m, &p, "b:7001", None, 7_000),
            Ok(HandoverReply::Remaining(1_000))
        );
        assert_eq!(
            handover(&mut m, &p, "b:7001", Some("0"), 7_500),
            Ok(HandoverReply::Cleared)
        );
        assert_eq!(
            handover(&mut m, &p, "a:7001", None, 7_500),
            Ok(HandoverReply::Remaining(0))
        );
    }

    #[test]
    fn a_handover_hold_expires_and_is_capped() {
        let mut m = Handovers::new();
        let p = pairs();
        handover(&mut m, &p, "a:7001", Some("2000"), 10_000).expect("set");
        assert_eq!(
            handover(&mut m, &p, "a:7001", None, 12_000),
            Ok(HandoverReply::Remaining(0)),
            "a caller that died holding a hold must not hold the pair past its ttl"
        );
        assert!(m.is_empty(), "an expired hold is dropped, not kept at zero");
        assert_eq!(
            handover(&mut m, &p, "a:7001", Some("999999999"), 0),
            Ok(HandoverReply::Set(HANDOVER_MAX_MS)),
            "no caller holds a pair unsupervised for longer than the cap"
        );
    }

    #[test]
    fn a_handover_hold_refuses_a_non_member_and_a_bad_ttl() {
        let mut m = Handovers::new();
        let p = pairs();
        assert!(
            handover(&mut m, &p, "z:9", Some("5000"), 0).is_err_and(|e| e.starts_with("NOPAIR")),
            "membership is the guard, as for CPFENCE"
        );
        assert!(handover(&mut m, &p, "a:7001", Some("soon"), 0).is_err());
        assert!(m.is_empty());
    }
}
