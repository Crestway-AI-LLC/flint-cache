// SPDX-License-Identifier: Elastic-2.0
//! Node manifests: durable slot-ownership and role claims with fencing
//! epochs.
//!
//! CORRECTNESS-CRITICAL. The manifest is the durable truth the metadata
//! layer is rebuilt from (docs/design.md §2.3): each node persists what it
//! owns and what role it holds, stamped with epochs. Epochs are
//! `(generation, counter)` tuples compared lexicographically — the control
//! plane bumps `generation` on inter-group moves, the group trio bumps
//! `counter` locally; exactly one writer per component.
//!
//! Fencing rule: a role or claim write must carry a STRICTLY greater epoch
//! than the stored one. Equal is rejected — two actors deciding "epoch 7"
//! independently must not both succeed. The rejection returns the current
//! epoch so a stale actor learns it lost.

use crate::Kv;

/// System rows live outside the user envelope space ('M'/'S'/'Z').
pub const ROLE_KEY: &[u8] = b"\x00flint\x00role";

/// A file `flint-backup restore` leaves in each pair's data directory: the
/// store was scrubbed of its role row on purpose (D4), and has not booted
/// since. A seat refuses an initialised store with no role row, which is how
/// a MANIFEST that lost records looks (BUG-0291); this file is what tells the
/// two apart, and it lives outside the store, so no loss inside the store can
/// forge it. The seat removes it once its own role row is durable, so a
/// restored seat is checked like any other from its second start on.
pub const RESTORED_MARKER: &str = "FLINT-RESTORED";
pub const CLAIM_KEY_PREFIX: &[u8] = b"\x00flint\x00claim\x00";
/// In-flight slot migrations. Durable, node-local (a system row, so not
/// shipped on the replication stream): the persisted phase is what lets a
/// move survive a node restart, a controller restart, or a whole-cluster
/// redeploy — on recovery a controller re-derives the move purely from the
/// two participating nodes' records (docs/design.md §2.3, ADR-0004).
pub const MIGRATION_KEY_PREFIX: &[u8] = b"\x00flint\x00migration\x00";

/// Fencing epoch: lexicographic (generation, counter).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Epoch {
    pub generation: u32,
    pub counter: u32,
}

impl Epoch {
    pub const ZERO: Epoch = Epoch {
        generation: 0,
        counter: 0,
    };

    pub fn encode(&self) -> [u8; 8] {
        let mut out = [0u8; 8];
        out[..4].copy_from_slice(&self.generation.to_be_bytes());
        out[4..].copy_from_slice(&self.counter.to_be_bytes());
        out
    }

    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() != 8 {
            return None;
        }
        Some(Self {
            generation: u32::from_be_bytes(raw[..4].try_into().ok()?),
            counter: u32::from_be_bytes(raw[4..].try_into().ok()?),
        })
    }
}

impl std::fmt::Display for Epoch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "({},{})", self.generation, self.counter)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Master = 1,
    Replica = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoleClaim {
    pub role: Role,
    pub epoch: Epoch,
}

/// Slot-range ownership for one namespace (v0: one contiguous range).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotClaim {
    pub ns: Vec<u8>,
    pub start: u16,
    pub end: u16, // inclusive
    pub epoch: Epoch,
}

/// A node's relationship to a slot that is (or was) being moved. Importing
/// and Migrating are in-flight; Moved is terminal; Aborted is a destination
/// saying it gave up, which is a DIFFERENT fact from having no record at all
/// (docs/bugs/0025).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// The DESTINATION is pulling this slot and does not own it yet — it
    /// redirects clients to the source.
    Importing = 1,
    /// The SOURCE is shedding this slot: it still owns and serves it until
    /// the cutover flip.
    Migrating = 2,
    /// Terminal on the SOURCE after cutover: this node has permanently handed
    /// the slot to `peer` and answers -MOVED. Persisted because the v0
    /// whole-range base claim cannot exclude one interior slot; this override
    /// is how a moved-away slot is represented.
    Moved = 3,
    /// The DESTINATION started an import and ABANDONED it. It does not own the
    /// slot and holds at best a partial copy, so it redirects to `peer` (the
    /// source, which still owns it).
    ///
    /// This phase exists because deleting the record instead was ambiguous in
    /// a way that destroyed data (docs/bugs/0025). A destination clears its
    /// Importing record at TWO opposite moments — one step before the cutover
    /// flip, when it genuinely owns the slot, and on rollback, when it
    /// emphatically does not — using the same call. A recovering controller,
    /// seeing a frozen source and no record on the destination, read that one
    /// absence as "the flip half-completed" and told the source to disown and
    /// purge. Measured: an acked write present on the source and absent on the
    /// destination, gone from both within seconds, controller logging success.
    ///
    /// Writing the reason rather than erasing the record is what makes the two
    /// states tellable apart, which is what ADR-0004 assumes throughout.
    Aborted = 4,
}

impl MigrationPhase {
    /// In-flight phases a recovering controller must resume or roll back;
    /// Moved is a settled ownership override, not an in-flight move.
    pub fn is_inflight(self) -> bool {
        matches!(self, MigrationPhase::Importing | MigrationPhase::Migrating)
    }

    /// Phases a recovering controller must ACT on. Wider than `is_inflight`:
    /// nothing is in flight for an Aborted record, but it is precisely the
    /// record that tells the controller to unfreeze a source rather than
    /// complete a flip onto a destination that gave up.
    pub fn needs_recovery(self) -> bool {
        self.is_inflight() || matches!(self, MigrationPhase::Aborted)
    }
}

/// This node's ownership of a slot, derived from the base claim plus any
/// per-slot migration override. This is what the write/read path consults to
/// decide whether to serve or answer -MOVED.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotOwnership {
    /// This node owns and serves the slot.
    Owned,
    /// Not owned; redirect the client to `peer` with -MOVED. Covers both the
    /// destination mid-import (redirect to the still-owning source) and the
    /// source after cutover (redirect to the new-owner destination).
    MovedTo(String),
    /// The base claim does not cover this slot at all.
    NotInRange,
}

/// Resolve ownership of `slot` for this node: base claim, overridden per-slot
/// by any migration record. Owned unless the slot is outside the range or the
/// record says otherwise.
///
/// Migrating still counts as Owned — the source serves until the cutover flip.
/// Importing, Moved and Aborted all redirect to the record's peer, and in every
/// case that peer is the node that does own it: the source we are pulling from,
/// the destination we handed off to, and — for Aborted — the source we gave up
/// on, which never stopped owning it.
///
/// Aborted redirecting is a deliberate consequence of recording the abort
/// rather than deleting the record. A destination that abandoned an import
/// holds a PARTIAL copy, and falling back to the base claim let it serve that
/// partial copy as though it were the slot.
pub fn slot_ownership(kv: &dyn Kv, ns: &[u8], slot: u16, base: &SlotClaim) -> SlotOwnership {
    if slot < base.start || slot > base.end {
        return SlotOwnership::NotInRange;
    }
    match read_migration(kv, ns, slot) {
        None
        | Some(MigrationRecord {
            phase: MigrationPhase::Migrating,
            ..
        }) => SlotOwnership::Owned,
        Some(rec) => match rec.phase {
            MigrationPhase::Importing | MigrationPhase::Moved | MigrationPhase::Aborted => {
                SlotOwnership::MovedTo(rec.peer)
            }
            // Unreachable — matched above — but spelled out so a new phase
            // has to state its ownership rather than inherit "redirect".
            MigrationPhase::Migrating => SlotOwnership::Owned,
        },
    }
}

/// Durable record of one slot being moved, stamped with the move's slot-epoch
/// and the counterparty node. Persisted on each participant so the move is
/// recoverable by observation after any interruption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationRecord {
    pub ns: Vec<u8>,
    pub slot: u16,
    pub phase: MigrationPhase,
    /// The other node in the move (host:port): for Importing, the source;
    /// for Migrating, the destination.
    pub peer: String,
    pub epoch: Epoch,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ManifestError {
    /// The write carried an epoch <= the stored one; contains the stored
    /// epoch so the losing actor learns the fence it hit.
    Fenced {
        current: Epoch,
    },
    Corrupt,
    /// The storage engine could not read the row (BUG-0286): `EngineFault`'s
    /// text, `read failed: <RocksDB's message>`.
    Unreadable(String),
}

impl std::fmt::Display for ManifestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ManifestError::Fenced { current } => {
                write!(f, "fenced: the stored epoch is {current}")
            }
            ManifestError::Corrupt => write!(f, "the stored row does not decode"),
            ManifestError::Unreadable(m) => write!(f, "the storage engine {m}"),
        }
    }
}

/// The stored role, `None` when there is none or when it cannot be had.
///
/// For a decision that needs the difference, [`read_role_checked`]: this one
/// is for reporting, and for the readers the review map lists as open.
pub fn read_role(kv: &dyn Kv) -> Option<RoleClaim> {
    decode_role(&kv.get(ROLE_KEY)?)
}

fn decode_role(raw: &[u8]) -> Option<RoleClaim> {
    if raw.len() != 9 {
        return None;
    }
    let role = match raw[0] {
        1 => Role::Master,
        2 => Role::Replica,
        _ => return None,
    };
    Some(RoleClaim {
        role,
        epoch: Epoch::decode(&raw[1..])?,
    })
}

/// The stored role, or why it cannot be had (BUG-0286). `Ok(None)` only when
/// no row is stored. A row the engine could not read, or one that does not
/// decode, is an error and never "no role": a seat that took an unreadable
/// row for none started again at epoch (0,1), with the role its command line
/// named, and its fence then let a stale promotion through.
pub fn read_role_checked(kv: &dyn Kv) -> Result<Option<RoleClaim>, ManifestError> {
    let engine = crate::watch_engine();
    let raw = kv.get(ROLE_KEY);
    if let Some(fault) = engine.fault() {
        return Err(ManifestError::Unreadable(fault.to_string()));
    }
    match raw {
        None => Ok(None),
        Some(raw) => decode_role(&raw).map(Some).ok_or(ManifestError::Corrupt),
    }
}

/// Fenced role transition: `new.epoch` must strictly exceed the stored
/// epoch. The first claim on a fresh node must still exceed Epoch::ZERO. A
/// stored role that cannot be read is no fence to measure against, so the
/// transition is refused (BUG-0286).
pub fn set_role(kv: &dyn Kv, new: RoleClaim) -> Result<(), ManifestError> {
    let current = read_role_checked(kv)?
        .map(|c| c.epoch)
        .unwrap_or(Epoch::ZERO);
    if new.epoch <= current {
        return Err(ManifestError::Fenced { current });
    }
    kv.put(ROLE_KEY, &role_row(new));
    Ok(())
}

/// The bytes of the role row [`read_role`] decodes: the role, then the epoch.
/// Public for the one writer outside this module that must put the row in a
/// batch with another one (`RocksKv::adopt_timeline`, BUG-0194).
pub fn role_row(claim: RoleClaim) -> [u8; 9] {
    let mut raw = [0u8; 9];
    raw[0] = claim.role as u8;
    raw[1..].copy_from_slice(&claim.epoch.encode());
    raw
}

/// UNFENCED role write — bootstrap only. A checkpoint full sync copies the
/// SOURCE node's manifest (role included); the seeded node must reassert
/// its own identity before serving. Never use this for role transitions —
/// promotions go through the fenced `set_role`.
pub fn force_role(kv: &dyn Kv, claim: RoleClaim) {
    kv.put(ROLE_KEY, &role_row(claim));
}

fn claim_key(ns: &[u8]) -> Vec<u8> {
    let mut k = CLAIM_KEY_PREFIX.to_vec();
    k.extend_from_slice(ns);
    k
}

pub fn read_claim(kv: &dyn Kv, ns: &[u8]) -> Option<SlotClaim> {
    decode_claim(ns, &kv.get(&claim_key(ns))?)
}

/// The stored slot claim, or why it cannot be had (BUG-0287): `Ok(None)` only
/// when none is stored. See [`read_role_checked`].
pub fn read_claim_checked(kv: &dyn Kv, ns: &[u8]) -> Result<Option<SlotClaim>, ManifestError> {
    match checked_get(kv, &claim_key(ns))? {
        None => Ok(None),
        Some(raw) => decode_claim(ns, &raw)
            .map(Some)
            .ok_or(ManifestError::Corrupt),
    }
}

/// One manifest row through an engine watch: `Unreadable` when the engine
/// could not read it, which `Kv::get` answers as `None` (BUG-0284).
fn checked_get(kv: &dyn Kv, key: &[u8]) -> Result<Option<Vec<u8>>, ManifestError> {
    let engine = crate::watch_engine();
    let raw = kv.get(key);
    match engine.fault() {
        Some(fault) => Err(ManifestError::Unreadable(fault.to_string())),
        None => Ok(raw),
    }
}

fn decode_claim(ns: &[u8], raw: &[u8]) -> Option<SlotClaim> {
    if raw.len() != 12 {
        return None;
    }
    Some(SlotClaim {
        ns: ns.to_vec(),
        start: u16::from_be_bytes(raw[..2].try_into().ok()?),
        end: u16::from_be_bytes(raw[2..4].try_into().ok()?),
        epoch: Epoch::decode(&raw[4..])?,
    })
}

/// Fenced ownership write, same strict-monotonicity rule as roles.
pub fn set_claim(kv: &dyn Kv, claim: &SlotClaim) -> Result<(), ManifestError> {
    let current = read_claim_checked(kv, &claim.ns)?
        .map(|c| c.epoch)
        .unwrap_or(Epoch::ZERO);
    if claim.epoch <= current {
        return Err(ManifestError::Fenced { current });
    }
    let mut raw = Vec::with_capacity(12);
    raw.extend_from_slice(&claim.start.to_be_bytes());
    raw.extend_from_slice(&claim.end.to_be_bytes());
    raw.extend_from_slice(&claim.epoch.encode());
    kv.put(&claim_key(&claim.ns), &raw);
    Ok(())
}

fn migration_key(ns: &[u8], slot: u16) -> Vec<u8> {
    // prefix | ns_len(1) | ns | slot(2 BE) — length-prefixed ns so scanning
    // one namespace's migrations is an unambiguous prefix.
    let mut k = MIGRATION_KEY_PREFIX.to_vec();
    k.push(ns.len() as u8);
    k.extend_from_slice(ns);
    k.extend_from_slice(&slot.to_be_bytes());
    k
}

fn migration_ns_prefix(ns: &[u8]) -> Vec<u8> {
    let mut k = MIGRATION_KEY_PREFIX.to_vec();
    k.push(ns.len() as u8);
    k.extend_from_slice(ns);
    k
}

fn decode_migration(ns: &[u8], slot: u16, raw: &[u8]) -> Option<MigrationRecord> {
    // phase(1) | epoch(8) | peer(rest, UTF-8)
    if raw.len() < 9 {
        return None;
    }
    let phase = match raw[0] {
        1 => MigrationPhase::Importing,
        2 => MigrationPhase::Migrating,
        3 => MigrationPhase::Moved,
        4 => MigrationPhase::Aborted,
        _ => return None,
    };
    Some(MigrationRecord {
        ns: ns.to_vec(),
        slot,
        phase,
        epoch: Epoch::decode(&raw[1..9])?,
        peer: String::from_utf8(raw[9..].to_vec()).ok()?,
    })
}

pub fn read_migration(kv: &dyn Kv, ns: &[u8], slot: u16) -> Option<MigrationRecord> {
    let raw = kv.get(&migration_key(ns, slot))?;
    decode_migration(ns, slot, &raw)
}

/// The slot's migration record, or why it cannot be had (BUG-0287):
/// `Ok(None)` only when none is stored. A record the engine could not read
/// used to be no record, so a node that had handed a slot off served it
/// again, and took writes its new owner never saw.
pub fn read_migration_checked(
    kv: &dyn Kv,
    ns: &[u8],
    slot: u16,
) -> Result<Option<MigrationRecord>, ManifestError> {
    match checked_get(kv, &migration_key(ns, slot))? {
        None => Ok(None),
        Some(raw) => decode_migration(ns, slot, &raw)
            .map(Some)
            .ok_or(ManifestError::Corrupt),
    }
}

/// Fenced migration write: a record must carry a STRICTLY greater epoch than
/// any stored record for this (ns, slot). Two controllers racing to start or
/// advance the same slot's move cannot both win — the loser is fenced, same
/// rule as roles and claims.
pub fn set_migration(kv: &dyn Kv, rec: &MigrationRecord) -> Result<(), ManifestError> {
    let current = read_migration_checked(kv, &rec.ns, rec.slot)?
        .map(|r| r.epoch)
        .unwrap_or(Epoch::ZERO);
    if rec.epoch <= current {
        return Err(ManifestError::Fenced { current });
    }
    let mut raw = Vec::with_capacity(9 + rec.peer.len());
    raw.push(rec.phase as u8);
    raw.extend_from_slice(&rec.epoch.encode());
    raw.extend_from_slice(rec.peer.as_bytes());
    kv.put(&migration_key(&rec.ns, rec.slot), &raw);
    Ok(())
}

/// Clear the record — the move completed (cutover done) or rolled back. Not
/// epoch-fenced: clearing is idempotent and only ever removes THIS node's
/// own in-flight marker once the move is resolved.
pub fn clear_migration(kv: &dyn Kv, ns: &[u8], slot: u16) {
    kv.delete(&migration_key(ns, slot));
}

/// Every in-flight migration record for a namespace — what a recovering
/// controller enumerates to resume or roll back moves after an interruption.
pub fn scan_migrations(kv: &dyn Kv, ns: &[u8]) -> Vec<MigrationRecord> {
    let prefix = migration_ns_prefix(ns);
    kv.scan_prefix(&prefix)
        .into_iter()
        .filter_map(|(k, v)| {
            // slot = the trailing 2 bytes of the key.
            let slot = u16::from_be_bytes(k.get(k.len() - 2..)?.try_into().ok()?);
            decode_migration(ns, slot, &v)
        })
        .collect()
}

/// Every migration record across ALL namespaces — what boot-time gating,
/// FLINTMIGRATIONS, and per-slot ownership sweeps enumerate in a
/// multi-tenant node. Key layout: prefix | ns_len(1) | ns | slot(2 BE).
pub fn scan_all_migrations(kv: &dyn Kv) -> Vec<MigrationRecord> {
    kv.scan_prefix(MIGRATION_KEY_PREFIX)
        .into_iter()
        .filter_map(|(k, v)| decode_migration_row(&k, &v))
        .collect()
}

fn decode_migration_row(k: &[u8], v: &[u8]) -> Option<MigrationRecord> {
    let rest = k.get(MIGRATION_KEY_PREFIX.len()..)?;
    let ns_len = *rest.first()? as usize;
    let ns = rest.get(1..1 + ns_len)?;
    let slot = u16::from_be_bytes(rest.get(1 + ns_len..1 + ns_len + 2)?.try_into().ok()?);
    decode_migration(ns, slot, v)
}

/// Every migration record, or why they cannot all be had (BUG-0287). The
/// scan stops at a block the engine cannot read, so the unchecked one
/// answered a short list, and an empty one turned the node's slot gate off:
/// a node that had handed slots off served them all again.
pub fn scan_all_migrations_checked(kv: &dyn Kv) -> Result<Vec<MigrationRecord>, ManifestError> {
    let engine = crate::watch_engine();
    let rows = kv.scan_prefix(MIGRATION_KEY_PREFIX);
    if let Some(fault) = engine.fault() {
        return Err(ManifestError::Unreadable(fault.to_string()));
    }
    rows.iter()
        .map(|(k, v)| decode_migration_row(k, v).ok_or(ManifestError::Corrupt))
        .collect()
}

/// Where a promotion branched the timeline: the new master's applied
/// sequence at the instant it claimed the role. A rejoining ex-master may
/// resume incrementally from any state at seq <= this fence; past it, its
/// copy carries writes the surviving branch never had, and only a re-seed
/// can continue it (#187 — before this existed, every rejoin was a full
/// re-seed, and the widowed master shed writes for the whole transfer).
///
/// System rows, so they never ride the replication stream — but checkpoints
/// copy them, so a full sync or rewind hands the seeded node the seeder's
/// accumulated history. An INCREMENTAL rejoin does not, which is why the
/// row cannot be trusted merely for sitting above the asker's epoch: on a
/// pair with a third member, a node can be promoted having never witnessed
/// the promotion before it, and its own row is denominated in the sequence
/// space of the master it was tailing, not the asker's (BUG-0075 — measured
/// as an ex-master rewinding onto a bound from a dead peer's space and
/// serving writes the surviving branch never had).
///
/// So each row records WHICH lineage its seq is in, and a bound is returned
/// only to an asker from that exact lineage. Two-member pairs are unchanged:
/// the surviving peer tailed the dying master, so the row it writes names
/// that master's epoch and every legitimate rejoin still matches. A gap in
/// the chain now costs a re-seed instead of divergence.
pub const PROMO_FENCE_KEY_PREFIX: &[u8] = b"\x00flint\x00promofence\x00";

fn promo_fence_key(epoch: Epoch) -> Vec<u8> {
    let mut k = PROMO_FENCE_KEY_PREFIX.to_vec();
    k.extend_from_slice(&epoch.encode());
    k
}

/// Record "the timeline branched at `seq`" for the promotion that claimed
/// `epoch`. Written by the promoting node BEFORE it opens for writes;
/// idempotent, last-write-wins (a re-recorded fence for the same epoch can
/// only come from the same promotion replayed).
pub fn record_promo_fence(kv: &dyn Kv, epoch: Epoch, supersedes: Epoch, seq: u64) {
    let mut value = seq.to_be_bytes().to_vec();
    value.extend_from_slice(&supersedes.encode());
    kv.put(&promo_fence_key(epoch), &value);
}

/// The answer to "may a copy from epoch `since` resume from seq S?".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FenceBound {
    /// Safe iff S <= this seq: the branch point at which `since`'s lineage
    /// was superseded, in `since`'s own sequence space. Selected by the
    /// lineage the row NAMES, never by position alone — each promotion
    /// switches to the promoted node's sequence space, so seqs from rows
    /// naming different lineages are not comparable numbers.
    Bound(u64),
    /// No promotion recorded after `since` on this node. The caller decides:
    /// for a node whose own claim epoch is <= `since` this means "never
    /// superseded"; for one whose claim is newer it means the history is
    /// incomplete (pre-fence-era promotions) and the only safe answer is a
    /// full re-seed.
    Unfenced,
}

/// The branch point of the smallest recorded epoch strictly after `since` —
/// the promotion that superseded that lineage, in that lineage's own
/// sequence space. See PROMO_FENCE_KEY_PREFIX for why local rows suffice on
/// the current master of a two-member pair.
pub fn promo_fence_bound(kv: &dyn Kv, since: Epoch) -> FenceBound {
    let mut bound: Option<u64> = None;
    for (k, v) in kv.scan_prefix(PROMO_FENCE_KEY_PREFIX) {
        let Some(epoch) = Epoch::decode(&k[PROMO_FENCE_KEY_PREFIX.len()..]) else {
            continue;
        };
        if epoch <= since {
            continue;
        }
        // Rows written before BUG-0075 name no lineage, so nothing here can
        // establish which space their seq is in. Skipping them costs one
        // re-seed per promotion that straddles the upgrade; trusting them
        // costs the divergence they were written before anyone knew about.
        let (Some(seq), Some(supersedes)) = (
            v.get(..8)
                .and_then(|raw| raw.try_into().ok())
                .map(u64::from_be_bytes),
            v.get(8..16).and_then(Epoch::decode),
        ) else {
            continue;
        };
        // The row's seq is in `supersedes`'s space. Any other row is a
        // number about someone else's timeline.
        if supersedes != since {
            continue;
        }
        // Rows naming the same lineage ARE comparable, so the earliest
        // branch point is the safe one to hand out.
        bound = Some(bound.map_or(seq, |b: u64| b.min(seq)));
    }
    bound.map_or(FenceBound::Unfenced, FenceBound::Bound)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemKv;

    #[test]
    fn promo_fence_bound_answers_only_the_lineage_the_row_names() {
        let kv = MemKv::new();
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        assert_eq!(promo_fence_bound(&kv, e(0, 1)), FenceBound::Unfenced);
        // A chain each of whose promotions witnessed the one before it.
        record_promo_fence(&kv, e(0, 2), e(0, 1), 100);
        record_promo_fence(&kv, e(0, 4), e(0, 2), 900);
        // A LATER promotion with a numerically SMALLER seq: legal, because
        // every promotion switches to the promoted node's own sequence
        // space, so a bare min over seqs would wrongly select this one.
        record_promo_fence(&kv, e(1, 1), e(0, 4), 50);
        assert_eq!(promo_fence_bound(&kv, e(0, 1)), FenceBound::Bound(100));
        assert_eq!(promo_fence_bound(&kv, e(0, 2)), FenceBound::Bound(900));
        assert_eq!(promo_fence_bound(&kv, e(0, 4)), FenceBound::Bound(50));
        // From (1,1): nothing recorded after it.
        assert_eq!(promo_fence_bound(&kv, e(1, 1)), FenceBound::Unfenced);
        // From (0,3): rows sit above it, but none NAMES it. Position alone
        // used to be enough here and it returned 900 — a number in (0,2)'s
        // space, handed to a copy from (0,3).
        assert_eq!(promo_fence_bound(&kv, e(0, 3)), FenceBound::Unfenced);
    }

    #[test]
    fn bug_0075_a_row_that_skipped_a_promotion_vouches_for_nobody() {
        // The three-member gap, in miniature: C is promoted having tailed B
        // incrementally, so it never received B's row for (0,2) and holds
        // only its own — whose seq is a position in B's stream. A copy from
        // A's epoch (0,1) must not be measured against it.
        let kv = MemKv::new();
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        record_promo_fence(&kv, e(0, 3), e(0, 2), 5406);
        assert_eq!(promo_fence_bound(&kv, e(0, 1)), FenceBound::Unfenced);
        // B, whose lineage the row does name, is still served: closing this
        // must not cost the two-member rejoin its incremental path.
        assert_eq!(promo_fence_bound(&kv, e(0, 2)), FenceBound::Bound(5406));
    }

    #[test]
    fn bug_0075_a_pre_upgrade_row_cannot_be_checked_so_it_does_not_vouch() {
        let kv = MemKv::new();
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        // The old encoding: seq alone, no lineage.
        kv.put(&promo_fence_key(e(0, 2)), &100u64.to_be_bytes());
        assert_eq!(promo_fence_bound(&kv, e(0, 1)), FenceBound::Unfenced);
    }

    #[test]
    fn epoch_ordering_is_lexicographic() {
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        assert!(e(0, 1) > Epoch::ZERO);
        assert!(e(0, 2) > e(0, 1));
        assert!(e(1, 0) > e(0, 999), "generation dominates counter");
        assert!(e(2, 0) > e(1, u32::MAX));
        assert_eq!(Epoch::decode(&e(3, 7).encode()), Some(e(3, 7)));
    }

    #[test]
    fn role_fencing_rejects_stale_and_equal_epochs() {
        let kv = MemKv::new();
        assert_eq!(read_role(&kv), None);
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        set_role(
            &kv,
            RoleClaim {
                role: Role::Replica,
                epoch: e(0, 1),
            },
        )
        .expect("first claim");
        // Equal epoch: fenced.
        assert_eq!(
            set_role(
                &kv,
                RoleClaim {
                    role: Role::Master,
                    epoch: e(0, 1)
                }
            ),
            Err(ManifestError::Fenced { current: e(0, 1) })
        );
        // Lower epoch: fenced.
        assert_eq!(
            set_role(
                &kv,
                RoleClaim {
                    role: Role::Master,
                    epoch: Epoch::ZERO
                }
            ),
            Err(ManifestError::Fenced { current: e(0, 1) })
        );
        // Strictly greater: accepted; the promotion is durable.
        set_role(
            &kv,
            RoleClaim {
                role: Role::Master,
                epoch: e(0, 2),
            },
        )
        .expect("promotion");
        assert_eq!(
            read_role(&kv),
            Some(RoleClaim {
                role: Role::Master,
                epoch: e(0, 2)
            })
        );
        // Zero epoch can never be written (must exceed ZERO).
        let fresh = MemKv::new();
        assert!(matches!(
            set_role(
                &fresh,
                RoleClaim {
                    role: Role::Master,
                    epoch: Epoch::ZERO
                }
            ),
            Err(ManifestError::Fenced { .. })
        ));
    }

    #[test]
    fn force_role_overwrites_for_bootstrap() {
        let kv = MemKv::new();
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        // Simulates a replica seeded from a master checkpoint: the copied
        // role says Master (0,5); the seeded node reasserts Replica at the
        // same epoch, and future promotion still requires exceeding it.
        set_role(
            &kv,
            RoleClaim {
                role: Role::Master,
                epoch: e(0, 5),
            },
        )
        .expect("copied role");
        force_role(
            &kv,
            RoleClaim {
                role: Role::Replica,
                epoch: e(0, 5),
            },
        );
        assert_eq!(
            read_role(&kv),
            Some(RoleClaim {
                role: Role::Replica,
                epoch: e(0, 5)
            })
        );
        assert!(matches!(
            set_role(
                &kv,
                RoleClaim {
                    role: Role::Master,
                    epoch: e(0, 5)
                }
            ),
            Err(ManifestError::Fenced { .. })
        ));
        set_role(
            &kv,
            RoleClaim {
                role: Role::Master,
                epoch: e(0, 6),
            },
        )
        .expect("promotion above copied epoch");
    }

    #[test]
    fn slot_claims_roundtrip_with_fencing() {
        let kv = MemKv::new();
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        let claim = SlotClaim {
            ns: b"0".to_vec(),
            start: 0,
            end: 16383,
            epoch: e(0, 1),
        };
        set_claim(&kv, &claim).expect("first claim");
        assert_eq!(read_claim(&kv, b"0"), Some(claim.clone()));
        // Shrinking the range requires a higher epoch.
        let shrunk = SlotClaim {
            start: 0,
            end: 8191,
            epoch: e(0, 1),
            ..claim.clone()
        };
        assert!(matches!(
            set_claim(&kv, &shrunk),
            Err(ManifestError::Fenced { .. })
        ));
        let shrunk_ok = SlotClaim {
            epoch: e(1, 0),
            ..shrunk
        };
        set_claim(&kv, &shrunk_ok).expect("re-claim at higher epoch");
        assert_eq!(read_claim(&kv, b"0").expect("claim").end, 8191);
        // Claims are per-namespace.
        assert_eq!(read_claim(&kv, b"other"), None);
    }

    #[test]
    fn migration_records_roundtrip_and_fence() {
        let kv = MemKv::new();
        let e = |g, c| Epoch {
            generation: g,
            counter: c,
        };
        assert_eq!(read_migration(&kv, b"0", 13624), None);

        // Destination marks the slot Importing at the move's slot-epoch.
        let importing = MigrationRecord {
            ns: b"0".to_vec(),
            slot: 13624,
            phase: MigrationPhase::Importing,
            peer: "127.0.0.1:6530".into(),
            epoch: e(0, 5),
        };
        set_migration(&kv, &importing).expect("first record");
        assert_eq!(read_migration(&kv, b"0", 13624), Some(importing.clone()));

        // Equal epoch is fenced — two controllers cannot both start the move.
        let dup = MigrationRecord {
            peer: "127.0.0.1:9999".into(),
            ..importing.clone()
        };
        assert_eq!(
            set_migration(&kv, &dup),
            Err(ManifestError::Fenced { current: e(0, 5) })
        );
        // Lower epoch is fenced.
        let stale = MigrationRecord {
            epoch: e(0, 1),
            ..importing.clone()
        };
        assert!(matches!(
            set_migration(&kv, &stale),
            Err(ManifestError::Fenced { .. })
        ));
        // Strictly greater advances it (e.g. a re-planned move).
        let advanced = MigrationRecord {
            phase: MigrationPhase::Migrating,
            epoch: e(0, 6),
            ..importing.clone()
        };
        set_migration(&kv, &advanced).expect("advance at higher epoch");
        assert_eq!(
            read_migration(&kv, b"0", 13624).map(|r| (r.phase, r.epoch)),
            Some((MigrationPhase::Migrating, e(0, 6)))
        );
    }

    #[test]
    fn migration_clear_removes_the_record() {
        let kv = MemKv::new();
        let rec = MigrationRecord {
            ns: b"0".to_vec(),
            slot: 42,
            phase: MigrationPhase::Importing,
            peer: "h:1".into(),
            epoch: Epoch {
                generation: 0,
                counter: 1,
            },
        };
        set_migration(&kv, &rec).expect("set migration");
        assert!(read_migration(&kv, b"0", 42).is_some());
        clear_migration(&kv, b"0", 42);
        assert_eq!(read_migration(&kv, b"0", 42), None);
    }

    #[test]
    fn scan_migrations_enumerates_all_inflight_for_recovery() {
        let kv = MemKv::new();
        let ep = Epoch {
            generation: 0,
            counter: 3,
        };
        for slot in [7u16, 300, 16000] {
            set_migration(
                &kv,
                &MigrationRecord {
                    ns: b"0".to_vec(),
                    slot,
                    phase: MigrationPhase::Importing,
                    peer: format!("h:{slot}"),
                    epoch: ep,
                },
            )
            .expect("set migration");
        }
        // A record in another namespace must not show up.
        set_migration(
            &kv,
            &MigrationRecord {
                ns: b"other".to_vec(),
                slot: 7,
                phase: MigrationPhase::Migrating,
                peer: "x:1".into(),
                epoch: ep,
            },
        )
        .expect("set other-ns migration");

        let mut found: Vec<u16> = scan_migrations(&kv, b"0")
            .into_iter()
            .map(|r| r.slot)
            .collect();
        found.sort_unstable();
        assert_eq!(found, vec![7, 300, 16000]);
        assert_eq!(scan_migrations(&kv, b"other").len(), 1);

        // The all-namespaces scan sees every record with its ns intact.
        let mut all: Vec<(Vec<u8>, u16)> = scan_all_migrations(&kv)
            .into_iter()
            .map(|r| (r.ns, r.slot))
            .collect();
        all.sort();
        assert_eq!(
            all,
            vec![
                (b"0".to_vec(), 7),
                (b"0".to_vec(), 300),
                (b"0".to_vec(), 16000),
                (b"other".to_vec(), 7),
            ]
        );
    }

    #[test]
    fn slot_ownership_reflects_base_claim_and_overrides() {
        let kv = MemKv::new();
        let ep = Epoch {
            generation: 0,
            counter: 2,
        };
        let base = SlotClaim {
            ns: b"0".to_vec(),
            start: 0,
            end: 16383,
            epoch: Epoch {
                generation: 0,
                counter: 1,
            },
        };

        // No override: the base range owns everything.
        assert_eq!(slot_ownership(&kv, b"0", 100, &base), SlotOwnership::Owned);

        // Source mid-move still owns (serves until the flip).
        set_migration(
            &kv,
            &MigrationRecord {
                ns: b"0".to_vec(),
                slot: 100,
                phase: MigrationPhase::Migrating,
                peer: "dst:1".into(),
                epoch: ep,
            },
        )
        .expect("migrating");
        assert_eq!(slot_ownership(&kv, b"0", 100, &base), SlotOwnership::Owned);

        // After cutover the source is Moved: redirect to the destination.
        set_migration(
            &kv,
            &MigrationRecord {
                ns: b"0".to_vec(),
                slot: 100,
                phase: MigrationPhase::Moved,
                peer: "dst:1".into(),
                epoch: Epoch {
                    generation: 0,
                    counter: 3,
                },
            },
        )
        .expect("moved");
        assert_eq!(
            slot_ownership(&kv, b"0", 100, &base),
            SlotOwnership::MovedTo("dst:1".into())
        );

        // The destination mid-import does not own it: redirect to the source.
        let kv2 = MemKv::new();
        set_migration(
            &kv2,
            &MigrationRecord {
                ns: b"0".to_vec(),
                slot: 100,
                phase: MigrationPhase::Importing,
                peer: "src:1".into(),
                epoch: ep,
            },
        )
        .expect("importing");
        assert_eq!(
            slot_ownership(&kv2, b"0", 100, &base),
            SlotOwnership::MovedTo("src:1".into())
        );

        // Outside the base range: not this node's slot at all.
        let narrow = SlotClaim {
            end: 8191,
            ..base.clone()
        };
        assert_eq!(
            slot_ownership(&kv, b"0", 9000, &narrow),
            SlotOwnership::NotInRange
        );

        assert!(MigrationPhase::Importing.is_inflight());
        assert!(!MigrationPhase::Moved.is_inflight());
    }
}
