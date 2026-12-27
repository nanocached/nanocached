use crate::key::Key;
use bytes::Bytes;
use lru::LruCache;
use nanocached::infra::constant_time_eq;
use rustc_hash::FxHashMap;
use std::cmp::Reverse;
use std::collections::hash_map::RandomState;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

/// Caps how many entries a single `sweep` call removes. Scanning for
/// expired/marked entries is cheap even over a large cache (~4ms/1M
/// entries, measured), but each removal itself is not (~500ns/entry,
/// measured — `LruCache::pop` unlinks from both a hash map and a linked
/// list) — sweeping hundreds of thousands of entries in one call has been
/// measured to take 100ms+, which would stall every other command queued
/// behind it on the single-threaded cache actor for that long. Chunking
/// removals lets client commands interleave between `sweep` calls instead.
pub(crate) const SWEEP_BUDGET: usize = 2_000;

/// Added to `used_bytes` per stored entry, on top of its key+value bytes,
/// for the `HashMap` bucket, the intrusive LRU list node and the
/// allocator's share that `LruCache` costs per entry — invisible to plain
/// key+value accounting, but real RSS a small-value workload pays for
/// every entry. Measured on the shipped container image (Linux, the
/// image's allocator): RSS minus an empty node's, per entry, minus the
/// key and value bytes, was 168 B at 1.5M entries and 178 B at 2.1M
/// (just past a table doubling, the costliest point of the resize
/// cycle); the constant takes the larger figure, so a node filled with
/// tiny entries stays at about its `--max-memory` in RSS instead of 1.6×
/// it. If the allocator or the map changes, re-measure here.
pub(crate) const ENTRY_OVERHEAD_BYTES: usize = 180;

/// What a `migrated` mark costs beyond the key bytes it duplicates: the
/// `Bytes` handle in the namespace's `migrated` map (32 B) and the handle
/// of the join it belongs to (8 B), the map's slot and control byte at its
/// worst load after a resize (about 2× the two), and the heap header of the
/// copied name — about 96 B, from the
/// struct sizes rather than measured. Only the key is copied into a mark
/// (the namespace's name is stored once, whatever is marked under it), so
/// this and the key's own length are all a mark is charged.
pub(crate) const MARK_OVERHEAD_BYTES: usize = 96;

/// Issue #2473: whether discovery has confirmed the join whose handoff
/// marked a copy dead, shared by all of that join's marks. Until then the
/// node goes on serving the key, or gets it back if the join is abandoned,
/// so the copy is its current one; afterwards writes go past it.
#[derive(Clone, Debug, Default)]
pub struct JoinMarks(Arc<AtomicBool>);

impl JoinMarks {
    pub fn release(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    fn released(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl PartialEq for JoinMarks {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for JoinMarks {}

/// Issue #1259: values smaller than this are hashed on every digest
/// condition (`k`/`x`) instead of having their digest kept: hashing 4 KiB
/// takes a few microseconds, and the kept digest costs
/// `DIGEST_OVERHEAD_BYTES` plus a copy of the key, a visible share of a
/// small entry.
const DIGEST_CACHE_MIN_VALUE_BYTES: usize = 4096;

/// What a kept digest costs beyond the key bytes it copies: the slot in the
/// namespace's `digests` map (a `Bytes` handle, 32 B, and the 16-byte
/// digest, at up to twice that at the map's worst load after a resize) and
/// the heap header of the copied name — about 112 B from the struct sizes,
/// rounded up, as `MARK_OVERHEAD_BYTES` is.
const DIGEST_OVERHEAD_BYTES: usize = 128;

#[cfg(test)]
thread_local! {
    /// How many times `content_digest` ran on this thread, for the tests
    /// that pin when a digest is kept rather than recomputed.
    static DIGESTS_COMPUTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct Entry {
    value: Bytes,
    expires_at: Option<Instant>,
    /// `Cache::clock` at this entry's last `set`/`get` — what orders the
    /// per-namespace LRU tails against each other for eviction (see
    /// `evict_one`).
    last_used: u64,
}

/// One namespace's entries (issue #105). Keyed with the std default
/// `RandomState` (SipHash, seeded randomly per process) rather than a
/// fast fixed hasher like FxHash: cache keys are fully attacker-controlled,
/// and a non-randomized hash lets a client precompute colliding keys
/// offline and degrade every lookup to O(n) — a hash-flooding
/// CPU-exhaustion DoS. This is the same reason std's HashMap defaults to
/// SipHash.
type Entries = LruCache<Bytes, Entry, RandomState>;

/// Headroom before `Cache::tails` is rebuilt: it is rebuilt when it holds
/// more than twice the live namespaces plus this many items.
const TAILS_SLACK: usize = 64;

/// Charged to `Cache::used_bytes` once per live *non-default* namespace,
/// on top of the namespace name's own length: the slot, the index entry
/// and the `LruCache`'s own allocations, invisible to per-entry
/// accounting. Without it a stream of `s`/`o` frames naming fresh large
/// namespaces (a name may be ~1 MiB) with a 1-byte key and value was
/// accounted ~102 bytes apiece while RSS grew by the whole name, so
/// `--max-memory` never evicted. A rough, documented estimate like
/// `ENTRY_OVERHEAD_BYTES`: measured on the shipped image as 750 B per
/// namespace beyond its name and its entries (RSS per namespace minus
/// an entry's share was 830 B at 400k namespaces and 930 B at 600k,
/// past a doubling of the namespace maps; the constant takes the larger
/// figure, minus the one entry each measured namespace held), so a node
/// filled with tiny namespaces stays at about its `--max-memory` in RSS
/// instead of 2.3× it. The default (empty) namespace is a single
/// process-lifetime sub-map nobody can multiply, so it is not charged.
pub(crate) const NAMESPACE_OVERHEAD_BYTES: usize = 750;

/// What a live namespace named `name` costs `Cache::used_bytes`.
fn name_charge(name: &[u8]) -> usize {
    if name.is_empty() {
        0
    } else {
        name.len() + NAMESPACE_OVERHEAD_BYTES
    }
}

/// One namespace's sub-map plus its own byte accounting, so `clear`
/// (issue #106) can remove the whole thing and credit `Cache::used_bytes`
/// without walking the entries, and hand the map to `free_off_thread`.
struct Namespace {
    /// The namespace's own allocation (never a slice of a request frame,
    /// issue #406). Shared with the `Cache::namespaces` index key by a
    /// refcount bump, so the name is stored — and charged — once.
    name: Bytes,
    entries: Entries,
    /// This namespace's share of `Cache::used_bytes`: key + value +
    /// `ENTRY_OVERHEAD_BYTES` per entry, plus the duplicate key bytes and
    /// `MARK_OVERHEAD_BYTES` of any of this namespace's entries currently
    /// `migrated`-marked
    /// (`mark_migrated`/`clear_migrated_mark` credit/debit this alongside
    /// the global `Cache::used_bytes`, so the per-namespace rows stay
    /// consistent with the total mid-migration — see `mark_migrated`'s
    /// own doc comment). Excludes the name charge (`name_charge`), so
    /// `--namespace-budget` semantics are unchanged.
    used_bytes: usize,
    /// Issue #127: this namespace's `--namespace-budget`, resolved once at
    /// creation (budgets never change after construction) so the
    /// per-write budget check needs no lookup keyed by the name.
    budget: Option<usize>,
    /// This namespace's entries handed off during a staged join, by key
    /// name, awaiting `sweep`. Kept per namespace rather than in one
    /// global `HashSet<Key>` so no mark lookup ever hashes the (up to
    /// ~1 MiB) namespace name.
    migrated: HashMap<Bytes, JoinMarks, RandomState>,
    /// Issue #1259: the `content_digest` of this namespace's large values
    /// (`DIGEST_CACHE_MIN_VALUE_BYTES` and up) that a digest condition has
    /// asked about, by key name, so a `k`/`x` against a value of up to 1 MiB
    /// does not hash all of it again on the cache actor every time. Kept
    /// only while the value it describes is: `release_digest` drops it
    /// wherever `release_mark` runs — a write, a removal, an eviction — and
    /// the namespace's `used_bytes` is charged for it (`digest_charge`),
    /// so `clear` and the namespace budget see it too.
    digests: HashMap<Bytes, [u8; 16], RandomState>,
}

/// A removed map holding at least this many entries is freed on a thread
/// of its own (`free_off_thread`) rather than on the cache actor. Below
/// it, freeing inline is a fraction of a millisecond — less than a thread
/// costs to start.
const OFF_THREAD_FREE_MIN_ENTRIES: usize = 4096;

/// Test-only: how many maps `free_off_thread` handed to a thread.
#[cfg(test)]
static OFF_THREAD_FREES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Frees what `clear`/`clear_all` removed. Dropping an `LruCache` frees
/// every entry, so the time is linear in their number — 3,000,000 small
/// ones took 0.9 s, during which the single cache actor answered nothing
/// to anyone (issue #702). A map of `OFF_THREAD_FREE_MIN_ENTRIES` or more
/// entries is therefore moved to a short-lived thread and freed there;
/// the actor returns at once. `Cache::used_bytes` was credited when the
/// map was removed, before its memory is actually returned, so for the
/// moments the free takes the process can sit above its memory limit by
/// the amount just dropped — a burst of writes landing in exactly that
/// window is the price of not stalling every reader. A map too small to
/// be worth a thread, or one the OS will not start a thread for (the
/// closure, and the map with it, is dropped right here in that case),
/// is freed inline as before.
fn free_off_thread<T: Send + 'static>(dropped: T, entries: usize) {
    if entries < OFF_THREAD_FREE_MIN_ENTRIES {
        return;
    }
    let spawned = std::thread::Builder::new()
        .name("nanocached-clear-free".to_string())
        .spawn(move || drop(dropped));
    #[cfg(test)]
    if spawned.is_ok() {
        OFF_THREAD_FREES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    drop(spawned);
}

impl Namespace {
    fn new(name: Bytes, budget: Option<usize>) -> Self {
        Self {
            name,
            entries: LruCache::unbounded_with_hasher(RandomState::new()),
            used_bytes: 0,
            budget,
            migrated: HashMap::with_hasher(RandomState::new()),
            digests: HashMap::with_hasher(RandomState::new()),
        }
    }
}

/// Issue #124: `Cache::stats`'s snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheStats {
    /// Live namespaces (those holding at least one entry), whether or not
    /// each has a row in `namespaces`.
    pub namespace_count: usize,
    pub used_bytes: usize,
    pub max_memory_bytes: usize,
    pub entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub sets: u64,
    pub deletes: u64,
    pub evictions: u64,
    pub expirations: u64,
    /// Issue #129: successful `INCR` operations (a stored value that
    /// wasn't INCR's decimal-ASCII grammar, or an overflowing `delta`,
    /// isn't counted here — see `Cache::incr`).
    pub incrs: u64,
    /// Issue #141: successful `k` (compare-and-set) writes. A mismatched
    /// condition isn't counted here — see `Cache::cas_set`.
    pub cas_sets: u64,
    /// Issue #141: successful `x` (compare-and-delete) removals. A
    /// mismatched or absent key isn't counted here — see
    /// `Cache::cas_delete`.
    pub cas_deletes: u64,
    /// Touches handled, plain and `G`, whether the key was there or not:
    /// one per `t` frame and one per key of a `y` frame. A forward of a
    /// touch during a join or a decommission travels as a handoff set and
    /// is not counted — see `Cache::touch`.
    pub touches: u64,
    /// The touches counted in `touches` that found no live entry. A `G`
    /// one is also in `misses`, as for `g`; a plain one only here.
    pub touch_misses: u64,
    /// Largest first; one row per live namespace.
    pub namespaces: Vec<NamespaceStats>,
}

/// Issue #124: one namespace's share, as `Cache::stats` reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceStats {
    pub namespace: Bytes,
    pub entries: usize,
    pub used_bytes: usize,
    /// Issue #127: this namespace's `--namespace-budget`, if one is set.
    pub budget_bytes: Option<usize>,
}

/// How long a handoff delete (`u`) keeps a later put-if-absent handoff
/// (`U … A`) of the same key out — see `Cache::handoff_delete`. Longer
/// than any join transfer or re-replication pass that could still be
/// carrying the key as it was before the delete.
pub const HANDOFF_TOMBSTONE_TTL: Duration = Duration::from_secs(120);

/// At most this many handoff tombstones are kept; past it the oldest
/// goes first. Each is charged to `used_bytes` like a `migrated` mark.
const MAX_HANDOFF_TOMBSTONES: usize = 65_536;

/// The tombstones' charges together are kept to at most
/// `max_memory_bytes / TOMBSTONE_MEMORY_SHARE`; past it the oldest goes
/// first, as for the count. Eviction removes entries only, so without it
/// a burst of handoff deletes of large keys (up to the 1 MiB frame each)
/// pushed `used_bytes` far past `--max-memory` and the next stores evicted
/// the live set for the tombstones' two minutes (issue #2044). An eighth
/// leaves the live set at least seven eighths of the budget and, at the
/// default 256 MiB, keeps all 65,536 tombstones for keys up to about
/// 260 B, so the count, not the bytes, stays the bound for ordinary keys
/// there; a smaller `--max-memory` keeps proportionally fewer.
const TOMBSTONE_MEMORY_SHARE: usize = 8;

/// What a `migrated` mark for the key `name` is charged — see
/// `MARK_OVERHEAD_BYTES`.
fn mark_charge(name: &[u8]) -> usize {
    name.len() + MARK_OVERHEAD_BYTES
}

/// What a kept digest for the key `name` is charged — see
/// `DIGEST_OVERHEAD_BYTES`.
fn digest_charge(name: &[u8]) -> usize {
    name.len() + DIGEST_OVERHEAD_BYTES
}

/// What a tombstone costs beyond the key bytes it copies (both the
/// namespace and the name, separately): its slot in `handoff_tombstones`
/// (a `Key` of two `Bytes` handles, 64 B, and an `Instant`, 16 B, at up to
/// twice that at the map's worst load after a resize), its item in
/// `tombstone_order` (the same 80 B) and the heap headers of the two
/// copies — about 250 B, from the struct sizes rather than measured, as
/// `MARK_OVERHEAD_BYTES` is. Issue #1179: without it a full set of 65,536
/// tombstones held about 16 MiB that `--max-memory` did not count.
const TOMBSTONE_OVERHEAD_BYTES: usize = 250;

/// What a tombstone is charged: the key it copies plus
/// `TOMBSTONE_OVERHEAD_BYTES`, as a mark is charged by `mark_charge`.
fn tombstone_bytes(key: &Key) -> usize {
    key.namespace.len() + key.name.len() + TOMBSTONE_OVERHEAD_BYTES
}

pub struct Cache {
    /// Index from namespace name to its slot in `slots`. One sub-map per
    /// namespace — the default namespace lives under the empty key (issue
    /// #105). A sub-map exists exactly while it holds at least one entry,
    /// so the per-eviction scan over namespaces (`evict_one`) is bounded
    /// by the number of *live* namespaces, and `CLEAR <ns>` (issue #106)
    /// is a single O(1) sub-map drop. Same `RandomState` reasoning as
    /// `Entries`: namespace names are attacker-controlled too.
    ///
    /// Namespaces are addressed by slot index once resolved, because a
    /// name can be ~1 MiB and every lookup *by name* hashes and compares
    /// all of it: a multi-key frame (`m`/`o`) resolves its namespace once
    /// (`find_namespace`) and then works by index.
    namespaces: HashMap<Bytes, u64, RandomState>,
    /// Namespace storage, addressed by the ids in `namespaces`. Ids are
    /// handed out from `next_slot_id` and never reused, so an id held
    /// across a namespace's removal can only miss, never alias another
    /// namespace. Ids are sequential, not attacker-chosen, so a fast
    /// non-randomized hasher is safe here.
    slots: FxHashMap<u64, Namespace>,
    /// Which namespace holds the globally least-recently-used entry, so
    /// `evict_one` doesn't scan every namespace. A min-heap of
    /// `(last_used of a namespace's LRU entry, slot id)`, kept lazily.
    ///
    /// The invariant is that every live namespace has an item whose key is
    /// *no later than* its LRU entry's `last_used`. That is cheap to keep
    /// because a namespace's LRU entry only ever moves later: it leaves
    /// by being evicted, removed or promoted, and its successor was
    /// touched no earlier than it, since every write and read stamps the
    /// monotonic `clock` and promotes. So only a *new* namespace needs an
    /// item (key 0, "no later than anything"), and `evict_one` corrects a
    /// stale item when it surfaces: it re-pushes the real key instead of
    /// evicting. Items of dropped namespaces linger until they surface or
    /// until `ensure_namespace` rebuilds the heap (see `TAILS_SLACK`).
    tails: BinaryHeap<Reverse<(u64, u64)>>,
    next_slot_id: u64,
    /// The slot `find_namespace` resolved last. A lookup first checks
    /// whether the incoming name *is* that slot's own allocation (same
    /// pointer and length — only keys cloned out of this cache, such as
    /// `keys()`'s, can be), which makes the loops that walk those keys
    /// (migration, sweep) hash nothing.
    last_slot: std::cell::Cell<u64>,
    /// Total `migrated` marks across namespaces.
    marked: usize,
    entry_count: usize,
    used_bytes: usize,
    max_memory_bytes: usize,
    /// Ticks once per `set`/`get`; stamps `Entry::last_used`.
    clock: u64,
    /// Issue #127: per-namespace memory budgets (`--namespace-budget`).
    /// A budget is a *cap*, not a reservation: a namespace over its
    /// budget evicts from itself (its own LRU order) before the write
    /// returns, so a churny namespace can't grow past its cap and evict
    /// everyone else — but the global bound stays authoritative, and the
    /// global LRU (`evict_one`) still picks the overall-oldest entry
    /// regardless of budgets. Protecting a small, precious namespace is
    /// therefore done by capping the big churny ones, not by reserving
    /// for the small one. Keyed independently of `namespaces` — a budget
    /// outlives its (empty-and-dropped) sub-map.
    budgets: HashMap<Bytes, usize, RandomState>,
    /// Issue #124: operation counters, snapshotted by `stats()` for the
    /// metrics endpoint. Plain fields, not atomics — the cache actor is
    /// single-threaded. Issue #394: `U` handoff writes bypass these (see
    /// `handoff_set`), and since the staged-join migration moved to `U`
    /// as well (issue #266) every cluster-management transfer does, so
    /// `sets` counts client writes only — the exported HELP text says
    /// so.
    hits: u64,
    misses: u64,
    sets: u64,
    deletes: u64,
    /// Entries removed by the memory bound (`evict_one`).
    evictions: u64,
    /// Entries removed because their TTL had passed — lazily on access
    /// or proactively by the sweep. Migration-mark reclaims are internal
    /// bookkeeping and deliberately not counted here.
    expirations: u64,
    /// Issue #129: successful `INCR` operations — see `CacheStats::incrs`.
    incrs: u64,
    /// Issue #141: successful `k` writes — see `CacheStats::cas_sets`.
    cas_sets: u64,
    /// Issue #141: successful `x` removals — see `CacheStats::cas_deletes`.
    cas_deletes: u64,
    /// Touches handled — see `CacheStats::touches`.
    touches: u64,
    /// Touches that found no live entry — see `CacheStats::touch_misses`.
    touch_misses: u64,
    /// Expired/marked keys queued for removal by `sweep`, in
    /// `SWEEP_BUDGET`-sized bites. Refilled (by scanning the namespaces for
    /// expired keys and collecting their `migrated` marks) only once this drains empty,
    /// so an in-progress sweep pass isn't rescanned from scratch every
    /// call. Replaced by an empty deque once drained (issue #1280): the
    /// snapshot is transient, not a standing allocation.
    pending_removal: VecDeque<Key>,
    /// Issue #582: when the last `U` handoff write (`handoff_set` /
    /// `handoff_set_if_absent`) that arrived *ahead of its ring* landed.
    /// `reclaim_unowned` refuses to run while one is recent: a handoff is
    /// the one way a copy this node will own under a ring it has not
    /// adopted yet can arrive, and the ownership rings the pass is given
    /// cannot see that ring. Issue #601: a handoff write for a key this
    /// node already owns under its adopted ring is not such a copy — it is
    /// covered exactly as a client write under that ring is — and leaves
    /// this alone (the caller says which, see `handoff_set`).
    last_handoff_at: Option<Instant>,
    /// Keys a handoff delete (`u`) removed or found absent, each with when,
    /// so a put-if-absent handoff of the key that was read before that
    /// delete and lands after it cannot bring the key back (see
    /// `handoff_delete`). Global, not per namespace: a namespace is dropped
    /// with its last entry, which is exactly what the delete may have
    /// removed. Consulted only when non-empty, so a node that received no
    /// `u` pays nothing per handoff write.
    handoff_tombstones: HashMap<Key, Instant, RandomState>,
    /// The tombstones oldest first, for expiry and the cap. A key deleted
    /// again is queued again with its newer stamp; the older item is then
    /// stale and skipped when it surfaces.
    tombstone_order: VecDeque<(Instant, Key)>,
    /// The part of `used_bytes` that `handoff_tombstones` is charged: the
    /// sum of `tombstone_bytes` over its keys, held against
    /// `TOMBSTONE_MEMORY_SHARE`.
    tombstone_bytes: usize,
    /// Issue #594: how many handoff writes that arrived ahead of their
    /// ring (`handoff_set` / `handoff_set_if_absent` with `ahead_of_ring`)
    /// have landed since this cache was created. Reported by
    /// `reclaim_unowned` so the reclaim pass can tell that nothing a
    /// handoff could have brought in has arrived since the pass it last
    /// completed — and skip taking a key snapshot at all.
    handoff_writes: u64,
    /// Test-only: how many namespace lookups went by name (hash + compare
    /// of the whole name) — what a multi-key frame must do once, not per
    /// key.
    #[cfg(test)]
    name_lookups: std::cell::Cell<usize>,
}

impl Entry {
    fn is_expired_at(&self, now: Instant) -> bool {
        self.expires_at.is_some_and(|expires_at| expires_at <= now)
    }
}

/// `Cache::incr`'s outcome. `Value` carries the entry's remaining TTL
/// alongside the new value — never put on the wire (see
/// `Response::Incremented`), but needed by `src/server.rs`'s `Incr`
/// connection handler to forward the correct TTL to a migration/
/// decommission target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrResult {
    Value(i64, Option<Duration>),
    /// The key doesn't exist — never created by `incr` (unlike some
    /// memcached-alikes' optional "start from N"), and deliberately
    /// indistinguishable from a key eviction or TTL reclaimed: both are
    /// "no counter here right now" to the caller.
    NotFound,
    /// The key exists, but its stored value isn't INCR's canonical
    /// decimal-ASCII `i64` (see `parse_decimal_i64`), or applying `delta`
    /// would overflow `i64`. Distinct from `NotFound` so a caller (e.g.
    /// the Django adapter) can tell "no such key" from "wrong type" apart.
    NotNumeric,
}

/// Issue #141: `k`'s (and `x`'s) `<cond>` field, already decoded by
/// `command.rs`'s parser — `cache.rs` never sees the wire token, only the
/// decoded condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CasCondition {
    /// Wire `A`: succeeds only if the key is absent — including lazily
    /// expired, indistinguishable from never having been set (same
    /// "eviction and never-existed look the same" rule `IncrResult::NotFound`
    /// follows).
    Absent,
    /// Wire `P`: succeeds only if the key currently holds any
    /// (unexpired) value, regardless of what it is.
    Present,
    /// Wire: a 32-hex-digit digest. Succeeds only if the key holds an
    /// unexpired value whose `content_digest` equals this exactly.
    Digest([u8; 16]),
}

/// `Cache::cas_set`'s outcome.
/// What one `reclaim_unowned` call did — see that method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimReport {
    pub removed: usize,
    pub paused: bool,
    /// Issue #594: handoff writes landed since the cache was created, as
    /// of the start of the call.
    pub handoff_writes: u64,
}

/// What a relayed delete (`u`) found — see [`Cache::handoff_delete`]. A
/// leaving node relays the delete to its entrant unless it is `Repeated`:
/// the entrant may still hold a key this node no longer does, while a
/// delete that finds the key gone and tombstoned is the echo of one this
/// node already relayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffDeleted {
    /// A live entry was removed.
    Removed,
    /// No live entry, and no live tombstone before this delete left one.
    Absent,
    /// No live entry, and a live tombstone already covered the key.
    Repeated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CasResult {
    /// The condition held; the new value is now stored.
    Stored,
    /// The condition did not hold; nothing changed.
    Mismatch,
}

/// Issue #141: CAS's content digest — SHA-256 of the exact bytes a key's
/// entry stores (the same bytes a `V`/`I` response body would carry: for a
/// compression-enabled client, that includes its marker byte, since the
/// server never decompresses), truncated to the first 16 bytes (128 bits).
/// Computed identically here and by every SDK — a fixed cross-language
/// test vector pins the agreement (see `docs/protocol.html#cas`); a
/// mismatch here would silently break CAS between languages sharing a
/// keyspace.
pub(crate) fn content_digest(value: &[u8]) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    #[cfg(test)]
    DIGESTS_COMPUTED.with(|count| count.set(count.get() + 1));
    let hash = Sha256::digest(value);
    let mut digest = [0u8; 16];
    digest.copy_from_slice(&hash[..16]);
    digest
}

/// Issue #129: INCR's canonical decimal-ASCII integer grammar — shared
/// between the wire `<delta>` field (`command.rs`'s `i` parse arm) and a
/// stored counter value (`Cache::incr_at`, above), so the form INCR
/// itself writes back is always a form it accepts back: an optional
/// leading `-`, then ASCII digits with no leading zero (other than a
/// lone `0`). No `+`, no internal sign, no whitespace — an incremented
/// value's canonical form is unambiguous across all six SDKs.
pub(crate) fn parse_decimal_i64(bytes: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(bytes).ok()?;
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };

    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if digits.len() > 1 && digits.starts_with('0') {
        return None;
    }

    let magnitude: u64 = digits.parse().ok()?;
    if negative {
        // i64::MIN's magnitude (9223372036854775808) has no positive i64
        // representation, so it can't go through `i64::try_from` and
        // negate like every other value — handled as the one special
        // case instead of losing it.
        if magnitude == i64::MIN.unsigned_abs() {
            Some(i64::MIN)
        } else {
            i64::try_from(magnitude).ok().map(|value| -value)
        }
    } else {
        i64::try_from(magnitude).ok()
    }
}

impl Cache {
    /// Test-only convenience since issue #127 made budgets part of
    /// construction — production goes through `with_budgets` (an empty
    /// flag list is just an empty budget list).
    #[cfg(test)]
    pub fn new(max_memory_bytes: usize) -> Self {
        Self::with_budgets(max_memory_bytes, Vec::new())
    }

    /// Issue #127: `new` plus per-namespace budgets — see
    /// `Cache::budgets`. Duplicate names keep the last value
    /// (`parse_args` already rejects duplicates; this is just the map's
    /// natural behavior).
    pub fn with_budgets(max_memory_bytes: usize, budgets: Vec<(Bytes, usize)>) -> Self {
        Self {
            namespaces: HashMap::with_hasher(RandomState::new()),
            slots: FxHashMap::default(),
            tails: BinaryHeap::new(),
            next_slot_id: 0,
            last_slot: std::cell::Cell::new(0),
            marked: 0,
            entry_count: 0,
            used_bytes: 0,
            max_memory_bytes,
            budgets: budgets.into_iter().collect(),
            clock: 0,
            hits: 0,
            misses: 0,
            sets: 0,
            deletes: 0,
            evictions: 0,
            expirations: 0,
            incrs: 0,
            cas_sets: 0,
            cas_deletes: 0,
            touches: 0,
            touch_misses: 0,
            pending_removal: VecDeque::new(),
            last_handoff_at: None,
            handoff_tombstones: HashMap::with_hasher(RandomState::new()),
            tombstone_order: VecDeque::new(),
            tombstone_bytes: 0,
            handoff_writes: 0,
            #[cfg(test)]
            name_lookups: std::cell::Cell::new(0),
        }
    }

    pub fn set(&mut self, key: Key, value: Bytes) {
        self.sets += 1;
        self.insert(key, value, None);
    }

    pub fn set_with_ttl(&mut self, key: Key, value: Bytes, ttl: Duration) {
        // The TTL comes straight off the wire with no upper bound, so a huge
        // value (up to `u64::MAX` seconds) would overflow `Instant + Duration`
        // and panic — taking down the single cache actor and, with it, every
        // client's cache operations. A TTL too far out to represent is treated
        // as "never expires" (no expiry), which is the closest honest meaning.
        let expires_at = Instant::now().checked_add(ttl);
        self.sets += 1;
        self.insert(key, value, expires_at);
    }

    pub fn get(&mut self, key: &Key) -> Option<Bytes> {
        self.get_at(key, Instant::now())
    }

    /// Issue #129: `INCR` — reads the stored value as INCR's canonical
    /// decimal-ASCII `i64` (`parse_decimal_i64`), adds `delta`, and writes
    /// the result back through `insert` (the same accounting-safe
    /// overwrite path `set`/`set_with_ttl` use), preserving the entry's
    /// existing TTL rather than resetting it — an `S`/`s` always replaces
    /// the TTL (or clears it); `INCR` never does.
    ///
    /// Not atomic across a cluster (see `src/server.rs`'s `Incr` connection
    /// handler and the module docs on client-side replication for how a
    /// cluster stays consistent) — only against every other command on
    /// this node's single-threaded cache actor, which is where its
    /// atomicity comes from for free: no per-key lock, no CAS loop.
    ///
    /// Deliberately does *not* create a missing key (memcached's own
    /// `incr` doesn't either) — a key absent because it was never set and
    /// a key absent because eviction or TTL reclaimed it must look the
    /// same to the caller, so `IncrResult::NotFound` covers both.
    pub fn incr(&mut self, key: &Key, delta: i64) -> IncrResult {
        self.incr_at(key, delta, Instant::now())
    }

    fn incr_at(&mut self, key: &Key, delta: i64, now: Instant) -> IncrResult {
        let Some(entry) = self.peek(key) else {
            return IncrResult::NotFound;
        };

        if entry.is_expired_at(now) {
            self.remove_entry(key);
            self.expirations += 1;
            return IncrResult::NotFound;
        }

        let Some(current) = parse_decimal_i64(&entry.value) else {
            return IncrResult::NotNumeric;
        };

        let Some(new_value) = current.checked_add(delta) else {
            return IncrResult::NotNumeric;
        };

        // Extracted before the mutable borrow below; `entry` isn't touched
        // again after this point.
        let expires_at = entry.expires_at;
        let remaining_ttl = expires_at.map(|expires_at| expires_at.saturating_duration_since(now));

        self.incrs += 1;
        trace!(
            &key.name,
            "incr key={} old={} new={} delta={}",
            crate::trace::name(&key.name),
            current,
            new_value,
            delta
        );
        self.insert(key.clone(), Bytes::from(new_value.to_string()), expires_at);

        IncrResult::Value(new_value, remaining_ttl)
    }

    /// Issue #823: `t` — replaces a live entry's expiry in place and returns its value
    /// with the TTL now in effect (`None`: it never expires), or `None` for
    /// a key that is missing or expired. Never creates a key and never
    /// changes the value, so unlike `set_with_ttl` it cannot overwrite a
    /// concurrent write, and it does not go through `insert`: the byte
    /// accounting and the entry's place in the eviction order are left
    /// alone.
    ///
    /// `promote` is the `G` form (get-and-touch): a read, so it counts a
    /// hit or a miss and makes the entry the most recently used, exactly
    /// as `get` does. A plain touch is a metadata update and does neither.
    /// `ttl` follows `Set`'s own convention (`None` = no expiry, `0` =
    /// expired at once, one too far out to represent = no expiry).
    pub fn touch(
        &mut self,
        key: &Key,
        ttl: Option<Duration>,
        promote: bool,
    ) -> Option<(Bytes, Option<Duration>)> {
        self.touch_at(key, ttl, promote, Instant::now())
    }

    fn touch_at(
        &mut self,
        key: &Key,
        ttl: Option<Duration>,
        promote: bool,
        now: Instant,
    ) -> Option<(Bytes, Option<Duration>)> {
        let id = self.find_namespace(&key.namespace);
        self.touch_in(id, &key.name, ttl, promote, now)
    }

    /// `touch` in an already resolved namespace, so a batch resolves it once
    /// (see `touch_many`).
    fn touch_in(
        &mut self,
        id: Option<u64>,
        name: &[u8],
        ttl: Option<Duration>,
        promote: bool,
        now: Instant,
    ) -> Option<(Bytes, Option<Duration>)> {
        self.touches += 1;
        let last_used = promote.then(|| self.tick());
        let entries = id
            .and_then(|id| self.slots.get_mut(&id))
            .map(|namespace| &mut namespace.entries);
        let entry = match (entries, promote) {
            (Some(entries), true) => entries.get_mut(name),
            (Some(entries), false) => entries.peek_mut(name),
            (None, _) => None,
        };

        let Some(entry) = entry else {
            trace!(
                name,
                "touch_miss key={} new_ttl={:?}",
                crate::trace::name(name),
                ttl.map(|t| t.as_secs())
            );
            self.touch_misses += 1;
            if promote {
                self.misses += 1;
            }
            return None;
        };

        if entry.is_expired_at(now) {
            self.remove_entry_in(id.expect("an entry was found in it"), name);
            self.expirations += 1;
            self.touch_misses += 1;
            if promote {
                self.misses += 1;
            }
            return None;
        }

        trace!(
            name,
            "touch key={} old_ttl={:?} new_ttl={:?}",
            crate::trace::name(name),
            entry
                .expires_at
                .map(|x| x.saturating_duration_since(now).as_secs()),
            ttl.map(|t| t.as_secs())
        );
        entry.expires_at = ttl.and_then(|ttl| now.checked_add(ttl));
        let remaining = entry
            .expires_at
            .map(|expires_at| expires_at.saturating_duration_since(now));
        let value = entry.value.clone();
        if let Some(last_used) = last_used {
            entry.last_used = last_used;
            self.hits += 1;
        }
        Some((value, remaining))
    }

    /// The length of `name`'s value if it is live, without any effect on
    /// recency, counters or the entry itself.
    fn live_value_len(&self, id: Option<u64>, name: &[u8], now: Instant) -> Option<usize> {
        let namespace = self.slots.get(&id?)?;
        let entry = namespace.entries.peek(name)?;
        (!entry.is_expired_at(now)).then(|| entry.value.len())
    }

    /// Batched `touch` for one namespace (a `y` frame), resolving the
    /// namespace once, like `get_many`. Every name gets `ttl` (`None` removes
    /// it); `promote` makes each a read (`G`), counted as a hit or a miss.
    /// Replies in `names` order: the value of an entry that was touched,
    /// `None` for one that was not there. As in `get_many`, once the values
    /// returned so far reach `max_value_bytes` the remaining names are
    /// answered `None` untouched and uncounted, and so is a hit that would
    /// push the total past it. Unlike a `get_many` hit, that one is left
    /// alone too, so a reply that leaves a value out never refreshed it.
    pub fn touch_many(
        &mut self,
        namespace: &Bytes,
        names: &[Bytes],
        ttl: Option<Duration>,
        promote: bool,
        max_value_bytes: usize,
    ) -> Vec<Option<Bytes>> {
        self.touch_many_at(
            namespace,
            names,
            ttl,
            promote,
            max_value_bytes,
            Instant::now(),
        )
    }

    fn touch_many_at(
        &mut self,
        namespace: &Bytes,
        names: &[Bytes],
        ttl: Option<Duration>,
        promote: bool,
        max_value_bytes: usize,
        now: Instant,
    ) -> Vec<Option<Bytes>> {
        let id = self.find_namespace(namespace);
        let bounded = max_value_bytes != usize::MAX;
        let mut value_bytes: usize = 0;
        let mut results = Vec::with_capacity(names.len());
        // A zero TTL expires an entry at `now`, the instant the rest of the
        // batch is judged by, so a name repeated in the frame would find
        // its own first touch already expired and answer a miss. It is
        // answered with what the first one returned instead, as `get_many`
        // answers a repeated name twice.
        let expires_at_once = ttl == Some(Duration::ZERO);
        let mut touched_at_once: HashMap<&[u8], Bytes> = HashMap::new();

        for name in names {
            if let Some(value) = touched_at_once.get(name.as_ref()) {
                let over = bounded
                    && (value_bytes >= max_value_bytes
                        || value_bytes.saturating_add(value.len()) > max_value_bytes);
                if over {
                    results.push(None);
                    continue;
                }
                self.touches += 1;
                if promote {
                    self.hits += 1;
                }
                value_bytes = value_bytes.saturating_add(value.len());
                results.push(Some(value.clone()));
                continue;
            }
            if bounded {
                let over = value_bytes >= max_value_bytes
                    || self
                        .live_value_len(id, name, now)
                        .is_some_and(|len| value_bytes.saturating_add(len) > max_value_bytes);
                if over {
                    results.push(None);
                    continue;
                }
            }
            match self.touch_in(id, name, ttl, promote, now) {
                Some((value, _)) => {
                    value_bytes = value_bytes.saturating_add(value.len());
                    if expires_at_once {
                        touched_at_once.insert(name.as_ref(), value.clone());
                    }
                    results.push(Some(value));
                }
                None => results.push(None),
            }
        }

        results
    }

    /// Issue #141: `k` — compare-and-set. Evaluates `condition` against
    /// the key's current (lazily-expired-first) value and, only on a
    /// match, overwrites it through `insert` (the same accounting-safe
    /// path `set`/`set_with_ttl`/`incr_at` share). `ttl` follows `Set`'s
    /// own convention exactly (`None` = no expiry) — unlike `incr_at`,
    /// the new value is supplied whole by the caller, so there is no old
    /// TTL to preserve.
    ///
    /// Not atomic across a cluster on its own — see `src/server.rs`'s
    /// `CasSet` connection handler for how a cluster stays consistent
    /// (the same "primary decides, forward the literal result" rule
    /// `Cache::incr`'s doc comment describes), and `docs/protocol.html#cas`
    /// for why LRU eviction still means CAS is not a distributed lock.
    pub fn cas_set(
        &mut self,
        key: &Key,
        condition: CasCondition,
        value: Bytes,
        ttl: Option<Duration>,
    ) -> CasResult {
        self.cas_set_at(key, condition, value, ttl, Instant::now())
    }

    /// Issue #394: `U` handoff writes (re-replication after an eviction,
    /// decommission drain, join relay) are cluster management, not client
    /// traffic — they used to funnel through `set`/`cas_set` and inflate
    /// the client-visible `sets`/`cas_sets` counters by the size of
    /// whatever internal transfer was in flight, contradicting the
    /// metrics HELP text and tripping rate-based alerting during routine
    /// scaling. These variants insert without touching any operation
    /// counter. (The staged-join migration also arrives this way since
    /// issue #266, so no internal transfer is left in the client
    /// counters.)
    ///
    /// `ahead_of_ring` (issue #601) is the caller's word that this node
    /// does *not* own `key` under the membership it has adopted — the
    /// write arrived ahead of the ring that will make it an owner (a
    /// leaver's handoff before the post-leave roster, a re-replication
    /// before the roster that made this node a target). Only such a
    /// write pauses `reclaim_unowned` and counts toward its
    /// `handoff_writes`: a key this node already owns is kept by the pass
    /// for the same reason a client write of it is, so it moves nothing.
    ///
    /// Returns whether the store's content changed: false when the key
    /// already held exactly `value` (live, not expired) with a TTL of the
    /// same kind — one or none. The write goes in either way — a repeated
    /// handoff refreshes the TTL — but a leaving node relays a handoff it
    /// receives to its entrant only when it changed something here: its
    /// own drain comes back to it through the entrant's join relay, and
    /// relaying that again is the loop that overwrote newer writes (see
    /// the `U` arm in `server.rs`). An echo carries the value with the
    /// remaining TTL it left with, so a shorter TTL of the same kind is
    /// not a change; a TTL given to a key that had none, removed from one
    /// that had, or a TTL of zero — a forwarded expiry — is (issue #975:
    /// an expiry relayed to a leaving node through a window went no
    /// further, and the entrant kept the key alive), even if the key is not
    /// here: the entrant may still hold it. Only an expiry that finds the
    /// key gone and tombstoned is not, it is the echo (issue #2603).
    ///
    /// A TTL of zero is applied as [`Self::handoff_delete`]: the key is
    /// removed and tombstoned, not stored as an entry that has just
    /// expired (issue #977). A touch that expires a key reaches a joiner
    /// as this frame, on the forwarding connection, while the key's old
    /// copy is still on its way put-if-absent — a join transfer's or a
    /// re-replication's on its own connection, or one an old owner
    /// relays from its forward queue after a re-replication delivered
    /// it, as it arrived; an expired entry counted as absent to that
    /// copy, so the key came back live on the joiner and its next
    /// re-replication handed it on. The tombstone refuses the copy, as
    /// it does for a relayed delete.
    pub fn handoff_set(
        &mut self,
        key: Key,
        value: Bytes,
        ttl: Option<Duration>,
        ahead_of_ring: bool,
    ) -> bool {
        self.handoff_set_at(key, value, ttl, ahead_of_ring, Instant::now())
    }

    fn handoff_set_at(
        &mut self,
        key: Key,
        value: Bytes,
        ttl: Option<Duration>,
        ahead_of_ring: bool,
        now: Instant,
    ) -> bool {
        // Same TTL-overflow stance as `set_with_ttl`: too far out to
        // represent is "never expires", not a panic.
        self.note_handoff(now, ahead_of_ring);
        trace!(
            &key.name,
            "handoff_set key={} value={} marked={} had={:?} new_ttl={:?} ahead={}",
            crate::trace::name(&key.name),
            crate::trace::name(&value[..value.len().min(24)]),
            self.is_marked(&key),
            self.peek(&key).map(|e| (
                e.is_expired_at(now),
                e.expires_at
                    .map(|x| x.saturating_duration_since(now).as_secs())
            )),
            ttl.map(|t| t.as_secs()),
            ahead_of_ring
        );
        if ttl.is_some_and(|ttl| ttl.is_zero()) {
            // Issue #977: a forwarded expiry is a relayed delete — the
            // key goes, and a tombstone keeps out a put-if-absent copy
            // read before the touch and delivered after it: a join
            // transfer's or a re-replication's, on its own connection,
            // or one an old owner relays to the joiner from its forward
            // queue after a re-replication delivered it, as it arrived.
            // Left as an entry that had just expired, the key counted as
            // absent to that copy, which brought it back on the joiner;
            // the joiner's next re-replication handed it on from there.
            return self.handoff_delete_at(&key, now) != HandoffDeleted::Repeated;
        }
        let expires_at = ttl.and_then(|ttl| now.checked_add(ttl));
        let unchanged = self.peek(&key).is_some_and(|entry| {
            !entry.is_expired_at(now)
                && entry.value == value
                && entry.expires_at.is_some() == expires_at.is_some()
        });
        self.insert(key, value, expires_at);
        !unchanged
    }

    fn note_handoff(&mut self, now: Instant, ahead_of_ring: bool) {
        if !ahead_of_ring {
            return;
        }
        self.last_handoff_at = Some(now);
        self.handoff_writes = self.handoff_writes.wrapping_add(1);
    }

    /// The `if_absent` companion to [`Self::handoff_set`] (issue #266's
    /// put-if-absent re-replication), mirroring `cas_set_at` with
    /// `CasCondition::Absent` minus the `cas_sets` bump — no client sent
    /// a `k` frame for this write. `ahead_of_ring` as for
    /// [`Self::handoff_set`].
    pub fn handoff_set_if_absent(
        &mut self,
        key: &Key,
        value: Bytes,
        ttl: Option<Duration>,
        ahead_of_ring: bool,
    ) -> CasResult {
        self.handoff_set_if_absent_at(key, value, ttl, ahead_of_ring, Instant::now())
    }

    /// [`Self::handoff_set_if_absent`] at `now`. A key under a live
    /// handoff tombstone is refused like a present one: the sender read
    /// it before the delete that the tombstone records.
    ///
    /// Issue #970: a copy that is still `migrated`-marked does *not*
    /// count as present once its join is confirmed. The mark means a join took the key away and the
    /// sender — an owner re-replicating after a membership change — saw
    /// every write since, so its copy is at least as fresh; refusing it
    /// left the dead copy to be revived or swept on its own, and the
    /// sweep (`sweep_keeping`) now lets a dead copy go when such an owner
    /// exists, counting on this write to bring the key back. The insert
    /// releases the mark, as any write does.
    fn handoff_set_if_absent_at(
        &mut self,
        key: &Key,
        value: Bytes,
        ttl: Option<Duration>,
        ahead_of_ring: bool,
        now: Instant,
    ) -> CasResult {
        self.note_handoff(now, ahead_of_ring);
        let refused = self.tombstoned_at(key, now)
            || (!self.condition_holds_at(key, CasCondition::Absent, now)
                && !self.is_released_mark(key));
        trace!(
            &key.name,
            "handoff_if_absent key={} refused={} marked={} had={:?} new_ttl={:?} ahead={}",
            crate::trace::name(&key.name),
            refused,
            self.is_marked(key),
            self.peek(key).map(|e| (
                e.is_expired_at(now),
                e.expires_at
                    .map(|x| x.saturating_duration_since(now).as_secs())
            )),
            ttl.map(|t| t.as_secs()),
            ahead_of_ring
        );
        if refused {
            return CasResult::Mismatch;
        }
        let expired_on_the_way = ttl.is_some_and(|ttl| ttl.is_zero());
        if expired_on_the_way {
            return if self.delete_at(key, now) {
                CasResult::Stored
            } else {
                CasResult::Mismatch
            };
        }
        let expires_at = ttl.and_then(|ttl| now.checked_add(ttl));
        self.insert(key.clone(), value, expires_at);
        CasResult::Stored
    }

    /// Issue #582: removes every listed key this node holds that `owned`
    /// says it does not own — the caller answers that from every
    /// membership discovery published during a grace period, so a copy
    /// that was live under any ring of that period is kept. Returns
    /// `(removed, paused)`; `paused` is `true` and nothing is touched when
    /// a handoff write that arrived ahead of its ring landed within
    /// `handoff_quiet_for`: such a write carries a key this node is about
    /// to own under a ring it has not adopted yet (a leaver's handoff
    /// reaches the entrant before the roster without the leaver does),
    /// which no ownership check the caller holds can see. A handoff write
    /// for a key this node already owned when it landed does not pause
    /// (issue #601; `handoff_set`'s `ahead_of_ring`). Ownership is evaluated per key at removal, so
    /// a stale key list is harmless; marks and expiry are not consulted,
    /// the plain sweep handles those.
    ///
    /// Issue #594: the returned `ReclaimReport::handoff_writes` is the
    /// count of handoff writes ever landed, read *before* anything is
    /// removed. With no `keys` the call is a pure probe of that count and
    /// of `paused` — what the pass asks before deciding whether to take a
    /// key snapshot at all.
    pub fn reclaim_unowned(
        &mut self,
        keys: &[Key],
        owned: &dyn Fn(&Key) -> bool,
        handoff_quiet_for: Duration,
    ) -> ReclaimReport {
        self.reclaim_unowned_at(keys, owned, handoff_quiet_for, Instant::now())
    }

    fn reclaim_unowned_at(
        &mut self,
        keys: &[Key],
        owned: &dyn Fn(&Key) -> bool,
        handoff_quiet_for: Duration,
        now: Instant,
    ) -> ReclaimReport {
        let handoff_writes = self.handoff_writes;
        if self
            .last_handoff_at
            .is_some_and(|at| now.saturating_duration_since(at) < handoff_quiet_for)
        {
            return ReclaimReport {
                removed: 0,
                paused: true,
                handoff_writes,
            };
        }
        let mut removed = 0;
        for key in keys {
            if self.peek(key).is_some() && !owned(key) && self.remove_entry(key).is_some() {
                removed += 1;
                self.forget_tombstone(key);
            }
        }
        ReclaimReport {
            removed,
            paused: false,
            handoff_writes,
        }
    }

    fn cas_set_at(
        &mut self,
        key: &Key,
        condition: CasCondition,
        value: Bytes,
        ttl: Option<Duration>,
        now: Instant,
    ) -> CasResult {
        if !self.condition_holds_at(key, condition, now) {
            return CasResult::Mismatch;
        }

        // Same overflow handling as `set_with_ttl`: a TTL too far out to
        // represent as an `Instant` is treated as "never expires" rather
        // than panicking the single cache actor.
        let expires_at = ttl.and_then(|ttl| now.checked_add(ttl));
        self.cas_sets += 1;
        self.insert(key.clone(), value, expires_at);
        CasResult::Stored
    }

    /// Issue #141: `x` — compare-and-delete. `command.rs`'s parser only
    /// ever produces `CasCondition::Digest` for `x` (`A`/`P` are rejected
    /// as a fatal parse error there — deleting on "absent" or "any
    /// present value" is already the plain, unconditional `d`), but this
    /// takes the decoded digest directly rather than re-asserting that
    /// here.
    pub fn cas_delete(&mut self, key: &Key, expected: [u8; 16]) -> bool {
        self.cas_delete_at(key, expected, Instant::now())
    }

    fn cas_delete_at(&mut self, key: &Key, expected: [u8; 16], now: Instant) -> bool {
        if !self.condition_holds_at(key, CasCondition::Digest(expected), now) {
            return false;
        }
        self.cas_deletes += 1;
        self.remove_entry(key);
        true
    }

    /// Shared by `cas_set_at`/`cas_delete_at`: lazily expires the entry
    /// first (an expired entry is "absent" to every condition, same as
    /// `get_at`/`incr_at`), then checks `condition` against whatever is
    /// left.
    fn condition_holds_at(&mut self, key: &Key, condition: CasCondition, now: Instant) -> bool {
        if self.peek(key).is_some_and(|entry| entry.is_expired_at(now)) {
            self.remove_entry(key);
            self.expirations += 1;
        }

        if let CasCondition::Digest(expected) = condition {
            // Issue #336: was a plain `==`. A CAS digest is derived
            // from the value the caller must already be able to read
            // (a `G` on the same key, or its own prior write) rather
            // than a secret this comparison alone protects, but a
            // byte-at-a-time `==` still leaks, via timing, how many
            // leading bytes of a guessed digest matched — the same
            // reasoning `constant_time_eq` already exists for on
            // every secret/token comparison in `server.rs`.
            return self
                .digest_of(key)
                .is_some_and(|digest| constant_time_eq(&digest, &expected));
        }

        match (condition, self.peek(key)) {
            (CasCondition::Absent, None) => true,
            (CasCondition::Absent, Some(_)) => false,
            (CasCondition::Present, Some(_)) => true,
            (CasCondition::Present, None) => false,
            (CasCondition::Digest(_), _) => unreachable!("handled above"),
        }
    }

    /// A client's `D`/`d`: counts toward `deletes` when it removed a live
    /// entry. The `handoff_delete` twin (a forward relayed to a joiner)
    /// does not, for the same reason `handoff_set` leaves `sets` alone.
    pub fn delete(&mut self, key: &Key) -> bool {
        let removed = self.delete_at(key, Instant::now());
        if removed {
            self.deletes += 1;
        }
        removed
    }

    /// A delete relayed by another owner (`u`): the same removal, not
    /// counted as a client delete. Also leaves a tombstone for the key
    /// (`HANDOFF_TOMBSTONE_TTL`), whether or not it was present: a join
    /// transfer or a re-replication reads each key as it goes and sends it
    /// put-if-absent on its own connection, so a copy read before this
    /// delete can land after it — and with several old owners sending, the
    /// relayed delete from one of them cannot be ordered against the
    /// others' sends. Until the tombstone expires, such a put-if-absent is
    /// refused (`handoff_set_if_absent`); an unconditional handoff and a
    /// client write are not affected, they are newer than the delete by
    /// construction.
    ///
    /// Returns what the delete found, which decides whether a leaving
    /// node relays it to its entrant — see [`HandoffDeleted`].
    pub fn handoff_delete(&mut self, key: &Key) -> HandoffDeleted {
        self.handoff_delete_at(key, Instant::now())
    }

    fn handoff_delete_at(&mut self, key: &Key, now: Instant) -> HandoffDeleted {
        trace!(
            &key.name,
            "handoff_delete key={} present={}",
            crate::trace::name(&key.name),
            self.peek(key).is_some()
        );
        let already_relayed = self.tombstoned_at(key, now);
        let removed = self.delete_at(key, now);
        self.tombstone(key, now);
        if removed {
            HandoffDeleted::Removed
        } else if already_relayed {
            HandoffDeleted::Repeated
        } else {
            HandoffDeleted::Absent
        }
    }

    /// Records `key` as handoff-deleted at `now` — see `handoff_delete`.
    fn tombstone(&mut self, key: &Key, now: Instant) {
        self.prune_tombstones(now);
        let key = if let Some((stored, _)) = self.handoff_tombstones.get_key_value(key) {
            // A re-delete refreshes the stamp and queues the key the map
            // already holds: a copy of its own would sit in the order queue
            // uncharged until it surfaced, one per repeat (issue #2043).
            let stored = stored.clone();
            self.handoff_tombstones.insert(stored.clone(), now);
            stored
        } else {
            if self.handoff_tombstones.len() >= MAX_HANDOFF_TOMBSTONES {
                self.forget_oldest_tombstone();
            }
            // Room for this one under the byte share, oldest first. The
            // newest is kept even if it alone is over the share (a large
            // key on a small node): it is the one a stale copy can still
            // be racing, and it overshoots by at most one key.
            let charge = tombstone_bytes(key);
            let share = self.max_memory_bytes / TOMBSTONE_MEMORY_SHARE;
            while self.tombstone_bytes + charge > share && self.forget_oldest_tombstone() {}
            // The key is sliced out of the connection's receive buffer;
            // kept as is, a tombstone would pin that whole (pipelined)
            // chunk for its two-minute life — the same reason
            // `insert_into` and `ensure_namespace` copy theirs. One copy,
            // shared by both containers.
            let key = Key::new(
                Bytes::copy_from_slice(&key.namespace),
                Bytes::copy_from_slice(&key.name),
            );
            self.used_bytes += charge;
            self.tombstone_bytes += charge;
            self.handoff_tombstones.insert(key.clone(), now);
            key
        };
        self.tombstone_order.push_back((now, key));
        // Re-deletes leave stale items behind the live ones; compact once
        // they are the majority so the order queue stays bounded too.
        if self.tombstone_order.len() > 2 * MAX_HANDOFF_TOMBSTONES {
            let live = &self.handoff_tombstones;
            self.tombstone_order
                .retain(|(stamped, key)| live.get(key) == Some(stamped));
        }
    }

    /// Whether a live tombstone covers `key` at `now`.
    fn tombstoned_at(&self, key: &Key, now: Instant) -> bool {
        !self.handoff_tombstones.is_empty()
            && self
                .handoff_tombstones
                .get(key)
                .is_some_and(|stamped| now.duration_since(*stamped) < HANDOFF_TOMBSTONE_TTL)
    }

    /// Drops every tombstone older than `HANDOFF_TOMBSTONE_TTL` at `now`.
    fn prune_tombstones(&mut self, now: Instant) {
        while let Some((stamped, _)) = self.tombstone_order.front() {
            if now.duration_since(*stamped) < HANDOFF_TOMBSTONE_TTL {
                break;
            }
            let (stamped, key) = self
                .tombstone_order
                .pop_front()
                .expect("front was just seen");
            self.forget_tombstone_if_stamped(&key, stamped);
        }
    }

    /// Drops the oldest live tombstone (the caps); false if there was none.
    fn forget_oldest_tombstone(&mut self) -> bool {
        while let Some((stamped, key)) = self.tombstone_order.pop_front() {
            if self.forget_tombstone_if_stamped(&key, stamped) {
                return true;
            }
        }
        false
    }

    fn credit_tombstones(&mut self, released: usize) {
        self.used_bytes -= released;
        self.tombstone_bytes -= released;
        if self.handoff_tombstones.is_empty() {
            self.handoff_tombstones = HashMap::default();
            self.tombstone_order = VecDeque::new();
        }
    }

    /// Removes `key`'s tombstone if it still carries `stamped` (a re-delete
    /// since then made this item stale), crediting its charge back.
    fn forget_tombstone_if_stamped(&mut self, key: &Key, stamped: Instant) -> bool {
        if self.handoff_tombstones.get(key) != Some(&stamped) {
            return false;
        }
        self.handoff_tombstones.remove(key);
        self.credit_tombstones(tombstone_bytes(key));
        true
    }

    /// Drops `key`'s tombstone, whatever its age, crediting its charge
    /// back. Called when this node lets go of a copy that was not its own
    /// any more (a dead copy swept, an unowned one reclaimed): an entry
    /// can sit under a tombstone only if it was written after it — a
    /// put-if-absent copy is refused under one, and a delete removes the
    /// entry — so the delete the tombstone records is older than that
    /// copy, which the node has now removed. Kept, the tombstone would
    /// refuse the fresh copy a re-replication offers when a later
    /// membership change makes this node an owner again, within its two
    /// minutes, leaving the key one copy short until the next pass.
    fn forget_tombstone(&mut self, key: &Key) {
        // Hashing the key hashes its namespace; most nodes hold no tombstone
        // at all, and a sweep of many keys under a large namespace must not
        // pay for that once per key (`tombstoned_at` guards the same way).
        if self.handoff_tombstones.is_empty() {
            return;
        }
        if self.handoff_tombstones.remove(key).is_some() {
            self.credit_tombstones(tombstone_bytes(key));
        }
    }

    /// Drops every tombstone of `namespace`, whatever its age, crediting
    /// the charges back: what `clear_all` does for all of them, for one
    /// namespace. A clear has no counterpart of the tombstone (a copy read
    /// before it can land after it, which the architecture page lists as
    /// accepted), so a delete's tombstone outliving the clear would only
    /// add a refusal — of the put-if-absent copy of a key written again
    /// after the clear — not close that window. O(#tombstones) when there
    /// are any, at most `MAX_HANDOFF_TOMBSTONES`; nothing when there are
    /// none.
    fn forget_tombstones_of(&mut self, namespace: &[u8]) {
        if self.handoff_tombstones.is_empty() {
            return;
        }
        let mut released = 0;
        self.handoff_tombstones.retain(|key, _| {
            if key.namespace[..] == *namespace {
                released += tombstone_bytes(key);
                false
            } else {
                true
            }
        });
        self.credit_tombstones(released);
        self.tombstone_order
            .retain(|(_, key)| key.namespace[..] != *namespace);
    }

    /// Total entries across every namespace.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entry_count
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// The slot of `name`'s sub-map, if it is live. A lookup by name hashes
    /// and compares the whole name (up to ~1 MiB), so it is done once per
    /// frame by the multi-key paths and never per key; the check against
    /// `last_slot` keeps loops over keys cloned out of this cache
    /// (`keys()`) from paying it either.
    fn find_namespace(&self, name: &Bytes) -> Option<u64> {
        let hint = self.last_slot.get();
        if self.slots.get(&hint).is_some_and(|namespace| {
            // Same allocation and length means the same bytes.
            namespace.name.as_ptr() == name.as_ptr() && namespace.name.len() == name.len()
        }) {
            return Some(hint);
        }

        #[cfg(test)]
        self.name_lookups.set(self.name_lookups.get() + 1);
        let id = self.namespaces.get(&name[..]).copied()?;
        self.last_slot.set(id);
        Some(id)
    }

    /// `find_namespace`, creating the (empty) sub-map if there is none yet
    /// and charging its name to `used_bytes` (see `NAMESPACE_OVERHEAD_BYTES`).
    fn ensure_namespace(&mut self, name: &Bytes) -> u64 {
        if let Some(id) = self.find_namespace(name) {
            return id;
        }

        // Issue #406: `name` is sliced zero-copy out of the request frame by
        // the parser (like the key name and value), so using it as-is for a
        // *fresh* namespace would pin the whole pipelined receive-buffer
        // chunk alive for as long as the namespace exists — uncharged to
        // `used_bytes`, same class of bug the value/key re-copies in
        // `insert_into` avoid. An already-known namespace is looked up
        // first so the common case doesn't pay for a copy it doesn't need.
        let name = Bytes::copy_from_slice(name);
        let budget = self.budgets.get(&name).copied();
        let id = self.next_slot_id;
        self.next_slot_id += 1;

        self.used_bytes += name_charge(&name);
        self.namespaces.insert(name.clone(), id);
        self.slots.insert(id, Namespace::new(name, budget));
        self.last_slot.set(id);
        // Items of dropped namespaces are only discarded when they
        // surface in `evict_one`, which never happens without memory
        // pressure: rebuild when they outnumber the live ones, so churning
        // namespaces cannot grow the heap without bound.
        if self.tails.len() > 2 * self.slots.len() + TAILS_SLACK {
            self.rebuild_tails();
        } else {
            self.tails.push(Reverse((0, id)));
        }
        id
    }

    /// Replaces the lazily-kept `tails` heap with exactly one item per
    /// live namespace, keyed by its real LRU entry (0 if it has none yet).
    fn rebuild_tails(&mut self) {
        self.tails = self
            .slots
            .iter()
            .map(|(id, namespace)| {
                let key = namespace
                    .entries
                    .peek_lru()
                    .map_or(0, |(_, entry)| entry.last_used);
                Reverse((key, *id))
            })
            .collect();
    }

    /// Removes the (empty) sub-map in slot `id` and releases its name
    /// charge.
    fn drop_namespace(&mut self, id: u64) {
        let namespace = self
            .slots
            .remove(&id)
            .expect("the namespace being dropped is live");
        self.namespaces.remove(&namespace.name[..]);
        self.used_bytes -= name_charge(&namespace.name);
    }

    /// The shared accounting-safe overwrite path for every write: `set`/
    /// `set_with_ttl` (which bump `self.sets`) and `incr_at` (which bumps
    /// `self.incrs` instead — see its own doc comment for why counting an
    /// INCR as a `sets_total` GET/SET-shaped write would be misleading).
    fn insert(&mut self, key: Key, value: Bytes, expires_at: Option<Instant>) {
        trace!(
            &key.name,
            "insert key={} value={} ttl={:?} marked_before={}",
            crate::trace::name(&key.name),
            crate::trace::name(&value[..value.len().min(24)]),
            expires_at.map(|x| x.saturating_duration_since(Instant::now()).as_secs()),
            self.is_marked(&key)
        );
        let id = self.ensure_namespace(&key.namespace);
        self.insert_into(id, key.name, value, expires_at);
    }

    /// `insert` into an already-resolved namespace (`ensure_namespace`):
    /// what a multi-key frame calls per key so the namespace name is
    /// resolved once for the whole frame. Eviction can never remove
    /// namespace `id` itself here — it always holds the entry just written,
    /// which is its most-recently-used and so never the one evicted.
    fn insert_into(&mut self, id: u64, name: Bytes, value: Bytes, expires_at: Option<Instant>) {
        // Entries stored long-term must not keep a shared receive-buffer
        // chunk (which may span an entire pipelined batch) alive just to
        // retain a few bytes of it, so re-copy into right-sized allocations
        // here, where the invariant is actually enforced for every caller.
        let value = Bytes::copy_from_slice(&value);

        let value_len = value.len();
        let last_used = self.tick();
        let entry = Entry {
            value,
            expires_at,
            last_used,
        };

        let namespace = self
            .slots
            .get_mut(&id)
            .expect("the namespace was resolved just before this write");

        // A fresh write is not the value a handoff transferred: a stale
        // `migrated` mark left over from an earlier value must not condemn
        // this one to the next sweep (it would silently delete it).
        Self::release_mark(namespace, &name, &mut self.used_bytes, &mut self.marked);
        Self::release_digest(namespace, &name, &mut self.used_bytes);

        // An overwrite keeps the stored key (`LruCache::put` would too, and
        // discard the copy), so only copy the key for a genuinely new
        // entry. `get_mut` promotes to most-recently-used like `put`.
        if let Some(existing) = namespace.entries.get_mut(&name[..]) {
            let replaced = std::mem::replace(existing, entry);
            let delta = value_len as isize - replaced.value.len() as isize;
            namespace.used_bytes = namespace.used_bytes.wrapping_add_signed(delta);
            self.used_bytes = self.used_bytes.wrapping_add_signed(delta);
        } else {
            let name = Bytes::copy_from_slice(&name);
            let entry_bytes = name.len() + value_len + ENTRY_OVERHEAD_BYTES;
            namespace.entries.put(name, entry);
            namespace.used_bytes += entry_bytes;
            self.entry_count += 1;
            self.used_bytes += entry_bytes;
        }

        // Issue #127: a budgeted namespace pays for its own growth first
        // — evicted from its *own* LRU order — so the global loop below
        // never has to make an innocent namespace pay for this one's
        // churn. Runs on overwrites too (a grown value can breach the
        // budget just like a new entry).
        self.enforce_namespace_budget(id);

        // Evict least-recently-used entries until the cache fits its memory
        // budget, but never evict the entry just inserted above: it is
        // always the most-recently-used one, so `evict_one` would only
        // reach it once nothing else is left.
        while self.used_bytes > self.max_memory_bytes && self.entry_count > 1 {
            self.evict_one();
        }
    }

    /// Batched `set`/`set_with_ttl` for one namespace (a multi-key `o`
    /// frame): the namespace's name is hashed once for the whole batch
    /// instead of once per key, which for a ~1 MiB name made one frame of
    /// tiny keys cost gigabytes of hashing on the single cache actor. Each
    /// item is otherwise exactly one `set`/`set_with_ttl` (same counters,
    /// accounting and eviction).
    pub fn set_many(
        &mut self,
        namespace: &Bytes,
        items: impl IntoIterator<Item = (Bytes, Bytes)>,
        ttl: Option<Duration>,
    ) {
        self.set_many_at(namespace, items, ttl, Instant::now());
    }

    fn set_many_at(
        &mut self,
        namespace: &Bytes,
        items: impl IntoIterator<Item = (Bytes, Bytes)>,
        ttl: Option<Duration>,
        now: Instant,
    ) {
        // Same TTL-overflow stance as `set_with_ttl`.
        let expires_at = ttl.and_then(|ttl| now.checked_add(ttl));
        let mut id = None;

        for (name, value) in items {
            self.sets += 1;
            // Re-validated per key, as a stale id would otherwise panic;
            // a slot id is never reused, so this is one integer lookup.
            let live = match id {
                Some(id) if self.slots.contains_key(&id) => id,
                _ => self.ensure_namespace(namespace),
            };
            id = Some(live);
            self.insert_into(live, name, value, expires_at);
        }
    }

    /// Batched `get` for one namespace (a multi-key `m` frame), resolving
    /// the namespace once — see `set_many`. Replies in `names` order.
    /// Once the values returned so far reach `max_value_bytes`, the
    /// remaining names are answered `None` without being looked up (no
    /// recency or hit/miss effect), and a hit that would push the total
    /// past it is answered `None` too (but is still counted as a hit).
    pub fn get_many(
        &mut self,
        namespace: &Bytes,
        names: &[Bytes],
        max_value_bytes: usize,
    ) -> Vec<Option<Bytes>> {
        self.get_many_at(namespace, names, max_value_bytes, Instant::now())
    }

    fn get_many_at(
        &mut self,
        namespace: &Bytes,
        names: &[Bytes],
        max_value_bytes: usize,
        now: Instant,
    ) -> Vec<Option<Bytes>> {
        let id = self.find_namespace(namespace);
        let mut value_bytes: usize = 0;
        let mut results = Vec::with_capacity(names.len());

        for name in names {
            if value_bytes >= max_value_bytes {
                results.push(None);
                continue;
            }

            let last_used = self.tick();
            let value = self.get_in(id, name, now, last_used);
            match value {
                Some(value) if value_bytes + value.len() <= max_value_bytes => {
                    value_bytes += value.len();
                    results.push(Some(value));
                }
                Some(_) | None => results.push(None),
            }
        }

        results
    }

    /// Issue #127: evicts this namespace's least-recently-used entries
    /// until it fits its `--namespace-budget`, if it has one. Mirrors the
    /// global loop's one-entry floor: the entry just inserted is its
    /// namespace's most-recently-used, so it survives even when it alone
    /// exceeds the budget (exactly how a single oversized entry is
    /// allowed to exceed `--max-memory`).
    fn enforce_namespace_budget(&mut self, id: u64) {
        loop {
            let Some(namespace) = self.slots.get(&id) else {
                return;
            };
            let Some(budget) = namespace.budget else {
                return;
            };
            if namespace.used_bytes <= budget || namespace.entries.len() <= 1 {
                return;
            }
            self.evict_one_from(id);
        }
    }

    /// Removes the least-recently-used entry across *all* namespaces: each
    /// sub-map keeps its own recency order, so the global LRU victim is
    /// the oldest of the sub-maps' tails by `Entry::last_used`. O(number
    /// of live namespaces) per eviction — a handful for the framework
    /// named-cache workloads namespaces exist for (issue #105), and only
    /// ever paid while over the memory bound. Each live namespace now
    /// costs its name plus `NAMESPACE_OVERHEAD_BYTES` against that bound,
    /// so the count is itself bounded by `--max-memory`.
    fn evict_one(&mut self) {
        // Pop until an item is current. See `tails` for why the first
        // current one is the globally oldest entry.
        let mut empty_namespaces = Vec::new();
        let (key, victim) = loop {
            let Reverse((key, id)) = self
                .tails
                .pop()
                .expect("entry_count > 1 guarantees an entry to evict");
            let Some(namespace) = self.slots.get(&id) else {
                continue; // dropped since this item was pushed
            };
            match namespace.entries.peek_lru() {
                Some((_, entry)) if entry.last_used == key => break (key, id),
                Some((_, entry)) => self.tails.push(Reverse((entry.last_used, id))),
                // Live but still empty (just created, about to be
                // written): it keeps its "no later than anything" item.
                None => empty_namespaces.push(id),
            }
        };
        for id in empty_namespaces {
            self.tails.push(Reverse((0, id)));
        }

        // The heap must pick exactly what scanning every namespace would
        // (ticks are unique, so there are no ties to break differently).
        // Skipped for very large states so a test with many namespaces
        // doesn't pay the scan this heap exists to avoid.
        #[cfg(test)]
        if self.slots.len() <= 4096 {
            assert_eq!(
                Some(victim),
                self.scan_victim(),
                "tails heap picked a different victim"
            );
        }

        self.evict_one_from(victim);

        // The victim's next LRU entry is no earlier than the one just
        // evicted, so the old key still satisfies the invariant.
        if self.slots.contains_key(&victim) {
            self.tails.push(Reverse((key, victim)));
        }
    }

    /// What `evict_one` used to compute by scanning every namespace: the
    /// one whose LRU entry is the globally oldest. Test-only oracle for the
    /// `tails` heap.
    #[cfg(test)]
    fn scan_victim(&self) -> Option<u64> {
        self.slots
            .iter()
            .filter_map(|(id, namespace)| {
                namespace
                    .entries
                    .peek_lru()
                    .map(|(_, entry)| (entry.last_used, *id))
            })
            .min_by_key(|(last_used, _)| *last_used)
            .map(|(_, id)| id)
    }

    /// Removes namespace `id`'s least-recently-used entry — the shared
    /// tail of the global `evict_one` (which picks the victim namespace
    /// first) and the per-namespace budget loop (issue #127, where the
    /// victim namespace is the one over its budget).
    fn evict_one_from(&mut self, id: u64) {
        self.evictions += 1;
        let namespace = self
            .slots
            .get_mut(&id)
            .expect("the victim namespace exists");
        let (evicted_name, evicted_entry) = namespace
            .entries
            .pop_lru()
            .expect("the victim namespace is non-empty");
        let entry_bytes = evicted_name.len() + evicted_entry.value.len() + ENTRY_OVERHEAD_BYTES;
        namespace.used_bytes -= entry_bytes;
        self.entry_count -= 1;
        self.used_bytes -= entry_bytes;
        // The marked value is gone; a future entry under this key is a
        // different value and must not inherit the mark.
        Self::release_mark(
            namespace,
            &evicted_name,
            &mut self.used_bytes,
            &mut self.marked,
        );
        Self::release_digest(namespace, &evicted_name, &mut self.used_bytes);
        if namespace.entries.is_empty() {
            self.drop_namespace(id);
        }
    }

    fn get_at(&mut self, key: &Key, now: Instant) -> Option<Bytes> {
        let last_used = self.tick();
        let id = self.find_namespace(&key.namespace);
        self.get_in(id, &key.name, now, last_used)
    }

    /// `get_at` against an already-resolved namespace (`None`: no such
    /// namespace, so a miss). `last_used` is the tick the caller took for
    /// this lookup.
    fn get_in(
        &mut self,
        id: Option<u64>,
        name: &[u8],
        now: Instant,
        last_used: u64,
    ) -> Option<Bytes> {
        let Some(entry) = id
            .and_then(|id| self.slots.get_mut(&id))
            .and_then(|namespace| namespace.entries.get_mut(name))
        else {
            self.misses += 1;
            return None;
        };

        if entry.is_expired_at(now) {
            self.remove_entry_in(id.expect("an entry was found in it"), name);
            self.expirations += 1;
            self.misses += 1;
            return None;
        }

        entry.last_used = last_used;
        self.hits += 1;
        Some(entry.value.clone())
    }

    fn delete_at(&mut self, key: &Key, now: Instant) -> bool {
        let expired = self.peek(key).is_some_and(|entry| entry.is_expired_at(now));
        trace!(
            &key.name,
            "delete key={} present={}",
            crate::trace::name(&key.name),
            self.peek(key).is_some()
        );

        if expired {
            self.remove_entry(key);
            self.expirations += 1;
            return false;
        }

        self.remove_entry(key).is_some()
    }

    /// `LruCache::peek` through the namespace: no recency change.
    fn peek(&self, key: &Key) -> Option<&Entry> {
        let id = self.find_namespace(&key.namespace)?;
        self.slots.get(&id)?.entries.peek(&key.name[..])
    }

    #[cfg(test)]
    fn contains(&self, key: &Key) -> bool {
        self.peek(key).is_some()
    }

    fn remove_entry(&mut self, key: &Key) -> Option<Entry> {
        let id = self.find_namespace(&key.namespace)?;
        self.remove_entry_in(id, &key.name)
    }

    fn remove_entry_in(&mut self, id: u64, name: &[u8]) -> Option<Entry> {
        let namespace = self.slots.get_mut(&id)?;
        let entry = namespace.entries.pop(name)?;
        let entry_bytes = name.len() + entry.value.len() + ENTRY_OVERHEAD_BYTES;
        namespace.used_bytes -= entry_bytes;
        self.entry_count -= 1;
        self.used_bytes -= entry_bytes;
        // The mark referred to this entry's value; whatever is stored
        // under the key later is a different value.
        Self::release_mark(namespace, name, &mut self.used_bytes, &mut self.marked);
        Self::release_digest(namespace, name, &mut self.used_bytes);
        if namespace.entries.is_empty() {
            self.drop_namespace(id);
        }
        Some(entry)
    }

    /// Removes any mark for `name` from `namespace`, crediting `used_bytes`
    /// (and the namespace's own share) back for the duplicate key copy
    /// `mark_migrated` stored there — a no-op, memory accounting included,
    /// if `name` wasn't marked.
    fn release_mark(
        namespace: &mut Namespace,
        name: &[u8],
        used_bytes: &mut usize,
        marked: &mut usize,
    ) {
        if namespace.migrated.is_empty() {
            return;
        }
        if namespace.migrated.remove(name).is_some() {
            let mark_bytes = mark_charge(name);
            namespace.used_bytes -= mark_bytes;
            *used_bytes -= mark_bytes;
            *marked -= 1;
            if namespace.migrated.is_empty() {
                namespace.migrated = HashMap::default();
            }
        }
    }

    /// Drops the kept digest for `name`, if any, crediting its charge back
    /// — the value it described is gone or about to be replaced. A no-op,
    /// accounting included, when the namespace has none.
    fn release_digest(namespace: &mut Namespace, name: &[u8], used_bytes: &mut usize) {
        if namespace.digests.is_empty() {
            return;
        }
        if namespace.digests.remove(name).is_some() {
            let digest_bytes = digest_charge(name);
            namespace.used_bytes -= digest_bytes;
            *used_bytes -= digest_bytes;
            if namespace.digests.is_empty() {
                namespace.digests = HashMap::default();
            }
        }
    }

    /// `content_digest` of the value stored under `key`, if there is one.
    /// For a large value the digest is kept (and charged) after the first
    /// call, if its charge fits the memory limits, and reused until the
    /// value changes — see `Namespace::digests`.
    fn digest_of(&mut self, key: &Key) -> Option<[u8; 16]> {
        let id = self.find_namespace(&key.namespace)?;
        let namespace = self.slots.get_mut(&id)?;
        let value = &namespace.entries.peek(&key.name[..])?.value;
        if value.len() < DIGEST_CACHE_MIN_VALUE_BYTES {
            return Some(content_digest(value));
        }
        if let Some(digest) = namespace.digests.get(&key.name[..]) {
            return Some(*digest);
        }
        let digest = content_digest(value);
        let charge = digest_charge(&key.name);
        let fits_the_cache = self.used_bytes + charge <= self.max_memory_bytes;
        let fits_the_budget = namespace
            .budget
            .is_none_or(|budget| namespace.used_bytes + charge <= budget);
        if fits_the_cache && fits_the_budget {
            // Copied: the key's name is usually a slice of the request frame.
            namespace
                .digests
                .insert(Bytes::copy_from_slice(&key.name), digest);
            namespace.used_bytes += charge;
            self.used_bytes += charge;
        }
        Some(digest)
    }

    /// Whether `key` is currently `migrated`-marked.
    pub(crate) fn is_marked(&self, key: &Key) -> bool {
        self.find_namespace(&key.namespace)
            .and_then(|id| self.slots.get(&id))
            .is_some_and(|namespace| namespace.migrated.contains_key(&key.name[..]))
    }

    fn is_released_mark(&self, key: &Key) -> bool {
        self.find_namespace(&key.namespace)
            .and_then(|id| self.slots.get(&id))
            .and_then(|namespace| namespace.migrated.get(&key.name[..]))
            .is_some_and(JoinMarks::released)
    }

    /// Removes any mark for `key` — see `release_mark`.
    fn clear_migrated_mark(&mut self, key: &Key) {
        if let Some(namespace) = self
            .find_namespace(&key.namespace)
            .and_then(|id| self.slots.get_mut(&id))
        {
            Self::release_mark(namespace, &key.name, &mut self.used_bytes, &mut self.marked);
        }
    }

    /// A point-in-time snapshot of every non-expired key, across every
    /// namespace. For staged node join's
    /// migration task: both of its consumers only ever need the key, never
    /// a value or TTL captured here. `entries_to_send_count` (in
    /// `src/server.rs`) filters purely on key membership in the before/
    /// after hash rings, and `run_migration` re-peeks each key's *live*
    /// value and TTL right before sending it (`peek_entry`, below) rather
    /// than trusting anything captured in an earlier snapshot — a
    /// concurrent client write between this snapshot and that key's turn
    /// must win, so a stale value/TTL captured here would only ever be
    /// thrown away unused. Uses `LruCache::iter`, not `get`, so listing
    /// keys doesn't itself perturb recency.
    ///
    /// Used to clone every key *and* value *and* compute each one's
    /// remaining TTL in this same synchronous walk — real work (issue
    /// #19's audit) for data neither consumer above ever looked at once
    /// `peek_entry` re-checks it live anyway. Now clones only the key
    /// (cloning `Bytes` is cheap — a refcount bump, not a copy — but the
    /// `Vec` itself and its iteration are still O(entries)), and this
    /// still runs synchronously on the single cache actor task
    /// (`run_cache` in `src/server.rs`), so calling this still blocks
    /// every other request the actor handles for as long as it takes to
    /// walk the whole cache.
    ///
    /// Tenth-pass audit (2026-09-02): this is the same O(n) full-cache
    /// scan (with `Bytes` refcount clones, not copies) `sweep`'s own
    /// `pending_removal` refill already does when its queue runs dry
    /// (`self.pending_removal.extend(self.namespaces.iter().flat_map(...))`,
    /// below) — an accepted pattern here, not unique to this method:
    /// scanning is measured cheap (~4ms/1M entries) relative to mutating,
    /// which is why `sweep` only chunks its *removals*, never this walk.
    /// A pagination attempt was tried and reverted (see PR #447's
    /// history) — it moved the transfer over the request channel into
    /// bounded pages, but `Command::ListEntries`'s first page still paid
    /// this exact synchronous scan, so nothing was actually bounded, and
    /// the reverted version *also* held the whole scanned snapshot as new
    /// actor-side state (a `listings` map with its own eviction/restart
    /// semantics) for no corresponding benefit. Bounding the scan itself
    /// would need a data structure that can answer "the next N keys after
    /// this cursor" without walking everything preceding it — an ordered
    /// per-namespace index, not present today — which is out of scope
    /// here; left as a documented limitation (issue #449, closed as
    /// such). Measured in release builds at roughly 25 ms per million
    /// live keys (200k: 5 ms, 1M: 25 ms, 2M: 52 ms), so at the default
    /// `--max-memory` of 256 MiB — on the order of 1.4M small entries —
    /// one ring change costs a single stall of a few tens of
    /// milliseconds, the same order as `sweep`'s own refill. See
    /// `docs/architecture.html` ("Known limits").
    pub fn keys(&self) -> Vec<Key> {
        self.keys_at(Instant::now())
    }

    fn keys_at(&self, now: Instant) -> Vec<Key> {
        self.slots
            .values()
            .flat_map(|sub_map| {
                sub_map
                    .entries
                    .iter()
                    .filter(move |(_, entry)| !entry.is_expired_at(now))
                    .map(move |(name, _)| Key::new(sub_map.name.clone(), name.clone()))
            })
            .collect()
    }

    /// The current value and remaining TTL for one key, same shape as one
    /// `entries()` row, without disturbing recency (`LruCache::peek`, not
    /// `get`). For staged node join's migration task, to re-check a key's *live*
    /// value right before sending it, instead of trusting whatever
    /// `entries()`'s snapshot captured at the start of the handoff — a
    /// concurrent client write between the snapshot and this key's turn
    /// would otherwise ship a stale value to the joining node. `None` if
    /// the key isn't present or has expired.
    pub fn peek_entry(&self, key: &Key) -> Option<(Key, Bytes, Option<Duration>)> {
        self.peek_entry_at(key, Instant::now())
    }

    /// `peek_entry` for a handoff sender (issue #970): `None` as well for
    /// a copy that is `migrated`-marked — dead since a join took the key
    /// away. The owners hold the live state, and a key they deleted or
    /// expired since the mark must not come back from here through a
    /// re-replication, a decommission drain or a later join's transfer.
    pub fn peek_live_entry(&self, key: &Key) -> Option<(Key, Bytes, Option<Duration>)> {
        if self.is_marked(key) {
            return None;
        }
        self.peek_entry(key)
    }

    fn peek_entry_at(&self, key: &Key, now: Instant) -> Option<(Key, Bytes, Option<Duration>)> {
        let entry = self.peek(key)?;

        if entry.is_expired_at(now) {
            return None;
        }

        let remaining_ttl = entry
            .expires_at
            .map(|expires_at| expires_at.saturating_duration_since(now));

        Some((key.clone(), entry.value.clone(), remaining_ttl))
    }

    /// Marks `key` as handed off during an staged node join migration this node
    /// was the source for. A no-op if the key is already marked or no
    /// longer present; `sweep` reclaims marked entries later. The
    /// namespace's `migrated` set holds its own copy of the key name (see
    /// its field docs), and a freshly marked key is charged that copy:
    /// its length plus `MARK_OVERHEAD_BYTES` (`mark_charge`) — the audit
    /// behind issue #19 flagged the duplicate as otherwise invisible to the
    /// memory limit. The namespace's name is not part of the charge: a mark
    /// does not copy it, and charging it per marked key once let a join
    /// that handed off many small keys under a long-named namespace inflate
    /// `used_bytes` by the name's length per key, evicting other
    /// namespaces' live entries for the length of the migration.
    pub fn mark_migrated_by(&mut self, key: &Key, join: JoinMarks) {
        let Some(namespace) = self
            .find_namespace(&key.namespace)
            .and_then(|id| self.slots.get_mut(&id))
        else {
            return;
        };

        trace!(
            &key.name,
            "mark key={} present={}",
            crate::trace::name(&key.name),
            namespace.entries.contains(&key.name[..])
        );
        // The name is copied, not cloned: a key from a `U` frame is a slice of
        // the received frame, value included, and a clone would pin all of it
        // for the life of the mark while only the name is charged below (the
        // same reason `insert_into` and `tombstone` copy theirs).
        if namespace.entries.contains(&key.name[..])
            && !namespace.migrated.contains_key(&key.name[..])
        {
            namespace
                .migrated
                .insert(Bytes::copy_from_slice(&key.name), join);
            let mark_bytes = mark_charge(&key.name);
            self.used_bytes += mark_bytes;
            self.marked += 1;
            // Credit the owning namespace too, so per-namespace accounting
            // (`stats`'s `/metrics` rows and `--namespace-budget`) stays
            // consistent with the global total mid-migration instead of the
            // namespace rows summing to less than `used_bytes`.
            namespace.used_bytes += mark_bytes;
        }
    }

    #[cfg(test)]
    pub fn mark_migrated(&mut self, key: &Key) {
        let confirmed = JoinMarks::default();
        confirmed.release();
        self.mark_migrated_by(key, confirmed);
    }

    /// Reverses `mark_migrated`: this node is keeping `key` after all (its
    /// migration was cancelled), so it must not be swept. A no-op if `key`
    /// wasn't marked. Does not touch `pending_removal` — a key already
    /// queued there by an earlier `sweep` refill finishes being removed
    /// regardless (see `sweep_at`), since cancellation only runs while
    /// `migration_in_progress` keeps `sweep` paused, so nothing this node
    /// marks can have reached `pending_removal` yet.
    #[cfg(test)]
    pub fn unmark_migrated(&mut self, key: &Key) {
        self.clear_migrated_mark(key);
    }

    /// `unmark_migrated` for every key in `keys` in one call. The two
    /// restores a node makes (an `M` superseding a completed handoff, an
    /// `X` abandoning one) used to send one command per marked key and
    /// await each before acking, about 12 µs a key on the single-threaded
    /// runtime: a node holding a million marked copies answered 12 s late,
    /// past discovery's wait for the ack. Returns how many were marked.
    pub fn unmark_migrated_many(&mut self, keys: &[Key]) -> usize {
        let before = self.marked;
        for key in keys {
            self.clear_migrated_mark(key);
        }
        before - self.marked
    }

    /// Issue #124: one consistent snapshot of the counters, accounting,
    /// and per-namespace breakdown, for the metrics endpoint. O(#live
    /// namespaces) — never a walk over entries. Every namespace gets a
    /// row; `stats_top` is the bounded form the endpoint uses, and the
    /// only one outside tests.
    #[cfg(test)]
    pub fn stats(&self) -> CacheStats {
        self.stats_top(usize::MAX)
    }

    /// `stats` with at most `largest` namespace rows, the largest by bytes
    /// (ties by name); `namespace_count` still counts them all. The
    /// endpoint renders only this many, and sorting every live namespace
    /// for the ones it then dropped stalled the cache task for every
    /// connection on each scrape (45 ms at 300,000 namespaces). The rows
    /// beyond `largest` are cut off with a selection, linear in the count,
    /// and only the kept rows are sorted.
    pub fn stats_top(&self, largest: usize) -> CacheStats {
        let order = |a: &NamespaceStats, b: &NamespaceStats| {
            b.used_bytes
                .cmp(&a.used_bytes)
                .then_with(|| a.namespace.cmp(&b.namespace))
        };
        let mut namespaces: Vec<NamespaceStats> = self
            .slots
            .values()
            .map(|sub_map| NamespaceStats {
                namespace: sub_map.name.clone(),
                entries: sub_map.entries.len(),
                used_bytes: sub_map.used_bytes,
                budget_bytes: sub_map.budget,
            })
            .collect();
        let namespace_count = namespaces.len();
        if largest == 0 {
            namespaces.clear();
        } else if namespaces.len() > largest {
            namespaces.select_nth_unstable_by(largest - 1, order);
            namespaces.truncate(largest);
        }
        // Deterministic output order (HashMap iteration isn't), largest
        // first — the read a capacity dashboard wants.
        namespaces.sort_by(order);

        CacheStats {
            namespace_count,
            used_bytes: self.used_bytes,
            max_memory_bytes: self.max_memory_bytes,
            entries: self.entry_count,
            hits: self.hits,
            misses: self.misses,
            sets: self.sets,
            deletes: self.deletes,
            evictions: self.evictions,
            expirations: self.expirations,
            incrs: self.incrs,
            cas_sets: self.cas_sets,
            cas_deletes: self.cas_deletes,
            touches: self.touches,
            touch_misses: self.touch_misses,
            namespaces,
        }
    }

    /// `CLEAR <ns>` (issue #106): removes the whole namespace in O(1) on
    /// the cache actor — its sub-map is one map removal, its byte share
    /// one subtraction — and frees the entries off the actor
    /// (`free_off_thread`), rather than scanning and unlinking them one
    /// by one here (which would stall every other command on the
    /// single-threaded cache actor for the whole walk, the Redis `KEYS`
    /// foot-gun). Returns how many entries went. The namespace's
    /// `migrated` marks go with it (they live in the sub-map) — the values
    /// they referred to no longer exist, and a mark must never outlive its
    /// value (a later write under the same key would otherwise inherit it
    /// and be swept, see `insert`). Its handoff tombstones go too, as
    /// `clear_all` drops them (`forget_tombstones_of`).
    pub fn clear(&mut self, namespace: &[u8]) -> usize {
        // A namespace that holds only tombstones has no slot (a sub-map
        // exists while it holds an entry), so this goes before the lookup.
        self.forget_tombstones_of(namespace);
        let Some(id) = self.namespaces.remove(namespace) else {
            return 0;
        };
        let dropped = self
            .slots
            .remove(&id)
            .expect("an indexed namespace has a slot");

        let removed = dropped.entries.len();
        self.entry_count -= removed;
        // `dropped.used_bytes` already includes this namespace's `migrated`
        // mark bytes (`mark_migrated` credits them to the sub-map), so this
        // one subtraction covers entries and marks alike — crediting
        // `used_bytes` per mark here would double-subtract bytes this line
        // already reclaimed. The name's own charge is released alongside.
        self.used_bytes -= dropped.used_bytes + name_charge(&dropped.name);
        self.marked -= dropped.migrated.len();
        free_off_thread(dropped, removed);

        removed
    }

    /// Whole-store flush (issue #106): every namespace, the default one
    /// included. Same shape as `clear`: O(#namespaces) on the actor, the
    /// entries freed off it.
    pub fn clear_all(&mut self) -> usize {
        let removed = self.entry_count;
        self.namespaces.clear();
        free_off_thread(std::mem::take(&mut self.slots), removed);
        self.tails.clear();
        self.entry_count = 0;
        self.used_bytes = 0;
        self.marked = 0;
        // Charged to `used_bytes`, which is 0 now; and nothing a handoff
        // read before this clear is anything the clear would not also
        // have covered on the sender.
        self.handoff_tombstones = HashMap::default();
        self.tombstone_order = VecDeque::new();
        self.tombstone_bytes = 0;
        // `used_bytes` is already 0; the marks' duplicate bytes and the
        // namespace name charges went with everything else.
        removed
    }

    /// Staged node join's active-deletion facility: reclaims entries marked by
    /// `mark_migrated`, and — since `get_at`/`delete_at` only expire a
    /// TTL'd entry lazily, on access — also proactively removes anything
    /// past its TTL, so an unread expired key doesn't sit in memory
    /// indefinitely. Removes at most `SWEEP_BUDGET` entries per call (the
    /// caller should call again while `has_sweep_backlog` says the backlog
    /// isn't drained yet), so one call can't stall every other cache
    /// command behind it for as long as a full pass over a large cache
    /// would take. Returns how many entries were actually removed this
    /// call. That says nothing about the backlog (issue #1939): a queued
    /// candidate may not be removable any more — rewritten or deleted by a
    /// client in the meantime, or a marked copy kept — so a call can
    /// remove fewer than `SWEEP_BUDGET` with most of the queue still
    /// pending.
    pub fn sweep(&mut self) -> usize {
        self.sweep_at(Instant::now(), true, None)
    }

    /// Whether the sweep's queue (`pending_removal`) still holds
    /// candidates: the next `sweep`/`sweep_keeping`/`sweep_expired` call
    /// continues this pass rather than starting a new one.
    pub fn has_sweep_backlog(&self) -> bool {
        !self.pending_removal.is_empty()
    }

    /// `sweep`, keeping — and unmarking — a marked copy of a key `owned`
    /// says to keep. A mark means a join took the key away; when that
    /// joiner is evicted the key is this node's again, and the copy it
    /// kept is the live one, not a dead one to reclaim. Without this, a
    /// put-if-absent re-replication arriving while the copy was still
    /// marked (the sweep pauses for as long as a later join's transfer
    /// runs) was refused as "present", and the sweep then deleted the
    /// copy it had refused the write for. Issue #970: `owned` is the
    /// caller's whole judgement (`SweepOwnership`), not bare ownership — a
    /// dead copy of a key this node owns again is let go when another
    /// current owner saw the writes it missed, and `handoff_set_if_absent`
    /// overwrites a marked copy, so that owner's re-replication brings the
    /// key back only if it still exists.
    pub fn sweep_keeping(&mut self, owned: &dyn Fn(&Key) -> bool) -> usize {
        self.sweep_at(Instant::now(), true, Some(owned))
    }

    /// `sweep` restricted to TTL expiry: marked entries are left alone.
    /// Issue #62: a source's dead copies must survive until discovery has
    /// actually completed the join they were handed off for — an
    /// abandoned join rolls the marks back instead — so the periodic
    /// sweep runs in this mode while that's still undecided.
    pub fn sweep_expired(&mut self) -> usize {
        self.sweep_at(Instant::now(), false, None)
    }

    fn sweep_at(
        &mut self,
        now: Instant,
        include_marked: bool,
        owned: Option<&dyn Fn(&Key) -> bool>,
    ) -> usize {
        // Expired tombstones give their charge back on the sweep, not only
        // when the next handoff delete happens to arrive.
        self.prune_tombstones(now);
        if self.pending_removal.is_empty() {
            self.pending_removal
                .extend(self.slots.values().flat_map(|sub_map| {
                    sub_map
                        .entries
                        .iter()
                        .filter(move |(_, entry)| entry.is_expired_at(now))
                        .map(move |(name, _)| Key::new(sub_map.name.clone(), name.clone()))
                }));
            // Marks stay in `migrated` until the moment of removal (not
            // drained here): the queue is only a snapshot of candidates,
            // and a key rewritten after this point clears its mark, which
            // the removability re-check below must still observe.
            if include_marked {
                self.pending_removal
                    .extend(self.slots.values().flat_map(|sub_map| {
                        sub_map
                            .migrated
                            .keys()
                            .map(move |name| Key::new(sub_map.name.clone(), name.clone()))
                    }));
            }
        }

        let mut removed = 0;

        for _ in 0..SWEEP_BUDGET {
            let Some(key) = self.pending_removal.pop_front() else {
                break;
            };

            // Re-check at removal time: the snapshot above may be stale —
            // the key may have been rewritten (mark cleared, or no longer
            // expired) since it was queued, and a fresh value must never
            // be swept on the strength of an old candidate entry.
            let marked = include_marked && self.is_marked(&key);
            let expired = self
                .peek(&key)
                .is_some_and(|entry| entry.is_expired_at(now));

            if marked {
                trace!(
                    &key.name,
                    "sweep key={} expired={} keep={}",
                    crate::trace::name(&key.name),
                    expired,
                    owned.is_some_and(|owned| owned(&key))
                );
            }
            if marked && !expired && owned.is_some_and(|owned| owned(&key)) {
                self.clear_migrated_mark(&key);
                continue;
            }

            if (marked || expired) && self.remove_entry(&key).is_some() {
                removed += 1;
                if marked {
                    self.forget_tombstone(&key);
                }
                // A marked reclaim is migration bookkeeping, not a
                // client-visible expiry — see the counter's field docs.
                if expired {
                    self.expirations += 1;
                }
            }
        }

        // A `VecDeque` keeps its capacity when it empties, and a burst of
        // expiries fills it with every expired key at once (64 bytes each,
        // outside `--max-memory`): let the allocation go with the last of
        // the queue instead of holding the burst's peak until the next
        // one. An empty deque with no capacity allocates nothing, and the
        // refill above allocates only for what it finds.
        if self.pending_removal.is_empty() {
            self.pending_removal = VecDeque::new();
        }

        removed
    }
}

#[cfg(test)]
mod properties;

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &[u8]) -> Key {
        Key::unnamespaced(Bytes::copy_from_slice(name))
    }

    fn namespaced(namespace: &[u8], name: &[u8]) -> Key {
        Key::new(
            Bytes::copy_from_slice(namespace),
            Bytes::copy_from_slice(name),
        )
    }

    const UNBOUNDED: usize = usize::MAX;

    // The global victim comes from the lazily-kept `tails` heap, not a scan
    // of every namespace. `evict_one` itself asserts (under test) that the
    // heap picked what a scan would; this drives it through a mixed
    // workload so that assertion sees promotions, overwrites, deletes,
    // namespaces emptying and being recreated, and a namespace budget.
    #[test]
    fn eviction_picks_the_globally_oldest_entry_under_a_mixed_workload() {
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };

        let mut cache = Cache::with_budgets(
            40 * (ENTRY_OVERHEAD_BYTES + 16),
            vec![(
                Bytes::from_static(b"budgeted"),
                6 * (ENTRY_OVERHEAD_BYTES + 16),
            )],
        );
        for _ in 0..20_000 {
            let namespace = format!("ns{}", next(25));
            let namespace: &[u8] = if next(10) == 0 {
                b"budgeted"
            } else {
                namespace.as_bytes()
            };
            let name = format!("k{}", next(12));
            let target = namespaced(namespace, name.as_bytes());
            match next(10) {
                0..=4 => cache.set(target, Bytes::from(vec![b'v'; 4 + next(8) as usize])),
                5..=7 => {
                    cache.get(&target);
                }
                8 => {
                    cache.delete(&target);
                }
                _ => {
                    cache.clear(namespace);
                }
            }
        }
        assert!(
            cache.evictions > 0,
            "the workload never hit memory pressure"
        );
    }

    // Items of dropped namespaces are only discarded when they surface in
    // `evict_one`, so without memory pressure (no evictions at all) the
    // heap must still be rebuilt rather than grow with every namespace ever
    // created.
    #[test]
    fn the_tails_heap_stays_bounded_when_namespaces_churn_without_evictions() {
        let mut cache = Cache::new(UNBOUNDED);
        let (mut peak, mut live) = (0, 0);
        for round in 0..5_000 {
            let target = namespaced(format!("tmp-{round}").as_bytes(), b"k");
            cache.set(target.clone(), Bytes::from_static(b"v"));
            live = live.max(cache.slots.len());
            peak = peak.max(cache.tails.len());
            assert!(cache.delete(&target));
        }
        assert_eq!(cache.evictions, 0);
        assert!(
            peak <= 2 * live + TAILS_SLACK + 1,
            "tails grew to {peak} with at most {live} live namespaces"
        );
    }

    #[test]
    fn gets_a_previously_set_value() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn get_returns_none_for_missing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        assert_eq!(cache.get(&key(b"missing")), None);
    }

    #[test]
    fn deletes_counts_client_deletes_of_live_entries_only() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(key(b"b"), Bytes::from_static(b"2"));

        assert!(cache.delete(&key(b"a")));
        assert!(!cache.delete(&key(b"a")));
        assert!(!cache.delete(&key(b"missing")));
        assert_eq!(cache.handoff_delete(&key(b"b")), HandoffDeleted::Removed);

        assert_eq!(cache.stats().deletes, 1);
    }

    #[test]
    fn delete_returns_true_for_existing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert!(cache.delete(&key(b"name")));
    }

    #[test]
    fn delete_returns_false_for_missing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        assert!(!cache.delete(&key(b"name")));
    }

    #[test]
    fn set_overwrites_existing_value() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.set(key(b"name"), Bytes::from_static(b"Bob"));

        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn deleted_value_can_no_longer_be_retrieved() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.delete(&key(b"name"));

        assert_eq!(cache.get(&key(b"name")), None);
    }

    #[test]
    fn gets_a_previously_set_value_with_ttl() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn incr_on_a_missing_key_returns_not_found() {
        let mut cache = Cache::new(UNBOUNDED);

        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::NotFound);
    }

    #[test]
    fn incr_adds_delta_to_the_stored_value() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"counter"), Bytes::from_static(b"10"));

        assert_eq!(cache.incr(&key(b"counter"), 5), IncrResult::Value(15, None));
        assert_eq!(cache.get(&key(b"counter")), Some(Bytes::from_static(b"15")));
    }

    #[test]
    fn incr_accepts_a_negative_delta() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"counter"), Bytes::from_static(b"10"));

        assert_eq!(cache.incr(&key(b"counter"), -3), IncrResult::Value(7, None));
    }

    #[test]
    fn incr_on_a_non_numeric_value_returns_not_numeric() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(cache.incr(&key(b"name"), 1), IncrResult::NotNumeric);
        // The value is untouched — a failed INCR never writes.
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn incr_rejects_a_leading_plus_sign() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"counter"), Bytes::from_static(b"+10"));

        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::NotNumeric);
    }

    #[test]
    fn incr_rejects_a_leading_zero() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"counter"), Bytes::from_static(b"010"));

        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::NotNumeric);
    }

    #[test]
    fn incr_that_would_overflow_i64_returns_not_numeric() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"counter"), Bytes::from(i64::MAX.to_string()));

        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::NotNumeric);
    }

    #[test]
    fn incr_on_an_expired_key_returns_not_found_and_removes_it() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set_with_ttl(key(b"counter"), Bytes::from_static(b"10"), Duration::ZERO);

        std::thread::sleep(Duration::from_millis(5));

        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::NotFound);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn incr_preserves_the_entrys_ttl() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set_with_ttl(
            key(b"counter"),
            Bytes::from_static(b"10"),
            Duration::from_secs(60),
        );

        let IncrResult::Value(11, Some(remaining)) = cache.incr(&key(b"counter"), 1) else {
            panic!("expected a value with a remaining TTL");
        };
        assert!(remaining <= Duration::from_secs(60) && remaining > Duration::from_secs(55));
    }

    #[test]
    fn incr_does_not_reset_a_missing_ttl_to_one() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"counter"), Bytes::from_static(b"10"));

        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::Value(11, None));
    }

    #[test]
    fn incr_is_scoped_to_its_namespace() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"ns", b"counter"), Bytes::from_static(b"10"));

        assert_eq!(
            cache.incr(&namespaced(b"ns", b"counter"), 1),
            IncrResult::Value(11, None)
        );
        assert_eq!(cache.incr(&key(b"counter"), 1), IncrResult::NotFound);
    }

    #[test]
    fn touch_sets_shortens_and_removes_a_ttl_without_changing_the_value() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        let now = Instant::now();

        // Extends: a key without a TTL gets one.
        assert_eq!(
            cache.touch_at(&key(b"name"), Some(Duration::from_secs(100)), false, now),
            Some((Bytes::from_static(b"Alice"), Some(Duration::from_secs(100))))
        );
        // Shortens.
        assert_eq!(
            cache.touch_at(&key(b"name"), Some(Duration::from_secs(10)), false, now),
            Some((Bytes::from_static(b"Alice"), Some(Duration::from_secs(10))))
        );
        assert!(
            cache
                .get_at(&key(b"name"), now + Duration::from_secs(9))
                .is_some()
        );
        assert_eq!(
            cache.get_at(&key(b"name"), now + Duration::from_secs(10)),
            None
        );
    }

    #[test]
    fn touch_without_a_ttl_removes_it() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );
        let now = Instant::now();

        assert_eq!(
            cache.touch_at(&key(b"name"), None, false, now),
            Some((Bytes::from_static(b"Alice"), None))
        );
        assert_eq!(
            cache.get_at(&key(b"name"), now + Duration::from_secs(1_000_000)),
            Some(Bytes::from_static(b"Alice"))
        );
    }

    #[test]
    fn touch_with_a_zero_ttl_expires_the_entry_at_once() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        let now = Instant::now();

        // The reply still carries the value; the next access is a miss.
        assert_eq!(
            cache.touch_at(&key(b"name"), Some(Duration::ZERO), false, now),
            Some((Bytes::from_static(b"Alice"), Some(Duration::ZERO)))
        );
        assert_eq!(cache.get_at(&key(b"name"), now), None);
    }

    #[test]
    fn touch_of_a_ttl_too_far_out_to_represent_means_no_expiry() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(
            cache.touch_at(&key(b"name"), Some(Duration::MAX), false, Instant::now()),
            Some((Bytes::from_static(b"Alice"), None))
        );
    }

    #[test]
    fn touch_of_a_missing_or_expired_key_is_a_miss_and_never_creates_it() {
        let mut cache = Cache::new(UNBOUNDED);
        let now = Instant::now();
        assert_eq!(cache.touch_at(&key(b"name"), None, true, now), None);
        assert_eq!(cache.len(), 0);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );
        let later = now + Duration::from_secs(6);
        assert_eq!(cache.touch_at(&key(b"name"), None, false, later), None);
        // The expired entry is reclaimed, not revived.
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.get_at(&key(b"name"), later), None);
    }

    #[test]
    fn touch_is_scoped_to_its_namespace() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"ns", b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(cache.touch(&key(b"name"), None, false), None);
        assert!(
            cache
                .touch(
                    &namespaced(b"ns", b"name"),
                    Some(Duration::from_secs(5)),
                    false
                )
                .is_some()
        );
    }

    #[test]
    fn touch_does_not_count_a_hit_or_a_miss_but_get_and_touch_does() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        cache.touch(&key(b"name"), None, false);
        cache.touch(&key(b"nope"), None, false);
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses), (0, 0));

        cache.touch(&key(b"name"), None, true);
        cache.touch(&key(b"nope"), None, true);
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses), (1, 1));
    }

    #[test]
    fn touch_counts_every_frame_and_the_ones_that_found_nothing() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set_with_ttl(
            key(b"short"),
            Bytes::from_static(b"v"),
            Duration::from_secs(5),
        );
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        let now = Instant::now();

        // A hit, a missing key and an expired one, plain and with `G`.
        cache.touch_at(&key(b"name"), None, false, now);
        cache.touch_at(&key(b"nope"), None, false, now);
        cache.touch_at(&key(b"short"), None, false, now + Duration::from_secs(6));
        cache.touch_at(&key(b"name"), None, true, now);
        cache.touch_at(&key(b"nope"), None, true, now);
        let stats = cache.stats();
        assert_eq!((stats.touches, stats.touch_misses), (5, 3));
        // The `G` miss is also a get miss; the plain ones are not.
        assert_eq!((stats.hits, stats.misses), (1, 1));
        assert_eq!(stats.expirations, 1);
    }

    #[test]
    fn touch_many_applies_one_ttl_to_every_live_key_and_creates_none() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_many(
            &namespace,
            [
                (Bytes::from_static(b"a"), Bytes::from_static(b"1")),
                (Bytes::from_static(b"c"), Bytes::from_static(b"3")),
            ],
            Some(Duration::from_secs(5)),
        );
        let names = [
            Bytes::from_static(b"a"),
            Bytes::from_static(b"b"),
            Bytes::from_static(b"c"),
        ];

        let results = cache.touch_many(
            &namespace,
            &names,
            Some(Duration::from_secs(100)),
            true,
            UNBOUNDED,
        );

        assert_eq!(
            results,
            vec![
                Some(Bytes::from_static(b"1")),
                None,
                Some(Bytes::from_static(b"3")),
            ]
        );
        assert_eq!(cache.stats().entries, 2);
        // Both outlive their old five seconds, and a zero TTL ends them.
        let later = Instant::now() + Duration::from_secs(50);
        assert!(cache.get_at(&namespaced(b"ns", b"a"), later).is_some());
        let results = cache.touch_many(&namespace, &names, Some(Duration::ZERO), false, UNBOUNDED);
        assert_eq!(results.iter().filter(|value| value.is_some()).count(), 2);
        assert_eq!(cache.get_at(&namespaced(b"ns", b"a"), Instant::now()), None);
    }

    #[test]
    fn touch_many_with_a_zero_ttl_answers_a_repeated_name_like_the_first() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_many(
            &namespace,
            [(Bytes::from_static(b"k"), Bytes::from_static(b"abc"))],
            None,
        );
        let names = [Bytes::from_static(b"k"), Bytes::from_static(b"k")];

        let results = cache.touch_many(&namespace, &names, Some(Duration::ZERO), true, UNBOUNDED);

        assert_eq!(
            results,
            vec![
                Some(Bytes::from_static(b"abc")),
                Some(Bytes::from_static(b"abc")),
            ]
        );
        let stats = cache.stats();
        assert_eq!((stats.touches, stats.touch_misses), (2, 0));
        assert_eq!((stats.hits, stats.misses), (2, 0));
        assert_eq!(cache.get_at(&namespaced(b"ns", b"k"), Instant::now()), None);

        // The reply bound still counts the repeat's bytes.
        cache.set_many(
            &namespace,
            [(Bytes::from_static(b"k"), Bytes::from_static(b"abc"))],
            None,
        );
        let results = cache.touch_many(&namespace, &names, Some(Duration::ZERO), true, 4);
        assert_eq!(results, vec![Some(Bytes::from_static(b"abc")), None]);
    }

    #[test]
    fn touch_many_without_a_ttl_removes_it() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_many(
            &namespace,
            [(Bytes::from_static(b"a"), Bytes::from_static(b"1"))],
            Some(Duration::from_secs(5)),
        );

        cache.touch_many(
            &namespace,
            &[Bytes::from_static(b"a")],
            None,
            false,
            UNBOUNDED,
        );

        let far = Instant::now() + Duration::from_secs(1_000_000);
        assert!(cache.get_at(&namespaced(b"ns", b"a"), far).is_some());
    }

    #[test]
    fn touch_many_resolves_the_namespace_once_however_many_keys() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = big_namespace(64 * 1024);
        let names = names(2_000);
        cache.set_many(
            &namespace,
            names
                .iter()
                .cloned()
                .map(|name| (name, Bytes::from_static(b"v"))),
            None,
        );
        let before = cache.name_lookups.get();

        let results = cache.touch_many(
            &namespace,
            &names,
            Some(Duration::from_secs(60)),
            true,
            UNBOUNDED,
        );

        assert_eq!(cache.name_lookups.get() - before, 1);
        assert!(
            results
                .iter()
                .all(|value| value.as_deref() == Some(&b"v"[..]))
        );
        assert_eq!(cache.stats().touches, 2_000);
    }

    #[test]
    fn touch_many_counts_each_key_and_only_a_get_form_counts_hits_and_misses() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_many(
            &namespace,
            [(Bytes::from_static(b"a"), Bytes::from_static(b"1"))],
            None,
        );
        let names = [
            Bytes::from_static(b"a"),
            Bytes::from_static(b"b"),
            Bytes::from_static(b"c"),
        ];

        cache.touch_many(&namespace, &names, None, false, UNBOUNDED);
        let stats = cache.stats();
        assert_eq!((stats.touches, stats.touch_misses), (3, 2));
        assert_eq!((stats.hits, stats.misses), (0, 0));

        cache.touch_many(&namespace, &names, None, true, UNBOUNDED);
        let stats = cache.stats();
        assert_eq!((stats.touches, stats.touch_misses), (6, 4));
        assert_eq!((stats.hits, stats.misses), (1, 2));
    }

    #[test]
    fn touch_many_leaves_a_value_that_does_not_fit_the_reply_untouched() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_many(
            &namespace,
            [
                (Bytes::from_static(b"a"), Bytes::from_static(b"1234")),
                (Bytes::from_static(b"b"), Bytes::from_static(b"123456")),
                (Bytes::from_static(b"c"), Bytes::from_static(b"12")),
                (Bytes::from_static(b"d"), Bytes::from_static(b"1234")),
            ],
            Some(Duration::from_secs(5)),
        );
        let names = ["a", "b", "c", "d"].map(|name| Bytes::copy_from_slice(name.as_bytes()));

        // Room for 6 bytes: `a` fits, `b` would pass it, `c` still fits and
        // reaches it, and `d` is not even looked at.
        let results = cache.touch_many(&namespace, &names, Some(Duration::from_secs(100)), true, 6);

        assert_eq!(
            results,
            vec![
                Some(Bytes::from_static(b"1234")),
                None,
                Some(Bytes::from_static(b"12")),
                None,
            ]
        );
        let later = Instant::now() + Duration::from_secs(50);
        assert!(cache.get_at(&namespaced(b"ns", b"a"), later).is_some());
        // `b` and `d` kept their old five seconds: the reply that left them
        // out is not one that refreshed them.
        assert_eq!(cache.get_at(&namespaced(b"ns", b"b"), later), None);
        assert_eq!(cache.get_at(&namespaced(b"ns", b"d"), later), None);
        assert!(cache.get_at(&namespaced(b"ns", b"c"), later).is_some());
        assert_eq!(cache.stats().touches, 2);
    }

    #[test]
    fn a_touch_forwarded_as_a_handoff_set_is_not_counted_as_a_touch() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.handoff_set(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Some(Duration::from_secs(10)),
            false,
        );
        let stats = cache.stats();
        assert_eq!((stats.touches, stats.touch_misses), (0, 0));
    }

    #[test]
    fn touch_leaves_the_byte_accounting_alone() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        let used = cache.used_bytes;

        cache.touch(&key(b"name"), Some(Duration::from_secs(5)), true);

        assert_eq!(cache.used_bytes, used);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn get_and_touch_protects_an_entry_from_eviction_but_a_plain_touch_does_not() {
        let room = 2 * (2 + 4 + ENTRY_OVERHEAD_BYTES);
        for (promote, k1_survives) in [(true, true), (false, false)] {
            let mut cache = Cache::new(room);
            cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));
            cache.set(key(b"k2"), Bytes::from_static(b"vvvv"));

            cache.touch(&key(b"k1"), Some(Duration::from_secs(60)), promote);
            cache.set(key(b"k3"), Bytes::from_static(b"vvvv"));

            assert_eq!(
                cache.peek(&key(b"k1")).is_some(),
                k1_survives,
                "promote = {promote}"
            );
            assert_eq!(
                cache.peek(&key(b"k2")).is_some(),
                !k1_survives,
                "promote = {promote}"
            );
        }
    }

    #[test]
    fn cas_set_with_absent_condition_succeeds_on_a_missing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Absent,
                Bytes::from_static(b"Alice"),
                None
            ),
            CasResult::Stored
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn cas_set_with_absent_condition_fails_when_the_key_exists() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Absent,
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Mismatch
        );
        // A failed CAS never writes.
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn cas_set_with_present_condition_succeeds_when_the_key_exists() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Present,
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Stored
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn cas_set_with_present_condition_fails_on_a_missing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Present,
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Mismatch
        );
        assert_eq!(cache.get(&key(b"name")), None);
    }

    #[test]
    fn cas_set_with_a_matching_digest_succeeds_and_replaces_the_value() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        let digest = content_digest(b"Alice");

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Digest(digest),
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Stored
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn cas_set_with_a_stale_digest_fails_and_leaves_the_value_untouched() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        let stale_digest = content_digest(b"someone-else");

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Digest(stale_digest),
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Mismatch
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn cas_set_with_a_digest_condition_fails_on_a_missing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Digest(content_digest(b"Alice")),
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Mismatch
        );
    }

    #[test]
    fn cas_set_on_an_expired_key_treats_it_as_absent() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set_with_ttl(key(b"name"), Bytes::from_static(b"Alice"), Duration::ZERO);
        std::thread::sleep(Duration::from_millis(5));

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Absent,
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Stored
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn cas_set_applies_the_given_ttl() {
        let mut cache = Cache::new(UNBOUNDED);

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Absent,
                Bytes::from_static(b"Alice"),
                Some(Duration::from_secs(60))
            ),
            CasResult::Stored
        );
        let (_, _, remaining) = cache.peek_entry(&key(b"name")).expect("entry must exist");
        let remaining = remaining.expect("a TTL was given");
        assert!(remaining <= Duration::from_secs(60) && remaining > Duration::from_secs(55));
    }

    #[test]
    fn cas_set_with_no_ttl_means_no_expiry() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.cas_set(
            &key(b"name"),
            CasCondition::Absent,
            Bytes::from_static(b"Alice"),
            None,
        );

        let (_, _, remaining) = cache.peek_entry(&key(b"name")).expect("entry must exist");
        assert_eq!(remaining, None);
    }

    #[test]
    fn cas_set_is_scoped_to_its_namespace() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"ns", b"name"), Bytes::from_static(b"Alice"));

        // The default-namespace key is absent, so `Absent` succeeds there
        // even though the same name exists under "ns".
        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Absent,
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Stored
        );
        assert_eq!(
            cache.get(&namespaced(b"ns", b"name")),
            Some(Bytes::from_static(b"Alice"))
        );
    }

    #[test]
    fn cas_delete_with_a_matching_digest_removes_the_key() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert!(cache.cas_delete(&key(b"name"), content_digest(b"Alice")));
        assert_eq!(cache.get(&key(b"name")), None);
    }

    #[test]
    fn cas_delete_with_a_stale_digest_fails_and_leaves_the_key() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert!(!cache.cas_delete(&key(b"name"), content_digest(b"someone-else")));
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn cas_delete_on_a_missing_key_fails() {
        let mut cache = Cache::new(UNBOUNDED);

        assert!(!cache.cas_delete(&key(b"name"), content_digest(b"Alice")));
    }

    #[test]
    fn a_large_values_digest_is_hashed_once_for_any_number_of_digest_conditions() {
        // Issue #1259: every `x`/`k` against a large value re-hashed all of
        // it on the cache actor; 1 MiB is half a millisecond per 55-byte
        // frame. The digest is kept until the value changes.
        let big = Bytes::from(vec![b'a'; DIGEST_CACHE_MIN_VALUE_BYTES]);
        let big_digest = content_digest(&big);
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"big"), big.clone());
        let before = DIGESTS_COMPUTED.with(|count| count.get());

        for _ in 0..5 {
            assert!(!cache.cas_delete(&key(b"big"), [0; 16]));
        }
        assert_eq!(
            cache.cas_set(
                &key(b"big"),
                CasCondition::Digest([1; 16]),
                Bytes::from_static(b"other"),
                None
            ),
            CasResult::Mismatch
        );
        assert_eq!(
            DIGESTS_COMPUTED.with(|count| count.get()) - before,
            1,
            "six digest conditions against one value must hash it once"
        );

        // A write replaces the value, and the kept digest goes with it.
        let changed = Bytes::from(vec![b'b'; DIGEST_CACHE_MIN_VALUE_BYTES]);
        cache.set(key(b"big"), changed.clone());
        assert!(!cache.cas_delete(&key(b"big"), big_digest));
        assert!(cache.cas_delete(&key(b"big"), content_digest(&changed)));

        // A small value is cheap to hash and is not given a kept digest.
        cache.set(key(b"small"), Bytes::from_static(b"Alice"));
        let before = DIGESTS_COMPUTED.with(|count| count.get());
        for _ in 0..3 {
            assert!(!cache.cas_delete(&key(b"small"), [0; 16]));
        }
        assert_eq!(DIGESTS_COMPUTED.with(|count| count.get()) - before, 3);
    }

    #[test]
    fn a_kept_digest_is_charged_and_given_back_with_the_value_it_describes() {
        let value = Bytes::from(vec![b'v'; DIGEST_CACHE_MIN_VALUE_BYTES]);
        let kept = digest_charge(b"k");
        let entry =
            |name_len: usize| name_len + DIGEST_CACHE_MIN_VALUE_BYTES + ENTRY_OVERHEAD_BYTES;

        // Charged when kept; replaced and removed with the value.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"k"), value.clone());
        assert_eq!(cache.used_bytes, entry(1));
        assert!(!cache.cas_delete(&key(b"k"), [0; 16]));
        assert!(!cache.cas_delete(&key(b"k"), [0; 16]));
        assert_eq!(cache.used_bytes, entry(1) + kept);
        cache.set(key(b"k"), value.clone());
        assert_eq!(cache.used_bytes, entry(1), "an overwrite drops the digest");
        assert!(!cache.cas_delete(&key(b"k"), [0; 16]));
        assert!(cache.delete(&key(b"k")));
        assert_eq!(cache.used_bytes, 0, "a delete drops the digest");

        // Evicted with the value: room for two entries, three are written.
        let mut cache = Cache::new(2 * entry(1) + kept);
        cache.set(key(b"a"), value.clone());
        assert!(!cache.cas_delete(&key(b"a"), [0; 16]));
        cache.set(key(b"b"), value.clone());
        cache.set(key(b"c"), value.clone());
        assert!(!cache.contains(&key(b"a")), "the oldest entry was evicted");
        assert_eq!(cache.used_bytes, 2 * entry(1));
        let (namespace_total, held): (usize, usize) = (
            cache.slots.values().map(|n| n.used_bytes).sum(),
            cache.used_bytes - name_charge(b""),
        );
        assert_eq!(namespace_total, held);

        // Cleared with the namespace.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"ns", b"k"), value.clone());
        assert!(!cache.cas_delete(&namespaced(b"ns", b"k"), [0; 16]));
        assert!(cache.used_bytes > entry(1));
        assert_eq!(cache.clear(b"ns"), 1);
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn a_mismatching_digest_check_on_a_full_cache_changes_nothing() {
        let value = Bytes::from(vec![b'v'; DIGEST_CACHE_MIN_VALUE_BYTES]);
        let name = |i: u8| key(&[i; 50_000]);
        let entry = 50_000 + DIGEST_CACHE_MIN_VALUE_BYTES + ENTRY_OVERHEAD_BYTES;
        let mut cache = Cache::new(10 * entry);
        for i in 0..10 {
            cache.set(name(i), value.clone());
        }

        for i in 0..10 {
            let condition = CasCondition::Digest([0; 16]);
            assert_eq!(
                cache.cas_set(&name(i), condition, Bytes::from_static(b"new"), None),
                CasResult::Mismatch
            );
            assert!(!cache.cas_delete(&name(i), [0; 16]));
        }

        assert_eq!(cache.used_bytes, 10 * entry);
        for i in 0..10 {
            assert_eq!(cache.get(&name(i)), Some(value.clone()));
        }
    }

    #[test]
    fn a_digest_is_kept_only_when_it_fits_the_memory_limit_and_the_budget() {
        let value = Bytes::from(vec![b'v'; DIGEST_CACHE_MIN_VALUE_BYTES]);
        let k = namespaced(b"ns", b"k");
        let in_namespace =
            1 + DIGEST_CACHE_MIN_VALUE_BYTES + ENTRY_OVERHEAD_BYTES + digest_charge(b"k");
        let in_cache = in_namespace + name_charge(b"ns");
        let hashes_for_two_checks = |max_memory: usize, budget: usize| {
            let budgets = vec![(Bytes::from_static(b"ns"), budget)];
            let mut cache = Cache::with_budgets(max_memory, budgets);
            cache.set(k.clone(), value.clone());
            let before = DIGESTS_COMPUTED.get();
            assert!(!cache.cas_delete(&k, [0; 16]));
            assert!(!cache.cas_delete(&k, [0; 16]));
            DIGESTS_COMPUTED.get() - before
        };

        assert_eq!(hashes_for_two_checks(in_cache, in_namespace), 1);
        assert_eq!(hashes_for_two_checks(in_cache - 1, in_namespace), 2);
        assert_eq!(hashes_for_two_checks(in_cache, in_namespace - 1), 2);
    }

    #[test]
    fn cas_set_digest_condition_is_sensitive_to_a_single_trailing_byte() {
        // Regression (issue #336): guards the `constant_time_eq` swap in
        // `condition_holds_at` against a broken refactor (e.g. comparing
        // the wrong slice, or stopping at the first mismatch and missing
        // a later differing byte) — a digest differing in only its last
        // byte must still be rejected.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        let mut almost_right = content_digest(b"Alice");
        *almost_right.last_mut().unwrap() ^= 0xff;

        assert_eq!(
            cache.cas_set(
                &key(b"name"),
                CasCondition::Digest(almost_right),
                Bytes::from_static(b"Bob"),
                None
            ),
            CasResult::Mismatch
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn content_digest_is_deterministic_and_sensitive_to_every_byte() {
        assert_eq!(content_digest(b"Alice"), content_digest(b"Alice"));
        assert_ne!(content_digest(b"Alice"), content_digest(b"alice"));
    }

    /// Issue #141: the cross-language pinned test vector — the same input
    /// and expected 32-hex-digit digest is duplicated into every SDK's
    /// test suite (same pattern as the DEFLATE and HRW FNV-1a vectors). A
    /// mismatch anywhere means CAS has silently stopped agreeing across
    /// languages.
    #[test]
    fn content_digest_matches_the_pinned_cross_language_vector() {
        let digest = content_digest(b"nanocached-cas-vector");
        let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(hex, "36287141940ca57acbd7695ccdde9d43");
    }

    #[test]
    fn parse_decimal_i64_accepts_zero_and_negative_zero_shaped_input() {
        assert_eq!(parse_decimal_i64(b"0"), Some(0));
    }

    #[test]
    fn parse_decimal_i64_rejects_empty_input() {
        assert_eq!(parse_decimal_i64(b""), None);
        assert_eq!(parse_decimal_i64(b"-"), None);
    }

    #[test]
    fn parse_decimal_i64_rejects_non_digit_bytes() {
        assert_eq!(parse_decimal_i64(b"12a"), None);
        assert_eq!(parse_decimal_i64(b"1.5"), None);
        assert_eq!(parse_decimal_i64(b" 1"), None);
    }

    #[test]
    fn parse_decimal_i64_handles_i64_min_specially() {
        assert_eq!(parse_decimal_i64(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_decimal_i64(b"9223372036854775807"), Some(i64::MAX));
        // One past either boundary doesn't fit.
        assert_eq!(parse_decimal_i64(b"-9223372036854775809"), None);
        assert_eq!(parse_decimal_i64(b"9223372036854775808"), None);
    }

    #[test]
    fn set_with_an_overflowing_ttl_never_expires_instead_of_panicking() {
        // A TTL near `u64::MAX` seconds overflows `Instant + Duration`, which
        // panics — taking down the whole cache actor. Such a value is stored
        // with no expiry instead: it must not panic, and the entry stays
        // retrievable arbitrarily far into the future.
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(u64::MAX),
        );

        let far_future = Instant::now() + Duration::from_secs(1_000_000_000);

        assert_eq!(
            cache.get_at(&key(b"name"), far_future),
            Some(Bytes::from_static(b"Alice"))
        );
    }

    #[test]
    fn delete_returns_true_before_expiration() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        assert!(cache.delete(&key(b"name")));
    }

    #[test]
    fn get_returns_value_before_expiration() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let future = Instant::now() + Duration::from_secs(4);

        assert_eq!(
            cache.get_at(&key(b"name"), future),
            Some(Bytes::from_static(b"Alice"))
        );
    }

    #[test]
    fn get_returns_none_after_expiration() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let future = Instant::now() + Duration::from_secs(6);

        assert_eq!(cache.get_at(&key(b"name"), future), None);
    }

    #[test]
    fn get_removes_expired_entry() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let future = Instant::now() + Duration::from_secs(6);

        cache.get_at(&key(b"name"), future);

        assert!(!cache.contains(&key(b"name")));
    }

    #[test]
    fn delete_returns_false_after_expiration() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let future = Instant::now() + Duration::from_secs(6);

        assert!(!cache.delete_at(&key(b"name"), future));
        // The delete removed the entry lazily; that is an expiration.
        assert_eq!(cache.stats().expirations, 1);
        assert!(!cache.contains(&key(b"name")));

        // A delete that finds nothing is not one.
        assert!(!cache.delete_at(&key(b"name"), future));
        assert_eq!(cache.stats().expirations, 1);
    }

    #[test]
    fn evicts_least_recently_used_entry_when_over_memory_limit() {
        // Each entry costs 2 (key) + 4 (value) + ENTRY_OVERHEAD_BYTES;
        // room for exactly two.
        let mut cache = Cache::new(2 * (2 + 4 + ENTRY_OVERHEAD_BYTES));

        cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));
        cache.set(key(b"k2"), Bytes::from_static(b"vvvv"));
        cache.set(key(b"k3"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&key(b"k1")), None);
        assert_eq!(cache.get(&key(b"k2")), Some(Bytes::from_static(b"vvvv")));
        assert_eq!(cache.get(&key(b"k3")), Some(Bytes::from_static(b"vvvv")));
    }

    #[test]
    fn get_protects_an_entry_from_eviction_by_marking_it_recently_used() {
        let mut cache = Cache::new(2 * (2 + 4 + ENTRY_OVERHEAD_BYTES));

        cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));
        cache.set(key(b"k2"), Bytes::from_static(b"vvvv"));

        cache.get(&key(b"k1"));

        cache.set(key(b"k3"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&key(b"k1")), Some(Bytes::from_static(b"vvvv")));
        assert_eq!(cache.get(&key(b"k2")), None);
        assert_eq!(cache.get(&key(b"k3")), Some(Bytes::from_static(b"vvvv")));
    }

    #[test]
    fn overwriting_a_key_does_not_double_count_memory_usage() {
        let mut cache = Cache::new(2 * (2 + 4 + ENTRY_OVERHEAD_BYTES));

        cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));
        cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));
        cache.set(key(b"k2"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&key(b"k1")), Some(Bytes::from_static(b"vvvv")));
        assert_eq!(cache.get(&key(b"k2")), Some(Bytes::from_static(b"vvvv")));
    }

    #[test]
    fn overwrite_accounts_for_a_shrinking_value_precisely() {
        // Post-eviction, "a" (shrunk to 1+1=2 data bytes) and "c" (1+5=6)
        // must fit (8 data bytes + 2 entries' overhead); "a"+"b"+"c"
        // together (12 data bytes + 3 entries' overhead) must not.
        let mut cache = Cache::new(2 * ENTRY_OVERHEAD_BYTES + 10);

        cache.set(key(b"a"), Bytes::from_static(b"XXX")); // size 4, used 4 + overhead
        cache.set(key(b"b"), Bytes::from_static(b"XXX")); // size 4, used 8 + 2*overhead
        cache.set(key(b"a"), Bytes::from_static(b"Z")); // shrinks to size 2, used 6 + 2*overhead
        cache.set(key(b"c"), Bytes::from_static(b"WWWWW")); // size 6, used 12 + 3*overhead: evicts LRU "b"

        assert_eq!(cache.get(&key(b"b")), None);
        assert_eq!(cache.get(&key(b"a")), Some(Bytes::from_static(b"Z")));
        assert_eq!(cache.get(&key(b"c")), Some(Bytes::from_static(b"WWWWW")));
    }

    #[test]
    fn eviction_loop_accounts_for_freed_bytes_precisely() {
        let mut cache = Cache::new(7 + 2 * ENTRY_OVERHEAD_BYTES);

        cache.set(key(b"a"), Bytes::from_static(b"X")); // size 2, used 2
        cache.set(key(b"b"), Bytes::from_static(b"X")); // size 2, used 4
        cache.set(key(b"c"), Bytes::from_static(b"X")); // size 2, used 6
        cache.set(key(b"d"), Bytes::from_static(b"WWW")); // size 4, used 10 > 7: evicts "a" then "b"

        assert_eq!(cache.get(&key(b"a")), None);
        assert_eq!(cache.get(&key(b"b")), None);
        assert_eq!(cache.get(&key(b"c")), Some(Bytes::from_static(b"X")));
        assert_eq!(cache.get(&key(b"d")), Some(Bytes::from_static(b"WWW")));
    }

    #[test]
    fn delete_frees_the_deleted_entrys_exact_byte_count() {
        let mut cache = Cache::new(10 + 2 * ENTRY_OVERHEAD_BYTES);

        cache.set(key(b"a"), Bytes::from_static(b"XXX")); // size 4
        cache.set(key(b"b"), Bytes::from_static(b"XXX")); // size 4, used 8
        cache.delete(&key(b"a")); // used 4
        cache.set(key(b"c"), Bytes::from_static(b"XXX")); // size 4, used 8, fits

        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"XXX")));
        assert_eq!(cache.get(&key(b"c")), Some(Bytes::from_static(b"XXX")));
    }

    #[test]
    fn delete_does_not_under_report_freed_bytes() {
        let mut cache = Cache::new(6 + 2 * ENTRY_OVERHEAD_BYTES);

        cache.set(key(b"a"), Bytes::from_static(b"XXX")); // size 4
        cache.set(key(b"b"), Bytes::from_static(b"X")); // size 2, used 6
        cache.delete(&key(b"a")); // used 2
        cache.set(key(b"c"), Bytes::from_static(b"WWWW")); // size 5, used 7 > 6: evicts "b"

        assert_eq!(cache.get(&key(b"b")), None);
        assert_eq!(cache.get(&key(b"c")), Some(Bytes::from_static(b"WWWW")));
    }

    #[test]
    fn per_entry_overhead_counts_toward_the_memory_limit_even_for_tiny_values() {
        // Two 2-byte entries (1-byte key + 1-byte value each) total 4 raw
        // data bytes — well under a 4-byte budget's raw accounting, but
        // each also costs ENTRY_OVERHEAD_BYTES of invisible bookkeeping,
        // so the second insert must evict the first.
        let mut cache = Cache::new(4);

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(key(b"b"), Bytes::from_static(b"2"));

        assert_eq!(cache.get(&key(b"a")), None);
        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"2")));
    }

    #[test]
    fn a_single_entry_larger_than_the_limit_is_kept_and_not_evicted() {
        let mut cache = Cache::new(4);

        cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&key(b"k1")), Some(Bytes::from_static(b"vvvv")));
    }

    #[test]
    fn delete_frees_memory_for_subsequent_inserts() {
        let mut cache = Cache::new(6);

        cache.set(key(b"k1"), Bytes::from_static(b"vvvv"));
        cache.delete(&key(b"k1"));
        cache.set(key(b"k2"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&key(b"k1")), None);
        assert_eq!(cache.get(&key(b"k2")), Some(Bytes::from_static(b"vvvv")));
    }

    #[test]
    fn a_fresh_namespaces_map_key_is_a_copy_not_a_slice_of_the_callers_buffer() {
        // Regression (issue #406): the parser slices `key.namespace`
        // zero-copy out of the request frame (like `key.name`/`value`,
        // which `insert` already re-copies for exactly this reason — see
        // its own comment). Using it as-is for a brand-new namespace's
        // `HashMap` key would pin whatever buffer it was sliced from —
        // potentially an entire pipelined read chunk — alive for as long
        // as the namespace exists, uncharged to `used_bytes`.
        let mut cache = Cache::new(UNBOUNDED);

        // A namespace name sliced out of a much larger shared buffer, the
        // same shape a zero-copy parse would produce.
        let mut backing = vec![0u8; 4096];
        backing[100..106].copy_from_slice(b"tenant");
        let backing = Bytes::from(backing);
        let namespace = backing.slice(100..106);
        assert_eq!(&namespace[..], b"tenant");

        cache.set(
            Key::new(namespace.clone(), Bytes::copy_from_slice(b"k")),
            Bytes::from_static(b"v"),
        );

        let stored_namespace = cache
            .namespaces
            .keys()
            .find(|stored| stored.as_ref() == b"tenant")
            .expect("the namespace was just inserted");

        assert_ne!(
            stored_namespace.as_ptr(),
            namespace.as_ptr(),
            "the namespace map key must be its own allocation, not a zero-copy slice of the \
             caller's buffer"
        );
    }

    #[test]
    fn namespaces_keep_the_same_key_name_apart() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"default"));
        cache.set(namespaced(b"users", b"name"), Bytes::from_static(b"users"));
        cache.set(
            namespaced(b"orders", b"name"),
            Bytes::from_static(b"orders"),
        );

        assert_eq!(cache.len(), 3);
        assert_eq!(
            cache.get(&key(b"name")),
            Some(Bytes::from_static(b"default"))
        );
        assert_eq!(
            cache.get(&namespaced(b"users", b"name")),
            Some(Bytes::from_static(b"users"))
        );
        assert_eq!(
            cache.get(&namespaced(b"orders", b"name")),
            Some(Bytes::from_static(b"orders"))
        );

        assert!(cache.delete(&namespaced(b"users", b"name")));
        assert_eq!(cache.get(&namespaced(b"users", b"name")), None);
        assert_eq!(
            cache.get(&key(b"name")),
            Some(Bytes::from_static(b"default"))
        );
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn an_emptied_namespace_releases_its_sub_map() {
        // The per-eviction scan is over *live* namespaces, so a namespace
        // must not linger once its last entry is gone.
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"b"), Bytes::from_static(b"2"));
        assert_eq!(cache.namespaces.len(), 1);

        cache.delete(&namespaced(b"users", b"a"));
        assert_eq!(cache.namespaces.len(), 1);
        cache.delete(&namespaced(b"users", b"b"));
        assert_eq!(cache.namespaces.len(), 0);
    }

    /// One entry's cost with a 2-byte key and 4-byte value — the shape
    /// every budget test below uses.
    const SMALL_ENTRY: usize = 2 + 4 + ENTRY_OVERHEAD_BYTES;

    #[test]
    fn a_namespace_over_its_budget_evicts_from_itself_oldest_first() {
        // Issue #127: the churny namespace pays for its own growth — the
        // other namespace's older entries survive untouched.
        let mut cache = Cache::with_budgets(
            UNBOUNDED,
            vec![(Bytes::from_static(b"hot"), 2 * SMALL_ENTRY)],
        );

        cache.set(namespaced(b"cold", b"c1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"hot", b"h1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"hot", b"h2"), Bytes::from_static(b"vvvv"));
        // The third hot entry breaches the 2-entry budget: h1 (hot's own
        // LRU victim) goes; cold — strictly older — stays.
        cache.set(namespaced(b"hot", b"h3"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&namespaced(b"hot", b"h1")), None);
        assert_eq!(
            cache.get(&namespaced(b"hot", b"h2")),
            Some(Bytes::from_static(b"vvvv"))
        );
        assert_eq!(
            cache.get(&namespaced(b"hot", b"h3")),
            Some(Bytes::from_static(b"vvvv"))
        );
        assert_eq!(
            cache.get(&namespaced(b"cold", b"c1")),
            Some(Bytes::from_static(b"vvvv"))
        );
        assert_eq!(cache.evictions, 1);
    }

    #[test]
    fn an_overwrite_that_grows_past_the_budget_evicts_within_the_namespace() {
        let mut cache = Cache::with_budgets(
            UNBOUNDED,
            vec![(Bytes::from_static(b"hot"), 2 * SMALL_ENTRY)],
        );

        cache.set(namespaced(b"hot", b"h1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"hot", b"h2"), Bytes::from_static(b"vvvv"));
        // Growing h2 by more than one entry's worth of bytes breaches the
        // budget without adding an entry — h1 must go.
        let grown = Bytes::from(vec![b'x'; 4 + SMALL_ENTRY]);
        cache.set(namespaced(b"hot", b"h2"), grown.clone());

        assert_eq!(cache.get(&namespaced(b"hot", b"h1")), None);
        assert_eq!(cache.get(&namespaced(b"hot", b"h2")), Some(grown));
    }

    #[test]
    fn a_single_entry_may_exceed_its_namespace_budget() {
        // Mirrors the global bound's floor: the entry just inserted is
        // never its own eviction victim.
        let mut cache =
            Cache::with_budgets(UNBOUNDED, vec![(Bytes::from_static(b"hot"), SMALL_ENTRY)]);

        let oversized = Bytes::from(vec![b'x'; 3 * SMALL_ENTRY]);
        cache.set(namespaced(b"hot", b"h1"), oversized.clone());

        assert_eq!(cache.get(&namespaced(b"hot", b"h1")), Some(oversized));
        assert_eq!(cache.evictions, 0);
    }

    #[test]
    fn a_budget_does_not_shield_a_namespace_from_the_global_lru() {
        // Issue #127: the global bound stays authoritative — a budgeted
        // namespace's oldest entry is still the global victim when the
        // whole cache is over --max-memory.
        let mut cache = Cache::with_budgets(
            2 * SMALL_ENTRY + name_charge(b"hot") + name_charge(b"cold"),
            vec![(Bytes::from_static(b"hot"), 10 * SMALL_ENTRY)],
        );

        cache.set(namespaced(b"hot", b"h1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"cold", b"c1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"cold", b"c2"), Bytes::from_static(b"vvvv"));

        // h1 was globally oldest; its namespace's generous budget didn't
        // protect it.
        assert_eq!(cache.get(&namespaced(b"hot", b"h1")), None);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn stats_report_the_namespace_budget() {
        let mut cache = Cache::with_budgets(UNBOUNDED, vec![(Bytes::from_static(b"hot"), 4096)]);
        cache.set(namespaced(b"hot", b"h1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"cold", b"c1"), Bytes::from_static(b"vvvv"));

        let stats = cache.stats();
        let budget = |name: &[u8]| {
            stats
                .namespaces
                .iter()
                .find(|row| row.namespace == name)
                .unwrap()
                .budget_bytes
        };
        assert_eq!(budget(b"hot"), Some(4096));
        assert_eq!(budget(b"cold"), None);
    }

    #[test]
    fn eviction_is_least_recently_used_across_namespaces() {
        // Each entry: 2-byte key + 4-byte value + overhead = 106; room for
        // exactly three, plus the three non-default namespaces' name
        // charges.
        let mut cache =
            Cache::new(3 * 106 + name_charge(b"x") + name_charge(b"y") + name_charge(b"z"));

        cache.set(namespaced(b"x", b"k1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"y", b"k2"), Bytes::from_static(b"vvvv"));
        cache.set(key(b"k3"), Bytes::from_static(b"vvvv"));

        // Touch `x/k1`: the global LRU is now `y/k2`, even though `x/k1`
        // is the tail of its own namespace's list.
        cache.get(&namespaced(b"x", b"k1"));

        cache.set(namespaced(b"z", b"k4"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&namespaced(b"y", b"k2")), None);
        assert_eq!(
            cache.get(&namespaced(b"x", b"k1")),
            Some(Bytes::from_static(b"vvvv"))
        );
        assert_eq!(cache.get(&key(b"k3")), Some(Bytes::from_static(b"vvvv")));
        assert_eq!(
            cache.get(&namespaced(b"z", b"k4")),
            Some(Bytes::from_static(b"vvvv"))
        );
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn eviction_follows_recency_within_a_namespace_too() {
        let mut cache =
            Cache::new(3 * (2 + 4 + ENTRY_OVERHEAD_BYTES) + name_charge(b"x") + name_charge(b"y"));

        cache.set(namespaced(b"x", b"k1"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"x", b"k2"), Bytes::from_static(b"vvvv"));
        cache.set(namespaced(b"x", b"k3"), Bytes::from_static(b"vvvv"));
        cache.get(&namespaced(b"x", b"k1"));

        cache.set(namespaced(b"y", b"k4"), Bytes::from_static(b"vvvv"));

        assert_eq!(cache.get(&namespaced(b"x", b"k2")), None);
        assert!(cache.get(&namespaced(b"x", b"k1")).is_some());
        assert!(cache.get(&namespaced(b"x", b"k3")).is_some());
    }

    #[test]
    fn keys_and_sweep_span_every_namespace() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set_with_ttl(
            namespaced(b"users", b"b"),
            Bytes::from_static(b"2"),
            Duration::from_secs(5),
        );
        cache.set(namespaced(b"orders", b"c"), Bytes::from_static(b"3"));
        cache.mark_migrated(&namespaced(b"orders", b"c"));

        let mut keys = cache.keys();
        keys.sort_by(|a, b| a.namespace.cmp(&b.namespace).then(a.name.cmp(&b.name)));
        assert_eq!(
            keys,
            vec![
                key(b"a"),
                namespaced(b"orders", b"c"),
                namespaced(b"users", b"b"),
            ]
        );

        let later = Instant::now() + Duration::from_secs(6);
        assert_eq!(cache.sweep_at(later, true, None), 2);
        assert_eq!(cache.keys_at(later), vec![key(b"a")]);
    }

    #[test]
    fn a_mark_is_scoped_to_its_namespace() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"k"), Bytes::from_static(b"default"));
        cache.set(namespaced(b"users", b"k"), Bytes::from_static(b"users"));
        cache.mark_migrated(&namespaced(b"users", b"k"));

        assert_eq!(cache.sweep(), 1);
        assert_eq!(cache.get(&key(b"k")), Some(Bytes::from_static(b"default")));
        assert_eq!(cache.get(&namespaced(b"users", b"k")), None);
    }

    #[test]
    fn clear_drops_one_namespace_and_its_bytes() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"22"));
        cache.set(namespaced(b"users", b"b"), Bytes::from_static(b"333"));
        let before = cache.used_bytes;

        assert_eq!(cache.clear(b"users"), 2);

        assert_eq!(cache.len(), 1);
        assert_eq!(cache.namespaces.len(), 1);
        assert_eq!(
            cache.used_bytes,
            before
                - (1 + 2 + ENTRY_OVERHEAD_BYTES)
                - (1 + 3 + ENTRY_OVERHEAD_BYTES)
                - name_charge(b"users")
        );
        assert_eq!(cache.get(&namespaced(b"users", b"a")), None);
        assert_eq!(cache.get(&key(b"a")), Some(Bytes::from_static(b"1")));

        // Clearing again, or a namespace that never existed, is a no-op.
        assert_eq!(cache.clear(b"users"), 0);
        assert_eq!(cache.clear(b"nope"), 0);
    }

    #[test]
    fn clear_and_clear_all_free_a_large_map_off_the_cache_thread() {
        use std::sync::atomic::Ordering::Relaxed;
        let mut cache = Cache::new(UNBOUNDED);
        let fill = |cache: &mut Cache, namespace: &[u8], count: usize| {
            for i in 0..count {
                cache.set(
                    namespaced(namespace, format!("k{i}").as_bytes()),
                    Bytes::from_static(b"v"),
                );
            }
        };

        // A small namespace is freed inline: a thread would cost more
        // than the free.
        fill(&mut cache, b"small", OFF_THREAD_FREE_MIN_ENTRIES - 1);
        let before = OFF_THREAD_FREES.load(Relaxed);
        assert_eq!(cache.clear(b"small"), OFF_THREAD_FREE_MIN_ENTRIES - 1);
        assert_eq!(OFF_THREAD_FREES.load(Relaxed), before);

        // At the threshold the map goes to a thread, and the accounting
        // is settled on the actor before it is freed.
        fill(&mut cache, b"big", OFF_THREAD_FREE_MIN_ENTRIES);
        assert_eq!(cache.clear(b"big"), OFF_THREAD_FREE_MIN_ENTRIES);
        assert_eq!(OFF_THREAD_FREES.load(Relaxed), before + 1);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.used_bytes, 0);
        assert_eq!(cache.get(&namespaced(b"big", b"k0")), None);

        // `clear_all` counts the store as a whole: two namespaces that
        // are each below the threshold go to one thread together.
        fill(&mut cache, b"left", OFF_THREAD_FREE_MIN_ENTRIES / 2);
        fill(&mut cache, b"right", OFF_THREAD_FREE_MIN_ENTRIES / 2);
        assert_eq!(cache.clear_all(), OFF_THREAD_FREE_MIN_ENTRIES);
        assert_eq!(OFF_THREAD_FREES.load(Relaxed), before + 2);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.used_bytes, 0);
        assert_eq!(cache.namespaces.len(), 0);
        assert!(cache.slots.is_empty());
    }

    #[test]
    fn clear_of_the_empty_namespace_is_the_default_one() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"2"));

        assert_eq!(cache.clear(b""), 1);
        assert_eq!(cache.get(&key(b"a")), None);
        assert_eq!(
            cache.get(&namespaced(b"users", b"a")),
            Some(Bytes::from_static(b"2"))
        );
    }

    #[test]
    fn clear_all_empties_the_store_and_its_accounting() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"2"));
        cache.mark_migrated(&key(b"a"));

        assert_eq!(cache.clear_all(), 2);

        assert_eq!(cache.len(), 0);
        assert_eq!(cache.used_bytes, 0);
        assert!(cache.namespaces.is_empty());
        assert_eq!(cache.marked, 0);
        assert_eq!(cache.get(&key(b"a")), None);
    }

    #[test]
    fn clear_drops_the_namespaces_handoff_tombstones_and_their_bytes() {
        let mut cache = Cache::new(UNBOUNDED);
        let deleted_at = Instant::now();
        let kept_entry = namespaced(b"other", b"live");
        cache.set(kept_entry.clone(), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"live"), Bytes::from_static(b"22"));
        let kept_tombstones = [key(b"gone"), namespaced(b"other", b"gone")];
        let cleared_tombstones = [
            namespaced(b"users", b"gone"),
            namespaced(b"users", b"gone-too"),
            // A namespace with a tombstone and no entry has no slot.
            namespaced(b"only-tombstones", b"gone"),
        ];
        for key in kept_tombstones.iter().chain(&cleared_tombstones) {
            cache.handoff_delete_at(key, deleted_at);
        }
        assert_eq!(cache.handoff_tombstones.len(), 5);

        assert_eq!(cache.clear(b"users"), 1);
        assert_eq!(cache.clear(b"only-tombstones"), 0);

        // Only the tombstones of the other namespaces are left, in both
        // containers, and `used_bytes` is what the survivors are charged.
        assert_eq!(cache.handoff_tombstones.len(), 2);
        assert_eq!(cache.tombstone_order.len(), 2);
        for key in &kept_tombstones {
            assert!(cache.tombstoned_at(key, deleted_at));
        }
        for key in &cleared_tombstones {
            assert!(!cache.tombstoned_at(key, deleted_at));
        }
        let expected = (4 + 1 + ENTRY_OVERHEAD_BYTES)
            + name_charge(b"other")
            + kept_tombstones.iter().map(tombstone_bytes).sum::<usize>();
        assert_eq!(cache.used_bytes, expected);

        // The key a clear emptied can be copied in put-if-absent again.
        assert!(matches!(
            cache.handoff_set_if_absent(
                &cleared_tombstones[0],
                Bytes::from_static(b"again"),
                None,
                false
            ),
            CasResult::Stored
        ));
        // The kept ones still refuse.
        assert!(matches!(
            cache.handoff_set_if_absent(&kept_tombstones[1], Bytes::from_static(b"x"), None, false),
            CasResult::Mismatch
        ));

        // The survivors expire and are credited back as before.
        cache.sweep_at(deleted_at + HANDOFF_TOMBSTONE_TTL, true, None);
        assert!(cache.handoff_tombstones.is_empty());
        assert!(cache.tombstone_order.is_empty());
        assert_eq!(
            cache.used_bytes,
            (4 + 1 + ENTRY_OVERHEAD_BYTES)
                + (4 + 5 + ENTRY_OVERHEAD_BYTES)
                + name_charge(b"other")
                + name_charge(b"users")
        );
    }

    #[test]
    fn clear_drops_the_namespaces_marks_so_a_later_write_is_not_swept() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"old"));
        cache.set(key(b"a"), Bytes::from_static(b"kept"));
        cache.mark_migrated(&namespaced(b"users", b"a"));
        cache.mark_migrated(&key(b"a"));
        let marked_bytes = cache.used_bytes;

        cache.clear(b"users");
        // The mark's duplicate bytes were credited back along with the
        // entry's own.
        assert_eq!(
            cache.used_bytes,
            marked_bytes
                - mark_charge(b"a")
                - (1 + 3 + ENTRY_OVERHEAD_BYTES)
                - name_charge(b"users")
        );

        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"new"));
        // Only the default namespace's mark survives the sweep.
        assert_eq!(cache.sweep(), 1);
        assert_eq!(
            cache.get(&namespaced(b"users", b"a")),
            Some(Bytes::from_static(b"new"))
        );
        assert_eq!(cache.get(&key(b"a")), None);
    }

    #[test]
    fn clear_keeps_eviction_accounting_honest() {
        // Per-namespace byte shares must track overwrites too, or a clear
        // after a value shrank/grew would leave `used_bytes` skewed and
        // the memory bound either over- or under-enforced.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"x", b"k"), Bytes::from_static(b"short"));
        cache.set(
            namespaced(b"x", b"k"),
            Bytes::from_static(b"much-longer-value"),
        );
        cache.set(namespaced(b"y", b"k"), Bytes::from_static(b"vvvv"));
        let y_bytes = 1 + 4 + ENTRY_OVERHEAD_BYTES + name_charge(b"y");

        cache.clear(b"x");
        assert_eq!(cache.used_bytes, y_bytes);
        cache.clear(b"y");
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn keys_includes_every_stored_key() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(key(b"b"), Bytes::from_static(b"2"));

        let mut keys = cache.keys();
        keys.sort_by(|a, b| a.name.cmp(&b.name));

        assert_eq!(keys, vec![key(b"a"), key(b"b")]);
    }

    #[test]
    fn keys_excludes_expired_keys() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let future = Instant::now() + Duration::from_secs(6);

        assert_eq!(cache.keys_at(future), Vec::<Key>::new());
    }

    #[test]
    fn keys_does_not_disturb_lru_order() {
        let mut cache = Cache::new(7 + 2 * ENTRY_OVERHEAD_BYTES);

        cache.set(key(b"a"), Bytes::from_static(b"XX")); // used 3
        cache.set(key(b"b"), Bytes::from_static(b"XX")); // used 6

        // If listing keys touched recency the same way `get` does, "a"
        // would become most-recently-used here and survive the eviction
        // below instead of "b".
        let _ = cache.keys();

        cache.set(key(b"c"), Bytes::from_static(b"XXX")); // evicts "a" (still LRU)

        assert_eq!(cache.get(&key(b"a")), None);
        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"XX")));
    }

    #[test]
    fn peek_entry_returns_the_current_value_and_remaining_ttl() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let (peeked, value, ttl) = cache.peek_entry(&key(b"name")).unwrap();

        assert_eq!(peeked, key(b"name"));
        assert_eq!(value, Bytes::from_static(b"Alice"));
        assert!(ttl.unwrap() <= Duration::from_secs(5));
    }

    #[test]
    fn peek_live_entry_is_none_for_a_dead_copy() {
        // Issue #970: a handoff sender never passes on a copy a join took
        // away; once the mark is released by a write the copy is live.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"k"), Bytes::from_static(b"v"));
        assert!(cache.peek_live_entry(&key(b"k")).is_some());
        cache.mark_migrated(&key(b"k"));
        assert!(
            cache.peek_entry(&key(b"k")).is_some(),
            "the copy is still there"
        );
        assert!(cache.peek_live_entry(&key(b"k")).is_none());
        cache.set(key(b"k"), Bytes::from_static(b"w"));
        assert_eq!(
            cache.peek_live_entry(&key(b"k")).map(|(_, v, _)| v),
            Some(Bytes::from_static(b"w"))
        );
    }

    #[test]
    fn peek_entry_is_none_for_a_missing_key() {
        let cache = Cache::new(UNBOUNDED);

        assert_eq!(cache.peek_entry(&key(b"missing")), None);
    }

    #[test]
    fn peek_entry_is_none_for_an_expired_key() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let future = Instant::now() + Duration::from_secs(6);

        assert_eq!(cache.peek_entry_at(&key(b"name"), future), None);
    }

    #[test]
    fn peek_entry_does_not_disturb_lru_order() {
        let mut cache = Cache::new(7 + 2 * ENTRY_OVERHEAD_BYTES);

        cache.set(key(b"a"), Bytes::from_static(b"XX"));
        cache.set(key(b"b"), Bytes::from_static(b"XX"));

        let _ = cache.peek_entry(&key(b"a"));

        cache.set(key(b"c"), Bytes::from_static(b"XXX")); // evicts "a" (still LRU)

        assert_eq!(cache.get(&key(b"a")), None);
        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"XX")));
    }

    #[test]
    fn mark_migrated_is_a_no_op_for_a_missing_key() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.mark_migrated(&key(b"missing"));

        assert_eq!(cache.sweep(), 0);
    }

    #[test]
    fn a_mark_does_not_pin_the_frame_its_key_was_sliced_from() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        // A key as the `U` arm parses it: a slice of the received frame.
        let frame = Bytes::from(vec![b'x'; 4096]);
        let mut frame_bytes = frame.to_vec();
        frame_bytes[100..104].copy_from_slice(b"name");
        let frame = Bytes::from(frame_bytes);
        let sliced = Key::new(Bytes::new(), frame.slice(100..104));
        let frame_range = frame.as_ptr() as usize..frame.as_ptr() as usize + frame.len();

        cache.mark_migrated(&sliced);

        let stored = cache
            .slots
            .values()
            .flat_map(|namespace| namespace.migrated.keys())
            .next()
            .expect("the key is marked");
        assert_eq!(&stored[..], b"name");
        assert!(
            !frame_range.contains(&(stored.as_ptr() as usize)),
            "the mark shares the frame's allocation"
        );
    }

    #[test]
    fn mark_migrated_does_not_remove_or_change_the_entry() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));

        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn mark_migrated_counts_the_marked_keys_duplicate_bytes_toward_the_limit() {
        // "a" (2 data bytes) then "b" (2 data bytes) together cost exactly
        // 2*(2+ENTRY_OVERHEAD_BYTES) — this budget leaves no slack.
        // Marking "a" first adds one more byte (its key, duplicated into
        // `migrated`) that a boundary this tight cannot absorb, so
        // inserting "b" must evict "a". Without the mark, both would fit.
        let mut cache = Cache::new(2 * (2 + ENTRY_OVERHEAD_BYTES));

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.mark_migrated(&key(b"a"));
        cache.set(key(b"b"), Bytes::from_static(b"2"));

        assert_eq!(cache.get(&key(b"a")), None);
        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"2")));
    }

    #[test]
    fn a_tombstone_is_charged_its_key_and_the_per_entry_overhead() {
        // Issue #1179: a tombstone used to be charged the bytes of its key
        // alone, so 1,000 of them under an 8-byte key added 8 KB to
        // `used_bytes` against the two map/queue slots and two allocations
        // each one really holds (about 250 B apart from the key).
        let mut cache = Cache::new(UNBOUNDED);
        let deleted_at = Instant::now();
        for index in 0..1_000_u32 {
            cache.handoff_delete_at(&key(&[b"k", &index.to_be_bytes()[..]].concat()), deleted_at);
        }

        assert_eq!(cache.handoff_tombstones.len(), 1_000);
        assert!(
            cache.used_bytes >= 1_000 * (5 + 200),
            "1,000 tombstones of 5-byte keys are charged {} bytes; the overhead is about 250 B each",
            cache.used_bytes
        );
        assert_eq!(cache.used_bytes, 1_000 * (5 + TOMBSTONE_OVERHEAD_BYTES));

        // Credited back in full when they expire.
        cache.sweep_at(deleted_at + HANDOFF_TOMBSTONE_TTL, true, None);
        assert!(cache.handoff_tombstones.is_empty());
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn a_mark_is_charged_its_key_copy_whatever_the_namespace_name_length() {
        // A mark copies the key, not the namespace's name, and is charged
        // accordingly. It used to be charged the name's length as well,
        // once per marked key: 1,000 one-byte keys marked under a 64 KiB
        // name added 64 MiB to `used_bytes` against about 85 KB actually
        // held, and the next write evicted other namespaces' live entries
        // to make room for the phantom.
        let long_name = vec![b'n'; 64 * 1024];
        let mut cache = Cache::new(UNBOUNDED);
        for index in 0..1_000_u32 {
            cache.set(
                namespaced(&long_name, &index.to_be_bytes()),
                Bytes::from_static(b"v"),
            );
        }
        let before = cache.used_bytes;

        for index in 0..1_000_u32 {
            cache.mark_migrated(&namespaced(&long_name, &index.to_be_bytes()));
        }

        assert_eq!(cache.marked, 1_000);
        assert_eq!(cache.used_bytes - before, 1_000 * mark_charge(&[0; 4]));
        assert_eq!(cache.used_bytes - before, 1_000 * (4 + MARK_OVERHEAD_BYTES));

        for index in 0..1_000_u32 {
            cache.unmark_migrated(&namespaced(&long_name, &index.to_be_bytes()));
        }
        assert_eq!(cache.used_bytes, before);
    }

    #[test]
    fn unmark_migrated_credits_back_the_marked_keys_duplicate_bytes() {
        // Same tight budget as above, but the mark is reversed before "b"
        // is inserted — both must now fit.
        let mut cache = Cache::new(2 * (2 + ENTRY_OVERHEAD_BYTES));

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.mark_migrated(&key(b"a"));
        cache.unmark_migrated(&key(b"a"));
        cache.set(key(b"b"), Bytes::from_static(b"2"));

        assert_eq!(cache.get(&key(b"a")), Some(Bytes::from_static(b"1")));
        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"2")));
    }

    #[test]
    fn unmark_migrated_many_clears_every_mark_in_one_call_and_counts_only_the_marked() {
        // The batched form a restore uses (issue #1026): one cache command
        // for the whole list instead of one round trip per key. Same
        // outcome as `unmark_migrated` per key — the marks are gone, the
        // duplicate bytes are credited back — and the count skips keys
        // that were never marked.
        let mut cache = Cache::new(1 << 20);
        let keys: Vec<Key> = (0..5u8).map(|i| key(&[b'k', i])).collect();
        for k in &keys {
            cache.set(k.clone(), Bytes::from_static(b"v"));
        }
        let before = cache.used_bytes;
        for k in &keys[..3] {
            cache.mark_migrated(k);
        }
        assert_eq!(cache.marked, 3);
        assert!(cache.used_bytes > before, "a mark is charged");

        assert_eq!(cache.unmark_migrated_many(&keys), 3);

        assert_eq!(cache.marked, 0);
        assert_eq!(cache.used_bytes, before);
        for k in &keys {
            assert_eq!(cache.get(k), Some(Bytes::from_static(b"v")));
        }
        assert_eq!(cache.unmark_migrated_many(&keys), 0);
        assert_eq!(cache.unmark_migrated_many(&[]), 0);
    }

    #[test]
    fn stats_top_keeps_the_largest_namespaces_in_order_and_counts_them_all() {
        // 1,000 namespaces of distinct sizes; the metrics endpoint asks for
        // the largest few. The rows it gets are the largest by bytes,
        // largest first, and the count still says how many exist.
        let mut cache = Cache::new(UNBOUNDED);
        for index in 0..1_000_u32 {
            let name = format!("ns-{index:04}");
            // Distinct sizes: namespace i holds a value of i + 1 bytes.
            cache.set(
                namespaced(name.as_bytes(), b"k"),
                Bytes::from(vec![b'v'; index as usize + 1]),
            );
        }

        let top = cache.stats_top(3);
        assert_eq!(top.namespace_count, 1_000);
        let names: Vec<&[u8]> = top.namespaces.iter().map(|n| &n.namespace[..]).collect();
        assert_eq!(names, [&b"ns-0999"[..], b"ns-0998", b"ns-0997"]);
        assert!(
            top.namespaces
                .windows(2)
                .all(|w| w[0].used_bytes >= w[1].used_bytes)
        );

        // The unbounded form lists them all, in the same order.
        let all = cache.stats();
        assert_eq!(all.namespace_count, 1_000);
        assert_eq!(all.namespaces.len(), 1_000);
        assert_eq!(all.namespaces[..3].len(), 3);
        assert!(
            all.namespaces[..3]
                .iter()
                .zip(&top.namespaces)
                .all(|(a, b)| a.namespace == b.namespace && a.used_bytes == b.used_bytes)
        );
        assert!(cache.stats_top(0).namespaces.is_empty());
        assert_eq!(cache.stats_top(0).namespace_count, 1_000);
        assert_eq!(cache.stats_top(5_000).namespaces.len(), 1_000);

        // Ties by bytes break by name, in both forms.
        let mut tied = Cache::new(UNBOUNDED);
        for name in [&b"b"[..], b"a", b"c"] {
            tied.set(namespaced(name, b"k"), Bytes::from_static(b"v"));
        }
        let tied_top = tied.stats_top(2);
        let names: Vec<&[u8]> = tied_top
            .namespaces
            .iter()
            .map(|n| &n.namespace[..])
            .collect();
        assert_eq!(names, [&b"a"[..], b"b"]);
    }

    #[test]
    fn per_namespace_used_bytes_stay_consistent_with_the_global_total_across_marks() {
        // Regression (pass-7 audit): `mark_migrated` used to credit the
        // duplicate mark bytes to the global `used_bytes` only, so mid-
        // migration the per-namespace rows summed to LESS than the global
        // total (an observable /metrics mismatch, and a slightly loose
        // `--namespace-budget`). The two must agree through every mark
        // lifecycle: mark, unmark, overwrite, eviction, and CLEAR.
        let consistent = |cache: &Cache| {
            let stats = cache.stats();
            let per_ns: usize = stats
                .namespaces
                .iter()
                .map(|n| n.used_bytes + name_charge(&n.namespace))
                .sum();
            assert_eq!(
                per_ns, stats.used_bytes,
                "namespace rows (plus their name charges) must sum to the global used_bytes"
            );
        };

        let mut cache = Cache::new(UNBOUNDED);
        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"b"), Bytes::from_static(b"2"));
        cache.set(namespaced(b"orders", b"c"), Bytes::from_static(b"3"));
        consistent(&cache);

        cache.mark_migrated(&namespaced(b"users", b"a"));
        cache.mark_migrated(&namespaced(b"orders", b"c"));
        consistent(&cache);

        // Unmark one, overwrite another (overwrite clears its mark).
        cache.unmark_migrated(&namespaced(b"users", b"a"));
        cache.set(namespaced(b"orders", b"c"), Bytes::from_static(b"33"));
        consistent(&cache);

        // Re-mark, then CLEAR the whole namespace out from under the mark.
        cache.mark_migrated(&namespaced(b"orders", b"c"));
        consistent(&cache);
        cache.clear(b"orders");
        consistent(&cache);
    }

    #[test]
    fn evicting_a_marked_entry_keeps_namespace_and_global_bytes_consistent() {
        // The eviction path drops the sub-map (when it empties) before
        // clearing the mark, so the per-namespace credit must not be
        // double-subtracted. A budget tight enough to force an eviction of
        // a marked, still-present entry exercises exactly that ordering.
        let mut cache = Cache::new(2 * (2 + ENTRY_OVERHEAD_BYTES) + name_charge(b"ns"));
        cache.set(namespaced(b"ns", b"a"), Bytes::from_static(b"1"));
        cache.mark_migrated(&namespaced(b"ns", b"a"));
        // Inserting past the budget evicts the marked "a".
        cache.set(namespaced(b"ns", b"b"), Bytes::from_static(b"2"));

        let stats = cache.stats();
        let per_ns: usize = stats.namespaces.iter().map(|n| n.used_bytes).sum();
        assert_eq!(per_ns + name_charge(b"ns"), stats.used_bytes);
        assert_eq!(cache.get(&namespaced(b"ns", b"a")), None);
    }

    #[test]
    fn marking_an_already_marked_key_does_not_double_count_its_bytes() {
        let mut cache = Cache::new(2 * (2 + ENTRY_OVERHEAD_BYTES));

        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.mark_migrated(&key(b"a"));
        cache.mark_migrated(&key(b"a")); // already marked — must not charge twice
        cache.unmark_migrated(&key(b"a")); // one unmark fully reverses one mark

        cache.set(key(b"b"), Bytes::from_static(b"2"));

        assert_eq!(cache.get(&key(b"a")), Some(Bytes::from_static(b"1")));
        assert_eq!(cache.get(&key(b"b")), Some(Bytes::from_static(b"2")));
    }

    #[test]
    fn sweep_keeps_and_unmarks_a_marked_copy_of_a_key_this_node_owns() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"mine"), Bytes::from_static(b"1"));
        cache.set(key(b"theirs"), Bytes::from_static(b"2"));
        cache.mark_migrated(&key(b"mine"));
        cache.mark_migrated(&key(b"theirs"));

        // The joiner that took "mine" was evicted: this node owns it again,
        // so its copy is live and stays; "theirs" is still a dead copy.
        let removed = cache.sweep_keeping(&|k: &Key| k.name == b"mine"[..]);
        assert_eq!(removed, 1);
        assert_eq!(cache.get(&key(b"mine")), Some(Bytes::from_static(b"1")));
        assert!(!cache.is_marked(&key(b"mine")));
        assert_eq!(cache.get(&key(b"theirs")), None);

        // Unmarked, the copy is what a put-if-absent re-replication finds
        // present — correctly — and a later sweep leaves it alone.
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"mine"), Bytes::from_static(b"old"), None, false),
            CasResult::Mismatch
        ));
        assert_eq!(cache.sweep(), 0);
        assert_eq!(cache.get(&key(b"mine")), Some(Bytes::from_static(b"1")));
    }

    #[test]
    fn a_put_if_absent_handoff_is_refused_over_a_mark_until_its_own_join_is_confirmed() {
        let mut cache = Cache::new(UNBOUNDED);
        let (join, other_join) = (JoinMarks::default(), JoinMarks::default());
        cache.set(key(b"k"), Bytes::from_static(b"newer"));
        cache.mark_migrated_by(&key(b"k"), join.clone());

        other_join.release();
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"older"), None, false),
            CasResult::Mismatch
        ));
        cache.unmark_migrated(&key(b"k"));
        assert_eq!(
            cache.get(&key(b"k")),
            Some(Bytes::from_static(b"newer")),
            "an abandoned join leaves the copy as it was"
        );

        cache.mark_migrated_by(&key(b"k"), join.clone());
        join.release();
        cache.mark_migrated_by(&key(b"k"), JoinMarks::default());
        assert!(
            matches!(
                cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"fresh"), None, false),
                CasResult::Stored
            ),
            "a later join does not make a confirmed join's dead copy current"
        );
        assert_eq!(cache.get(&key(b"k")), Some(Bytes::from_static(b"fresh")));
    }

    #[test]
    fn a_put_if_absent_handoff_overwrites_a_marked_copy_and_clears_the_mark() {
        // Issue #970: the sender saw every write since the join took the
        // key away; the dead copy here may predate a delete or a rewrite.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"k"), Bytes::from_static(b"old"));
        cache.mark_migrated(&key(b"k"));
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"new"), None, false),
            CasResult::Stored
        ));
        assert_eq!(cache.get(&key(b"k")), Some(Bytes::from_static(b"new")));
        assert!(!cache.is_marked(&key(b"k")));
        // Live and unmarked, the copy is present: a second put-if-absent
        // is refused, as before.
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"newer"), None, false),
            CasResult::Mismatch
        ));
        assert_eq!(cache.get(&key(b"k")), Some(Bytes::from_static(b"new")));
        // A marked copy under a live tombstone is still refused: the
        // delete the tombstone records is newer than what the sender read.
        cache.set(key(b"t"), Bytes::from_static(b"old"));
        cache.mark_migrated(&key(b"t"));
        assert_eq!(cache.handoff_delete(&key(b"t")), HandoffDeleted::Removed);
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"t"), Bytes::from_static(b"back"), None, false),
            CasResult::Mismatch
        ));
        assert_eq!(cache.get(&key(b"t")), None);
    }

    #[test]
    fn sweeping_a_dead_copy_written_under_a_tombstone_drops_the_tombstone() {
        // A relayed delete, then the value created again (a handoff write,
        // which a tombstone does not refuse), then a join takes the key:
        // the copy is dead, and the sweep removes it. The tombstone
        // records a delete older than that copy; kept, it would refuse the
        // fresh copy an owner offers once this node owns the key again.
        let mut cache = Cache::new(UNBOUNDED);
        let before = cache.used_bytes;
        assert_eq!(cache.handoff_delete(&key(b"k")), HandoffDeleted::Absent);
        cache.handoff_set(key(b"k"), Bytes::from_static(b"new"), None, false);
        cache.mark_migrated(&key(b"k"));
        assert_eq!(cache.sweep_keeping(&|_| false), 1);
        assert_eq!(cache.get(&key(b"k")), None);
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"back"), None, false),
            CasResult::Stored
        ));
        assert_eq!(cache.get(&key(b"k")), Some(Bytes::from_static(b"back")));
        // The tombstone's charge went with it.
        cache.delete(&key(b"k"));
        assert_eq!(cache.used_bytes, before);
    }

    #[test]
    fn a_live_copy_under_a_tombstone_keeps_it_and_so_refuses_a_stale_copy() {
        // Nothing removed: the key is present, which refuses a put-if-absent
        // copy by itself, and the tombstone stays for the day it is not.
        let mut cache = Cache::new(UNBOUNDED);
        cache.handoff_delete(&key(b"k"));
        cache.handoff_set(key(b"k"), Bytes::from_static(b"new"), None, false);
        assert_eq!(cache.sweep_keeping(&|_| false), 0);
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"old"), None, false),
            CasResult::Mismatch
        ));
        // A client delete leaves no tombstone of its own and keeps this one.
        cache.delete(&key(b"k"));
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"old"), None, false),
            CasResult::Mismatch
        ));
    }

    #[test]
    fn reclaiming_an_unowned_copy_written_under_a_tombstone_drops_the_tombstone() {
        let mut cache = Cache::new(UNBOUNDED);
        cache.handoff_delete(&key(b"k"));
        cache.handoff_set(key(b"k"), Bytes::from_static(b"new"), None, false);
        let report = cache.reclaim_unowned(&[key(b"k")], &|_| false, Duration::ZERO);
        assert_eq!(report.removed, 1);
        assert!(matches!(
            cache.handoff_set_if_absent(&key(b"k"), Bytes::from_static(b"back"), None, false),
            CasResult::Stored
        ));
    }

    #[test]
    fn sweep_expired_leaves_marked_entries_alone() {
        // Issue #62: until the join is confirmed, a dead copy must not be
        // reclaimed — only TTL expiry is swept in this mode.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"dead"), Bytes::from_static(b"copy"));
        cache.mark_migrated(&key(b"dead"));
        cache.set_with_ttl(
            key(b"ttl"),
            Bytes::from_static(b"x"),
            Duration::from_secs(1),
        );
        let later = Instant::now() + Duration::from_secs(2);

        assert_eq!(cache.sweep_at(later, false, None), 1);
        assert_eq!(cache.get(&key(b"dead")), Some(Bytes::from_static(b"copy")));
        assert!(cache.get_at(&key(b"ttl"), later).is_none());

        // The mark is still in force once marks are swept again.
        assert_eq!(cache.sweep_at(later, true, None), 1);
        assert!(cache.get(&key(b"dead")).is_none());
    }

    #[test]
    fn sweep_does_not_remove_a_value_rewritten_after_its_mark() {
        // Regression for issue #2: a mark refers to the value that was
        // handed off, not to the key forever — deleting the marked value
        // and writing a fresh one must not condemn the fresh one.
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));
        cache.delete(&key(b"name"));
        cache.set(key(b"name"), Bytes::from_static(b"Bob"));

        assert_eq!(cache.sweep(), 0);
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn overwriting_a_marked_key_clears_the_mark() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));
        cache.set(key(b"name"), Bytes::from_static(b"Bob"));

        assert_eq!(cache.sweep(), 0);
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn eviction_clears_the_mark_for_the_evicted_key() {
        // Room for roughly one small entry at a time, so the second set
        // evicts the first.
        let mut cache = Cache::new(16);

        cache.set(key(b"aaaa"), Bytes::from_static(b"11111111"));
        cache.mark_migrated(&key(b"aaaa"));
        cache.set(key(b"bbbb"), Bytes::from_static(b"22222222")); // evicts "aaaa"
        cache.set(key(b"aaaa"), Bytes::from_static(b"33333333")); // fresh value

        cache.sweep();
        assert_eq!(
            cache.get(&key(b"aaaa")),
            Some(Bytes::from_static(b"33333333"))
        );
    }

    #[test]
    fn a_key_rewritten_while_queued_for_removal_survives_the_sweep() {
        // Regression for the same staleness through `pending_removal`: with
        // more expired keys than one sweep's budget, a key can sit queued
        // across sweeps; rewriting it fresh in that window must not let the
        // stale queue entry delete the new value.
        let mut cache = Cache::new(UNBOUNDED);
        let now = Instant::now();

        for i in 0..(SWEEP_BUDGET + 1) {
            cache.set_with_ttl(
                Key::from(Bytes::from(format!("key-{i}"))),
                Bytes::from_static(b"old"),
                Duration::from_secs(1),
            );
        }

        let later = now + Duration::from_secs(60);
        assert_eq!(cache.sweep_at(later, true, None), SWEEP_BUDGET);

        // Exactly one expired key remains, and it is still queued. Rewrite
        // it with a fresh, unexpiring value before the next sweep round.
        let leftover = cache
            .keys_at(Instant::now())
            .into_iter()
            .next()
            .expect("one expired entry should remain after the budgeted sweep");
        cache.set(leftover.clone(), Bytes::from_static(b"fresh"));

        cache.sweep_at(later, true, None);
        assert_eq!(
            cache.get_at(&leftover, later),
            Some(Bytes::from_static(b"fresh"))
        );
    }

    #[test]
    fn a_drained_sweep_queue_gives_its_memory_back() {
        // Issue #1280: the queue is filled with every expired key at once
        // and drained in `SWEEP_BUDGET` bites, and a `VecDeque` keeps its
        // capacity when it empties: after one large expiry burst the node
        // held 64 bytes per key of the burst's peak outside `--max-memory`
        // for good (2^19 slots, 32 MiB, for 500,000 expired keys).
        let mut cache = Cache::new(UNBOUNDED);
        let now = Instant::now();
        let keys = 50 * SWEEP_BUDGET;
        for i in 0..keys {
            cache.set_with_ttl(
                Key::from(Bytes::from(format!("key-{i}"))),
                Bytes::from_static(b"v"),
                Duration::from_secs(1),
            );
        }

        let later = now + Duration::from_secs(60);
        assert_eq!(cache.sweep_at(later, true, None), SWEEP_BUDGET);
        assert!(
            cache.pending_removal.capacity() >= keys - SWEEP_BUDGET,
            "the queue holds the burst while it is being worked off"
        );
        let mut removed = SWEEP_BUDGET;
        loop {
            let this_round = cache.sweep_at(later, true, None);
            removed += this_round;
            if !cache.has_sweep_backlog() {
                break;
            }
        }
        assert_eq!(removed, keys);
        assert_eq!(cache.len(), 0);
        assert!(
            cache.pending_removal.capacity() <= SWEEP_BUDGET,
            "a drained queue keeps room for {} keys",
            cache.pending_removal.capacity()
        );
    }

    #[test]
    fn the_last_mark_to_go_gives_the_mark_maps_memory_back() {
        type Release = fn(&mut Cache, &[Key]);
        let releases: [Release; 3] = [
            |cache, _| while cache.sweep() > 0 {},
            |cache, keys| {
                cache.unmark_migrated_many(keys);
            },
            |cache, keys| {
                for key in keys {
                    cache.set(key.clone(), Bytes::from_static(b"new"));
                }
            },
        ];
        for release in releases {
            let mut cache = Cache::new(UNBOUNDED);
            cache.set(key(b"kept"), Bytes::from_static(b"v"));
            let keys: Vec<Key> = names(10_000).into_iter().map(Key::from).collect();
            for key in &keys {
                cache.set(key.clone(), Bytes::from_static(b"v"));
                cache.mark_migrated(key);
            }
            let capacity = |cache: &Cache| -> usize {
                cache.slots.values().map(|n| n.migrated.capacity()).sum()
            };
            assert!(capacity(&cache) >= keys.len());

            release(&mut cache, &keys);

            assert!(cache.contains(&key(b"kept")));
            assert_eq!(capacity(&cache), 0);
        }
    }

    #[test]
    fn the_last_kept_digest_to_go_gives_the_digest_maps_memory_back() {
        let mut cache = Cache::new(UNBOUNDED);
        let value = Bytes::from(vec![b'v'; DIGEST_CACHE_MIN_VALUE_BYTES]);
        cache.set(key(b"kept"), Bytes::from_static(b"v"));
        let keys: Vec<Key> = names(1_000).into_iter().map(Key::from).collect();
        for key in &keys {
            cache.set(key.clone(), value.clone());
            assert!(!cache.cas_delete(key, [0; 16]));
        }
        let capacity =
            |cache: &Cache| -> usize { cache.slots.values().map(|n| n.digests.capacity()).sum() };
        assert!(capacity(&cache) >= keys.len());

        for key in &keys {
            assert!(cache.delete(key));
        }

        assert!(cache.contains(&key(b"kept")));
        assert_eq!(capacity(&cache), 0);
    }

    #[test]
    fn the_last_tombstone_to_go_gives_the_tombstones_memory_back() {
        type Release = fn(&mut Cache, &[Key], Instant);
        let releases: [Release; 4] = [
            |cache, _, t0| {
                cache.sweep_at(t0 + HANDOFF_TOMBSTONE_TTL, true, None);
            },
            |cache, keys, _| {
                for key in keys {
                    cache.forget_tombstone(key);
                }
            },
            |cache, _, _| {
                cache.clear(b"");
            },
            |cache, _, _| {
                cache.clear_all();
            },
        ];
        for release in releases {
            let mut cache = Cache::new(UNBOUNDED);
            let t0 = Instant::now();
            let keys: Vec<Key> = names(10_000).into_iter().map(Key::from).collect();
            for key in &keys {
                cache.handoff_delete_at(key, t0);
            }
            assert!(cache.handoff_tombstones.capacity() >= keys.len());
            assert!(cache.tombstone_order.capacity() >= keys.len());

            release(&mut cache, &keys, t0);

            assert_eq!(cache.handoff_tombstones.capacity(), 0);
            assert_eq!(cache.tombstone_order.capacity(), 0);
        }
    }

    #[test]
    fn a_rewritten_queued_key_does_not_end_the_sweep_pass() {
        // Issue #1939: `run_sweep` went on only while a call removed a
        // full budget. A queued key rewritten between two calls is popped
        // and kept, so its batch removed 1,999 and the pass stopped with
        // 6,000 expired keys still queued for the next interval.
        let mut cache = Cache::new(UNBOUNDED);
        let total = 5 * SWEEP_BUDGET;
        for i in 0..total {
            cache.set_with_ttl(
                Key::from(Bytes::from(format!("key-{i}"))),
                Bytes::from_static(b"v"),
                Duration::from_secs(1),
            );
        }
        let later = Instant::now() + Duration::from_secs(60);
        assert_eq!(cache.sweep_at(later, true, None), SWEEP_BUDGET);
        assert!(cache.has_sweep_backlog());
        let rewritten = cache.pending_removal.back().unwrap().clone();
        cache.set(rewritten.clone(), Bytes::from_static(b"fresh"));

        let mut calls = vec![SWEEP_BUDGET];
        while cache.has_sweep_backlog() {
            calls.push(cache.sweep_at(later, true, None));
        }
        assert_eq!(calls, [2_000, 2_000, 2_000, 2_000, 1_999]);
        assert_eq!(cache.len(), 1, "every expired key is gone in one pass");
        assert_eq!(cache.get(&rewritten), Some(Bytes::from_static(b"fresh")));
    }

    #[test]
    fn unmark_migrated_keeps_sweep_from_removing_the_entry() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));
        cache.unmark_migrated(&key(b"name"));

        assert_eq!(cache.sweep(), 0);
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn unmark_migrated_is_a_no_op_for_a_key_that_was_never_marked() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.unmark_migrated(&key(b"name"));

        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn sweep_removes_a_marked_entry_and_reports_it_removed() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));

        assert_eq!(cache.sweep(), 1);
        assert_eq!(cache.get(&key(b"name")), None);
    }

    #[test]
    fn reclaim_unowned_removes_only_present_keys_the_node_does_not_own() {
        // Issue #582: ownership decides, not marks — a marked owned key
        // stays, an unmarked unowned key goes, a listed key that is not
        // here is not counted.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"mine"), Bytes::from_static(b"1"));
        cache.set(key(b"theirs"), Bytes::from_static(b"2"));
        cache.mark_migrated(&key(b"mine"));

        let owned = |k: &Key| &k.name[..] == b"mine";
        let keys = [key(b"mine"), key(b"theirs"), key(b"absent")];
        assert_eq!(
            cache.reclaim_unowned(&keys, &owned, Duration::from_secs(60)),
            report(1, false, 0)
        );
        assert_eq!(cache.get(&key(b"mine")), Some(Bytes::from_static(b"1")));
        assert_eq!(cache.get(&key(b"theirs")), None);
        assert_eq!(
            cache.reclaim_unowned(&keys, &owned, Duration::from_secs(60)),
            report(0, false, 0),
            "idempotent"
        );
    }

    fn report(removed: usize, paused: bool, handoff_writes: u64) -> ReclaimReport {
        ReclaimReport {
            removed,
            paused,
            handoff_writes,
        }
    }

    #[test]
    fn reclaim_unowned_reports_the_handoff_writes_landed_so_far_and_probes_with_no_keys() {
        // Issue #594: both handoff setters count, a plain set does not,
        // and the count is read before the call removes anything — so a
        // zero-key call is a probe of the count (and of the pause).
        let mut cache = Cache::new(UNBOUNDED);
        let none = |_: &Key| false;
        let t0 = Instant::now();
        let late = t0 + Duration::from_secs(120);
        let quiet = Duration::from_secs(60);

        assert_eq!(
            cache.reclaim_unowned_at(&[], &none, quiet, t0),
            report(0, false, 0)
        );
        cache.set(key(b"plain"), Bytes::from_static(b"p"));
        assert_eq!(
            cache.reclaim_unowned_at(&[], &none, quiet, t0),
            report(0, false, 0)
        );

        cache.handoff_set(key(b"a"), Bytes::from_static(b"1"), None, true);
        cache.handoff_set_if_absent(&key(b"b"), Bytes::from_static(b"2"), None, true);
        // A refused put-if-absent still counts: it was a handoff write.
        cache.handoff_set_if_absent(&key(b"b"), Bytes::from_static(b"3"), None, true);
        assert_eq!(
            cache.reclaim_unowned_at(&[], &none, quiet, t0),
            report(0, true, 3),
            "paused while a handoff is recent, count still reported"
        );
        assert_eq!(
            cache.reclaim_unowned_at(&[key(b"a"), key(b"b")], &none, quiet, late),
            report(2, false, 3),
            "the count is as of the start of the call"
        );
        assert_eq!(cache.get(&key(b"plain")), Some(Bytes::from_static(b"p")));
    }

    #[test]
    fn reclaim_unowned_pauses_after_a_recent_handoff_write_and_resumes_later() {
        // Issue #582: a `U` write may carry a key this node is about to
        // own under a roster it has not adopted; nothing is reclaimed
        // until the quiet period after the last one has passed.
        let mut cache = Cache::new(UNBOUNDED);
        cache.set(key(b"theirs"), Bytes::from_static(b"2"));
        let t0 = Instant::now();
        cache.handoff_set(key(b"handed"), Bytes::from_static(b"h"), None, true);
        let keys = [key(b"theirs"), key(b"handed")];
        let none = |_: &Key| false;

        assert_eq!(
            cache.reclaim_unowned_at(
                &keys,
                &none,
                Duration::from_secs(60),
                t0 + Duration::from_secs(30)
            ),
            report(0, true, 1)
        );
        assert_eq!(cache.get(&key(b"theirs")), Some(Bytes::from_static(b"2")));

        assert_eq!(
            cache.reclaim_unowned_at(
                &keys,
                &none,
                Duration::from_secs(60),
                t0 + Duration::from_secs(61)
            ),
            report(2, false, 1)
        );
        assert_eq!(cache.get(&key(b"handed")), None);

        // The put-if-absent form (re-replication) pauses the same way.
        cache.handoff_set_if_absent(&key(b"again"), Bytes::from_static(b"a"), None, true);
        assert_eq!(
            cache.reclaim_unowned(&[key(b"again")], &none, Duration::from_secs(60)),
            report(0, true, 2)
        );
    }

    #[test]
    fn handoff_set_reports_whether_it_changed_the_stored_value() {
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(b"k");
        assert!(cache.handoff_set(k.clone(), Bytes::from_static(b"v1"), None, false));
        assert!(
            !cache.handoff_set(k.clone(), Bytes::from_static(b"v1"), None, false),
            "the same value again changes nothing"
        );
        assert!(
            cache.handoff_set(
                k.clone(),
                Bytes::from_static(b"v1"),
                Some(Duration::from_secs(60)),
                false
            ),
            "a TTL given to a key that had none is a change (issue #975)"
        );
        assert!(cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), None, false));
        assert_eq!(cache.handoff_delete(&k), HandoffDeleted::Removed);
        assert!(
            cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), None, false),
            "absent, so a change"
        );
        assert_eq!(cache.get(&k), Some(Bytes::from_static(b"v2")));

        // Issue #975: a TTL where there was none, none where there was
        // one, or an expiry is a change — a forwarded touch must go on to
        // the entrant — while a shorter TTL of the same kind (an echo of
        // this node's own drain, back with what remains) is not.
        let ttl = |secs| Some(Duration::from_secs(secs));
        assert!(
            cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), ttl(60), false),
            "a TTL given"
        );
        assert!(
            !cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), ttl(59), false),
            "an echo: same value, a TTL of the same kind"
        );
        assert!(
            cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), ttl(0), false),
            "an expiry"
        );
        assert!(
            !cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), ttl(0), false),
            "the same expiry again"
        );
        assert!(
            cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), ttl(60), false),
            "expired, so a change"
        );
        assert!(
            cache.handoff_set(k.clone(), Bytes::from_static(b"v2"), None, false),
            "a TTL removed"
        );
    }

    #[test]
    fn a_put_if_absent_handoff_that_expired_on_the_way_changes_nothing() {
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(b"k");
        let expired = Some(Duration::ZERO);
        assert_eq!(
            cache.handoff_set_if_absent(&k, Bytes::from_static(b"v"), expired, false),
            CasResult::Mismatch
        );
        assert_eq!(cache.get(&k), None);
        assert_eq!(
            cache.handoff_set_if_absent(&k, Bytes::from_static(b"v"), None, false),
            CasResult::Stored,
            "it leaves no tombstone against a live copy"
        );
        assert_eq!(
            cache.handoff_set_if_absent(&k, Bytes::from_static(b"w"), expired, false),
            CasResult::Mismatch
        );
        assert_eq!(cache.get(&k), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn handoff_delete_reports_a_repeat_only_for_an_absent_key_under_a_live_tombstone() {
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(b"k");
        let t0 = Instant::now();
        assert_eq!(cache.handoff_delete_at(&k, t0), HandoffDeleted::Absent);
        assert_eq!(cache.handoff_delete_at(&k, t0), HandoffDeleted::Repeated);
        assert_eq!(
            cache.handoff_delete_at(&k, t0 + HANDOFF_TOMBSTONE_TTL),
            HandoffDeleted::Absent,
            "the tombstone has expired"
        );
        cache.handoff_set_at(k.clone(), Bytes::from_static(b"v"), None, false, t0);
        assert_eq!(
            cache.handoff_delete_at(&k, t0 + HANDOFF_TOMBSTONE_TTL),
            HandoffDeleted::Removed,
            "a live entry under a live tombstone"
        );
        assert_eq!(
            cache.handoff_delete_at(&key(b"other"), t0 + HANDOFF_TOMBSTONE_TTL),
            HandoffDeleted::Absent,
            "another key's tombstone does not cover this one"
        );
    }

    #[test]
    fn a_handoff_delete_keeps_a_later_put_if_absent_handoff_of_the_key_out() {
        // A join transfer (or a re-replication) reads a key, a client's
        // delete is relayed to the joiner as `u` and lands first, then the
        // transfer's put-if-absent `U … A` of the old value arrives: the
        // key must stay deleted. With R > 1 several old owners send the
        // same key, so this cannot be ordered on the sender's side.
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(b"k");
        assert_eq!(
            cache.handoff_delete(&k),
            HandoffDeleted::Absent,
            "nothing here yet, still a tombstone"
        );
        assert_eq!(
            cache.handoff_set_if_absent(&k, Bytes::from_static(b"v0"), None, true),
            CasResult::Mismatch,
            "the transfer's copy was read before the delete"
        );
        assert!(!cache.contains(&k));
        // Another key is not covered.
        assert_eq!(
            cache.handoff_set_if_absent(&key(b"other"), Bytes::from_static(b"o"), None, true),
            CasResult::Stored
        );
        // An unconditional handoff (a concurrent client write forwarded
        // after the delete) is newer than the delete and goes in.
        assert!(cache.handoff_set(k.clone(), Bytes::from_static(b"v1"), None, true));
        assert_eq!(cache.get(&k), Some(Bytes::from_static(b"v1")));
        // A present key deleted by `u` is removed and tombstoned alike.
        assert_eq!(cache.handoff_delete(&k), HandoffDeleted::Removed);
        assert_eq!(
            cache.handoff_set_if_absent(&k, Bytes::from_static(b"v0"), None, true),
            CasResult::Mismatch
        );
        assert!(!cache.contains(&k));
    }

    #[test]
    fn a_forwarded_expiry_keeps_a_later_put_if_absent_handoff_of_the_key_out() {
        // Issue #977: a client's `touch(key, 0)` reaches the joiner as an
        // unconditional `U` with a TTL of zero, on the forwarding
        // connection, while the key's live copy is still on its way
        // put-if-absent — from another old owner's transfer, or relayed
        // from an old owner's forward queue after a re-replication
        // delivered it there: the expiry must hold against that copy,
        // exactly as a relayed delete does. Left as an entry that had
        // just expired, the key counted as absent and the copy brought
        // it back.
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(b"k");
        cache.set(k.clone(), Bytes::from_static(b"v0"));
        assert!(
            cache.handoff_set(
                k.clone(),
                Bytes::from_static(b"v0"),
                Some(Duration::ZERO),
                true
            ),
            "an expiry is a change"
        );
        assert!(!cache.contains(&k), "removed, not stored as expired");
        assert_eq!(
            cache.handoff_set_if_absent(&k, Bytes::from_static(b"v0"), None, true),
            CasResult::Mismatch,
            "the transfer's copy was read before the expiry"
        );
        assert!(!cache.contains(&k));
        // An expiry of a key this node never held tombstones it too: the
        // transfer's copy may still be on its way.
        let other = key(b"other");
        assert!(cache.handoff_set(
            other.clone(),
            Bytes::from_static(b"o"),
            Some(Duration::ZERO),
            true
        ));
        assert_eq!(
            cache.handoff_set_if_absent(&other, Bytes::from_static(b"o"), None, true),
            CasResult::Mismatch
        );
        // A later unconditional handoff or client write is newer than
        // the expiry and goes in.
        assert!(cache.handoff_set(k.clone(), Bytes::from_static(b"v1"), None, true));
        assert_eq!(cache.get(&k), Some(Bytes::from_static(b"v1")));
        cache.set(other.clone(), Bytes::from_static(b"o1"));
        assert_eq!(cache.get(&other), Some(Bytes::from_static(b"o1")));
    }

    #[test]
    fn a_handoff_tombstone_expires_and_gives_its_charge_back() {
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(b"gone");
        let deleted_at = Instant::now();
        let before = cache.used_bytes;
        cache.handoff_delete_at(&k, deleted_at);
        assert_eq!(cache.used_bytes, before + tombstone_bytes(&k));
        assert_eq!(
            cache.handoff_set_if_absent_at(
                &k,
                Bytes::from_static(b"v0"),
                None,
                true,
                deleted_at + HANDOFF_TOMBSTONE_TTL - Duration::from_secs(1)
            ),
            CasResult::Mismatch,
            "still inside the tombstone's life"
        );
        assert_eq!(
            cache.handoff_set_if_absent_at(
                &k,
                Bytes::from_static(b"v0"),
                None,
                true,
                deleted_at + HANDOFF_TOMBSTONE_TTL
            ),
            CasResult::Stored,
            "expired: a put-if-absent is a plain put-if-absent again"
        );
        // The next tombstone prunes the expired one, charge and all (the
        // entry just stored stays charged, of course).
        let with_entry = cache.used_bytes;
        cache.handoff_delete_at(&key(b"next"), deleted_at + HANDOFF_TOMBSTONE_TTL);
        assert_eq!(cache.handoff_tombstones.len(), 1);
        assert_eq!(
            cache.used_bytes,
            with_entry - tombstone_bytes(&k) + tombstone_bytes(&key(b"next"))
        );
    }

    #[test]
    fn a_tombstone_copies_its_key_out_of_the_receive_buffer_and_the_sweep_prunes_it() {
        let mut cache = Cache::new(UNBOUNDED);
        // A key sliced from a larger buffer, as the parser hands it over.
        let frame = Bytes::from(vec![b'x'; 4096]);
        let k = Key::new(frame.slice(0..4), frame.slice(10..18));
        let deleted_at = Instant::now();
        cache.handoff_delete_at(&k, deleted_at);
        let stored = cache
            .handoff_tombstones
            .keys()
            .next()
            .expect("one tombstone");
        assert_eq!(stored, &k, "the same key");
        assert!(
            stored.namespace.as_ptr() != k.namespace.as_ptr()
                && stored.name.as_ptr() != k.name.as_ptr(),
            "the tombstone must not share the frame's allocation"
        );
        let charged = cache.used_bytes;
        assert_eq!(charged, tombstone_bytes(&k));
        // Not yet expired: a sweep leaves it.
        cache.sweep_at(
            deleted_at + HANDOFF_TOMBSTONE_TTL - Duration::from_secs(1),
            true,
            None,
        );
        assert_eq!(cache.handoff_tombstones.len(), 1);
        assert_eq!(cache.used_bytes, charged);
        // Expired: the sweep prunes it and gives the charge back, with no
        // handoff delete needed to trigger that.
        cache.sweep_at(deleted_at + HANDOFF_TOMBSTONE_TTL, true, None);
        assert!(cache.handoff_tombstones.is_empty());
        assert!(cache.tombstone_order.is_empty());
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn a_re_delete_queues_the_tombstones_own_key_rather_than_a_fresh_copy() {
        // Issue #2043: every handoff delete copied the key, and on a repeat
        // the map kept its first copy, so the new one lived only in the
        // order queue, uncharged: 1,000 re-deletes of a 512 KiB key held
        // 1,000 such copies (500 MiB) against a 512 KiB charge.
        let mut cache = Cache::new(UNBOUNDED);
        let k = key(&vec![b'k'; 512 * 1024]);
        let t0 = Instant::now();
        for i in 0..1_000_u64 {
            cache.handoff_delete_at(&k, t0 + Duration::from_millis(i));
        }
        assert_eq!(cache.handoff_tombstones.len(), 1);
        assert_eq!(cache.used_bytes, tombstone_bytes(&k));
        let (stored, stamp) = cache
            .handoff_tombstones
            .get_key_value(&k)
            .expect("one tombstone");
        assert_eq!(*stamp, t0 + Duration::from_millis(999), "the latest stamp");
        assert_eq!(cache.tombstone_order.len(), 1_000);
        let copies = cache
            .tombstone_order
            .iter()
            .filter(|(_, queued)| queued.name.as_ptr() != stored.name.as_ptr())
            .count();
        assert_eq!(copies, 0, "order items holding a key copy of their own");
        // The stale items are skipped as they surface; the live one expires
        // with its own stamp and gives the charge back.
        cache.sweep_at(t0 + HANDOFF_TOMBSTONE_TTL, true, None);
        assert_eq!(cache.handoff_tombstones.len(), 1);
        cache.sweep_at(
            t0 + Duration::from_millis(999) + HANDOFF_TOMBSTONE_TTL,
            true,
            None,
        );
        assert!(cache.handoff_tombstones.is_empty());
        assert!(cache.tombstone_order.is_empty());
        assert_eq!(cache.used_bytes, 0);
    }

    /// `tombstone_bytes` is the sum of what the live tombstones are charged.
    fn assert_tombstone_bytes(cache: &Cache) {
        let charged: usize = cache.handoff_tombstones.keys().map(tombstone_bytes).sum();
        assert_eq!(cache.tombstone_bytes, charged, "tombstone_bytes drifted");
    }

    #[test]
    fn tombstones_of_large_keys_are_capped_by_bytes_and_do_not_evict_the_live_set() {
        // Issue #2044: tombstones were bounded by count only, and eviction
        // removes entries only, so 64 handoff deletes of distinct 512 KiB
        // keys on a 4 MiB node charged 33.9 MB and the next set evicted
        // all but one of 1,000 live entries.
        let max_memory = 4 * 1024 * 1024;
        let mut cache = Cache::new(max_memory);
        for i in 0..1_000_u32 {
            cache.set(
                key(format!("live-{i}").as_bytes()),
                Bytes::from(vec![b'v'; 1_000]),
            );
        }
        assert_eq!(cache.len(), 1_000);
        let t0 = Instant::now();
        let big = |i: u32| {
            let mut name = vec![b'k'; 512 * 1024];
            name[..4].copy_from_slice(&i.to_be_bytes());
            key(&name)
        };
        for i in 0..64_u32 {
            cache.handoff_delete_at(&big(i), t0 + Duration::from_millis(u64::from(i)));
            assert_tombstone_bytes(&cache);
        }
        // A 512 KiB key alone is just over the 512 KiB share, so only the
        // newest is left: the overshoot is at most that one key.
        let share = max_memory / TOMBSTONE_MEMORY_SHARE;
        assert!(
            cache.tombstone_bytes <= share.max(tombstone_bytes(&big(63))),
            "{} bytes of tombstones against a share of {share}",
            cache.tombstone_bytes
        );
        cache.set(key(b"after"), Bytes::from(vec![b'v'; 1_000]));
        assert_eq!(cache.len(), 1_001, "the live set survives the tombstones");
        assert!(cache.used_bytes <= max_memory);
        // The newest are kept and still refuse a stale put-if-absent copy;
        // the oldest went first.
        let now = t0 + Duration::from_millis(64);
        assert!(cache.tombstoned_at(&big(63), now));
        assert!(!cache.tombstoned_at(&big(62), now));
        assert!(!cache.tombstoned_at(&big(0), now));
        assert!(matches!(
            cache.handoff_set_if_absent_at(&big(63), Bytes::from_static(b"old"), None, false, now),
            CasResult::Mismatch
        ));
        cache.clear_all();
        assert_eq!(cache.tombstone_bytes, 0);
    }

    #[test]
    fn a_tombstone_larger_than_the_byte_share_alone_is_kept() {
        // A key over the whole share (a near-1 MiB key on a 1 MiB node)
        // still gets its tombstone, replacing the older ones: the overshoot
        // is that one key.
        let max_memory = 1024 * 1024;
        let mut cache = Cache::new(max_memory);
        let t0 = Instant::now();
        cache.handoff_delete_at(&key(b"small"), t0);
        let big = key(&vec![b'k'; 512 * 1024]);
        cache.handoff_delete_at(&big, t0);
        assert_eq!(cache.handoff_tombstones.len(), 1);
        assert!(cache.tombstoned_at(&big, t0));
        assert_eq!(cache.tombstone_bytes, tombstone_bytes(&big));
        assert_eq!(cache.used_bytes, tombstone_bytes(&big));
        // A re-delete neither copies nor charges it again.
        cache.handoff_delete_at(&big, t0 + Duration::from_millis(1));
        assert_eq!(cache.tombstone_bytes, tombstone_bytes(&big));
        assert_tombstone_bytes(&cache);
        cache.sweep_at(
            t0 + Duration::from_millis(1) + HANDOFF_TOMBSTONE_TTL,
            true,
            None,
        );
        assert_eq!(cache.tombstone_bytes, 0);
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn handoff_tombstones_are_capped_oldest_first_and_a_re_delete_refreshes() {
        let mut cache = Cache::new(UNBOUNDED);
        let t0 = Instant::now();
        let first = key(b"first");
        cache.handoff_delete_at(&first, t0);
        for index in 1..MAX_HANDOFF_TOMBSTONES {
            cache.handoff_delete_at(
                &key(format!("k{index}").as_bytes()),
                t0 + Duration::from_millis(1),
            );
        }
        assert_eq!(cache.handoff_tombstones.len(), MAX_HANDOFF_TOMBSTONES);
        // Deleting `first` again refreshes its stamp rather than adding a
        // second tombstone; the stale order item is skipped when it
        // surfaces, so the cap then drops `k1`, the oldest live one.
        cache.handoff_delete_at(&first, t0 + Duration::from_millis(2));
        assert_eq!(cache.handoff_tombstones.len(), MAX_HANDOFF_TOMBSTONES);
        cache.handoff_delete_at(&key(b"one-more"), t0 + Duration::from_millis(3));
        assert_eq!(cache.handoff_tombstones.len(), MAX_HANDOFF_TOMBSTONES);
        assert!(cache.tombstoned_at(&first, t0 + Duration::from_millis(3)));
        assert!(!cache.tombstoned_at(&key(b"k1"), t0 + Duration::from_millis(3)));
        assert!(cache.tombstoned_at(&key(b"k2"), t0 + Duration::from_millis(3)));
        let charged: usize = cache.handoff_tombstones.keys().map(tombstone_bytes).sum();
        assert_eq!(cache.used_bytes, charged);
        assert_tombstone_bytes(&cache);
        // `clear_all` drops them with the memory they were charged to.
        cache.clear_all();
        assert!(cache.handoff_tombstones.is_empty());
        assert!(cache.tombstone_order.is_empty());
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn a_handoff_write_for_a_key_already_owned_neither_pauses_nor_counts() {
        // Issue #601: the caller vouches that this node already owns the
        // key under its adopted ring (`ahead_of_ring: false`) — the pass
        // keeps it for the same reason it keeps a client write, so the
        // write neither pauses the pass nor moves the count the pass's
        // mark watches. Both setters, stored or refused.
        let mut cache = Cache::new(UNBOUNDED);
        let none = |_: &Key| false;
        let quiet = Duration::from_secs(60);
        let t0 = Instant::now();

        cache.handoff_set(key(b"mine"), Bytes::from_static(b"1"), None, false);
        cache.handoff_set_if_absent(&key(b"also-mine"), Bytes::from_static(b"2"), None, false);
        cache.handoff_set_if_absent(&key(b"also-mine"), Bytes::from_static(b"3"), None, false);
        assert_eq!(
            cache.reclaim_unowned_at(&[], &none, quiet, t0),
            report(0, false, 0),
            "an owned key's handoff write is a client write to the pass"
        );
        assert_eq!(cache.get(&key(b"mine")), Some(Bytes::from_static(b"1")));
        assert_eq!(
            cache.get(&key(b"also-mine")),
            Some(Bytes::from_static(b"2"))
        );

        // One write ahead of its ring still pauses as before.
        cache.handoff_set(key(b"theirs"), Bytes::from_static(b"t"), None, true);
        assert_eq!(
            cache.reclaim_unowned_at(&[], &none, quiet, t0),
            report(0, true, 1)
        );
    }

    #[test]
    fn sweep_does_not_touch_an_unmarked_entry() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(cache.sweep(), 0);
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn sweep_frees_the_memory_a_marked_entry_used() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));
        cache.sweep();

        cache.set(key(b"other"), Bytes::from_static(b"Bob"));

        assert_eq!(cache.get(&key(b"other")), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn sweep_proactively_removes_an_expired_entry_without_being_read_first() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        let removed = cache.sweep_at(Instant::now() + Duration::from_secs(6), true, None);

        assert_eq!(removed, 1);
    }

    #[test]
    fn sweep_does_not_remove_an_entry_that_has_not_expired() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );

        assert_eq!(cache.sweep(), 0);
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn sweep_only_counts_each_entry_once_when_both_marked_and_expired() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set_with_ttl(
            key(b"name"),
            Bytes::from_static(b"Alice"),
            Duration::from_secs(5),
        );
        cache.mark_migrated(&key(b"name"));

        let removed = cache.sweep_at(Instant::now() + Duration::from_secs(6), true, None);

        assert_eq!(removed, 1);
    }

    #[test]
    fn sweep_removes_at_most_sweep_budget_entries_per_call() {
        let mut cache = Cache::new(UNBOUNDED);

        for i in 0..(SWEEP_BUDGET + 500) {
            let key = key(format!("key-{i}").as_bytes());
            cache.set(key.clone(), Bytes::from_static(b"x"));
            cache.mark_migrated(&key);
        }

        assert_eq!(cache.sweep(), SWEEP_BUDGET);
        assert_eq!(cache.sweep(), 500);
        assert_eq!(cache.sweep(), 0);
    }

    #[test]
    #[ignore]
    fn perf_one_sweep_chunk_against_a_large_removal_backlog() {
        let mut cache = Cache::new(UNBOUNDED);

        for i in 0..1_000_000u32 {
            let key = key(format!("key-{i}").as_bytes());
            let value = Bytes::copy_from_slice(format!("value-{i}").as_bytes());
            cache.set(key, value);
        }

        for i in 0..250_000u32 {
            cache.mark_migrated(&key(format!("key-{i}").as_bytes()));
        }

        // First call also pays the one-time refill scan (see
        // `pending_removal`); this is the worst-case single blocking call.
        let start = std::time::Instant::now();
        let removed = cache.sweep();
        let first_call = start.elapsed();

        let start = std::time::Instant::now();
        let mut total_removed = removed;
        while total_removed < 250_000 {
            total_removed += cache.sweep();
        }
        let total_elapsed = start.elapsed();

        eprintln!(
            "first sweep() call (refill + one {SWEEP_BUDGET}-entry chunk, {removed} removed) \
             took {first_call:?}; draining the remaining {} marked entries took {total_elapsed:?} more",
            250_000 - removed
        );
    }

    #[test]
    #[ignore]
    fn perf_a_ttl_only_sweep_scan_with_nothing_marked() {
        let mut cache = Cache::new(UNBOUNDED);

        for i in 0..1_000_000u32 {
            let key = key(format!("key-{i}").as_bytes());
            let value = Bytes::copy_from_slice(format!("value-{i}").as_bytes());
            cache.set_with_ttl(key, value, Duration::from_secs(3600));
        }

        let start = std::time::Instant::now();
        let removed = cache.sweep();
        let elapsed = start.elapsed();

        eprintln!("scanned 1_000_000 non-expired TTL'd entries, removed {removed}, in {elapsed:?}");
    }

    // Issue: namespace-length cost. A namespace name may be ~1 MiB, so
    // anything that resolves it per key makes one frame of tiny keys cost
    // (keys x name length) bytes of hashing on the single cache actor.

    fn big_namespace(len: usize) -> Bytes {
        Bytes::from(vec![b'n'; len])
    }

    fn names(count: usize) -> Vec<Bytes> {
        (0..count)
            .map(|i| Bytes::from(format!("k{i}").into_bytes()))
            .collect()
    }

    #[test]
    fn set_many_resolves_the_namespace_once_however_many_keys() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = big_namespace(64 * 1024);
        let names = names(2_000);

        cache.set_many(
            &namespace,
            names
                .iter()
                .cloned()
                .map(|name| (name, Bytes::from_static(b"v"))),
            None,
        );

        // One lookup to find (and then create) the namespace — not one per
        // key, which would be 2_000.
        assert_eq!(cache.name_lookups.get(), 1);
        assert_eq!(cache.len(), 2_000);
    }

    #[test]
    fn get_many_resolves_the_namespace_once_however_many_keys() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = big_namespace(64 * 1024);
        let names = names(2_000);
        cache.set_many(
            &namespace,
            names
                .iter()
                .cloned()
                .map(|name| (name, Bytes::from_static(b"v"))),
            None,
        );
        let before = cache.name_lookups.get();

        let results = cache.get_many(&namespace, &names, UNBOUNDED);

        assert_eq!(cache.name_lookups.get() - before, 1);
        assert!(
            results
                .iter()
                .all(|value| value.as_deref() == Some(&b"v"[..]))
        );
    }

    #[test]
    fn set_many_resolves_once_even_while_evicting_and_budget_trimming() {
        // The evicting steady state is where a re-resolve-after-eviction
        // design would pay per key: every write here evicts, and the
        // namespace is budgeted too.
        let namespace = big_namespace(4 * 1024);
        let mut cache = Cache::with_budgets(
            10 * (3 + 1 + ENTRY_OVERHEAD_BYTES) + name_charge(&namespace),
            vec![(namespace.clone(), 5 * (3 + 1 + ENTRY_OVERHEAD_BYTES))],
        );
        let names = names(500);

        cache.set_many(
            &namespace,
            names
                .iter()
                .cloned()
                .map(|name| (name, Bytes::from_static(b"v"))),
            None,
        );

        assert_eq!(cache.name_lookups.get(), 1);
        assert!(cache.evictions >= 400);
        assert!(cache.len() <= 5);
    }

    #[test]
    fn keys_walks_do_not_hash_the_namespace_per_key() {
        // Migration, decommission and sweep loops work over `keys()`,
        // whose namespaces are clones of the stored allocation; peeking
        // and marking them must not hash the name each time.
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = big_namespace(64 * 1024);
        cache.set_many(
            &namespace,
            names(1_000)
                .into_iter()
                .map(|name| (name, Bytes::from_static(b"v"))),
            None,
        );
        let before = cache.name_lookups.get();

        for key in cache.keys() {
            assert!(cache.peek_entry(&key).is_some());
            cache.mark_migrated(&key);
        }

        assert_eq!(cache.name_lookups.get(), before);
        assert_eq!(cache.marked, 1_000);
    }

    #[test]
    fn sweep_does_not_hash_the_namespace_per_key() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = big_namespace(64 * 1024);
        cache.set_many(
            &namespace,
            names(1_000)
                .into_iter()
                .map(|name| (name, Bytes::from_static(b"v"))),
            None,
        );
        for key in cache.keys() {
            cache.mark_migrated(&key);
        }
        let before = cache.name_lookups.get();

        let removed = cache.sweep();

        assert_eq!(removed, 1_000);
        assert_eq!(cache.name_lookups.get(), before);
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn batched_writes_and_reads_match_the_per_key_path() {
        // Differential: same results, counters and accounting as the same
        // operations one key at a time, across a mark, an overwrite, a
        // TTL, a tight memory bound and a budget.
        let namespace = Bytes::from_static(b"users");
        let build = || {
            Cache::with_budgets(
                6 * (3 + 2 + ENTRY_OVERHEAD_BYTES) + name_charge(&namespace),
                vec![(namespace.clone(), 4 * (3 + 2 + ENTRY_OVERHEAD_BYTES))],
            )
        };
        let mut batched = build();
        let mut single = build();
        let items: Vec<(Bytes, Bytes)> = (0..12)
            .map(|i| {
                (
                    Bytes::from(format!("k{}", i % 9).into_bytes()),
                    Bytes::from(format!("v{}", i % 10).into_bytes()),
                )
            })
            .collect();

        for cache in [&mut batched, &mut single] {
            cache.set(
                Key::new(namespace.clone(), Bytes::from_static(b"k0")),
                Bytes::from_static(b"zz"),
            );
            cache.mark_migrated(&Key::new(namespace.clone(), Bytes::from_static(b"k0")));
        }
        batched.set_many(
            &namespace,
            items.iter().cloned(),
            Some(Duration::from_secs(60)),
        );
        for (name, value) in &items {
            single.set_with_ttl(
                Key::new(namespace.clone(), name.clone()),
                value.clone(),
                Duration::from_secs(60),
            );
        }

        let probe: Vec<Bytes> = (0..10)
            .map(|i| Bytes::from(format!("k{i}").into_bytes()))
            .collect();
        let batched_reads = batched.get_many(&namespace, &probe, UNBOUNDED);
        let single_reads: Vec<Option<Bytes>> = probe
            .iter()
            .map(|name| single.get(&Key::new(namespace.clone(), name.clone())))
            .collect();

        assert_eq!(batched_reads, single_reads);
        assert_eq!(batched.used_bytes, single.used_bytes);
        assert_eq!(batched.entry_count, single.entry_count);
        assert_eq!(batched.marked, single.marked);
        let (a, b) = (batched.stats(), single.stats());
        assert_eq!(
            (a.hits, a.misses, a.sets, a.evictions),
            (b.hits, b.misses, b.sets, b.evictions)
        );
        assert_eq!(a.namespaces, b.namespaces);
    }

    #[test]
    fn get_many_caps_the_values_it_returns_and_skips_lookups_past_the_cap() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_many(
            &namespace,
            names(4)
                .into_iter()
                .map(|name| (name, Bytes::from_static(b"vvvv"))),
            None,
        );
        let hits_before = cache.hits;

        // Room for two 4-byte values: the third is skipped unlooked-up.
        let results = cache.get_many(&namespace, &names(4), 8);

        assert_eq!(results.iter().filter(|value| value.is_some()).count(), 2);
        assert_eq!(cache.hits - hits_before, 2);
    }

    #[test]
    fn get_many_on_a_missing_namespace_is_all_misses() {
        let mut cache = Cache::new(UNBOUNDED);

        let results = cache.get_many(&Bytes::from_static(b"nope"), &names(3), UNBOUNDED);

        assert_eq!(results, vec![None, None, None]);
        assert_eq!(cache.misses, 3);
    }

    #[test]
    fn get_many_survives_its_namespace_emptying_on_lazy_expiry() {
        // The first key's lazy expiry removes the namespace's only entry,
        // dropping the sub-map mid-batch; later names must simply miss.
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = Bytes::from_static(b"ns");
        cache.set_with_ttl(
            Key::new(namespace.clone(), Bytes::from_static(b"k0")),
            Bytes::from_static(b"v"),
            Duration::from_millis(1),
        );
        std::thread::sleep(Duration::from_millis(10));

        let results = cache.get_many(&namespace, &names(3), UNBOUNDED);

        assert_eq!(results, vec![None, None, None]);
        assert!(cache.namespaces.is_empty());
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn a_namespace_name_is_charged_to_used_bytes_and_released_with_it() {
        let mut cache = Cache::new(UNBOUNDED);
        let namespace = big_namespace(10_000);
        let name = Bytes::from_static(b"k");

        cache.set(
            Key::new(namespace.clone(), name.clone()),
            Bytes::from_static(b"v"),
        );
        let entry = 1 + 1 + ENTRY_OVERHEAD_BYTES;
        assert_eq!(cache.used_bytes, entry + 10_000 + NAMESPACE_OVERHEAD_BYTES);

        // A second entry in the same namespace is not charged the name
        // again.
        cache.set(
            Key::new(namespace.clone(), Bytes::from_static(b"j")),
            Bytes::from_static(b"v"),
        );
        assert_eq!(
            cache.used_bytes,
            2 * entry + 10_000 + NAMESPACE_OVERHEAD_BYTES
        );

        // The per-namespace row (and so `--namespace-budget`) stays
        // entries only.
        assert_eq!(cache.stats().namespaces[0].used_bytes, 2 * entry);

        cache.delete(&Key::new(namespace.clone(), name));
        cache.delete(&Key::new(namespace, Bytes::from_static(b"j")));
        assert_eq!(cache.used_bytes, 0);
    }

    #[test]
    fn the_default_namespace_is_not_charged_a_name() {
        let mut cache = Cache::new(UNBOUNDED);

        cache.set(key(b"k"), Bytes::from_static(b"v"));

        assert_eq!(cache.used_bytes, 1 + 1 + ENTRY_OVERHEAD_BYTES);
    }

    #[test]
    fn namespace_charge_is_released_by_clear_clear_all_and_eviction() {
        let namespace = big_namespace(1_000);
        let one = |cache: &mut Cache, ns: &Bytes| {
            cache.set(
                Key::new(ns.clone(), Bytes::from_static(b"k")),
                Bytes::from_static(b"v"),
            );
        };

        let mut cache = Cache::new(UNBOUNDED);
        one(&mut cache, &namespace);
        assert_eq!(cache.clear(&namespace), 1);
        assert_eq!(cache.used_bytes, 0);

        one(&mut cache, &namespace);
        one(&mut cache, &Bytes::from_static(b"other"));
        assert_eq!(cache.clear_all(), 2);
        assert_eq!(cache.used_bytes, 0);

        // Eviction: the big namespace's one entry is the global LRU victim.
        let mut cache = Cache::new(500);
        one(&mut cache, &namespace);
        one(&mut cache, &Bytes::from_static(b"other"));
        assert_eq!(cache.evictions, 1);
        assert_eq!(cache.namespaces.len(), 1);
        assert_eq!(
            cache.used_bytes,
            1 + 1 + ENTRY_OVERHEAD_BYTES + name_charge(b"other")
        );
    }

    #[test]
    fn a_stream_of_fresh_large_namespaces_with_tiny_entries_is_bounded_by_max_memory() {
        // Before the name was charged, each of these cost ~102 bytes of
        // accounting while the process held the whole 20 KB name, so
        // `--max-memory` never evicted.
        let max_memory = 200_000;
        let mut cache = Cache::new(max_memory);

        for i in 0..100u32 {
            let mut namespace = vec![b'n'; 20_000];
            namespace[..4].copy_from_slice(&i.to_be_bytes());
            cache.set(
                Key::new(Bytes::from(namespace), Bytes::from_static(b"k")),
                Bytes::from_static(b"v"),
            );
        }

        assert!(cache.evictions > 0);
        assert!(cache.namespaces.len() < 15);
        let held: usize = cache.namespaces.keys().map(Bytes::len).sum();
        assert!(held <= max_memory, "{held} bytes of namespace names kept");
        assert!(cache.used_bytes <= max_memory + 20_000 + NAMESPACE_OVERHEAD_BYTES);
    }
}
