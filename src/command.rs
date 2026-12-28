use crate::cache::{
    Cache, CasCondition, CasResult, HandoffDeleted, IncrResult, JoinMarks, parse_decimal_i64,
};
use crate::hash_ring::{HashRing, KeyHash, KeyHasher};
use crate::key::Key;
use crate::response::{MultiAckEntry, MultiEntry, Response};
use bytes::{Buf, Bytes, BytesMut};
use std::sync::Arc;
use std::time::Duration;

/// Upper bound on the summed value bytes one `M` reply carries. A key can
/// be listed any number of times in an `m` request and every listing of a
/// hit returns the whole value again, so without this a ~1 MiB request
/// naming one 4 KiB key 350k times asks `encode_multi` for a ~1.4 GiB
/// buffer, on the node's single thread. Hits past the budget are answered
/// as misses — always a legal answer from a cache — and the rest of the
/// batch is unaffected. The proxy mirrors this constant
/// (`MAX_MULTI_REPLY_VALUE_BYTES` in `nanocached-proxy.rs`), and it stays
/// well under the SDKs' 64 MiB multi-get response cap.
pub const MAX_MULTI_REPLY_VALUE_BYTES: usize = 16 * 1024 * 1024;

/// The most a namespace's length times the number of keys of one `o` or `y`
/// frame may come to. During a join, a decommission or an eviction's
/// re-replication the node passes each key of such a frame on as a `U` of its
/// own, and every `U` repeats the namespace, so a frame of at most
/// `MAX_REQUEST_SIZE` bytes with a 500 KB namespace and about 90,000 one-byte
/// keys made the node send about 45 GB to each forward target, one `U` at a
/// time on the target's single connection. The limit is the frame's own, not
/// the forwarding window's, so a frame that works on an ordinary day does not
/// fail during a scale event: a frame over it is refused when its header is
/// read, with the `En` and close of any other request the node will not run.
/// The product is at most 64 times the largest frame, and the SDKs, which
/// send at most 400 keys per frame, reach it only with a namespace over
/// 167,772 bytes. The proxy mirrors this constant
/// (`MAX_MULTI_NAMESPACE_KEY_BYTES` in `nanocached-proxy.rs`) and refuses
/// such a frame from its client itself, so that the `En` and close never land
/// on a backend connection that other clients share.
pub const MAX_MULTI_NAMESPACE_KEY_BYTES: usize = 64 * 1024 * 1024;

/// The most entries a roster can hold: `nanocached-discovery`'s registry
/// size (`MAX_REGISTRY_SIZE`), which bounds every `L`, `T`, heartbeat-ack
/// and `M` roster it sends (the binaries share no modules by design, so the
/// value is mirrored). `server.rs` bounds the rosters this node reads from
/// discovery by the same constant, and an `M` frame's `joined_count` by it
/// here.
pub(crate) const MAX_ROSTER_ENTRIES: usize = 1 << 16;

/// The longest roster line the node reads: `A <count> <repl>\n` or an
/// entry's `<name-len> <addr-len>\n`. Both are two decimal integers (the
/// real maximum, `A 65536 65536\n` or `4096 4096\n`, is 14 bytes at most),
/// so 64 is generous. An `M` frame's roster entries use the same line, and
/// the parser gives up on one that is longer rather than keep searching it
/// for its `\n` on every read; `server.rs` bounds the heartbeat ack's
/// lines by the same constant.
pub(crate) const MAX_ROSTER_LINE_LEN: usize = 64;

/// One membership this node's ownership of a key is judged against
/// (issue #582): the ring, this node's name in it and the replication
/// factor it came with. Compared by ring identity, not contents: two
/// checks are equal only if they share the same ring allocation.
#[derive(Clone)]
pub struct OwnerCheck {
    pub ring: Arc<HashRing>,
    pub name: String,
    pub replication: usize,
}

impl OwnerCheck {
    /// Whether this node owns a key under this membership — the reclaim pass
    /// judges every key of a chunk against every check, so it hashes
    /// each key once (`KeyHasher`, which also pays for a namespace once
    /// per chunk) rather than once per check.
    pub fn owns_hashed(&self, key_hash: KeyHash) -> bool {
        self.ring
            .is_owner_hashed(key_hash, &self.name, self.replication)
    }
}

impl std::fmt::Debug for OwnerCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnerCheck")
            .field("name", &self.name)
            .field("replication", &self.replication)
            .finish_non_exhaustive()
    }
}

impl PartialEq for OwnerCheck {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.ring, &other.ring)
            && self.name == other.name
            && self.replication == other.replication
    }
}

impl Eq for OwnerCheck {}

/// Issue #970: what the mark sweep judges a dead copy against — this
/// node's ownership under the ring it has adopted (`now`) and under the
/// rings before it (`since`, newest first: the memberships published
/// during the reclaim grace other than `now`, and the post-join ring of
/// the handoff this node last sent, which discovery may publish later or
/// never separately).
///
/// A marked copy is one a join took away: every write since then went to
/// the owners, not here, so the copy is current only if nothing was
/// written — and a delete or an expiring touch leaves nothing a later
/// re-replication could carry back over it. Reviving such a copy whenever
/// this node owns the key again brought deleted and expired keys back
/// (join, delete, then a leave that made the displaced node an owner again
/// inside the sweep's window). So the copy is kept only when no other
/// current owner owned the key under any ring since the one that took it
/// from this node (the newest ring in `since` under which this node is not
/// an owner, and every ring newer than it): then nobody else has a more
/// recent state to re-replicate from (R=1 with the joiner evicted, or
/// every other holder gone, or an owner that gained the key only with the
/// change that handed it back) and the dead copy is the best copy there
/// is. Otherwise it goes, and the re-replication after the change
/// (put-if-absent, which also overwrites a copy that is still marked —
/// `Cache::handoff_set_if_absent`) brings the key back if it still exists
/// on an owner that saw every write. With no ring in `since` under which
/// this node lacked the key there is nothing to judge by, and the copy is
/// kept as before.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SweepOwnership {
    pub now: OwnerCheck,
    pub since: Vec<OwnerCheck>,
}

impl SweepOwnership {
    /// Whether a marked copy of the key hashing to `key_hash` is kept
    /// (and unmarked) rather than reclaimed — see the type's doc comment.
    pub fn keeps_hashed(&self, key_hash: KeyHash) -> bool {
        if !self.now.owns_hashed(key_hash) {
            return false;
        }
        let others: Vec<&str> = self
            .now
            .ring
            .owners_hashed(key_hash, self.now.replication)
            .into_iter()
            .filter(|owner| *owner != self.now.name)
            .collect();
        if others.is_empty() {
            return true;
        }
        let Some(taken) = self
            .since
            .iter()
            .position(|check| !check.owns_hashed(key_hash))
        else {
            return true;
        };
        !self.since[..=taken].iter().any(|check| {
            others.iter().any(|other| {
                check
                    .ring
                    .is_owner_hashed(key_hash, other, check.replication)
            })
        })
    }
}

/// The longest name discovery registers a node under.
pub const MAX_NODE_NAME_LENGTH: usize = 128;

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Auth {
        secret: Bytes,
        /// Echoed response tags: the client sent `A <len> T\n` — it wants response
        /// tags echoed on this connection's `G`/`S`/`D` replies.
        tagging: bool,
        /// Issue #125: the client sent the trailing `R` — it understands
        /// the retryable-error status, so a server may answer a
        /// transiently failed request `R` (+tag) instead of the fatal
        /// `E`-and-close, and only on such connections. The node itself
        /// currently has no transient per-request failure to report and
        /// never emits `R`; it accepts and records the token so the
        /// negotiation is uniform across node, proxy, and discovery
        /// (the proxy is the emitter today).
        retry_capable: bool,
    },
    Get {
        key: Key,
    },
    /// `m <ns-len> <n> <key-len-1> ... <key-len-n> [tag]\n<ns><key-1>...<key-n>`
    /// (issue #128 measured, issue #150 production): batches `n` gets
    /// under one wire frame and one cache-actor round trip, instead of
    /// `n` independent `g` frames. Always namespaced — one namespace per
    /// frame, since routing keys on `(namespace, key)` means a
    /// multi-namespace frame couldn't route as a single unit anyway, and
    /// every real many-op consumer (Django's prefix, Keyv's namespace, a
    /// Spring cache name) is already single-namespace.
    ///
    /// The connection handler (`src/server.rs`), not `execute`, is
    /// responsible for per-key wrong-node filtering before this reaches
    /// the cache actor — see its `Command::MultiGet` arm. `execute` here
    /// only ever answers `Value`/`Miss` per key, in `keys`' order.
    ///
    /// This node has no retry/hedge of its own — every command here is a
    /// single node's local answer. Retry-on-`WrongNode` and refresh are
    /// the proxy's/SDK's job, exactly as for `Get`; see
    /// `src/bin/nanocached-proxy.rs`'s `finish_multi_get`/
    /// `retry_multi_get`.
    MultiGet {
        namespace: Bytes,
        keys: Vec<Bytes>,
    },
    /// `o <ns-len> <n> <key-len-1> <value-len-1> ... <key-len-n>
    /// <value-len-n> [ttl] [tag]\n<ns><key-1><value-1>...<key-n><value-n>`
    /// (issue #150): batches `n` sets under one wire frame and one
    /// cache-actor round trip. Always namespaced, same reasoning as
    /// `MultiGet`. **One shared TTL for the whole batch, not per-key** —
    /// every real many-set consumer (Django's `set_many`,
    /// cache-manager's `mset`) already passes one TTL per call; per-key
    /// TTLs would meaningfully complicate the frame for no real
    /// consumer, the same simplification `Clear`'s whole-namespace scope
    /// makes over a fine-grained one.
    ///
    /// Per-key wrong-node filtering happens in the connection handler,
    /// same as `MultiGet` — `execute` only ever answers `Stored` per key,
    /// in `keys`' order, via `Response::MultiStored`.
    MultiSet {
        namespace: Bytes,
        keys: Vec<Bytes>,
        values: Vec<Bytes>,
        ttl: Option<Duration>,
    },
    Set {
        key: Key,
        value: Bytes,
        ttl: Option<Duration>,
    },
    Delete {
        key: Key,
    },
    /// `i <namespace-length> <key-length> <delta> [tag]\n<namespace><key>`
    /// (issue #129): adds `delta` (signed decimal ASCII `i64`; a negative
    /// `delta` is a decrement, so there is no separate decr opcode) to the
    /// key's stored value, in place, and returns the new value. Always
    /// namespaced — unlike `G`/`S`/`D`, this op has no pre-namespace
    /// legacy form to stay compatible with, so it carries
    /// `<namespace-length>` unconditionally (a length of 0 addresses the
    /// default namespace, same as everywhere else).
    ///
    /// Runs on the single-threaded cache actor like every other command,
    /// so the read-modify-write is atomic against every other command on
    /// *this node* — but not across a cluster: see `Cache::incr`'s doc
    /// comment and `src/server.rs`'s `Incr` connection-handler arm for how
    /// replication and migration/decommission forwarding stay consistent
    /// despite that. And not durable: a value INCR'd is exactly as
    /// volatile as one SET — LRU eviction or a TTL still reclaims it. See
    /// `docs/protocol.html`'s `INCR` section for the full caveat this
    /// implies (rate limiting and approximate counters are a good fit;
    /// billing or inventory counts are not).
    Incr {
        key: Key,
        delta: i64,
    },
    /// `k <ns-len> <key-len> <val-len> <cond> [ttl] [tag]\n<ns><key><value>`
    /// (issue #141): compare-and-set. `condition` is decoded from the
    /// wire's `A` (absent expected)/`P` (present expected)/32-hex-digit
    /// digest (exact content expected) token — see `CasCondition`. Stores
    /// `value` only if `condition` holds; otherwise nothing changes.
    /// Always namespaced, same reasoning as `Incr`: this op has no
    /// pre-namespace legacy form.
    ///
    /// Atomic against every other command on *this node* (the
    /// single-threaded cache actor), same as `Incr` — but not across a
    /// cluster on its own: see `Cache::cas_set`'s doc comment and
    /// `src/server.rs`'s `CasSet` connection-handler arm for how
    /// replication forwards only the literal result, never `k` itself.
    /// And not a distributed lock: LRU eviction reclaims the key exactly
    /// as it would after a plain `S`, which can silently let two
    /// `condition: Absent` callers both believe they "won" — see
    /// `docs/protocol.html`'s CAS section.
    CasSet {
        key: Key,
        condition: CasCondition,
        value: Bytes,
        ttl: Option<Duration>,
    },
    /// `x <ns-len> <key-len> <cond> [tag]\n<ns><key>` (issue #141):
    /// compare-and-delete. `<cond>` is always a 32-hex-digit digest here
    /// — `parse_with_mode` rejects `A`/`P` for `x` as a fatal parse error,
    /// since an absent- or present-only conditioned delete is already the
    /// plain, unconditional `d`. Same atomicity/replication/eviction
    /// caveats as `CasSet`.
    CasDelete {
        key: Key,
        expected_digest: [u8; 16],
    },
    /// `t <ns-len> <key-len> [ttl] [G] [tag]\n<ns><key>` (issue #823):
    /// replaces an entry's expiry in place — `ttl` seconds from receipt
    /// (`0` expires it at once), or no expiry at all when the field is
    /// omitted, since "never expire" has to be sayable — without touching
    /// the value, and never creates a key. With `get` (the `G` token) it
    /// is a read as well: the reply carries the value, and the entry
    /// becomes the most recently used and counts as a hit or a miss like
    /// `Get`; a plain touch does none of that. Always namespaced, same
    /// reasoning as `Incr`.
    ///
    /// Unlike `Incr`, `CasSet` and `CasDelete` this is idempotent — the
    /// expiry is absolute from receipt, not relative to what the entry
    /// holds — so it is not primary-only: every owner accepts it like a
    /// plain write, and the SDK sends it to all of them. `execute` always
    /// answers with the value (`Response::Touched`) so the connection
    /// handler can forward the result of a touch during a join or a leave
    /// as the `Set` it amounts to; the handler answers a client that
    /// did not ask for the value with a bare `S`.
    Touch {
        key: Key,
        ttl: Option<Duration>,
        get: bool,
    },
    /// `y <ns-len> <n> <key-len-1> ... <key-len-n> [ttl] [G] [tag]\n<ns><key-1>
    /// ...<key-n>`: `t` for `n` keys of one namespace under one frame and
    /// one cache-actor round trip. **One TTL for the whole batch**, as `o`
    /// has one: it counts from receipt, `0` expires every key at once and
    /// omitting it removes the TTL. A missing or expired key is answered as
    /// a miss and never created. With `get` (`G`) the batch is a read as
    /// well and answers like `m` (the value of each key it touched, up to
    /// `MAX_MULTI_REPLY_VALUE_BYTES`); without it the answer carries no
    /// values.
    ///
    /// Idempotent and not primary-only, like `Touch`: every owner of a key
    /// accepts it, and the SDK sends the `G` form to a key's primary and
    /// the plain form to the others. `execute` answers like `MultiGet` in
    /// both forms, so the connection handler can forward each touched key
    /// during a join or a leave as the `Set` it amounts to; it turns that
    /// into the plain form's reply itself.
    MultiTouch {
        namespace: Bytes,
        keys: Vec<Bytes>,
        ttl: Option<Duration>,
        get: bool,
    },
    /// `c <namespace-length> [tag]\n<namespace>` (issue #106): drops one
    /// namespace's every entry. A zero-length namespace clears the
    /// default one. Not key-addressed, so no wrong-node check applies:
    /// clients fan it out to every member and each node drops its own
    /// sub-map.
    Clear {
        namespace: Bytes,
    },
    /// `F [tag]\n` (issue #106): the whole-store flush — every
    /// namespace, the default one included.
    ClearAll,
    /// `f <namespace-length> <token-length> [A] [tag]\n<token><namespace>`:
    /// a clear forwarded by another node (a join's old owner replaying a
    /// client's clear to the joiner, a decommissioning node mirroring it
    /// to its entrants). Carries the receiving node's membership token
    /// like `U`/`u`, drops the namespace (or, with the trailing `A`,
    /// every namespace), and is acknowledged `C`. Distinct from `c`/`F`
    /// so the receiver can tell a forwarded clear from a client's own: a
    /// forwarded clear goes on through the receiver's join targets like
    /// a client's, but through its own decommission's or
    /// re-replication's window only when it removed something there,
    /// which is what ends the clear that two nodes forwarding to each
    /// other used to send around until a window closed.
    HandoffClear {
        all: bool,
        namespace: Bytes,
        token: String,
    },
    /// Every cache command addresses a `Key` — namespace plus name (issue
    /// #105). The legacy `G`/`S`/`D` frames address the default (empty)
    /// namespace; their lowercase `g`/`s`/`d` counterparts carry an
    /// explicit, length-prefixed namespace field first.
    /// Internal-only (staged node join): never produced by `parse()`, constructed
    /// directly by the migration task to snapshot every key this node
    /// currently holds, to compute which ones a newly joining node now
    /// owns. See `Response::Keys` and `Cache::keys`'s doc comment for why
    /// this is keys-only rather than full entries, and (tenth-pass audit,
    /// 2026-09-02) for why that snapshot's O(n) synchronous cost is a
    /// documented limitation rather than something this bounds.
    ListEntries,
    /// Internal-only (staged node join): the migration task's live re-check of a
    /// single key's current value right before sending it, instead of
    /// trusting `ListEntries`'s snapshot (which may be stale by the time
    /// this key's turn comes up). Answered with `Response::Entries`
    /// holding zero or one entry — reusing its shape rather than adding a
    /// new one for what's otherwise the exact same data.
    PeekEntry {
        key: Key,
    },
    /// Internal-only: `PeekEntry` that answers nothing for a copy this node
    /// holds dead — `migrated`-marked since a join took the key away
    /// (issue #970). A handoff sender (join transfer, decommission drain,
    /// re-replication after a membership change) must not pass such a copy
    /// on: the owners hold the live state, and a key they deleted or
    /// expired since the mark would come back from the dead copy on the
    /// receiver (seen on a joiner, put-if-absent, when a displaced node's
    /// re-replication pass outran the sweep that was removing its marks).
    PeekLiveEntry {
        key: Key,
    },
    /// Internal-only (issue #2396): of `keys`, the ones `PeekEntry` — or,
    /// with `skip_dead`, `PeekLiveEntry` — would answer an entry for, in
    /// one request. A decommission drain that stops counts with it the
    /// keys it still had to send, which can be most of the cache: one
    /// round trip each would hold up a stop past
    /// `DECOMMISSION_OVERRIDE_GRACE`. Answered with `Response::Keys`.
    LiveKeys {
        keys: Vec<Key>,
        skip_dead: bool,
    },
    /// Internal-only (staged node join): marks a key as handed off to another
    /// node during a migration this node was the source for. `Sweep`
    /// reclaims marked entries later.
    MarkMigrated {
        key: Key,
        join: JoinMarks,
    },
    /// Internal-only (staged node join): reverses `MarkMigrated` for every
    /// key of a restore (a cancelled or superseded migration, see
    /// `Command::CancelMigration`) in one round trip to the cache task, so
    /// `Sweep` doesn't reclaim them after all (see
    /// `Cache::unmark_migrated_many`).
    UnmarkMigratedMany {
        keys: Vec<Key>,
    },
    /// `U <ns-len> <key-len> <val-len> <token-len> [ttl] [A] [tag]\n
    /// <token><ns><key><value>` (issue #124, cluster-internal like
    /// `M`/`X`): a decommissioning node handing one of its entries to the
    /// key's post-leave owner, or (issue #266) a survivor re-replicating
    /// a key to the owner an eviction promoted. Executes as `Set`, unless
    /// the trailing `A` token (put-if-absent, same "content, not
    /// position, disambiguates it" idiom as `k`'s `<cond>`) is present,
    /// in which case it executes as set-if-absent instead —
    /// re-replication runs after the fact and must not clobber a newer
    /// client write that raced it, so it asks for absent semantics; an
    /// ordinary decommission handoff never sets `A`, since nothing else
    /// could have written to an entrant that doesn't own the key yet.
    /// Either way the difference from `Set` is in the connection handler,
    /// which skips the wrong-node check — the receiver becomes this
    /// key's owner only once discovery publishes the post-change roster,
    /// which by design happens *after* the transfer — and the receiver
    /// acks `S\n` either way: a key already present under `A` is a
    /// success for the sender, not a conflict.
    ///
    /// `token` (issue #295) is *this receiving node's own* membership
    /// token, same "the shared secret only proves cluster membership, not
    /// that the sender is entitled to skip the wrong-node check" reasoning
    /// `Migrate::token`'s doc comment gives for `M` — without it any
    /// shared-secret client could forge `U` to write a key here this node
    /// doesn't actually own. It leads the body (before `namespace`/`key`/
    /// `value`, same as `X`'s `<token><joining_name>`) so the connection
    /// handler can verify it before acting.
    ///
    /// `ahead_of_ring` (issue #601) is not on the wire: the parser leaves
    /// it `false`, and the connection handler sets it after the token
    /// check to whether this node does *not* own `key` under the
    /// membership it has adopted — the write arrived ahead of the ring
    /// that will make it an owner. Only such a write pauses the ownership
    /// reclaim pass (`Cache::handoff_set`); one for a key this node
    /// already owns is, to the pass, a client write.
    HandoffSet {
        key: Key,
        value: Bytes,
        ttl: Option<Duration>,
        if_absent: bool,
        token: String,
        ahead_of_ring: bool,
    },
    /// `u <ns-len> <key-len> <token-len> [tag]\n<token><ns><key>` (issue
    /// #124, cluster-internal like `U`): a decommissioning node
    /// forwarding a concurrent client delete to the key's post-leave
    /// owner. Executes exactly as `Delete`; the connection handler skips
    /// the wrong-node check for the same reason it does for `U` — the
    /// receiver owns the key only once the post-leave roster publishes.
    ///
    /// `token` (issue #295) is this receiving node's own membership
    /// token, same reasoning and body ordering as `HandoffSet::token`.
    HandoffDelete {
        key: Key,
        token: String,
    },
    /// Internal-only (issue #124): the metrics endpoint's snapshot
    /// request — never produced by `parse()`, constructed by the metrics
    /// server task. Answered with `Response::Stats`.
    /// Internal-only: the metrics snapshot, with at most this many
    /// per-namespace rows (the largest by bytes) — see `Cache::stats_top`.
    Stats {
        largest_namespaces: usize,
    },
    /// Internal-only (staged node join): the active-deletion pass, run
    /// periodically by a background task. Since TTL expiry is otherwise
    /// only checked lazily on access, proactively removes anything
    /// already past its TTL; with `marked` also reclaims every marked
    /// entry — withheld (issue #62) while the join those marks belong to
    /// is still undecided, see `run_sweep` in `server.rs`.
    Sweep {
        marked: bool,
        /// This node's ownership under its adopted ring and the ones
        /// before it, when it has one: a marked copy of a key it owns is
        /// kept and unmarked rather than reclaimed when no other current
        /// owner can re-replicate a fresher state — see `SweepOwnership`
        /// and `Cache::sweep_keeping`.
        owned: Option<SweepOwnership>,
    },
    /// Internal-only (issue #582): one chunk of the ownership reclaim
    /// pass, see `run_reclaim` in `server.rs`. Removes each of `keys` this
    /// node holds but owns under none of `checks` — every membership
    /// discovery published during the reclaim grace — unless a handoff
    /// write landed within `handoff_quiet_for` (`Cache::reclaim_unowned`).
    /// With no `keys` it removes nothing and only reports (issue #594): the
    /// pause, and how many handoff writes have landed so far.
    ReclaimUnowned {
        keys: Vec<Key>,
        checks: Vec<OwnerCheck>,
        handoff_quiet_for: Duration,
    },
    /// Staged node join: sent by discovery to a `Joined` node when a new node is
    /// joining, so this node can compute (via `HashRing`) how each of its
    /// own keys' top-R owner set changes (client-side replication). `joining_name`/
    /// `joining_addr` identify the joining node; `joined` is every
    /// currently-`Joined` node (node identity decoupled from address names, including this one) — the
    /// "before" roster, to which `joining_name` is the "after" addition.
    /// `replication` is discovery's replication factor R (client-side replication) — the
    /// single source nodes learn R from.
    ///
    /// `token` is *this receiving node's own* membership token (issue #34),
    /// echoed back by discovery to prove the `M` really came from a
    /// discovery server this node registered with — the only party that
    /// knows it. This closes the gap where any holder of the shared secret
    /// (every client) could otherwise send `M` directly and make the node
    /// stream its cache to an attacker-chosen address. It does not violate
    /// Per-node membership tokens's "tokens are never sent back out" invariant: the token in
    /// an `M` is the *recipient's* own token (which it already holds and no
    /// client knows), never some other node's.
    ///
    /// `joining_token` (issue #295) is the *joining* node's own membership
    /// token — discovery already holds it from the joiner's own `J`/`P`,
    /// the same way it holds every registered node's. Unlike `token`
    /// above, this genuinely is "some other node's" token, but handing it
    /// to THIS specific receiving node is a deliberate, narrow exception
    /// to Per-node membership tokens's "never sent back out" invariant: discovery is
    /// granting this ready node a scoped, time-boxed trust relationship
    /// with the joiner for the one purpose of authorizing the `U`/`u`
    /// frames this handoff (and any issue #266 re-replication onto the
    /// joiner) may need to send it (see `Command::HandoffSet::token`) —
    /// not a broadcast of the joiner's token to anyone who merely learns
    /// its name (`L` still lists names only). Stored on this node's
    /// `ActiveMigration` for that handoff's duration, never persisted or
    /// forwarded elsewhere.
    ///
    /// `generation` (tenth-pass audit, 2026-09-02, issue #421(c)/#34): the
    /// dispatching `PendingJoin`'s generation counter
    /// (`nanocached-discovery`'s `next_join_generation`), echoed back
    /// unchanged in this node's own `C` report so discovery can tell a
    /// completion report for the join that sent this `M` apart from one
    /// for a since-abandoned-and-superseded join that reused the same
    /// `joining_name` (see `nanocached-discovery`'s `handle_complete`).
    /// `None` when the `M` frame this was parsed from omitted the
    /// trailing generation field — an old discovery server that predates
    /// this fix — in which case this node's own `C` falls back to the
    /// legacy, generation-free form (see `complete_message`'s doc
    /// comment for the rolling-upgrade rationale).
    Migrate {
        token: String,
        joining_name: String,
        joining_addr: String,
        joining_token: String,
        joined: Vec<(String, String)>,
        replication: usize,
        generation: Option<u64>,
    },
    /// Staged node join: sent by discovery to a ready node to abandon a handoff
    /// it's mid-`Migrate` for — a ready or joining node died, or
    /// discovery gave up waiting on a completion report. `joining_name`
    /// identifies which handoff to abandon (a node only ever has one
    /// active at a time, but a cancel for an already-finished or
    /// never-started one must be a safe no-op — see `run_migration`).
    ///
    /// `token` is this receiving node's own membership token, echoed by
    /// discovery for the same reason as `Migrate::token` — otherwise any
    /// client holding the shared secret could abort a legitimate handoff.
    CancelMigration {
        token: String,
        joining_name: String,
    },
    /// Issue #2289: `K <name-len> <token-len>\n<token><name>`, sent by a
    /// joiner discovery has just promoted to each member it joined, asking
    /// it to close its forwarding window for the joiner: confirm the join
    /// from discovery's published roster, wait for the client writes that
    /// may still queue a forward, flush the queue, and answer `A`. Until
    /// every member has (or a bound passes) the joiner holds client writes.
    ///
    /// `token` is the joiner's own membership token, the one its handoff
    /// frames carry, so the receiver can tell it is the joiner its window
    /// is for and not a client holding the shared secret.
    CloseJoinWindow {
        token: String,
        joining_name: String,
    },
    /// `I <name-len>\n<name>`, sent once by a node on a forwarding
    /// connection it opens to another node, before any handoff frame:
    /// `name` is the sender's own node name. The receiver answers `A` and
    /// does not relay a handoff frame (`U`, `u`, `f`) that arrives on the
    /// connection back to the node of that name.
    NameHandoffSender {
        name: String,
    },
}

impl Command {
    /// Executes a cache operation. `Command::Auth`/`Migrate`/
    /// `CancelMigration` are intercepted by the connection handler before
    /// a command ever reaches this point (none is a plain cache
    /// operation: `Auth` because the actor has no auth state,
    /// `Migrate`/`CancelMigration` because they need network access or
    /// migration-task state the cache actor doesn't have), so none can
    /// appear here.
    pub fn execute(self, cache: &mut Cache) -> Response {
        match self {
            Self::Auth { .. }
            | Self::Migrate { .. }
            | Self::CancelMigration { .. }
            | Self::CloseJoinWindow { .. }
            | Self::NameHandoffSender { .. } => {
                unreachable!(
                    "Auth, Migrate, and CancelMigration are handled by the connection handler, \
                     not the cache actor"
                )
            }

            Self::Get { key } => match cache.get(&key) {
                Some(value) => Response::Value(value),
                None => Response::NotFound,
            },

            // Both resolve the namespace once for the whole frame
            // (`Cache::get_many`/`set_many`): a namespace name can be
            // ~1 MiB, and resolving it per key made one frame of tiny keys
            // cost gigabytes of hashing on this single thread.
            Self::MultiGet { namespace, keys } => {
                let entries = cache
                    .get_many(&namespace, &keys, MAX_MULTI_REPLY_VALUE_BYTES)
                    .into_iter()
                    .map(|value| value.map_or(MultiEntry::Miss, MultiEntry::Value))
                    .collect();
                Response::Multi(entries)
            }
            Self::MultiSet {
                namespace,
                keys,
                values,
                ttl,
            } => {
                let stored = vec![MultiAckEntry::Stored; keys.len()];
                cache.set_many(&namespace, keys.into_iter().zip(values), ttl);
                Response::MultiAck(stored)
            }

            Self::Set { key, value, ttl } => {
                match ttl {
                    Some(ttl) => cache.set_with_ttl(key, value, ttl),
                    None => cache.set(key, value),
                }
                Response::Stored
            }

            Self::HandoffSet {
                key,
                value,
                ttl,
                if_absent,
                // Verified by the connection handler before this ever
                // reaches `execute` (see `Command::HandoffSet::token`'s
                // doc comment) — nothing left for the cache actor to do
                // with it.
                token: _,
                ahead_of_ring,
            } => {
                if if_absent {
                    // Issue #266: re-replication after an eviction — must
                    // not regress a newer client write that raced it. An
                    // already-present key is still a success for the
                    // sender (`Response::Stored` either way): the value
                    // that won is by definition at least as new as what
                    // re-replication was carrying. Issue #394: the
                    // handoff variants leave the client-visible
                    // `sets`/`cas_sets` counters alone — no client asked
                    // for this write.
                    // `StoredUnchanged` carries the one distinction a
                    // leaving node needs (see `Cache::handoff_set`).
                    match cache.handoff_set_if_absent(&key, value, ttl, ahead_of_ring) {
                        CasResult::Stored => Response::Stored,
                        CasResult::Mismatch => Response::StoredUnchanged,
                    }
                } else if cache.handoff_set(key, value, ttl, ahead_of_ring) {
                    Response::Stored
                } else {
                    Response::StoredUnchanged
                }
            }

            Self::Delete { key } => {
                if cache.delete(&key) {
                    Response::Deleted
                } else {
                    Response::NotFound
                }
            }

            Self::HandoffDelete {
                key,
                // Verified by the connection handler before this ever
                // reaches `execute` — see `Command::HandoffDelete::token`.
                token: _,
            } => match cache.handoff_delete(&key) {
                HandoffDeleted::Removed => Response::Deleted,
                HandoffDeleted::Absent => Response::NotFound,
                HandoffDeleted::Repeated => Response::NotFoundRepeated,
            },

            Self::Incr { key, delta } => match cache.incr(&key, delta) {
                IncrResult::Value(value, remaining_ttl) => {
                    Response::Incremented(Bytes::from(value.to_string()), remaining_ttl)
                }
                IncrResult::NotFound => Response::NotFound,
                IncrResult::NotNumeric => Response::NotNumeric,
            },

            Self::CasSet {
                key,
                condition,
                value,
                ttl,
            } => match cache.cas_set(&key, condition, value, ttl) {
                CasResult::Stored => Response::Stored,
                CasResult::Mismatch => Response::NotFound,
            },

            Self::CasDelete {
                key,
                expected_digest,
            } => {
                if cache.cas_delete(&key, expected_digest) {
                    Response::Deleted
                } else {
                    Response::NotFound
                }
            }

            Self::MultiTouch {
                namespace,
                keys,
                ttl,
                get,
            } => {
                // The values of a plain batch never leave the node, so only a
                // `G` one is bounded by what a reply may carry.
                let bound = if get {
                    MAX_MULTI_REPLY_VALUE_BYTES
                } else {
                    usize::MAX
                };
                let entries = cache
                    .touch_many(&namespace, &keys, ttl, get, bound)
                    .into_iter()
                    .map(|value| value.map_or(MultiEntry::Miss, MultiEntry::Value))
                    .collect();
                Response::Multi(entries)
            }
            Self::Touch { key, ttl, get } => match cache.touch(&key, ttl, get) {
                Some((value, remaining_ttl)) => Response::Touched(value, remaining_ttl),
                None => Response::NotFound,
            },

            Self::Clear { namespace } => Response::Cleared(cache.clear(&namespace)),
            Self::ClearAll => Response::Cleared(cache.clear_all()),
            Self::HandoffClear {
                all,
                namespace,
                // Verified by the connection handler before this ever
                // reaches `execute`, as for `HandoffDelete`.
                token: _,
            } => Response::Cleared(if all {
                cache.clear_all()
            } else {
                cache.clear(&namespace)
            }),

            Self::ListEntries => Response::Keys(cache.keys()),

            Self::PeekEntry { key } => {
                Response::Entries(cache.peek_entry(&key).into_iter().collect())
            }

            Self::PeekLiveEntry { key } => {
                Response::Entries(cache.peek_live_entry(&key).into_iter().collect())
            }

            Self::LiveKeys { keys, skip_dead } => Response::Keys(
                keys.into_iter()
                    .filter(|key| {
                        if skip_dead {
                            cache.peek_live_entry(key).is_some()
                        } else {
                            cache.peek_entry(key).is_some()
                        }
                    })
                    .collect(),
            ),

            Self::MarkMigrated { key, join } => {
                cache.mark_migrated_by(&key, join);
                Response::Marked
            }

            Self::UnmarkMigratedMany { keys } => {
                cache.unmark_migrated_many(&keys);
                Response::Unmarked
            }

            Self::Stats { largest_namespaces } => {
                Response::Stats(Box::new(cache.stats_top(largest_namespaces)))
            }

            Self::Sweep { marked, owned } => {
                let removed = match (marked, owned) {
                    (true, Some(owned)) => {
                        // One namespace hash per run of marked keys sharing a
                        // namespace allocation (the sweep queues them so), as
                        // `ReclaimUnowned` does: hashing a client-chosen
                        // namespace of hundreds of KB again for every marked
                        // key stalled the cache thread for over a second per
                        // chunk.
                        let hasher = std::cell::RefCell::new(KeyHasher::default());
                        cache.sweep_keeping(&|key: &Key| {
                            let key_hash = hasher.borrow_mut().hash(key);
                            owned.keeps_hashed(key_hash)
                        })
                    }
                    (true, None) => cache.sweep(),
                    (false, _) => cache.sweep_expired(),
                };
                Response::Swept {
                    removed,
                    backlog: cache.has_sweep_backlog(),
                }
            }
            Self::ReclaimUnowned {
                keys,
                checks,
                handoff_quiet_for,
            } => {
                // One hash per key, and one namespace hash per run of
                // keys sharing a namespace allocation (`Cache::keys()`
                // groups them so): the whole namespace used to be hashed
                // again for every key and every check, which stalled the
                // cache thread for hundreds of milliseconds per chunk
                // under a namespace of a few hundred KB.
                let hasher = std::cell::RefCell::new(KeyHasher::default());
                let owned = |key: &Key| {
                    let key_hash = hasher.borrow_mut().hash(key);
                    checks.iter().any(|check| check.owns_hashed(key_hash))
                };
                let report = cache.reclaim_unowned(&keys, &owned, handoff_quiet_for);
                Response::Reclaimed {
                    removed: report.removed,
                    paused: report.paused,
                    handoff_writes: report.handoff_writes,
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    InvalidCommand,
    InvalidLength,
    EmptyKey,
    EmptySecret,
    /// A name/address field in `M` (staged node join / node identity decoupled from address) was declared with
    /// length 0.
    EmptyField,
    /// A name/address field in `M` wasn't valid UTF-8.
    InvalidUtf8,
    Incomplete,
    /// A fully buffered `m`/`o`/`y` frame whose per-key working memory the
    /// caller has not charged yet (see `parse_resumable`'s `frame_charged`).
    /// Like `Incomplete`, it leaves `input` untouched and keeps the
    /// resumable progress, and it carries what the caller needs to charge
    /// and to apply its request-size limit before the key vectors exist.
    ChargeRequired {
        /// The number of keys the frame's header declares (and has, as the
        /// header was walked in full to learn the frame's length).
        keys: usize,
        /// Whether each key also has a value (`o`), so that a second
        /// `Bytes` handle per key is built.
        values: bool,
        /// The frame's length in bytes, from the start of `input`.
        frame_len: usize,
    },
}

/// Parses one request from the front of `input`. On success, the consumed
/// bytes are removed from `input` via `BytesMut::split_to`, and the
/// returned command's key/value share that removed chunk's allocation
/// (no copy). On `Incomplete`, `input` is left untouched.
#[cfg(test)]
pub fn parse(input: &mut BytesMut) -> Result<Command, ParseError> {
    parse_with_mode(input, false, &mut MigrateProgress::default(), true).map(|(command, _)| command)
}

/// Echoed response tags: `parse` for a connection whose `A ... T` negotiation
/// succeeded. `G`/`S`/`D` headers must carry the client's tag as their
/// last field, returned alongside for the response to echo; commands
/// that never carry one (`A`, `M`, `X`) return `None`.
#[cfg(test)]
pub fn parse_tagged(input: &mut BytesMut) -> Result<(Command, Option<u32>), ParseError> {
    parse_with_mode(input, true, &mut MigrateProgress::default(), true)
}

/// `parse`/`parse_tagged` for a connection's read loop, which calls this
/// again every time more bytes arrive after an `Incomplete`. `progress`
/// carries how far an `M` roster scan got on the previous attempt, so a
/// large `M` frame trickling in `READ_CHUNK_SIZE` at a time is validated
/// once overall instead of from entry #1 on every read (which was
/// quadratic in the roster size — and, since this parse runs before the
/// connection authenticates, a cheap pre-auth CPU exhaustion vector on
/// the single-threaded runtime). The caller must reset `progress` (or
/// hand in a fresh one) whenever `input`'s front changes for any reason
/// other than bytes being appended — i.e. after every successfully
/// parsed command.
///
/// `frame_charged` is the two-phase gate for the multi-key frames (`m`,
/// `o`, `y`): they build a vector of key handles (two for `o`) that is
/// about 32 bytes per key — 10 MB for a 1 MiB frame of one-byte keys —
/// which the connection must have charged against the in-flight budget
/// *before* it exists, since charging can wait. While `frame_charged` is
/// false, such a frame that is fully buffered answers
/// `ParseError::ChargeRequired` instead of being parsed (`input` untouched,
/// `progress` kept); the caller charges what it names and parses again
/// with `frame_charged` true. Every other command ignores the flag.
pub fn parse_resumable(
    input: &mut BytesMut,
    tagged: bool,
    progress: &mut MigrateProgress,
    frame_charged: bool,
) -> Result<(Command, Option<u32>), ParseError> {
    let parsed = parse_with_mode(input, tagged, progress, frame_charged);

    if !matches!(
        parsed,
        Err(ParseError::Incomplete | ParseError::ChargeRequired { .. })
    ) {
        *progress = MigrateProgress::default();
    }

    parsed
}

/// How far the frame at the front of the buffer got before running out of
/// buffered bytes — see `parse_resumable`. For an `M` roster it records a
/// position and a count, never per-entry data: a span per entry (32 bytes,
/// 5 MB for a 1 MiB frame of the smallest entries) would be memory the
/// connection holds outside the in-flight budget for as long as the frame
/// is unfinished.
///
/// Also carries the top-level header line's own `\n` scan progress
/// (`line_end`/`line_scanned_to`) — same idea, one level up: without it,
/// a header line trickling in one small `read()` at a time (or a long
/// header followed by a body trickling in afterwards) made
/// `parse_with_mode` re-scan the whole buffered prefix for `\n` on every
/// call, quadratic in the header length and reachable pre-auth. Once
/// `line_end` is found it's reused outright, with no further scanning,
/// until `parse_resumable` resets this on any non-`Incomplete` result.
#[derive(Debug, Default)]
pub struct MigrateProgress {
    line_end: Option<usize>,
    line_scanned_to: usize,
    frame_end: Option<usize>,
    multi_key: Option<MultiKeyFrame>,
    roster: Option<RosterScan>,
}

#[derive(Clone, Copy, Debug)]
struct MultiKeyFrame {
    keys: usize,
    values: bool,
}

#[derive(Debug)]
struct RosterScan {
    header: MigrateHeader,
    cursor: usize,
    /// How many entries lie before `cursor`.
    entries_done: usize,
}

/// Finds the top-level header line's terminating `\n`, resuming
/// `progress`'s prior scan instead of re-examining bytes already
/// confirmed `\n`-free (or re-scanning at all once `line_end` is known).
fn find_header_line_end(input: &[u8], progress: &mut MigrateProgress) -> Option<usize> {
    if let Some(end) = progress.line_end
        && input.len() > end
    {
        return Some(end);
    }
    // Shouldn't happen given `parse_resumable`'s reset-on-consume
    // invariant, but fall through to a fresh scan rather than trust a
    // now out-of-range `line_end`.
    let start = progress.line_scanned_to.min(input.len());
    match find_lf(&input[start..]) {
        Some(relative) => {
            let end = start + relative;
            progress.line_end = Some(end);
            Some(end)
        }
        None => {
            progress.line_scanned_to = input.len();
            None
        }
    }
}

fn parse_with_mode(
    input: &mut BytesMut,
    tagged: bool,
    progress: &mut MigrateProgress,
    frame_charged: bool,
) -> Result<(Command, Option<u32>), ParseError> {
    let header_end = find_header_line_end(&input[..], progress).ok_or(ParseError::Incomplete)?;

    frame_gate(input.len(), progress, frame_charged)?;
    if let Some(roster) = &mut progress.roster {
        return parse_migrate(input, header_end, roster).map(|command| (command, None));
    }

    let header = &input[..header_end];

    let mut parts = header.split(|byte| *byte == b' ');
    let command = parts.next().ok_or(ParseError::InvalidCommand)?;

    match command {
        b"A" => {
            let secret_length = parts.next().ok_or(ParseError::InvalidLength)?;

            // Echoed response tags: an optional literal `T` requests tagged mode.
            // Accepted regardless of the connection's current mode, since
            // this is the field that *establishes* the mode. An optional
            // trailing `R` (issue #125) declares that this client
            // understands the retryable-error status — a server may then
            // answer a failed request `R` instead of the fatal
            // `E`-and-close. Order is fixed (`[T] [R]`), matching how the
            // SDKs probe capabilities in one deterministic frame.
            let mut tagging = false;
            let mut retry_capable = false;
            match parts.next() {
                None => {}
                Some(b"T") => {
                    tagging = true;
                    match parts.next() {
                        None => {}
                        Some(b"R") => retry_capable = true,
                        Some(_) => return Err(ParseError::InvalidCommand),
                    }
                }
                Some(b"R") => retry_capable = true,
                Some(_) => return Err(ParseError::InvalidCommand),
            }

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let secret_length = parse_length(secret_length)?;

            if secret_length == 0 {
                return Err(ParseError::EmptySecret);
            }

            let secret_start = header_end + 1;
            let [secret_end] = field_ends(secret_start, [secret_length])?;
            let frame = take_frame(input, secret_end, progress)?;
            let secret = frame.slice(secret_start..secret_end);

            Ok((
                Command::Auth {
                    secret,
                    tagging,
                    retry_capable,
                },
                None,
            ))
        }

        // Namespaced variants (issue #105): the lowercase letter carries
        // one extra leading `<namespace-length>` field and the namespace
        // bytes lead the body. A length of 0 addresses the default
        // namespace, same as the uppercase form.
        b"G" | b"D" | b"g" | b"d" => {
            let namespaced = command == b"g" || command == b"d";
            let namespace_length = if namespaced {
                parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?
            } else {
                0
            };
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let key_length = parse_length(key_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }

            let namespace_start = header_end + 1;
            let [key_start, key_end] = field_ends(namespace_start, [namespace_length, key_length])?;

            let is_get = command == b"G" || command == b"g";

            let frame = take_frame(input, key_end, progress)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );

            Ok((
                if is_get {
                    Command::Get { key }
                } else {
                    Command::Delete { key }
                },
                tag,
            ))
        }

        // `u <ns-len> <key-len> <token-len> [tag]\n<token><ns><key>` (issue
        // #124, cluster-internal): always namespaced (a leading
        // `<ns-len>`, same as `d`) — `u` has no unnamespaced legacy form.
        // Issue #295: carries `<token-len>` and leads the body with
        // `token`, same "check it before touching the rest" ordering as
        // `X`'s `<token><joining_name>` — see `Command::HandoffDelete::
        // token`'s doc comment.
        b"u" => {
            let namespace_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let token_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let namespace_length = parse_length(namespace_length)?;
            let key_length = parse_length(key_length)?;
            let token_length = parse_length(token_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }
            if token_length == 0 {
                return Err(ParseError::EmptyField);
            }

            let token_start = header_end + 1;
            let [namespace_start, key_start, key_end] =
                field_ends(token_start, [token_length, namespace_length, key_length])?;
            let frame = take_frame(input, key_end, progress)?;
            let token = decode_field(&frame, token_start, token_length)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );

            Ok((Command::HandoffDelete { key, token }, tag))
        }

        // Issue #128 measurement prototype: `m <ns-len> <n>
        // <key-len-1>...<key-len-n> [tag]\n<ns><key-1>...<key-n>` — see
        // `Command::MultiGet`'s doc comment. `n` and every `<key-len-i>`
        // are read via `parts.next()`, which fails fast (`?`) the moment
        // a claimed count outruns the actual header fields, so a header
        // lying about a huge `n` never drives a matching-size allocation
        // — `key_lengths` only ever grows to as many fields as are
        // genuinely present in the (already length-bounded) header.
        b"m" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let count = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;

            if count == 0 {
                return Err(ParseError::InvalidLength);
            }

            let mut key_lengths = Vec::new();
            for _ in 0..count {
                let length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;

                if length == 0 {
                    return Err(ParseError::EmptyKey);
                }

                key_lengths.push(length);
            }

            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let namespace_start = header_end + 1;
            let mut cursor = namespace_start
                .checked_add(namespace_length)
                .ok_or(ParseError::InvalidLength)?;
            let mut key_spans = Vec::with_capacity(key_lengths.len());

            for length in key_lengths {
                let start = cursor;
                cursor = start.checked_add(length).ok_or(ParseError::InvalidLength)?;
                key_spans.push((start, cursor));
            }

            let multi_key = MultiKeyFrame {
                keys: count,
                values: false,
            };
            let frame = take_multi_key_frame(input, cursor, multi_key, progress, frame_charged)?;
            let namespace = frame.slice(namespace_start..namespace_start + namespace_length);
            let keys = key_spans
                .into_iter()
                .map(|(start, end)| frame.slice(start..end))
                .collect();

            Ok((Command::MultiGet { namespace, keys }, tag))
        }

        // `y <ns-len> <n> <key-len-1>...<key-len-n> [ttl] [G] [tag]\n<ns><key-1>
        // ...<key-n>` — see `Command::MultiTouch`'s doc comment. `m`'s shape
        // with `t`'s `[ttl] [G]` tail, and the same "claimed `n` can't outrun
        // the header" defense.
        b"y" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let count = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;

            if count == 0 || namespace_length.saturating_mul(count) > MAX_MULTI_NAMESPACE_KEY_BYTES
            {
                return Err(ParseError::InvalidLength);
            }

            let mut key_lengths = Vec::new();
            for _ in 0..count {
                let length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;

                if length == 0 {
                    return Err(ParseError::EmptyKey);
                }

                key_lengths.push(length);
            }

            // Issue #1174: at most `[ttl] [G] [tag]` is valid, so collecting
            // four tokens is enough to reject anything longer without
            // allocating a slot per token of a header that is up to 1 MiB.
            let mut tail: Vec<&[u8]> = parts.take(4).collect();
            let tag = if tagged {
                Some(parse_tag(tail.pop().ok_or(ParseError::InvalidLength)?)?)
            } else {
                None
            };
            let get = tail.last().is_some_and(|field| *field == b"G");
            if get {
                tail.pop();
            }
            let ttl = match tail[..] {
                [] => None,
                [ttl] => Some(parse_ttl(ttl)?),
                _ => return Err(ParseError::InvalidLength),
            };

            let namespace_start = header_end + 1;
            let mut cursor = namespace_start
                .checked_add(namespace_length)
                .ok_or(ParseError::InvalidLength)?;
            let mut key_spans = Vec::with_capacity(key_lengths.len());

            for length in key_lengths {
                let start = cursor;
                cursor = start.checked_add(length).ok_or(ParseError::InvalidLength)?;
                key_spans.push((start, cursor));
            }

            let multi_key = MultiKeyFrame {
                keys: count,
                values: false,
            };
            let frame = take_multi_key_frame(input, cursor, multi_key, progress, frame_charged)?;
            let namespace = frame.slice(namespace_start..namespace_start + namespace_length);
            let keys = key_spans
                .into_iter()
                .map(|(start, end)| frame.slice(start..end))
                .collect();

            Ok((
                Command::MultiTouch {
                    namespace,
                    keys,
                    ttl,
                    get,
                },
                tag,
            ))
        }

        // Issue #150: `o <ns-len> <n> <key-len-1> <value-len-1>...
        // <key-len-n> <value-len-n> [ttl] [tag]\n<ns><key-1><value-1>...
        // <key-n><value-n>` — see `Command::MultiSet`'s doc comment. Same
        // "claimed `n` can't outrun the header" defense as `m`'s loop.
        b"o" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let count = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;

            if count == 0 || namespace_length.saturating_mul(count) > MAX_MULTI_NAMESPACE_KEY_BYTES
            {
                return Err(ParseError::InvalidLength);
            }

            let mut lengths = Vec::new();
            for _ in 0..count {
                let key_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
                let value_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;

                if key_length == 0 {
                    return Err(ParseError::EmptyKey);
                }

                lengths.push((key_length, value_length));
            }

            let (ttl, tag) = parse_ttl_and_tag(&mut parts, tagged)?;
            let ttl = ttl.map(parse_ttl).transpose()?;

            let namespace_start = header_end + 1;
            let mut cursor = namespace_start
                .checked_add(namespace_length)
                .ok_or(ParseError::InvalidLength)?;
            let mut spans = Vec::with_capacity(lengths.len());

            for (key_length, value_length) in lengths {
                let key_start = cursor;
                let [value_start, value_end] = field_ends(key_start, [key_length, value_length])?;
                cursor = value_end;
                spans.push((key_start, value_start, value_end));
            }

            let multi_key = MultiKeyFrame {
                keys: count,
                values: true,
            };
            let frame = take_multi_key_frame(input, cursor, multi_key, progress, frame_charged)?;
            let namespace = frame.slice(namespace_start..namespace_start + namespace_length);
            let mut keys = Vec::with_capacity(spans.len());
            let mut values = Vec::with_capacity(spans.len());

            for (key_start, value_start, value_end) in spans {
                keys.push(frame.slice(key_start..value_start));
                values.push(frame.slice(value_start..value_end));
            }

            Ok((
                Command::MultiSet {
                    namespace,
                    keys,
                    values,
                    ttl,
                },
                tag,
            ))
        }

        // Issue #129: `i <ns-len> <key-len> <delta> [tag]\n<ns><key>` —
        // always namespaced (see `Command::Incr`'s doc comment), so this
        // follows `G`/`D`'s namespaced-only shape (`g`/`d`) rather than
        // needing an uppercase/lowercase pair. `<delta>` is a mandatory
        // field ahead of the optional trailing tag, same position `S`'s
        // `<value-length>` holds — no multi-field trailing ambiguity like
        // `S`'s `[ttl] [tag]` (`parse_trailing_tag` disambiguates below on
        // the connection's negotiated mode alone, same as everywhere
        // else).
        b"i" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let delta = parts.next().ok_or(ParseError::InvalidLength)?;
            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let key_length = parse_length(key_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }

            // Malformed here means the client's own frame is broken (not
            // a data-dependent condition), so this is a fatal parse error
            // like every other structural field — never the wire's `T`
            // status, which is reserved for a well-formed request whose
            // *stored value* isn't a counter (see `Response::NotNumeric`).
            let delta = parse_decimal_i64(delta).ok_or(ParseError::InvalidLength)?;

            let namespace_start = header_end + 1;
            let [key_start, key_end] = field_ends(namespace_start, [namespace_length, key_length])?;
            let frame = take_frame(input, key_end, progress)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );

            Ok((Command::Incr { key, delta }, tag))
        }

        // Issue #141: `k <ns-len> <key-len> <val-len> <cond> [ttl] [tag]
        // \n<ns><key><value>` — always namespaced, same reasoning as `i`.
        // `<cond>` is a mandatory field ahead of `s`'s own optional
        // trailing `[ttl] [tag]` pair, which this reuses verbatim (the
        // connection's tagged-or-not mode disambiguates a 1-vs-2 trailing
        // field count, never a frame-by-frame guess).
        b"k" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let value_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let cond = parts.next().ok_or(ParseError::InvalidLength)?;
            let condition = parse_cas_condition(cond, true)?;
            let (ttl, tag) = parse_ttl_and_tag(&mut parts, tagged)?;

            let key_length = parse_length(key_length)?;
            let value_length = parse_length(value_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }

            let ttl = ttl.map(parse_ttl).transpose()?;

            let namespace_start = header_end + 1;
            let [key_start, key_end, value_end] = field_ends(
                namespace_start,
                [namespace_length, key_length, value_length],
            )?;
            let frame = take_frame(input, value_end, progress)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );
            let value = frame.slice(key_end..value_end);

            Ok((
                Command::CasSet {
                    key,
                    condition,
                    value,
                    ttl,
                },
                tag,
            ))
        }

        // Issue #141: `x <ns-len> <key-len> <cond> [tag]\n<ns><key>` —
        // `<cond>` must be a digest (`allow_absent_present: false`): an
        // absent- or present-only conditioned delete is already the
        // plain, unconditional `d`.
        b"x" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let cond = parts.next().ok_or(ParseError::InvalidLength)?;
            let expected_digest = match parse_cas_condition(cond, false)? {
                CasCondition::Digest(digest) => digest,
                CasCondition::Absent | CasCondition::Present => {
                    unreachable!("parse_cas_condition(cond, false) never returns Absent/Present")
                }
            };
            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let key_length = parse_length(key_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }

            let namespace_start = header_end + 1;
            let [key_start, key_end] = field_ends(namespace_start, [namespace_length, key_length])?;
            let frame = take_frame(input, key_end, progress)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );

            Ok((
                Command::CasDelete {
                    key,
                    expected_digest,
                },
                tag,
            ))
        }

        // Issue #823: `t <ns-len> <key-len> [ttl] [G] [tag]\n<ns><key>` —
        // see `Command::Touch`'s doc comment. Always namespaced, same
        // reasoning as `i`. The tail after the key length is read from the
        // end: the connection's negotiated mode says whether the last field
        // is the tag, and what is left is `[ttl] [G]`, which content alone
        // tells apart (`G` is not a number), never a frame-by-frame guess.
        b"t" => {
            let namespace_length = parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?;
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let mut tail: Vec<&[u8]> = parts.take(4).collect();
            let tag = if tagged {
                Some(parse_tag(tail.pop().ok_or(ParseError::InvalidLength)?)?)
            } else {
                None
            };
            let get = tail.last().is_some_and(|field| *field == b"G");
            if get {
                tail.pop();
            }
            let ttl = match tail[..] {
                [] => None,
                [ttl] => Some(parse_ttl(ttl)?),
                _ => return Err(ParseError::InvalidLength),
            };

            let key_length = parse_length(key_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }

            let namespace_start = header_end + 1;
            let [key_start, key_end] = field_ends(namespace_start, [namespace_length, key_length])?;
            let frame = take_frame(input, key_end, progress)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );

            Ok((Command::Touch { key, ttl, get }, tag))
        }

        b"c" => {
            let namespace_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let namespace_length = parse_length(namespace_length)?;

            let namespace_start = header_end + 1;
            let [namespace_end] = field_ends(namespace_start, [namespace_length])?;
            let frame = take_frame(input, namespace_end, progress)?;
            let namespace = frame.slice(namespace_start..namespace_end);

            Ok((Command::Clear { namespace }, tag))
        }

        b"F" => {
            let tag = parse_trailing_tag(&mut parts, tagged)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            input.advance(header_end + 1);

            Ok((Command::ClearAll, tag))
        }

        b"f" => {
            let namespace_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let token_length = parts.next().ok_or(ParseError::InvalidLength)?;

            let max_trailing = 2;
            let mut trailing: Vec<&[u8]> = Vec::with_capacity(max_trailing);
            for part in parts.by_ref() {
                trailing.push(part);
                if trailing.len() > max_trailing {
                    return Err(ParseError::InvalidLength);
                }
            }
            let tag = if tagged {
                Some(parse_tag(trailing.pop().ok_or(ParseError::InvalidLength)?)?)
            } else {
                None
            };
            let all = trailing.last().copied() == Some(b"A".as_slice());
            if all {
                trailing.pop();
            }
            if !trailing.is_empty() {
                return Err(ParseError::InvalidLength);
            }

            let namespace_length = parse_length(namespace_length)?;
            let token_length = parse_length(token_length)?;
            if token_length == 0 {
                return Err(ParseError::EmptyField);
            }
            if all && namespace_length != 0 {
                return Err(ParseError::InvalidLength);
            }

            let token_start = header_end + 1;
            let [namespace_start, namespace_end] =
                field_ends(token_start, [token_length, namespace_length])?;
            let frame = take_frame(input, namespace_end, progress)?;
            let token = decode_field(&frame, token_start, token_length)?;
            let namespace = frame.slice(namespace_start..namespace_end);

            Ok((
                Command::HandoffClear {
                    all,
                    namespace,
                    token,
                },
                tag,
            ))
        }

        b"S" | b"s" => {
            // Resolved before the body is consumed (`command` borrows the
            // buffer) — same dance as `G`/`D`'s `is_get`.
            let namespace_length = if command == b"s" {
                parse_length(parts.next().ok_or(ParseError::InvalidLength)?)?
            } else {
                0
            };
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let value_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let (ttl, tag) = parse_ttl_and_tag(&mut parts, tagged)?;

            let key_length = parse_length(key_length)?;
            let value_length = parse_length(value_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }

            let ttl = ttl.map(parse_ttl).transpose()?;

            let namespace_start = header_end + 1;
            let [key_start, key_end, value_end] = field_ends(
                namespace_start,
                [namespace_length, key_length, value_length],
            )?;
            let frame = take_frame(input, value_end, progress)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );
            let value = frame.slice(key_end..value_end);

            Ok((Command::Set { key, value, ttl }, tag))
        }

        // `U <ns-len> <key-len> <val-len> <token-len> [ttl] [A] [tag]\n
        // <token><ns><key><value>` (issue #124, cluster-internal): always
        // namespaced — `U` has no unnamespaced legacy form, same as `u`.
        // Issue #295: carries `<token-len>` and leads the body with
        // `token` (before `ns`/`key`/`value`), same ordering as `X`'s
        // `<token><joining_name>` — see `Command::HandoffSet::token`'s
        // doc comment.
        b"U" => {
            let namespace_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let key_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let value_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let token_length = parts.next().ok_or(ParseError::InvalidLength)?;

            // Every field after `<token-len>`, in wire order: `[<ttl>]
            // [A] [<tag>]`. Collected up front — capped, same reasoning
            // as `S`/`s`'s own trailing-field collection — then peeled
            // back to front: the tag is always last in tagged mode, and
            // `A` (issue #266's put-if-absent handoff) is a literal token
            // distinguishable from a numeric ttl by its content (same
            // "content, not position, disambiguates it" idiom as `k`'s
            // `<cond>`), so it doesn't need a fixed slot the way `tagged`
            // gives the tag one.
            let max_trailing = 3;
            let mut trailing: Vec<&[u8]> = Vec::with_capacity(max_trailing);
            for part in parts.by_ref() {
                trailing.push(part);
                if trailing.len() > max_trailing {
                    return Err(ParseError::InvalidLength);
                }
            }

            let tag = if tagged {
                Some(parse_tag(trailing.pop().ok_or(ParseError::InvalidLength)?)?)
            } else {
                None
            };

            let if_absent = trailing.last().copied() == Some(b"A".as_slice());
            if if_absent {
                trailing.pop();
            }

            if trailing.len() > 1 {
                return Err(ParseError::InvalidLength);
            }
            let ttl = trailing.pop();

            let namespace_length = parse_length(namespace_length)?;
            let key_length = parse_length(key_length)?;
            let value_length = parse_length(value_length)?;
            let token_length = parse_length(token_length)?;

            if key_length == 0 {
                return Err(ParseError::EmptyKey);
            }
            if token_length == 0 {
                return Err(ParseError::EmptyField);
            }

            let ttl = ttl.map(parse_ttl).transpose()?;

            let token_start = header_end + 1;
            let [namespace_start, key_start, key_end, value_end] = field_ends(
                token_start,
                [token_length, namespace_length, key_length, value_length],
            )?;
            let frame = take_frame(input, value_end, progress)?;
            let token = decode_field(&frame, token_start, token_length)?;
            let key = Key::new(
                frame.slice(namespace_start..key_start),
                frame.slice(key_start..key_end),
            );
            let value = frame.slice(key_end..value_end);

            Ok((
                Command::HandoffSet {
                    key,
                    value,
                    ttl,
                    if_absent,
                    token,
                    // Decided by the connection handler, not the wire —
                    // see the variant's doc comment (issue #601).
                    ahead_of_ring: false,
                },
                tag,
            ))
        }

        b"X" => {
            let joining_name_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let token_length = parts.next().ok_or(ParseError::InvalidLength)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let joining_name_length = parse_length(joining_name_length)?;
            let token_length = parse_length(token_length)?;

            if joining_name_length == 0 || token_length == 0 {
                return Err(ParseError::EmptyField);
            }

            // Body layout: `<token><joining_name>` — the token comes first
            // so the connection handler can verify it before acting on the
            // cancel (see `Command::CancelMigration::token`).
            let token_start = header_end + 1;
            let [joining_name_start, joining_name_end] =
                field_ends(token_start, [token_length, joining_name_length])?;
            let frame = take_frame(input, joining_name_end, progress)?;
            let token = decode_field(&frame, token_start, token_length)?;
            let joining_name = decode_field(&frame, joining_name_start, joining_name_length)?;

            Ok((
                Command::CancelMigration {
                    token,
                    joining_name,
                },
                None,
            ))
        }

        b"K" => {
            let joining_name_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let token_length = parts.next().ok_or(ParseError::InvalidLength)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let joining_name_length = parse_length(joining_name_length)?;
            let token_length = parse_length(token_length)?;

            if joining_name_length == 0 || token_length == 0 {
                return Err(ParseError::EmptyField);
            }

            // Body layout: `<token><joining_name>`, as `X` lays it out.
            let token_start = header_end + 1;
            let [joining_name_start, joining_name_end] =
                field_ends(token_start, [token_length, joining_name_length])?;
            let frame = take_frame(input, joining_name_end, progress)?;
            let token = decode_field(&frame, token_start, token_length)?;
            let joining_name = decode_field(&frame, joining_name_start, joining_name_length)?;

            Ok((
                Command::CloseJoinWindow {
                    token,
                    joining_name,
                },
                None,
            ))
        }

        b"I" => {
            let name_length = parts.next().ok_or(ParseError::InvalidLength)?;

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let name_length = parse_length(name_length)?;

            if name_length == 0 {
                return Err(ParseError::EmptyField);
            }
            if name_length > MAX_NODE_NAME_LENGTH {
                return Err(ParseError::InvalidLength);
            }

            let name_start = header_end + 1;
            let [name_end] = field_ends(name_start, [name_length])?;
            let frame = take_frame(input, name_end, progress)?;
            let name = decode_field(&frame, name_start, name_length)?;

            Ok((Command::NameHandoffSender { name }, None))
        }

        b"M" => {
            let joining_name_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let joining_addr_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let joining_token_length = parts.next().ok_or(ParseError::InvalidLength)?;
            let joined_count = parts.next().ok_or(ParseError::InvalidLength)?;
            let replication = parts.next().ok_or(ParseError::InvalidLength)?;
            let token_length = parts.next().ok_or(ParseError::InvalidLength)?;
            // Tenth-pass audit (2026-09-02), issue #421(c): the join
            // generation, a trailing field so an old discovery server
            // (predating this fix) that omits it still parses — this
            // node then just has no generation to echo back on `C` (see
            // `Command::Migrate::generation`). A NEW discovery always
            // sends it; only a stale, not-yet-upgraded discovery process
            // produces the six-field legacy form.
            let generation_field = parts.next();

            if parts.next().is_some() {
                return Err(ParseError::InvalidLength);
            }

            let joining_name_length = parse_length(joining_name_length)?;
            let joining_addr_length = parse_length(joining_addr_length)?;
            let joining_token_length = parse_length(joining_token_length)?;
            let joined_count = parse_length(joined_count)?;
            let replication = parse_length(replication)?;
            let token_length = parse_length(token_length)?;
            let generation = generation_field
                .map(parse_length)
                .transpose()?
                .map(|generation| generation as u64);

            // A roster never has more entries than the registry holds, so a
            // larger count is not one discovery sent. Refused here, before
            // anything is buffered for it, rather than left to be bounded
            // only by the frame size (166,000 of the smallest entries fit
            // in 1 MiB).
            if joined_count > MAX_ROSTER_ENTRIES {
                return Err(ParseError::InvalidLength);
            }

            // R=0 could never be meant (nothing would own any key) and
            // would make every ownership check vacuously reject.
            if replication == 0 {
                return Err(ParseError::InvalidLength);
            }

            let header = MigrateHeader {
                token_length,
                joining_name_length,
                joining_addr_length,
                joining_token_length,
                joined_count,
                replication,
                generation,
            };
            let roster = progress.roster.insert(RosterScan {
                header,
                cursor: 0,
                entries_done: 0,
            });
            parse_migrate(input, header_end, roster).map(|command| (command, None))
        }

        _ => Err(ParseError::InvalidCommand),
    }
}

/// `M`'s already-parsed header fields, as `parse_migrate` needs them.
#[derive(Clone, Copy, Debug)]
struct MigrateHeader {
    token_length: usize,
    joining_name_length: usize,
    joining_addr_length: usize,
    /// Issue #295: the joining node's own token's length — see
    /// `Command::Migrate::joining_token`'s doc comment.
    joining_token_length: usize,
    joined_count: usize,
    replication: usize,
    /// Tenth-pass audit (2026-09-02), issue #421(c): see
    /// `Command::Migrate::generation`'s doc comment — `None` when the `M`
    /// this header was parsed from omitted the trailing generation field
    /// (a not-yet-upgraded discovery server).
    generation: Option<u64>,
}

/// Parses `M`'s body: the joining node's own name+address, followed by
/// `joined_count` entries of the same `<name-length> <addr-length>\n
/// <name><addr>` shape `nanocached-discovery`'s `L` response uses. Unlike
/// a single length-prefixed field, the joined roster's total byte length
/// can't be known from the header alone (each entry has its own embedded
/// length prefix), so this does a read-only scan to confirm everything
/// needed is already buffered before consuming any of it — preserving
/// `parse`'s "untouched on `Incomplete`" contract even though the frame
/// is variable-length and nested.
fn parse_migrate(
    input: &mut BytesMut,
    header_end: usize,
    roster: &mut RosterScan,
) -> Result<Command, ParseError> {
    let MigrateHeader {
        token_length,
        joining_name_length,
        joining_addr_length,
        joining_token_length,
        joined_count,
        replication,
        generation,
    } = roster.header;

    if token_length == 0
        || joining_name_length == 0
        || joining_addr_length == 0
        || joining_token_length == 0
    {
        return Err(ParseError::EmptyField);
    }

    // Body layout: `<token><joining_name><joining_addr><joining_token>
    // <entries>` — the (receiving node's own) token leads so the
    // connection handler can verify it before acting; `joining_token`
    // (issue #295) sits after the fixed `joining_name`/`joining_addr`
    // pair, still ahead of the variable-length `entries` roster, so it
    // stays a plain fixed-offset field unaffected by `entries`' own
    // resumable scan below.
    let token_start = header_end + 1;
    let [
        joining_name_start,
        joining_addr_start,
        joining_token_start,
        entries_start,
    ] = field_ends(
        token_start,
        [
            token_length,
            joining_name_length,
            joining_addr_length,
            joining_token_length,
        ],
    )?;

    if input.len() < entries_start {
        return Err(ParseError::Incomplete);
    }

    // Read-only pass: advance over each fully buffered entry without
    // mutating `input`, so a still-arriving trailing entry leaves `input`
    // untouched. Only the position reached and the number of entries
    // passed are remembered (see `RosterScan`); the entries
    // themselves are read again once the whole roster is buffered.
    //
    // `joined_count` is attacker-controlled (a header number, not tied to
    // the buffered byte count, though at most `MAX_ROSTER_ENTRIES`), and
    // this parse runs before the connection authenticates, so it must not
    // size an allocation: a tiny `M 3 3 <huge>\n...` would otherwise make
    // `Vec::with_capacity` request terabytes and abort the process.
    if roster.entries_done == 0 {
        roster.cursor = entries_start;
    }

    // Whatever got confirmed stays confirmed (`Incomplete` included): the
    // next attempt resumes after the last complete entry.
    while roster.entries_done < joined_count {
        let entry = next_joined_entry(input, roster.cursor)?;
        roster.cursor = entry.end;
        roster.entries_done += 1;
    }

    // Everything needed is present: consume the whole frame in one go and
    // decode each field from the now-owned `frame`.
    let frame = input.split_to(roster.cursor);

    let token = decode_field(&frame, token_start, token_length)?;
    let joining_name = decode_field(&frame, joining_name_start, joining_name_length)?;
    let joining_addr = decode_field(&frame, joining_addr_start, joining_addr_length)?;
    let joining_token = decode_field(&frame, joining_token_start, joining_token_length)?;

    let mut joined = Vec::with_capacity(joined_count);
    let mut at = entries_start;
    for _ in 0..joined_count {
        let entry = next_joined_entry(&frame, at)?;
        let name = decode_field(&frame, entry.name_start, entry.name_length)?;
        let addr = decode_field(&frame, entry.addr_start, entry.addr_length)?;
        joined.push((name, addr));
        at = entry.end;
    }

    Ok(Command::Migrate {
        token,
        joining_name,
        joining_addr,
        joining_token,
        joined,
        replication,
        generation,
    })
}

/// Where one roster entry's fields lie in the buffer.
struct JoinedEntry {
    name_start: usize,
    name_length: usize,
    addr_start: usize,
    addr_length: usize,
    /// One past the entry's last byte: where the next entry starts.
    end: usize,
}

/// Reads the roster entry that starts at `cursor`, or reports
/// `Incomplete` while it is not all buffered.
fn next_joined_entry(input: &[u8], cursor: usize) -> Result<JoinedEntry, ParseError> {
    // The entry header is a short line (`MAX_ROSTER_LINE_LEN`), so look for
    // its `\n` only that far: searching to the end of the buffer on every
    // read made a header that never ends cost the whole buffered roster per
    // byte received, quadratic in a frame that may reach 1 MiB. A header
    // with no `\n` within the bound is malformed.
    let window_end = input.len().min(cursor + MAX_ROSTER_LINE_LEN + 1);
    let entry_header_end = match find_lf(&input[cursor..window_end]) {
        Some(offset) => cursor + offset,
        None if input.len() - cursor > MAX_ROSTER_LINE_LEN => {
            return Err(ParseError::InvalidLength);
        }
        None => return Err(ParseError::Incomplete),
    };
    let mut entry_parts = input[cursor..entry_header_end].split(|byte| *byte == b' ');
    let name_length = entry_parts.next().ok_or(ParseError::InvalidLength)?;
    let addr_length = entry_parts.next().ok_or(ParseError::InvalidLength)?;

    if entry_parts.next().is_some() {
        return Err(ParseError::InvalidLength);
    }

    let name_length = parse_length(name_length)?;
    let addr_length = parse_length(addr_length)?;

    if name_length == 0 || addr_length == 0 {
        return Err(ParseError::EmptyField);
    }

    let name_start = entry_header_end + 1;
    let [addr_start, end] = field_ends(name_start, [name_length, addr_length])?;

    if input.len() < end {
        return Err(ParseError::Incomplete);
    }

    Ok(JoinedEntry {
        name_start,
        name_length,
        addr_start,
        addr_length,
        end,
    })
}

fn decode_field(frame: &[u8], start: usize, length: usize) -> Result<String, ParseError> {
    String::from_utf8(frame[start..start + length].to_vec()).map_err(|_| ParseError::InvalidUtf8)
}

/// The end offset of each of `lengths`' consecutive body fields, the first
/// starting at `start` — each field's end is the next one's start, so
/// `let [key_start, key_end] = field_ends(header_end + 1, [namespace_length,
/// key_length])?` names every boundary a body needs. Offset overflow is
/// `InvalidLength`, like every other malformed length.
fn field_ends<const N: usize>(start: usize, lengths: [usize; N]) -> Result<[usize; N], ParseError> {
    let mut ends = [0usize; N];
    let mut cursor = start;
    for (end, length) in ends.iter_mut().zip(lengths) {
        cursor = cursor
            .checked_add(length)
            .ok_or(ParseError::InvalidLength)?;
        *end = cursor;
    }
    Ok(ends)
}

fn frame_gate(
    buffered: usize,
    progress: &MigrateProgress,
    frame_charged: bool,
) -> Result<(), ParseError> {
    let Some(frame_len) = progress.frame_end else {
        return Ok(());
    };

    if buffered < frame_len {
        return Err(ParseError::Incomplete);
    }

    match progress.multi_key {
        Some(MultiKeyFrame { keys, values }) if !frame_charged => Err(ParseError::ChargeRequired {
            keys,
            values,
            frame_len,
        }),
        _ => Ok(()),
    }
}

fn take_multi_key_frame(
    input: &mut BytesMut,
    end: usize,
    multi_key: MultiKeyFrame,
    progress: &mut MigrateProgress,
    frame_charged: bool,
) -> Result<Bytes, ParseError> {
    progress.frame_end = Some(end);
    progress.multi_key = Some(multi_key);
    frame_gate(input.len(), progress, frame_charged)?;
    take_frame(input, end, progress)
}

/// Splits the frame ending at `end` off the front of `input`, or returns
/// `Incomplete` — leaving `input` untouched — while it isn't all buffered.
fn take_frame(
    input: &mut BytesMut,
    end: usize,
    progress: &mut MigrateProgress,
) -> Result<Bytes, ParseError> {
    if input.len() < end {
        progress.frame_end = Some(end);
        return Err(ParseError::Incomplete);
    }
    Ok(input.split_to(end).freeze())
}

/// A `[ttl]` field: whole seconds, in the same decimal encoding as a length.
fn parse_ttl(field: &[u8]) -> Result<Duration, ParseError> {
    let seconds = u64::try_from(parse_length(field)?).map_err(|_| ParseError::InvalidLength)?;
    Ok(Duration::from_secs(seconds))
}

/// The optional `[ttl] [tag]` tail `S`/`s`, `o` and `k` share, consuming the
/// rest of `parts`: the connection's negotiated mode says whether one
/// trailing field is the tag alone or TTL-then-tag, never a frame-by-frame
/// guess. The ttl comes back raw (see `parse_ttl`) so a caller can finish
/// its own length checks first. Anything past the tail is `InvalidLength`.
fn parse_ttl_and_tag<'a>(
    parts: &mut impl Iterator<Item = &'a [u8]>,
    tagged: bool,
) -> Result<(Option<&'a [u8]>, Option<u32>), ParseError> {
    let (ttl, tag) = if tagged {
        let first = parts.next().ok_or(ParseError::InvalidLength)?;
        match parts.next() {
            Some(second) => (Some(first), Some(parse_tag(second)?)),
            None => (None, Some(parse_tag(first)?)),
        }
    } else {
        (parts.next(), None)
    };

    if parts.next().is_some() {
        return Err(ParseError::InvalidLength);
    }

    Ok((ttl, tag))
}

/// Echoed response tags: in tagged mode the next header field is the required
/// request tag; in untagged mode there is nothing to consume.
fn parse_trailing_tag<'a>(
    parts: &mut impl Iterator<Item = &'a [u8]>,
    tagged: bool,
) -> Result<Option<u32>, ParseError> {
    if !tagged {
        return Ok(None);
    }

    parse_tag(parts.next().ok_or(ParseError::InvalidLength)?).map(Some)
}

/// Echoed response tags: a tag is a u32 in the same decimal encoding as every
/// length field.
fn parse_tag(input: &[u8]) -> Result<u32, ParseError> {
    u32::try_from(parse_length(input)?).map_err(|_| ParseError::InvalidLength)
}

/// Issue #141: `k`'s (and `x`'s) `<cond>` field — a fixed-shape bare
/// token, not a length-prefixed body field (same "content, not a length,
/// disambiguates it" idiom as the `A` frame's `[T] [R]` capability
/// tokens): exactly `A`, exactly `P` (only when `allow_absent_present`,
/// which `x` sets false — see `Command::CasDelete`'s doc comment), or
/// exactly 32 lowercase hex digits.
fn parse_cas_condition(
    field: &[u8],
    allow_absent_present: bool,
) -> Result<CasCondition, ParseError> {
    if allow_absent_present && field == b"A" {
        return Ok(CasCondition::Absent);
    }
    if allow_absent_present && field == b"P" {
        return Ok(CasCondition::Present);
    }
    if field.len() == 32 {
        let mut digest = [0u8; 16];
        for (byte, chunk) in digest.iter_mut().zip(field.as_chunks::<2>().0) {
            *byte = (hex_nibble(chunk[0])? << 4) | hex_nibble(chunk[1])?;
        }
        return Ok(CasCondition::Digest(digest));
    }
    Err(ParseError::InvalidCommand)
}

fn hex_nibble(byte: u8) -> Result<u8, ParseError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(ParseError::InvalidCommand),
    }
}

fn find_lf(input: &[u8]) -> Option<usize> {
    #[cfg(test)]
    LF_SCAN_BYTES.with(|scanned| scanned.set(scanned.get() + input.len()));

    input.iter().position(|byte| *byte == b'\n')
}

// Total bytes ever handed to `find_lf` on the current thread — a proxy
// for "did the header scan go quadratic" that a unit test can check
// without relying on wall-clock timing (flaky under CI load; see the
// SDK's other timing-sensitive test history). Reset with
// `reset_lf_scan_counter` at the start of a test.
#[cfg(test)]
thread_local! {
    static LF_SCAN_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn reset_lf_scan_counter() {
    LF_SCAN_BYTES.with(|scanned| scanned.set(0));
}

#[cfg(test)]
fn lf_scan_bytes() -> usize {
    LF_SCAN_BYTES.with(|scanned| scanned.get())
}

#[cfg(test)]
thread_local! {
    static LENGTH_DIGITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn reset_length_digits_counter() {
    LENGTH_DIGITS.with(|digits| digits.set(0));
}

#[cfg(test)]
fn length_digits_parsed() -> usize {
    LENGTH_DIGITS.with(|digits| digits.get())
}

fn parse_length(input: &[u8]) -> Result<usize, ParseError> {
    #[cfg(test)]
    LENGTH_DIGITS.with(|digits| digits.set(digits.get() + input.len()));

    if input.is_empty() {
        return Err(ParseError::InvalidLength);
    }

    input.iter().try_fold(0usize, |length, byte| {
        if !byte.is_ascii_digit() {
            return Err(ParseError::InvalidLength);
        }

        length
            .checked_mul(10)
            .and_then(|length| length.checked_add((byte - b'0') as usize))
            .ok_or(ParseError::InvalidLength)
    })
}

#[cfg(test)]
pub(crate) mod properties;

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

    fn buf(bytes: &[u8]) -> BytesMut {
        BytesMut::from(bytes)
    }

    #[test]
    fn parses_auth_command() {
        let mut input = buf(b"A 6\nsecret");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Auth {
                secret: Bytes::from_static(b"secret"),
                tagging: false,
                retry_capable: false,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_auth_command_with_retry_capability() {
        // Issue #125: `[T] [R]` in that order; `R` alone is valid too.
        let mut input = buf(b"A 6 T R\nsecret");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Auth {
                secret: Bytes::from_static(b"secret"),
                tagging: true,
                retry_capable: true,
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"A 6 R\nsecret");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Auth {
                secret: Bytes::from_static(b"secret"),
                tagging: false,
                retry_capable: true,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn rejects_auth_capability_tokens_out_of_order_or_unknown() {
        // `R` before `T` parses `R`, then trips the trailing-field
        // check — a rejection either way, just via the length error.
        let mut input = buf(b"A 6 R T\nsecret");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));

        let mut input = buf(b"A 6 T X\nsecret");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));
    }

    #[test]
    fn parses_auth_command_with_tagging_flag() {
        let mut input = buf(b"A 6 T\nsecret");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Auth {
                secret: Bytes::from_static(b"secret"),
                tagging: true,
                retry_capable: false,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn rejects_an_auth_flag_other_than_t() {
        let mut input = buf(b"A 6 X\nsecret");

        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));
    }

    #[test]
    fn rejects_empty_secret_for_auth() {
        let mut input = buf(b"A 0\n");

        assert_eq!(parse(&mut input), Err(ParseError::EmptySecret));
    }

    #[test]
    fn returns_incomplete_when_auth_secret_is_incomplete() {
        let mut input = buf(b"A 6\nsec");

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], b"A 6\nsec");
    }

    #[test]
    fn parses_get_command() {
        let mut input = buf(b"G 4\nname");

        assert_eq!(parse(&mut input), Ok(Command::Get { key: key(b"name") }));
        assert!(input.is_empty());
    }

    #[test]
    fn parses_set_command_without_ttl() {
        let mut input = buf(b"S 4 5\nnameAlice");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Set {
                key: key(b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: None,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_set_command_with_ttl() {
        let mut input = buf(b"S 4 5 10\nnameAlice");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Set {
                key: key(b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: Some(Duration::from_secs(10)),
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_delete_command() {
        let mut input = buf(b"D 4\nname");

        assert_eq!(parse(&mut input), Ok(Command::Delete { key: key(b"name") }));
        assert!(input.is_empty());
    }

    #[test]
    fn returns_incomplete_when_header_is_incomplete() {
        let mut input = buf(b"G 4");

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], b"G 4");
    }

    #[test]
    fn returns_incomplete_when_key_is_incomplete() {
        let mut input = buf(b"G 4\nna");

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], b"G 4\nna");
    }

    #[test]
    fn returns_incomplete_when_set_value_is_incomplete() {
        let mut input = buf(b"S 4 5\nnameAli");

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], b"S 4 5\nnameAli");
    }

    #[test]
    fn rejects_non_numeric_key_length() {
        let mut input = buf(b"G abc\nname");

        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn rejects_empty_key_for_get() {
        let mut input = buf(b"G 0\n");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn rejects_empty_key_for_delete() {
        let mut input = buf(b"D 0\n");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn rejects_empty_key_for_set() {
        let mut input = buf(b"S 0 5\nAlice");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn rejects_empty_key_without_waiting_for_body() {
        let mut input = buf(b"S 0 1000000\n");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn parses_set_command_with_empty_value() {
        let mut input = buf(b"S 4 0\nname");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Set {
                key: key(b"name"),
                value: Bytes::new(),
                ttl: None,
            })
        );
    }

    #[test]
    fn rejects_unknown_command() {
        let mut input = buf(b"UNKNOWN 4\nname");

        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));
    }

    #[test]
    fn rejects_unknown_command_without_waiting_for_body() {
        let mut input = buf(b"UNKNOWN 100\n");

        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));
    }

    #[test]
    fn leaves_the_next_request_untouched() {
        let mut input = buf(b"G 4\nnameG 3\nage");

        parse(&mut input).unwrap();

        assert_eq!(&input[..], b"G 3\nage");
    }

    #[test]
    fn parses_binary_key() {
        let mut input = buf(b"G 3\n\xff\x00a");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Get {
                key: Key::from(Bytes::from(vec![0xff, 0x00, b'a'])),
            })
        );
    }

    #[test]
    fn get_returns_value_for_existing_key() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        let command = Command::Get { key: key(b"name") };

        assert_eq!(
            command.execute(&mut cache),
            Response::Value(Bytes::from_static(b"Alice")),
        );
    }

    #[test]
    fn get_returns_not_found_for_missing_key() {
        let mut cache = Cache::new(usize::MAX);

        let command = Command::Get { key: key(b"name") };

        assert_eq!(command.execute(&mut cache), Response::NotFound);
    }

    #[test]
    #[should_panic(
        expected = "Auth, Migrate, and CancelMigration are handled by the connection handler"
    )]
    fn execute_panics_on_auth() {
        let mut cache = Cache::new(usize::MAX);

        let command = Command::Auth {
            secret: Bytes::from_static(b"secret"),
            tagging: false,
            retry_capable: false,
        };

        let _ = command.execute(&mut cache);
    }

    #[test]
    fn set_stores_value() {
        let mut cache = Cache::new(usize::MAX);

        let command = Command::Set {
            key: key(b"name"),
            value: Bytes::from_static(b"Alice"),
            ttl: None,
        };

        assert_eq!(command.execute(&mut cache), Response::Stored);
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    #[test]
    fn set_with_zero_ttl_expires_immediately() {
        let mut cache = Cache::new(usize::MAX);

        let command = Command::Set {
            key: key(b"name"),
            value: Bytes::from_static(b"Alice"),
            ttl: Some(Duration::ZERO),
        };

        assert_eq!(command.execute(&mut cache), Response::Stored);

        assert_eq!(cache.get(&key(b"name")), None);
    }

    #[test]
    fn delete_returns_deleted_for_existing_key() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        let command = Command::Delete { key: key(b"name") };

        assert_eq!(command.execute(&mut cache), Response::Deleted);
    }

    #[test]
    fn delete_returns_not_found_for_missing_key() {
        let mut cache = Cache::new(usize::MAX);

        let command = Command::Delete { key: key(b"name") };

        assert_eq!(command.execute(&mut cache), Response::NotFound);
    }

    #[test]
    fn list_entries_returns_every_stored_key() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        assert_eq!(
            Command::ListEntries.execute(&mut cache),
            Response::Keys(vec![key(b"name")])
        );
    }

    #[test]
    fn peek_entry_returns_the_matching_entry() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        let command = Command::PeekEntry { key: key(b"name") };

        assert_eq!(
            command.execute(&mut cache),
            Response::Entries(vec![(key(b"name"), Bytes::from_static(b"Alice"), None)])
        );
    }

    #[test]
    fn peek_entry_returns_no_entries_for_a_missing_key() {
        let mut cache = Cache::new(usize::MAX);

        let command = Command::PeekEntry {
            key: key(b"missing"),
        };

        assert_eq!(command.execute(&mut cache), Response::Entries(Vec::new()));
    }

    #[test]
    fn mark_migrated_returns_marked() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));

        let command = Command::MarkMigrated {
            key: key(b"name"),
            join: JoinMarks::default(),
        };

        assert_eq!(command.execute(&mut cache), Response::Marked);
    }

    #[test]
    fn sweep_returns_how_many_entries_it_removed() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));

        assert_eq!(
            Command::Sweep {
                marked: true,
                owned: None
            }
            .execute(&mut cache),
            Response::Swept {
                removed: 1,
                backlog: false
            }
        );
    }

    #[test]
    fn a_marked_sweep_with_ownership_keeps_the_keys_this_node_owns() {
        let mut cache = Cache::new(usize::MAX);
        let ring = Arc::new(HashRing::new(vec!["me".to_string(), "other".to_string()]));
        let mine = (0..1000)
            .map(|i| key(format!("k{i}").as_bytes()))
            .find(|k| ring.is_owner(k, "me", 1))
            .unwrap();
        let theirs = (0..1000)
            .map(|i| key(format!("k{i}").as_bytes()))
            .find(|k| !ring.is_owner(k, "me", 1))
            .unwrap();
        for k in [&mine, &theirs] {
            cache.set(k.clone(), Bytes::from_static(b"v"));
            cache.mark_migrated(k);
        }
        assert_eq!(
            Command::Sweep {
                marked: true,
                owned: Some(SweepOwnership {
                    now: OwnerCheck {
                        ring,
                        name: "me".to_string(),
                        replication: 1,
                    },
                    since: Vec::new(),
                }),
            }
            .execute(&mut cache),
            Response::Swept {
                removed: 1,
                backlog: false
            }
        );
        assert_eq!(cache.get(&mine), Some(Bytes::from_static(b"v")));
        assert_eq!(cache.get(&theirs), None);
    }

    #[test]
    fn reclaim_unowned_keeps_a_key_any_listed_ring_gives_this_node() {
        // Issue #582. Over {a, b} with R=1 each key has one owner. The
        // key's owner under either ring keeps it; a node that owns it
        // under neither loses it.
        let ring = Arc::new(HashRing::new(vec!["a".to_string(), "b".to_string()]));
        let name = key(b"name");
        let owner = if ring.is_owner_hashed(KeyHash::of(&name), "a", 1) {
            "a"
        } else {
            "b"
        };
        let other = if owner == "a" { "b" } else { "a" };
        let check = |node: &str| OwnerCheck {
            ring: Arc::clone(&ring),
            name: node.to_string(),
            replication: 1,
        };
        let reclaim = |node: &str| Command::ReclaimUnowned {
            keys: vec![name.clone()],
            checks: vec![check(node)],
            handoff_quiet_for: Duration::from_secs(60),
        };

        let mut cache = Cache::new(usize::MAX);
        cache.set(name.clone(), Bytes::from_static(b"Alice"));
        assert_eq!(
            reclaim(owner).execute(&mut cache),
            Response::Reclaimed {
                removed: 0,
                paused: false,
                handoff_writes: 0,
            }
        );
        assert_eq!(cache.get(&name), Some(Bytes::from_static(b"Alice")));
        assert_eq!(
            reclaim(other).execute(&mut cache),
            Response::Reclaimed {
                removed: 1,
                paused: false,
                handoff_writes: 0,
            }
        );
        assert_eq!(cache.get(&name), None);

        // Issue #594: a zero-key call is the pass's probe — it touches
        // nothing and reports the handoff-write count.
        cache.set(name.clone(), Bytes::from_static(b"Bob"));
        cache.handoff_set(key(b"handed"), Bytes::from_static(b"h"), None, true);
        assert_eq!(
            Command::ReclaimUnowned {
                keys: Vec::new(),
                checks: Vec::new(),
                handoff_quiet_for: Duration::ZERO,
            }
            .execute(&mut cache),
            Response::Reclaimed {
                removed: 0,
                paused: false,
                handoff_writes: 1,
            }
        );
        assert_eq!(cache.get(&name), Some(Bytes::from_static(b"Bob")));
    }

    #[test]
    fn a_handoff_delete_then_a_put_if_absent_handoff_leaves_the_key_deleted() {
        // The joiner's side of a relayed delete racing a transfer's
        // put-if-absent send of the same key (see `Cache::handoff_delete`).
        let mut cache = Cache::new(usize::MAX);
        let k = key(b"raced");
        assert_eq!(
            Command::HandoffDelete {
                key: k.clone(),
                token: "tok".to_string(),
            }
            .execute(&mut cache),
            Response::NotFound
        );
        assert_eq!(
            Command::HandoffSet {
                key: k.clone(),
                value: Bytes::from_static(b"old"),
                ttl: None,
                if_absent: true,
                token: "tok".to_string(),
                ahead_of_ring: true,
            }
            .execute(&mut cache),
            Response::StoredUnchanged,
            "refused like a present key: a success for the sender, nothing stored"
        );
        assert_eq!(cache.get(&k), None);
        assert_eq!(
            Command::HandoffSet {
                key: k.clone(),
                value: Bytes::from_static(b"new"),
                ttl: None,
                if_absent: false,
                token: "tok".to_string(),
                ahead_of_ring: true,
            }
            .execute(&mut cache),
            Response::Stored,
            "an unconditional handoff is newer than the delete"
        );
        assert_eq!(cache.get(&k), Some(Bytes::from_static(b"new")));
    }

    #[test]
    fn a_handoff_clear_parses_with_its_token_and_scope_and_clears_like_a_client_clear() {
        let mut input = BytesMut::from(&b"f 5 3\ntokusers"[..]);
        assert_eq!(
            parse(&mut input),
            Ok(Command::HandoffClear {
                all: false,
                namespace: Bytes::from_static(b"users"),
                token: "tok".to_string(),
            })
        );
        let mut input = BytesMut::from(&b"f 0 3 A 7\ntok"[..]);
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::HandoffClear {
                    all: true,
                    namespace: Bytes::new(),
                    token: "tok".to_string(),
                },
                Some(7)
            ))
        );
        // `A` with a namespace, an empty token, and a stray field are
        // malformed.
        for frame in [
            &b"f 5 3 A\ntokusers"[..],
            &b"f 5 0\nusers"[..],
            &b"f 5 3 x y\ntokusers"[..],
        ] {
            let mut input = BytesMut::from(frame);
            assert!(parse(&mut input).is_err(), "{frame:?}");
        }

        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"k"), Bytes::from_static(b"v"));
        cache.set(
            Key::new(Bytes::from_static(b"users"), Bytes::from_static(b"u")),
            Bytes::from_static(b"v"),
        );
        assert_eq!(
            Command::HandoffClear {
                all: false,
                namespace: Bytes::from_static(b"users"),
                token: "tok".to_string(),
            }
            .execute(&mut cache),
            Response::Cleared(1)
        );
        assert_eq!(cache.get(&key(b"k")), Some(Bytes::from_static(b"v")));
        assert_eq!(
            Command::HandoffClear {
                all: true,
                namespace: Bytes::new(),
                token: "tok".to_string(),
            }
            .execute(&mut cache),
            Response::Cleared(1)
        );
        assert_eq!(cache.get(&key(b"k")), None);
    }

    #[test]
    fn a_marked_sweep_chunk_under_a_large_namespace_hashes_it_once() {
        // The ownership-keeping sweep judged every marked key with
        // `is_owner`, which hashes the whole namespace per key: 2,000
        // marked keys under a 600 KB namespace took 1.5 s on the cache
        // thread per chunk (release build). The `KeyHasher` pays for the
        // namespace once per chunk, as the reclaim pass does.
        let ring = Arc::new(HashRing::new(vec!["a".to_string(), "b".to_string()]));
        let namespace = Bytes::from(vec![b'n'; 600_000]);
        let mut cache = Cache::new(usize::MAX);
        for i in 0..2_000u32 {
            let k = Key::new(namespace.clone(), Bytes::from(i.to_le_bytes().to_vec()));
            cache.set(k.clone(), Bytes::from_static(b"v"));
            cache.mark_migrated(&k);
        }
        let started = std::time::Instant::now();
        let response = Command::Sweep {
            marked: true,
            owned: Some(SweepOwnership {
                now: OwnerCheck {
                    ring,
                    name: "a".to_string(),
                    replication: 1,
                },
                since: Vec::new(),
            }),
        }
        .execute(&mut cache);
        let elapsed = started.elapsed();
        let Response::Swept { removed: swept, .. } = response else {
            panic!("unexpected response {response:?}");
        };
        // The keys "b" owns are swept, the keys "a" owns are kept.
        assert!(swept > 0 && swept < 2_000, "{swept}");
        assert!(
            elapsed < Duration::from_secs(2),
            "sweeping 2,000 marked keys under a 600 KB namespace took {elapsed:?}"
        );
    }

    #[test]
    fn a_reclaim_chunk_under_a_large_namespace_hashes_it_once() {
        // A chunk of 2,000 keys under a 600 KB namespace, judged against
        // two rings. Hashing the namespace again for every key and every
        // check was 2.4 GB of hashing per chunk on the cache thread, a
        // stall of hundreds of milliseconds for every connection; the
        // `KeyHasher` pays for the namespace once per chunk.
        let ring_a = Arc::new(HashRing::new(vec!["a".to_string(), "b".to_string()]));
        let ring_b = Arc::new(HashRing::new(vec!["a".to_string(), "c".to_string()]));
        let checks = vec![
            OwnerCheck {
                ring: ring_a,
                name: "a".to_string(),
                replication: 1,
            },
            OwnerCheck {
                ring: ring_b,
                name: "a".to_string(),
                replication: 1,
            },
        ];
        let namespace = Bytes::from(vec![b'n'; 600_000]);
        let mut cache = Cache::new(usize::MAX);
        for i in 0..2_000u32 {
            cache.set(
                Key::new(namespace.clone(), Bytes::from(i.to_le_bytes().to_vec())),
                Bytes::from_static(b"v"),
            );
        }
        // The pass judges the cache's own key snapshot, whose keys share
        // the namespace allocation the cache holds.
        let keys = cache.keys();
        assert_eq!(keys.len(), 2_000);

        let started = std::time::Instant::now();
        let response = Command::ReclaimUnowned {
            keys: keys.clone(),
            checks,
            handoff_quiet_for: Duration::from_secs(60),
        }
        .execute(&mut cache);
        let elapsed = started.elapsed();

        // Only keys that neither ring gives "a" are removed.
        let Response::Reclaimed { removed, .. } = response else {
            panic!("unexpected response {response:?}");
        };
        assert!(removed > 0 && removed < keys.len(), "{removed}");
        assert!(
            elapsed < Duration::from_secs(2),
            "reclaiming 2,000 keys under a 600 KB namespace took {elapsed:?}"
        );
    }

    #[test]
    fn sweep_without_marked_leaves_marked_entries_in_place() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"name"), Bytes::from_static(b"Alice"));
        cache.mark_migrated(&key(b"name"));

        assert_eq!(
            Command::Sweep {
                marked: false,
                owned: None
            }
            .execute(&mut cache),
            Response::Swept {
                removed: 0,
                backlog: false
            }
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"Alice")));
    }

    // Issue #970: the keep rule for a dead copy, per membership shape.
    // `since` is newest first, as `run_sweep` builds it.
    fn ownership(now: &[&str], since: &[&[&str]], me: &str, replication: usize) -> SweepOwnership {
        let check = |names: &[&str]| OwnerCheck {
            ring: Arc::new(HashRing::new(
                names.iter().map(|name| name.to_string()).collect(),
            )),
            name: me.to_string(),
            replication,
        };
        SweepOwnership {
            now: check(now),
            since: since.iter().map(|names| check(names)).collect(),
        }
    }

    /// A key whose owners are exactly `owners` under `ring` at `replication`
    /// (the first found among many candidates).
    fn key_owned_by(ring: &HashRing, replication: usize, owners: &[&str]) -> Key {
        (0..100_000)
            .map(|i| key(format!("k{i}").as_bytes()))
            .find(|k| {
                let mut got = ring.owners(k, replication);
                got.sort_unstable();
                let mut want = owners.to_vec();
                want.sort_unstable();
                got == want
            })
            .expect("some key has these owners")
    }

    #[test]
    fn a_dead_copy_is_kept_when_no_earlier_ring_took_the_key() {
        let own = ownership(&["x", "a"], &[], "x", 2);
        let k = key_owned_by(&own.now.ring, 2, &["x", "a"]);
        assert!(own.keeps_hashed(KeyHash::of(&k)));
        let not_mine = ownership(&["x", "a", "b"], &[], "x", 1);
        let k = key_owned_by(&not_mine.now.ring, 1, &["a"]);
        assert!(!not_mine.keeps_hashed(KeyHash::of(&k)));
        // Earlier rings under which this node owned the key too say
        // nothing about who took it: kept, as before.
        let always_mine = ownership(&["x", "a"], &[&["x", "a"], &["x", "a", "b"]], "x", 1);
        let k = key_owned_by(&always_mine.since[1].ring, 1, &["x"]);
        assert!(always_mine.keeps_hashed(KeyHash::of(&k)));
    }

    #[test]
    fn a_dead_copy_is_kept_at_replication_one_when_the_joiner_is_gone() {
        // {x} -> join d: {d} -> d evicted: {x}. Nobody else ever held the
        // key: the copy x kept is the only one.
        let own = ownership(&["x"], &[&["d", "x"], &["x"]], "x", 1);
        let k = key_owned_by(&own.since[0].ring, 1, &["d"]);
        assert!(own.keeps_hashed(KeyHash::of(&k)));
    }

    #[test]
    fn a_dead_copy_goes_when_another_current_owner_saw_the_writes() {
        // {a, x} -> join d: {d, a} -> d evicted: {a, x}. a owned the key
        // throughout and re-replicates it to x; x's dead copy may predate a
        // delete.
        let flip_back = ownership(&["a", "x"], &[&["d", "a", "x"], &["a", "x"]], "x", 2);
        let k = key_owned_by(&flip_back.since[0].ring, 2, &["d", "a"]);
        assert!(!flip_back.keeps_hashed(KeyHash::of(&k)));

        // {a, x} -> join d: {d, a} -> a leaves: {d, x}. d took the key at the
        // join and saw every write since (issue #970's shape) — whether or
        // not this node saw the post-join ring published (`run_sweep` puts
        // the handoff's own post-join ring in `since`).
        let leave = ownership(&["d", "x"], &[&["d", "a", "x"], &["a", "x"]], "x", 2);
        assert!(!leave.keeps_hashed(KeyHash::of(&k)));
    }

    #[test]
    fn a_dead_copy_is_kept_when_every_other_holder_is_gone() {
        // {a, x} -> join d: {d, a} -> d and a both evicted: {x, y}. y never
        // held the key and gained it only now; x's dead copy is the best
        // copy left.
        let own = ownership(
            &["x", "y"],
            &[&["d", "a", "x", "y"], &["a", "x", "y"]],
            "x",
            2,
        );
        let k = (0..100_000)
            .map(|i| key(format!("k{i}").as_bytes()))
            .find(|k| {
                let h = KeyHash::of(k);
                let mut taken = own.since[0].ring.owners_hashed(h, 2);
                taken.sort_unstable();
                taken == ["a", "d"] && own.now.owns_hashed(h)
            })
            .expect("some key moved from {a, x} to {d, a} and back to x");
        assert!(own.keeps_hashed(KeyHash::of(&k)));
    }

    #[test]
    fn parses_a_migrate_command_with_no_joined_nodes() {
        let mut input = buf(b"M 6 14 5 0 2 5\ntok-bnode-b127.0.0.1:8357tok-j");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Migrate {
                token: "tok-b".to_string(),
                joining_name: "node-b".to_string(),
                joining_addr: "127.0.0.1:8357".to_string(),
                joining_token: "tok-j".to_string(),
                joined: Vec::new(),
                replication: 2,
                generation: None,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_a_migrate_command_with_a_trailing_generation_field() {
        // Tenth-pass audit (2026-09-02), issue #421(c): a discovery
        // server new enough to track join generations appends one more
        // plain (not length-prefixed) field to the `M` header.
        let mut input = buf(b"M 6 14 5 0 2 5 7\ntok-bnode-b127.0.0.1:8357tok-j");

        assert_eq!(
            parse(&mut input),
            Ok(Command::Migrate {
                token: "tok-b".to_string(),
                joining_name: "node-b".to_string(),
                joining_addr: "127.0.0.1:8357".to_string(),
                joining_token: "tok-j".to_string(),
                joined: Vec::new(),
                replication: 2,
                generation: Some(7),
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_a_migrate_command_with_joined_nodes_and_consumes_only_that_frame() {
        let mut input = buf(
            b"M 6 14 5 2 2 5\ntok-bnode-b127.0.0.1:8357tok-j6 14\nnode-a127.0.0.1:83566 14\nnode-c127.0.0.1:8358G 1\nx",
        );

        assert_eq!(
            parse(&mut input),
            Ok(Command::Migrate {
                token: "tok-b".to_string(),
                joining_name: "node-b".to_string(),
                joining_addr: "127.0.0.1:8357".to_string(),
                joining_token: "tok-j".to_string(),
                joined: vec![
                    ("node-a".to_string(), "127.0.0.1:8356".to_string()),
                    ("node-c".to_string(), "127.0.0.1:8358".to_string()),
                ],
                replication: 2,
                generation: None,
            })
        );
        assert_eq!(&input[..], b"G 1\nx");
    }

    #[test]
    fn parse_leaves_a_migrate_command_untouched_when_a_joined_entry_is_incomplete() {
        let original =
            b"M 6 14 5 1 2 5\ntok-bnode-b127.0.0.1:8357tok-j6 14\nnode-a127.0.0".to_vec();
        let mut input = BytesMut::from(&original[..]);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn migrate_frames_trickled_in_back_to_back_match_their_one_shot_parses() {
        let frames = [
            &b"M 6 14 5 3 2 5\ntok-bnode-b127.0.0.1:8357tok-j6 14\nnode-a127.0.0.1:83566 14\n\
               node-c127.0.0.1:83586 14\nnode-d127.0.0.1:8359"[..],
            &b"M 6 14 5 1 2 5\ntok-bnode-e127.0.0.1:8360tok-j6 14\nnode-a127.0.0.1:8356"[..],
            &b"M 6 14 5 0 2 5 7\ntok-bnode-f127.0.0.1:8361tok-j"[..],
        ];
        let mut input = BytesMut::new();
        let mut progress = MigrateProgress::default();

        for frame in frames {
            let expected = parse(&mut BytesMut::from(frame)).unwrap();

            for (index, byte) in frame.iter().enumerate() {
                input.extend_from_slice(&[*byte]);
                let parsed = parse_resumable(&mut input, false, &mut progress, true);
                if index + 1 < frame.len() {
                    assert_eq!(parsed, Err(ParseError::Incomplete), "at byte {index}");
                } else {
                    assert_eq!(parsed.map(|(command, _)| command).as_ref(), Ok(&expected));
                }
            }
            assert!(input.is_empty());
        }
    }

    #[test]
    fn parse_resumable_trickled_multi_field_header_matches_one_shot_parse() {
        // A multi-field header (key-len, value-len, ttl, tag) trickled in
        // one byte at a time, then a body trickled the same way —
        // regression coverage for caching the top-level header's `\n`
        // scan (`MigrateProgress::line_end`/`line_scanned_to`): before
        // that, every call re-scanned the whole buffered prefix for `\n`.
        let frame = b"S 4 5 10 9\nnameAlice";
        let mut expected_input = BytesMut::from(&frame[..]);
        let expected = parse_tagged(&mut expected_input).unwrap();

        let mut input = BytesMut::new();
        let mut progress = MigrateProgress::default();
        let mut parsed = None;

        for (index, byte) in frame.iter().enumerate() {
            input.extend_from_slice(&[*byte]);
            match parse_resumable(&mut input, true, &mut progress, true) {
                Err(ParseError::Incomplete) => {}
                Ok(result) => {
                    parsed = Some(result);
                    break;
                }
                other => panic!("unexpected {other:?} at byte {index}"),
            }
        }

        assert_eq!(parsed, Some(expected));
        assert!(input.is_empty());
    }

    #[test]
    fn parse_resumable_trickled_multi_frames_match_one_shot_parse() {
        for frame in [
            &b"m 2 3 1 1 1\nnsabc"[..],
            &b"o 2 2 1 2 1 3 60\nnsaXvvbYvvv"[..],
        ] {
            let mut expected_input = BytesMut::from(frame);
            let expected = parse(&mut expected_input).unwrap();

            let mut input = BytesMut::new();
            let mut progress = MigrateProgress::default();
            let mut parsed = None;
            for byte in frame {
                input.extend_from_slice(&[*byte]);
                match parse_resumable(&mut input, false, &mut progress, true) {
                    Err(ParseError::Incomplete) => {}
                    Ok((command, _)) => {
                        parsed = Some(command);
                        break;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }

            assert_eq!(parsed, Some(expected));
            assert!(input.is_empty());
            // Reset for the next frame on the connection.
            assert_eq!(progress.frame_end, None);
        }
    }

    // The two-phase gate of the multi-key frames: a fully buffered one is
    // not parsed until the caller says it has charged the frame, so the key
    // vectors do not exist while the caller waits for the budget. The
    // frame stays untouched in `input`, the answer names what to charge,
    // and parsing again with the charge in place gives exactly what the
    // ungated parse gives.
    #[test]
    fn parse_resumable_asks_for_the_charge_of_a_buffered_multi_key_frame_first() {
        for (frame, keys, values) in [
            (&b"m 2 3 1 1 1\nnsabc"[..], 3, false),
            (&b"y 2 3 1 1 1 G\nnsabc"[..], 3, false),
            (&b"o 2 2 1 2 1 3 60\nnsaXvvbYvvv"[..], 2, true),
        ] {
            let mut expected_input = BytesMut::from(frame);
            let expected = parse(&mut expected_input).unwrap();
            let frame_len = frame.len() - expected_input.len();

            let mut input = BytesMut::from(frame);
            let mut progress = MigrateProgress::default();
            assert_eq!(
                parse_resumable(&mut input, false, &mut progress, false),
                Err(ParseError::ChargeRequired {
                    keys,
                    values,
                    frame_len,
                })
            );
            assert_eq!(&input[..], frame, "the frame must stay in the buffer");
            // Asking again answers the same, and does not look at the
            // header again.
            input[2] = b'x';
            assert!(matches!(
                parse_resumable(&mut input, false, &mut progress, false),
                Err(ParseError::ChargeRequired { .. })
            ));
            input[2] = frame[2];

            assert_eq!(
                parse_resumable(&mut input, false, &mut progress, true).map(|(c, _)| c),
                Ok(expected)
            );
            assert_eq!(input.len(), frame.len() - frame_len);
            assert_eq!(progress.frame_end, None);
        }
    }

    #[test]
    fn parse_resumable_asks_for_the_charge_only_once_the_whole_multi_key_frame_is_buffered() {
        let frame = &b"m 2 3 1 1 1\nnsabc"[..];
        let mut input = BytesMut::new();
        let mut progress = MigrateProgress::default();

        for (index, byte) in frame.iter().enumerate() {
            input.extend_from_slice(&[*byte]);
            let parsed = parse_resumable(&mut input, false, &mut progress, false);
            if index + 1 < frame.len() {
                assert_eq!(parsed, Err(ParseError::Incomplete), "at byte {index}");
            } else {
                assert!(matches!(parsed, Err(ParseError::ChargeRequired { .. })));
            }
        }
    }

    // A lying key count never reaches the gate: the header has to carry
    // that many lengths, so the charge it asks for is for keys that exist.
    #[test]
    fn parse_resumable_does_not_ask_for_a_charge_for_a_header_that_lies_about_its_key_count() {
        let mut input = BytesMut::from(&b"m 0 4000000000 1 1\nab"[..]);
        let mut progress = MigrateProgress::default();
        assert_eq!(
            parse_resumable(&mut input, false, &mut progress, false),
            Err(ParseError::InvalidLength)
        );
    }

    #[test]
    fn a_body_arriving_in_small_reads_does_not_have_its_header_parsed_again() {
        const DIGEST: &str = "0123456789abcdef0123456789abcdef";
        let padding = "0".repeat(10_000);
        let reads = 1_000;
        let one_field = |command: &str| format!("{command} {padding}{reads}\n");
        let two_fields = |command: &str| format!("{command} {padding}{reads} 1\n");

        for (header, body) in [
            (one_field("A"), "b".repeat(reads)),
            (one_field("G"), "b".repeat(reads)),
            (one_field("D"), "b".repeat(reads)),
            (one_field("c"), "b".repeat(reads)),
            (two_fields("g"), "b".repeat(reads + 1)),
            (two_fields("d"), "b".repeat(reads + 1)),
            (two_fields("t"), "b".repeat(reads + 1)),
            (two_fields("S"), "b".repeat(reads + 1)),
            (two_fields("f"), "b".repeat(reads + 1)),
            (two_fields("X"), "b".repeat(reads + 1)),
            (two_fields("K"), "b".repeat(reads + 1)),
            (format!("s {padding}{reads} 1 1\n"), "b".repeat(reads + 2)),
            (format!("i {padding}{reads} 1 1\n"), "b".repeat(reads + 1)),
            (format!("u {padding}{reads} 1 1\n"), "b".repeat(reads + 2)),
            (
                format!("x {padding}{reads} 1 {DIGEST}\n"),
                "b".repeat(reads + 1),
            ),
            (format!("k {padding}{reads} 1 1 A\n"), "b".repeat(reads + 2)),
            (format!("U {padding}{reads} 1 1 1\n"), "b".repeat(reads + 3)),
            (format!("m {padding}{reads} 1 1\n"), "b".repeat(reads + 1)),
            (format!("y {padding}{reads} 1 1\n"), "b".repeat(reads + 1)),
            (format!("o {padding}{reads} 1 1 1\n"), "b".repeat(reads + 2)),
            (
                format!("M {padding}{reads} 1 1 0 1 1\n"),
                "b".repeat(reads + 3),
            ),
            (
                format!("M {padding}1 1 1 200 1 1\n"),
                format!("bbbb{}", "1 1\nbb".repeat(200)),
            ),
        ] {
            let command = &header[..1];
            let mut input = BytesMut::from(header.as_bytes());
            let mut progress = MigrateProgress::default();
            reset_length_digits_counter();

            for (index, byte) in body.bytes().enumerate() {
                assert_eq!(
                    parse_resumable(&mut input, false, &mut progress, true),
                    Err(ParseError::Incomplete),
                    "{command} at body byte {index}"
                );
                input.extend_from_slice(&[byte]);
            }
            assert!(
                parse_resumable(&mut input, false, &mut progress, true).is_ok(),
                "{command}"
            );
            assert!(input.is_empty(), "{command}");
            assert!(
                length_digits_parsed() <= 3 * header.len(),
                "{command}: {} digits parsed for a header of {} bytes",
                length_digits_parsed(),
                header.len()
            );
        }
    }

    #[test]
    fn parse_resumable_header_scan_never_rescans_already_buffered_bytes() {
        // Same trickle as above, but asserting the *cost* rather than
        // just the outcome: `find_lf`'s total bytes-examined count (a
        // `#[cfg(test)]`-only instrument, since wall-clock timing
        // assertions are flaky under CI load) must grow by exactly one
        // per newly buffered header byte and then stop growing once the
        // header is found — never by the whole buffered prefix on every
        // call, which is what made this quadratic in the header length.
        reset_lf_scan_counter();

        let frame = b"S 4 5 10 9\nnameAlice";
        let header_len = 11; // `"S 4 5 10 9\n"`, `\n` included

        let mut input = BytesMut::new();
        let mut progress = MigrateProgress::default();
        let mut parsed = None;

        for (index, byte) in frame.iter().enumerate() {
            input.extend_from_slice(&[*byte]);
            match parse_resumable(&mut input, true, &mut progress, true) {
                Err(ParseError::Incomplete) => {
                    assert_eq!(
                        lf_scan_bytes(),
                        (index + 1).min(header_len),
                        "at byte {index}: find_lf should examine only newly \
                         buffered bytes, and none at all once the header's \
                         `\\n` is already cached"
                    );
                }
                Ok(result) => {
                    parsed = Some(result);
                    break;
                }
                other => panic!("unexpected {other:?} at byte {index}"),
            }
        }

        assert!(parsed.is_some());
        assert_eq!(
            lf_scan_bytes(),
            header_len,
            "the body's bytes should never reach find_lf"
        );
    }

    /// An `M` frame whose joining-node fields are present and whose roster
    /// entries have not started yet: `entries` follow it.
    const MIGRATE_PREFIX: &[u8] = b"M 1 1 1 65536 3 1\ntnaj";

    #[test]
    fn migrate_roster_entry_header_without_a_newline_is_refused_at_the_line_bound() {
        // A header that never ends used to be searched for its `\n` from
        // the entry's start to the end of the buffer on every read — the
        // cost of a byte grew with everything buffered before it. Now it is
        // refused once it outgrows `MAX_ROSTER_LINE_LEN`, and the search
        // never looks further than that.
        let mut input = BytesMut::from(MIGRATE_PREFIX);
        // A long roster of well-formed entries first, so a scan that
        // restarted at the roster's front would be visible in the count.
        for _ in 0..2000 {
            input.extend_from_slice(b"1 1\nab");
        }
        let mut progress = MigrateProgress::default();
        assert_eq!(
            parse_resumable(&mut input, false, &mut progress, true),
            Err(ParseError::Incomplete)
        );
        reset_lf_scan_counter();

        let mut refused_at = None;
        for sent in 1..=MAX_ROSTER_LINE_LEN + 10 {
            input.extend_from_slice(b"1");
            let before = lf_scan_bytes();
            match parse_resumable(&mut input, false, &mut progress, true) {
                Err(ParseError::Incomplete) => {}
                Err(ParseError::InvalidLength) => {
                    refused_at = Some(sent);
                    break;
                }
                other => panic!("unexpected {other:?} after {sent} header bytes"),
            }
            assert!(
                lf_scan_bytes() - before <= MAX_ROSTER_LINE_LEN + 1,
                "byte {sent}: the entry header search must stay within its bound"
            );
        }

        assert_eq!(refused_at, Some(MAX_ROSTER_LINE_LEN + 1));
    }

    #[test]
    fn migrate_accepts_a_roster_entry_header_of_exactly_the_line_bound() {
        // The longest header a roster entry may have is
        // `MAX_ROSTER_LINE_LEN` bytes before its `\n` (zero-padded lengths
        // stand in for a long one); one more is refused.
        let padded = |width: usize| format!("{:0>width$} 1\nab", 1);
        for (width, accepted) in [
            (MAX_ROSTER_LINE_LEN - 2, true),
            (MAX_ROSTER_LINE_LEN - 1, false),
        ] {
            let mut input = BytesMut::from(&b"M 1 1 1 1 3 1\ntnaj"[..]);
            input.extend_from_slice(padded(width).as_bytes());
            let parsed = parse(&mut input);
            if accepted {
                assert!(
                    matches!(parsed, Ok(Command::Migrate { ref joined, .. }) if joined.len() == 1),
                    "{parsed:?}"
                );
            } else {
                assert_eq!(parsed, Err(ParseError::InvalidLength));
            }
        }
    }

    #[test]
    fn migrate_with_the_longest_real_roster_entries_still_parses() {
        // The largest entry discovery can list: a name at its 128-byte cap
        // and an address at the 4096-byte request cap.
        let mut input = BytesMut::from(&b"M 1 1 1 2 3 1\ntnaj"[..]);
        for _ in 0..2 {
            input.extend_from_slice(b"128 4000\n");
            input.extend_from_slice(&[b'n'; 128]);
            input.extend_from_slice(&[b'a'; 4000]);
        }

        let parsed = parse(&mut input);

        assert!(
            matches!(parsed, Ok(Command::Migrate { ref joined, .. }) if joined.len() == 2),
            "{parsed:?}"
        );
    }

    #[test]
    fn migrate_progress_holds_no_per_entry_memory() {
        // A span per roster entry (32 bytes) was kept here across reads,
        // outside the in-flight budget: 5 MB for a 1 MiB frame of the
        // smallest entries, per connection. The progress is now a position
        // and a count, so it owns no heap memory at all.
        assert!(!std::mem::needs_drop::<MigrateProgress>());
    }

    #[test]
    fn migrate_refuses_a_joined_count_above_the_roster_limit() {
        let header = format!("M 1 1 1 {} 3 1\ntnaj", MAX_ROSTER_ENTRIES + 1);
        let mut input = BytesMut::from(header.as_bytes());

        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn migrate_with_a_roster_of_the_largest_size_still_parses() {
        // `MAX_ROSTER_ENTRIES` of the smallest entries, trickled in a few
        // reads the way a slow sender would deliver them.
        let mut frame = format!("M 1 1 1 {MAX_ROSTER_ENTRIES} 3 1\ntnaj").into_bytes();
        for _ in 0..MAX_ROSTER_ENTRIES {
            frame.extend_from_slice(b"1 1\nab");
        }

        let mut input = BytesMut::new();
        let mut progress = MigrateProgress::default();
        let mut parsed = None;
        for chunk in frame.chunks(frame.len() / 7 + 1) {
            input.extend_from_slice(chunk);
            match parse_resumable(&mut input, false, &mut progress, true) {
                Err(ParseError::Incomplete) => {}
                other => parsed = Some(other),
            }
        }

        match parsed {
            Some(Ok((Command::Migrate { joined, .. }, None))) => {
                assert_eq!(joined.len(), MAX_ROSTER_ENTRIES);
                assert!(joined.iter().all(|(name, addr)| name == "a" && addr == "b"));
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(input.is_empty());
    }

    #[test]
    fn rejects_an_empty_joining_name_in_migrate() {
        let mut input = buf(b"M 0 14 5 0 2 5\ntok-b127.0.0.1:8357");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));
    }

    #[test]
    fn rejects_an_empty_token_in_migrate() {
        let mut input = buf(b"M 6 14 5 0 2 0\nnode-b127.0.0.1:8357");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));
    }

    #[test]
    fn rejects_an_empty_joining_token_in_migrate() {
        // Issue #295: `joining_token` gets the same empty-field rejection
        // as `token`/`joining_name`/`joining_addr`.
        let mut input = buf(b"M 6 14 0 0 2 5\ntok-bnode-b127.0.0.1:8357");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));
    }

    #[test]
    fn migrate_with_a_huge_joined_count_reports_incomplete_without_pre_allocating() {
        // `joined_count` is attacker-controlled; parsing must not size an
        // allocation from it (a `Vec::with_capacity` on a count like
        // 999999999999 would request terabytes and abort the process), and
        // one above the roster limit is refused outright. With the joining
        // node's own fields present but no entries buffered, the largest
        // count there can be must simply report `Incomplete`.
        let mut input = buf(b"M 6 14 5 999999999999 2 5\ntok-bnode-b127.0.0.1:8357tok-j");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));

        let header = format!("M 6 14 5 {MAX_ROSTER_ENTRIES} 2 5\ntok-bnode-b127.0.0.1:8357tok-j");
        let mut input = buf(header.as_bytes());

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
    }

    #[test]
    fn parse_tagged_requires_and_returns_the_tag_on_get_and_delete() {
        let mut input = buf(b"G 4 7\nnameD 4 4294967295\nname");

        assert_eq!(
            parse_tagged(&mut input),
            Ok((Command::Get { key: key(b"name") }, Some(7),))
        );
        assert_eq!(
            parse_tagged(&mut input),
            Ok((Command::Delete { key: key(b"name") }, Some(u32::MAX),))
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parse_tagged_rejects_a_get_without_a_tag() {
        let mut input = buf(b"G 4\nname");

        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn parse_tagged_reads_a_three_field_set_header_as_untimed() {
        let mut input = buf(b"S 4 5 9\nnameAlice");

        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Set {
                    key: key(b"name"),
                    value: Bytes::from_static(b"Alice"),
                    ttl: None,
                },
                Some(9),
            ))
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parse_tagged_reads_a_four_field_set_header_as_ttl_then_tag() {
        let mut input = buf(b"S 4 5 10 9\nnameAlice");

        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Set {
                    key: key(b"name"),
                    value: Bytes::from_static(b"Alice"),
                    ttl: Some(Duration::from_secs(10)),
                },
                Some(9),
            ))
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parse_tagged_rejects_a_tag_beyond_u32() {
        let mut input = buf(b"G 4 4294967296\nname");

        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn parse_tagged_returns_no_tag_for_auth() {
        let mut input = buf(b"A 6 T\nsecret");

        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Auth {
                    secret: Bytes::from_static(b"secret"),
                    tagging: true,
                    retry_capable: false,
                },
                None,
            ))
        );
    }

    #[test]
    fn parses_namespaced_get_set_and_delete() {
        // Issue #105: `<namespace-length>` leads, namespace bytes lead the body.
        let mut input = buf(b"g 5 4\nusersname");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Get {
                key: namespaced(b"users", b"name"),
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"s 5 4 5 30\nusersnameAlice");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Set {
                key: namespaced(b"users", b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: Some(Duration::from_secs(30)),
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"d 5 4\nusersname");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Delete {
                key: namespaced(b"users", b"name"),
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_incr() {
        // Issue #129: always namespaced, `<delta>` ahead of the optional
        // trailing tag — like `g`/`d`, but with an extra mandatory field.
        let mut input = buf(b"i 5 4 3\nusersname");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Incr {
                key: namespaced(b"users", b"name"),
                delta: 3,
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"i 0 4 -3\nname");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Incr {
                key: key(b"name"),
                delta: -3,
            })
        );
    }

    #[test]
    fn incr_carries_the_tag_last_in_tagged_mode() {
        let mut input = buf(b"i 5 4 3 7\nusersname");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Incr {
                    key: namespaced(b"users", b"name"),
                    delta: 3,
                },
                Some(7),
            ))
        );
    }

    #[test]
    fn incr_rejects_a_malformed_delta_as_a_fatal_parse_error() {
        // Unlike a stored non-numeric value (which answers the wire's `T`
        // status — see execute()'s test below), a malformed `<delta>`
        // field is the client's own frame being broken, same severity as
        // a malformed length field.
        let mut input = buf(b"i 5 4 abc\nusersname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));

        let mut input = buf(b"i 5 4 +3\nusersname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));

        let mut input = buf(b"i 5 4 03\nusersname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn incr_requires_the_namespace_length_field() {
        let mut input = buf(b"i 4 3\nname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn incr_rejects_an_empty_key() {
        let mut input = buf(b"i 5 0 1\nusers");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn parse_leaves_an_incr_command_untouched_when_incomplete() {
        let original = b"i 5 4 3\nusersnam".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    fn touch(namespace: &[u8], name: &[u8], ttl: Option<u64>, get: bool) -> Command {
        Command::Touch {
            key: namespaced(namespace, name),
            ttl: ttl.map(Duration::from_secs),
            get,
        }
    }

    #[test]
    fn parses_touch_in_every_combination_of_ttl_and_get() {
        for (frame, expected) in [
            (
                &b"t 5 4\nusersname"[..],
                touch(b"users", b"name", None, false),
            ),
            (
                b"t 5 4 30\nusersname",
                touch(b"users", b"name", Some(30), false),
            ),
            (
                b"t 5 4 0\nusersname",
                touch(b"users", b"name", Some(0), false),
            ),
            (b"t 5 4 G\nusersname", touch(b"users", b"name", None, true)),
            (
                b"t 5 4 30 G\nusersname",
                touch(b"users", b"name", Some(30), true),
            ),
            (b"t 0 4 30\nname", touch(b"", b"name", Some(30), false)),
        ] {
            let mut input = buf(frame);
            assert_eq!(
                parse(&mut input),
                Ok(expected),
                "{}",
                String::from_utf8_lossy(frame)
            );
            assert!(input.is_empty());
        }
    }

    fn multi_touch(namespace: &[u8], names: &[&[u8]], ttl: Option<u64>, get: bool) -> Command {
        Command::MultiTouch {
            namespace: Bytes::copy_from_slice(namespace),
            keys: names
                .iter()
                .map(|name| Bytes::copy_from_slice(name))
                .collect(),
            ttl: ttl.map(Duration::from_secs),
            get,
        }
    }

    #[test]
    fn parses_a_batch_touch_in_every_combination_of_ttl_and_get() {
        for (frame, expected) in [
            (
                &b"y 5 2 1 2\nusersabc"[..],
                multi_touch(b"users", &[b"a", b"bc"], None, false),
            ),
            (
                b"y 5 2 1 2 30\nusersabc",
                multi_touch(b"users", &[b"a", b"bc"], Some(30), false),
            ),
            (
                b"y 5 2 1 2 0\nusersabc",
                multi_touch(b"users", &[b"a", b"bc"], Some(0), false),
            ),
            (
                b"y 5 2 1 2 G\nusersabc",
                multi_touch(b"users", &[b"a", b"bc"], None, true),
            ),
            (
                b"y 5 2 1 2 30 G\nusersabc",
                multi_touch(b"users", &[b"a", b"bc"], Some(30), true),
            ),
            (b"y 0 1 1 30\na", multi_touch(b"", &[b"a"], Some(30), false)),
        ] {
            let mut input = buf(frame);
            assert_eq!(
                parse(&mut input),
                Ok(expected),
                "{}",
                String::from_utf8_lossy(frame)
            );
            assert!(input.is_empty());
        }
    }

    #[test]
    fn a_batch_touch_carries_the_tag_last_in_tagged_mode() {
        // `y 0 1 1 7` is a tag alone when tagged and a TTL when not.
        for (frame, expected, tag) in [
            (
                &b"y 0 1 1 7\na"[..],
                multi_touch(b"", &[b"a"], None, false),
                7,
            ),
            (
                b"y 0 1 1 30 7\na",
                multi_touch(b"", &[b"a"], Some(30), false),
                7,
            ),
            (b"y 0 1 1 G 7\na", multi_touch(b"", &[b"a"], None, true), 7),
            (
                b"y 0 1 1 30 G 7\na",
                multi_touch(b"", &[b"a"], Some(30), true),
                7,
            ),
        ] {
            let mut input = buf(frame);
            assert_eq!(
                parse_tagged(&mut input),
                Ok((expected, Some(tag))),
                "{}",
                String::from_utf8_lossy(frame)
            );
            assert!(input.is_empty());
        }

        let mut input = buf(b"y 0 1 1\na");
        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn a_batch_touch_leaves_the_input_untouched_when_the_body_is_incomplete() {
        let original = b"y 0 2 3 3 30 G\nabc".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn a_batch_touch_rejects_zero_keys_an_empty_key_and_a_malformed_header() {
        for (frame, error) in [
            (&b"y 0 0\n"[..], ParseError::InvalidLength),
            (b"y 0 2 1 0\na", ParseError::EmptyKey),
            // The claimed count outruns the header; never an allocation
            // for it.
            (b"y 0 999999999 1\na", ParseError::InvalidLength),
            // Two TTLs, a TTL that is not a number, a missing namespace
            // length or count.
            (b"y 0 1 1 30 40\na", ParseError::InvalidLength),
            (b"y 0 1 1 soon\na", ParseError::InvalidLength),
            (b"y 0\n", ParseError::InvalidLength),
            (b"y\n", ParseError::InvalidLength),
        ] {
            let mut input = buf(frame);
            assert_eq!(
                parse(&mut input),
                Err(error),
                "{}",
                String::from_utf8_lossy(frame)
            );
        }
    }

    #[test]
    fn a_batch_touch_executes_as_a_value_or_miss_per_key_in_request_order() {
        let mut cache = Cache::new(1024 * 1024);
        cache.set(
            Key::new(Bytes::from_static(b"ns"), Bytes::from_static(b"a")),
            Bytes::from_static(b"1"),
        );
        cache.set(
            Key::new(Bytes::from_static(b"ns"), Bytes::from_static(b"c")),
            Bytes::from_static(b"3"),
        );

        let response = multi_touch(b"ns", &[b"a", b"b", b"c"], Some(60), true).execute(&mut cache);

        assert_eq!(
            response,
            Response::Multi(vec![
                MultiEntry::Value(Bytes::from_static(b"1")),
                MultiEntry::Miss,
                MultiEntry::Value(Bytes::from_static(b"3")),
            ])
        );
        // `b` was not created.
        assert_eq!(cache.stats().entries, 2);
    }

    #[test]
    fn touch_carries_the_tag_last_in_tagged_mode() {
        // `t 5 4 7` is a tag alone when tagged and a TTL when not: the
        // connection's mode decides, as for `S`.
        for (frame, expected, tag) in [
            (
                &b"t 5 4 7\nusersname"[..],
                touch(b"users", b"name", None, false),
                7,
            ),
            (
                b"t 5 4 30 7\nusersname",
                touch(b"users", b"name", Some(30), false),
                7,
            ),
            (
                b"t 5 4 G 7\nusersname",
                touch(b"users", b"name", None, true),
                7,
            ),
            (
                b"t 5 4 30 G 7\nusersname",
                touch(b"users", b"name", Some(30), true),
                7,
            ),
        ] {
            let mut input = buf(frame);
            assert_eq!(
                parse_tagged(&mut input),
                Ok((expected, Some(tag))),
                "{}",
                String::from_utf8_lossy(frame)
            );
        }

        let mut input = buf(b"t 5 4 7\nusersname");
        assert_eq!(
            parse(&mut input),
            Ok(touch(b"users", b"name", Some(7), false))
        );
    }

    #[test]
    fn touch_rejects_a_malformed_tail_as_a_fatal_parse_error() {
        for frame in [
            // `G` ahead of the TTL, a repeated `G`, a lowercase `g`, a
            // non-numeric or signed TTL, and a field too many.
            &b"t 5 4 G 30\nusersname"[..],
            b"t 5 4 G G\nusersname",
            b"t 5 4 g\nusersname",
            b"t 5 4 abc\nusersname",
            b"t 5 4 -1\nusersname",
            b"t 5 4 30 G 9\nusersname",
            b"t 5 4 30 30\nusersname",
        ] {
            let mut input = buf(frame);
            assert!(
                parse(&mut input).is_err(),
                "{}",
                String::from_utf8_lossy(frame)
            );
        }

        // Tagged: the tag is required.
        let mut input = buf(b"t 5 4\nusersname");
        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn touch_requires_the_namespace_length_field() {
        let mut input = buf(b"t 4\nname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn touch_rejects_an_empty_key() {
        let mut input = buf(b"t 5 0 30\nusers");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn parse_leaves_a_touch_command_untouched_when_incomplete() {
        let original = b"t 5 4 30 G\nusersnam".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn touch_executes_against_the_cache_and_answers_the_value_with_its_new_ttl() {
        let mut cache = Cache::new(usize::MAX);

        // Missing key -> NotFound, and nothing is created.
        assert_eq!(
            touch(b"", b"name", Some(30), true).execute(&mut cache),
            Response::NotFound
        );
        assert_eq!(cache.len(), 0);

        Command::Set {
            key: namespaced(b"", b"name"),
            value: Bytes::from_static(b"Alice"),
            ttl: None,
        }
        .execute(&mut cache);

        assert_eq!(
            touch(b"", b"name", Some(30), false).execute(&mut cache),
            Response::Touched(Bytes::from_static(b"Alice"), Some(Duration::from_secs(30)))
        );
        // No TTL field removes the TTL.
        assert_eq!(
            touch(b"", b"name", None, true).execute(&mut cache),
            Response::Touched(Bytes::from_static(b"Alice"), None)
        );
    }

    #[test]
    fn incr_executes_against_the_cache_and_maps_every_outcome() {
        let mut cache = Cache::new(usize::MAX);

        // Missing key -> NotFound, same status as G/D would give.
        assert_eq!(
            Command::Incr {
                key: key(b"counter"),
                delta: 1,
            }
            .execute(&mut cache),
            Response::NotFound
        );

        Command::Set {
            key: key(b"counter"),
            value: Bytes::from_static(b"10"),
            ttl: None,
        }
        .execute(&mut cache);

        assert_eq!(
            Command::Incr {
                key: key(b"counter"),
                delta: 5,
            }
            .execute(&mut cache),
            Response::Incremented(Bytes::from_static(b"15"), None)
        );

        // A stored non-numeric value -> the wire's T status, not NotFound.
        Command::Set {
            key: key(b"name"),
            value: Bytes::from_static(b"Alice"),
            ttl: None,
        }
        .execute(&mut cache);

        assert_eq!(
            Command::Incr {
                key: key(b"name"),
                delta: 1,
            }
            .execute(&mut cache),
            Response::NotNumeric
        );
    }

    #[test]
    fn parses_cas_set_with_absent_condition() {
        let mut input = buf(b"k 5 4 5 A\nusersnameAlice");
        assert_eq!(
            parse(&mut input),
            Ok(Command::CasSet {
                key: namespaced(b"users", b"name"),
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"Alice"),
                ttl: None,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_cas_set_with_present_condition() {
        let mut input = buf(b"k 0 4 3 P\nnameBob");
        assert_eq!(
            parse(&mut input),
            Ok(Command::CasSet {
                key: key(b"name"),
                condition: CasCondition::Present,
                value: Bytes::from_static(b"Bob"),
                ttl: None,
            })
        );
    }

    #[test]
    fn parses_cas_set_with_a_digest_condition_and_a_ttl() {
        let mut input = buf(b"k 0 4 3 3bc51062973c458d5a6f2d8d64a02324 30\nnameBob");
        assert_eq!(
            parse(&mut input),
            Ok(Command::CasSet {
                key: key(b"name"),
                condition: CasCondition::Digest([
                    0x3b, 0xc5, 0x10, 0x62, 0x97, 0x3c, 0x45, 0x8d, 0x5a, 0x6f, 0x2d, 0x8d, 0x64,
                    0xa0, 0x23, 0x24,
                ]),
                value: Bytes::from_static(b"Bob"),
                ttl: Some(Duration::from_secs(30)),
            })
        );
    }

    #[test]
    fn cas_set_carries_the_tag_last_in_tagged_mode() {
        let mut input = buf(b"k 0 4 3 A 7\nnameBob");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::CasSet {
                    key: key(b"name"),
                    condition: CasCondition::Absent,
                    value: Bytes::from_static(b"Bob"),
                    ttl: None,
                },
                Some(7),
            ))
        );

        let mut input = buf(b"k 0 4 3 A 30 7\nnameBob");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::CasSet {
                    key: key(b"name"),
                    condition: CasCondition::Absent,
                    value: Bytes::from_static(b"Bob"),
                    ttl: Some(Duration::from_secs(30)),
                },
                Some(7),
            ))
        );
    }

    #[test]
    fn cas_set_rejects_a_malformed_condition_as_a_fatal_parse_error() {
        // Wrong length (neither 1 nor 32).
        let mut input = buf(b"k 0 4 3 AB\nnameBob");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));

        // Uppercase hex is rejected — the digest's canonical form is
        // lowercase only, same rigor as INCR's decimal grammar.
        let mut input = buf(b"k 0 4 3 3BC51062973C458D5A6F2D8D64A02324\nnameBob");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));

        // A non-hex 32-byte token.
        let mut input = buf(b"k 0 4 3 zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\nnameBob");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));
    }

    #[test]
    fn cas_set_requires_the_namespace_length_field() {
        let mut input = buf(b"k 4 3 A\nnameBob");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn cas_set_rejects_an_empty_key() {
        let mut input = buf(b"k 0 0 3 A\nBob");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn parse_leaves_a_cas_set_command_untouched_when_incomplete() {
        let original = b"k 0 4 5 A\nnameAli".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn cas_set_executes_against_the_cache_and_maps_every_outcome() {
        let mut cache = Cache::new(usize::MAX);

        assert_eq!(
            Command::CasSet {
                key: key(b"name"),
                condition: CasCondition::Present,
                value: Bytes::from_static(b"Bob"),
                ttl: None,
            }
            .execute(&mut cache),
            Response::NotFound
        );

        assert_eq!(
            Command::CasSet {
                key: key(b"name"),
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"Alice"),
                ttl: None,
            }
            .execute(&mut cache),
            Response::Stored
        );

        assert_eq!(
            Command::CasSet {
                key: key(b"name"),
                condition: CasCondition::Digest(crate::cache::content_digest(b"Alice")),
                value: Bytes::from_static(b"Bob"),
                ttl: None,
            }
            .execute(&mut cache),
            Response::Stored
        );
    }

    #[test]
    fn parses_cas_delete() {
        let mut input = buf(b"x 5 4 3bc51062973c458d5a6f2d8d64a02324\nusersname");
        assert_eq!(
            parse(&mut input),
            Ok(Command::CasDelete {
                key: namespaced(b"users", b"name"),
                expected_digest: [
                    0x3b, 0xc5, 0x10, 0x62, 0x97, 0x3c, 0x45, 0x8d, 0x5a, 0x6f, 0x2d, 0x8d, 0x64,
                    0xa0, 0x23, 0x24,
                ],
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn cas_delete_carries_the_tag_in_tagged_mode() {
        let mut input = buf(b"x 0 4 3bc51062973c458d5a6f2d8d64a02324 7\nname");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::CasDelete {
                    key: key(b"name"),
                    expected_digest: [
                        0x3b, 0xc5, 0x10, 0x62, 0x97, 0x3c, 0x45, 0x8d, 0x5a, 0x6f, 0x2d, 0x8d,
                        0x64, 0xa0, 0x23, 0x24,
                    ],
                },
                Some(7),
            ))
        );
    }

    #[test]
    fn cas_delete_rejects_absent_or_present_tokens_as_a_fatal_parse_error() {
        // `A`/`P` are meaningless for delete — an absent- or
        // present-only conditioned delete is already the plain,
        // unconditional `d`.
        let mut input = buf(b"x 0 4 A\nname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));

        let mut input = buf(b"x 0 4 P\nname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidCommand));
    }

    #[test]
    fn cas_delete_rejects_an_empty_key() {
        let mut input = buf(b"x 5 0 3bc51062973c458d5a6f2d8d64a02324\nusers");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn parse_leaves_a_cas_delete_command_untouched_when_incomplete() {
        let original = b"x 5 4 3bc51062973c458d5a6f2d8d64a02324\nusersnam".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn cas_delete_executes_against_the_cache_and_maps_every_outcome() {
        let mut cache = Cache::new(usize::MAX);

        assert_eq!(
            Command::CasDelete {
                key: key(b"name"),
                expected_digest: crate::cache::content_digest(b"Alice"),
            }
            .execute(&mut cache),
            Response::NotFound
        );

        Command::Set {
            key: key(b"name"),
            value: Bytes::from_static(b"Alice"),
            ttl: None,
        }
        .execute(&mut cache);

        assert_eq!(
            Command::CasDelete {
                key: key(b"name"),
                expected_digest: crate::cache::content_digest(b"someone-else"),
            }
            .execute(&mut cache),
            Response::NotFound
        );

        assert_eq!(
            Command::CasDelete {
                key: key(b"name"),
                expected_digest: crate::cache::content_digest(b"Alice"),
            }
            .execute(&mut cache),
            Response::Deleted
        );
    }

    #[test]
    fn parses_handoff_set_and_delete() {
        // Issue #124: `U`/`u` share `s`/`d`'s namespaced shape (plus,
        // issue #295, a leading `<token-len>`/`<token>`) and map to the
        // handoff variants (the connection handler skips the wrong-node
        // check for them, but verifies `token` first).
        let mut input = buf(b"U 5 4 5 5 30\ntok-husersnameAlice");
        assert_eq!(
            parse(&mut input),
            Ok(Command::HandoffSet {
                key: namespaced(b"users", b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: Some(Duration::from_secs(30)),
                if_absent: false,
                token: "tok-h".to_string(),
                ahead_of_ring: false,
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"u 5 4 5\ntok-husersname");
        assert_eq!(
            parse(&mut input),
            Ok(Command::HandoffDelete {
                key: namespaced(b"users", b"name"),
                token: "tok-h".to_string(),
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn rejects_an_empty_token_in_handoff_set_and_delete() {
        // Issue #295: `token` gets the same empty-field rejection as
        // `key`.
        let mut input = buf(b"U 5 4 5 0\nusersnameAlice");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));

        let mut input = buf(b"u 5 4 0\nusersname");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));
    }

    #[test]
    fn parses_handoff_set_with_the_trailing_absent_token() {
        // Issue #266: `U`'s optional put-if-absent marker, in every
        // position it can legally appear — with and without a ttl, and
        // (in tagged mode) with and without one.
        let mut input = buf(b"U 5 4 5 5 A\ntok-husersnameAlice");
        assert_eq!(
            parse(&mut input),
            Ok(Command::HandoffSet {
                key: namespaced(b"users", b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: None,
                if_absent: true,
                token: "tok-h".to_string(),
                ahead_of_ring: false,
            })
        );

        let mut input = buf(b"U 5 4 5 5 30 A\ntok-husersnameAlice");
        assert_eq!(
            parse(&mut input),
            Ok(Command::HandoffSet {
                key: namespaced(b"users", b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: Some(Duration::from_secs(30)),
                if_absent: true,
                token: "tok-h".to_string(),
                ahead_of_ring: false,
            })
        );

        // `S`/`s` never take the `A` token — it's read back as (and
        // fails to parse as) a ttl instead.
        let mut input = buf(b"S 4 5 A\nnameAlice");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn handoff_set_with_absent_condition_stores_only_when_the_key_is_missing() {
        // Issue #266: re-replication after an eviction must not clobber a
        // newer client write that raced it — but the receiver still acks
        // success either way (checked at the connection-handler level,
        // not here; `execute` only needs to leave the winning value
        // alone).
        let mut cache = Cache::new(1024 * 1024);

        assert_eq!(
            Command::HandoffSet {
                key: key(b"name"),
                value: Bytes::from_static(b"first"),
                ttl: None,
                if_absent: true,
                token: "tok-h".to_string(),
                ahead_of_ring: false,
            }
            .execute(&mut cache),
            Response::Stored
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"first")));

        // A newer write already raced ahead of the re-replication.
        assert_eq!(
            Command::HandoffSet {
                key: key(b"name"),
                value: Bytes::from_static(b"stale"),
                ttl: None,
                if_absent: true,
                token: "tok-h".to_string(),
                ahead_of_ring: false,
            }
            .execute(&mut cache),
            // Present already: the same `S` on the wire, told apart for a
            // leaving node's relay (see `Cache::handoff_set`).
            Response::StoredUnchanged
        );
        assert_eq!(cache.get(&key(b"name")), Some(Bytes::from_static(b"first")));
    }

    #[test]
    fn handoff_set_does_not_count_as_a_client_write() {
        // Issue #394: U handoffs are cluster management — re-replication,
        // decommission drain, join relay. They used to funnel through
        // set/cas_set and inflate the client-visible sets_total /
        // cas_sets_total counters by the size of the internal transfer,
        // contradicting the metrics HELP text and tripping rate-based
        // alerting during routine scaling events.
        let mut cache = Cache::new(1024 * 1024);

        Command::HandoffSet {
            key: key(b"plain"),
            value: Bytes::from_static(b"v"),
            ttl: None,
            if_absent: false,
            token: "tok-h".to_string(),
            ahead_of_ring: false,
        }
        .execute(&mut cache);
        Command::HandoffSet {
            key: key(b"absent"),
            value: Bytes::from_static(b"v"),
            ttl: Some(Duration::from_secs(60)),
            if_absent: true,
            token: "tok-h".to_string(),
            ahead_of_ring: false,
        }
        .execute(&mut cache);

        let stats = cache.stats();
        assert_eq!(
            stats.sets, 0,
            "handoff writes must not count as client sets"
        );
        assert_eq!(
            stats.cas_sets, 0,
            "put-if-absent handoffs must not count as client k writes"
        );
        // Both writes really landed, TTL included.
        assert_eq!(cache.get(&key(b"plain")), Some(Bytes::from_static(b"v")));
        assert_eq!(cache.get(&key(b"absent")), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn a_zero_length_namespace_is_the_default_namespace() {
        let mut input = buf(b"g 0 4\nname");
        assert_eq!(parse(&mut input), Ok(Command::Get { key: key(b"name") }));

        let mut input = buf(b"s 0 4 5\nnameAlice");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Set {
                key: key(b"name"),
                value: Bytes::from_static(b"Alice"),
                ttl: None,
            })
        );
    }

    #[test]
    fn namespaces_are_binary_safe() {
        let mut input = buf(b"g 2 1\n\xff\x00k");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Get {
                key: namespaced(b"\xff\x00", b"k"),
            })
        );
    }

    #[test]
    fn namespaced_commands_carry_the_tag_last_in_tagged_mode() {
        let mut input = buf(b"g 5 4 7\nusersname");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Get {
                    key: namespaced(b"users", b"name"),
                },
                Some(7),
            ))
        );

        let mut input = buf(b"s 5 4 5 30 8\nusersnameAlice");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Set {
                    key: namespaced(b"users", b"name"),
                    value: Bytes::from_static(b"Alice"),
                    ttl: Some(Duration::from_secs(30)),
                },
                Some(8),
            ))
        );

        let mut input = buf(b"s 5 4 5 9\nusersnameAlice");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Set {
                    key: namespaced(b"users", b"name"),
                    value: Bytes::from_static(b"Alice"),
                    ttl: None,
                },
                Some(9),
            ))
        );

        let mut input = buf(b"d 5 4 10\nusersname");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Delete {
                    key: namespaced(b"users", b"name"),
                },
                Some(10),
            ))
        );
    }

    #[test]
    fn namespaced_commands_still_reject_an_empty_key() {
        let mut input = buf(b"g 5 0\nusers");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));

        let mut input = buf(b"s 5 0 1\nusersx");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn namespaced_commands_require_the_namespace_length_field() {
        // `g 4\nname` would be a legacy frame missing its leading field —
        // the key length alone can't stand in for both.
        let mut input = buf(b"g 4\nname");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));

        let mut input = buf(b"s 4 5\nnameAlice");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn parse_leaves_a_namespaced_command_untouched_when_incomplete() {
        let original = b"s 5 4 5\nusersnameAli".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn namespaced_and_unnamespaced_entries_do_not_collide() {
        let mut cache = Cache::new(usize::MAX);

        Command::Set {
            key: key(b"usersname"),
            value: Bytes::from_static(b"flat"),
            ttl: None,
        }
        .execute(&mut cache);
        Command::Set {
            key: namespaced(b"users", b"name"),
            value: Bytes::from_static(b"scoped"),
            ttl: None,
        }
        .execute(&mut cache);

        assert_eq!(
            Command::Get {
                key: key(b"usersname"),
            }
            .execute(&mut cache),
            Response::Value(Bytes::from_static(b"flat"))
        );
        assert_eq!(
            Command::Get {
                key: namespaced(b"users", b"name"),
            }
            .execute(&mut cache),
            Response::Value(Bytes::from_static(b"scoped"))
        );
        assert_eq!(
            Command::Get { key: key(b"name") }.execute(&mut cache),
            Response::NotFound
        );
    }

    #[test]
    fn parses_clear_and_clear_all() {
        // Issue #106.
        let mut input = buf(b"c 5\nusers");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Clear {
                namespace: Bytes::from_static(b"users"),
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"c 0\n");
        assert_eq!(
            parse(&mut input),
            Ok(Command::Clear {
                namespace: Bytes::new(),
            })
        );
        assert!(input.is_empty());

        let mut input = buf(b"F\nG 1\nk");
        assert_eq!(parse(&mut input), Ok(Command::ClearAll));
        assert_eq!(&input[..], b"G 1\nk");
    }

    #[test]
    fn clear_and_clear_all_carry_the_tag_last_in_tagged_mode() {
        let mut input = buf(b"c 5 7\nusers");
        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::Clear {
                    namespace: Bytes::from_static(b"users"),
                },
                Some(7),
            ))
        );

        let mut input = buf(b"F 8\n");
        assert_eq!(parse_tagged(&mut input), Ok((Command::ClearAll, Some(8))));

        let mut input = buf(b"F\n");
        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn clear_rejects_extra_fields_and_stays_untouched_when_incomplete() {
        let mut input = buf(b"F 1 2\n");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));

        let original = b"c 5\nuse".to_vec();
        let mut input = buf(&original);
        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn clear_executes_against_one_namespace_and_clear_all_against_every_one() {
        let mut cache = Cache::new(usize::MAX);
        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(namespaced(b"users", b"a"), Bytes::from_static(b"2"));
        cache.set(namespaced(b"users", b"b"), Bytes::from_static(b"3"));

        assert_eq!(
            Command::Clear {
                namespace: Bytes::from_static(b"users"),
            }
            .execute(&mut cache),
            Response::Cleared(2)
        );
        assert_eq!(cache.get(&namespaced(b"users", b"a")), None);
        assert_eq!(cache.get(&key(b"a")), Some(Bytes::from_static(b"1")));

        assert_eq!(Command::ClearAll.execute(&mut cache), Response::Cleared(1));
        assert_eq!(cache.get(&key(b"a")), None);
    }

    #[test]
    fn parses_a_close_join_window_command() {
        let mut input = buf(b"K 6 5\ntok-cnode-cS 1\nk");

        assert_eq!(
            parse(&mut input),
            Ok(Command::CloseJoinWindow {
                token: "tok-c".to_string(),
                joining_name: "node-c".to_string(),
            })
        );
        assert_eq!(&input[..], b"S 1\nk");
    }

    #[test]
    fn rejects_a_close_join_window_command_with_an_empty_field_or_extra_fields() {
        assert_eq!(
            parse(&mut buf(b"K 0 5\ntok-c")),
            Err(ParseError::EmptyField)
        );
        assert_eq!(
            parse(&mut buf(b"K 6 0\nnode-c")),
            Err(ParseError::EmptyField)
        );
        assert_eq!(
            parse(&mut buf(b"K 6 5 1\ntok-cnode-c")),
            Err(ParseError::InvalidLength)
        );
        let original = b"K 6 5\ntok-cnod".to_vec();
        let mut input = buf(&original);
        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn parses_a_name_handoff_sender_command() {
        let mut input = buf(b"I 6\nnode-cS 1\nk");

        assert_eq!(
            parse(&mut input),
            Ok(Command::NameHandoffSender {
                name: "node-c".to_string(),
            })
        );
        assert_eq!(&input[..], b"S 1\nk");
    }

    #[test]
    fn rejects_a_name_handoff_sender_command_with_an_empty_name_or_extra_fields() {
        assert_eq!(parse(&mut buf(b"I 0\n")), Err(ParseError::EmptyField));
        assert_eq!(parse(&mut buf(b"I\n")), Err(ParseError::InvalidLength));
        assert_eq!(
            parse(&mut buf(b"I 6 1\nnode-c")),
            Err(ParseError::InvalidLength)
        );
        assert_eq!(
            parse(&mut buf(b"I 2\n\xff\xfe")),
            Err(ParseError::InvalidUtf8)
        );
        assert_eq!(
            parse(&mut buf(
                format!("I {}\n", MAX_NODE_NAME_LENGTH + 1).as_bytes()
            )),
            Err(ParseError::InvalidLength)
        );
        let longest = "n".repeat(MAX_NODE_NAME_LENGTH);
        assert_eq!(
            parse(&mut buf(
                format!("I {MAX_NODE_NAME_LENGTH}\n{longest}").as_bytes()
            )),
            Ok(Command::NameHandoffSender { name: longest })
        );
        let original = b"I 6\nnod".to_vec();
        let mut input = buf(&original);
        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn parses_a_cancel_migration_command() {
        let mut input = buf(b"X 6 5\ntok-bnode-b");

        assert_eq!(
            parse(&mut input),
            Ok(Command::CancelMigration {
                token: "tok-b".to_string(),
                joining_name: "node-b".to_string(),
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parse_leaves_a_cancel_migration_command_untouched_when_the_name_is_incomplete() {
        let original = b"X 6 5\ntok-bnod".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn rejects_an_empty_joining_name_in_cancel_migration() {
        let mut input = buf(b"X 0 5\ntok-b");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));
    }

    #[test]
    fn rejects_an_empty_token_in_cancel_migration() {
        let mut input = buf(b"X 6 0\nnode-b");

        assert_eq!(parse(&mut input), Err(ParseError::EmptyField));
    }

    // Issue #128 measurement prototype: `m` (multi-get).

    #[test]
    fn parses_an_untagged_multi_get_command() {
        let mut input = buf(b"m 0 3 1 2 2\nabcde");

        assert_eq!(
            parse(&mut input),
            Ok(Command::MultiGet {
                namespace: Bytes::new(),
                keys: vec![
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"bc"),
                    Bytes::from_static(b"de"),
                ],
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_a_namespaced_tagged_multi_get_command() {
        let mut input = buf(b"m 2 2 1 2 9\nnsxyz");

        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::MultiGet {
                    namespace: Bytes::from_static(b"ns"),
                    keys: vec![Bytes::from_static(b"x"), Bytes::from_static(b"yz")],
                },
                Some(9),
            ))
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parse_tagged_rejects_a_multi_get_without_a_tag() {
        let mut input = buf(b"m 0 1 1\na");
        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn multi_get_leaves_input_untouched_when_the_body_is_incomplete() {
        let original = b"m 0 2 3 3\nabc".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn rejects_a_multi_get_with_zero_keys() {
        let mut input = buf(b"m 0 0\n");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn rejects_a_multi_get_with_an_empty_key_length() {
        let mut input = buf(b"m 0 2 1 0\na");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn rejects_a_multi_get_whose_claimed_count_outruns_the_header() {
        // A header lying about `n` fails on the first missing field,
        // never on an oversized allocation for the claimed count.
        let mut input = buf(b"m 0 999999999 1\na");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn multi_get_executes_as_a_value_or_miss_per_key_in_request_order() {
        let mut cache = Cache::new(1024);
        cache.set(key(b"a"), Bytes::from_static(b"1"));
        cache.set(key(b"c"), Bytes::from_static(b"3"));

        let command = Command::MultiGet {
            namespace: Bytes::new(),
            keys: vec![
                Bytes::from_static(b"a"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"c"),
            ],
        };

        assert_eq!(
            command.execute(&mut cache),
            Response::Multi(vec![
                MultiEntry::Value(Bytes::from_static(b"1")),
                MultiEntry::Miss,
                MultiEntry::Value(Bytes::from_static(b"3")),
            ])
        );
    }

    // A key listed many times must not make the reply grow without bound:
    // hits past MAX_MULTI_REPLY_VALUE_BYTES come back as misses.
    #[test]
    fn multi_get_caps_the_summed_value_bytes_of_the_reply() {
        let mut cache = Cache::new(usize::MAX);
        let value = Bytes::from(vec![b'x'; 1024 * 1024]);
        cache.set(key(b"big"), value);

        let listings = MAX_MULTI_REPLY_VALUE_BYTES / (1024 * 1024) + 5;
        let command = Command::MultiGet {
            namespace: Bytes::new(),
            keys: vec![Bytes::from_static(b"big"); listings],
        };

        let Response::Multi(entries) = command.execute(&mut cache) else {
            panic!("MultiGet answers with Response::Multi");
        };
        let hits = entries
            .iter()
            .filter(|entry| matches!(entry, MultiEntry::Value(_)))
            .count();
        assert_eq!(entries.len(), listings);
        assert_eq!(hits, MAX_MULTI_REPLY_VALUE_BYTES / (1024 * 1024));
        // The overflow is a miss, in place, not a shortened reply.
        assert!(matches!(entries.last(), Some(MultiEntry::Miss)));
    }

    #[test]
    fn multi_value_encodes_hits_misses_and_wrong_node_entries() {
        let response = Response::Multi(vec![
            MultiEntry::Value(Bytes::from_static(b"ab")),
            MultiEntry::Miss,
            MultiEntry::WrongNode,
        ]);

        assert_eq!(response.encode(), b"M 3 2 - W\nab");
        assert_eq!(response.encode_with_tag(9), b"M 3 2 - W 9\nab");
    }

    /// The header of an `o` or `y` of `keys` one-byte keys under a namespace
    /// of `namespace_len` bytes, no body.
    fn multi_header(command: char, namespace_len: usize, keys: usize) -> BytesMut {
        let mut header = format!("{command} {namespace_len} {keys}");
        for _ in 0..keys {
            header.push_str(if command == 'o' { " 1 0" } else { " 1" });
        }
        header.push('\n');
        buf(header.as_bytes())
    }

    /// A namespace length times a key count over `MAX_MULTI_NAMESPACE_KEY_BYTES`
    /// is refused as soon as the header is read; at the bound the frame is
    /// only waiting for its body.
    #[test]
    fn an_o_or_y_header_over_the_namespace_bound_is_refused_and_at_it_is_not() {
        // 4,096 x 16,384 = 2^26.
        for command in ['o', 'y'] {
            assert_eq!(MAX_MULTI_NAMESPACE_KEY_BYTES, 4096 * 16_384);
            assert_eq!(
                parse(&mut multi_header(command, 4096, 16_384 + 1)),
                Err(ParseError::InvalidLength),
                "{command}"
            );
            assert_eq!(
                parse(&mut multi_header(command, 4097, 16_384)),
                Err(ParseError::InvalidLength),
                "{command}"
            );
            assert_eq!(
                parse(&mut multi_header(command, usize::MAX / 2, 3)),
                Err(ParseError::InvalidLength),
                "{command}"
            );
            assert_eq!(
                parse(&mut multi_header(command, 4096, 16_384)),
                Err(ParseError::Incomplete),
                "{command}"
            );
        }
    }

    // Issue #150: `o` (multi-set).

    #[test]
    fn parses_an_untagged_multi_set_command() {
        let mut input = buf(b"o 0 2 1 1 1 2\nabcde");

        assert_eq!(
            parse(&mut input),
            Ok(Command::MultiSet {
                namespace: Bytes::new(),
                keys: vec![Bytes::from_static(b"a"), Bytes::from_static(b"c")],
                values: vec![Bytes::from_static(b"b"), Bytes::from_static(b"de")],
                ttl: None,
            })
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parses_a_namespaced_tagged_multi_set_command_with_a_ttl() {
        let mut input = buf(b"o 2 1 1 1 30 9\nnsab");

        assert_eq!(
            parse_tagged(&mut input),
            Ok((
                Command::MultiSet {
                    namespace: Bytes::from_static(b"ns"),
                    keys: vec![Bytes::from_static(b"a")],
                    values: vec![Bytes::from_static(b"b")],
                    ttl: Some(Duration::from_secs(30)),
                },
                Some(9),
            ))
        );
        assert!(input.is_empty());
    }

    #[test]
    fn parse_tagged_rejects_a_multi_set_without_a_tag() {
        let mut input = buf(b"o 0 1 1 1\na");
        assert_eq!(parse_tagged(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn multi_set_leaves_input_untouched_when_the_body_is_incomplete() {
        let original = b"o 0 1 3 3\nab".to_vec();
        let mut input = buf(&original);

        assert_eq!(parse(&mut input), Err(ParseError::Incomplete));
        assert_eq!(&input[..], &original[..]);
    }

    #[test]
    fn rejects_a_multi_set_with_zero_keys() {
        let mut input = buf(b"o 0 0\n");
        assert_eq!(parse(&mut input), Err(ParseError::InvalidLength));
    }

    #[test]
    fn rejects_a_multi_set_with_an_empty_key_length() {
        let mut input = buf(b"o 0 1 0 1\na");
        assert_eq!(parse(&mut input), Err(ParseError::EmptyKey));
    }

    #[test]
    fn multi_set_stores_every_key_and_answers_multi_ack() {
        let mut cache = Cache::new(1024);

        let command = Command::MultiSet {
            namespace: Bytes::new(),
            keys: vec![Bytes::from_static(b"a"), Bytes::from_static(b"c")],
            values: vec![Bytes::from_static(b"1"), Bytes::from_static(b"3")],
            ttl: None,
        };

        assert_eq!(
            command.execute(&mut cache),
            Response::MultiAck(vec![MultiAckEntry::Stored, MultiAckEntry::Stored])
        );
        assert_eq!(cache.get(&key(b"a")), Some(Bytes::from_static(b"1")));
        assert_eq!(cache.get(&key(b"c")), Some(Bytes::from_static(b"3")));
    }

    #[test]
    fn multi_touch_encodes_touched_miss_and_wrong_node_entries() {
        use crate::response::MultiTouchEntry;
        let response = Response::MultiTouch(vec![
            MultiTouchEntry::Touched,
            MultiTouchEntry::Miss,
            MultiTouchEntry::WrongNode,
        ]);

        assert_eq!(response.encode(), b"Y 3 S N W\n");
        assert_eq!(response.encode_with_tag(9), b"Y 3 S N W 9\n");
    }

    #[test]
    fn multi_ack_encodes_stored_and_wrong_node_entries() {
        let response = Response::MultiAck(vec![MultiAckEntry::Stored, MultiAckEntry::WrongNode]);

        assert_eq!(response.encode(), b"O 2 S W\n");
        assert_eq!(response.encode_with_tag(9), b"O 2 S W 9\n");
    }
}

/// Kani proof harnesses (`cargo kani --bin nanocached-node`): bounded
/// symbolic inputs, so a success covers every input up to the stated size.
#[cfg(kani)]
mod verification {
    use super::*;

    /// One more digit than `usize::MAX` has, so overflow is reachable.
    const LENGTH_FIELD_MAX: usize = 21;

    /// `parse_length` accepts exactly the non-empty all-digit fields whose
    /// value fits a `usize`, and returns that value.
    #[kani::proof]
    #[kani::unwind(23)]
    fn parse_length_is_exact_decimal() {
        let bytes: [u8; LENGTH_FIELD_MAX] = kani::any();
        let len: usize = kani::any_where(|len: &usize| *len <= LENGTH_FIELD_MAX);
        let field = &bytes[..len];

        let mut digits = true;
        let mut value: u128 = 0;
        for byte in field {
            if byte.is_ascii_digit() {
                value = value * 10 + u128::from(byte - b'0');
            } else {
                digits = false;
            }
        }
        let accepted = len > 0 && digits && value <= usize::MAX as u128;

        match parse_length(field) {
            Ok(parsed) => {
                assert!(accepted);
                assert_eq!(parsed as u128, value);
            }
            Err(error) => {
                assert!(!accepted);
                assert_eq!(error, ParseError::InvalidLength);
            }
        }
    }

    fn lower_hex(nibble: u8) -> u8 {
        if nibble < 10 {
            b'0' + nibble
        } else {
            b'a' + nibble - 10
        }
    }

    /// Every digest survives its lowercase-hex encoding, and a 32-byte
    /// field parses to a digest only when it is that digest's encoding.
    #[kani::proof]
    #[kani::unwind(33)]
    fn cas_digest_round_trips_and_nothing_else_parses() {
        let digest: [u8; 16] = kani::any();
        let mut encoded = [0u8; 32];
        for (index, byte) in digest.iter().enumerate() {
            encoded[2 * index] = lower_hex(byte >> 4);
            encoded[2 * index + 1] = lower_hex(byte & 0x0f);
        }
        assert_eq!(
            parse_cas_condition(&encoded, kani::any()),
            Ok(CasCondition::Digest(digest))
        );

        let field: [u8; 32] = kani::any();
        if let Ok(CasCondition::Digest(parsed)) = parse_cas_condition(&field, kani::any()) {
            for (index, byte) in parsed.iter().enumerate() {
                assert_eq!(field[2 * index], lower_hex(byte >> 4));
                assert_eq!(field[2 * index + 1], lower_hex(byte & 0x0f));
            }
        }
    }

    /// `field_ends` never panics; it fails exactly when an end overflows,
    /// and otherwise each end is the previous one plus its length.
    #[kani::proof]
    fn field_ends_are_checked_sums() {
        let start: usize = kani::any();
        let lengths: [usize; 3] = kani::any();
        match field_ends(start, lengths) {
            Ok([a, b, c]) => {
                assert_eq!(a, start + lengths[0]);
                assert_eq!(b, a + lengths[1]);
                assert_eq!(c, b + lengths[2]);
            }
            Err(error) => {
                assert_eq!(error, ParseError::InvalidLength);
                let total =
                    start as u128 + lengths[0] as u128 + lengths[1] as u128 + lengths[2] as u128;
                assert!(total > usize::MAX as u128);
            }
        }
    }

    const SCAN_MAX: usize = 6;

    /// From a fresh `MigrateProgress`, the header scan finds the first `\n`;
    /// resumed from any recorded progress, it never panics.
    #[kani::proof]
    #[kani::unwind(8)]
    fn header_line_end_is_the_first_lf() {
        let bytes: [u8; SCAN_MAX] = kani::any();
        let len: usize = kani::any_where(|len: &usize| *len <= SCAN_MAX);
        let input = &bytes[..len];

        let mut fresh = MigrateProgress::default();
        match find_header_line_end(input, &mut fresh) {
            Some(end) => {
                assert!(end < len && input[end] == b'\n');
                assert!(input[..end].iter().all(|byte| *byte != b'\n'));
            }
            None => assert!(input.iter().all(|byte| *byte != b'\n')),
        }

        let mut resumed = MigrateProgress {
            line_end: kani::any(),
            line_scanned_to: kani::any(),
            ..MigrateProgress::default()
        };
        let _ = find_header_line_end(input, &mut resumed);
    }

    const ENTRY_MAX: usize = 8;

    /// A roster entry header at any cursor inside the buffer parses
    /// without panicking, and an entry it returns lies inside the buffer.
    #[kani::proof]
    #[kani::unwind(10)]
    fn joined_entry_stays_inside_the_buffer() {
        let bytes: [u8; ENTRY_MAX] = kani::any();
        let len: usize = kani::any_where(|len: &usize| *len <= ENTRY_MAX);
        let cursor: usize = kani::any_where(|cursor: &usize| *cursor <= len);
        let input = &bytes[..len];
        if let Ok(entry) = next_joined_entry(input, cursor) {
            assert!(entry.name_start > cursor);
            assert_eq!(entry.addr_start, entry.name_start + entry.name_length);
            assert_eq!(entry.end, entry.addr_start + entry.addr_length);
            assert!(entry.end <= len);
        }
    }
}
