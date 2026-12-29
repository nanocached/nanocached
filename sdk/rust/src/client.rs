//! The public client. `Options::addresses` may name either a single
//! nanocached-node or discovery server(s) fronting a cluster —
//! `connect()` finds out from the server's own handshake response
//! (the server type in the auth response), so calling code is identical either way.
//!
//! Cluster mode implements client-side replication client-side replication: writes fan
//! out to each key's top-R owners (the primary's result decides; a dead
//! replica never fails a write), reads ask the primary and fall over to
//! the next owner only when the holder is unreachable. Dead connections
//! are redialed lazily on use (with one transparent retry — a Rust
//! socket only learns of a peer FIN on I/O; the retry is skipped for the
//! non-idempotent counter and compare-and-set operations once the request
//! may have been sent, see issue #225), and an opt-in keep-alive can hold
//! connections open across the server's 60s idle timeout.

use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore};

use crate::cas::{content_digest, CasToken};
use crate::compression::{resolve_compression, Compressor, Decompressor};
use crate::connection::{
    may_have_been_applied, unrepeatable, Admit, CasCondition, Connection, MultiEntry,
    REQUEST_TIMEOUT_MS,
};
use crate::error::{Error, Result};
use crate::hash_ring::HashRing;
use crate::identify::{
    connect_and_identify, connect_and_identify_node, resolve_tls, split_host_port, DiscoveredNode,
    DiscoveryQuery, Identified, NodeDialFailure, Stream, TlsConfig, CONNECT_DEADLINE,
};
use crate::open_targets;
use crate::write_order::{BatchAdmission, RunningCall, WriteCall, WriteOrder};

/// How long, in milliseconds, the node list may go without a re-fetch from
/// discovery before the next operation starts a refresh (checked lazily on
/// use). Each client starts with this and reads its own copy on every
/// `refresh_if_stale` call (`Inner::node_list_stale_after_ms`), so a test that
/// shortens the window for one client (a `#[doc(hidden)]` test hook) does
/// not change what the others, running concurrently, see.
const NODE_LIST_STALE_AFTER_MS: u64 = 30_000;

/// The shortest time between the end of one node-list refresh and the start
/// of the next forced one. While discovery still lists a dead node every
/// operation routed to it fails and forces a refresh that installs the same
/// list; without a floor a sequential caller opens one discovery connection
/// (`A` + `L`) per failed operation.
const FORCED_REFRESH_MIN_INTERVAL: Duration = Duration::from_millis(200);
// The keep-alive ping key is reserved by the SDKs precisely so a real
// application key can never collide with it: a leading 0x00 already
// keeps it out of any UTF-8 key space, and "nanocached-keepalive" makes
// an accidental binary-key collision vanishingly unlikely too. Collision
// would matter because a `get` does refresh the server-side LRU recency
// of whatever key it names — colliding with a real key would silently
// keep that key artificially "hot" on every keep-alive tick.
const KEEPALIVE_KEY: &[u8] = b"\x00nanocached-keepalive";
/// The TTL a read-repair write applies to the primary (read repair).
/// `get`'s response carries no TTL, so the key's original expiry is
/// unrecoverable; repairing with `ttl_seconds` 0 (no expiry) would make
/// an expiring key immortal, permanently resurrecting data the primary
/// had correctly let expire. 60s bounds the overshoot instead — a key
/// repaired past its true expiry simply gets re-repaired (or genuinely
/// found missing) on a later miss.
const READ_REPAIR_TTL: u64 = 60;
/// The bounds on how long a read repair waits, after a replica hit, before
/// it re-checks both owners (#2004). The wait is the round trip of the
/// primary read that missed, clamped to this range: a delete is
/// primary-first, so its replica legs land about one round trip after the
/// primary stopped holding the key, and a repair written inside that gap
/// would put the deleted value back on the primary. The floor covers a
/// writer farther from the primary than this reader; the ceiling keeps the
/// background permit the repair holds short.
const READ_REPAIR_RECHECK_MIN: Duration = Duration::from_millis(5);
const READ_REPAIR_RECHECK_MAX: Duration = Duration::from_millis(50);
/// Internal keep-alive interval in milliseconds — see the comment at its
/// use in `connect`. Public-but-hidden purely as a test hook.
#[doc(hidden)]
pub static KEEPALIVE_INTERVAL_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(30_000);

/// Value compression: values shorter than this (bytes) are never
/// compressed — the per-value overhead of attempting it outweighs the
/// savings. Only meaningful when `compress(true)`.
const DEFAULT_COMPRESSION_THRESHOLD: usize = 256;

/// See [`Options::reconnect_cooldown`].
const DEFAULT_RECONNECT_COOLDOWN: Duration = Duration::from_secs(1);

/// The server's own request cap (src/server.rs's `MAX_REQUEST_SIZE`) is 1
/// MiB for the *entire* frame — header line plus namespace plus key plus
/// value; a request over that limit is rejected by simply closing the
/// connection without a response (poisoning whatever else is pipelined
/// behind it on that same connection). This reserves 256 bytes of
/// headroom for the header itself (marker byte, decimal lengths —
/// including a namespaced frame's extra `<namespace-length>` field
/// (Namespaces, issue #105) — an optional TTL, echoed response tags's tag
/// field, spaces, the trailing newline — always comfortably under this
/// even for the largest fields), so a namespace+key+value that clears
/// `MAX_REQUEST_BYTES` is guaranteed to fit under the server's own cap and
/// never trips that connection-poisoning rejection (issue #47 audit item
/// R1; see README's "Errors" section).
const MAX_REQUEST_BYTES: usize = 1024 * 1024 - 256;

/// issue #151 — batched get/set: bounds how many keys `get_many`/
/// `get_many_bytes`/`set_many`/`set_many_bytes` pack into a single
/// `m`/`o` sub-frame per owner before splitting into more than one
/// (batch chunking) — same value the Go/TypeScript/Python/Java/.NET
/// SDKs use.
const MAX_BATCH_KEYS: usize = 400;

/// issue #222 — batch chunking's byte bound: fixed, non-per-entry
/// overhead the chunker in [`chunk_lengths`] reserves once per sub-frame,
/// on top of the real `namespace.len()` bytes it already counts.
/// `encode_multi_get`/`encode_multi_set` (connection.rs) put, ahead of
/// the per-entry `<key-length>[ <value-length>]` fields this constant
/// does *not* cover (those are priced exactly, per entry, by
/// [`get_entry_cost`]/[`set_entry_cost`]): the `m`/`o` marker and its
/// space, the `<namespace-length>` field (at most 7 digits —
/// `validate_key`/`validate_key_and_value` already bound `namespace.len()`
/// under `MAX_REQUEST_BYTES`), the `<n>` field (at most 3 digits, since a
/// chunk never holds more than `MAX_BATCH_KEYS` (400) entries), `o`'s
/// optional `<ttl-seconds>` field (`u64::MAX` is 20 digits), the optional
/// `<tag>` field both frames carry (`u32::MAX` is 10 digits), the
/// separating spaces, and the trailing newline. Sized generously —
/// correctness only needs an upper bound, not a tight one.
const MULTI_FRAME_FIXED_OVERHEAD_BYTES: usize = 64;

/// Decimal digit width of `n`, matching `format!("{n}")`'s length —
/// used by [`get_entry_cost`]/[`set_entry_cost`] to price the exact
/// `<length>` field(s) `encode_multi_get`/`encode_multi_set` add to the
/// header for one entry (issue #222), rather than billing every entry
/// for a worst-case guess.
fn decimal_digits(mut n: usize) -> usize {
    let mut digits = 1;
    while n >= 10 {
        n /= 10;
        digits += 1;
    }
    digits
}

/// The wire bytes one key adds to an `m` sub-frame: the key itself plus
/// the `" <key-length>"` header field `encode_multi_get` writes for it
/// (issue #222).
fn get_entry_cost(key: &[u8]) -> usize {
    key.len() + 1 + decimal_digits(key.len())
}

/// The wire bytes one key/value pair adds to an `o` sub-frame: the key
/// and value themselves plus the `" <key-length> <value-length>"` header
/// fields `encode_multi_set` writes for them (issue #222).
fn set_entry_cost(key: &[u8], value: &[u8]) -> usize {
    key.len() + value.len() + 2 + decimal_digits(key.len()) + decimal_digits(value.len())
}

fn pick<'b, B: AsRef<[u8]>>(items: &'b [B], positions: &[usize]) -> Vec<&'b [u8]> {
    positions.iter().map(|&i| items[i].as_ref()).collect()
}

async fn send_without_overtaken<B, F, Fut>(
    keys: &[B],
    range: std::ops::Range<usize>,
    admission: &BatchAdmission<'_>,
    send: F,
) -> Result<Vec<MultiEntry>>
where
    B: AsRef<[u8]>,
    F: Fn(Vec<usize>) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<MultiEntry>>>,
{
    let overtaken = |&position: &usize| admission.overtaken(keys[position].as_ref());
    loop {
        let positions: Vec<usize> = range.clone().filter(|i| !overtaken(i)).collect();
        let answered = if positions.is_empty() {
            Vec::new()
        } else {
            match send(positions.clone()).await {
                Err(Error::NotAdmitted) if positions.iter().any(overtaken) => continue,
                answer => answer?,
            }
        };
        let mut entries = vec![MultiEntry::Stored; range.len()];
        for (position, entry) in positions.into_iter().zip(answered) {
            entries[position - range.start] = entry;
        }
        return Ok(entries);
    }
}

/// Batch chunking's byte bound (issue #222): splits `entry_count`
/// entries — each priced by `entry_cost(i)` (see [`get_entry_cost`]/
/// [`set_entry_cost`]) — into contiguous sub-frame chunks, returning each
/// chunk's length. A chunk never exceeds `max_keys` entries (`MAX_BATCH_KEYS`,
/// or [`max_keys_per_ns_frame`] for `o`/`y`) or
/// `MAX_REQUEST_BYTES` total bytes (`namespace_len` once per chunk, plus
/// [`MULTI_FRAME_FIXED_OVERHEAD_BYTES`], plus every entry's own cost) —
/// except that a chunk always holds at least one entry:
/// `validate_key`/`validate_key_and_value` already reject any single
/// namespace+key(+value) over `MAX_REQUEST_BYTES` before chunking ever
/// runs, so the one case this bound cannot also honor — a validated
/// entry that, only once this module's own per-entry header allowance is
/// added on top, nominally overshoots this client-side budget — still
/// fits under the server's real 1 MiB cap, inside `MAX_REQUEST_BYTES`'s
/// own 256-byte cushion below that cap.
fn chunk_lengths(
    namespace_len: usize,
    entry_count: usize,
    max_keys: usize,
    entry_cost: impl Fn(usize) -> usize,
) -> Vec<usize> {
    let mut lengths = Vec::new();
    let base = namespace_len + MULTI_FRAME_FIXED_OVERHEAD_BYTES;
    let mut chunk_len = 0usize;
    let mut chunk_bytes = 0usize;
    for i in 0..entry_count {
        let cost = entry_cost(i);
        if chunk_len > 0 && (chunk_len == max_keys || base + chunk_bytes + cost > MAX_REQUEST_BYTES)
        {
            lengths.push(chunk_len);
            chunk_len = 0;
            chunk_bytes = 0;
        }
        chunk_len += 1;
        chunk_bytes += cost;
    }
    if chunk_len > 0 {
        lengths.push(chunk_len);
    }
    lengths
}

/// The node refuses an `o` or `y` frame whose namespace length times key
/// count exceeds 64 MiB (`En`, then closes the connection, failing every
/// other request in flight on it). The most keys one such sub-frame may
/// hold for a namespace of `namespace_len` bytes: [`MAX_BATCH_KEYS`], or
/// fewer when a long namespace would take the frame past that product.
/// `validate_key` bounds the namespace under 1 MiB, so at least 64.
fn max_keys_per_ns_frame(namespace_len: usize) -> usize {
    const MAX_NAMESPACE_TIMES_KEYS: usize = 64 * 1024 * 1024;
    if namespace_len == 0 {
        return MAX_BATCH_KEYS;
    }
    MAX_BATCH_KEYS.min((MAX_NAMESPACE_TIMES_KEYS / namespace_len).max(1))
}

/// The default namespace — always the empty byte string. Every
/// namespace-less `get`/`set`/`delete` call on this client passes this,
/// which is what keeps them on the legacy `G`/`S`/`D` wire forms
/// byte-for-byte (Namespaces, issue #105's SDK rule): an unchanged client
/// talking to a pre-namespace server keeps working.
const DEFAULT_NAMESPACE: &[u8] = b"";

/// Rejects an empty key, or a namespace+key that alone already exceeds
/// `MAX_REQUEST_BYTES`, before any network I/O: the server's protocol has
/// no way to represent a zero-length key request that doesn't collide
/// with other framing, and a namespace+key past the server's own 1 MiB
/// request cap can never be stored either way — both cases get exactly
/// one reply from the server: closing the connection outright, silently
/// poisoning every other request already pipelined on that connection
/// (see src/command.rs's `rejects_empty_key_for_get` et al., and this
/// module's `MAX_REQUEST_BYTES` doc comment). `get`/`delete` call this
/// directly (no value to bound), so without the size check here an
/// oversized namespace/key on either of those paths would sail straight
/// past client-side validation and only be caught by the server slamming
/// the connection shut (issue #47 audit item R1 follow-up). Catching both
/// cases here client-side, as `Error::InvalidArgument`, gives the caller
/// a clear synchronous error and avoids that blast radius entirely. The
/// namespace itself has no length limit of its own (Namespaces, issue
/// #105) beyond this shared request-size bound.
fn validate_key(namespace: &[u8], key: &[u8]) -> Result<()> {
    if key.is_empty() {
        return Err(Error::InvalidArgument(
            "nanocached: key must not be empty".to_string(),
        ));
    }
    if namespace.len() + key.len() > MAX_REQUEST_BYTES {
        return Err(Error::InvalidArgument(if namespace.is_empty() {
            // Keeps the pre-namespace message unchanged for the common,
            // namespace-less case.
            format!(
                "nanocached: key exceeds MAX_REQUEST_BYTES ({MAX_REQUEST_BYTES} bytes), got {} bytes",
                key.len()
            )
        } else {
            format!(
                "nanocached: namespace ({} bytes) + key ({} bytes) exceeds MAX_REQUEST_BYTES ({MAX_REQUEST_BYTES} bytes)",
                namespace.len(),
                key.len()
            )
        }));
    }
    Ok(())
}

/// `validate_key` plus a `MAX_REQUEST_BYTES` bound on `namespace.len() +
/// key.len() + value.len()` — anything past it can never fit the
/// server's own 1 MiB request cap, so failing fast here is strictly
/// better than sending a frame the server can only reject by silently
/// closing the connection. The combined check below is redundant
/// whenever `validate_key` alone already rejects an oversized
/// namespace+key, but stays as its own check since a namespace+key
/// comfortably under the bound can still push the combined total over it
/// once `value` is added.
fn validate_key_and_value(namespace: &[u8], key: &[u8], value: &[u8]) -> Result<()> {
    validate_key(namespace, key)?;
    if namespace.len() + key.len() + value.len() > MAX_REQUEST_BYTES {
        return Err(Error::InvalidArgument(if namespace.is_empty() {
            format!(
                "nanocached: key ({} bytes) + value ({} bytes) exceeds MAX_REQUEST_BYTES ({} bytes)",
                key.len(),
                value.len(),
                MAX_REQUEST_BYTES
            )
        } else {
            format!(
                "nanocached: namespace ({} bytes) + key ({} bytes) + value ({} bytes) exceeds MAX_REQUEST_BYTES ({} bytes)",
                namespace.len(),
                key.len(),
                value.len(),
                MAX_REQUEST_BYTES
            )
        }));
    }
    Ok(())
}

/// `get`'s strict UTF-8 decode — shared by [`NanocachedClient::get`] and
/// [`Namespace::get`] so the two stay identical instead of drifting.
fn decode_utf8_value(bytes: Vec<u8>) -> Result<String> {
    String::from_utf8(bytes).map_err(Error::InvalidUtf8)
}

/// [`NanocachedClient::get_many_in`]'s own UTF-8 decode, generalized
/// over a whole batch — shares [`decode_utf8_value`]'s strict-decoder
/// contract per value: any single non-UTF-8 value fails the whole
/// decode (issue #151), the same "one bad value poisons the batch's
/// text form" stance `get`/`get_bytes` already have for a single key.
fn decode_many(raw: HashMap<String, Vec<u8>>) -> Result<HashMap<String, String>> {
    let mut values = HashMap::with_capacity(raw.len());
    for (key, value) in raw {
        values.insert(key, decode_utf8_value(value)?);
    }
    Ok(values)
}

/// Decodes the values a `Partial*` error carries. Decoding is as strict as
/// [`decode_many`]'s per value, but a stored value need not be valid UTF-8
/// (`set_bytes` stores anything), and a failure here would replace the
/// wrong-node, server-too-old or connection-loss error the caller needs
/// with [`Error::InvalidUtf8`], along with every other value already
/// resolved. So a value that is not valid UTF-8 is left out rather than
/// handed back with replacement characters — a cache must never return a
/// value it did not store; `get_many_bytes` still has the exact bytes.
fn decode_partial(raw: HashMap<String, Vec<u8>>) -> HashMap<String, String> {
    raw.into_iter()
        .filter_map(|(key, value)| String::from_utf8(value).ok().map(|text| (key, text)))
        .collect()
}

/// `decr`'s delta negation (issue #129) — shared by
/// [`NanocachedClient::decr`] and [`Namespace::decr`]. `i64::MIN` has no
/// valid `i64` negation (`i64::MAX` is one short of `|i64::MIN|`), so
/// rather than silently wrapping back to `i64::MIN` (which would send the
/// same delta `decr` was asked to negate away from), this rejects it
/// client-side before any I/O — mirrors `validate_key`'s own
/// "reject what the wire could never represent correctly" rule.
fn negate_delta(delta: i64) -> Result<i64> {
    delta.checked_neg().ok_or_else(|| {
        Error::InvalidArgument(
            "nanocached: decr delta must not be i64::MIN, which has no valid i64 negation"
                .to_string(),
        )
    })
}

/// `clear`'s own bound (issue #106): a clear frame carries no key or
/// value, only the namespace, so unlike `validate_key`/
/// `validate_key_and_value` there is nothing to sum it against — the
/// namespace alone just needs to fit under the server's own request cap,
/// same rationale as those two (issue #47 audit item R1 follow-up):
/// failing fast here, as `Error::InvalidArgument`, beats sending a frame
/// the server can only reject by closing the connection outright.
fn validate_namespace_for_clear(namespace: &[u8]) -> Result<()> {
    if namespace.len() > MAX_REQUEST_BYTES {
        return Err(Error::InvalidArgument(format!(
            "nanocached: namespace exceeds MAX_REQUEST_BYTES ({MAX_REQUEST_BYTES} bytes), got {} bytes",
            namespace.len()
        )));
    }
    Ok(())
}

/// Fire-and-forget replica writes: bounds how many replica writes a single client may
/// have running in the background at once when `fire_and_forget_replicas`
/// is enabled — once the cap is reached, further replica legs fall back
/// to running synchronously, the same as with the option off. Read once
/// per `connect`; public-but-hidden purely as a test hook, mirroring
/// `KEEPALIVE_INTERVAL_MS`.
#[doc(hidden)]
pub static MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES: AtomicUsize = AtomicUsize::new(32);

const MAX_WAITING_FOLLOW_UPS: usize = 32;

/// Bounds the CUMULATIVE decompressed size of a single
/// `get_many`/`get_many_bytes` response (issue #386). The per-value cap
/// (`compression::MAX_DECOMPRESSED_LENGTH`, 64 MiB) bounds one value, but
/// a batch (up to `MAX_BATCH_KEYS` entries) could pair that per-value cap
/// with the key count to force ~`MAX_BATCH_KEYS` * 64 MiB of client
/// allocation from one small, highly-compressible wire response — the
/// per-value bomb defense amplified across the batch. 256 MiB leaves
/// ample room for a legitimate large batch (a 640 KiB average across 400
/// keys) while bounding the worst case. A plain const, not a mutable
/// static: `decompress_for_batch` takes the cap as a parameter, so tests
/// pass an explicit value instead of mutating process-wide state (the
/// race `read_one_response`'s wire bound already had to design out). Same
/// 256 MiB cap as the other five SDKs.
const MAX_MULTIGET_DECOMPRESSED_BYTES: u64 = 256 * 1024 * 1024;

const MAX_GET_MANY_AND_TOUCH_INFLATED_BYTES: u64 = 512 * 1024 * 1024;

struct TouchedDecompressionBudget {
    returned_cap: u64,
    inflated_cap: u64,
    returned: u64,
    inflated: u64,
}

impl TouchedDecompressionBudget {
    fn new(returned_cap: u64, inflated_cap: u64) -> Self {
        Self {
            returned_cap,
            inflated_cap,
            returned: 0,
            inflated: 0,
        }
    }

    fn decompress_or_leave_out(
        &mut self,
        decompressor: &mut Decompressor,
        raw: &[u8],
    ) -> Option<Vec<u8>> {
        if self.inflated >= self.inflated_cap {
            return None;
        }
        let decompressed = decompressor.decompress(raw);
        self.inflated += decompressor.inflated_by_last_decompress();
        let value = decompressed.ok()?;
        if self.returned + value.len() as u64 > self.returned_cap {
            return None;
        }
        self.returned += value.len() as u64;
        Some(value)
    }
}

/// Hedged reads (issue #64): an owner that has stopped answering is tried
/// last. A hedge "fires" when the interval elapses with no answer; every leg
/// still unanswered at that moment is a *late* leg of its node. A node with
/// this many late legs outstanding is treated as not answering, and a read
/// that has another owner tries that owner first, so the silent node stops
/// collecting a new leg per read. A leg is counted only once it is late —
/// unanswered when the interval elapsed — not while merely in flight, so a
/// burst of concurrent reads to a node that answers within the interval
/// never demotes it; one whose round trip is longer than the interval is
/// demoted by concurrency alone, which only changes the order its replicas
/// are tried in. Read once per `connect`; public-but-hidden purely as a
/// test hook, mirroring `MAX_INFLIGHT_HEDGE_LOSER_LEGS`.
#[doc(hidden)]
pub static HEDGE_SUSPECT_LATE_LEGS: AtomicUsize = AtomicUsize::new(32);

/// Hedged reads' losing legs (issue #64), analogous to
/// `MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES` above (issue #276): a losing
/// leg is normally left running detached in `hedged_reads`, drained by
/// `close()` — with no bound, a client issuing many concurrent hedged
/// reads against slow owners could accumulate an unbounded number of
/// them. This is the backstop for when trying a silent owner last
/// (`HEDGE_SUSPECT_LATE_LEGS`) is not enough because every owner of the
/// key is slow: tracked against the legs that reads which have already
/// returned left running (`LateHedgeLegs::detached` — the legs of reads
/// still in flight are the read concurrency, not accumulation, and are not
/// counted), not a separate permit pool shared with
/// `background_replica_permits`, a read's remaining legs are awaited
/// synchronously right there past this cap instead of being left detached,
/// the same "fall back to synchronous" shape `background_replica_permits`
/// uses past its own cap. It must sit well above `HEDGE_SUSPECT_LATE_LEGS`
/// times the replication factor, or it would fire before a slow node has
/// been demoted. Read once per `connect`; public-but-hidden purely as a
/// test hook, mirroring `MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES`.
#[doc(hidden)]
pub static MAX_INFLIGHT_HEDGE_LOSER_LEGS: AtomicUsize = AtomicUsize::new(256);

/// How many of a roster's nodes `connect`'s bootstrap dials at once.
/// Discovery may list up to 65536 nodes; polling every dial together
/// opens that many sockets in one go, past most processes' file-descriptor
/// limit. Bounded rather than serialized (issue #67 made it concurrent on
/// purpose): 64 keeps a typical roster fully parallel while capping the
/// burst. (The Java SDK bounds its bootstrap dialers too, at 16 threads.)
/// Read once per `connect`; public-but-hidden purely as a test hook,
/// mirroring `MAX_INFLIGHT_HEDGE_LOSER_LEGS`.
#[doc(hidden)]
pub static MAX_CONCURRENT_DIALS: AtomicUsize = AtomicUsize::new(64);

/// Monotonic counters for failures this SDK deliberately swallows
/// (client-side replication / fire-and-forget replica writes / read repair) — observability for silently degrading
/// replication or a stuck node-list refresh that would otherwise have no
/// visible symptom until reads start missing more often than expected.
/// Returned by [`NanocachedClient::stats`]; never reset.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    pub replica_write_failures: u64,
    pub read_repair_failures: u64,
    pub refresh_failures: u64,
    /// Retryable-error status `R` (issue #125): every `R` this client has
    /// ever received across every connection it has opened — including
    /// ones already superseded by a later redial — whether or not that
    /// particular request went on to succeed once retried transparently.
    /// See [`Error::Retryable`] for the case where the bounded retry
    /// itself was exhausted.
    pub transient_retries: u64,
}

/// The live, atomically-updated counters [`NanocachedClient::stats`]
/// snapshots into a [`Stats`]; kept separate so the atomic types stay an
/// implementation detail of `Inner`.
struct StatsCounters {
    replica_write_failures: AtomicU64,
    read_repair_failures: AtomicU64,
    refresh_failures: AtomicU64,
    /// Shared verbatim (the same `Arc`, not a copy) with every
    /// [`Connection`] this client ever opens — see `Connection::new`'s
    /// `transient_retries` parameter and its own field doc comment for
    /// why a plain `AtomicU64` here wouldn't be reachable from
    /// `connection.rs`'s retry loop.
    transient_retries: Arc<AtomicU64>,
}

/// Options for [`NanocachedClient::connect`].
pub struct Options {
    addresses: Vec<(String, u16)>,
    auth_secret: Option<String>,
    tls: bool,
    ca: Option<std::path::PathBuf>,
    compress: bool,
    compression_threshold: usize,
    fire_and_forget_replicas: bool,
    read_repair: bool,
    reconnect_cooldown: ReconnectCooldown,
    read_hedge_after: Option<Duration>,
    via_proxy: bool,
    keep_alive_interval: Option<Duration>,
    request_timeout: Option<Duration>,
}

/// `Options::reconnect_cooldown`'s intent, kept distinct from the
/// resolved [`Duration`] until [`ReconnectCooldown::resolve`]: unlike the
/// Go SDK, whose zero-value `Config` can't tell "not specified" apart
/// from "explicitly zero", this crate's builder can, so it uses a
/// three-way choice instead of overloading `Duration` (where zero would
/// otherwise be ambiguous between "use the default" and "disable it").
#[derive(Clone, Copy)]
enum ReconnectCooldown {
    Default,
    Explicit(Duration),
    Disabled,
}

impl ReconnectCooldown {
    /// `None` means disabled; `Some` is the cooldown to use.
    /// [`Duration::ZERO`] resolves to the default, matching the Go SDK's
    /// zero-value `Config.ReconnectCooldown`.
    fn resolve(self) -> Option<Duration> {
        match self {
            ReconnectCooldown::Default => Some(DEFAULT_RECONNECT_COOLDOWN),
            ReconnectCooldown::Explicit(duration) if duration.is_zero() => {
                Some(DEFAULT_RECONNECT_COOLDOWN)
            }
            ReconnectCooldown::Explicit(duration) => Some(duration),
            ReconnectCooldown::Disabled => None,
        }
    }
}

/// Upper bound for the duration options (24 hours). Far above any sensible
/// value, and low enough that `Instant::now() + duration` cannot overflow.
const MAX_DURATION_OPTION: Duration = Duration::from_secs(24 * 60 * 60);

/// Upper bound for `read_hedge_after` (365 days), the same as the Java and
/// .NET SDKs. Still low enough that `Instant::now() + duration` cannot
/// overflow.
const MAX_READ_HEDGE_AFTER: Duration = Duration::from_secs(365 * 24 * 60 * 60);

fn check_duration_option(name: &str, duration: Duration, require_positive: bool) -> Result<()> {
    check_duration_bound(name, duration, require_positive, MAX_DURATION_OPTION)
}

fn check_duration_bound(
    name: &str,
    duration: Duration,
    require_positive: bool,
    max: Duration,
) -> Result<()> {
    if require_positive && duration.is_zero() {
        return Err(Error::InvalidArgument(format!(
            "nanocached: {name} must be a positive duration"
        )));
    }
    if duration > max {
        return Err(Error::InvalidArgument(format!(
            "nanocached: {name} must be at most {max:?}, got {duration:?}"
        )));
    }
    Ok(())
}

impl Default for Options {
    fn default() -> Self {
        Self {
            addresses: Vec::new(),
            auth_secret: None,
            tls: false,
            ca: None,
            compress: false,
            compression_threshold: DEFAULT_COMPRESSION_THRESHOLD,
            fire_and_forget_replicas: false,
            read_repair: false,
            reconnect_cooldown: ReconnectCooldown::Default,
            read_hedge_after: None,
            via_proxy: false,
            keep_alive_interval: None,
            request_timeout: None,
        }
    }
}

impl Options {
    pub fn new() -> Self {
        Self::default()
    }

    /// The connect targets, tried in order for connect and every
    /// refresh: a single-node deployment is a one-element list, a
    /// cluster's discovery replicas (discovery HA) a longer one.
    ///
    /// ```no_run
    /// # use nanocached::Options;
    /// let single = Options::new().addresses([("127.0.0.1", 8357)]);
    /// let replicas = Options::new().addresses([("10.0.0.1", 8357), ("10.0.0.2", 8357)]);
    /// ```
    pub fn addresses<I, H>(mut self, addrs: I) -> Self
    where
        I: IntoIterator<Item = (H, u16)>,
        H: Into<String>,
    {
        self.addresses = addrs
            .into_iter()
            .map(|(host, port)| (host.into(), port))
            .collect();
        self
    }

    /// Shared secret matching NANOCACHED_AUTH_SECRET on the server. An
    /// empty secret is the same as none, matching the other SDKs: sent
    /// literally, an empty string would reach the wire as an explicit
    /// zero-length secret, which the server rejects as EmptySecret and
    /// closes without replying — turning what should be "no auth
    /// configured" into an opaque `ConnectionLost`.
    pub fn auth_secret(mut self, secret: impl Into<String>) -> Self {
        let secret = secret.into();
        self.auth_secret = if secret.is_empty() {
            None
        } else {
            Some(secret)
        };
        self
    }

    /// Connect over TLS. Requires the `tls` feature (a default feature —
    /// disable it with `default-features = false` to opt out); without
    /// it, `tls(true)` fails at `connect()` time instead of failing to
    /// compile.
    pub fn tls(mut self, enabled: bool) -> Self {
        self.tls = enabled;
        self
    }

    /// A PEM file of trusted root certificate(s), replacing the platform
    /// trust store `tls(true)` verifies against by default. Meaningful
    /// only when `tls(true)`; set without it, `connect()` rejects the
    /// options (issue #488). An unreadable/unparseable file is a
    /// `connect()`-time error too.
    pub fn ca(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca = Some(path.into());
        self
    }

    /// Transparently compress values above [`Self::compression_threshold`]
    /// on `set` and decompress them on `get`/`get_bytes`
    /// (value compression). Off by default. Requires the `compression`
    /// feature (a default feature — disable it with `default-features =
    /// false` to opt out); without it, `compress(true)` fails at
    /// `connect()` time instead of failing to compile. **Every client
    /// that reads or writes a given set of keys must agree on this
    /// setting** — it is a per-keyspace format decision, not a
    /// per-client preference; take care before enabling
    /// this against an existing keyspace another client may still touch
    /// with `compress` off.
    pub fn compress(mut self, enabled: bool) -> Self {
        self.compress = enabled;
        self
    }

    /// Values shorter than this (in bytes) are never compressed — the
    /// per-value overhead of attempting it outweighs the savings. Only
    /// meaningful when [`Self::compress`] is enabled. Default 256.
    pub fn compression_threshold(mut self, bytes: usize) -> Self {
        self.compression_threshold = bytes;
        self
    }

    /// Let `set`/`delete` return as soon as the primary owner acks,
    /// letting replica legs finish in the background instead of waiting
    /// for them too (fire-and-forget replica writes). Off by default. Unlike
    /// [`Self::compress`], this is a pure latency/durability trade for
    /// this client's own writes — it carries no wire format and needs no
    /// agreement with other clients.
    pub fn fire_and_forget_replicas(mut self, enabled: bool) -> Self {
        self.fire_and_forget_replicas = enabled;
        self
    }

    /// On a clean miss (the key's first-reached owner reports it
    /// missing), probe the remaining owners before accepting that, and
    /// repair the primary in the background if one still has the value
    /// (read repair). Off by default. Costs extra reads only on
    /// the misses this actually applies to.
    pub fn read_repair(mut self, enabled: bool) -> Self {
        self.read_repair = enabled;
        self
    }

    /// How long, after a reconnect dial to an address fails, that address
    /// is treated as still down — a request routed to it during this
    /// window fails immediately with the original dial error instead of
    /// paying another full `CONNECT_DEADLINE` (5s) redialing an address
    /// that just proved unreachable. Default 1 second. Keep it well under
    /// the 30-second node-list refresh interval so a node that genuinely
    /// recovers isn't shut out for long.
    ///
    /// [`Duration::ZERO`] means "use the default", not "disable it" —
    /// this matches the Go SDK, where a zero-value `Config` (the
    /// `ReconnectCooldown` field simply left unset) can't distinguish
    /// "not specified" from "explicitly zero", so zero has to mean
    /// "default" there. To disable the cooldown entirely — every request
    /// that finds the address's connection dead pays its own full dial
    /// attempt instead of reusing a cached failure — call
    /// [`Self::disable_reconnect_cooldown`] instead (the Go SDK's
    /// equivalent is a negative `Config.ReconnectCooldown`).
    ///
    /// Values above 24 hours are rejected at
    /// [`NanocachedClient::connect`] time with [`Error::InvalidArgument`]
    /// (the deadline is computed as `Instant::now() + cooldown`, which
    /// panics on overflow for an extreme value such as `Duration::MAX`).
    pub fn reconnect_cooldown(mut self, duration: Duration) -> Self {
        self.reconnect_cooldown = ReconnectCooldown::Explicit(duration);
        self
    }

    /// Disables the per-address reconnect cooldown entirely: every
    /// request that finds an address's connection dead pays its own full
    /// dial attempt instead of reusing a cached failure. See
    /// [`Self::reconnect_cooldown`] for what the cooldown is; the Go
    /// SDK's equivalent of this method is a negative
    /// `Config.ReconnectCooldown`.
    pub fn disable_reconnect_cooldown(mut self) -> Self {
        self.reconnect_cooldown = ReconnectCooldown::Disabled;
        self
    }

    /// Hedged reads (issue #64). Off by default (`None`). A read normally
    /// starts at the key's primary owner and only moves on to the next
    /// owner when the primary *fails* — so one slow-but-alive node (a
    /// saturated host, a bad link) bounds every read that touches it at
    /// its own full round trip, and with `R` copies on `N` nodes that is
    /// roughly `R/N` of all reads. Setting this sends the same read to the
    /// next owner as well once the primary has gone silent for `duration`
    /// (and, if that owner is also silent for another `duration`, the one
    /// after it, and so on), and takes the first answer:
    ///
    /// - a hit from any owner is final;
    /// - a miss is final only from the primary — a replica's miss is
    ///   provisional (it may simply lack the copy), so the primary is
    ///   still waited for and hedging never turns a hit into a miss; it
    ///   is accepted only once every owner has answered or failed;
    /// - a connection-level failure (or any error but [`Error::WrongNode`])
    ///   hedges onward immediately, no wait;
    /// - [`Error::WrongNode`] propagates exactly as the normal read path's
    ///   does.
    ///
    /// Only takes effect once a ring is known and the key has at least two
    /// owners (`R >= 2`); otherwise the sequential path runs unchanged —
    /// with a single copy there is nobody to hedge to. Writes are
    /// unaffected: every copy must still be written, so a slow owner
    /// bounds writes to it regardless ([`Self::fire_and_forget_replicas`]
    /// moves only the replica legs off the caller's path). The losing leg
    /// of a hedge is never cancelled — dropping a request mid-write could
    /// leave the connection desynced for whatever is queued behind it —
    /// so it runs to completion detached, and [`NanocachedClient::close`]
    /// drains it exactly like a fire-and-forget replica write.
    ///
    /// `duration` must be positive and at most 365 days; anything else is
    /// rejected at
    /// [`NanocachedClient::connect`] time, the same as this crate's other
    /// invalid-argument checks.
    pub fn read_hedge_after(mut self, duration: Duration) -> Self {
        self.read_hedge_after = Some(duration);
        self
    }

    /// SDK proxy mode (issue #122). Off by default. Meaningful only when
    /// [`Self::addresses`] names discovery server(s): `connect()` fetches
    /// the proxy roster (`Q`, not the node roster `L`) from a discovery
    /// seed and lands on ONE proxy chosen at random — spreading a fleet of
    /// clients across the proxy tier — instead of joining every node
    /// individually. If the first address reached identifies as a cache
    /// node rather than a discovery server, `connect()` fails fast with
    /// [`Error::InvalidArgument`]: proxy mode needs discovery addresses.
    ///
    /// A proxy looks, on the wire, exactly like a single node that owns
    /// every key (`A` answers `On`/`OnT`, full `G`/`S`/`D`/`g`/`s`/`d`/`c`
    /// support, never `W`), so from here on this client runs in its
    /// existing single-connection mode: no ring view, no per-node
    /// connections, and — since there are no replicas to hedge a read
    /// to — `connect()` rejects [`Self::read_hedge_after`] if also set
    /// (issue #488);
    /// namespaces, `clear`/`clear_all`, compression, and keep-alive all
    /// work unchanged over the one connection. If the connection to the
    /// proxy is lost, the same proxy is redialed first (it may simply have
    /// restarted); only once that also fails does the client re-fetch the
    /// roster from discovery and swap onto another, randomly chosen,
    /// reachable proxy — reusing this crate's existing reconnect/refresh
    /// plumbing and `stats().refresh_failures` counter rather than a
    /// second one. A failed redial starts the
    /// [`Self::reconnect_cooldown`]; until it ends, requests fail with the
    /// same error without asking discovery again. `close()` is unchanged.
    pub fn via_proxy(mut self, enabled: bool) -> Self {
        self.via_proxy = enabled;
        self
    }

    /// How often each connection sends an internal keep-alive when
    /// otherwise idle (issue #27). Unset defers to the SDK default (half
    /// the server's 60s idle timeout). Read once per connection at connect.
    ///
    /// Must be positive and at most 24 hours; anything
    /// else is rejected at [`NanocachedClient::connect`] time with
    /// [`Error::InvalidArgument`]. A zero interval would turn the
    /// keep-alive task into a busy loop that pings continuously.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn keep_alive_interval(mut self, interval: Duration) -> Self {
        self.keep_alive_interval = Some(interval);
        self
    }

    /// Per-request round-trip deadline: a request that hasn't completed by
    /// then poisons its connection (a half-open server that accepts but
    /// never answers is indistinguishable from a slow one). Unset defers to
    /// the SDK default (30s). Read fresh on every request.
    ///
    /// Must be positive and at most 24 hours; anything
    /// else is rejected at [`NanocachedClient::connect`] time with
    /// [`Error::InvalidArgument`]. A zero timeout would fail every request.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }
}

struct Member {
    address: String,
    connection: Arc<Connection>,
}

/// What `write` should replay for a replica leg that ends up running
/// detached (fire-and-forget replica writes) — the synchronous path keeps using the
/// borrowed `op` closure unchanged; this only exists to let a background
/// `tokio::spawn` task own its own copy of the data, since `op` typically
/// borrows from the caller's stack frame (see `set`/`delete`).
#[derive(Clone, Copy)]
enum WriteBody<'a> {
    Set {
        value: &'a [u8],
        ttl_seconds: u64,
    },
    Delete,
    /// issue #825: the plain touch every non-primary owner is sent — by
    /// `touch` itself, and by `get_and_touch`, whose `G` form only the
    /// primary receives.
    Touch {
        ttl_seconds: Option<u64>,
    },
}

impl WriteBody<'_> {
    fn to_owned(self) -> OwnedWriteBody {
        match self {
            WriteBody::Set { value, ttl_seconds } => OwnedWriteBody::Set {
                value: value.to_vec(),
                ttl_seconds,
            },
            WriteBody::Delete => OwnedWriteBody::Delete,
            WriteBody::Touch { ttl_seconds } => OwnedWriteBody::Touch { ttl_seconds },
        }
    }
}

enum OwnedWriteBody {
    Set { value: Vec<u8>, ttl_seconds: u64 },
    Delete,
    Touch { ttl_seconds: Option<u64> },
}

/// What one `o` leg of a `set_many` pass left to do: the positions whose
/// primary did not store them (for the retry pass) and the positions a
/// replica refused with `W` (for the follow-up of issue #2308).
#[derive(Default)]
struct MultiSetLegOutcome {
    retry: Vec<usize>,
    refused: Vec<usize>,
}

/// The owners one key of one call has been sent to (issue #2308), shared
/// by every leg of the call, detached ones included: a follow-up claims an
/// added owner by inserting it here, so two replicas that both refused the
/// write do not both send it to the same owner.
type SentOwners = Arc<std::sync::Mutex<std::collections::HashSet<String>>>;

/// The primary's outcome for a detached replica leg's follow-up (issue
/// #2308): `Some(ok)` once the primary has answered. A sender dropped
/// before that (the call was cancelled) counts as a failed primary.
type PrimaryOutcome = tokio::sync::watch::Receiver<Option<bool>>;

/// A [`PrimaryOutcome`] for a fan-out that starts after its primary
/// answered.
fn primary_known(ok: bool) -> PrimaryOutcome {
    tokio::sync::watch::channel(Some(ok)).1
}

/// Waits for a [`PrimaryOutcome`]: `Some` only if the primary succeeded.
/// Bounded by the call itself: its future answers or is dropped. A
/// detached follow-up also stops at `close()` (issue #2342, see
/// [`NanocachedClient::settled_unless_closed`]), since a future kept
/// without being polled never answers.
async fn primary_succeeded(mut outcome: PrimaryOutcome) -> Option<()> {
    match outcome.wait_for(Option::is_some).await {
        Ok(known) => known.unwrap_or(false).then_some(()),
        Err(_) => None,
    }
}

/// How a batched write's call stands, for the follow-ups of its detached
/// replica legs (issues #2308 and #2343).
enum BatchProgress {
    Running,
    /// The call returned. The positions whose primary answered: for a
    /// set, those it stored; for a touch, those it touched or reported
    /// missing, plus (an expiring touch only) those whose reply was lost
    /// after the frame was written, which the other owners are expired
    /// for anyway.
    Finished(Arc<std::collections::HashSet<usize>>),
    /// The call was dropped before it returned.
    Cancelled,
}

/// The call a batched write's detached replica legs belong to (issues
/// #2308 and #2343). A leg that a node refused follows up only once the
/// call has returned, so its claim on an added owner sees what the retry
/// pass and the call's own follow-up sent, and only for the positions
/// whose primary answered: a key whose primary failed both passes was
/// not written, and following it up could land after the caller's own
/// retry. A call dropped before it returned (cancelled) follows nothing
/// up, as a cancelled single-key write does not: dropping this marks it
/// so, which reaches the detached legs without the caller's future being
/// polled again, and releases them, so none waits for ever. Since the
/// legs send only after the call returned, the call's own follow-up can
/// no longer be dropped half-way under them.
struct BatchCall(tokio::sync::watch::Sender<BatchProgress>);

impl Default for BatchCall {
    fn default() -> Self {
        Self(tokio::sync::watch::channel(BatchProgress::Running).0)
    }
}

impl Drop for BatchCall {
    fn drop(&mut self) {
        self.0.send_if_modified(|progress| {
            let running = matches!(progress, BatchProgress::Running);
            if running {
                *progress = BatchProgress::Cancelled;
            }
            running
        });
    }
}

impl BatchCall {
    /// Marks the call returned, with the positions whose primary
    /// answered.
    fn finish(&self, answered: std::collections::HashSet<usize>) {
        self.0
            .send_replace(BatchProgress::Finished(Arc::new(answered)));
    }

    /// Resolves (for [`NanocachedClient::settled_unless_closed`]) once the
    /// call has returned, to the positions whose primary answered, or to
    /// `None` once it was dropped before that.
    fn waiter(
        &self,
    ) -> impl std::future::Future<Output = Option<Arc<std::collections::HashSet<usize>>>> + Send + 'static
    {
        let mut progress = self.0.subscribe();
        async move {
            let progress = progress
                .wait_for(|progress| !matches!(progress, BatchProgress::Running))
                .await
                .ok()?;
            match &*progress {
                BatchProgress::Finished(answered) => Some(Arc::clone(answered)),
                _ => None,
            }
        }
    }
}

/// One key of a batched write a replica refused (issue #2308): what to
/// send and the owners the call already sent it to.
struct AddedOwnersItem {
    key: Arc<[u8]>,
    body: OwnedWriteBody,
    sent: SentOwners,
}

/// An added owner a follow-up claimed in the [`SentOwners`] of the keys it
/// sends it (issues #2308 and #2343). The claim keeps the call's other
/// legs from sending the same owner the write again, so it must not
/// outlive a send that never completed: dropped before [`Self::complete`]
/// (the caller dropped its future mid-send), it takes the owner back out,
/// and a detached leg of the same call that was refused as well still
/// reaches it. A completed send keeps the claim whatever it returned: a
/// follow-up is one round.
struct OwnerClaim {
    owner: String,
    sent: Vec<SentOwners>,
    completed: bool,
}

impl OwnerClaim {
    fn new(owner: String, sent: Vec<SentOwners>) -> Self {
        Self {
            owner,
            sent,
            completed: false,
        }
    }

    fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for OwnerClaim {
    fn drop(&mut self) {
        if !self.completed {
            for sent in &self.sent {
                sent.lock().unwrap().remove(&self.owner);
            }
        }
    }
}

struct BackgroundSlot {
    held: std::sync::Mutex<HeldSlot>,
    waiting: Arc<Semaphore>,
}

enum HeldSlot {
    Running(#[allow(dead_code)] OwnedSemaphorePermit),
    Waiting(#[allow(dead_code)] OwnedSemaphorePermit),
}

impl BackgroundSlot {
    fn park(&self) -> bool {
        let mut held = self.held.lock().unwrap();
        if let HeldSlot::Running(_) = *held {
            let Ok(waiting) = Arc::clone(&self.waiting).try_acquire_owned() else {
                return false;
            };
            *held = HeldSlot::Waiting(waiting);
        }
        true
    }
}

impl OwnedWriteBody {
    fn as_body(&self) -> WriteBody<'_> {
        match self {
            OwnedWriteBody::Set { value, ttl_seconds } => WriteBody::Set {
                value,
                ttl_seconds: *ttl_seconds,
            },
            OwnedWriteBody::Delete => WriteBody::Delete,
            OwnedWriteBody::Touch { ttl_seconds } => WriteBody::Touch {
                ttl_seconds: *ttl_seconds,
            },
        }
    }
}

/// One owner's key/`is_primary` membership across one
/// [`NanocachedClient::multi_set_pass`] call — see that method's own
/// doc comment for why a key can appear here with `is_primary` false:
/// the same node can be primary for one key in the batch and a replica
/// for another (issue #151). `keys`/`values` hold this owner's slice of
/// the pass's key/value bytes as `Arc<[u8]>` (issue #233) — a key at
/// replication R shows up in up to R owners' batches, so a plain
/// `Vec<u8>::clone()` per owner would deep-copy the same bytes up to R
/// times; cloning the `Arc` instead is just a refcount bump.
#[derive(Default)]
struct MultiSetOwnerBatch {
    indices: Vec<usize>,
    is_primary: Vec<bool>,
    keys: Vec<Arc<[u8]>>,
    values: Vec<Arc<[u8]>>,
}

struct LegProgress<'a> {
    indices: &'a [usize],
    is_primary: &'a [bool],
    accepted: std::sync::Mutex<Vec<bool>>,
}

impl<'a> LegProgress<'a> {
    fn new(indices: &'a [usize], is_primary: &'a [bool]) -> Self {
        Self {
            indices,
            is_primary,
            accepted: std::sync::Mutex::default(),
        }
    }

    /// Records the next chunk's answers and returns the primary-held
    /// positions among them.
    fn record(&self, entries: &[MultiEntry]) -> Vec<usize> {
        let mut accepted = self.accepted.lock().unwrap();
        let start = accepted.len();
        accepted.extend(
            entries
                .iter()
                .map(|entry| !matches!(entry, MultiEntry::WrongNode)),
        );
        (start..accepted.len())
            .filter(|&i| accepted[i] && self.is_primary[i])
            .map(|i| self.indices[i])
            .collect()
    }

    fn replicas_left_short(&self, primary_answered: impl Fn(usize) -> bool) -> usize {
        let accepted = self.accepted.lock().unwrap();
        (0..self.indices.len())
            .filter(|&i| {
                !self.is_primary[i]
                    && !accepted.get(i).is_some_and(|&accepted| accepted)
                    && primary_answered(self.indices[i])
            })
            .count()
    }
}

/// What one `set_many_bytes` call learns across its two `multi_set_pass`
/// passes. `acknowledged` records, per position, every owner (by name)
/// that answered `S` for it, so the retry pass sends a position only to
/// the owners that have not acknowledged it yet — a key whose primary
/// leg failed used to be re-sent to every owner after the refresh,
/// including a replica that had already stored it, which was duplicate
/// traffic and a chance to re-apply an older value over a newer
/// concurrent write. `primary_unreachable` holds the positions whose
/// primary leg's latest outcome was a connection failure rather than a
/// `W`; `primary_acknowledged` the positions whose primary stored them;
/// `primary_lost` those it may have stored although no answer said so.
/// Legs run concurrently, so everything sits behind one mutex (never held
/// across an await).
#[derive(Default)]
struct MultiSetTracker {
    inner: std::sync::Mutex<MultiSetTrackerInner>,
    call: BatchCall,
    writes: Arc<WriteCall>,
}

#[derive(Default)]
struct MultiSetTrackerInner {
    acknowledged: HashMap<usize, std::collections::HashSet<String>>,
    primary_unreachable: std::collections::HashSet<usize>,
    primary_acknowledged: std::collections::HashSet<usize>,
    primary_lost: std::collections::HashSet<usize>,
    last_primary_failure: Option<Error>,
    /// Issue #2308: every owner a pass sent each position to, and the
    /// positions a replica leg refused with `W`, for the follow-up after
    /// the passes.
    sent: HashMap<usize, SentOwners>,
    replica_refused: std::collections::BTreeSet<usize>,
}

impl MultiSetTracker {
    /// Issue #2343: the positions whose primary stored them, the only
    /// refused ones a follow-up sends (see [`BatchCall`]).
    fn primary_answered(&self) -> std::collections::HashSet<usize> {
        self.inner.lock().unwrap().primary_acknowledged.clone()
    }

    fn is_acknowledged(&self, idx: usize, owner: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .acknowledged
            .get(&idx)
            .is_some_and(|owners| owners.contains(owner))
    }
}

/// One (owner, form) sub-batch of a batched touch (issue #871): the keys
/// it carries and, per key, whether the owner is that key's primary. `get`
/// is the `G` form, used only for primary-held keys.
#[derive(Default)]
struct MultiTouchLeg {
    owner: String,
    get: bool,
    indices: Vec<usize>,
    is_primary: Vec<bool>,
    keys: Vec<Vec<u8>>,
}

/// How [`NanocachedClient::multi_touch_chunked`] failed (issue #941): the entries
/// of the chunks answered before it, the error, and `sent_end`, the
/// position (in the leg's key order) after the last chunk whose frame was
/// written. The positions from `entries.len()` to `sent_end` are the
/// failed chunk's; the ones from `sent_end` on were never sent.
struct MultiTouchChunkFailure {
    entries: Vec<MultiEntry>,
    error: Error,
    sent_end: usize,
}

/// What a batched touch's legs learn across its two passes; legs run
/// concurrently, so everything sits behind one mutex (never held across an
/// await).
#[derive(Default)]
struct MultiTouchState {
    inner: std::sync::Mutex<MultiTouchStateInner>,
    /// Shared with the state of the deferred replica fan-out, whose
    /// detached legs belong to the same call.
    call: Arc<BatchCall>,
    writes: Arc<WriteCall>,
}

#[derive(Default)]
struct MultiTouchStateInner {
    results: HashMap<usize, MultiEntry>,
    wrong_node: std::collections::HashSet<usize>,
    last_cause: Option<Error>,
    rejected: Option<Error>,
    /// Positions a `Some(0)` touch must not resend (issue #901): their
    /// primary leg failed after the frame was written, so the node may
    /// have expired them already. Never retried; reported as unresolved.
    lost: std::collections::HashSet<usize>,
    /// The owner whose primary-held leg answered each resolved position
    /// (issue #934): the one node the deferred replica fan-out of a
    /// `Some(0)` batch must not touch a second time.
    answered_by: HashMap<usize, String>,
    /// The owner whose primary-held leg lost its connection after the
    /// frame was written, for each `lost` position whose failure was that
    /// ([`NanocachedClient::lost_after_send`], issue #2054): the node may
    /// have expired it, so a `Some(0)` batch sends the position's other
    /// owners the plain touch anyway, once the passes are over. A position
    /// whose primary leg never left is not here (issue #2141): nothing
    /// was expired, and the resend the error invites must still find it.
    /// Like `lost`, never retried, so a later pass never changes it.
    lost_after_send: HashMap<usize, String>,
    /// Issue #2308: every owner each position was sent to, and the
    /// positions a replica leg refused with `W`, for the follow-up once
    /// the passes and the deferred fan-out are over.
    sent: HashMap<usize, SentOwners>,
    replica_refused: std::collections::BTreeSet<usize>,
}

impl MultiTouchState {
    /// Issue #2343: the positions whose primary touched them or reported
    /// them missing (not `W`, not `En`, not a failure), the only refused
    /// ones a follow-up sends (see [`BatchCall`]). An expiring touch's
    /// position whose primary lost the reply after the frame was written
    /// counts too: its other owners are expired anyway (issue #2054), and
    /// an added owner must not keep the value either.
    fn primary_answered(&self) -> std::collections::HashSet<usize> {
        let inner = self.inner.lock().unwrap();
        inner
            .answered_by
            .keys()
            .chain(inner.lost_after_send.keys())
            .copied()
            .collect()
    }
}

/// What one batched touch ended with, over its distinct keys: `answers[i]`
/// is the primary's answer for key `i`, `None` for an unresolved one;
/// `unresolved` the positions (ascending) that never got one; `wrong_node`
/// whether any of them last answered `W` rather than failing at the
/// connection level; `cause` the last primary-leg failure; `rejected` the
/// [`Error::ServerTooOld`] of a primary that predates `y`, if there was
/// one.
struct MultiTouchOutcome {
    answers: Vec<Option<MultiEntry>>,
    unresolved: Vec<usize>,
    wrong_node: bool,
    cause: Option<Error>,
    rejected: Option<Error>,
}

/// The error for a batch whose unresolved keys had no owner to ask at all.
fn no_owner_reachable() -> Error {
    Error::ConnectionLost("nanocached: no owner is reachable for these keys".to_string())
}

/// One hedged-read leg's outcome (hedged reads, issue #64): tagged with
/// `index` — its position in the owners list, 0 being the primary — so
/// `read_hedged` can tell a provisional replica miss (`index != 0`) apart
/// from the primary's own, final, miss.
struct HedgeOutcome {
    index: usize,
    result: Result<Option<Vec<u8>>>,
    /// The leg's task panicked (issue #1164): `result` is then an `Err`
    /// carrying the panic message, and `read_hedged` returns it as is
    /// instead of hedging onward — a panic is a bug to surface, not an
    /// owner to route around (the Java SDK rethrows an `Error` the same
    /// way, issue #1150).
    panicked: bool,
}

/// Issue #1164: makes sure a hedge leg always reports back. `read_hedged`
/// keeps its own sender alive until it returns, so `rx.recv()` never yields
/// `None` while a leg is outstanding: a leg that ended without sending —
/// its task panicked, or the runtime dropped it mid-flight — left the
/// reader waiting forever, with no timeout of its own once every owner was
/// in flight (and `resolve_hedge_losers` waits the same way). The guard
/// sends the outcome on the normal path (`send`) and, if it is dropped
/// unsent, an error outcome instead, so the reader is always woken.
struct HedgeLegGuard {
    tx: mpsc::UnboundedSender<HedgeOutcome>,
    index: usize,
    sent: bool,
    late: Arc<LateHedgeLeg>,
}

/// One hedge leg's share in `LateHedgeLegs`. `state` is 0 while the leg
/// runs, 1 once the hedge timer found it unanswered (it is then counted
/// against `node`), 2 when it has finished: the timer's compare-exchange
/// (under the counts' lock) and the finishing leg's swap make exactly one
/// of them responsible for the count, so no exit path of the read can leak
/// it. `detached` is the same for `LateHedgeLegs::detached`: 0 while the
/// leg runs attached to its read, 1 once the read returned and left it
/// running, 2 when it has finished.
struct LateHedgeLeg {
    state: std::sync::atomic::AtomicU8,
    detached: std::sync::atomic::AtomicU8,
    node: String,
    counts: Arc<LateHedgeLegs>,
}

/// Late hedge legs outstanding per node name (see `HEDGE_SUSPECT_LATE_LEGS`);
/// an entry exists only while it is positive. `total` is the sum, so a read
/// can skip the lock while no node has any. Adding a leg and releasing it
/// both take the lock, so a leg finishing at the very moment it is counted
/// is always released after it was added. `detached` counts the legs that
/// reads which have already returned left running, the number
/// `MAX_INFLIGHT_HEDGE_LOSER_LEGS` bounds.
struct LateHedgeLegs {
    legs: std::sync::Mutex<HashMap<String, usize>>,
    total: AtomicUsize,
    detached: AtomicUsize,
    /// Owners with at least this many late legs are tried last.
    threshold: usize,
}

impl LateHedgeLegs {
    fn new(threshold: usize) -> Arc<Self> {
        Arc::new(Self {
            legs: std::sync::Mutex::new(HashMap::new()),
            total: AtomicUsize::new(0),
            detached: AtomicUsize::new(0),
            threshold,
        })
    }

    fn new_leg(self: &Arc<Self>, node: String) -> Arc<LateHedgeLeg> {
        Arc::new(LateHedgeLeg {
            state: std::sync::atomic::AtomicU8::new(0),
            detached: std::sync::atomic::AtomicU8::new(0),
            node,
            counts: Arc::clone(self),
        })
    }

    /// Counts `leg` as left running by a read that returned, unless it has
    /// finished meanwhile.
    fn detach(&self, leg: &LateHedgeLeg) {
        if leg
            .detached
            .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.detached.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// `owners` with the ones that have stopped answering (at least
    /// `threshold` late legs outstanding) moved to the end, order otherwise
    /// kept. Returned unchanged when none, or all, of the owners are in that
    /// state: with no healthy owner to prefer there is nothing to reorder.
    fn demote(&self, owners: Vec<String>) -> Vec<String> {
        if self.total.load(Ordering::SeqCst) == 0 {
            return owners;
        }
        let silent: Vec<bool> = {
            let legs = self.legs.lock().unwrap_or_else(|e| e.into_inner());
            owners
                .iter()
                .map(|name| legs.get(name).copied().unwrap_or(0) >= self.threshold)
                .collect()
        };
        let silent_count = silent.iter().filter(|&&s| s).count();
        if silent_count == 0 || silent_count == owners.len() {
            return owners;
        }
        let mut ordered = Vec::with_capacity(owners.len());
        for want_silent in [false, true] {
            ordered.extend(
                owners
                    .iter()
                    .zip(&silent)
                    .filter(|(_, &s)| s == want_silent)
                    .map(|(name, _)| name.clone()),
            );
        }
        ordered
    }

    /// Counts `leg` as late, unless it has finished meanwhile.
    fn add(&self, leg: &LateHedgeLeg) {
        let mut legs = self.legs.lock().unwrap_or_else(|e| e.into_inner());
        if leg
            .state
            .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            *legs.entry(leg.node.clone()).or_insert(0) += 1;
            self.total.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Removes the count `add` made once the leg finished, however it
    /// finished.
    fn release(&self, node: &str) {
        let mut legs = self.legs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = legs.get_mut(node) {
            *count -= 1;
            if *count == 0 {
                legs.remove(node);
            }
            self.total.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl HedgeLegGuard {
    /// Releases this leg's late and detached counts, once: the leg has
    /// finished. Done before the outcome is sent, so a read woken by the
    /// outcome never finds the leg still running (see `HedgeReadLegs`).
    fn finish(&self) {
        if self.late.state.swap(2, Ordering::SeqCst) == 1 {
            self.late.counts.release(&self.late.node);
        }
        if self.late.detached.swap(2, Ordering::SeqCst) == 1 {
            self.late.counts.detached.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn send(mut self, result: Result<Option<Vec<u8>>>, panicked: bool) {
        self.finish();
        self.sent = true;
        let _ = self.tx.send(HedgeOutcome {
            index: self.index,
            result,
            panicked,
        });
    }
}

impl Drop for HedgeLegGuard {
    fn drop(&mut self) {
        self.finish();
        if !self.sent {
            // Dropped without a result and not by `catch_unwind`'s path
            // (that one sends): the task was cancelled, e.g. by the runtime
            // shutting down. An ordinary failure of this owner.
            let _ = self.tx.send(HedgeOutcome {
                index: self.index,
                result: Err(Error::ConnectionLost(
                    "nanocached: hedged read leg was cancelled before it answered".to_string(),
                )),
                panicked: false,
            });
        }
    }
}

/// The legs one `read_hedged` call has started. However the call ends —
/// with an answer, with an error return (`AlreadyClosed` from a later
/// `spawn_hedge_leg`), or with the caller dropping its future, e.g. a
/// `tokio::time::timeout` around `get`, also while `resolve_hedge_losers`
/// waits for the losers — dropping this counts every leg still running in
/// `LateHedgeLegs::detached` (issue #2079). Counting only once the read had
/// decided left the legs of cancelled reads running uncounted, so reads
/// kept detaching their losers past `MAX_INFLIGHT_HEDGE_LOSER_LEGS`. A leg
/// that has finished is skipped (`LateHedgeLegs::detach`).
struct HedgeReadLegs<'a> {
    counts: &'a LateHedgeLegs,
    legs: Vec<Arc<LateHedgeLeg>>,
}

impl Drop for HedgeReadLegs<'_> {
    fn drop(&mut self) {
        for leg in &self.legs {
            self.counts.detach(leg);
        }
    }
}

/// Runs `future`, turning a panic raised while polling it into `Err`
/// carrying the panic payload (the `FutureExt::catch_unwind` shape, without
/// pulling in futures-util's `std` feature for one adapter).
async fn catch_panic<F: std::future::Future>(
    future: F,
) -> std::result::Result<F::Output, Box<dyn std::any::Any + Send>> {
    let mut future = Box::pin(future);
    std::future::poll_fn(move |cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Ok(std::task::Poll::Ready(output)) => std::task::Poll::Ready(Ok(output)),
            Err(payload) => std::task::Poll::Ready(Err(payload)),
        }
    })
    .await
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Test hook (issue #1164): the hedge leg with this index (0 is the
/// primary) of a read of this key panics instead of querying its owner, so
/// a test can drive the "leg task panicked" path end to end. Keyed by key
/// because integration tests share fixed node names and run in parallel;
/// a test picks a key no other test reads. `ARMED` false (the default) is
/// inert — one atomic load per leg. Public-but-hidden purely as a test
/// hook, like the other statics above; integration tests cannot see
/// `cfg(test)` items.
#[doc(hidden)]
pub static PANIC_HEDGE_LEG_FOR: std::sync::Mutex<Option<(Vec<u8>, usize)>> =
    std::sync::Mutex::new(None);
#[doc(hidden)]
pub static PANIC_HEDGE_LEG_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

enum Target {
    Single {
        address: String,
        connection: Arc<Connection>,
    },
    Cluster {
        ring: HashRing,
        members: HashMap<String, Member>,
        replication: usize,
    },
}

struct Inner {
    state: Mutex<State>,
    dials: std::sync::Mutex<HashMap<String, SharedDial>>,
    /// Proxy mode: how many `reconnect_proxy` runs found no proxy to dial.
    /// `with_cluster_retry` compares it across an attempt to tell an
    /// attempt whose connection acquisition already failed over in vain
    /// (issue #1864) from one that lost a connection it had.
    proxy_failovers_failed: AtomicU64,
    refresh: std::sync::Mutex<RefreshState>,
    preferred_address: AtomicUsize,
    /// Per-address reconnect cooldown (see [`Options::reconnect_cooldown`]):
    /// the address of the most recently failed dial, and how long it
    /// stays "down" before another dial to it is attempted. Keyed by
    /// address, not slot — a cluster refresh can reassign a slot (node
    /// name) to a different address, but the address itself is what's
    /// actually unreachable.
    reconnect_cooldowns: Mutex<HashMap<String, (Instant, Error)>>,
    /// Resolved from `Options::reconnect_cooldown`: `None` means
    /// disabled.
    reconnect_cooldown: Option<Duration>,
    addresses: Vec<(String, u16)>,
    auth_secret: Option<String>,
    tls: Option<TlsConfig>,
    /// The address that answered `connect()` ("host:port") — every socket
    /// this client ever opens is counted against this one open-targets
    /// key, whichever node it actually dials (mirrors the TypeScript
    /// SDK's `this.url`).
    tracking_key: String,
    closed: AtomicBool,
    /// Set by `close()` right after `closed` (issue #2342): a detached
    /// replica follow-up still waiting for its primary's outcome (or a
    /// batch's call) stops at it and sends nothing. See
    /// [`NanocachedClient::settled_unless_closed`].
    closing: tokio::sync::watch::Sender<bool>,
    compress: bool,
    compression_threshold: usize,
    fire_and_forget_replicas: bool,
    /// Fire-and-forget replica writes: bounds in-flight background replica writes.
    /// Also close()'s drain primitive — acquiring every permit blocks
    /// until every currently in-flight background write has released
    /// its own, i.e. finished.
    background_replica_permits: Arc<Semaphore>,
    background_replica_cap: usize,
    waiting_follow_up_permits: Arc<Semaphore>,
    write_order: Arc<WriteOrder>,
    read_repair: bool,
    /// See [`Options::read_hedge_after`]. `None` means hedging is off.
    read_hedge_after: Option<Duration>,
    /// Hedged reads (issue #64): the losing leg of a hedge is left
    /// running to completion, detached — tracked here exactly like
    /// `background_replica_permits` tracks a fire-and-forget replica
    /// write, so `close()` can drain it the same way before teardown
    /// instead of leaving it dangling past the client's own lifetime.
    hedged_reads: Mutex<tokio::task::JoinSet<()>>,
    /// Cap for how many legs reads that returned may have left running
    /// (`LateHedgeLegs::detached`) before `read_hedged` stops detaching
    /// its own still-outstanding losers and instead awaits them
    /// synchronously (issue #276). Captured once from
    /// `MAX_INFLIGHT_HEDGE_LOSER_LEGS` at `connect`, mirroring
    /// `background_replica_cap`.
    hedge_loser_cap: usize,
    /// Late hedge legs per node (see `HEDGE_SUSPECT_LATE_LEGS`, captured
    /// once at `connect`).
    late_hedge: Arc<LateHedgeLegs>,
    stats: StatsCounters,
    /// SDK proxy mode (issue #122): see [`Options::via_proxy`]. When set,
    /// `target` is always `Target::Single` (a proxy is single-connection
    /// from the client's point of view), but `with_cluster_retry` treats a
    /// `ConnectionLost` from it differently than a genuine standalone
    /// node's — see `reconnect_proxy`.
    via_proxy: bool,
    /// Resolved once from [`Options::request_timeout`] (falling back to the
    /// `REQUEST_TIMEOUT_MS` static), then handed to every `Connection` this
    /// client opens — including the ones a later refresh/reconnect dials —
    /// so the per-request deadline is per-client, not a shared global.
    request_timeout: Duration,
    /// How long the node list may go without a re-fetch before an
    /// operation starts a refresh; starts at `NODE_LIST_STALE_AFTER_MS`.
    node_list_stale_after_ms: AtomicU64,
}

type SharedDial = tokio::sync::watch::Receiver<Option<Result<Arc<Connection>>>>;

struct RunningDial {
    inner: Arc<Inner>,
    slot_key: String,
}

impl Drop for RunningDial {
    fn drop(&mut self) {
        self.inner.lock_dials().remove(&self.slot_key);
    }
}

#[derive(Default)]
struct RefreshState {
    running: Option<RunningRefresh>,
    last_started: Option<Instant>,
    last_ended: Option<Instant>,
}

struct RunningRefresh {
    starts_at: Instant,
    ended: tokio::sync::watch::Receiver<()>,
}

struct RefreshTask {
    inner: Arc<Inner>,
    starts_at: Instant,
    _ended: tokio::sync::watch::Sender<()>,
}

impl RefreshState {
    fn join_or_register(
        &mut self,
        inner: &Arc<Inner>,
        wait: Duration,
    ) -> (tokio::sync::watch::Receiver<()>, Option<RefreshTask>) {
        if let Some(running) = &self.running {
            return (running.ended.clone(), None);
        }
        let starts_at = Instant::now() + wait;
        let (sender, ended) = tokio::sync::watch::channel(());
        self.running = Some(RunningRefresh {
            starts_at,
            ended: ended.clone(),
        });
        let task = RefreshTask {
            inner: Arc::clone(inner),
            starts_at,
            _ended: sender,
        };
        (ended, Some(task))
    }
}

struct AwaitedReplicaLeg<'a, F: Fn() -> usize> {
    inner: &'a Inner,
    short_if_cancelled: F,
    answered: bool,
}

impl<F: Fn() -> usize> AwaitedReplicaLeg<'_, F> {
    fn answered(mut self) {
        self.answered = true;
    }
}

impl<F: Fn() -> usize> Drop for AwaitedReplicaLeg<'_, F> {
    fn drop(&mut self) {
        if !self.answered {
            self.inner
                .stats
                .replica_write_failures
                .fetch_add((self.short_if_cancelled)() as u64, Ordering::Relaxed);
        }
    }
}

impl Drop for RefreshTask {
    fn drop(&mut self) {
        self.inner.lock_refresh().running = None;
    }
}

impl Inner {
    fn auth_secret_bytes(&self) -> Option<&[u8]> {
        self.auth_secret.as_deref().map(str::as_bytes)
    }

    fn stale_after(&self) -> Duration {
        Duration::from_millis(self.node_list_stale_after_ms.load(Ordering::SeqCst))
    }

    fn lock_dials(&self) -> std::sync::MutexGuard<'_, HashMap<String, SharedDial>> {
        self.dials.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock_refresh(&self) -> std::sync::MutexGuard<'_, RefreshState> {
        self.refresh.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn addresses_from_last_answered(&self) -> impl Iterator<Item = (usize, &(String, u16))> {
        let first = self.preferred_address.load(Ordering::SeqCst);
        let (before, from) = self.addresses.split_at(first);
        from.iter()
            .enumerate()
            .map(move |(offset, address)| (first + offset, address))
            .chain(before.iter().enumerate())
    }
}

struct State {
    target: Target,
    retiring: Vec<Arc<Connection>>,
    last_fetch: Instant,
}

fn close_all_connections(state: &State) {
    match &state.target {
        Target::Single { connection, .. } => connection.close(),
        Target::Cluster { members, .. } => {
            for member in members.values() {
                member.connection.close();
            }
        }
    }
    for connection in &state.retiring {
        connection.close();
    }
}

/// SDK proxy mode (issue #122, `Options::via_proxy`): walks `addresses`
/// exactly like the normal cluster path — the same seed iteration,
/// unreachable/`B`-busy skipping, and `connect_and_identify` call — but
/// asks each for the *proxy* roster (`Q`) instead of the node roster
/// (`L`), and lands on one proxy chosen at random rather than joining
/// every node. Kept as its own function (called only from `connect`, in
/// place of the node/cluster loop) rather than threaded through that
/// loop: the two shapes share only the seed-walking idea, not any actual
/// code — a `Cluster` target owns a whole ring and every member's
/// connection, while this always produces a plain `Target::Single`.
///
/// An address that identifies as a cache node is a hard error, not a
/// skip — `Options::via_proxy`'s own doc comment: proxy mode needs
/// discovery addresses, and the same misconfiguration would just repeat
/// at every other configured address too. An address whose roster is
/// empty, or none of whose proxies can be dialed, is skipped in favor of
/// the next seed exactly like an empty node roster is in the normal
/// path.
///
/// The returned tracking key is the discovery address that actually
/// served `Q` — not whichever proxy address ends up live — mirroring
/// `Target::Cluster`'s own convention (see `Member`'s doc comment): every
/// socket this client ever opens, this first one and every later
/// reconnect dial alike (same proxy or a freshly chosen one), is counted
/// against that one open-targets key.
async fn connect_via_proxy(
    addresses: &[(String, u16)],
    auth_secret: Option<&[u8]>,
    tls: Option<&TlsConfig>,
    transient_retries: &Arc<AtomicU64>,
    request_timeout: Duration,
) -> Result<(Target, String)> {
    let mut last_error: Option<Error> = None;

    for (host, port) in addresses {
        let key = format!("{host}:{port}");

        match connect_and_identify(
            host,
            *port,
            auth_secret,
            tls,
            CONNECT_DEADLINE,
            DiscoveryQuery::Proxies,
        )
        .await
        {
            Err(error) => {
                last_error = Some(error);
                continue;
            }
            Ok(Identified::Node { .. }) => {
                // The stream is simply dropped (closing the socket) — a
                // misconfiguration, not something another seed could fix
                // (every discovery replica would answer the same way a
                // single node does), so this fails fast instead of
                // skipping ahead, mirroring the non-proxy path's own
                // hard error for a node address that unexpectedly turns
                // out to be a discovery server.
                return Err(Error::InvalidArgument(format!(
                    "nanocached: via_proxy needs discovery server addresses, but {key} identifies \
                     as a cache node"
                )));
            }
            Ok(Identified::Cluster { .. }) => {
                // Cannot happen: this function always asks with
                // `DiscoveryQuery::Proxies`. Kept as a defensive error
                // rather than `unreachable!()`, matching this crate's
                // general stance on trusting a remote server's framing.
                return Err(Error::Protocol(format!(
                    "nanocached: discovery server at {key} answered a query this client never sent"
                )));
            }
            Ok(Identified::Proxies { proxies }) => {
                if proxies.is_empty() {
                    last_error = Some(Error::Protocol(format!(
                        "nanocached: no proxies registered with the discovery server at {key}"
                    )));
                    continue;
                }
                // The first roster is final, as in the other SDKs: when none
                // of its proxies is reachable, connect() fails here instead
                // of asking the next discovery seed, which lists the same
                // proxy tier.
                let Some((address, stream, tagged)) =
                    dial_random_proxy(&proxies, auth_secret, tls).await
                else {
                    return Err(Error::ConnectionLost(format!(
                        "nanocached: none of the {} proxy(es) registered with {key} are reachable",
                        proxies.len()
                    )));
                };
                let connection = Arc::new(Connection::new(
                    stream,
                    key.clone(),
                    tagged,
                    Arc::clone(transient_retries),
                    request_timeout,
                ));
                return Ok((
                    Target::Single {
                        address,
                        connection,
                    },
                    key,
                ));
            }
        }
    }

    Err(last_error.unwrap_or_else(|| {
        Error::ConnectionLost("nanocached: could not connect to any address".to_string())
    }))
}

/// Issue #461 (mirrors the Go SDK's `dedupeDiscoveredNodes`, issue
/// #389): drops repeated node names from discovery's raw list, first
/// occurrence winning — the same stance `HashRing::new` takes
/// (issue #461/#328), carried into this bootstrap's dial step.
/// Without this, a duplicated name in `nodes` gets dialed once per
/// occurrence (wasted connect work against the same node) and each
/// dial's outcome is installed into `members` via `HashMap::insert`,
/// which silently overwrites the earlier occurrence's entry — leaking
/// its `Connection` (never closed, since nothing but the overwritten
/// map slot referenced it) rather than merely being redundant.
fn dedupe_discovered_nodes(nodes: Vec<DiscoveredNode>) -> Vec<DiscoveredNode> {
    let mut seen = std::collections::HashSet::with_capacity(nodes.len());
    nodes
        .into_iter()
        .filter(|node| seen.insert(node.name.clone()))
        .collect()
}

/// Proxy mode (issue #122): tries `proxies` in random order — see
/// `shuffled_indices` for why this crate rolls its own tiny shuffle
/// rather than pulling in `rand` — and dials the first entry that
/// identifies as a cache node, exactly what a proxy looks like on the
/// wire (the module doc comment). `None` only once every entry has been
/// tried and failed (an unparseable address, a dial failure, or —
/// defensively — an address that turns out not to be a node at all).
async fn dial_random_proxy(
    proxies: &[DiscoveredNode],
    auth_secret: Option<&[u8]>,
    tls: Option<&TlsConfig>,
) -> Option<(String, Stream, bool)> {
    for index in shuffled_indices(proxies.len()) {
        let proxy = &proxies[index];
        let Ok((host, port)) = split_host_port(&proxy.address) else {
            continue;
        };
        if let Ok(Identified::Node { stream, tagged }) = connect_and_identify(
            &host,
            port,
            auth_secret,
            tls,
            CONNECT_DEADLINE,
            DiscoveryQuery::Nodes,
        )
        .await
        {
            return Some((proxy.address.clone(), stream, tagged));
        }
    }
    None
}

/// A Fisher-Yates shuffle of `0..n`, using this module's own
/// dependency-free `random_u64` (proxy mode, issue #122) — picking which
/// proxy a client lands on has no security requirement, only "spread a
/// fleet of clients across proxies" (the spec this shipped against), so
/// pulling in the `rand` crate for it would be pure overhead this
/// otherwise-minimal-dependency crate doesn't need (mirrors why `tls`/
/// `compression` stay behind optional features instead of always-on
/// dependencies).
fn shuffled_indices(n: usize) -> Vec<usize> {
    let mut indices: Vec<usize> = (0..n).collect();
    for i in (1..n).rev() {
        let j = (random_u64() % (i as u64 + 1)) as usize;
        indices.swap(i, j);
    }
    indices
}

/// A small, non-cryptographic source of randomness for `shuffled_indices`
/// (proxy mode, issue #122): seeded from the current time's nanoseconds,
/// a per-process atomic counter (so two calls within the same nanosecond
/// still diverge), and this stack frame's own address (ASLR entropy),
/// mixed with `splitmix64`. Good enough to keep a fleet of fresh clients
/// from all piling onto the same proxy — not a security boundary, so
/// nothing here needs to resist prediction.
fn random_u64() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(0);
    let stack_entropy = &counter as *const u64 as u64;
    splitmix64(nanos ^ counter.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ stack_entropy)
}

/// The SplitMix64 mixing step (public domain; Vigna's `splitmix64.c`) —
/// spreads `random_u64`'s not-very-random inputs into a well-distributed
/// output.
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A cheaply cloneable handle; all clones share one set of connections.
#[derive(Clone)]
pub struct NanocachedClient {
    inner: Arc<Inner>,
    keepalive: Option<Arc<tokio::task::JoinHandle<()>>>,
}

/// Which pass of a batched read `multi_get_pass` runs, and over which keys.
enum MultiGetPass {
    /// Every key, over the node list the client has.
    First,
    /// The indices the first pass left unresolved, over the refreshed list.
    AfterRefresh(Vec<usize>),
}

/// What one `multi_get_pass` left unresolved: the indices whose owner
/// answered a per-key `W`, the indices whose every owner was
/// unreachable, and the last connection-level error seen (`None` when
/// there was none).
#[derive(Default)]
struct MultiGetOutcome {
    wrong_node: Vec<usize>,
    unreachable: Vec<usize>,
    last_error: Option<Error>,
}

/// One owner group's result inside `multi_get_pass` — see
/// `run_multi_get_leg`.
struct MultiGetLeg {
    wrong_node: Vec<usize>,
    hits: Vec<(String, Vec<u8>)>,
    /// The indices the group never resolved because of a connection-level
    /// failure; empty when `error` is `None`.
    moved: Vec<usize>,
    error: Option<Error>,
}

impl NanocachedClient {
    pub async fn connect(options: Options) -> Result<Self> {
        if options.addresses.is_empty() {
            return Err(Error::InvalidArgument(
                "nanocached: connect() needs a non-empty addresses list".to_string(),
            ));
        }
        // Duration options are validated up front (issue #1186): a zero
        // keep-alive interval spins the keep-alive task, a zero request
        // timeout fails every request, and an extreme value overflows
        // `Instant::now() + cooldown` and panics.
        if let Some(duration) = options.read_hedge_after {
            check_duration_bound("read_hedge_after", duration, true, MAX_READ_HEDGE_AFTER)?;
        }
        if let Some(duration) = options.keep_alive_interval {
            check_duration_option("keep_alive_interval", duration, true)?;
        }
        if let Some(duration) = options.request_timeout {
            check_duration_option("request_timeout", duration, true)?;
        }
        // `reconnect_cooldown(ZERO)` keeps meaning "use the default".
        if let ReconnectCooldown::Explicit(duration) = options.reconnect_cooldown {
            check_duration_option("reconnect_cooldown", duration, false)?;
        }
        // Issue #488: an option that can have no effect in this
        // configuration is a misconfiguration, not something to ignore
        // quietly.
        if options.via_proxy && options.read_hedge_after.is_some() {
            return Err(Error::InvalidArgument(
                "nanocached: read_hedge_after has no effect with via_proxy (a proxy connection has no replicas to hedge to); unset one of them".to_string(),
            ));
        }
        if options.ca.is_some() && !options.tls {
            return Err(Error::InvalidArgument(
                "nanocached: ca is only used when tls(true); enable tls or unset ca".to_string(),
            ));
        }

        let tls = resolve_tls(options.tls, options.ca.as_deref()).await?;
        let compress = resolve_compression(options.compress)?;
        let auth_secret = options.auth_secret.as_deref().map(str::as_bytes);
        let reconnect_cooldown = options.reconnect_cooldown.resolve();
        // Resolved once and handed to every connection this client opens
        // (bootstrap, proxy, and later refresh/reconnect dials), so the
        // per-request deadline is per-client rather than a shared global a
        // concurrent test could shorten — see `Inner::request_timeout`.
        let request_timeout = options.request_timeout.unwrap_or_else(|| {
            Duration::from_millis(REQUEST_TIMEOUT_MS.load(std::sync::atomic::Ordering::SeqCst))
        });

        let mut last_error: Option<Error> = None;
        let mut target: Option<Target> = None;
        let mut tracking_key = String::new();
        // Bootstrap tolerance (issue #67): a member installed without a
        // live connection (see below) gets its reconnect cooldown armed
        // here, at the same instant it's installed, so a request routed
        // to it right after connect() returns fails immediately with the
        // dial error instead of re-paying a doomed `CONNECT_DEADLINE` —
        // exactly the cooldown a mid-life redial failure would leave
        // behind. Folded into `Inner::reconnect_cooldowns` once it exists.
        let mut initial_cooldowns: HashMap<String, (Instant, Error)> = HashMap::new();
        // Retryable-error status `R` (issue #125): one counter, shared
        // (the same `Arc`, never re-created) with every connection this
        // client will ever open, initial ones included — see
        // `Connection::new`'s `transient_retries` parameter and
        // `StatsCounters::transient_retries`'s own doc comment.
        let transient_retries = Arc::new(AtomicU64::new(0));

        if options.via_proxy {
            // SDK proxy mode (issue #122): a wholly different connect
            // shape — fetch the proxy roster (`Q`) rather than the node
            // roster (`L`) and land on one proxy, not join every node —
            // so it gets its own function entirely rather than being
            // threaded through the node/cluster loop below. See
            // `connect_via_proxy`'s own doc comment.
            let (proxy_target, key) = connect_via_proxy(
                &options.addresses,
                auth_secret,
                tls.as_ref(),
                &transient_retries,
                request_timeout,
            )
            .await?;
            target = Some(proxy_target);
            tracking_key = key;
        } else {
            // Walk the addresses until one yields a working target; an
            // address that is unreachable, warming up (`B`, discovery HA), or
            // knows no live nodes is skipped — the next replica may do
            // better.
            for (host, port) in &options.addresses {
                let key = format!("{host}:{port}");

                // Only meaningful for a single explicit target: with an
                // addresses list, another client instance legitimately
                // holding connections to the same address makes this
                // heuristic false-positive (issue #12).
                if options.addresses.len() == 1 && open_targets::has_open(&key) {
                    eprintln!(
                    "nanocached: connect() called for {key} while a previous connection to it is \
                     still open — was close() forgotten?"
                );
                }

                match connect_and_identify(
                    host,
                    *port,
                    auth_secret,
                    tls.as_ref(),
                    CONNECT_DEADLINE,
                    DiscoveryQuery::Nodes,
                )
                .await
                {
                    Err(error) => last_error = Some(error),
                    Ok(Identified::Node { stream, tagged }) => {
                        if options.addresses.len() > 1 {
                            let remaining = options.addresses.len() - 1;
                            eprintln!(
                            "nanocached: {key} is a cache node, so this client is pinned to that \
                             single server — the {remaining} remaining address(es) will not be \
                             used. Point addresses at discovery servers for cluster routing and \
                             failover."
                        );
                        }
                        target = Some(Target::Single {
                            address: key.clone(),
                            connection: Arc::new(Connection::new(
                                stream,
                                key.clone(),
                                tagged,
                                Arc::clone(&transient_retries),
                                request_timeout,
                            )),
                        });
                        tracking_key = key;
                        break;
                    }
                    Ok(Identified::Cluster { nodes, replication }) => {
                        if nodes.is_empty() {
                            last_error = Some(Error::Protocol(format!(
                            "nanocached: no live nodes registered with the discovery server at {key}"
                        )));
                            continue;
                        }

                        // Issue #461: drop repeated node names before
                        // dialing anything, first occurrence winning — see
                        // `dedupe_discovered_nodes`.
                        let nodes = dedupe_discovered_nodes(nodes);

                        // Dials every listed node concurrently (issue #67):
                        // polling the dials together instead of one after
                        // another keeps bootstrap's worst-case latency at
                        // about one `CONNECT_DEADLINE` per
                        // `MAX_CONCURRENT_DIALS` nodes, not `nodes.len()` of
                        // them in sequence. `buffered` keeps at most that
                        // many in flight and yields outcomes in node order,
                        // exactly as `join_all` did.
                        use futures_util::StreamExt;
                        let outcomes = futures_util::stream::iter(nodes.iter())
                            .map(|node| async {
                                let (node_host, node_port) = split_host_port(&node.address)
                                    .map_err(NodeDialFailure::Other)?;
                                connect_and_identify_node(
                                    &node_host,
                                    node_port,
                                    auth_secret,
                                    tls.as_ref(),
                                    CONNECT_DEADLINE,
                                )
                                .await
                            })
                            .buffered(MAX_CONCURRENT_DIALS.load(Ordering::SeqCst).max(1))
                            .collect::<Vec<_>>()
                            .await;

                        let mut members = HashMap::new();
                        let mut reachable = 0usize;
                        let mut dial_last_error: Option<Error> = None;

                        for (node, outcome) in nodes.iter().zip(outcomes) {
                            // A listed address that identifies as something
                            // other than a cache node (its IP reused by a
                            // discovery or proxy process; every dial here
                            // uses `DiscoveryQuery::Nodes`, so `Proxies` is
                            // only reachable that way) is the dial's failure
                            // like an unreachable one: the same lost
                            // connection a redial gives it, so one such
                            // address cannot keep every new client from
                            // starting. Nothing was written to it.
                            // What `connect()` returns when nothing is
                            // reachable stays the protocol error it was for
                            // this answer; the cooldown entry carries the
                            // lost connection.
                            let mut connect_error: Option<Error> = None;
                            let outcome = match outcome {
                                Ok(Identified::Cluster { .. }) | Ok(Identified::Proxies { .. }) => {
                                    connect_error = Some(Error::Protocol(format!(
                                        "nanocached: discovery server returned a non-node address: {}",
                                        node.address
                                    )));
                                    Err(Error::ConnectionLost(format!(
                                        "nanocached: {} does not identify as a cache node",
                                        node.address
                                    )))
                                }
                                Ok(Identified::Node { stream, tagged }) => Ok((stream, tagged)),
                                // Issue #1821: a node that answers the handshake
                                // with something that is no reply to `A` (an
                                // HTTP server on a reused address) is the same
                                // lost connection `open_node_stream` makes of
                                // it on a redial; `connect()` still returns the
                                // protocol error if nothing is reachable.
                                Err(NodeDialFailure::Other(Error::Protocol(message)))
                                    if message == crate::identify::UNEXPECTED_A_REPLY =>
                                {
                                    connect_error = Some(Error::Protocol(message.clone()));
                                    Err(Error::ConnectionLost(message))
                                }
                                Err(
                                    NodeDialFailure::InvalidList(error)
                                    | NodeDialFailure::Other(error @ Error::DiscoveryBusy),
                                ) => {
                                    connect_error = Some(error);
                                    Err(Error::ConnectionLost(format!(
                                        "nanocached: {} does not identify as a cache node",
                                        node.address
                                    )))
                                }
                                Err(NodeDialFailure::Other(error)) => Err(error),
                            };
                            match outcome {
                                Ok((stream, tagged)) => {
                                    members.insert(
                                        node.name.clone(),
                                        Member {
                                            address: node.address.clone(),
                                            connection: Arc::new(Connection::new(
                                                stream,
                                                key.clone(),
                                                tagged,
                                                Arc::clone(&transient_retries),
                                                request_timeout,
                                            )),
                                        },
                                    );
                                    reachable += 1;
                                }
                                Err(error) => {
                                    // Issue #67: a node discovery still lists
                                    // but that can't be reached — typically
                                    // one that just died and hasn't been
                                    // evicted yet (a window of seconds) — is
                                    // installed as a member without a live
                                    // connection (the same `Connection::dead()`
                                    // placeholder a newly-discovered node gets
                                    // in `refresh_node_list`) rather than
                                    // failing `connect()` outright. It stays in
                                    // the ring, so a request for one of its
                                    // keys fails over per request exactly as
                                    // it would after a mid-life death, and the
                                    // reconnect cooldown armed here means the
                                    // very first such request doesn't even pay
                                    // for a doomed redial.
                                    if let Some(cooldown) = reconnect_cooldown {
                                        initial_cooldowns.insert(
                                            node.address.clone(),
                                            (Instant::now() + cooldown, error.clone()),
                                        );
                                    }
                                    members.insert(
                                        node.name.clone(),
                                        Member {
                                            address: node.address.clone(),
                                            connection: Arc::new(Connection::dead()),
                                        },
                                    );
                                    dial_last_error = Some(connect_error.unwrap_or(error));
                                }
                            }
                        }

                        if reachable == 0 {
                            // No listed node was reachable at all: nothing to
                            // route to, so connect() itself fails, with the
                            // last dial error — matching steady-state
                            // behavior, where a node that never comes back is
                            // eventually indistinguishable from one that was
                            // never there.
                            return Err(dial_last_error.unwrap_or_else(|| {
                                Error::ConnectionLost(
                                    "nanocached: could not connect to any address".to_string(),
                                )
                            }));
                        }

                        target = Some(Target::Cluster {
                            ring: HashRing::new(
                                nodes.iter().map(|node| node.name.clone()).collect(),
                            ),
                            members,
                            replication,
                        });
                        tracking_key = key;
                        break;
                    }
                    // Unreachable in practice — this loop always dials with
                    // `DiscoveryQuery::Nodes`, which never yields `Proxies` —
                    // but the match must stay exhaustive over `Identified`.
                    // `Options::via_proxy` connects via `connect_via_proxy`
                    // instead, never reaching this loop at all.
                    Ok(Identified::Proxies { .. }) => {
                        last_error = Some(Error::Protocol(format!(
                        "nanocached: discovery server at {key} answered a query this client never sent"
                    )));
                    }
                }
            }
        }

        let Some(target) = target else {
            return Err(last_error.unwrap_or_else(|| {
                Error::ConnectionLost("nanocached: could not connect to any address".to_string())
            }));
        };

        let preferred_address = options
            .addresses
            .iter()
            .position(|(host, port)| format!("{host}:{port}") == tracking_key)
            .unwrap_or(0);

        let background_replica_cap = MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES.load(Ordering::SeqCst);
        let hedge_loser_cap = MAX_INFLIGHT_HEDGE_LOSER_LEGS.load(Ordering::SeqCst);
        let hedge_suspect_late_legs = HEDGE_SUSPECT_LATE_LEGS.load(Ordering::SeqCst);
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                target,
                retiring: Vec::new(),
                last_fetch: Instant::now(),
            }),
            dials: std::sync::Mutex::new(HashMap::new()),
            proxy_failovers_failed: AtomicU64::new(0),
            refresh: std::sync::Mutex::new(RefreshState::default()),
            preferred_address: AtomicUsize::new(preferred_address),
            reconnect_cooldowns: Mutex::new(initial_cooldowns),
            reconnect_cooldown,
            addresses: options.addresses,
            auth_secret: options.auth_secret,
            tls,
            tracking_key,
            closed: AtomicBool::new(false),
            closing: tokio::sync::watch::channel(false).0,
            compress,
            compression_threshold: options.compression_threshold,
            fire_and_forget_replicas: options.fire_and_forget_replicas,
            background_replica_permits: Arc::new(Semaphore::new(background_replica_cap)),
            background_replica_cap,
            waiting_follow_up_permits: Arc::new(Semaphore::new(MAX_WAITING_FOLLOW_UPS)),
            write_order: Arc::default(),
            read_repair: options.read_repair,
            read_hedge_after: options.read_hedge_after,
            hedged_reads: Mutex::new(tokio::task::JoinSet::new()),
            hedge_loser_cap,
            late_hedge: LateHedgeLegs::new(hedge_suspect_late_legs),
            stats: StatsCounters {
                replica_write_failures: AtomicU64::new(0),
                read_repair_failures: AtomicU64::new(0),
                refresh_failures: AtomicU64::new(0),
                // The exact same `Arc` every connection created above
                // (initial dials) already shares — not a fresh counter —
                // so retries that happened before `Inner` even existed
                // still show up in `stats()`.
                transient_retries,
            },
            via_proxy: options.via_proxy,
            request_timeout,
            node_list_stale_after_ms: AtomicU64::new(NODE_LIST_STALE_AFTER_MS),
        });

        // Keep-alive is always on, with an internal interval (issue #27):
        // half the server's 60s idle timeout. Each tick pings every
        // connection idle for at least half an interval (issue #1894), so a
        // healthy connection goes at most 1.5 intervals (45s) without
        // traffic — 15s short of the server's cutoff, far more than this
        // loop's sleep drift. A per-client `Options::keep_alive_interval`
        // wins; otherwise the `KEEPALIVE_INTERVAL_MS` static supplies the
        // default. Read once per connect. (The per-client override is why
        // tests no longer need to mutate the shared static — which, read on
        // connect while the suite runs concurrently, could perturb an
        // unrelated test.)
        let interval = options.keep_alive_interval.unwrap_or_else(|| {
            Duration::from_millis(KEEPALIVE_INTERVAL_MS.load(std::sync::atomic::Ordering::SeqCst))
        });
        // Safety net for a client dropped without `close()` (issue #325):
        // this task holds only a `Weak<Inner>`, never a strong one. If
        // every `NanocachedClient` handle (the original plus every clone)
        // is dropped without ever calling `close()`, `inner.closed` never
        // becomes true and nothing else would tell this loop to stop — a
        // strong `Arc<Inner>` here would keep `Inner` (and every
        // connection it owns) alive forever, so `Connection::drop`'s own
        // safety net could never fire either. With a `Weak`, the last
        // strong `Arc<Inner>` dropping (i.e. the last client handle) is
        // enough on its own: `Inner` drops immediately, its connections
        // drop with it, and this task simply fails its next `upgrade()`
        // and exits.
        let keepalive = Some({
            let weak_inner = Arc::downgrade(&inner);
            Arc::new(tokio::spawn(async move {
                // One task per connection's ping, not awaited by this
                // loop: pings run concurrently, and a half-open node whose
                // ping blocks until the request timeout no longer holds the
                // others back — pinged in turn (or just joined each round),
                // the healthy nodes' next ping slid out to about 60s idle,
                // the server's idle limit. Owned by this task, so closing
                // the client (which aborts it) aborts them too.
                let mut pings = tokio::task::JoinSet::<()>::new();
                loop {
                    tokio::time::sleep(interval).await;
                    let inner = match weak_inner.upgrade() {
                        Some(inner) => inner,
                        // Every client handle was dropped without close()
                        // (issue #325) — nothing left to keep alive.
                        None => return,
                    };
                    if inner.closed.load(Ordering::SeqCst) {
                        return;
                    }
                    let connections: Vec<Arc<Connection>> = {
                        let state = inner.state.lock().await;
                        match &state.target {
                            Target::Single { connection, .. } => vec![Arc::clone(connection)],
                            Target::Cluster { members, .. } => members
                                .values()
                                .map(|member| Arc::clone(&member.connection))
                                .collect(),
                        }
                    };
                    // Reap pings that have finished; the rest are still
                    // waiting on their node.
                    while pings.try_join_next().is_some() {}
                    for connection in connections {
                        // Issue #1894: skip only a connection used within
                        // the last half interval. Skipping every one idle
                        // for less than a full interval left a connection
                        // used just after a tick unpinged until almost two
                        // intervals — the server's 60s idle limit — so any
                        // tick drift let the server close it.
                        if connection.is_closed() || connection.idle() < interval / 2 {
                            continue; // dead ones stay lazy; busy ones don't need a ping
                        }
                        // The previous ping on this connection is still
                        // outstanding (a hung node): don't stack another.
                        let Some(ping) = connection.begin_keepalive_ping() else {
                            continue;
                        };
                        pings.spawn(async move {
                            // Released when this task ends, however it ends.
                            let _ping = ping;
                            // Any parseable reply proves liveness — `N`, or
                            // `W` from a non-owner — and resets the idle
                            // timer. Always the default namespace: the
                            // keep-alive key is reserved wire-wide, not
                            // per-namespace.
                            let _ = connection.get(DEFAULT_NAMESPACE, KEEPALIVE_KEY).await;
                        });
                    }
                }
            }))
        });

        Ok(Self { inner, keepalive })
    }

    /// How many nodes hold each key (client-side replication) — 1 against a single node.
    pub async fn replication(&self) -> usize {
        match &self.inner.state.lock().await.target {
            Target::Single { .. } => 1,
            Target::Cluster { replication, .. } => *replication,
        }
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::SeqCst)
    }

    /// A snapshot of counters for failures this SDK swallows by design
    /// (client-side replication / fire-and-forget replica writes / read repair) — lets operators detect silently degrading
    /// replication or a stuck node-list refresh.
    pub fn stats(&self) -> Stats {
        Stats {
            replica_write_failures: self
                .inner
                .stats
                .replica_write_failures
                .load(Ordering::Relaxed),
            read_repair_failures: self
                .inner
                .stats
                .read_repair_failures
                .load(Ordering::Relaxed),
            refresh_failures: self.inner.stats.refresh_failures.load(Ordering::Relaxed),
            transient_retries: self.inner.stats.transient_retries.load(Ordering::Relaxed),
        }
    }

    /// Idempotent — but a second call warns (stderr), since it's usually
    /// a sign the caller lost track of this instance's lifecycle.
    ///
    /// Returns only after every in-flight background replica write has
    /// finished and the connections are torn down (fire-and-forget replica writes as
    /// amended by issue #47 item 3 — the drain contract every SDK now
    /// shares); async since then, which is what lets it actually await
    /// that drain instead of handing teardown to a detached task.
    ///
    /// Dropped before it returns (a `tokio::time::timeout` around it), it
    /// closes the connections at once: the writes still in flight fail
    /// and are counted in `stats().replica_write_failures`.
    pub async fn close(&self) {
        if self.inner.closed.swap(true, Ordering::SeqCst) {
            eprintln!("nanocached: close() called again on an already-closed client");
            return;
        }
        // Issue #2342: before the drain below, so a detached follow-up
        // waiting for a primary that only closing the connections would
        // fail stops waiting instead of holding its permit.
        self.inner.closing.send_replace(true);
        if let Some(keepalive) = &self.keepalive {
            keepalive.abort();
        }

        let (draining, drain_ended) = tokio::sync::oneshot::channel::<()>();
        let inner = Arc::clone(&self.inner);
        // Close every connection now rather than waiting for the last
        // `NanocachedClient` clone (and so `Inner`) to drop, both to
        // release the sockets promptly and to keep open_targets accurate
        // (see Connection::close).
        let teardown = tokio::spawn(async move {
            let _ = drain_ended.await;
            close_all_connections(&*inner.state.lock().await);
        });

        // Every in-flight background write holds one permit and releases
        // it on completion, so acquiring all of them waits until every
        // one has finished — bounded by background_replica_cap, so this
        // is a short wait in practice. Skipped entirely when nothing is
        // in flight (the common case).
        if self.inner.background_replica_permits.available_permits()
            < self.inner.background_replica_cap
        {
            let _ = Arc::clone(&self.inner.background_replica_permits)
                .acquire_many_owned(self.inner.background_replica_cap as u32)
                .await;
        }
        let _ = self
            .inner
            .waiting_follow_up_permits
            .acquire_many(MAX_WAITING_FOLLOW_UPS as u32)
            .await;

        // Hedged reads (issue #64): the losing leg of a hedge is left
        // running to completion rather than cancelled (see
        // Options::read_hedge_after), so close() must not return while
        // one is still in flight — drained here exactly like the
        // fire-and-forget replica writes above.
        {
            let mut hedged = self.inner.hedged_reads.lock().await;
            while hedged.join_next().await.is_some() {}
        }

        drop(draining);
        let _ = teardown.await;
    }

    /// Number of hedge legs currently tracked in `hedged_reads` — finished
    /// legs still awaiting their next reap (see `spawn_hedge_leg`, issue
    /// #180) as well as ones genuinely in flight. Public-but-hidden purely
    /// as a test hook to observe that the JoinSet stays bounded instead of
    /// growing for the client's lifetime.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub async fn hedged_reads_len(&self) -> usize {
        self.inner.hedged_reads.lock().await.len()
    }

    /// Late hedge legs currently counted, summed over every node (see
    /// `HEDGE_SUSPECT_LATE_LEGS`). Public-but-hidden purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn late_hedge_legs_total(&self) -> usize {
        self.inner.late_hedge.total.load(Ordering::SeqCst)
    }

    /// How many detached replica legs hold a background slot, and how many
    /// a waiting one. Public-but-hidden purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn background_slots_for_test(&self) -> (usize, usize) {
        (
            self.inner.background_replica_cap
                - self.inner.background_replica_permits.available_permits(),
            MAX_WAITING_FOLLOW_UPS - self.inner.waiting_follow_up_permits.available_permits(),
        )
    }

    /// Takes every free background slot until the result is dropped, so
    /// replica legs are awaited. Public-but-hidden purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn take_background_slots_for_test(&self) -> impl Drop {
        Arc::clone(&self.inner.background_replica_permits)
            .try_acquire_many_owned(self.inner.background_replica_cap as u32)
            .unwrap()
    }

    /// Hedge legs left running by reads that have returned and not yet
    /// finished — what `MAX_INFLIGHT_HEDGE_LOSER_LEGS` bounds.
    /// Public-but-hidden purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn detached_hedge_legs(&self) -> usize {
        self.inner.late_hedge.detached.load(Ordering::SeqCst)
    }

    /// Late hedge legs currently counted for `node`. Public-but-hidden
    /// purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn late_hedge_legs_of(&self, node: &str) -> usize {
        let legs = self
            .inner
            .late_hedge
            .legs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        legs.get(node).copied().unwrap_or(0)
    }

    /// Sets the late-leg count for `node`, as if that many legs had gone
    /// unanswered. Public-but-hidden purely as a test hook; a count set
    /// here is not released by any leg, so a test sets it back to zero.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn set_late_hedge_legs_for_test(&self, node: &str, count: usize) {
        let late = &self.inner.late_hedge;
        let mut legs = late.legs.lock().unwrap_or_else(|e| e.into_inner());
        let before = legs.get(node).copied().unwrap_or(0);
        if count == 0 {
            legs.remove(node);
        } else {
            legs.insert(node.to_string(), count);
        }
        if count >= before {
            late.total.fetch_add(count - before, Ordering::SeqCst);
        } else {
            late.total.fetch_sub(before - count, Ordering::SeqCst);
        }
    }

    /// The order a hedged read would try `owners` in right now. Public-but-
    /// hidden purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn hedge_order_for_test(&self, owners: Vec<String>) -> Vec<String> {
        self.inner.late_hedge.demote(owners)
    }

    /// Sets how long the node list may go without a re-fetch before an
    /// operation on this client refreshes it first (30 s by default).
    /// Public-but-hidden purely as a test hook; it affects this client only.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn set_node_list_stale_after_ms_for_test(&self, ms: u64) {
        self.inner
            .node_list_stale_after_ms
            .store(ms, Ordering::SeqCst);
    }

    /// Begins a write of `key` in the default namespace that is answered at
    /// once, and returns whether a leg of it to the named node would still
    /// be sent. Public-but-hidden purely as a test hook.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub fn answered_write_for_test(&self, key: &[u8]) -> impl Fn(&str) -> bool {
        let call = self.begin_write(DEFAULT_NAMESPACE, &[key]);
        call.settle(true);
        move |node| call.sending_to(node)
    }

    /// Runs a forced node-list refresh, as a failed operation does (with
    /// the usual single-flight and minimum interval). Public-but-hidden
    /// purely as a test hook (issue #2332).
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub async fn force_refresh_for_test(&self) {
        self.force_refresh().await;
    }

    /// Number of per-address reconnect-cooldown entries currently held
    /// (issue #296). Public-but-hidden purely as a test hook to observe
    /// that a departed proxy's entry does not linger forever after a
    /// proxy-mode failover swaps the pinned address.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub async fn reconnect_cooldowns_len(&self) -> usize {
        self.inner.reconnect_cooldowns.lock().await.len()
    }

    /// The member names currently installed for a cluster target — empty
    /// for `Target::Single`. Public-but-hidden purely as a test hook
    /// (issue #461) to confirm a duplicated discovery-listed node name
    /// collapses to exactly one membership entry (rather than the second
    /// occurrence's dial silently overwriting the first's live
    /// `Connection` via `HashMap::insert`, leaking it) after `connect()`.
    #[cfg(feature = "__test_hooks")]
    #[doc(hidden)]
    pub async fn member_names(&self) -> Vec<String> {
        let state = self.inner.state.lock().await;
        match &state.target {
            Target::Cluster { members, .. } => members.keys().cloned().collect(),
            Target::Single { .. } => Vec::new(),
        }
    }

    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<String>> {
        match self.get_bytes(key).await? {
            Some(bytes) => Ok(Some(decode_utf8_value(bytes)?)),
            None => Ok(None),
        }
    }

    /// Transparently decompresses when `compress` is enabled
    /// (value compression). With `read_repair`, a clean miss probes the
    /// remaining owners before being accepted as final (read repair).
    pub async fn get_bytes(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.get_bytes_in(DEFAULT_NAMESPACE, key).await
    }

    /// The shared implementation behind [`Self::get_bytes`] and
    /// [`Namespace::get_bytes`] (Namespaces, issue #105) — the latter is
    /// nothing but this, called with its own namespace instead of
    /// [`DEFAULT_NAMESPACE`]; no networking is duplicated between them.
    async fn get_bytes_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
    ) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_operation().await?;
        let value = self.read_raw_with_repair(namespace, key).await?;
        match value {
            Some(bytes) if self.inner.compress => {
                Ok(Some(crate::compression::decompress_value(&bytes)?))
            }
            other => Ok(other),
        }
    }

    /// The raw-wire-bytes read shared by [`Self::get_bytes_in`] and
    /// [`Self::get_with_token_in`] (compare-and-set, issue #141): the
    /// cluster-retried primary read, falling back to read repair on a
    /// clean miss exactly as `get_bytes_in` always has. Returns the bytes
    /// exactly as they came off the wire — the compression marker byte
    /// still attached when `compress` is enabled — since that is what
    /// `get_with_token_in` must hash (see `cas.rs`'s module doc comment
    /// for why hashing the *decompressed* value would never match the
    /// server's own digest).
    async fn read_raw_with_repair(&self, namespace: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>> {
        let started = Instant::now();
        let after_refresh = AtomicBool::new(false);
        let (mut value, asked_first) = self
            .with_cluster_retry(|| {
                self.read(namespace, key, after_refresh.swap(true, Ordering::Relaxed))
            })
            .await?;
        if value.is_none() && self.inner.read_repair {
            let clustered = matches!(self.inner.state.lock().await.target, Target::Cluster { .. });
            if clustered {
                let recheck_after = started
                    .elapsed()
                    .clamp(READ_REPAIR_RECHECK_MIN, READ_REPAIR_RECHECK_MAX);
                value = self
                    .try_read_repair(namespace, key, &asked_first, recheck_after)
                    .await;
            }
        }
        Ok(value)
    }

    /// Compare-and-set (CAS, issue #141): like [`Self::get_bytes`], but
    /// also returns a [`CasToken`] — the digest of the value's exact wire
    /// bytes — for use with [`Self::replace`]/[`Self::delete_if_matches`].
    /// Computed from the raw bytes *before* this client's own
    /// decompression step when `compress` is enabled, so the token always
    /// matches what the server itself would compute (the server never
    /// decompresses); hashing the decompressed value instead would
    /// silently never match. There is no extra wire round trip — the
    /// digest is derived client-side from the same `get` response
    /// [`Self::get_bytes`] already reads.
    pub async fn get_with_token(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<(Vec<u8>, CasToken)>> {
        self.get_with_token_in(DEFAULT_NAMESPACE, key).await
    }

    /// The shared implementation behind [`Self::get_with_token`] and
    /// [`Namespace::get_with_token`] (Namespaces, issue #105).
    async fn get_with_token_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
    ) -> Result<Option<(Vec<u8>, CasToken)>> {
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_operation().await?;
        let raw = self.read_raw_with_repair(namespace, key).await?;
        match raw {
            Some(raw) => {
                let token = CasToken::from(content_digest(&raw));
                let value = if self.inner.compress {
                    crate::compression::decompress_value(&raw)?
                } else {
                    raw
                };
                Ok(Some((value, token)))
            }
            None => Ok(None),
        }
    }

    /// Read repair: probes the remaining owners of `(namespace, key)` —
    /// every owner but `asked_first`, the node the read that missed took for
    /// the primary — in rank order, for a value. The
    /// first one that has it wins: its value is returned, and that same
    /// value repairs the true primary in the background (bounded by, and
    /// drained through, the fire-and-forget replica permits — see below)
    /// with `READ_REPAIR_TTL`, unless it is the primary that has it (a
    /// refresh during the read promoted it). Every failure along the
    /// way (connection lost, WrongNode, another miss) is swallowed;
    /// nothing here may turn an already-accepted miss into an error. A
    /// failed repair write is counted in `stats().read_repair_failures`.
    ///
    /// The repair is not written straight away (#2004). The background
    /// task first waits `recheck_after` (the primary read's round trip,
    /// clamped), then re-probes the primary, which must still answer a
    /// clean miss, and then the replica that hit, which must still return
    /// the same bytes. Only then is the repair written; any other outcome
    /// (a hit or a different value, `W`, an error, `close()` meanwhile)
    /// skips it without counting a failure. A delete that raced the read
    /// has by then reached the replica, so its value is not written back.
    async fn try_read_repair(
        &self,
        namespace: &[u8],
        key: &[u8],
        asked_first: &str,
        recheck_after: Duration,
    ) -> Option<Vec<u8>> {
        let owners = {
            let state = self.inner.state.lock().await;
            Self::owner_names(&state, namespace, key)
        };

        for name in owners.iter().filter(|name| *name != asked_first) {
            let probe =
                |connection: Arc<Connection>| async move { connection.get(namespace, key).await };
            let Ok(Some(value)) = self.apply_reconnecting(Some(name), &probe).await else {
                continue;
            };

            if let Some(primary) = owners.first().filter(|primary| *primary != name) {
                // Bounded and tracked exactly like a fire-and-forget replica
                // write (see `write`): the background repair holds one
                // `background_replica_permits` permit until it finishes, so
                // `close()`'s drain waits for it and no more than
                // `background_replica_cap` run at once. Past the cap the
                // repair for this miss is simply skipped — it's opportunistic
                // (read repair), so a later miss repairs the key instead, and it
                // must never add latency or unbounded task growth to the read
                // path it rides on. The `closed` re-check after acquiring the
                // permit closes the same teardown race the replica path guards
                // against (issue #47 item 3).
                if let Ok(permit) =
                    Arc::clone(&self.inner.background_replica_permits).try_acquire_owned()
                {
                    if !self.inner.closed.load(Ordering::SeqCst) {
                        let client = self.clone();
                        let primary = primary.clone();
                        let replica = name.clone();
                        let owned_namespace: Arc<[u8]> = Arc::from(namespace.to_vec());
                        let owned_key: Arc<[u8]> = Arc::from(key.to_vec());
                        let owned_value: Arc<[u8]> = Arc::from(value.clone());
                        tokio::spawn(async move {
                            let _permit = permit; // held until this task finishes
                            tokio::time::sleep(recheck_after).await;
                            if client.inner.closed.load(Ordering::SeqCst) {
                                return;
                            }
                            let probe = |connection: Arc<Connection>| {
                                let namespace = Arc::clone(&owned_namespace);
                                let key = Arc::clone(&owned_key);
                                async move { connection.get(&namespace, &key).await }
                            };
                            // The replica is re-probed last: a racing
                            // delete reaches it last.
                            if !matches!(
                                client.apply_reconnecting(Some(&primary), &probe).await,
                                Ok(None)
                            ) {
                                return;
                            }
                            match client.apply_reconnecting(Some(&replica), &probe).await {
                                Ok(Some(again)) if again[..] == owned_value[..] => {}
                                _ => return,
                            }
                            let op = move |connection: Arc<Connection>| {
                                let namespace = Arc::clone(&owned_namespace);
                                let key = Arc::clone(&owned_key);
                                let value = Arc::clone(&owned_value);
                                async move {
                                    connection
                                        .cas_set(
                                            &namespace,
                                            &key,
                                            &value,
                                            CasCondition::Absent,
                                            READ_REPAIR_TTL,
                                        )
                                        .await
                                }
                            };
                            if let Err(error) =
                                client.resend_only_if_unsent(Some(&primary), &op).await
                            {
                                client
                                    .inner
                                    .stats
                                    .read_repair_failures
                                    .fetch_add(1, Ordering::Relaxed);
                                if matches!(error, Error::WrongNode) {
                                    client.force_refresh().await;
                                }
                            }
                        });
                    }
                }
            }
            return Some(value);
        }
        None
    }

    /// `ttl_seconds == 0` means no expiry. Transparently compresses
    /// values at or above `compression_threshold` when `compress` is
    /// enabled (value compression).
    pub async fn set(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<()> {
        self.set_in(DEFAULT_NAMESPACE, key, value, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::set`] and
    /// [`Namespace::set`] (Namespaces, issue #105).
    async fn set_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<()> {
        let key = key.as_ref();
        let value = value.as_ref();
        // Sized against the raw value, before compression, like
        // `set_many` and the other SDKs: the budget bounds what the
        // caller hands in, so it does not depend on how well a value
        // happens to compress.
        validate_key_and_value(namespace, key, value)?;
        let owned_compressed;
        let value: &[u8] = if self.inner.compress {
            owned_compressed =
                crate::compression::compress_value(value, self.inner.compression_threshold);
            &owned_compressed
        } else {
            value
        };
        self.before_operation().await?;
        let call = self.begin_write(namespace, &[key]);
        let result = self
            .with_cluster_retry(|| {
                self.write(
                    &call,
                    namespace,
                    key,
                    WriteBody::Set { value, ttl_seconds },
                    |connection| {
                        let call = &call;
                        async move {
                            let admit = || call.sending_to(&call.primary());
                            connection
                                .set(namespace, key, value, ttl_seconds, Some(&admit))
                                .await
                        }
                    },
                )
            })
            .await;
        call.settle(result.is_ok());
        result
    }

    /// Returns whether the key existed before this call.
    ///
    /// In a cluster the other owners are sent the delete only after the
    /// primary has answered, as for `touch` with `Some(0)` (issue #934):
    /// a primary that could not be reached or answered `W` is rerouted
    /// with no replica deleted yet, so the reroute's answer is not a
    /// `false` from a replica this call had already emptied. When the
    /// primary still cannot be reached after that retry, the other owners
    /// are sent the delete before [`Error::ConnectionLost`] is returned.
    pub async fn delete(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        self.delete_in(DEFAULT_NAMESPACE, key).await
    }

    /// The shared implementation behind [`Self::delete`] and
    /// [`Namespace::delete`] (Namespaces, issue #105).
    async fn delete_in(&self, namespace: &[u8], key: impl AsRef<[u8]>) -> Result<bool> {
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_operation().await?;
        let call = self.begin_write(namespace, &[key]);
        let result = self
            .with_cluster_retry(|| {
                self.write(&call, namespace, key, WriteBody::Delete, |connection| {
                    let call = &call;
                    async move {
                        let admit = || call.sending_to(&call.primary());
                        connection.delete(namespace, key, Some(&admit)).await
                    }
                })
            })
            .await;
        // Issue #2005: a primary that is dead but still listed (until
        // discovery's liveness timeout) fails the retry after the forced
        // refresh too, so the primary-first fan-out in `write` never sent
        // the other owners theirs. A read falling back to them would then
        // return the deleted value, and one of them would be promoted with
        // it. A delete is safe to apply at any time, so they get it now,
        // before the error is raised; the caller still gets the error, so
        // the `bool` keeps meaning what the primary answered. A `W` or any
        // other error leaves them alone, as before.
        let lost_primary = matches!(&result, Err(Error::ConnectionLost(_)));
        call.settle(result.is_ok() || lost_primary);
        if lost_primary {
            self.write_other_owners_after_lost_primary(&call, namespace, key, WriteBody::Delete)
                .await;
        }
        result
    }

    /// The other owners' legs of a delete whose primary leg finally failed
    /// with a connection error, or of an expiring touch whose primary's
    /// reply was lost after the send (issues #2005, #2054, #2141): every
    /// owner in the ring in force now but the node the last attempt was
    /// sent to, skipped by name since a refresh may have dropped it and
    /// promoted an owner that must be sent the write too, each
    /// sent `op` through a plain reconnecting call, all at once. The legs
    /// are awaited even with `fire_and_forget_replicas`, so they have been
    /// answered when the caller gets the primary's error; a failed leg
    /// counts in `replica_write_failures`. A single node or proxy has no
    /// other owners, so nothing is sent there.
    async fn write_other_owners_after_lost_primary(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        body: WriteBody<'_>,
    ) {
        let primary = call.primary();
        let mut owners: Vec<String> = {
            let state = self.inner.state.lock().await;
            Self::owner_names(&state, namespace, key)
        };
        owners.retain(|name| *name != primary);
        let refused = futures_util::future::join_all(
            owners
                .iter()
                .map(|name| self.await_replica_leg(call, name, namespace, key, &body, || true)),
        )
        .await
        .contains(&true);
        // Issues #2308 and #2332, as for every replica leg.
        if refused {
            let sent: SentOwners = Arc::new(std::sync::Mutex::new(
                owners.into_iter().chain([primary]).collect(),
            ));
            self.send_to_added_owners(call, None, namespace, key, &sent, &body)
                .await;
        }
    }

    // ── touch (issue #825) ───────────────────────────────────────────

    /// Replaces the TTL of an existing entry in place, without rewriting
    /// its value (issue #825), and returns whether the key existed:
    /// `false` for a missing or expired key, which a touch never creates.
    /// `ttl_seconds` is counted from the moment the node receives the
    /// request and has no default: `None` removes the TTL, `Some(0)`
    /// expires the entry at once (the opposite of [`Self::set`], where 0
    /// means no expiry).
    ///
    /// Unlike `incr` and the compare-and-set family a touch is idempotent,
    /// so a request whose reply was lost is retried like
    /// `get`/`set`/`delete` are, never returned as
    /// [`Error::ConnectionLost`] — with one exception (issue #901):
    /// `Some(0)` expires the entry, so a resend after the node already
    /// applied it would answer `false` for a key that existed. That call
    /// is retried only when its request was never sent (a wrong-node
    /// answer, a failed dial, a connection that was already dead), and a
    /// reply lost after the send returns [`Error::ConnectionLost`], as
    /// `incr` does. In a cluster it goes to every owner, like a `set`, and
    /// the primary's answer is returned; with `Some(0)` the other owners
    /// are sent theirs only after the primary has answered (issue #934),
    /// outside the order a pipelined connection otherwise gives a key's
    /// operations; when the primary's reply is lost after the send, they
    /// are sent theirs anyway before [`Error::ConnectionLost`] is
    /// returned. A primary still unreachable after the retry was never
    /// sent the touch, so no other owner is either, and a resend once
    /// discovery has dropped the primary still finds the key. Returns
    /// [`Error::ServerTooOld`] against a node that predates the command.
    pub async fn touch(&self, key: impl AsRef<[u8]>, ttl_seconds: Option<u64>) -> Result<bool> {
        self.touch_in(DEFAULT_NAMESPACE, key, ttl_seconds).await
    }

    /// The shared implementation behind [`Self::touch`] and
    /// [`Namespace::touch`].
    async fn touch_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
        ttl_seconds: Option<u64>,
    ) -> Result<bool> {
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_touch(ttl_seconds).await?;
        let call = self.begin_touch(namespace, &[key], ttl_seconds);
        let result = self
            .with_cluster_retry_undowngraded(|| {
                self.write(
                    &call,
                    namespace,
                    key,
                    WriteBody::Touch { ttl_seconds },
                    |connection| {
                        let call = &call;
                        async move {
                            let admit = || call.sending_to(&call.primary());
                            connection
                                .touch(namespace, key, ttl_seconds, Some(&admit))
                                .await
                        }
                    },
                )
            })
            .await;
        call.settle(result.is_ok());
        if ttl_seconds == Some(0) && result.as_ref().is_err_and(Self::lost_after_send) {
            self.expire_on_other_owners(&call, namespace, key).await;
        }
        result.map_err(Self::downgrade_sent_error)
    }

    /// Issue #2054: an expiring touch (`Some(0)`) sends the other owners
    /// theirs only after the primary has answered (issue #934). When the
    /// primary's reply is lost after the frame was written instead
    /// ([`Self::lost_after_send`], which is not resent), the primary may
    /// have expired the key and they were never sent it: a read falling
    /// back to them returned the value the caller expired, and one of them
    /// was promoted with it once discovery dropped the primary. They are
    /// sent the plain `t … 0` now, as a failed delete's other owners are
    /// (issue #2005), before the caller gets the error.
    ///
    /// A primary leg that never left (a primary dead but still listed,
    /// whose dial fails on the retry after the forced refresh too) leaves
    /// them alone (issue #2141): nothing was expired, and the resend the
    /// `ConnectionLost` invites must still find the value on them once
    /// discovery has dropped the primary. A `W` or any other error leaves
    /// them alone too.
    async fn expire_on_other_owners(&self, call: &Arc<WriteCall>, namespace: &[u8], key: &[u8]) {
        self.write_other_owners_after_lost_primary(
            call,
            namespace,
            key,
            WriteBody::Touch {
                ttl_seconds: Some(0),
            },
        )
        .await;
    }

    /// Reads a value and replaces its TTL in one step (issue #825);
    /// `None` on a miss, which creates nothing. See [`Self::touch`] for
    /// `ttl_seconds`. Decoded as strict UTF-8, like [`Self::get`].
    ///
    /// A read that writes: it goes to the key's primary like a write (one
    /// refresh and retry on a wrong-node answer or a connection failure;
    /// no hedging, and no fallback to a replica on a miss) and the other
    /// owners are sent the plain touch, so a replica is never the only
    /// owner touched. It counts as a read on the primary, which makes the
    /// entry the most recently used.
    ///
    /// With `Some(0)` a reply lost after the request was sent returns
    /// [`Error::ConnectionLost`] instead of being resent (issue #901): the
    /// node may have expired the entry and consumed its value, and a
    /// resend would report a miss. The other owners are sent the plain
    /// touch only after the primary has answered (issue #934), so a
    /// primary that could not be reached or answered `W` is rerouted with
    /// no replica touched yet. If the primary's reply was lost after the
    /// send, the other owners are sent the plain touch before
    /// [`Error::ConnectionLost`] is returned; a primary still unreachable
    /// after that retry was never sent the touch, so no other owner is
    /// either, and a resend once discovery has dropped the primary still
    /// returns the value.
    pub async fn get_and_touch(
        &self,
        key: impl AsRef<[u8]>,
        ttl_seconds: Option<u64>,
    ) -> Result<Option<String>> {
        match self.get_and_touch_bytes(key, ttl_seconds).await? {
            Some(bytes) => Ok(Some(decode_utf8_value(bytes)?)),
            None => Ok(None),
        }
    }

    /// The raw-bytes companion to [`Self::get_and_touch`]: no decoding.
    /// Transparently decompresses when `compress` is enabled.
    pub async fn get_and_touch_bytes(
        &self,
        key: impl AsRef<[u8]>,
        ttl_seconds: Option<u64>,
    ) -> Result<Option<Vec<u8>>> {
        self.get_and_touch_bytes_in(DEFAULT_NAMESPACE, key, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::get_and_touch_bytes`] and
    /// [`Namespace::get_and_touch_bytes`].
    async fn get_and_touch_bytes_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
        ttl_seconds: Option<u64>,
    ) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_touch(ttl_seconds).await?;
        let call = self.begin_touch(namespace, &[key], ttl_seconds);
        // `WriteBody::Touch`: only the primary's op asks for the value; a
        // replica is sent the plain touch (it has no value to return, and
        // `G` there would only move the value over the wire for nothing).
        let result = self
            .with_cluster_retry_undowngraded(|| {
                self.write(
                    &call,
                    namespace,
                    key,
                    WriteBody::Touch { ttl_seconds },
                    |connection| {
                        let call = &call;
                        async move {
                            let admit = || call.sending_to(&call.primary());
                            connection
                                .get_and_touch(namespace, key, ttl_seconds, Some(&admit))
                                .await
                        }
                    },
                )
            })
            .await;
        call.settle(result.is_ok());
        if ttl_seconds == Some(0) && result.as_ref().is_err_and(Self::lost_after_send) {
            self.expire_on_other_owners(&call, namespace, key).await;
        }
        let raw = result.map_err(Self::downgrade_sent_error)?;
        match raw {
            Some(bytes) if self.inner.compress => {
                Ok(Some(crate::compression::decompress_value(&bytes)?))
            }
            other => Ok(other),
        }
    }

    // ── batched touch (issue #871) ───────────────────────────────────

    /// Batched [`Self::touch`] (issue #871): replaces the TTL of every key
    /// in `keys` in place, one round trip per involved node, and returns
    /// each key's outcome — `true` if it existed, `false` for a missing or
    /// expired key, which a touch never creates. `keys` must be non-empty;
    /// a key given more than once is touched once. `ttl_seconds` is one
    /// TTL for the whole batch and means what it means for
    /// [`Self::touch`]: `None` removes it, `Some(0)` expires the keys at
    /// once.
    ///
    /// Like `touch` it is idempotent, so a request whose reply was lost is
    /// retried — except with `Some(0)`, where a primary whose connection
    /// fails after the frame was written is not resent (issue #901): the
    /// call returns that connection error, every other key having been
    /// touched. In a cluster it goes to every owner of a key, the
    /// primary's answer being the key's; with `Some(0)` the primaries are
    /// asked first, on both passes, and the other owners are sent one
    /// plain fan-out afterwards for the keys a primary answered (issue
    /// #934), outside the order a pipelined connection otherwise gives a
    /// key's operations, and for the keys whose primary's reply was lost
    /// after the send, before that error is returned; a key whose primary
    /// was never sent the touch is sent to no other owner. A replica's
    /// failure or `W` is
    /// counted in `stats().replica_write_failures` and never fails the
    /// batch. Larger batches are transparently split into more than one
    /// `y` sub-frame per node (400 keys each at most). If some keys'
    /// primaries are still wrong-node after one bounded refresh-and-retry
    /// this returns a plain [`Error::WrongNode`], and a key whose primary
    /// could not be reached on both passes returns that connection error —
    /// every other key was still touched, and since a touch is idempotent
    /// the whole batch may simply be sent again, so nothing partial is
    /// attached. [`Error::ServerTooOld`] against a node that predates the
    /// command.
    pub async fn touch_many<K: AsRef<str>>(
        &self,
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, bool>> {
        self.touch_many_in(DEFAULT_NAMESPACE, keys, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::touch_many`] and
    /// [`Namespace::touch_many`].
    async fn touch_many_in<K: AsRef<str>>(
        &self,
        namespace: &[u8],
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, bool>> {
        let (distinct, key_bytes) = Self::prepare_touch_batch(namespace, keys)?;
        self.before_touch(ttl_seconds).await?;
        let outcome = self
            .multi_touch(namespace, &key_bytes, ttl_seconds, false)
            .await;
        if !outcome.unresolved.is_empty() {
            if let Some(rejected) = outcome.rejected {
                return Err(rejected);
            }
            if outcome.wrong_node {
                return Err(Error::WrongNode);
            }
            return Err(outcome.cause.unwrap_or_else(no_owner_reachable));
        }
        Ok(distinct
            .into_iter()
            .zip(outcome.answers)
            .map(|(key, answer)| (key, matches!(answer, Some(MultiEntry::Stored))))
            .collect())
    }

    /// Batched [`Self::get_and_touch`] (issue #871): reads the values of
    /// `keys` and replaces their TTL in one step, one round trip per
    /// involved node. A miss is absent from the result, creates nothing
    /// and is not an error. See [`Self::touch_many`] for `ttl_seconds`.
    /// Decoded as strict UTF-8, like [`Self::get_many`].
    ///
    /// A read that writes, as `get_and_touch` is: each key goes to its
    /// primary in the `G` form, with no hedging and no fallback to a
    /// replica on a miss, and its other owners are sent the plain touch,
    /// so a replica is never the only owner touched. It counts as a read
    /// on the primary, which makes the entries the most recently used. A
    /// value the node had no room for in its reply (16 MiB per frame) is
    /// left out and left untouched, so it reads as a miss here.
    ///
    /// Failures follow [`Self::get_many`]: keys still wrong-node after one
    /// bounded refresh-and-retry return [`Error::PartialWrongNodeText`],
    /// and keys whose primary was unreachable on both passes return
    /// [`Error::PartialConnectionLostText`] (the bare connection error
    /// when nothing resolved), each carrying the keys that did resolve.
    /// Unlike `get_many` a key is not tried on its next owner when its
    /// primary is down — a replica's answer would leave the primary
    /// untouched. With `Some(0)` a primary whose connection fails after
    /// the frame was written is not resent (issue #901): it may have
    /// expired and consumed its values already, so those keys fail at
    /// once with [`Error::PartialConnectionLostText`] instead of reading
    /// as misses. Against a node that predates `y` it returns
    /// [`Error::ServerTooOld`] — in a cluster, when other primaries had
    /// already answered, [`Error::PartialServerTooOldText`] carrying their
    /// hits (with `Some(0)` those values are consumed and would otherwise
    /// be lost).
    ///
    /// Decoding follows [`Self::get_many`] — one value that is not valid
    /// UTF-8 (or, with `compress`, fails to decompress) fails the whole
    /// call with [`Error::InvalidUtf8`] (or [`Error::Decompression`]) —
    /// except with `Some(0)`. By then every hit has already expired on
    /// all its owners, so an error would lose every value the call
    /// consumed: such a value is left out instead, as the `Partial*`
    /// errors leave it out of their maps, and the rest are returned.
    pub async fn get_many_and_touch<K: AsRef<str>>(
        &self,
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, String>> {
        self.get_many_and_touch_in(DEFAULT_NAMESPACE, keys, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::get_many_and_touch`] and
    /// [`Namespace::get_many_and_touch`].
    async fn get_many_and_touch_in<K: AsRef<str>>(
        &self,
        namespace: &[u8],
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, String>> {
        match self
            .get_many_and_touch_bytes_in(namespace, keys, ttl_seconds)
            .await
        {
            // `Some(0)` consumed every hit: an undecodable one must not
            // take the others down with it (see `decode_partial`).
            Ok(raw) if ttl_seconds == Some(0) => Ok(decode_partial(raw)),
            Ok(raw) => decode_many(raw),
            Err(Error::PartialWrongNode(partial)) => {
                Err(Error::PartialWrongNodeText(decode_partial(partial)))
            }
            Err(Error::PartialServerTooOld(partial)) => {
                Err(Error::PartialServerTooOldText(decode_partial(partial)))
            }
            Err(Error::PartialConnectionLost(partial, cause)) => Err(
                Error::PartialConnectionLostText(decode_partial(partial), cause),
            ),
            Err(other) => Err(other),
        }
    }

    /// The raw-bytes companion to [`Self::get_many_and_touch`]: no
    /// decoding. Transparently decompresses when `compress` is enabled.
    /// Failures are [`Error::PartialWrongNode`] and
    /// [`Error::PartialConnectionLost`], as for [`Self::get_many_bytes`],
    /// and [`Error::PartialServerTooOld`] for a primary that predates `y`
    /// while others had already answered; with `Some(0)` a connection lost
    /// after the write is not resent (see [`Self::get_many_and_touch`]).
    /// A hit that fails to decompress (with `compress`, a value with no
    /// or an unknown marker byte, or one past the 256 MiB cumulative
    /// decompressed budget of a response) fails the call with
    /// [`Error::Decompression`], as for `get_many_bytes` — except with
    /// `Some(0)`, which has already consumed every hit: it is left out and
    /// the other values are returned, or carried by the `Partial*` error.
    /// The values returned then decompress to at most 256 MiB in total;
    /// one that does not fit is left out and a later one that fits is
    /// returned, until the call has decompressed 512 MiB, left-out values
    /// included, after which the remaining values are left out.
    pub async fn get_many_and_touch_bytes<K: AsRef<str>>(
        &self,
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, Vec<u8>>> {
        self.get_many_and_touch_bytes_in(DEFAULT_NAMESPACE, keys, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::get_many_and_touch_bytes`]
    /// and [`Namespace::get_many_and_touch_bytes`].
    async fn get_many_and_touch_bytes_in<K: AsRef<str>>(
        &self,
        namespace: &[u8],
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, Vec<u8>>> {
        let (distinct, key_bytes) = Self::prepare_touch_batch(namespace, keys)?;
        self.before_touch(ttl_seconds).await?;
        let outcome = self
            .multi_touch(namespace, &key_bytes, ttl_seconds, true)
            .await;

        // One decompression budget for the whole response — see
        // `decompress_for_batch`. A `Some(0)` call has already expired
        // every hit on all its owners, so a hit that fails to decompress
        // is left out rather than failing the call: the error would lose
        // every other value it consumed (and the `Partial*` result).
        let consumed = ttl_seconds == Some(0);
        let budget = AtomicU64::new(0);
        let mut decompressor = Decompressor::default();
        let mut values: HashMap<String, Vec<u8>> = HashMap::with_capacity(distinct.len());
        let mut touched = TouchedDecompressionBudget::new(
            MAX_MULTIGET_DECOMPRESSED_BYTES,
            MAX_GET_MANY_AND_TOUCH_INFLATED_BYTES,
        );
        for (key, answer) in distinct.iter().zip(outcome.answers) {
            let Some(MultiEntry::Hit(value)) = answer else {
                continue;
            };
            let value = if consumed && self.inner.compress {
                match touched.decompress_or_leave_out(&mut decompressor, &value) {
                    Some(value) => value,
                    None => continue,
                }
            } else {
                Self::decompress_for_batch(
                    self.inner.compress,
                    &mut decompressor,
                    value,
                    &budget,
                    MAX_MULTIGET_DECOMPRESSED_BYTES,
                )?
            };
            values.insert(key.clone(), value);
        }
        if outcome.unresolved.is_empty() {
            return Ok(values);
        }
        if let Some(rejected) = outcome.rejected {
            // The hits other primaries returned ride along (issue #924):
            // a `Some(0)` call consumed them.
            if values.is_empty() {
                return Err(rejected);
            }
            return Err(Error::PartialServerTooOld(values));
        }
        if outcome.wrong_node {
            return Err(Error::PartialWrongNode(values));
        }
        // No primary answered `W` for these keys: each one's primary was
        // unreachable on both passes. That is a connection loss, reported
        // with whatever did resolve attached — or as the bare connection
        // error when nothing resolved, as `get_many_bytes` does.
        let error = outcome.cause.unwrap_or_else(no_owner_reachable);
        if values.is_empty() {
            return Err(error);
        }
        Err(Error::PartialConnectionLost(values, Box::new(error)))
    }

    /// Validation shared by the batched touches: at least one key and
    /// every key's size, all before any I/O; returns the batch's distinct
    /// keys (first occurrence wins) with their bytes.
    fn prepare_touch_batch<K: AsRef<str>>(
        namespace: &[u8],
        keys: &[K],
    ) -> Result<(Vec<String>, Vec<Vec<u8>>)> {
        if keys.is_empty() {
            return Err(Error::InvalidArgument(
                "nanocached: touch_many/get_many_and_touch/get_many_and_touch_bytes requires at least one key"
                    .to_string(),
            ));
        }
        let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let distinct: Vec<String> = keys
            .iter()
            .map(|key| key.as_ref())
            .filter(|key| seen.insert(key))
            .map(str::to_string)
            .collect();
        let mut key_bytes: Vec<Vec<u8>> = Vec::with_capacity(distinct.len());
        for key in &distinct {
            let bytes = key.as_bytes().to_vec();
            validate_key(namespace, &bytes)?;
            key_bytes.push(bytes);
        }
        Ok((distinct, key_bytes))
    }

    /// Runs one batched touch over its distinct keys and reports how far
    /// it got — never an `Err`: every failure is carried in the outcome
    /// for the caller to turn into its own public error shape.
    async fn multi_touch(
        &self,
        namespace: &[u8],
        key_bytes: &[Vec<u8>],
        ttl_seconds: Option<u64>,
        get: bool,
    ) -> MultiTouchOutcome {
        let mut answers: Vec<Option<MultiEntry>> = vec![None; key_bytes.len()];

        let single = matches!(self.inner.state.lock().await.target, Target::Single { .. });
        if single {
            // Single/proxy mode: no ring to refresh against, so a `W` or a
            // failure ends the batch as it is, as in `get_many_bytes_in`.
            let (entries, failure) = match self
                .multi_touch_chunked(
                    None,
                    namespace,
                    key_bytes,
                    ttl_seconds,
                    get,
                    ttl_seconds != Some(0),
                    BatchAdmission::Always,
                    |_| {},
                )
                .await
            {
                Ok(entries) => (entries, None),
                Err(failure) => (
                    failure.entries,
                    Some(Self::downgrade_sent_error(failure.error)),
                ),
            };
            let mut unresolved = Vec::new();
            let mut wrong_node = false;
            for (i, answer) in answers.iter_mut().enumerate() {
                match entries.get(i) {
                    None => unresolved.push(i),
                    Some(MultiEntry::WrongNode) => {
                        wrong_node = true;
                        unresolved.push(i);
                    }
                    Some(entry) => *answer = Some(entry.clone()),
                }
            }
            let rejected = failure
                .clone()
                .filter(|error| matches!(error, Error::ServerTooOld { .. }));
            return MultiTouchOutcome {
                answers,
                unresolved,
                wrong_node: wrong_node && failure.is_none(),
                cause: failure,
                rejected,
            };
        }

        let call = self.begin_touch(namespace, key_bytes, ttl_seconds);
        let state = MultiTouchState {
            writes: Arc::clone(&call),
            ..Default::default()
        };
        let indices: Vec<usize> = (0..key_bytes.len()).collect();
        let replicas_per_key = {
            let ring_state = self.inner.state.lock().await;
            Self::owner_names(&ring_state, namespace, &key_bytes[0])
                .len()
                .saturating_sub(1)
        };
        let before_replicas = AwaitedReplicaLeg {
            inner: &self.inner,
            short_if_cancelled: || {
                if ttl_seconds == Some(0) {
                    state.primary_answered().len() * replicas_per_key
                } else {
                    0
                }
            },
            answered: false,
        };
        // An expiring touch asks the primaries alone, on both passes
        // (issue #934); the other owners are sent theirs once, below,
        // after the passes, for the keys a primary answered.
        let mut retry = self
            .multi_touch_pass(namespace, key_bytes, ttl_seconds, get, indices, &state)
            .await;
        // An `En` is a final answer from that node (a server that predates
        // `y`): a refresh and a second pass would only ask it again, so
        // the outcome is returned as it stands (issue #902).
        let rejected = state.inner.lock().unwrap().rejected.is_some();
        if !retry.is_empty() && !rejected {
            // One bounded refresh-and-retry over everything a primary left
            // unresolved: a `W` is stale routing the refresh fixes, a
            // primary that could not be reached gets a fresh view of who
            // the owners are. A touch is idempotent, so the keys go to
            // every owner of the fresh ring again.
            self.force_refresh().await;
            retry = self
                .multi_touch_pass(namespace, key_bytes, ttl_seconds, get, retry, &state)
                .await;
        }
        {
            let inner = state.inner.lock().unwrap();
            call.settle_each(|idx| {
                inner.answered_by.contains_key(&idx) || inner.lost.contains(&idx)
            });
        }
        before_replicas.answered();
        if ttl_seconds == Some(0) {
            self.multi_touch_replica_fanout(namespace, key_bytes, &state)
                .await;
        }
        // Issue #2308: the keys a replica refused go to the owners the
        // refreshed list adds — awaited, as the legs were. Issue #2343:
        // only the keys whose primary answered.
        let answered = state.primary_answered();
        let items: Vec<AddedOwnersItem> = {
            let inner = state.inner.lock().unwrap();
            inner
                .replica_refused
                .iter()
                .filter(|idx| answered.contains(idx))
                .map(|&idx| AddedOwnersItem {
                    key: Arc::from(key_bytes[idx].as_slice()),
                    body: OwnedWriteBody::Touch { ttl_seconds },
                    sent: inner.sent.get(&idx).cloned().unwrap_or_default(),
                })
                .collect()
        };
        self.send_keys_to_added_owners(&state.writes, None, namespace, items)
            .await;
        // The detached legs follow up from here on (issue #2343).
        state.call.finish(answered);
        let inner = state.inner.lock().unwrap();
        for (&idx, entry) in &inner.results {
            answers[idx] = Some(entry.clone());
        }
        // A `Some(0)` key whose primary lost its connection after the
        // write was never sent again (issue #901): it is unresolved, and
        // reported as the connection failure it is, ahead of any
        // wrong-node answer for other keys.
        retry.extend(inner.lost.iter().copied());
        retry.sort_unstable();
        let wrong_node =
            inner.lost.is_empty() && retry.iter().any(|idx| inner.wrong_node.contains(idx));
        MultiTouchOutcome {
            answers,
            unresolved: retry,
            wrong_node,
            cause: inner.last_cause.clone(),
            rejected: inner.rejected.clone(),
        }
    }

    /// One or more `y` sub-frames against `slot`'s connection (`None` for
    /// the single/proxy target), chunked like `m` — [`Self::multi_get_chunked`]'s
    /// twin, with the same partial-on-error contract (issue #411).
    ///
    /// With `replay_safe` false (a `Some(0)` touch against a primary,
    /// issue #901) a sub-frame is redialed and resent only when it was
    /// never sent, as `incr` is, and the error is returned undowngraded
    /// so the caller can tell a connection lost after the write.
    ///
    /// A failure reports where the written frames end (issue #941): the
    /// chunk that failed was written when the error says so (a connection
    /// lost after the write, a reply deadline, a reply that could not be
    /// parsed), and then its positions are `sent_end` past the entries
    /// already answered; a chunk that never left (a failed dial, an
    /// address that stopped identifying as a node) and every chunk after
    /// it were not written, so `sent_end` is just the answered count.
    #[allow(clippy::too_many_arguments)]
    async fn multi_touch_chunked(
        &self,
        slot: Option<&str>,
        namespace: &[u8],
        keys: &[Vec<u8>],
        ttl_seconds: Option<u64>,
        get: bool,
        replay_safe: bool,
        admission: BatchAdmission<'_>,
        on_chunk: impl Fn(&[MultiEntry]),
    ) -> std::result::Result<Vec<MultiEntry>, MultiTouchChunkFailure> {
        let mut entries = Vec::with_capacity(keys.len());
        let lengths = chunk_lengths(
            namespace.len(),
            keys.len(),
            max_keys_per_ns_frame(namespace.len()),
            |i| get_entry_cost(&keys[i]),
        );
        let mut start = 0;
        for len in lengths {
            let range = start..start + len;
            start += len;
            // Set when `op` itself failed with `Error::Protocol`: a reply
            // that could not be parsed, which only a written frame gets. A
            // `Protocol` that did not come from `op` is the dial's (a
            // handshake that could not be parsed): nothing was sent.
            let bad_reply = AtomicBool::new(false);
            let result = send_without_overtaken(keys, range, &admission, |positions| {
                let bad_reply = &bad_reply;
                let admission = &admission;
                let chunk = pick(keys, &positions);
                async move {
                    let chunk = &chunk[..];
                    let op = |connection: Arc<Connection>| async move {
                        let admit = || admission.check(chunk);
                        let result = connection
                            .multi_touch(namespace, chunk, ttl_seconds, get, Some(&admit))
                            .await;
                        let unparsable = matches!(result, Err(Error::Protocol(_)));
                        bad_reply.store(unparsable, Ordering::SeqCst);
                        result
                    };
                    if replay_safe {
                        self.apply_reconnecting(slot, &op).await
                    } else {
                        self.apply_reconnecting_no_replay(slot, &op).await
                    }
                }
            })
            .await;
            match result {
                Ok(chunk_entries) => {
                    on_chunk(&chunk_entries);
                    entries.extend(chunk_entries);
                }
                Err(error) => {
                    let written = Self::lost_after_send(&error)
                        || (matches!(error, Error::Protocol(_))
                            && bad_reply.load(Ordering::SeqCst));
                    let sent_end = if written { start } else { entries.len() };
                    return Err(MultiTouchChunkFailure {
                        entries,
                        error,
                        sent_end,
                    });
                }
            }
        }
        Ok(entries)
    }

    /// One pass of [`Self::multi_touch`]'s cluster routing: every key still
    /// needing resolution (every key on the initial pass, or just what the
    /// previous pass left unresolved) is sent to **every owner**, in one
    /// leg per (owner, form): with `get` a key's primary gets it in the
    /// `G` form and every other owner in the plain one, without it every
    /// owner gets the plain form — so a node holding some keys as primary
    /// and others as replica gets one frame in the second case and two in
    /// the first. Only the primary's answer is recorded in `state`; a
    /// replica's failure or `W` is counted in
    /// `stats().replica_write_failures`, as in [`Self::run_multi_set_leg`].
    /// A leg that holds no key as primary is eligible for
    /// `fire_and_forget_replicas`, exactly like a single-key replica
    /// write.
    ///
    /// With `Some(0)` (an expiring touch, issue #934) only the
    /// primary's leg is built here; the other owners are sent theirs by
    /// [`Self::multi_touch_replica_fanout`] once the passes are over.
    ///
    /// Returns the positions whose primary answered `W` or could not be
    /// reached (a key with no owners at all counts as `W`: a refresh may
    /// populate the ring).
    async fn multi_touch_pass(
        &self,
        namespace: &[u8],
        key_bytes: &[Vec<u8>],
        ttl_seconds: Option<u64>,
        get: bool,
        indices: Vec<usize>,
        state: &MultiTouchState,
    ) -> Vec<usize> {
        let primary_only = ttl_seconds == Some(0);
        let mut legs: HashMap<String, MultiTouchLeg> = HashMap::new();
        let mut retry = Vec::new();
        {
            let ring_state = self.inner.state.lock().await;
            for idx in indices {
                let names = Self::owner_names(&ring_state, namespace, &key_bytes[idx]);
                if names.is_empty() {
                    state.inner.lock().unwrap().wrong_node.insert(idx);
                    retry.push(idx);
                    continue;
                }
                for (rank, name) in names.into_iter().enumerate() {
                    if primary_only && rank > 0 {
                        break;
                    }
                    let sent = Arc::clone(state.inner.lock().unwrap().sent.entry(idx).or_default());
                    sent.lock().unwrap().insert(name.clone());
                    let form = get && rank == 0;
                    let leg = legs
                        .entry(format!("{}{name}", if form { 'G' } else { 'P' }))
                        .or_insert_with(|| MultiTouchLeg {
                            owner: name.clone(),
                            get: form,
                            ..Default::default()
                        });
                    leg.indices.push(idx);
                    leg.is_primary.push(rank == 0);
                    leg.keys.push(key_bytes[idx].clone());
                }
            }
        }

        retry.extend(
            self.run_multi_touch_legs(namespace, legs, ttl_seconds, state)
                .await,
        );
        retry
    }

    /// Runs `legs` concurrently and returns the positions their primary
    /// keys left unresolved. A leg that holds no key as primary is
    /// eligible for `fire_and_forget_replicas`, exactly like a single-key
    /// replica write.
    async fn run_multi_touch_legs(
        &self,
        namespace: &[u8],
        legs: HashMap<String, MultiTouchLeg>,
        ttl_seconds: Option<u64>,
        state: &MultiTouchState,
    ) -> Vec<usize> {
        let mut joined = Vec::with_capacity(legs.len());
        for (_, leg) in legs {
            let pure_replica = !leg.is_primary.iter().any(|&primary| primary);

            // Fire-and-forget replica writes: mirrors `multi_set_pass`'s
            // own branch, including its close()-race fallback. A
            // pure-replica leg holds no primary key, so it records nothing
            // in a state of its own.
            if self.inner.fire_and_forget_replicas && pure_replica {
                if let Ok(permit) =
                    Arc::clone(&self.inner.background_replica_permits).try_acquire_owned()
                {
                    if self.inner.closed.load(Ordering::SeqCst) {
                        drop(permit);
                    } else {
                        let client = self.clone();
                        let owned_namespace: Arc<[u8]> = Arc::from(namespace.to_vec());
                        let sent: HashMap<usize, SentOwners> = {
                            let mut inner = state.inner.lock().unwrap();
                            leg.indices
                                .iter()
                                .map(|idx| (*idx, Arc::clone(inner.sent.entry(*idx).or_default())))
                                .collect()
                        };
                        let call = state.call.waiter();
                        let writes = Arc::clone(&state.writes);
                        tokio::spawn(async move {
                            let slot = client.background_slot(permit); // held until this task finishes
                            let own = MultiTouchState {
                                writes: Arc::clone(&writes),
                                ..Default::default()
                            };
                            let _ = client
                                .run_multi_touch_leg(&owned_namespace, &leg, ttl_seconds, &own)
                                .await;
                            // Issue #2308: the follow-up runs in this
                            // detached task, as unordered as the leg, once
                            // the call has returned. Issue #2343: only for
                            // the keys whose primary answered, and not at
                            // all once the call was cancelled.
                            let refused =
                                std::mem::take(&mut own.inner.lock().unwrap().replica_refused);
                            if refused.is_empty() {
                                return;
                            }
                            let Some(answered) = client.settled_unless_closed(call).await else {
                                return;
                            };
                            let items = leg
                                .indices
                                .iter()
                                .enumerate()
                                .filter(|(_, idx)| refused.contains(idx) && answered.contains(idx))
                                .map(|(position, idx)| AddedOwnersItem {
                                    key: Arc::from(leg.keys[position].as_slice()),
                                    body: OwnedWriteBody::Touch { ttl_seconds },
                                    sent: sent.get(idx).cloned().unwrap_or_default(),
                                })
                                .collect();
                            client
                                .send_keys_to_added_owners(
                                    &writes,
                                    Some(&slot),
                                    &owned_namespace,
                                    items,
                                )
                                .await;
                        });
                        continue;
                    }
                }
            }

            let client = self.clone();
            let owned_namespace = namespace.to_vec();
            joined.push(async move {
                client
                    .run_multi_touch_leg(&owned_namespace, &leg, ttl_seconds, state)
                    .await
            });
        }

        let mut retry = Vec::new();
        for mut leg_retry in futures_util::future::join_all(joined).await {
            retry.append(&mut leg_retry);
        }
        retry
    }

    /// The deferred replica fan-out of an expiring batched touch (issue
    /// #934): one plain `y` leg per owner, for every key whose primary
    /// answered (`S`, `V` or `N` — a missed primary may still have a copy
    /// on a replica, written by its fire-and-forget replication, and the
    /// caller meant expire-everywhere). The owners are those of the ring in
    /// force now, minus the node that answered for the key. Keys left `W`
    /// or rejected get no replica leg. A replica's failure or `W` is
    /// counted in `stats().replica_write_failures` and never fails the
    /// batch; the legs run after the primaries answered, outside the order
    /// the pipelined connections give a key's operations, the same class as
    /// the retry paths.
    ///
    /// Issue #2054: a key whose primary lost its connection after the
    /// frame was written (not resent) gets its other owners' leg too,
    /// minus the node that failed, as a failed delete's other owners do
    /// (issue #2005): the primary may have expired it, and otherwise a
    /// read falling back to them returned the value the caller expired,
    /// and one of them was promoted with it once discovery dropped the
    /// primary. Those legs are awaited even with
    /// `fire_and_forget_replicas`, so they have been answered when the
    /// caller gets the connection error. A key whose primary leg never
    /// left (a primary unreachable on both passes) gets no leg (issue
    /// #2141): nothing was expired, and the resend the error invites must
    /// still find the value.
    async fn multi_touch_replica_fanout(
        &self,
        namespace: &[u8],
        key_bytes: &[Vec<u8>],
        state: &MultiTouchState,
    ) {
        // Each position with the node its leg must skip.
        type Positions = Vec<(usize, String)>;
        let (answered, lost): (Positions, Positions) = {
            let inner = state.inner.lock().unwrap();
            (
                inner
                    .results
                    .keys()
                    .filter_map(|&idx| Some((idx, inner.answered_by.get(&idx)?.clone())))
                    .collect(),
                inner
                    .lost_after_send
                    .iter()
                    .map(|(&idx, owner)| (idx, owner.clone()))
                    .collect(),
            )
        };
        if answered.is_empty() && lost.is_empty() {
            return;
        }
        let (answered_legs, lost_legs) = {
            let ring_state = self.inner.state.lock().await;
            let group = |positions: Vec<(usize, String)>| {
                let mut legs: HashMap<String, MultiTouchLeg> = HashMap::new();
                for (idx, skip) in positions {
                    for name in Self::owner_names(&ring_state, namespace, &key_bytes[idx]) {
                        if name == skip {
                            continue;
                        }
                        let sent =
                            Arc::clone(state.inner.lock().unwrap().sent.entry(idx).or_default());
                        sent.lock().unwrap().insert(name.clone());
                        let leg = legs.entry(name.clone()).or_insert_with(|| MultiTouchLeg {
                            owner: name,
                            ..Default::default()
                        });
                        leg.indices.push(idx);
                        leg.is_primary.push(false);
                        leg.keys.push(key_bytes[idx].clone());
                    }
                }
                legs
            };
            (group(answered), group(lost))
        };
        // Pure-replica legs record nothing in a state of their own, and a
        // replica leg never reports a position to retry.
        let unused = MultiTouchState {
            // Their detached legs belong to this call (issue #2343).
            call: Arc::clone(&state.call),
            writes: Arc::clone(&state.writes),
            ..Default::default()
        };
        // The detached legs read the owners sent to from here.
        unused.inner.lock().unwrap().sent = state.inner.lock().unwrap().sent.clone();
        let awaited = lost_legs
            .values()
            .map(|leg| self.run_multi_touch_leg(namespace, leg, Some(0), &unused));
        tokio::join!(
            self.run_multi_touch_legs(namespace, answered_legs, Some(0), &unused),
            futures_util::future::join_all(awaited),
        );
        // Issue #2308: the refusals among these legs join the batch's.
        let refused = std::mem::take(&mut unused.inner.lock().unwrap().replica_refused);
        state.inner.lock().unwrap().replica_refused.extend(refused);
    }

    /// Dispatches one [`MultiTouchLeg`] (via [`Self::multi_touch_chunked`])
    /// and applies its result: only a primary-held position can end up in
    /// the returned retry list; every replica-held position's failure or
    /// `W` is counted in `stats().replica_write_failures` instead,
    /// mirroring [`Self::apply_multi_set_leg_entry`]. A connection failure
    /// for the whole leg is treated the same way, position by position,
    /// since the same sub-frame can carry both primary- and replica-held
    /// keys; when a chunk after the first failed (issue #411) only the
    /// positions from it onward are unresolved.
    async fn run_multi_touch_leg(
        &self,
        namespace: &[u8],
        leg: &MultiTouchLeg,
        ttl_seconds: Option<u64>,
        state: &MultiTouchState,
    ) -> Vec<usize> {
        // A leg that holds a primary key must not resend an expiring touch
        // (`Some(0)`, issue #901) once its frame was written; a pure
        // replica leg is unaffected.
        let holds_primary = leg.is_primary.iter().any(|&primary| primary);
        let replay_safe = ttl_seconds != Some(0) || !holds_primary;
        let progress = LegProgress::new(&leg.indices, &leg.is_primary);
        let unfinished = AwaitedReplicaLeg {
            inner: &self.inner,
            short_if_cancelled: || {
                let answered = state.primary_answered();
                progress
                    .replicas_left_short(|idx| ttl_seconds == Some(0) || answered.contains(&idx))
            },
            answered: false,
        };
        let (entries, failure, sent_end) = match self
            .multi_touch_chunked(
                Some(&leg.owner),
                namespace,
                &leg.keys,
                ttl_seconds,
                leg.get,
                replay_safe,
                BatchAdmission::Leg {
                    call: &state.writes,
                    node: &leg.owner,
                    namespace,
                },
                |entries| {
                    let primaries = progress.record(entries);
                    state
                        .inner
                        .lock()
                        .unwrap()
                        .answered_by
                        .extend(primaries.into_iter().map(|idx| (idx, leg.owner.clone())));
                },
            )
            .await
        {
            Ok(entries) => (entries, None, 0),
            Err(failure) => (failure.entries, Some(failure.error), failure.sent_end),
        };
        // Only the chunk whose frame was written may have been applied
        // (issue #941): the positions from the answered ones up to
        // `sent_end` are lost. The chunks after it were never sent and go
        // to the next pass like any other unresolved position.
        let lost_after_send = failure.as_ref().is_some_and(Self::lost_after_send);
        let failure = failure.map(Self::downgrade_sent_error);
        // Issue #2332: as in `run_multi_set_leg`.
        let left = match &failure {
            Some(failure) => self.left_the_list(&leg.owner, failure).await,
            None => false,
        };
        unfinished.answered();
        if let Some(failure) = failure {
            if holds_primary {
                let mut inner = state.inner.lock().unwrap();
                if matches!(failure, Error::ServerTooOld { .. }) {
                    inner.rejected = Some(failure.clone());
                }
                inner.last_cause = Some(failure);
            }
        }

        let mut retry = Vec::new();
        for (i, (&idx, &is_primary)) in leg.indices.iter().zip(&leg.is_primary).enumerate() {
            let entry = entries.get(i);
            let answered = entry.is_some_and(|entry| !matches!(entry, MultiEntry::WrongNode));
            if !is_primary {
                if !answered {
                    self.count_replica_failure();
                }
                // Issue #2308: a refusal means the list was stale; so does
                // an unanswered key of a leg whose owner the list has since
                // dropped (issue #2332).
                if matches!(entry, Some(MultiEntry::WrongNode)) || (entry.is_none() && left) {
                    state.inner.lock().unwrap().replica_refused.insert(idx);
                }
            } else if answered {
                let mut inner = state.inner.lock().unwrap();
                inner
                    .results
                    .insert(idx, entry.cloned().expect("answered implies an entry"));
                inner.answered_by.insert(idx, leg.owner.clone());
            } else {
                {
                    let mut inner = state.inner.lock().unwrap();
                    if entry.is_none() {
                        inner.wrong_node.remove(&idx);
                        if !replay_safe && i < sent_end {
                            inner.lost.insert(idx);
                            if lost_after_send {
                                inner.lost_after_send.insert(idx, leg.owner.clone());
                            }
                            continue;
                        }
                    } else {
                        inner.wrong_node.insert(idx);
                    }
                }
                retry.push(idx);
            }
        }
        retry
    }

    // ── batched get/set (issue #151) ─────────────────────────────────
    // m/o — see docs/protocol.html#multi. Every requested key's owner is
    // still resolved via HashRing/owner_names, exactly like a single
    // get_bytes/set: get_many_bytes groups keys by primary owner and
    // issues one `m` sub-frame per owner (batch chunking splits a group
    // over MAX_BATCH_KEYS entries, or over MAX_REQUEST_BYTES cumulative
    // wire bytes (issue #222), further); set_many_bytes groups by every
    // owner across every rank, since one batch's keys can place the same
    // node as primary for one key and a replica for another. A batch
    // never fails as a whole (docs/protocol.html#multi): get_many_bytes
    // returns every key that resolved, wrapped in
    // Err(Error::PartialWrongNode) (carrying that partial map) only if
    // some keys are still wrong-node after one bounded refresh-and-retry
    // — the same policy get_bytes' own with_cluster_retry applies,
    // generalized to a per-key roster instead of an all-or-nothing
    // retry. set_many_bytes has nothing to return on success, so it just
    // returns Err(Error::WrongNode) on the same condition.

    /// As [`Self::get_many_bytes`], decoding every hit as UTF-8.
    pub async fn get_many<K: AsRef<str>>(&self, keys: &[K]) -> Result<HashMap<String, String>> {
        self.get_many_in(DEFAULT_NAMESPACE, keys).await
    }

    /// The shared implementation behind [`Self::get_many`] and
    /// [`Namespace::get_many`] (Namespaces, issue #105).
    async fn get_many_in<K: AsRef<str>>(
        &self,
        namespace: &[u8],
        keys: &[K],
    ) -> Result<HashMap<String, String>> {
        match self.get_many_bytes_in(namespace, keys).await {
            Ok(raw) => decode_many(raw),
            Err(Error::PartialWrongNode(partial)) => {
                Err(Error::PartialWrongNodeText(decode_partial(partial)))
            }
            Err(Error::PartialConnectionLost(partial, cause)) => Err(
                Error::PartialConnectionLostText(decode_partial(partial), cause),
            ),
            Err(other) => Err(other),
        }
    }

    /// Returns every requested key's raw value in one round trip per
    /// owner (batched get, docs/protocol.html#multi) — a missing key is
    /// simply absent from the returned map, never an error, the same "a
    /// miss is not an error" contract [`Self::get_bytes`] itself has.
    /// `keys` must be non-empty.
    ///
    /// A batch never fails as a whole, and it survives an unreachable
    /// owner the way a single [`Self::get_bytes`] does: a key whose owner
    /// cannot be reached at the connection level (a dead node, a
    /// certificate this client cannot verify) is read from its next owner
    /// in rank order (see `multi_get_pass`), so with replication the
    /// batch still resolves. If some keys are still wrong-node after one
    /// bounded refresh-and-retry, returns `Err(Error::PartialWrongNode)`
    /// whose map holds every key that DID resolve, rather than discarding
    /// a mostly-successful batch over a handful of stale placements. If
    /// some keys' every owner was unreachable, returns
    /// `Err(Error::PartialConnectionLost)` (its map the keys that did
    /// resolve, its boxed error the last connection failure), or the bare
    /// connection error when nothing resolved — a connection loss is
    /// never reported as a wrong-node answer. In single-node/proxy mode a
    /// `W` propagates immediately, exactly as [`Self::get_bytes`]'s own
    /// single-mode behavior does — there is no ring to refresh against.
    ///
    /// Larger batches are transparently split into more than one `m`
    /// sub-frame per owner (batch chunking, bounded by both a key count
    /// of 400 and cumulative wire bytes, issue #222) —
    /// callers never need to think about this.
    pub async fn get_many_bytes<K: AsRef<str>>(
        &self,
        keys: &[K],
    ) -> Result<HashMap<String, Vec<u8>>> {
        self.get_many_bytes_in(DEFAULT_NAMESPACE, keys).await
    }

    /// The shared implementation behind [`Self::get_many_bytes`] and
    /// [`Namespace::get_many_bytes`] (Namespaces, issue #105).
    async fn get_many_bytes_in<K: AsRef<str>>(
        &self,
        namespace: &[u8],
        keys: &[K],
    ) -> Result<HashMap<String, Vec<u8>>> {
        if keys.is_empty() {
            return Err(Error::InvalidArgument(
                "nanocached: get_many/get_many_bytes requires at least one key".to_string(),
            ));
        }
        // A key that appears more than once is fetched once (the result
        // is a map anyway). Without this, a list of many copies of one key
        // sent one `m` frame per 400 copies and retained every frame's
        // reply until the call returned, so about 60 KB of request could
        // hold hundreds of MB of replies.
        let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let key_strings: Vec<&str> = keys
            .iter()
            .map(|key| key.as_ref())
            .filter(|key| seen.insert(key))
            .collect();
        let mut key_bytes: Vec<Vec<u8>> = Vec::with_capacity(key_strings.len());
        for key in &key_strings {
            let bytes = key.as_bytes().to_vec();
            validate_key(namespace, &bytes)?;
            key_bytes.push(bytes);
        }
        self.before_operation().await?;

        let mut values: HashMap<String, Vec<u8>> = HashMap::with_capacity(key_strings.len());
        // Cumulative decompressed bytes across this whole response — see
        // decompress_for_batch. Shared across both cluster passes so the
        // bound spans the entire batch, not one pass.
        let budget = AtomicU64::new(0);

        let single = matches!(self.inner.state.lock().await.target, Target::Single { .. });
        if single {
            match self.multi_get_chunked(None, namespace, &key_bytes).await {
                Ok(entries) => {
                    let wrong_node =
                        self.splice_multi_get_entries(entries, &key_strings, &mut values, &budget)?;
                    if wrong_node {
                        return Err(Error::PartialWrongNode(values));
                    }
                    return Ok(values);
                }
                // Issue #411: a connection failure mid-chunk, after the
                // built-in reconnect-and-retry (apply_reconnecting)
                // already failed once. `partial_entries` is empty when
                // the very first chunk failed — nothing resolved yet, so
                // the plain underlying error propagates exactly as
                // before. Once at least one chunk landed, surface what
                // it resolved instead of discarding it.
                Err((partial_entries, error)) => {
                    if partial_entries.is_empty() {
                        return Err(error);
                    }
                    self.splice_multi_get_entries(
                        partial_entries,
                        &key_strings,
                        &mut values,
                        &budget,
                    )?;
                    return Err(Error::PartialConnectionLost(values, Box::new(error)));
                }
            }
        }

        let mut outcome = self
            .multi_get_pass(
                namespace,
                &key_strings,
                &key_bytes,
                &mut values,
                MultiGetPass::First,
                &budget,
            )
            .await?;
        let mut last_error = outcome.last_error.take();
        if !outcome.wrong_node.is_empty() || !outcome.unreachable.is_empty() {
            // One bounded refresh-and-retry, as before, over everything
            // still unresolved: a `W` is stale routing the refresh fixes;
            // a key whose every owner was unreachable gets one more walk
            // of its (possibly re-ranked) owners, which is what the old
            // same-primary retry amounted to for it.
            self.force_refresh().await;
            let mut pending = outcome.wrong_node;
            pending.extend(outcome.unreachable);
            outcome = self
                .multi_get_pass(
                    namespace,
                    &key_strings,
                    &key_bytes,
                    &mut values,
                    MultiGetPass::AfterRefresh(pending),
                    &budget,
                )
                .await?;
            if let Some(error) = outcome.last_error.take() {
                last_error = Some(error);
            }
        }
        if !outcome.wrong_node.is_empty() {
            return Err(Error::PartialWrongNode(values));
        }
        if !outcome.unreachable.is_empty() {
            // Nothing answered `W` for these keys: every owner of each was
            // unreachable, on both passes. That is a connection loss,
            // reported the way the single-mode branch reports a mid-batch
            // one — with whatever did resolve attached — or as the bare
            // connection error when nothing resolved, exactly as read()
            // returns for a single key.
            let error = last_error.unwrap_or_else(|| {
                Error::ConnectionLost(
                    "nanocached: no owner is reachable for these keys".to_string(),
                )
            });
            if values.is_empty() {
                return Err(error);
            }
            return Err(Error::PartialConnectionLost(values, Box::new(error)));
        }
        Ok(values)
    }

    /// Decompresses one hit value for a `get_many` batch and charges its
    /// decompressed size against the response's cumulative budget (issue
    /// #386). `decompress_value` already caps a single value; this bounds
    /// the whole response so a batch of highly compressible values can't
    /// amplify that per-value cap into gigabytes of allocation. The cap is
    /// a parameter (production passes [`MAX_MULTIGET_DECOMPRESSED_BYTES`])
    /// rather than a mutable static, so a unit test can exercise the bound
    /// without racing concurrently running tests through a process-wide
    /// global — the same stance `read_one_response`'s wire bound takes.
    /// An associated function, not a method, for the same reason: the unit
    /// test needs no connected client. `join_all` polls the owner legs on
    /// one task, so the relaxed atomics are never contended mid-check.
    ///
    /// The budget only applies when `compress` is actually enabled (issue
    /// #410b) — with it off, `value` below is returned unchanged and the
    /// per-response read size already bounds this path on its own, so
    /// charging it here would just be an undocumented total-batch cap on
    /// uncompressed batches. And the current entry is charged before the
    /// cap is checked (issue #410a) so the entry that actually crosses it
    /// is caught — and excluded — rather than slipping through, which
    /// matters most when it is the last hit in the response.
    fn decompress_for_batch(
        compress: bool,
        decompressor: &mut Decompressor,
        value: Vec<u8>,
        budget: &AtomicU64,
        cap: u64,
    ) -> Result<Vec<u8>> {
        let value = if compress {
            decompressor.decompress(&value)?
        } else {
            value
        };
        if compress {
            crate::compression::charge_batch_budget(budget, cap, value.len())?;
        }
        Ok(value)
    }

    /// Splices a (possibly partial) run of `multi_get_chunked`'s entries
    /// into `values`, decompressing hits through
    /// [`Self::decompress_for_batch`] — shared by both the full-success
    /// and issue #411 partial-connection-failure paths of
    /// [`Self::get_many_bytes_in`]'s single-node/proxy-mode branch, so a
    /// mid-batch connection failure decodes exactly the same way a
    /// fully successful batch does. `key_strings` must have at least
    /// `entries.len()` elements, in the same order `entries` was
    /// produced (`multi_get_chunked` never reorders keys). Returns
    /// whether any entry was wrong-node.
    fn splice_multi_get_entries(
        &self,
        entries: Vec<MultiEntry>,
        key_strings: &[&str],
        values: &mut HashMap<String, Vec<u8>>,
        budget: &AtomicU64,
    ) -> Result<bool> {
        let mut wrong_node = false;
        let mut decompressor = Decompressor::default();
        for (i, entry) in entries.into_iter().enumerate() {
            match entry {
                MultiEntry::Hit(value) => {
                    values.insert(
                        key_strings[i].to_string(),
                        Self::decompress_for_batch(
                            self.inner.compress,
                            &mut decompressor,
                            value,
                            budget,
                            MAX_MULTIGET_DECOMPRESSED_BYTES,
                        )?,
                    );
                }
                MultiEntry::WrongNode => wrong_node = true,
                MultiEntry::Miss | MultiEntry::Stored => {}
            }
        }
        Ok(wrong_node)
    }

    /// Issues one or more `m` sub-frames against `slot`'s connection
    /// (`None` for the single/proxy target) — already grouped to one
    /// owner by the caller — splitting into chunks bounded by both
    /// [`MAX_BATCH_KEYS`] and, since issue #222, cumulative wire bytes
    /// ([`chunk_lengths`]) so no `m` sub-frame risks exceeding either the
    /// wire's header bound or the server's `MAX_REQUEST_SIZE` (a batch of
    /// individually valid keys that would sum past it is split into more
    /// sub-frames instead).
    ///
    /// Issue #411: on `Ok`, every key resolved. On `Err`, the tuple's
    /// first element is every entry from the chunk(s) that landed
    /// *before* the one that failed — always a prefix of `keys`, since
    /// chunks are issued strictly in order — so a caller with a
    /// partial-result carrier to fill (single-node/proxy-mode
    /// `get_many_bytes_in`/`set_many_bytes_in`, and the cluster-mode leg
    /// runners) can still report what those chunks already resolved
    /// instead of discarding it.
    async fn multi_get_chunked(
        &self,
        slot: Option<&str>,
        namespace: &[u8],
        keys: &[Vec<u8>],
    ) -> std::result::Result<Vec<MultiEntry>, (Vec<MultiEntry>, Error)> {
        let mut entries = Vec::with_capacity(keys.len());
        let lengths = chunk_lengths(namespace.len(), keys.len(), MAX_BATCH_KEYS, |i| {
            get_entry_cost(&keys[i])
        });
        let mut start = 0;
        for len in lengths {
            let chunk = &keys[start..start + len];
            start += len;
            let op = |connection: Arc<Connection>| async move {
                connection.multi_get(namespace, chunk).await
            };
            match self.apply_reconnecting(slot, &op).await {
                Ok(chunk_entries) => entries.extend(chunk_entries),
                Err(error) => return Err((entries, error)),
            }
        }
        Ok(entries)
    }

    /// One pass of [`Self::get_many_bytes_in`]'s cluster routing, with
    /// the same owner fallback a single `get` has ([`Self::read`]). The
    /// keys of `pass` (every key, on the initial pass, or just the keys
    /// a previous pass left unresolved) are grouped by their current
    /// owner and one (possibly chunked) `m` exchange is dispatched per
    /// owner concurrently; hits are spliced into `values`. A key whose
    /// owner answered a per-key `W` is done for this pass: that is stale
    /// routing, and the caller's refresh is the answer, exactly as
    /// `read()` returns `Error::WrongNode` rather than trying the next
    /// owner. In the pass after the refresh it moves on
    /// to its next owner instead, as in `read()`, and ends the pass on a
    /// `W` only once no owner answered. A key whose owner group failed at the connection level — a
    /// dead or unreachable node, a certificate this client cannot verify,
    /// a possibly idle-closed connection; indistinguishable, the stance
    /// `read()` takes — is sent to its *next* owner in rank order, the
    /// same walk `read()` does for one key, until an owner answers or the
    /// key has run out of owners. On a chunked group only the keys from
    /// the failing chunk onward move on (issue #411; the hits earlier
    /// chunks returned are kept). Keys with no owners at all (an empty
    /// ring view) count as `W`: a refresh may populate it. Called once
    /// for the initial pass and once more, if needed, after a single
    /// forced refresh. The `Err` return is a client-side decompression
    /// failure only — never a routing outcome, so it aborts the batch
    /// immediately rather than feeding into the retry pass.
    async fn multi_get_pass(
        &self,
        namespace: &[u8],
        key_strings: &[&str],
        key_bytes: &[Vec<u8>],
        values: &mut HashMap<String, Vec<u8>>,
        pass: MultiGetPass,
        budget: &AtomicU64,
    ) -> Result<MultiGetOutcome> {
        let mut failed: HashMap<usize, Vec<String>> = HashMap::new();
        let mut refused: HashSet<usize> = HashSet::new();
        let (mut pending, after_refresh) = match pass {
            MultiGetPass::First => ((0..key_bytes.len()).collect(), false),
            MultiGetPass::AfterRefresh(unresolved) => (unresolved, true),
        };
        let mut outcome = MultiGetOutcome::default();

        while !pending.is_empty() {
            let mut groups: HashMap<String, Vec<usize>> = HashMap::new();
            {
                let state = self.inner.state.lock().await;
                for idx in pending.drain(..) {
                    let owners = Self::owner_names(&state, namespace, &key_bytes[idx]);
                    let tried = failed.get(&idx);
                    if owners.is_empty() {
                        outcome.wrong_node.push(idx);
                    } else if let Some(owner) = owners
                        .into_iter()
                        .find(|owner| !tried.is_some_and(|names| names.contains(owner)))
                    {
                        groups.entry(owner).or_default().push(idx);
                    } else if refused.contains(&idx) {
                        outcome.wrong_node.push(idx);
                    } else {
                        outcome.unreachable.push(idx);
                    }
                }
            }

            let legs =
                futures_util::future::join_all(groups.iter().map(|(owner, group_indices)| {
                    self.run_multi_get_leg(
                        namespace,
                        owner,
                        group_indices,
                        key_strings,
                        key_bytes,
                        budget,
                    )
                }))
                .await;

            for (owner, leg) in groups.keys().zip(legs) {
                let leg = leg?;
                let mut moved = leg.moved;
                if after_refresh {
                    refused.extend(&leg.wrong_node);
                    moved.extend(leg.wrong_node);
                } else {
                    outcome.wrong_node.extend(leg.wrong_node);
                }
                for (key, value) in leg.hits {
                    values.insert(key, value);
                }
                if let Some(error) = leg.error {
                    if matches!(error, Error::AlreadyClosed) {
                        for idx in &moved {
                            refused.remove(idx);
                        }
                    }
                    outcome.last_error = Some(error);
                }
                for idx in moved {
                    failed.entry(idx).or_default().push(owner.clone());
                    pending.push(idx);
                }
            }
        }
        Ok(outcome)
    }

    /// One owner group's `m` exchange, run concurrently with every other
    /// group by [`Self::multi_get_pass`]: a hit is returned for the caller
    /// to splice into `values` once every group has finished (a
    /// client-side `compress` mismatch propagates, aborting the batch
    /// immediately — never fed into the retry pass, since it isn't a
    /// routing outcome); a per-key `W` is reported in `wrong_node`; a
    /// connection-level failure (same stance [`Self::apply_reconnecting`]'s
    /// own callers take elsewhere) reports whatever chunk(s) of the group
    /// didn't get a response in `moved`, so the pass can send those keys
    /// to their next owner — the whole group when its first chunk failed,
    /// only the unresolved tail otherwise, since issue #411's
    /// `multi_get_chunked` reports which chunk(s) landed before the
    /// failure — together with that failure. Returns a value rather than
    /// mutating shared state directly, since every group runs
    /// concurrently with the others.
    async fn run_multi_get_leg(
        &self,
        namespace: &[u8],
        owner: &str,
        group_indices: &[usize],
        key_strings: &[&str],
        key_bytes: &[Vec<u8>],
        budget: &AtomicU64,
    ) -> Result<MultiGetLeg> {
        let group_keys: Vec<Vec<u8>> = group_indices
            .iter()
            .map(|&i| key_bytes[i].clone())
            .collect();
        let (entries, error) = match self
            .multi_get_chunked(Some(owner), namespace, &group_keys)
            .await
        {
            Ok(entries) => (entries, None),
            Err((partial_entries, connection_failure)) => {
                (partial_entries, Some(connection_failure))
            }
        };
        let resolved = entries.len();

        let mut leg = MultiGetLeg {
            wrong_node: Vec::new(),
            hits: Vec::new(),
            moved: Vec::new(),
            error,
        };
        let mut decompressor = Decompressor::default();
        for (&idx, entry) in group_indices.iter().zip(entries) {
            match entry {
                MultiEntry::WrongNode => leg.wrong_node.push(idx),
                MultiEntry::Hit(value) => {
                    leg.hits.push((
                        key_strings[idx].to_string(),
                        Self::decompress_for_batch(
                            self.inner.compress,
                            &mut decompressor,
                            value,
                            budget,
                            MAX_MULTIGET_DECOMPRESSED_BYTES,
                        )?,
                    ));
                }
                MultiEntry::Miss | MultiEntry::Stored => {}
            }
        }
        if leg.error.is_some() {
            leg.moved.extend_from_slice(&group_indices[resolved..]);
        }
        Ok(leg)
    }

    pub async fn set_many(&self, values: &HashMap<String, String>, ttl_seconds: u64) -> Result<()> {
        self.set_many_in(DEFAULT_NAMESPACE, values, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::set_many`] and
    /// [`Namespace::set_many`] (Namespaces, issue #105).
    async fn set_many_in(
        &self,
        namespace: &[u8],
        values: &HashMap<String, String>,
        ttl_seconds: u64,
    ) -> Result<()> {
        let raw: HashMap<String, Vec<u8>> = values
            .iter()
            .map(|(key, value)| (key.clone(), value.as_bytes().to_vec()))
            .collect();
        self.set_many_bytes_in(namespace, &raw, ttl_seconds).await
    }

    /// Stores every raw value in `values` in one round trip per involved
    /// node (batched set, docs/protocol.html#multi). `ttl_seconds == 0`
    /// means no expiry, shared by the whole batch — not per key, since
    /// every real caller of a batched set (Django's `set_many`,
    /// cache-manager's `mset`) already passes one TTL per call. `values`
    /// must be non-empty. Transparently compresses values at or above
    /// `compression_threshold` when `compress` is enabled, exactly like
    /// [`Self::set`].
    ///
    /// Within one batch, the same node can be a key's primary and
    /// another key's replica at once — it receives exactly one `o`
    /// sub-frame either way, and only its answer for the keys it is
    /// primary for decides that key's outcome; a replica-held key's
    /// failure or `W` is logged-and-swallowed into
    /// `stats().replica_write_failures`, exactly like [`Self::set`]'s
    /// own replica legs. A batch never fails as a
    /// whole: if some keys' primaries are still wrong-node after one
    /// bounded refresh-and-retry, this returns `Err(Error::WrongNode)` —
    /// every other key in the batch was still stored. In
    /// single-node/proxy mode a `W` propagates immediately, exactly as
    /// [`Self::set`]'s own single-mode behavior does.
    ///
    /// Larger batches are transparently split into more than one `o`
    /// sub-frame per node (batch chunking, bounded by both a key count
    /// of 400 and cumulative wire bytes, issue #222).
    pub async fn set_many_bytes(
        &self,
        values: &HashMap<String, Vec<u8>>,
        ttl_seconds: u64,
    ) -> Result<()> {
        self.set_many_bytes_in(DEFAULT_NAMESPACE, values, ttl_seconds)
            .await
    }

    /// The shared implementation behind [`Self::set_many_bytes`] and
    /// [`Namespace::set_many_bytes`] (Namespaces, issue #105).
    async fn set_many_bytes_in(
        &self,
        namespace: &[u8],
        values: &HashMap<String, Vec<u8>>,
        ttl_seconds: u64,
    ) -> Result<()> {
        if values.is_empty() {
            return Err(Error::InvalidArgument(
                "nanocached: set_many/set_many_bytes requires at least one key".to_string(),
            ));
        }
        let mut key_bytes: Vec<Vec<u8>> = Vec::with_capacity(values.len());
        let mut value_bytes: Vec<Vec<u8>> = Vec::with_capacity(values.len());
        let mut compressor = Compressor::default();
        for (key, original) in values {
            let key_owned = key.as_bytes().to_vec();
            validate_key_and_value(namespace, &key_owned, original)?;
            key_bytes.push(key_owned);
            value_bytes.push(if self.inner.compress {
                compressor.compress(original, self.inner.compression_threshold)
            } else {
                original.clone()
            });
        }
        drop(compressor);
        self.before_operation().await?;

        let single = matches!(self.inner.state.lock().await.target, Target::Single { .. });
        if single {
            match self
                .multi_set_chunked(
                    None,
                    namespace,
                    &key_bytes,
                    &value_bytes,
                    ttl_seconds,
                    &mut Vec::new(),
                    BatchAdmission::Always,
                    |_| {},
                )
                .await
            {
                Ok(entries) => {
                    if entries
                        .iter()
                        .any(|entry| matches!(entry, MultiEntry::WrongNode))
                    {
                        return Err(Error::WrongNode);
                    }
                    return Ok(());
                }
                // Issue #411: a connection failure mid-chunk, after the
                // built-in reconnect-and-retry already failed once.
                // `partial_entries` is empty when the very first chunk
                // failed — nothing stored yet, so the plain underlying
                // error propagates exactly as before. Once at least one
                // chunk landed, surface which keys it actually stored
                // instead of discarding that.
                Err((partial_entries, error)) => {
                    if partial_entries.is_empty() {
                        return Err(error);
                    }
                    let succeeded: std::collections::HashSet<String> = partial_entries
                        .iter()
                        .enumerate()
                        .filter(|(_, entry)| matches!(entry, MultiEntry::Stored))
                        .map(|(i, _)| {
                            String::from_utf8(key_bytes[i].clone())
                                .expect("key bytes were validated as UTF-8 in this method")
                        })
                        .collect();
                    return Err(Error::PartialConnectionLostKeys(succeeded, Box::new(error)));
                }
            }
        }

        let call = self.begin_write(namespace, &key_bytes);
        let tracker = MultiSetTracker {
            writes: Arc::clone(&call),
            ..Default::default()
        };
        let result = self
            .set_many_passes(namespace, &key_bytes, &value_bytes, ttl_seconds, &tracker)
            .await;
        {
            let inner = tracker.inner.lock().unwrap();
            call.settle_each(|idx| {
                inner.primary_acknowledged.contains(&idx) || inner.primary_lost.contains(&idx)
            });
        }
        // Issue #2308: once the passes are done, the keys a replica
        // refused go to the owners the refreshed list adds — awaited, as
        // the legs were. Issue #2343: only the keys whose primary stored
        // them.
        let answered = tracker.primary_answered();
        let items: Vec<AddedOwnersItem> = {
            let inner = tracker.inner.lock().unwrap();
            inner
                .replica_refused
                .iter()
                .filter(|idx| answered.contains(idx))
                .map(|&idx| AddedOwnersItem {
                    key: Arc::from(key_bytes[idx].as_slice()),
                    body: OwnedWriteBody::Set {
                        value: value_bytes[idx].clone(),
                        ttl_seconds,
                    },
                    sent: inner.sent.get(&idx).cloned().unwrap_or_default(),
                })
                .collect()
        };
        self.send_keys_to_added_owners(&tracker.writes, None, namespace, items)
            .await;
        // The detached legs follow up from here on (issue #2343).
        tracker.call.finish(answered);
        result
    }

    /// The passes of a cluster-mode `set_many`: the first over every key,
    /// a forced refresh and a second over the keys whose primary did not
    /// store them, then the error for what is still unresolved.
    async fn set_many_passes(
        &self,
        namespace: &[u8],
        key_bytes: &[Vec<u8>],
        value_bytes: &[Vec<u8>],
        ttl_seconds: u64,
        tracker: &MultiSetTracker,
    ) -> Result<()> {
        let indices: Vec<usize> = (0..key_bytes.len()).collect();
        let retry = self
            .multi_set_pass(
                namespace,
                key_bytes,
                value_bytes,
                ttl_seconds,
                indices,
                tracker,
            )
            .await;
        if retry.is_empty() {
            return Ok(());
        }
        self.force_refresh().await;
        let retry = self
            .multi_set_pass(
                namespace,
                key_bytes,
                value_bytes,
                ttl_seconds,
                retry,
                tracker,
            )
            .await;
        if retry.is_empty() {
            return Ok(());
        }
        // A key is still unresolved after the retry pass. Only a real `W`
        // from its primary is a wrong-node outcome; a primary that could
        // not be reached at the connection level on both passes (the
        // leg's connection closed or timed out, no `W` ever received) is
        // a connection failure and is reported as one, with the keys
        // whose primary did acknowledge attached — a caller that reacts
        // to `WrongNode` by refreshing and retrying must not do that for
        // a dead node, and one that logs the message must not be told
        // the node answered.
        let inner = tracker.inner.lock().unwrap();
        if retry
            .iter()
            .any(|idx| !inner.primary_unreachable.contains(idx))
        {
            return Err(Error::WrongNode);
        }
        let cause = inner.last_primary_failure.clone().unwrap_or_else(|| {
            Error::ConnectionLost("nanocached: no owner is reachable for these keys".to_string())
        });
        let succeeded: std::collections::HashSet<String> = inner
            .primary_acknowledged
            .iter()
            .map(|&idx| {
                String::from_utf8(key_bytes[idx].clone())
                    .expect("key bytes were validated as UTF-8 in this method")
            })
            .collect();
        Err(Error::PartialConnectionLostKeys(succeeded, Box::new(cause)))
    }

    /// [`Self::multi_get_chunked`]'s write-side twin: one or more `o`
    /// sub-frames against `slot`'s connection, split the same way —
    /// bounded by both [`MAX_BATCH_KEYS`] and, since issue #222,
    /// cumulative wire bytes ([`chunk_lengths`]), so a batch of
    /// individually valid key/value pairs whose sum would exceed the
    /// server's `MAX_REQUEST_SIZE` is split into more sub-frames instead
    /// of sent as one oversized `o` frame.
    /// Generic over the key/value byte container (issue #233): the
    /// single-target caller passes plain `Vec<u8>`s it already owns
    /// outright, while the cluster fan-out (`multi_set_pass`) passes
    /// `Arc<[u8]>`s shared across every owner a key was replicated to —
    /// this doesn't care which, it only ever needs `&[u8]`.
    ///
    /// Issue #411: same partial-on-error contract as
    /// [`Self::multi_get_chunked`] — `Err`'s first element is every
    /// entry from the chunk(s) that landed before the one that failed.
    /// `lost` collects the positions the node may have stored although no
    /// answer said so, a resend that answered included.
    #[allow(clippy::too_many_arguments)]
    async fn multi_set_chunked<B: AsRef<[u8]>>(
        &self,
        slot: Option<&str>,
        namespace: &[u8],
        keys: &[B],
        values: &[B],
        ttl_seconds: u64,
        lost: &mut Vec<usize>,
        admission: BatchAdmission<'_>,
        on_chunk: impl Fn(&[MultiEntry]),
    ) -> std::result::Result<Vec<MultiEntry>, (Vec<MultiEntry>, Error)> {
        let mut entries = Vec::with_capacity(keys.len());
        let lengths = chunk_lengths(
            namespace.len(),
            keys.len(),
            max_keys_per_ns_frame(namespace.len()),
            |i| set_entry_cost(keys[i].as_ref(), values[i].as_ref()),
        );
        let mut start = 0;
        for len in lengths {
            let range = start..start + len;
            start += len;
            let may_have_stored = AtomicBool::new(false);
            let answer = send_without_overtaken(keys, range, &admission, |positions| {
                let may_have_stored = &may_have_stored;
                let admission = &admission;
                let (key_chunk, value_chunk) = (pick(keys, &positions), pick(values, &positions));
                async move {
                    let (key_chunk, value_chunk) = (&key_chunk[..], &value_chunk[..]);
                    let op = |connection: Arc<Connection>| async move {
                        let admit = || admission.check(key_chunk);
                        let result = connection
                            .multi_set(namespace, key_chunk, value_chunk, ttl_seconds, Some(&admit))
                            .await;
                        if result.as_ref().is_err_and(may_have_been_applied) {
                            may_have_stored.store(true, Ordering::SeqCst);
                        }
                        result
                    };
                    self.apply_reconnecting(slot, &op).await
                }
            })
            .await;
            if may_have_stored.load(Ordering::SeqCst) {
                let stored = |position: usize| {
                    answer.as_ref().is_ok_and(|entries| {
                        matches!(entries.get(position), Some(MultiEntry::Stored))
                    })
                };
                lost.extend((0..len).filter(|&i| !stored(i)).map(|i| start - len + i));
            }
            match answer {
                Ok(chunk_entries) => {
                    on_chunk(&chunk_entries);
                    entries.extend(chunk_entries);
                }
                Err(error) => return Err((entries, error)),
            }
        }
        Ok(entries)
    }

    /// One pass of [`Self::set_many_bytes_in`]'s cluster routing: for
    /// every key still needing resolution (every key, on the initial
    /// pass, or just what a previous pass left unresolved), build one
    /// sub-batch per **owner name across every rank** — not just
    /// primaries, unlike [`Self::multi_get_pass`] — because within one
    /// batch the same node can be primary for one key and a replica for
    /// another; each owner therefore gets exactly one `o` sub-frame
    /// covering every key it holds in any role. Only a leg's *primary*
    /// keys can end up in the returned retry list; a leg's replica-held
    /// keys are logged-and-swallowed into `stats().replica_write_failures`
    /// instead, mirroring [`Self::write`]'s stance for single-key set. A
    /// leg that is a pure replica for every key it holds is eligible for
    /// `fire_and_forget_replicas`, exactly like a single-key replica
    /// write — see [`Self::run_multi_set_leg`]. Infallible by design: a
    /// leg's connection-level failure is always swallowed into the retry
    /// list or `stats().replica_write_failures`, never propagated —
    /// matching every other batched-set SDK in this repo.
    async fn multi_set_pass(
        &self,
        namespace: &[u8],
        key_bytes: &[Vec<u8>],
        value_bytes: &[Vec<u8>],
        ttl_seconds: u64,
        indices: Vec<usize>,
        tracker: &MultiSetTracker,
    ) -> Vec<usize> {
        let mut owners: HashMap<String, MultiSetOwnerBatch> = HashMap::new();
        let mut retry = Vec::new();
        {
            let state = self.inner.state.lock().await;
            for idx in indices {
                let names = Self::owner_names(&state, namespace, &key_bytes[idx]);
                if names.is_empty() {
                    retry.push(idx);
                    continue;
                }
                // Issue #233: the `Arc`s are built once per key here, then
                // just refcount-cloned into every owner below — see
                // `MultiSetOwnerBatch`'s doc comment for why that matters
                // at replication > 1.
                let shared_key: Arc<[u8]> = Arc::from(key_bytes[idx].as_slice());
                let shared_value: Arc<[u8]> = Arc::from(value_bytes[idx].as_slice());
                let sent = Arc::clone(tracker.inner.lock().unwrap().sent.entry(idx).or_default());
                sent.lock().unwrap().extend(names.iter().cloned());
                for (rank, name) in names.into_iter().enumerate() {
                    // An owner that already stored this position on the
                    // previous pass is not sent it again (see
                    // MultiSetTracker).
                    if tracker.is_acknowledged(idx, &name) {
                        // If the refresh between the passes promoted this
                        // owner to the key's primary (the old primary left
                        // the roster), the key is stored on its primary now
                        // and is reported so: the earlier pass recorded the
                        // acknowledgement as a replica's.
                        if rank == 0 {
                            tracker
                                .inner
                                .lock()
                                .unwrap()
                                .primary_acknowledged
                                .insert(idx);
                        }
                        continue;
                    }
                    let batch = owners.entry(name).or_default();
                    batch.indices.push(idx);
                    batch.is_primary.push(rank == 0);
                    batch.keys.push(Arc::clone(&shared_key));
                    batch.values.push(Arc::clone(&shared_value));
                }
            }
        }

        let mut joined = Vec::with_capacity(owners.len());
        for (name, batch) in owners {
            let pure_replica = !batch.is_primary.iter().any(|&primary| primary);

            // Fire-and-forget replica writes: with fire_and_forget_replicas,
            // up to background_replica_cap legs run detached on their own
            // tokio task instead of being awaited below — mirrors
            // `replicate_writes`'s own fire-and-forget branch exactly,
            // including its close()-race fallback.
            if self.inner.fire_and_forget_replicas && pure_replica {
                if let Ok(permit) =
                    Arc::clone(&self.inner.background_replica_permits).try_acquire_owned()
                {
                    if self.inner.closed.load(Ordering::SeqCst) {
                        drop(permit);
                    } else {
                        let client = self.clone();
                        let owned_namespace: Arc<[u8]> = Arc::from(namespace.to_vec());
                        // Its outcome is never waited for, so it records
                        // nothing in the tracker: the retry pass (if any)
                        // sends this owner its positions again, as before.
                        let sent: HashMap<usize, SentOwners> = {
                            let mut inner = tracker.inner.lock().unwrap();
                            batch
                                .indices
                                .iter()
                                .map(|idx| (*idx, Arc::clone(inner.sent.entry(*idx).or_default())))
                                .collect()
                        };
                        let call = tracker.call.waiter();
                        let writes = Arc::clone(&tracker.writes);
                        tokio::spawn(async move {
                            let slot = client.background_slot(permit); // held until this task finishes
                            let refused = client
                                .run_multi_set_leg(
                                    &owned_namespace,
                                    &name,
                                    &batch,
                                    ttl_seconds,
                                    None,
                                    &writes,
                                )
                                .await;
                            // Issue #2308: the follow-up runs in this
                            // detached task, as unordered as the leg, once
                            // the call has returned. Issue #2343: only for
                            // the keys whose primary stored them, and not
                            // at all once the call was cancelled.
                            if refused.refused.is_empty() {
                                return;
                            }
                            let Some(answered) = client.settled_unless_closed(call).await else {
                                return;
                            };
                            let refused: std::collections::HashSet<usize> =
                                refused.refused.into_iter().collect();
                            let items = batch
                                .indices
                                .iter()
                                .enumerate()
                                .filter(|(_, idx)| refused.contains(idx) && answered.contains(idx))
                                .map(|(position, idx)| AddedOwnersItem {
                                    key: Arc::clone(&batch.keys[position]),
                                    body: OwnedWriteBody::Set {
                                        value: batch.values[position].to_vec(),
                                        ttl_seconds,
                                    },
                                    sent: sent.get(idx).cloned().unwrap_or_default(),
                                })
                                .collect();
                            client
                                .send_keys_to_added_owners(
                                    &writes,
                                    Some(&slot),
                                    &owned_namespace,
                                    items,
                                )
                                .await;
                        });
                        continue;
                    }
                }
            }

            let client = self.clone();
            let owned_namespace = namespace.to_vec();
            joined.push(async move {
                client
                    .run_multi_set_leg(
                        &owned_namespace,
                        &name,
                        &batch,
                        ttl_seconds,
                        Some(tracker),
                        &tracker.writes,
                    )
                    .await
            });
        }

        for mut leg in futures_util::future::join_all(joined).await {
            retry.append(&mut leg.retry);
        }
        retry
    }

    /// Applies one `multi_set_chunked` entry's outcome for one key in a
    /// leg: only a primary-held wrong-node key is pushed onto
    /// `outcome.retry`; a replica-held key's wrong-node (or, from
    /// [`Self::run_multi_set_leg`]'s unresolved-tail path, outright
    /// connection failure) is instead counted into
    /// `stats().replica_write_failures`, mirroring [`Self::write`]'s own
    /// stance for single-key set, and a wrong-node one is also pushed onto
    /// `outcome.refused` (issue #2308). Factored out so both the
    /// fully-resolved and (issue #411) partially-resolved paths of
    /// `run_multi_set_leg` apply the exact same rule to a chunk that DID
    /// get a response — the fix for #411's stats-overcount report is
    /// precisely that a chunk which already succeeded must go through
    /// this, not through the unresolved-tail's blanket "count everything
    /// as failed" branch.
    ///
    /// `entry` is `None` for a position the leg never got an answer for
    /// (a connection failure), treated exactly like a `W` — unresolved —
    /// except that the tracker remembers which of the two it was. A
    /// position with a real `S` answer is recorded as acknowledged by
    /// `owner` in `tracker` (when there is one — a fire-and-forget leg
    /// passes `None`) so the retry pass skips it.
    fn apply_multi_set_leg_entry(
        &self,
        owner: &str,
        idx: usize,
        is_primary: bool,
        entry: Option<&MultiEntry>,
        outcome: &mut MultiSetLegOutcome,
        tracker: Option<&MultiSetTracker>,
    ) {
        let unresolved = entry.is_none_or(|entry| matches!(entry, MultiEntry::WrongNode));
        if !unresolved {
            if let Some(tracker) = tracker {
                let mut inner = tracker.inner.lock().unwrap();
                inner
                    .acknowledged
                    .entry(idx)
                    .or_default()
                    .insert(owner.to_string());
                if is_primary {
                    inner.primary_acknowledged.insert(idx);
                }
            }
            return;
        }
        if !is_primary {
            self.count_replica_failure();
            // Issue #2308: a refusal (not an unreachable owner) means the
            // list this pass routed by is stale. (An unanswered key of a
            // leg whose owner the list has since dropped is added by
            // `run_multi_set_leg`, issue #2332.)
            if matches!(entry, Some(MultiEntry::WrongNode)) {
                outcome.refused.push(idx);
                if let Some(tracker) = tracker {
                    tracker.inner.lock().unwrap().replica_refused.insert(idx);
                }
            }
            return;
        }
        if let Some(tracker) = tracker {
            let mut inner = tracker.inner.lock().unwrap();
            if entry.is_none() {
                inner.primary_unreachable.insert(idx);
            } else {
                inner.primary_unreachable.remove(&idx);
            }
        }
        outcome.retry.push(idx);
    }

    /// Dispatches one owner's `o` sub-batch (via
    /// [`Self::multi_set_chunked`]) and returns what it left to do: the
    /// primary-held keys that need retrying, and the replica-held keys
    /// the owner refused with `W` (issue #2308's follow-up). Every
    /// replica-held key's failure or `W` is counted in
    /// `stats().replica_write_failures`, mirroring [`Self::write`]'s own
    /// stance for single-key set.
    ///
    /// Issue #411: a connection-level failure only affects the chunk(s)
    /// that never got a response — `multi_set_chunked`'s `Err` carries
    /// every entry from the chunk(s) that landed first, and those go
    /// through the exact same [`Self::apply_multi_set_leg_entry`] rule
    /// the fully-resolved path uses. Only the unresolved tail is treated
    /// key-by-key as an outright failure (a connection-level failure
    /// doesn't distinguish primary- from replica-held keys within the
    /// SAME sub-frame). Before this fix, ANY chunk failing counted the
    /// whole leg — including keys an earlier chunk had already stored —
    /// as failed, double-counting `stats().replica_write_failures` and
    /// needlessly retrying already-stored primary keys.
    async fn run_multi_set_leg(
        &self,
        namespace: &[u8],
        name: &str,
        batch: &MultiSetOwnerBatch,
        ttl_seconds: u64,
        tracker: Option<&MultiSetTracker>,
        call: &WriteCall,
    ) -> MultiSetLegOutcome {
        let progress = LegProgress::new(&batch.indices, &batch.is_primary);
        let leg = AwaitedReplicaLeg {
            inner: &self.inner,
            short_if_cancelled: || {
                tracker.map_or(0, |tracker| {
                    let answered = tracker.primary_answered();
                    progress.replicas_left_short(|idx| answered.contains(&idx))
                })
            },
            answered: false,
        };
        let mut outcome = MultiSetLegOutcome::default();
        let mut lost = Vec::new();
        let (entries, failure) = match self
            .multi_set_chunked(
                Some(name),
                namespace,
                &batch.keys,
                &batch.values,
                ttl_seconds,
                &mut lost,
                BatchAdmission::Leg {
                    call,
                    node: name,
                    namespace,
                },
                |entries| {
                    let primaries = progress.record(entries);
                    if let Some(tracker) = tracker {
                        let mut inner = tracker.inner.lock().unwrap();
                        inner.primary_acknowledged.extend(primaries);
                    }
                },
            )
            .await
        {
            Ok(entries) => (entries, None),
            Err((partial_entries, connection_failure)) => {
                (partial_entries, Some(connection_failure))
            }
        };
        // Issue #2332: the keys this leg left unanswered (chunks never
        // sent included) are followed up like refused ones when the
        // failure is a refresh dropping the owner.
        let left = match &failure {
            Some(failure) => self.left_the_list(name, failure).await,
            None => false,
        };
        leg.answered();
        if let Some(tracker) = tracker {
            let mut inner = tracker.inner.lock().unwrap();
            if batch.is_primary.iter().skip(entries.len()).any(|&p| p) {
                inner.last_primary_failure = failure;
            }
            inner.primary_lost.extend(
                lost.into_iter()
                    .filter(|&i| batch.is_primary[i])
                    .map(|i| batch.indices[i]),
            );
        }
        for (i, (&idx, &is_primary)) in batch.indices.iter().zip(&batch.is_primary).enumerate() {
            self.apply_multi_set_leg_entry(
                name,
                idx,
                is_primary,
                entries.get(i),
                &mut outcome,
                tracker,
            );
            if left && !is_primary && entries.get(i).is_none() {
                outcome.refused.push(idx);
                if let Some(tracker) = tracker {
                    tracker.inner.lock().unwrap().replica_refused.insert(idx);
                }
            }
        }
        outcome
    }

    /// Atomically adds `delta` (negative decrements — there is no separate
    /// wire opcode; see [`Self::decr`]) to the integer counter stored at
    /// `key`, and returns its new value — or `None` if the key is missing
    /// or expired, exactly like [`Self::get`]/[`Self::get_bytes`]'s own
    /// miss convention (issue #129's `N`). [`Error::NotNumeric`] if the
    /// key exists but its stored value isn't a plain signed-decimal
    /// integer, or applying `delta` would overflow `i64` (issue #129's
    /// `T`).
    ///
    /// **Incompatible with value compression** (issue #321):
    /// [`Error::CompressionIncompatible`] immediately, before any I/O, if
    /// this client was built with `compress(true)` — disable `compress` or
    /// use a separate client for counters.
    ///
    /// **As volatile as [`Self::set`], not a durable counter**: LRU
    /// eviction and TTL expiry reclaim an incremented value exactly like
    /// any other entry. Good for rate limiting or approximate counters;
    /// never for a count that must survive eviction (billing, inventory).
    ///
    /// In cluster mode, only the key's primary owner ever runs the
    /// increment — replicas receive its literal new value as an ordinary
    /// `set` instead of replaying the increment themselves, which is what
    /// keeps every replica byte-identical to the primary rather than
    /// letting them drift (see `incr_once`'s own doc comment for the full
    /// reasoning).
    ///
    /// **At-least-once, not exactly-once, under connection loss** (issue
    /// #225): `incr`/`decr` are not idempotent — replaying one would
    /// double-apply `delta` — so unlike `get`/`set`/`delete`, this SDK
    /// never silently retries an increment whose request had already been
    /// fully written to the socket when the connection was lost, since
    /// the server may have already applied it before the reply went
    /// missing. That case surfaces as a plain `Err(Error::ConnectionLost)`
    /// rather than a redial-and-retry; only a connection already dead
    /// *before* this call's request could reach it (the idle-FIN case) is
    /// retried, since nothing could have been applied yet. On
    /// `Err(Error::ConnectionLost)`, the counter may or may not have
    /// actually changed — check with a subsequent `get` if that matters
    /// to the caller.
    pub async fn incr(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<Option<i64>> {
        self.incr_in(DEFAULT_NAMESPACE, key, delta).await
    }

    /// `incr(key, -delta)` — decrementing is never a separate wire opcode
    /// (issue #129's `i` is the only INCR frame), just a negated delta on
    /// the same one. `Err(Error::InvalidArgument)` for `delta ==
    /// i64::MIN`, which has no valid `i64` negation.
    pub async fn decr(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<Option<i64>> {
        self.incr(key, negate_delta(delta)?).await
    }

    /// The shared implementation behind [`Self::incr`] and
    /// [`Namespace::incr`] (Namespaces, issue #105).
    ///
    /// Rejects outright, before any validation or I/O, when this client
    /// was built with `compress(true)` (issue #321): value compression has
    /// no marker byte on an INCR result, so a compressed replica write or a
    /// later `get` of the incremented key could never round-trip safely.
    async fn incr_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
        delta: i64,
    ) -> Result<Option<i64>> {
        if self.inner.compress {
            return Err(Error::CompressionIncompatible);
        }
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_operation_on_fresh_list().await?;
        let call = self.begin_write(namespace, &[key]);
        let result = self
            .with_cluster_retry(|| self.incr_once(&call, namespace, key, delta))
            .await;
        call.settle(matches!(result, Ok(Some(_))));
        result
    }

    /// The primary-then-replicate-result driver behind `incr_in` (issue
    /// #129). Deliberately *not* `write`'s same-op-to-every-owner shape:
    /// `i` goes to the primary only, and only once that succeeds does its
    /// literal new value get forwarded to the remaining owners as a `set`
    /// (`replicate_writes`, shared with `write`) — never replayed as
    /// another `i` there. Replaying the increment on a replica instead of
    /// forwarding the primary's result would let that replica drift from
    /// the primary (e.g. an earlier replica-leg write dropped after a
    /// transient failure, or the replica separately evicting and resetting
    /// the key) — forwarding the absolute result keeps every replica
    /// byte-identical to the primary, exactly like the node's own
    /// migration/decommission-handoff logic does server-side.
    ///
    /// A `NotFound`/`NotNumeric` primary outcome is returned as-is without
    /// touching any replica: nothing was written on the primary, so there
    /// is nothing to forward. On `WrongNode`/`ConnectionLost` from the
    /// primary leg, this propagates the error untouched — `with_cluster_retry`
    /// (in `incr_in`) is what refreshes the node list and retries the
    /// whole of this method once, which naturally retries only the
    /// primary leg again (replicas are never touched until a primary
    /// succeeds).
    async fn incr_once(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        delta: i64,
    ) -> Result<Option<i64>> {
        let owners = {
            let state = self.inner.state.lock().await;
            if let Target::Single { .. } = state.target {
                drop(state);
                let op = |connection: Arc<Connection>| async move {
                    connection.incr(namespace, key, delta).await
                };
                return Ok(self
                    .apply_reconnecting_no_replay(None, &op)
                    .await?
                    .map(|(value, _ttl_seconds)| value));
            }
            Self::owner_names(&state, namespace, key)
        };

        let Some((primary, replicas)) = owners.split_first() else {
            return Err(Error::ConnectionLost(
                "nanocached: no owner is reachable for this key".to_string(),
            ));
        };

        call.sent_to_primary(primary);
        let primary_op = |connection: Arc<Connection>| async move {
            call.answer_of(connection.incr(namespace, key, delta)).await
        };
        let Some((value, ttl_seconds)) = self
            .apply_reconnecting_no_replay(Some(primary), &primary_op)
            .await?
        else {
            return Ok(None);
        };
        call.reached(primary);
        call.settle(true);

        let value_bytes = value.to_string().into_bytes();
        let body = WriteBody::Set {
            value: &value_bytes,
            ttl_seconds: ttl_seconds.unwrap_or(0),
        };
        let refused = self
            .replicate_writes(call, namespace, key, replicas, body, primary_known(true))
            .await;
        self.finish_replica_writes(call, namespace, key, refused, true, body)
            .await;

        Ok(Some(value))
    }

    /// Compare-and-set (CAS, issue #141): stores `value` only if `key` is
    /// currently absent (including lazily expired) — `add`/`putIfAbsent`.
    /// Returns `true` if it was stored, `false` if the key already
    /// existed and nothing changed — a mismatch is a plain boolean
    /// outcome here, exactly like [`Self::delete`] returning `false`
    /// rather than erroring when there was nothing to delete, never an
    /// [`Error`]. `ttl_seconds == 0` means no expiry, exactly like
    /// [`Self::set`]. Transparently compresses `value` exactly like
    /// [`Self::set`] when `compress` is enabled.
    ///
    /// **This is not a distributed lock.** LRU eviction reclaims a key
    /// exactly as it would after a plain `set`, CAS or not: a key used as
    /// a lock (`put_if_absent` to acquire, a TTL to eventually release)
    /// that gets evicted under memory pressure lets a second caller's
    /// `put_if_absent` succeed while the first still believes it holds
    /// the lock — a silent double-acquisition CAS cannot detect. See
    /// docs/protocol.html#cas.
    ///
    /// **At-least-once, not exactly-once, under connection loss** (issue
    /// #225): CAS is not idempotent — replaying a `k` that already
    /// succeeded could report a now-stale condition as a mismatch — so
    /// unlike `get`/`set`/`delete`, this SDK never silently retries a CAS
    /// request whose bytes had already been fully written to the socket
    /// when the connection was lost, since the server may have already
    /// applied it before the reply went missing. That case surfaces as a
    /// plain `Err(Error::ConnectionLost)` rather than a redial-and-retry;
    /// only a connection already dead *before* this call's request could
    /// reach it (the idle-FIN case) is retried, since nothing could have
    /// been applied yet. On `Err(Error::ConnectionLost)`, whether the
    /// write actually happened is unknown — check with a subsequent
    /// `get`/`get_with_token` if that matters to the caller. This applies
    /// identically to [`Self::replace_if_present`], [`Self::replace`], and
    /// [`Self::delete_if_matches`].
    pub async fn put_if_absent(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<bool> {
        self.cas_set_in(
            DEFAULT_NAMESPACE,
            key,
            value,
            ttl_seconds,
            CasCondition::Absent,
        )
        .await
    }

    /// Compare-and-set (CAS, issue #141): stores `value` only if `key`
    /// currently holds any (unexpired) value, whatever it is — the
    /// two-argument `replace(key, value)`. Returns `true` if it was
    /// stored, `false` if the key was absent and nothing changed. See
    /// [`Self::put_if_absent`] for the shared mismatch-is-a-bool and
    /// not-a-distributed-lock and at-least-once-under-connection-loss
    /// notes, which apply here identically.
    pub async fn replace_if_present(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<bool> {
        self.cas_set_in(
            DEFAULT_NAMESPACE,
            key,
            value,
            ttl_seconds,
            CasCondition::Present,
        )
        .await
    }

    /// Compare-and-set (CAS, issue #141): stores `new_value` only if
    /// `key` currently holds an unexpired value whose content digest
    /// equals `expected` exactly — the three-argument `replace(key, old,
    /// new)`. Returns `true` if it was stored, `false` if the key's
    /// current value (or its absence) didn't match and nothing changed.
    /// See [`Self::put_if_absent`] for the shared mismatch-is-a-bool and
    /// not-a-distributed-lock and at-least-once-under-connection-loss
    /// notes, which apply here identically.
    ///
    /// `expected` accepts a [`CasToken`] from a prior
    /// [`Self::get_with_token`] — always correct, since it hashes the
    /// same wire bytes the server itself compares against — or a bare
    /// `[u8; 16]` digest computed directly via [`content_digest`] from a
    /// value this caller already holds. That second path is exactly as
    /// sensitive to encoding as memcached's own value-based CAS: it is
    /// only correct if re-serializing (and, with `compress` enabled,
    /// re-compressing) that value reproduces byte-identical output to
    /// what the server actually stores — true within one client sharing
    /// one serializer/compressor, not guaranteed across languages with
    /// client-side compression enabled. Prefer reading the token back via
    /// `get_with_token` whenever the caller has one available.
    pub async fn replace(
        &self,
        key: impl AsRef<[u8]>,
        expected: impl Into<CasToken>,
        new_value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<bool> {
        self.cas_set_in(
            DEFAULT_NAMESPACE,
            key,
            new_value,
            ttl_seconds,
            CasCondition::Digest(expected.into().digest()),
        )
        .await
    }

    /// The shared implementation behind [`Self::put_if_absent`]/
    /// [`Self::replace_if_present`]/[`Self::replace`] and their
    /// [`Namespace`] counterparts (Namespaces, issue #105).
    async fn cas_set_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
        condition: CasCondition,
    ) -> Result<bool> {
        let key = key.as_ref();
        let value = value.as_ref();
        // Raw size, before compression — see `set_in`.
        validate_key_and_value(namespace, key, value)?;
        let owned_compressed;
        let value: &[u8] = if self.inner.compress {
            owned_compressed =
                crate::compression::compress_value(value, self.inner.compression_threshold);
            &owned_compressed
        } else {
            value
        };
        self.before_operation_on_fresh_list().await?;
        let call = self.begin_write(namespace, &[key]);
        let result = self
            .with_cluster_retry(|| {
                self.cas_set_once(&call, namespace, key, value, ttl_seconds, condition)
            })
            .await;
        call.settle(matches!(result, Ok(true)));
        result
    }

    /// The primary-then-replicate-result driver behind `cas_set_in`
    /// (compare-and-set, issue #141) — mirrors `incr_once`'s shape
    /// exactly (see its own doc comment for the full reasoning): `k`
    /// goes to the primary only, and only once it succeeds does the
    /// literal value it just stored get forwarded to the remaining
    /// owners as a `set` (`replicate_writes`, shared with `write` and
    /// `incr_once`) — never replayed as another `k` there, since a
    /// replica evaluating `condition` against its own possibly-different
    /// copy could reach a different outcome than the primary just did. A
    /// mismatch (`Ok(false)`) touches no replica at all: nothing was
    /// written on the primary, so there is nothing to forward.
    async fn cas_set_once(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        value: &[u8],
        ttl_seconds: u64,
        condition: CasCondition,
    ) -> Result<bool> {
        let owners = {
            let state = self.inner.state.lock().await;
            if let Target::Single { .. } = state.target {
                drop(state);
                let op = |connection: Arc<Connection>| async move {
                    connection
                        .cas_set(namespace, key, value, condition, ttl_seconds)
                        .await
                };
                return self.apply_reconnecting_no_replay(None, &op).await;
            }
            Self::owner_names(&state, namespace, key)
        };

        let Some((primary, replicas)) = owners.split_first() else {
            return Err(Error::ConnectionLost(
                "nanocached: no owner is reachable for this key".to_string(),
            ));
        };

        call.sent_to_primary(primary);
        let primary_op = |connection: Arc<Connection>| async move {
            call.answer_of(connection.cas_set(namespace, key, value, condition, ttl_seconds))
                .await
        };
        let stored = self
            .apply_reconnecting_no_replay(Some(primary), &primary_op)
            .await?;
        if !stored {
            return Ok(false);
        }
        call.reached(primary);
        call.settle(true);

        let body = WriteBody::Set { value, ttl_seconds };
        let refused = self
            .replicate_writes(call, namespace, key, replicas, body, primary_known(true))
            .await;
        self.finish_replica_writes(call, namespace, key, refused, true, body)
            .await;

        Ok(true)
    }

    /// Compare-and-set (CAS, issue #141): removes `key` only if it
    /// currently holds an unexpired value whose content digest equals
    /// `expected` exactly — the two-argument `remove(key, old)`. Returns
    /// `true` if it was removed, `false` on a digest mismatch or a
    /// missing key — a mismatch is a plain boolean outcome, never an
    /// [`Error`], exactly like [`Self::delete`]'s own hit/miss
    /// convention. See [`Self::replace`]'s doc comment for `expected`'s
    /// [`CasToken`]-or-raw-digest acceptance and its encoding caveat, and
    /// [`Self::put_if_absent`]'s for the not-a-distributed-lock and
    /// at-least-once-under-connection-loss notes — both apply here
    /// identically (issue #225): a `Err(Error::ConnectionLost)` from this
    /// method means the delete may or may not have actually happened, and
    /// is never silently retried once its request was fully written.
    pub async fn delete_if_matches(
        &self,
        key: impl AsRef<[u8]>,
        expected: impl Into<CasToken>,
    ) -> Result<bool> {
        self.cas_delete_in(DEFAULT_NAMESPACE, key, expected.into().digest())
            .await
    }

    /// The shared implementation behind [`Self::delete_if_matches`] and
    /// [`Namespace::delete_if_matches`] (Namespaces, issue #105).
    async fn cas_delete_in(
        &self,
        namespace: &[u8],
        key: impl AsRef<[u8]>,
        digest: [u8; 16],
    ) -> Result<bool> {
        let key = key.as_ref();
        validate_key(namespace, key)?;
        self.before_operation_on_fresh_list().await?;
        let call = self.begin_write(namespace, &[key]);
        let result = self
            .with_cluster_retry(|| self.cas_delete_once(&call, namespace, key, digest))
            .await;
        call.settle(matches!(result, Ok(true)));
        result
    }

    /// The primary-then-replicate-result driver behind `cas_delete_in`
    /// (compare-and-set, issue #141) — see `cas_set_once`'s doc comment
    /// for the shared reasoning; a success here replicates as a plain
    /// `delete` instead of a `set`.
    async fn cas_delete_once(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        digest: [u8; 16],
    ) -> Result<bool> {
        let owners = {
            let state = self.inner.state.lock().await;
            if let Target::Single { .. } = state.target {
                drop(state);
                let op = |connection: Arc<Connection>| async move {
                    connection.cas_delete(namespace, key, digest).await
                };
                return self.apply_reconnecting_no_replay(None, &op).await;
            }
            Self::owner_names(&state, namespace, key)
        };

        let Some((primary, replicas)) = owners.split_first() else {
            return Err(Error::ConnectionLost(
                "nanocached: no owner is reachable for this key".to_string(),
            ));
        };

        call.sent_to_primary(primary);
        let primary_op = |connection: Arc<Connection>| async move {
            call.answer_of(connection.cas_delete(namespace, key, digest))
                .await
        };
        let deleted = self
            .apply_reconnecting_no_replay(Some(primary), &primary_op)
            .await?;
        if !deleted {
            return Ok(false);
        }
        call.reached(primary);
        call.settle(true);

        let refused = self
            .replicate_writes(
                call,
                namespace,
                key,
                replicas,
                WriteBody::Delete,
                primary_known(true),
            )
            .await;
        self.finish_replica_writes(call, namespace, key, refused, true, WriteBody::Delete)
            .await;

        Ok(true)
    }

    /// Flushes every namespace, the default one included, across every
    /// node (issue #106's `F`) — the whole store starts empty again.
    /// Deliberately not named `flush*` (the issue's own naming
    /// guidance): from the caller's side this is exactly "clear
    /// everything" the same way [`Namespace::clear`] is "clear this one
    /// namespace". Fans out to every node and requires all of them to
    /// ack, refreshing the node list once and retrying if any fail
    /// (`clear_fanout`, shared with [`Namespace::clear`]) — success here
    /// never means a partial clear.
    pub async fn clear_all(&self) -> Result<()> {
        self.before_operation_on_fresh_list().await?;
        self.clear_fanout(&self.begin_clear(None), None).await
    }

    /// The shared implementation behind [`Namespace::clear`] (issue
    /// #106's `c`) — drops every entry in `namespace` across every node.
    /// `namespace` empty clears the default namespace; this is
    /// deliberately not rejected, matching `namespace("")` itself being a
    /// valid (if trivial) handle.
    async fn clear_in(&self, namespace: &[u8]) -> Result<()> {
        validate_namespace_for_clear(namespace)?;
        self.before_operation_on_fresh_list().await?;
        self.clear_fanout(&self.begin_clear(Some(namespace)), Some(namespace))
            .await
    }

    /// A namespaced view onto this client (Namespaces, issue #105):
    /// `get`/`get_bytes`/`set`/`delete` on the returned [`Namespace`]
    /// behave exactly like this client's own, except every key is scoped
    /// to `ns` — the same key name under two different namespaces (or
    /// under no namespace at all) names two, or three, wholly independent
    /// entries. `ns` accepts the same key-ish types this crate accepts
    /// for keys; a `&str` is UTF-8 encoded. There is no length limit on
    /// `ns` beyond the request-size rules this crate already applies to
    /// key+value.
    ///
    /// `namespace("")` returns a handle equivalent to this client itself
    /// — the empty namespace is the default one every namespace-less call
    /// already uses, so it is not rejected. The handle is cheap (it
    /// shares this client's connections and routing, and opens no sockets
    /// of its own) and stays valid only as long as this client does:
    /// using it after [`Self::close`] fails with [`Error::AlreadyClosed`],
    /// exactly like calling this client's own methods after close.
    pub fn namespace(&self, ns: impl AsRef<[u8]>) -> Namespace {
        Namespace {
            client: self.clone(),
            namespace: Arc::from(ns.as_ref()),
        }
    }

    fn background_slot(&self, permit: OwnedSemaphorePermit) -> BackgroundSlot {
        BackgroundSlot {
            held: std::sync::Mutex::new(HeldSlot::Running(permit)),
            waiting: Arc::clone(&self.inner.waiting_follow_up_permits),
        }
    }

    fn begin_write<K: AsRef<[u8]>>(&self, namespace: &[u8], keys: &[K]) -> RunningCall {
        self.begin_call(namespace, keys, true)
    }

    fn begin_touch<K: AsRef<[u8]>>(
        &self,
        namespace: &[u8],
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> RunningCall {
        self.begin_call(namespace, keys, ttl_seconds == Some(0))
    }

    fn begin_call<K: AsRef<[u8]>>(
        &self,
        namespace: &[u8],
        keys: &[K],
        writes: bool,
    ) -> RunningCall {
        if !self.inner.fire_and_forget_replicas {
            return RunningCall::default();
        }
        self.inner.write_order.begin(namespace, keys, writes)
    }

    fn begin_clear(&self, namespace: Option<&[u8]>) -> RunningCall {
        if !self.inner.fire_and_forget_replicas {
            return RunningCall::default();
        }
        self.inner.write_order.begin_clear(namespace)
    }

    async fn before_operation(&self) -> Result<()> {
        if self.is_closed() {
            return Err(Error::AlreadyClosed);
        }
        self.refresh_if_stale().await;
        Ok(())
    }

    async fn before_touch(&self, ttl_seconds: Option<u64>) -> Result<()> {
        if ttl_seconds == Some(0) {
            self.before_operation_on_fresh_list().await
        } else {
            self.before_operation().await
        }
    }

    async fn before_operation_on_fresh_list(&self) -> Result<()> {
        if self.is_closed() {
            return Err(Error::AlreadyClosed);
        }
        if let Some(mut ended) = self.refresh_if_stale().await {
            let _ = ended.changed().await;
        }
        Ok(())
    }

    /// Runs the operation; on a `W` answer (stale routing) or a
    /// connection-level failure that exhausted the current ranking (e.g.
    /// the key's primary died), forces a node-list refresh and retries
    /// the whole operation once against the fresh ranking. The retry
    /// window for a dead node is therefore bounded by discovery's
    /// liveness timeout. A second failure after a fresh refresh
    /// propagates.
    ///
    /// Proxy mode (issue #122) gets its own branch here rather than
    /// reusing the cluster one: `state.target` is always `Target::Single`
    /// in proxy mode (a proxy is single-connection to this client), so
    /// `clustered` below is always false for it — without this branch a
    /// `ConnectionLost` would simply propagate after `apply_reconnecting`'s
    /// own same-address redial already failed, exactly like a genuine
    /// standalone node, with no way to fail over to a different proxy at
    /// all. `reconnect_proxy` is that failover: it re-fetches the roster
    /// and swaps onto another, randomly chosen, reachable proxy. It runs
    /// inside connection acquisition (`slot_connection`, issue #1845), so
    /// this branch only retries the operation once more, which acquires a
    /// connection and fails over there; it does not retry when a failover
    /// already found no proxy during the first attempt (issue #1864).
    /// `WrongNode` is not
    /// special-cased here — a well-behaved proxy never sends one (it owns
    /// every key), so one arriving anyway propagates rather than looping.
    /// A `ConnectionLostAfterSend` (issue #225) is deliberately excluded
    /// from every retry branch below — the outer refresh-and-retry this
    /// method performs would otherwise re-run a non-idempotent operation's
    /// `operation()` a second time (a *different* replay risk than
    /// `apply_reconnecting_no_replay`'s own, one layer up) after the
    /// server may already have applied the first attempt. It falls
    /// straight to the final arm instead, and — like every other error —
    /// is downgraded to a plain `ConnectionLost` before returning, so this
    /// method's own caller-visible error type never depends on which of
    /// the two variants actually occurred.
    async fn with_cluster_retry<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.with_cluster_retry_undowngraded(operation)
            .await
            .map_err(Self::downgrade_sent_error)
    }

    /// [`Self::with_cluster_retry`] without the final downgrade: the error
    /// of the last attempt as the connection layer reported it, so an
    /// expiring touch can tell a primary leg whose reply was lost after the
    /// send ([`Self::lost_after_send`]) from one that never left (issue
    /// #2141). The caller must downgrade it before returning.
    async fn with_cluster_retry_undowngraded<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let failovers_failed = self.inner.proxy_failovers_failed.load(Ordering::SeqCst);
        match operation().await {
            Ok(value) => Ok(value),
            // Issue #1864: connection acquisition (`slot_connection`) is
            // where proxy mode fails over (#1845), so the retry below reaches
            // another proxy through it. If a failover already came up empty
            // during this attempt there is no proxy to retry on: running it
            // again would only re-fetch `Q` (and count another refresh
            // failure) for the same answer.
            Err(error @ Error::ConnectionLost(_)) if self.inner.via_proxy => {
                if self.inner.proxy_failovers_failed.load(Ordering::SeqCst) == failovers_failed {
                    operation().await
                } else {
                    Err(error)
                }
            }
            Err(error @ (Error::WrongNode | Error::ConnectionLost(_))) => {
                let clustered =
                    matches!(self.inner.state.lock().await.target, Target::Cluster { .. });
                if !clustered {
                    Err(error)
                } else {
                    self.force_refresh().await;
                    operation().await
                }
            }
            Err(error) => Err(error),
        }
    }

    fn owner_names(state: &State, namespace: &[u8], key: &[u8]) -> Vec<String> {
        match &state.target {
            Target::Single { .. } => Vec::new(),
            Target::Cluster {
                ring, replication, ..
            } => ring
                .owners(namespace, key, *replication)
                .into_iter()
                .map(str::to_string)
                .collect(),
        }
    }

    /// Asks the key's owners in rank order. `Error::WrongNode` ends the
    /// walk, so that the caller refreshes the node list; `after_refresh`
    /// (the retry on the refreshed list) moves on to the next owner
    /// instead: a node restarted on the address of the owner the list still
    /// names answers `W` while a replica holds the key.
    async fn read(
        &self,
        namespace: &[u8],
        key: &[u8],
        after_refresh: bool,
    ) -> Result<(Option<Vec<u8>>, String)> {
        let owners = {
            let state = self.inner.state.lock().await;
            if let Target::Single { .. } = state.target {
                drop(state);
                let op = |connection: Arc<Connection>| async move {
                    connection.get(namespace, key).await
                };
                return self
                    .apply_reconnecting_keeping_timeout(None, &op)
                    .await
                    .map(|value| (value, String::new()));
            }
            Self::owner_names(&state, namespace, key)
        };

        // Hedged reads (issue #64): only once the key actually has a
        // second owner to hedge to — with a single owner (or in single-node
        // mode, already handled above) there is nobody to hedge to, so the
        // sequential path below runs exactly as before.
        if let Some(hedge_after) = self.inner.read_hedge_after {
            if owners.len() >= 2 {
                let asked_first = owners[0].clone();
                return self
                    .read_hedged(namespace, key, owners, hedge_after, after_refresh)
                    .await
                    .map(|value| (value, asked_first));
            }
        }

        // Owners in rank order; fall through only when an owner gave no
        // answer — a replica hedges against a dead holder, not a miss.
        let mut last_error: Option<Error> = None;
        for name in &owners {
            let op =
                |connection: Arc<Connection>| async move { connection.get(namespace, key).await };
            match self.apply_reconnecting(Some(name), &op).await {
                Ok(value) => return Ok((value, owners[0].clone())),
                Err(Error::WrongNode) if !after_refresh => return Err(Error::WrongNode),
                Err(error) => Self::keep_read_error(&mut last_error, error),
            }
        }
        Err(last_error.unwrap_or_else(|| {
            Error::ConnectionLost("nanocached: no owner is reachable for this key".to_string())
        }))
    }

    fn keep_read_error(last: &mut Option<Error>, error: Error) {
        if !matches!(last, Some(Error::WrongNode)) || matches!(error, Error::AlreadyClosed) {
            *last = Some(error);
        }
    }

    /// Hedged reads (issue #64): the read starts at `owners[0]` (the
    /// primary); if nothing has answered within `hedge_after`, the same
    /// read is also sent to `owners[1]`, and so on — one more owner every
    /// further `hedge_after` — until every owner is in flight or one
    /// settles the read. The first answer decides:
    ///
    /// - a hit (`Ok(Some(_))`) from any owner is final;
    /// - a miss (`Ok(None)`) is final only from the primary (the owner
    ///   named first by the ring, wherever `owners` now places it) — a
    ///   replica's miss is provisional (it may simply lack the
    ///   copy) and does not by itself end the read; it is accepted only
    ///   once every owner has answered or failed (`replica_missed` with no
    ///   owner left to try);
    /// - `Error::WrongNode` propagates immediately, exactly as the
    ///   sequential path's does, and with `after_refresh` hedges onward
    ///   like any other error;
    /// - any other error hedges onward immediately (the next owner, if
    ///   any, starts right away rather than waiting out the rest of the
    ///   interval, even while other legs are still in flight) and is
    ///   remembered as `last_error`.
    ///
    /// An owner with `HEDGE_SUSPECT_LATE_LEGS` late legs outstanding is
    /// tried last (`LateHedgeLegs::demote`), while the primary stays
    /// the owner whose miss is final.
    ///
    /// Every leg — including the ones still in flight once this method
    /// returns — is spawned via `spawn_hedge_leg` onto `hedged_reads`,
    /// never cancelled, and drained by `close()`. Once reads that returned
    /// have left `hedge_loser_cap` legs running, though, this method's own
    /// still-outstanding legs are awaited synchronously instead of left
    /// detached (`resolve_hedge_losers`, issue #276) — the read still
    /// completes correctly, it just stops accumulating background tasks.
    async fn read_hedged(
        &self,
        namespace: &[u8],
        key: &[u8],
        owners: Vec<String>,
        hedge_after: Duration,
        after_refresh: bool,
    ) -> Result<Option<Vec<u8>>> {
        // A miss is final only from the key's primary, which is tracked by
        // name: `owners` below may put a silent owner last.
        let primary = owners[0].clone();
        let owners = self.inner.late_hedge.demote(owners);
        // One entry per started leg, by index: see `LateHedgeLeg`. Every
        // leg still running when this method ends, however it ends, is
        // counted as detached (`HedgeReadLegs`).
        let mut legs = HedgeReadLegs {
            counts: &self.inner.late_hedge,
            legs: Vec::with_capacity(owners.len()),
        };
        let owned_namespace: Arc<[u8]> = Arc::from(namespace.to_vec());
        let owned_key: Arc<[u8]> = Arc::from(key.to_vec());
        let (tx, mut rx) = mpsc::unbounded_channel::<HedgeOutcome>();

        legs.legs.push(
            self.spawn_hedge_leg(
                Arc::clone(&owned_namespace),
                Arc::clone(&owned_key),
                owners[0].clone(),
                0,
                tx.clone(),
            )
            .await?,
        );
        let mut next_index = 1usize;
        // How many legs are currently in flight (spawned, no outcome
        // received yet) — once this hits zero with owners left to try,
        // the next one starts immediately rather than waiting out the
        // rest of the current hedge interval.
        let mut in_flight = 1usize;
        let mut last_error: Option<Error> = None;
        let mut replica_missed = false;

        loop {
            // The hedge interval is waited out while there is another
            // owner to start, and once more for a leg not yet counted as
            // late — the last owner started has no owner after it, but its
            // silence counts like any other's. With every owner started
            // and every leg counted, only the legs are waited for.
            let uncounted = legs
                .legs
                .iter()
                .any(|leg| leg.state.load(Ordering::SeqCst) == 0);
            let outcome = if next_index < owners.len() || uncounted {
                match tokio::time::timeout(hedge_after, rx.recv()).await {
                    Ok(Some(outcome)) => outcome,
                    // Every sender is a leg still counted in `in_flight`;
                    // this can't happen while any are outstanding. Kept as
                    // a defensive fallback rather than a panic.
                    Ok(None) => break,
                    Err(_elapsed) => {
                        // The hedge interval elapsed with no answer yet:
                        // every leg still running is late; then one more
                        // owner, if any, right away.
                        for leg in &legs.legs {
                            self.inner.late_hedge.add(leg);
                        }
                        if next_index < owners.len() {
                            legs.legs.push(
                                self.spawn_hedge_leg(
                                    Arc::clone(&owned_namespace),
                                    Arc::clone(&owned_key),
                                    owners[next_index].clone(),
                                    next_index,
                                    tx.clone(),
                                )
                                .await?,
                            );
                            next_index += 1;
                            in_flight += 1;
                        }
                        continue;
                    }
                }
            } else {
                match rx.recv().await {
                    Some(outcome) => outcome,
                    None => break,
                }
            };
            in_flight -= 1;

            let failed = match outcome.result {
                // Issue #1164: a leg that panicked is surfaced to the
                // caller, not hedged around.
                Err(error) if outcome.panicked => {
                    self.resolve_hedge_losers(&mut rx, in_flight).await;
                    return Err(error);
                }
                Ok(Some(value)) => {
                    self.resolve_hedge_losers(&mut rx, in_flight).await;
                    return Ok(Some(value));
                }
                Ok(None) if owners[outcome.index] == primary => {
                    self.resolve_hedge_losers(&mut rx, in_flight).await;
                    return Ok(None);
                }
                Ok(None) => {
                    replica_missed = true;
                    false
                }
                Err(Error::WrongNode) if !after_refresh => {
                    self.resolve_hedge_losers(&mut rx, in_flight).await;
                    return Err(Error::WrongNode);
                }
                Err(error) => {
                    Self::keep_read_error(&mut last_error, error);
                    true
                }
            };

            // A failed leg is replaced by the next owner, if any is left,
            // immediately, even while other legs (a silent primary) are
            // still in flight. Once everything in flight has answered or
            // failed (a provisional replica miss included), the next
            // owner gets its turn immediately too, instead of waiting out
            // the rest of the interval.
            if failed || in_flight == 0 {
                if next_index < owners.len() {
                    legs.legs.push(
                        self.spawn_hedge_leg(
                            Arc::clone(&owned_namespace),
                            Arc::clone(&owned_key),
                            owners[next_index].clone(),
                            next_index,
                            tx.clone(),
                        )
                        .await?,
                    );
                    next_index += 1;
                    in_flight += 1;
                } else if in_flight == 0 {
                    break;
                }
            }
        }

        if replica_missed {
            return Ok(None);
        }
        Err(last_error.unwrap_or_else(|| {
            Error::ConnectionLost("nanocached: no owner is reachable for this key".to_string())
        }))
    }

    /// Issue #276: `read_hedged` has already decided its answer, with
    /// `in_flight` of its own `legs` still running (already spawned into
    /// `hedged_reads` by `spawn_hedge_leg`). Normally they're simply left
    /// running — detached, in the background, for `close()` to eventually
    /// drain, same as always — and counted in `LateHedgeLegs::detached`
    /// until they finish. But past `hedge_loser_cap` legs already left
    /// running that way (the legs of reads still in flight are not
    /// accumulation and do not count, so a burst of concurrent reads
    /// cannot by itself force every read to wait for its slow loser),
    /// leaving more of them detached would let one persistently slow
    /// owner accumulate one abandoned task per hedged call forever.
    /// Instead, this read's own remaining legs are drained right here —
    /// via `rx`, the same channel every leg already reports its outcome
    /// to — before returning, so the call still completes correctly, it
    /// just stops detaching. Outcomes are discarded either way: a loser's
    /// result was never going to be used.
    async fn resolve_hedge_losers(
        &self,
        rx: &mut mpsc::UnboundedReceiver<HedgeOutcome>,
        in_flight: usize,
    ) {
        if in_flight == 0 {
            return;
        }
        // Under the cap the legs are left running; `read_hedged`'s
        // `HedgeReadLegs` counts them as it returns.
        if self.inner.late_hedge.detached.load(Ordering::SeqCst) < self.inner.hedge_loser_cap {
            return;
        }
        for _ in 0..in_flight {
            let _ = rx.recv().await;
        }
    }

    /// Starts one hedge leg against `owners[index]`. Spawned onto
    /// `hedged_reads` rather than a bare `tokio::spawn` so `close()` can
    /// find and drain it (exactly as it drains a fire-and-forget replica
    /// write) even if `read_hedged` has already returned by the time this
    /// leg finishes — the losing leg of a hedge is never cancelled,
    /// because dropping a request mid-write could desync the connection
    /// for whatever else is queued behind it (see
    /// `Connection::request_uncapped`'s `WriteGuard`). Its outcome is
    /// delivered back over `tx`, tagged with `index`; if the read has
    /// already decided and dropped its receiver, the send simply fails
    /// and is ignored — the result is discarded either way.
    async fn spawn_hedge_leg(
        &self,
        namespace: Arc<[u8]>,
        key: Arc<[u8]>,
        name: String,
        index: usize,
        tx: mpsc::UnboundedSender<HedgeOutcome>,
    ) -> Result<Arc<LateHedgeLeg>> {
        let client = self.clone();
        let late = self.inner.late_hedge.new_leg(name.clone());
        let guard_late = Arc::clone(&late);
        let mut hedged = self.inner.hedged_reads.lock().await;
        // Reap legs that finished since the last time anyone looked
        // (issue #180): nothing else calls `join_next` outside `close()`,
        // so without this the JoinSet grows for the lifetime of the
        // client on any long-lived hedged-read workload. `try_join_next`
        // never awaits, so this can't stall a leg that's still running,
        // and it runs before the `closed` recheck below — reaping is
        // unconditional and has no bearing on the close/closed ordering
        // that recheck protects.
        while hedged.try_join_next().is_some() {}
        // Re-check `closed` *after* taking the lock `close()` drains the
        // JoinSet under (issue #91): `close()` sets `closed` before it
        // acquires this lock (see `close()`), so a leg that gets the lock
        // while closed must not spawn — it would run against connections
        // teardown is about to close and never be awaited by the drain that
        // has already run (or is about to). Mirrors the background-replica
        // recheck. If `closed` is still false here, `close()` hasn't taken
        // this lock yet, so the task added below is in the JoinSet before
        // that drain and is awaited by it.
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(Error::AlreadyClosed);
        }
        hedged.spawn(async move {
            // Issue #1164: whatever happens to this task, the reader gets
            // an outcome (see `HedgeLegGuard`).
            let guard = HedgeLegGuard {
                tx,
                index,
                sent: false,
                late: guard_late,
            };
            let leg = async {
                if PANIC_HEDGE_LEG_ARMED.load(Ordering::SeqCst)
                    && PANIC_HEDGE_LEG_FOR.lock().is_ok_and(|hook| {
                        hook.as_ref()
                            .is_some_and(|(k, i)| k.as_slice() == &*key && *i == index)
                    })
                {
                    panic!("injected hedge leg panic (test hook)");
                }
                let op = move |connection: Arc<Connection>| {
                    let namespace = Arc::clone(&namespace);
                    let key = Arc::clone(&key);
                    async move { connection.get(&namespace, &key).await }
                };
                client.apply_reconnecting(Some(&name), &op).await
            };
            // The panic is caught here rather than left to the JoinSet:
            // its `JoinError` is only ever seen by whoever reaps the set
            // (`try_join_next` above, `close()`), neither of which is the
            // caller waiting on this leg. The panic hook has already
            // printed the message and location to stderr.
            match catch_panic(leg).await {
                Ok(result) => guard.send(result, false),
                Err(payload) => guard.send(
                    Err(Error::Protocol(format!(
                        "nanocached: hedged read leg panicked: {}",
                        panic_message(payload.as_ref())
                    ))),
                    true,
                ),
            }
        });
        Ok(late)
    }

    async fn write<T, F, Fut>(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        body: WriteBody<'_>,
        op: F,
    ) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        // A touch that expires its entry (`Some(0)`, issue #901) is not
        // safe to resend once its frame was written: the node may have
        // applied it, and the resend would find the key gone (a `false`
        // from `touch`, a miss and a lost value from `get_and_touch`). Its
        // primary leg therefore uses the not-sent boundary of `incr`
        // (issue #484); `with_cluster_retry` skips its own retry for the
        // undowngraded error the same way. Replica legs stay replayable.
        let replay_primary = !matches!(
            body,
            WriteBody::Touch {
                ttl_seconds: Some(0)
            }
        );
        // A delete is resent like a `set` (a lost reply may then answer
        // `false`, the accepted #1714 case) but shares the expiring
        // touch's primary-first fan-out below.
        let replicas_after_primary = !replay_primary || matches!(body, WriteBody::Delete);
        let owners = {
            let state = self.inner.state.lock().await;
            if let Target::Single { .. } = state.target {
                drop(state);
                return if replay_primary {
                    self.apply_reconnecting_keeping_timeout(None, &op).await
                } else {
                    self.apply_reconnecting_no_replay(None, &op).await
                };
            }
            Self::owner_names(&state, namespace, key)
        };

        let Some((primary, replicas)) = owners.split_first() else {
            return Err(Error::ConnectionLost(
                "nanocached: no owner is reachable for this key".to_string(),
            ));
        };

        call.sent_to_primary(primary);
        let op = &op;
        let op = |connection: Arc<Connection>| async move { call.attempted(op(connection).await) };

        // A delete or a touch that expires its entry (issue #934) fans out
        // to the other owners only once the primary has answered. The
        // replicas used to be sent theirs concurrently with the primary,
        // so a primary that could not be reached or answered `W` from a
        // stale ring left a replica that had already deleted or expired
        // its copy: the reroute then reached that replica as the new
        // primary and found nothing (a `false` from `delete`, a miss with
        // the value consumed and never returned from `get_and_touch`).
        // Primary first means a failed or misrouted primary leg is
        // rerouted with no replica written yet (`with_cluster_retry` runs
        // this again over the refreshed ring), as `incr_once` does for its
        // replicas. The deferred replica legs run outside the order the
        // pipelined connections otherwise give a key's operations, the
        // same class as the retry paths. A `set` and a positive or removed
        // TTL keep the concurrent fan-out below.
        if replicas_after_primary {
            let result = if replay_primary {
                self.apply_reconnecting(Some(primary), &op).await
            } else {
                self.apply_reconnecting_no_replay(Some(primary), &op).await
            };
            if result.is_ok() {
                call.settle(true);
                // The ring in force now, not the one the primary was
                // picked from: every owner but the one that answered.
                let others: Vec<String> = {
                    let state = self.inner.state.lock().await;
                    Self::owner_names(&state, namespace, key)
                        .into_iter()
                        .filter(|name| name != primary)
                        .collect()
                };
                let refused = self
                    .replicate_writes(call, namespace, key, &others, body, primary_known(true))
                    .await;
                self.finish_replica_writes(call, namespace, key, refused, true, body)
                    .await;
            }
            return result;
        }

        // Fan out to the replicas concurrently with the primary write —
        // `set` and a non-expiring touch are idempotent, so replaying the
        // same op on a replica regardless of how the primary leg turns out
        // is safe.
        // `replicate_writes` is shared with `incr_once` (issue #129),
        // which instead awaits it only *after* its own primary leg has
        // already succeeded — see that method's own doc comment for why
        // incr can't reuse this concurrent-with-primary shape.
        let primary_write = async {
            if replay_primary {
                self.apply_reconnecting(Some(primary), &op).await
            } else {
                self.apply_reconnecting_no_replay(Some(primary), &op).await
            }
        };
        let (primary_settled, primary_outcome) = tokio::sync::watch::channel(None);
        let primary_write = async {
            let result = primary_write.await;
            if result.is_ok() {
                call.settle(true);
            }
            primary_settled.send_replace(Some(result.is_ok()));
            result
        };
        let replica_writes =
            self.replicate_writes(call, namespace, key, replicas, body, primary_outcome);

        let (primary_result, refused) = tokio::join!(primary_write, replica_writes);
        self.finish_replica_writes(call, namespace, key, refused, primary_result.is_ok(), body)
            .await;
        primary_result
    }

    /// Fans `body` (a literal `set`, `delete` or touch) out to
    /// `replicas`, best-effort: every failure is counted in
    /// `stats().replica_write_failures` so operators can spot silently
    /// degrading replication, and never fails the caller (client-side
    /// replication). A dead replica just leaves the key under-replicated
    /// until the next node-list refresh; a replica that answers `W` (a
    /// stale list) gets the follow-up of [`Self::send_to_added_owners`]
    /// (issue #2308): a detached leg runs it itself, and for the awaited
    /// legs the sent set is returned for [`Self::finish_replica_writes`].
    ///
    /// Fire-and-forget replica writes: with `fire_and_forget_replicas`, up
    /// to `background_replica_cap` legs run detached on their own tokio
    /// task instead of being awaited below — past that cap, further legs
    /// fall back to the synchronous path exactly as with the option off.
    ///
    /// Issue #424: the synchronous path (`fire_and_forget_replicas` off,
    /// or the background-replica permit pool exhausted) fans every leg
    /// out concurrently with `join_all`, matching
    /// [`Self::clear_fanout_once`]'s own N-node fan-out — a write at
    /// replication factor R pays `max()` of one round trip beyond the
    /// primary, not R-1 sequential ones. Per-leg error/stat handling is
    /// unchanged: each leg's own `apply_reconnecting` outcome still
    /// counts into `stats().replica_write_failures` independently.
    ///
    /// Shared between `write` (called concurrently with the primary leg,
    /// since `set`/`delete` are idempotent and safe to replay regardless
    /// of the primary's own outcome) and `incr_once` (issue #129, called
    /// only once the primary's `i` has already produced a value — an
    /// `incr` replica leg is always a `set` of that literal value, never
    /// another `i`, so this only ever sees `WriteBody::Set` from that
    /// caller).
    async fn replicate_writes(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        replicas: &[String],
        body: WriteBody<'_>,
        primary_outcome: PrimaryOutcome,
    ) -> Option<SentOwners> {
        // Every owner this call sends the write to, for the follow-up
        // after a refused leg (issue #2308).
        let sent: SentOwners = Arc::new(std::sync::Mutex::new(
            std::iter::once(call.primary())
                .chain(replicas.iter().cloned())
                .collect(),
        ));
        // Names that end up needing the synchronous path this call
        // (fire-and-forget off, or its permit pool was exhausted this
        // time) — collected instead of awaited inline in the loop below
        // so they can be fanned out concurrently afterward (issue #424).
        let mut sync_names: Vec<&str> = Vec::new();
        for name in replicas {
            if self.inner.fire_and_forget_replicas {
                if let Ok(permit) =
                    Arc::clone(&self.inner.background_replica_permits).try_acquire_owned()
                {
                    // Re-check `closed` *after* taking the permit, the
                    // same ordering Go's SDK gets from re-checking under
                    // the lock `Close()` holds: `close()` sets `closed`
                    // before draining permits, so if we still see it
                    // clear here, `close()`'s drain is guaranteed to wait
                    // for this permit; if it's already set, `close()` may
                    // have passed its drain, so we must not spawn a
                    // detached task it won't await — fall back to the
                    // synchronous path (issue #47 item 3). SeqCst on both
                    // sides makes the permit acquisition and this load
                    // totally ordered against `close()`'s swap+drain.
                    if self.inner.closed.load(Ordering::SeqCst) {
                        drop(permit);
                    } else {
                        let client = self.clone();
                        let name = name.clone();
                        let namespace = namespace.to_vec();
                        let key = key.to_vec();
                        let body = body.to_owned();
                        let sent = Arc::clone(&sent);
                        let primary_outcome = primary_outcome.clone();
                        let call = Arc::clone(call);
                        tokio::spawn(async move {
                            let slot = client.background_slot(permit); // held until this task finishes
                            let body = body.as_body();
                            match client
                                .send_replica_leg(&call, &name, &namespace, &key, &body)
                                .await
                            {
                                Ok(()) => {}
                                // The follow-up runs in this detached task,
                                // as unordered as the leg itself, once the
                                // primary has answered, and not when it
                                // failed: as for an awaited leg
                                // (`finish_replica_writes`), the retry
                                // reaches the added owners itself. A
                                // connection error on a member the list
                                // has since dropped counts as a `W`
                                // (issue #2332).
                                Err(error) => {
                                    client.count_replica_failure();
                                    if client.followed_up(&name, &error).await
                                        && client
                                            .settled_unless_closed(primary_succeeded(
                                                primary_outcome,
                                            ))
                                            .await
                                            .is_some()
                                    {
                                        client
                                            .send_to_added_owners(
                                                &call,
                                                Some(&slot),
                                                &namespace,
                                                &key,
                                                &sent,
                                                &body,
                                            )
                                            .await;
                                    }
                                }
                            }
                        });
                        continue;
                    }
                }
            }
            sync_names.push(name.as_str());
        }

        if sync_names.is_empty() {
            return None;
        }
        let primary_ok = || *primary_outcome.borrow() == Some(true);
        let refused =
            futures_util::future::join_all(sync_names.iter().map(|&name| {
                self.await_replica_leg(call, name, namespace, key, &body, primary_ok)
            }))
            .await
            .contains(&true);
        // The caller follows up (`finish_replica_writes`) once it knows
        // the primary's outcome.
        refused.then_some(sent)
    }

    /// Issue #2308's follow-up to an awaited replica leg that answered `W`
    /// (`refused`, from [`Self::replicate_writes`]), run once the primary's
    /// outcome is known and awaited, so the caller's next write to the key
    /// is not overtaken by it. Not run when the primary failed: the retry
    /// over the refreshed list reaches the added owners itself, and
    /// following up as well would send them the write twice, the second
    /// copy possibly over a newer concurrent write.
    async fn finish_replica_writes(
        &self,
        call: &Arc<WriteCall>,
        namespace: &[u8],
        key: &[u8],
        refused: Option<SentOwners>,
        primary_ok: bool,
        body: WriteBody<'_>,
    ) {
        if let (Some(sent), true) = (refused, primary_ok) {
            self.send_to_added_owners(call, None, namespace, key, &sent, &body)
                .await;
        }
    }

    /// Returns whether the leg is to be followed up. A failure is counted,
    /// and so is a leg dropped before its answer once `primary_ok`: the
    /// replica may lack a write its primary has.
    async fn await_replica_leg(
        &self,
        call: &WriteCall,
        name: &str,
        namespace: &[u8],
        key: &[u8],
        body: &WriteBody<'_>,
        primary_ok: impl Fn() -> bool,
    ) -> bool {
        let leg = AwaitedReplicaLeg {
            inner: &self.inner,
            short_if_cancelled: || primary_ok().into(),
            answered: false,
        };
        let outcome = self
            .send_replica_leg(call, name, namespace, key, body)
            .await;
        leg.answered();
        match outcome {
            Ok(()) => false,
            Err(error) => {
                self.count_replica_failure();
                self.followed_up(name, &error).await
            }
        }
    }

    async fn send_replica_leg(
        &self,
        call: &WriteCall,
        name: &str,
        namespace: &[u8],
        key: &[u8],
        body: &WriteBody<'_>,
    ) -> Result<()> {
        let admit = || call.sending_to(name);
        match self
            .apply_body(name, namespace, key, body, Some(&admit))
            .await
        {
            Err(Error::NotAdmitted) => Ok(()),
            answer => answer,
        }
    }

    /// Sends `body` to one owner, redialing once like every replica leg.
    async fn apply_body(
        &self,
        name: &str,
        namespace: &[u8],
        key: &[u8],
        body: &WriteBody<'_>,
        admit: Admit<'_>,
    ) -> Result<()> {
        let op = |connection: Arc<Connection>| async move {
            match *body {
                WriteBody::Set { value, ttl_seconds } => {
                    connection
                        .set(namespace, key, value, ttl_seconds, admit)
                        .await
                }
                WriteBody::Delete => connection.delete(namespace, key, admit).await.map(|_| ()),
                WriteBody::Touch { ttl_seconds } => connection
                    .touch(namespace, key, ttl_seconds, admit)
                    .await
                    .map(|_| ()),
            }
        };
        self.apply_reconnecting(Some(name), &op).await
    }

    fn count_replica_failure(&self) {
        self.inner
            .stats
            .replica_write_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Issue #2342: what a detached replica follow-up waits on before it
    /// sends (its primary's outcome, or a batch's call), cut short by
    /// `close()`. `close()` collects every background permit before it
    /// closes any connection, and closing them is what would fail a
    /// primary that has not answered, so a leg left waiting would hold
    /// `close()` for the primary's whole request timeout — or for ever,
    /// when the caller keeps the write future without polling it, since
    /// the outcome is only sent from that future. Returns what `settled`
    /// resolved to, `None` (do not go on) once `close()` has started (a
    /// closing client does not refresh, so the follow-up would send
    /// nothing anyway).
    async fn settled_unless_closed<T>(
        &self,
        settled: impl std::future::Future<Output = Option<T>>,
    ) -> Option<T> {
        self.unless_closed(settled)
            .await
            .flatten()
            .filter(|_| !self.inner.closed.load(Ordering::SeqCst))
    }

    /// Whether a replica leg to `name` that failed with `error` gets the
    /// follow-up of [`Self::send_to_added_owners`]: the node answered `W`
    /// (issue #2308), or the leg failed with a connection error on a
    /// member the list no longer names (issue #2332, see
    /// [`Self::left_the_list`]).
    async fn followed_up(&self, name: &str, error: &Error) -> bool {
        matches!(error, Error::WrongNode) || self.left_the_list(name, error).await
    }

    /// Issue #2332: whether a replica leg to `name` that failed with
    /// `error` is followed up like one answered `W`. A refresh that drops
    /// a member closes its connection (`refresh_node_list`), failing the
    /// legs in flight on it, and the leg's own redial then finds no member
    /// of that name; the member had left, so it would have answered `W`.
    /// Only a connection error counts (not a node's `En`, which is a
    /// `Protocol` or `ServerTooOld` error), and only once the list no
    /// longer names the member: a leg to a member still listed (a dead
    /// node discovery has not dropped yet) is left short, as before. The
    /// refresh closes the connection and installs the new list under one
    /// hold of `state`, so a leg failed by that close reads the new list
    /// here.
    async fn left_the_list(&self, name: &str, error: &Error) -> bool {
        if !matches!(
            error,
            Error::ConnectionLost(_)
                | Error::ConnectionLostAfterSend(_)
                | Error::ConnectionLostTimedOut(_)
        ) {
            return false;
        }
        self.await_stale_refresh().await;
        match &self.inner.state.lock().await.target {
            Target::Cluster { members, .. } => !members.contains_key(name),
            Target::Single { .. } => false,
        }
    }

    /// Issue #2308: a replica leg answered `W` — the node no longer owns
    /// the key by its own view, so the list this call routed by is stale
    /// and an owner the current list has may never have been sent the
    /// write. Refreshes once (forced, with the usual single-flight and
    /// minimum interval) and sends `body` to every owner of the refreshed
    /// list that is not in `sent`. One round: a follow-up leg that fails,
    /// `W` included, only counts in `replica_write_failures`. Nothing is
    /// sent when the refreshed list names no other owner, nor once a later
    /// call has written the key (issue #2516): with
    /// `fire_and_forget_replicas` that call may already have been
    /// acknowledged by an added owner, which this older write would
    /// overwrite. The follow-up of a detached leg waits for a later call
    /// that has not been answered yet (one a call awaits does not, and
    /// counts as failed), and is checked again as its frame is written
    /// (`Connection::single_attempt`): a write that starts after that goes
    /// out behind it on the same connection.
    async fn send_to_added_owners(
        &self,
        call: &Arc<WriteCall>,
        slot: Option<&BackgroundSlot>,
        namespace: &[u8],
        key: &[u8],
        sent: &SentOwners,
        body: &WriteBody<'_>,
    ) {
        self.force_refresh().await;
        let claims: Vec<OwnerClaim> = {
            let state = self.inner.state.lock().await;
            let mut claimed = sent.lock().unwrap();
            Self::owner_names(&state, namespace, key)
                .into_iter()
                .filter(|name| claimed.insert(name.clone()))
                .map(|name| OwnerClaim::new(name, vec![Arc::clone(sent)]))
                .collect()
        };
        let legs = claims.into_iter().map(|claim| async move {
            let mut remaining = vec![key];
            let give_up = tokio::time::Instant::now() + self.inner.request_timeout;
            while let Some(ready) = self
                .ready_to_follow_up(call, slot, namespace, &mut remaining, |key| key, give_up)
                .await
            {
                let admit = || call.admits(&claim.owner, namespace, &ready, |key| key);
                match self
                    .apply_body(&claim.owner, namespace, key, body, Some(&admit))
                    .await
                {
                    Ok(()) => {}
                    Err(Error::NotAdmitted) => remaining.push(key),
                    Err(_) => self.count_replica_failure(),
                }
            }
            claim.complete();
        });
        futures_util::future::join_all(legs).await;
    }

    async fn ready_to_follow_up<T>(
        &self,
        call: &WriteCall,
        slot: Option<&BackgroundSlot>,
        namespace: &[u8],
        remaining: &mut Vec<T>,
        key_of: fn(&T) -> &[u8],
        give_up: tokio::time::Instant,
    ) -> Option<Vec<T>> {
        loop {
            let (ready, blocked, settled) =
                call.sort_follow_up(namespace, std::mem::take(remaining), key_of);
            *remaining = blocked;
            let left = ready.len() + remaining.len();
            if left == 0 {
                return None;
            }
            if tokio::time::Instant::now() >= give_up
                || ready.is_empty() && !slot.is_some_and(BackgroundSlot::park)
            {
                for _ in 0..left {
                    self.count_replica_failure();
                }
                return None;
            }
            if !ready.is_empty() {
                return Some(ready);
            }
            let settled = async {
                if let Some(mut settled) = settled {
                    let _ = settled.changed().await;
                }
            };
            let waited = tokio::time::timeout_at(give_up, self.unless_closed(settled)).await;
            if matches!(waited, Ok(None)) {
                return None;
            }
        }
    }

    /// [`Self::send_to_added_owners`] for the keys of a batched write that
    /// a replica refused: one forced refresh for all of them, then each
    /// key's body to the owners of the refreshed list not in its `sent`.
    /// Grouped per added owner into the batched frame the write itself
    /// used (`o` for a set, `y` for a touch), since a displaced replica
    /// refuses its whole share of a batch, not a key or two. A key a later
    /// call has written since is left out.
    async fn send_keys_to_added_owners(
        &self,
        call: &Arc<WriteCall>,
        slot: Option<&BackgroundSlot>,
        namespace: &[u8],
        items: Vec<AddedOwnersItem>,
    ) {
        if items.is_empty() {
            return;
        }
        self.force_refresh().await;
        let mut by_owner: HashMap<String, (OwnerClaim, Vec<&AddedOwnersItem>)> = HashMap::new();
        {
            let state = self.inner.state.lock().await;
            for item in &items {
                let mut sent = item.sent.lock().unwrap();
                for name in Self::owner_names(&state, namespace, &item.key) {
                    if sent.insert(name.clone()) {
                        let (claim, owned) = by_owner
                            .entry(name.clone())
                            .or_insert_with(|| (OwnerClaim::new(name, Vec::new()), Vec::new()));
                        claim.sent.push(Arc::clone(&item.sent));
                        owned.push(item);
                    }
                }
            }
        }
        let legs = by_owner.into_values().map(|(claim, items)| async move {
            let mut remaining = items;
            let give_up = tokio::time::Instant::now() + self.inner.request_timeout;
            while let Some(ready) = self
                .ready_to_follow_up(
                    call,
                    slot,
                    namespace,
                    &mut remaining,
                    |item| &item.key,
                    give_up,
                )
                .await
            {
                let admit = || call.admits(&claim.owner, namespace, &ready, |item| &item.key);
                let not_admitted = self
                    .send_items_to_owner(namespace, &claim.owner, &ready, Some(&admit))
                    .await;
                remaining.extend(not_admitted);
            }
            claim.complete();
        });
        futures_util::future::join_all(legs).await;
    }

    /// One added owner's share of [`Self::send_keys_to_added_owners`]:
    /// a batched set or touch when every item is one (with one TTL, as in
    /// the batch that produced them), one frame per key otherwise. Every
    /// key the owner does not store or touch counts in
    /// `replica_write_failures`, except the ones `admit` kept back, which
    /// are returned.
    async fn send_items_to_owner<'i>(
        &self,
        namespace: &[u8],
        name: &str,
        items: &[&'i AddedOwnersItem],
        admit: Admit<'_>,
    ) -> Vec<&'i AddedOwnersItem> {
        let set_ttl = match items.first().map(|item| &item.body) {
            Some(OwnedWriteBody::Set { ttl_seconds, .. }) => Some(*ttl_seconds),
            _ => None,
        };
        let all_sets = set_ttl.is_some_and(|ttl| {
            items.iter().all(|item| {
                matches!(item.body, OwnedWriteBody::Set { ttl_seconds, .. } if ttl_seconds == ttl)
            })
        });
        if let (true, Some(ttl_seconds)) = (all_sets, set_ttl) {
            let keys: Vec<Arc<[u8]>> = items.iter().map(|item| Arc::clone(&item.key)).collect();
            let values: Vec<Arc<[u8]>> = items
                .iter()
                .map(|item| match &item.body {
                    OwnedWriteBody::Set { value, .. } => Arc::from(value.as_slice()),
                    _ => unreachable!("checked above"),
                })
                .collect();
            let (entries, failure) = match self
                .multi_set_chunked(
                    Some(name),
                    namespace,
                    &keys,
                    &values,
                    ttl_seconds,
                    &mut Vec::new(),
                    BatchAdmission::FollowUp(admit),
                    |_| {},
                )
                .await
            {
                Ok(entries) => (entries, None),
                Err((entries, failure)) => (entries, Some(failure)),
            };
            return self.not_admitted(items, &entries, failure);
        }
        let touch_ttl = match items.first().map(|item| &item.body) {
            Some(OwnedWriteBody::Touch { ttl_seconds }) => Some(*ttl_seconds),
            _ => None,
        };
        let all_touches = touch_ttl.is_some_and(|ttl| {
            items.iter().all(
                |item| matches!(item.body, OwnedWriteBody::Touch { ttl_seconds } if ttl_seconds == ttl),
            )
        });
        if let (true, Some(ttl_seconds)) = (all_touches, touch_ttl) {
            let keys: Vec<Vec<u8>> = items.iter().map(|item| item.key.to_vec()).collect();
            let (entries, failure) = match self
                .multi_touch_chunked(
                    Some(name),
                    namespace,
                    &keys,
                    ttl_seconds,
                    false,
                    true,
                    BatchAdmission::FollowUp(admit),
                    |_| {},
                )
                .await
            {
                Ok(entries) => (entries, None),
                Err(failure) => (failure.entries, Some(failure.error)),
            };
            return self.not_admitted(items, &entries, failure);
        }
        let outcomes = futures_util::future::join_all(items.iter().map(|item| async move {
            let body = item.body.as_body();
            self.apply_body(name, namespace, &item.key, &body, admit)
                .await
        }))
        .await;
        let mut not_admitted = Vec::new();
        for (&item, outcome) in items.iter().zip(outcomes) {
            match outcome {
                Ok(()) => {}
                Err(Error::NotAdmitted) => not_admitted.push(item),
                Err(_) => self.count_replica_failure(),
            }
        }
        not_admitted
    }

    fn not_admitted<'i>(
        &self,
        items: &[&'i AddedOwnersItem],
        entries: &[MultiEntry],
        failure: Option<Error>,
    ) -> Vec<&'i AddedOwnersItem> {
        let mut not_admitted = Vec::new();
        for (position, &item) in items.iter().enumerate() {
            match entries.get(position) {
                Some(MultiEntry::WrongNode) => self.count_replica_failure(),
                Some(_) => {}
                None if matches!(failure, Some(Error::NotAdmitted)) => not_admitted.push(item),
                None => self.count_replica_failure(),
            }
        }
        not_admitted
    }

    /// Namespace clear / flush-everything fan-out (issue #106's `clear`/
    /// `clear_all`): unlike `write`'s `op`, a clear isn't key-addressed —
    /// a namespace's keys are spread over every node by HRW — so instead
    /// of picking owners for one key, this sends it to every node
    /// currently known and requires all of them to ack. `namespace` is
    /// `None` for `clear_all`.
    ///
    /// In single-node mode there is exactly one node, so this simply
    /// defers to `apply_reconnecting`'s own transparent redial-and-retry
    /// — the fan-out/refresh machinery below only makes sense once
    /// there's a node list to fan out over and refresh.
    ///
    /// On a cluster, if any node fails the first pass, the node list is
    /// refreshed once — the same path a `W`/dead-primary retry already
    /// uses (`refresh_node_list` counts a failed refresh in
    /// `stats().refresh_failures` on its own, so nothing extra is needed
    /// here) — and the whole fan-out is retried once more against every
    /// node of the *refreshed* list, not just the ones that failed: a
    /// clear is idempotent, so re-sending it to a node that already
    /// succeeded is harmless, and the refreshed list may not even be the
    /// same nodes. A node that still fails after that retry fails the
    /// whole call — this never returns success on a partial clear; the
    /// caller can simply retry the whole operation again.
    async fn clear_fanout(&self, call: &WriteCall, namespace: Option<&[u8]>) -> Result<()> {
        let single = matches!(self.inner.state.lock().await.target, Target::Single { .. });
        if single {
            return self.clear_node(call, None, namespace).await;
        }

        if self.clear_fanout_once(call, namespace).await.is_some() {
            self.force_refresh().await;
            if let Some(failed) = self.clear_fanout_once(call, namespace).await {
                return Err(Error::ConnectionLost(format!(
                    "nanocached: clear failed on node(s): {} (even after a node-list refresh and retry)",
                    failed.join(", ")
                )));
            }
        }
        Ok(())
    }

    async fn clear_node(
        &self,
        call: &WriteCall,
        node: Option<&str>,
        namespace: Option<&[u8]>,
    ) -> Result<()> {
        let op = |connection: Arc<Connection>| async move {
            let admit = || call.sending_to(node.unwrap_or_default());
            match namespace {
                Some(namespace) => connection.clear(namespace, Some(&admit)).await,
                None => connection.clear_all(Some(&admit)).await,
            }
        };
        self.apply_reconnecting(node, &op).await
    }

    /// One fan-out pass of the clear over every currently known cluster
    /// member, concurrently — every member is always attempted regardless
    /// of whether another already failed, so a single pass yields the
    /// complete failure list rather than just the first node to fail.
    /// `None` means every member acked; `Some` carries the names of the
    /// ones that didn't (a connection error, a mismatched reply, or —
    /// though the real protocol never sends one for `c`/`F` — anything
    /// else `apply_reconnecting` surfaces as an error).
    async fn clear_fanout_once(
        &self,
        call: &WriteCall,
        namespace: Option<&[u8]>,
    ) -> Option<Vec<String>> {
        let names: Vec<String> = match &self.inner.state.lock().await.target {
            Target::Single { .. } => return None,
            Target::Cluster { members, .. } => members.keys().cloned().collect(),
        };

        let outcomes = futures_util::future::join_all(names.iter().map(|name| async move {
            let answer = self.clear_node(call, Some(name), namespace).await;
            (name.as_str(), answer)
        }))
        .await;

        let failed: Vec<String> = outcomes
            .into_iter()
            .filter_map(|(name, result)| result.err().map(|_| name.to_string()))
            .collect();

        (!failed.is_empty()).then_some(failed)
    }

    /// Runs `op` against the slot's connection, retrying once on a
    /// connection-level failure: a Rust socket only learns of a peer FIN
    /// (e.g. the server's 60s idle timeout) on I/O, so lazy
    /// reconnect-on-use means the failed request poisons the connection,
    /// the redial replaces it, and the operation runs again. Safe because
    /// get/set/delete/clear are all idempotent — replaying one that
    /// actually reached the server before the reply was lost has no
    /// observable effect, so this retries on `ConnectionLostAfterSend`
    /// (issue #225) exactly the same as a plain `ConnectionLost`, and
    /// downgrades either variant back to a plain `ConnectionLost` before
    /// returning, so callers never see the internal distinction. `slot` is
    /// `None` in single mode.
    ///
    /// `incr`/`decr`, the CAS methods, and `delete_if_matches` are NOT
    /// idempotent and must never call this — see
    /// [`Self::apply_reconnecting_no_replay`].
    async fn apply_reconnecting<T, F, Fut>(&self, slot: Option<&str>, op: &F) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        // A `ConnectionLostTimedOut` is deliberately not retried: the peer
        // accepted the frame and simply never answered within the request
        // deadline, so a redial-and-resend would most likely stall for
        // another full deadline — see that variant's doc comment.
        self.apply_reconnecting_keeping_timeout(slot, op)
            .await
            .map_err(Self::downgrade_sent_error)
    }

    async fn apply_reconnecting_keeping_timeout<T, F, Fut>(
        &self,
        slot: Option<&str>,
        op: &F,
    ) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let result = match op(self.slot_connection(slot).await?).await {
            Err(Error::ConnectionLost(_)) | Err(Error::ConnectionLostAfterSend(_)) => {
                op(self.slot_connection(slot).await?).await
            }
            outcome => outcome,
        };
        result.map_err(|error| match error {
            Error::ConnectionLostTimedOut(_) => error,
            other => Self::downgrade_sent_error(other),
        })
    }

    /// As [`Self::apply_reconnecting`], but for the non-idempotent
    /// operations — `incr`/`decr`, `put_if_absent`/`replace_if_present`/
    /// `replace`, and `delete_if_matches` (issue #225): replaying one of
    /// these after the server already applied it would double-apply the
    /// increment, or report an already-successful CAS as a mismatch. So
    /// the redial-and-retry only fires for a plain `ConnectionLost` — the
    /// request's frame was never fully written (the connection was
    /// already dead, the idle-FIN case), so nothing could have reached the
    /// server yet, exactly as safe to replay as get/set/delete's own case.
    /// `ConnectionLostAfterSend` — the frame WAS written and the reply is
    /// simply unknown — is never replayed: the server may already have
    /// applied it, so this returns immediately instead.
    /// This makes these four methods at-least-once (not
    /// exactly-once) under connection loss, never worse — see their own
    /// doc comments.
    async fn apply_reconnecting_no_replay<T, F, Fut>(&self, slot: Option<&str>, op: &F) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.resend_only_if_unsent(slot, &|connection| unrepeatable(op(connection)))
            .await
    }

    async fn resend_only_if_unsent<T, F, Fut>(&self, slot: Option<&str>, op: &F) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        match op(self.slot_connection(slot).await?).await {
            Err(Error::ConnectionLost(_)) => op(self.slot_connection(slot).await?).await,
            outcome => outcome,
        }
    }

    /// Whether an undowngraded error says the request's frame was written
    /// before the connection failed: [`Error::ConnectionLostAfterSend`] or
    /// [`Error::ConnectionLostTimedOut`]. The complement of the plain
    /// [`Error::ConnectionLost`] that [`Self::apply_reconnecting_no_replay`]
    /// and [`Self::with_cluster_retry`] resend a non-idempotent request on,
    /// because nothing was sent.
    fn lost_after_send(error: &Error) -> bool {
        matches!(
            error,
            Error::ConnectionLostAfterSend(_) | Error::ConnectionLostTimedOut(_)
        )
    }

    /// Collapses the internal [`Error::ConnectionLostAfterSend`] signal
    /// back into a plain [`Error::ConnectionLost`] — see that variant's
    /// doc comment. A no-op for every other error, `Ok` included.
    fn downgrade_sent_error(error: Error) -> Error {
        match error {
            Error::ConnectionLostAfterSend(message) | Error::ConnectionLostTimedOut(message) => {
                Error::ConnectionLost(message)
            }
            other => other,
        }
    }

    async fn slot_connection(&self, slot: Option<&str>) -> Result<Arc<Connection>> {
        let (slot_key, address, current) = {
            let state = self.inner.state.lock().await;
            match (&state.target, slot) {
                (
                    Target::Single {
                        address,
                        connection,
                    },
                    None,
                ) => (String::new(), address.clone(), Arc::clone(connection)),
                (Target::Cluster { members, .. }, Some(name)) => {
                    let Some(member) = members.get(name) else {
                        return Err(Error::ConnectionLost(format!(
                            "nanocached: {name} has no open connection"
                        )));
                    };
                    (
                        name.to_string(),
                        member.address.clone(),
                        Arc::clone(&member.connection),
                    )
                }
                _ => {
                    return Err(Error::Protocol(
                        "nanocached: internal error — slot/target mismatch".to_string(),
                    ))
                }
            }
        };

        if !current.is_closed() {
            return Ok(current);
        }

        let mut dial = self.join_dial(slot_key, address, slot);
        let outcome = dial.wait_for(Option::is_some).await;
        match outcome.as_deref() {
            Ok(Some(outcome)) => outcome.clone(),
            _ => Err(Error::ConnectionLost(
                "nanocached: the dial ended without a result".to_string(),
            )),
        }
    }

    fn join_dial(&self, slot_key: String, address: String, slot: Option<&str>) -> SharedDial {
        let (done, outcome) = tokio::sync::watch::channel(None);
        match self.inner.lock_dials().entry(slot_key.clone()) {
            Entry::Occupied(running) => return running.get().clone(),
            Entry::Vacant(slot) => slot.insert(outcome.clone()),
        };
        let running = RunningDial {
            inner: Arc::clone(&self.inner),
            slot_key,
        };
        let client = self.clone();
        let slot = slot.map(str::to_string);
        tokio::spawn(async move {
            let result = client
                .unless_closed(client.redial(&address, slot.as_deref()))
                .await
                .unwrap_or(Err(Error::AlreadyClosed));
            drop(running);
            done.send_replace(Some(result));
        });
        outcome
    }

    async fn unless_closed<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        let mut closing = self.inner.closing.subscribe();
        tokio::select! {
            done = work => Some(done),
            _ = closing.wait_for(|closing| *closing) => None,
        }
    }

    async fn redial(&self, address: &str, slot: Option<&str>) -> Result<Arc<Connection>> {
        {
            let state = self.inner.state.lock().await;
            let existing = match (&state.target, slot) {
                (Target::Single { connection, .. }, None) => Some(Arc::clone(connection)),
                (Target::Cluster { members, .. }, Some(name)) => members
                    .get(name)
                    .map(|member| Arc::clone(&member.connection)),
                _ => None,
            };
            if let Some(existing) = existing {
                if !existing.is_closed() {
                    return Ok(existing);
                }
            }
        }

        // A request poisoned by close() and retrying would otherwise dial
        // and authenticate a node. Check before the cooldown too, so a
        // closed client reports AlreadyClosed rather than a cached dial
        // failure.
        if self.is_closed() {
            return Err(Error::AlreadyClosed);
        }

        // Per-address reconnect cooldown (see `Inner::reconnect_cooldowns`'
        // own doc comment): an address whose dial just failed stays "down"
        // for `reconnect_cooldown`, so a burst of requests routed to it —
        // or one request every keep-alive tick — fails immediately with
        // the same error the dial itself produced, instead of each paying
        // another full `CONNECT_DEADLINE` in turn.
        {
            let cooldowns = self.inner.reconnect_cooldowns.lock().await;
            if let Some((until, error)) = cooldowns.get(address) {
                if Instant::now() < *until {
                    return Err(error.clone());
                }
            }
        }

        let dial_result = self.open_node_stream(address).await;
        let (stream, tagged) = match dial_result {
            Ok(v) => {
                let mut cooldowns = self.inner.reconnect_cooldowns.lock().await;
                cooldowns.remove(address);
                v
            }
            Err(error) => {
                if let Some(cooldown) = self.inner.reconnect_cooldown {
                    let mut cooldowns = self.inner.reconnect_cooldowns.lock().await;
                    cooldowns.insert(
                        address.to_string(),
                        (Instant::now() + cooldown, error.clone()),
                    );
                }
                // Issue #1845: in proxy mode the redial of the one pinned
                // proxy address is not the end of the road; fail over to
                // another proxy while acquiring the connection, as the
                // other SDKs do, so every caller of `apply_reconnecting`
                // (the bulk ops included, which never reach
                // `with_cluster_retry`) benefits. Nothing has been written
                // yet, so it is as safe for a non-idempotent op as the
                // redial itself. It runs here, inside the shared dial
                // (issue #1846: single-flight), and only after a dial of
                // the pinned proxy failed (issue #2169): while that address
                // is in its cooldown, the check above returns the stored
                // error without asking discovery, so a proxy-tier outage
                // costs one roster fetch per cooldown period, not one per
                // request.
                if self.inner.via_proxy
                    && slot.is_none()
                    && matches!(error, Error::ConnectionLost(_) | Error::Authentication(_))
                {
                    if let Some(connection) = self.reconnect_proxy(address).await {
                        return Ok(connection);
                    }
                }
                return Err(error);
            }
        };
        let connection = Arc::new(Connection::new(
            stream,
            self.inner.tracking_key.clone(),
            tagged,
            Arc::clone(&self.inner.stats.transient_retries),
            self.inner.request_timeout,
        ));

        let mut state = self.inner.state.lock().await;
        if self.inner.closed.load(Ordering::SeqCst) {
            // close() ran while we were dialing (issue #10): installing
            // this connection now would leak it past teardown.
            connection.close();
            return Err(Error::AlreadyClosed);
        }
        match (&mut state.target, slot) {
            (
                Target::Single {
                    connection: current,
                    ..
                },
                None,
            ) => {
                *current = Arc::clone(&connection);
            }
            (Target::Cluster { members, .. }, Some(name)) => {
                if let Some(member) = members.get_mut(name) {
                    member.connection = Arc::clone(&connection);
                } else {
                    // The refresh that dropped this member from the
                    // cluster already reconciled without this dial, so
                    // installing it now would leak the socket (and leave
                    // it counted forever in open_targets).
                    connection.close();
                    return Err(Error::ConnectionLost(format!(
                        "nanocached: {name} left the cluster while reconnecting"
                    )));
                }
            }
            _ => {}
        }
        Ok(connection)
    }

    async fn open_node_stream(&self, address: &str) -> Result<(crate::identify::Stream, bool)> {
        let (host, port) = split_host_port(address)?;
        let identified = connect_and_identify_node(
            &host,
            port,
            self.inner.auth_secret_bytes(),
            self.inner.tls.as_ref(),
            CONNECT_DEADLINE,
        )
        .await
        // The dial's `Protocol` error for an `A` reply that is no handshake
        // reply (an address that answers with an HTTP server's `400 Bad
        // Request`, say), or for a discovery server's reply to `L` that is
        // no node list; any other `Protocol` error is neither and passes
        // through. Raised before
        // any frame of the caller's request exists, so it is the dial's failure like a
        // refused connection, not a protocol violation of an established
        // one. `ConnectionLost` lets `with_cluster_retry` refresh the node
        // list and reroute, and the reconnect-cooldown entry made from it
        // fails the next operation the same way. The first `connect()`
        // does not come through here and keeps `Protocol`.
        .map_err(|failure| match failure {
            NodeDialFailure::Other(Error::Protocol(message))
                if message == crate::identify::UNEXPECTED_A_REPLY =>
            {
                Error::ConnectionLost(message)
            }
            NodeDialFailure::InvalidList(_) | NodeDialFailure::Other(Error::DiscoveryBusy) => {
                Error::ConnectionLost(format!(
                    "nanocached: {address} no longer identifies as a cache node"
                ))
            }
            NodeDialFailure::Other(other) => other,
        })?;
        match identified {
            Identified::Node { stream, tagged } => {
                if self.is_closed() {
                    return Err(Error::AlreadyClosed);
                }
                Ok((stream, tagged))
            }
            // `address` is always a node's own address here (a plain
            // single-node target, a cluster member, or — proxy mode,
            // issue #122 — the one proxy this client is pinned to): any
            // other answer means it stopped being a cache node underneath
            // this client, same treatment either way. It is the dial's
            // failure, nothing was written: `ConnectionLost` (not
            // `Protocol`), so `with_cluster_retry` refreshes the node list
            // and reroutes, and a reconnect-cooldown entry made from it
            // fails the next operation the same way.
            Identified::Cluster { .. } | Identified::Proxies { .. } => Err(Error::ConnectionLost(
                format!("nanocached: {address} no longer identifies as a cache node"),
            )),
        }
    }

    async fn refresh_if_stale(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        let state = self.inner.state.lock().await;
        if matches!(state.target, Target::Single { .. })
            || state.last_fetch.elapsed() < self.inner.stale_after()
        {
            return None;
        }
        let (ended, task) = self
            .inner
            .lock_refresh()
            .join_or_register(&self.inner, Duration::ZERO);
        drop(state);
        self.spawn_refresh(task);
        Some(ended)
    }

    async fn await_stale_refresh(&self) {
        let state = self.inner.state.lock().await;
        if state.last_fetch.elapsed() < self.inner.stale_after() {
            return;
        }
        let running = self
            .inner
            .lock_refresh()
            .running
            .as_ref()
            .map(|refresh| refresh.ended.clone());
        drop(state);
        if let Some(mut ended) = running {
            let _ = ended.changed().await;
        }
    }

    async fn force_refresh(&self) {
        // A closed client never refreshes: close() does not wait for an
        // operation already in flight, and a multi-key one whose leg failed
        // would otherwise run its forced refresh anyway.
        if self.is_closed() || matches!(self.inner.state.lock().await.target, Target::Single { .. })
        {
            return;
        }

        // A forced caller reuses a refresh only if that one began after the
        // caller saw its failure: one that began before (say the 30 s
        // staleness refresh, already past its discovery read when the node
        // died) installs the list that still names the dead node, so it is
        // waited out instead.
        //
        // Forced refreshes are also `FORCED_REFRESH_MIN_INTERVAL` apart,
        // measured from the END of the last refresh: while discovery still
        // lists a dead node every operation routed to it fails and forces
        // one, and each refresh opens a discovery connection. A caller that
        // finds a refresh finished inside the interval reuses it (its retry
        // still runs). One that waited out an older refresh may not, so it
        // starts a refresh due when the interval ends, which the callers
        // behind it share.
        let observed = Instant::now();
        let mut waited_out_older_refresh = false;
        loop {
            let (mut ended, task, reusable) = {
                let mut refresh = self.inner.lock_refresh();
                let mut wait = Duration::ZERO;
                if refresh.running.is_none() {
                    if refresh
                        .last_started
                        .is_some_and(|started| started >= observed)
                    {
                        return;
                    }
                    wait = refresh.last_ended.map_or(Duration::ZERO, |ended| {
                        FORCED_REFRESH_MIN_INTERVAL.saturating_sub(ended.elapsed())
                    });
                    if !wait.is_zero() && !waited_out_older_refresh {
                        return;
                    }
                }
                let reusable = refresh
                    .running
                    .as_ref()
                    .is_none_or(|running| running.starts_at >= observed);
                let (ended, task) = refresh.join_or_register(&self.inner, wait);
                (ended, task, reusable)
            };
            self.spawn_refresh(task);
            let _ = ended.changed().await;
            if reusable || self.is_closed() {
                return;
            }
            waited_out_older_refresh = true;
        }
    }

    fn spawn_refresh(&self, task: Option<RefreshTask>) {
        let Some(task) = task else { return };
        let client = self.clone();
        tokio::spawn(async move {
            let refreshed = client
                .unless_closed(async {
                    tokio::time::sleep_until(task.starts_at.into()).await;
                    client.refresh_node_list().await;
                })
                .await;
            if refreshed.is_some() {
                let mut refresh = client.inner.lock_refresh();
                refresh.last_started = Some(task.starts_at);
                refresh.last_ended = Some(Instant::now());
            }
            drop(task);
        });
    }

    async fn refresh_node_list(&self) {
        let fetched = self.fetch_node_list().await;

        let mut state = self.inner.state.lock().await;
        state.last_fetch = Instant::now();
        let Some((nodes, replication)) = fetched else {
            self.inner
                .stats
                .refresh_failures
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let Target::Cluster { members, .. } = &mut state.target else {
            return;
        };

        let mut fresh: HashMap<String, Member> = HashMap::new();
        for node in &nodes {
            if let Some(existing) = members.remove(&node.name) {
                fresh.insert(
                    node.name.clone(),
                    Member {
                        address: node.address.clone(),
                        connection: existing.connection,
                    },
                );
            }
        }
        // Nodes no longer listed: retire their connections now — both to
        // release the sockets and to keep open_targets accurate (see
        // Connection::close) — rather than waiting for `members` to drop
        // here. Newly listed nodes are dialed lazily on
        // first use (slot_connection), which keeps this refresh free of
        // network I/O under the lock.
        let dropped: Vec<Arc<Connection>> = members
            .drain()
            .map(|(_, member)| member.connection)
            .collect();
        for node in &nodes {
            fresh.entry(node.name.clone()).or_insert_with(|| Member {
                address: node.address.clone(),
                connection: Arc::new(Connection::dead()),
            });
        }

        state.target = Target::Cluster {
            ring: HashRing::new(fresh.keys().cloned().collect()),
            members: fresh,
            replication,
        };
        state.retiring.retain(|connection| !connection.is_closed());
        for connection in dropped {
            connection.close_after_unrepeatable_replies();
            if !connection.is_closed() {
                state.retiring.push(connection);
            }
        }
        drop(state);

        // A departed
        // node's address would otherwise leave its cooldown entry behind
        // forever in a churny deployment where nodes get a fresh IP:port on
        // every restart (issue #96).
        let live_addresses: std::collections::HashSet<String> =
            nodes.iter().map(|node| node.address.clone()).collect();
        let mut cooldowns = self.inner.reconnect_cooldowns.lock().await;
        cooldowns.retain(|address, _| live_addresses.contains(address));
    }

    /// Walks every address (discovery HA). Returns `None` — keep the
    /// last-known list — when none can provide one: unreachable, still
    /// inside its startup grace (`B`), no longer a discovery server, or
    /// knowing no live nodes. Silent by design: this path's noisy
    /// refresh-failure logging was removed by the #25/#27 API-unification
    /// work (unlike the redial-gate pruning below, which is issue #12's),
    /// since none of this changes behavior and isn't worth a warning on
    /// every stale check — the caller counts it in
    /// `stats().refresh_failures` instead.
    async fn fetch_node_list(&self) -> Option<(Vec<crate::identify::DiscoveredNode>, usize)> {
        for (index, (host, port)) in self.inner.addresses_from_last_answered() {
            if let Ok(Identified::Cluster { nodes, replication }) = connect_and_identify(
                host,
                *port,
                self.inner.auth_secret_bytes(),
                self.inner.tls.as_ref(),
                CONNECT_DEADLINE,
                DiscoveryQuery::Nodes,
            )
            .await
            {
                if !nodes.is_empty() {
                    self.inner.preferred_address.store(index, Ordering::SeqCst);
                    return Some((nodes, replication));
                }
            }
        }
        None
    }

    /// Proxy mode reconnect-on-loss, second half (issue #122; see
    /// `Options::via_proxy`'s doc comment). Called from `slot_connection`
    /// once its same-proxy redial of `pinned` has failed (issue #1845) —
    /// the proxy itself is down, not just this one socket — so this
    /// re-fetches the proxy roster from the configured discovery
    /// address(es) and, if a reachable one turns up, swaps `state.target`
    /// onto it exactly like `connect_via_proxy` built it in the first
    /// place, and returns the new connection.
    ///
    /// Runs inside the shared dial (issue #1846: single-flight —
    /// with many requests in flight when the proxy dies, each used to
    /// re-fetch `Q`, dial, then close the connection a sibling had just
    /// installed). Swallows every failure the same way `refresh_node_list`
    /// does: `None`, counted in `stats().refresh_failures` instead, leaving
    /// the already-dead connection in place; the caller then returns the
    /// pinned proxy's dial error.
    async fn reconnect_proxy(&self, pinned: &str) -> Option<Arc<Connection>> {
        let (dialed, got_roster) = self.dial_a_fresh_proxy(pinned).await;
        let Some((address, stream, tagged)) = dialed else {
            self.inner
                .proxy_failovers_failed
                .fetch_add(1, Ordering::SeqCst);
            // Issue #1822: a refresh failure is a refresh that yielded no
            // usable proxy roster, as in the other SDKs; a roster that came
            // back with every proxy dial failing is not counted.
            if !got_roster {
                self.inner
                    .stats
                    .refresh_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
            return None;
        };
        let connection = Arc::new(Connection::new(
            stream,
            self.inner.tracking_key.clone(),
            tagged,
            Arc::clone(&self.inner.stats.transient_retries),
            self.inner.request_timeout,
        ));

        let mut state = self.inner.state.lock().await;
        if self.inner.closed.load(Ordering::SeqCst) {
            // close() ran while this was dialing (issue #10, mirrored
            // here exactly as in `slot_connection`): installing this
            // connection now would leak it past teardown.
            connection.close();
            return None;
        }
        let departed_address = if let Target::Single {
            address: current_address,
            connection: current_connection,
        } = &mut state.target
        {
            current_connection.close();
            let departed = std::mem::replace(current_address, address);
            *current_connection = Arc::clone(&connection);
            Some(departed)
        } else {
            None
        };
        drop(state);

        // Issue #296: the address just abandoned by this swap is never
        // dialed again through this client's own redial path (proxy mode
        // pins to exactly one address at a time), so a reconnect-cooldown
        // entry left behind for it — set if the same-address redial that
        // triggered this failover had failed — would otherwise sit in
        // `reconnect_cooldowns` forever. `refresh_node_list`'s own prune
        // never runs here: `force_refresh` early-returns for
        // `Target::Single`, which proxy mode always is. Also covers the
        // (harmless but tidy) case where the freshly dialed address is
        // the same one abandoned — direct proxy dials never consult this
        // map, so an old cooldown entry for it would otherwise linger
        // despite the address being demonstrably reachable again.
        if let Some(departed_address) = departed_address {
            let mut cooldowns = self.inner.reconnect_cooldowns.lock().await;
            cooldowns.remove(&departed_address);
        }
        Some(connection)
    }

    /// Re-fetches the proxy roster from the configured discovery addresses
    /// in turn (discovery HA, mirroring `fetch_node_list`) and dials a
    /// random, reachable entry from the first non-empty roster — see
    /// `dial_random_proxy`. That roster is final, as at connect(): when
    /// none of its proxies is reachable the result is `None` without asking
    /// the next address. The second value is whether any address returned a
    /// non-empty roster, so the caller can tell a failed refresh from a
    /// usable roster whose proxies all failed to dial.
    ///
    /// `pinned` is the proxy whose redial just failed: it is left out of
    /// the candidates unless it is the roster's only entry, as in the Go
    /// SDK (issue #2202), so the failover does not spend a dial (up to the
    /// connect deadline, for a black-holed address) on it again.
    ///
    /// The candidates are dialed through the reconnect cooldown (issue
    /// #2169): one whose dial failed within the cooldown is skipped (the
    /// pinned proxy whose redial just failed among them), and a failed dial
    /// arms one. Entries for addresses that are neither in the fetched
    /// roster nor `pinned` are dropped, since proxy mode has no node-list
    /// refresh to prune them (issue #296).
    async fn dial_a_fresh_proxy(
        &self,
        pinned: &str,
    ) -> (Option<(String, crate::identify::Stream, bool)>, bool) {
        for (index, (host, port)) in self.inner.addresses_from_last_answered() {
            if let Ok(Identified::Proxies { proxies }) = connect_and_identify(
                host,
                *port,
                self.inner.auth_secret_bytes(),
                self.inner.tls.as_ref(),
                CONNECT_DEADLINE,
                DiscoveryQuery::Proxies,
            )
            .await
            {
                if !proxies.is_empty() {
                    self.inner.preferred_address.store(index, Ordering::SeqCst);
                    {
                        let mut cooldowns = self.inner.reconnect_cooldowns.lock().await;
                        cooldowns.retain(|address, _| {
                            address == pinned
                                || proxies.iter().any(|proxy| &proxy.address == address)
                        });
                    }
                    let others: Vec<DiscoveredNode> = proxies
                        .iter()
                        .filter(|proxy| proxy.address != pinned)
                        .cloned()
                        .collect();
                    let candidates = if others.is_empty() { &proxies } else { &others };
                    let dialed = self.dial_proxy_candidates(candidates).await;
                    return (dialed, true);
                }
            }
        }
        (None, false)
    }

    /// `dial_random_proxy` for a failover: the same random order, but an
    /// address in its reconnect cooldown is skipped and a failed dial arms
    /// one (issue #2169).
    async fn dial_proxy_candidates(
        &self,
        proxies: &[DiscoveredNode],
    ) -> Option<(String, crate::identify::Stream, bool)> {
        for index in shuffled_indices(proxies.len()) {
            let address = &proxies[index].address;
            {
                let cooldowns = self.inner.reconnect_cooldowns.lock().await;
                if let Some((until, _)) = cooldowns.get(address) {
                    if Instant::now() < *until {
                        continue;
                    }
                }
            }
            match self.open_node_stream(address).await {
                Ok((stream, tagged)) => {
                    self.inner.reconnect_cooldowns.lock().await.remove(address);
                    return Some((address.clone(), stream, tagged));
                }
                Err(error) => {
                    if let Some(cooldown) = self.inner.reconnect_cooldown {
                        self.inner
                            .reconnect_cooldowns
                            .lock()
                            .await
                            .insert(address.clone(), (Instant::now() + cooldown, error));
                    }
                }
            }
        }
        None
    }
}

/// A namespaced view onto a [`NanocachedClient`] (Namespaces, issue #105):
/// the same key name under a different namespace — or under no namespace
/// at all — is a wholly independent entry. A namespace is a flat, opaque
/// byte string: there is no delimiter, no escaping, no hierarchy, and it
/// may contain any bytes.
///
/// Returned by [`NanocachedClient::namespace`]; cheap to create and cheap
/// to clone — it shares the client's connections, routing, and every
/// other option (compression, replication, hedging, ...), and opens no
/// sockets of its own. Every method here does nothing but forward to the
/// same internal `NanocachedClient` methods that `get`/`set`/`delete`
/// themselves call, just with this handle's namespace instead of the
/// default (empty) one — this crate's own networking is never
/// duplicated. A handle is invalid once its client is closed: using it
/// afterward fails with [`Error::AlreadyClosed`], exactly like calling
/// the client's own methods after close.
#[derive(Clone)]
pub struct Namespace {
    client: NanocachedClient,
    namespace: Arc<[u8]>,
}

impl Namespace {
    /// This handle's namespace, exactly as given to
    /// [`NanocachedClient::namespace`] — e.g. for a framework adapter
    /// built on this crate that needs to report or compare it.
    pub fn name(&self) -> &[u8] {
        &self.namespace
    }

    /// See [`NanocachedClient::get`]; scoped to this namespace.
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<String>> {
        match self.get_bytes(key).await? {
            Some(bytes) => Ok(Some(decode_utf8_value(bytes)?)),
            None => Ok(None),
        }
    }

    /// See [`NanocachedClient::get_bytes`]; scoped to this namespace.
    pub async fn get_bytes(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.client.get_bytes_in(&self.namespace, key).await
    }

    /// See [`NanocachedClient::set`]; scoped to this namespace.
    pub async fn set(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<()> {
        self.client
            .set_in(&self.namespace, key, value, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::delete`]; scoped to this namespace.
    pub async fn delete(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        self.client.delete_in(&self.namespace, key).await
    }

    /// See [`NanocachedClient::touch`]; scoped to this namespace.
    pub async fn touch(&self, key: impl AsRef<[u8]>, ttl_seconds: Option<u64>) -> Result<bool> {
        self.client
            .touch_in(&self.namespace, key, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::get_and_touch`]; scoped to this namespace.
    pub async fn get_and_touch(
        &self,
        key: impl AsRef<[u8]>,
        ttl_seconds: Option<u64>,
    ) -> Result<Option<String>> {
        match self.get_and_touch_bytes(key, ttl_seconds).await? {
            Some(bytes) => Ok(Some(decode_utf8_value(bytes)?)),
            None => Ok(None),
        }
    }

    /// See [`NanocachedClient::get_and_touch_bytes`]; scoped to this
    /// namespace.
    pub async fn get_and_touch_bytes(
        &self,
        key: impl AsRef<[u8]>,
        ttl_seconds: Option<u64>,
    ) -> Result<Option<Vec<u8>>> {
        self.client
            .get_and_touch_bytes_in(&self.namespace, key, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::touch_many`]; scoped to this namespace.
    pub async fn touch_many<K: AsRef<str>>(
        &self,
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, bool>> {
        self.client
            .touch_many_in(&self.namespace, keys, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::get_many_and_touch`]; scoped to this
    /// namespace.
    pub async fn get_many_and_touch<K: AsRef<str>>(
        &self,
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, String>> {
        self.client
            .get_many_and_touch_in(&self.namespace, keys, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::get_many_and_touch_bytes`]; scoped to this
    /// namespace.
    pub async fn get_many_and_touch_bytes<K: AsRef<str>>(
        &self,
        keys: &[K],
        ttl_seconds: Option<u64>,
    ) -> Result<HashMap<String, Vec<u8>>> {
        self.client
            .get_many_and_touch_bytes_in(&self.namespace, keys, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::get_many`]; scoped to this namespace
    /// (issue #151).
    pub async fn get_many<K: AsRef<str>>(&self, keys: &[K]) -> Result<HashMap<String, String>> {
        self.client.get_many_in(&self.namespace, keys).await
    }

    /// See [`NanocachedClient::get_many_bytes`]; scoped to this namespace
    /// (issue #151).
    pub async fn get_many_bytes<K: AsRef<str>>(
        &self,
        keys: &[K],
    ) -> Result<HashMap<String, Vec<u8>>> {
        self.client.get_many_bytes_in(&self.namespace, keys).await
    }

    /// See [`NanocachedClient::set_many`]; scoped to this namespace
    /// (issue #151).
    pub async fn set_many(&self, values: &HashMap<String, String>, ttl_seconds: u64) -> Result<()> {
        self.client
            .set_many_in(&self.namespace, values, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::set_many_bytes`]; scoped to this namespace
    /// (issue #151).
    pub async fn set_many_bytes(
        &self,
        values: &HashMap<String, Vec<u8>>,
        ttl_seconds: u64,
    ) -> Result<()> {
        self.client
            .set_many_bytes_in(&self.namespace, values, ttl_seconds)
            .await
    }

    /// See [`NanocachedClient::incr`]; scoped to this namespace.
    pub async fn incr(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<Option<i64>> {
        self.client.incr_in(&self.namespace, key, delta).await
    }

    /// See [`NanocachedClient::decr`]; scoped to this namespace.
    pub async fn decr(&self, key: impl AsRef<[u8]>, delta: i64) -> Result<Option<i64>> {
        self.client
            .incr_in(&self.namespace, key, negate_delta(delta)?)
            .await
    }

    /// See [`NanocachedClient::get_with_token`]; scoped to this namespace.
    pub async fn get_with_token(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<(Vec<u8>, CasToken)>> {
        self.client.get_with_token_in(&self.namespace, key).await
    }

    /// See [`NanocachedClient::put_if_absent`]; scoped to this namespace.
    pub async fn put_if_absent(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<bool> {
        self.client
            .cas_set_in(
                &self.namespace,
                key,
                value,
                ttl_seconds,
                CasCondition::Absent,
            )
            .await
    }

    /// See [`NanocachedClient::replace_if_present`]; scoped to this
    /// namespace.
    pub async fn replace_if_present(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<bool> {
        self.client
            .cas_set_in(
                &self.namespace,
                key,
                value,
                ttl_seconds,
                CasCondition::Present,
            )
            .await
    }

    /// See [`NanocachedClient::replace`]; scoped to this namespace.
    pub async fn replace(
        &self,
        key: impl AsRef<[u8]>,
        expected: impl Into<CasToken>,
        new_value: impl AsRef<[u8]>,
        ttl_seconds: u64,
    ) -> Result<bool> {
        self.client
            .cas_set_in(
                &self.namespace,
                key,
                new_value,
                ttl_seconds,
                CasCondition::Digest(expected.into().digest()),
            )
            .await
    }

    /// See [`NanocachedClient::delete_if_matches`]; scoped to this
    /// namespace.
    pub async fn delete_if_matches(
        &self,
        key: impl AsRef<[u8]>,
        expected: impl Into<CasToken>,
    ) -> Result<bool> {
        self.client
            .cas_delete_in(&self.namespace, key, expected.into().digest())
            .await
    }

    /// Drops every entry in this namespace, across every node (issue
    /// #106's `c`) — other namespaces, and the default one, are
    /// untouched. On `namespace("")` (the default namespace's own
    /// handle) this clears the default namespace; see
    /// [`NanocachedClient::clear_all`] to clear every namespace at once
    /// instead. Fans out to every node and requires all of them to ack,
    /// refreshing the node list once and retrying if any fail — see
    /// [`NanocachedClient::clear_all`]'s own doc comment for the full
    /// fan-out/refresh-and-retry semantics, which this shares: success
    /// never means a partial clear.
    pub async fn clear(&self) -> Result<()> {
        self.client.clear_in(&self.namespace).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;

    // issue #1164: a hedge leg whose task is dropped before it answers
    // (cancelled) still reports, as an ordinary failure of its owner, so
    // read_hedged's rx.recv() cannot wait for it forever.
    #[tokio::test]
    async fn a_dropped_hedge_leg_guard_reports_a_cancelled_leg() {
        let (tx, mut rx) = mpsc::unbounded_channel::<HedgeOutcome>();
        let guard = HedgeLegGuard {
            tx,
            index: 3,
            sent: false,
            late: LateHedgeLegs::new(32).new_leg("n".to_string()),
        };
        drop(guard);
        let outcome = rx.recv().await.expect("the guard must send on drop");
        assert_eq!(outcome.index, 3);
        assert!(!outcome.panicked);
        assert!(matches!(outcome.result, Err(Error::ConnectionLost(_))));
        // Nothing else was sent, and the channel is now closed.
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn a_hedge_leg_guard_that_sent_does_not_send_again() {
        let (tx, mut rx) = mpsc::unbounded_channel::<HedgeOutcome>();
        HedgeLegGuard {
            tx,
            index: 0,
            sent: false,
            late: LateHedgeLegs::new(32).new_leg("n".to_string()),
        }
        .send(Ok(None), false);
        assert!(matches!(rx.recv().await.unwrap().result, Ok(None)));
        assert!(rx.recv().await.is_none());
    }

    #[test]
    fn late_hedge_legs_are_counted_until_the_leg_finishes() {
        let late = LateHedgeLegs::new(2);
        let leg = late.new_leg("n".to_string());
        late.add(&leg);
        assert_eq!(late.total.load(Ordering::SeqCst), 1);
        // The finishing leg's swap releases exactly what the timer added.
        assert_eq!(leg.state.swap(2, Ordering::SeqCst), 1);
        late.release(&leg.node);
        assert_eq!(late.total.load(Ordering::SeqCst), 0);
        assert!(late.legs.lock().unwrap().is_empty());
    }

    #[test]
    fn a_leg_that_finished_before_the_timer_is_never_counted() {
        let late = LateHedgeLegs::new(2);
        let leg = late.new_leg("n".to_string());
        assert_eq!(leg.state.swap(2, Ordering::SeqCst), 0);
        late.add(&leg);
        assert_eq!(late.total.load(Ordering::SeqCst), 0);
        assert!(late.legs.lock().unwrap().is_empty());
    }

    #[test]
    fn silent_owners_move_to_the_end_in_order() {
        let late = LateHedgeLegs::new(1);
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let a = late.new_leg("a".to_string());
        late.add(&a);
        assert_eq!(
            late.demote(names(&["a", "b", "c"])),
            names(&["b", "c", "a"])
        );
        let b = late.new_leg("b".to_string());
        let c = late.new_leg("c".to_string());
        late.add(&b);
        late.add(&c);
        // every owner silent: the original order stands
        assert_eq!(
            late.demote(names(&["a", "b", "c"])),
            names(&["a", "b", "c"])
        );
    }

    #[tokio::test]
    async fn catch_panic_returns_the_panic_message() {
        let payload = catch_panic(async { panic!("boom {}", 7) })
            .await
            .unwrap_err();
        assert_eq!(panic_message(payload.as_ref()), "boom 7");
        assert_eq!(catch_panic(async { 5 }).await.unwrap(), 5);
    }

    // issue #386: the per-value decompression cap alone lets a batch
    // amplify it by the key count (batch × 64 MiB from one small wire
    // reply); the cumulative budget must abort the batch instead. Driven
    // through decompress_for_batch with an explicit cap — never by
    // mutating a process-wide bound — so concurrently running tests can't
    // observe it (the read_one_response precedent). The budget only
    // applies when compress is enabled (issue #410b), so these tests pass
    // compress=true and marker-prefix their values (MARKER_RAW = 0x00) so
    // decompress_value accepts them as valid, uncompressed wire values.
    // They need the `compression` feature (without it a compress=true
    // client cannot exist), so they are compiled only with it.
    #[cfg(feature = "compression")]
    fn raw_marked(len: usize) -> Vec<u8> {
        let mut value = vec![0u8];
        value.extend(std::iter::repeat_n(b'x', len));
        value
    }

    fn decompress_for_batch(
        compress: bool,
        value: Vec<u8>,
        budget: &AtomicU64,
        cap: u64,
    ) -> Result<Vec<u8>> {
        let mut decompressor = Decompressor::default();
        NanocachedClient::decompress_for_batch(compress, &mut decompressor, value, budget, cap)
    }

    #[cfg(feature = "compression")]
    fn touched_with_sizes(returned_cap: u64, inflated_cap: u64, sizes: &[usize]) -> Vec<usize> {
        let mut budget = TouchedDecompressionBudget::new(returned_cap, inflated_cap);
        let mut decompressor = Decompressor::default();
        sizes
            .iter()
            .filter_map(|&size| {
                let stored = crate::compression::compress_value(&vec![b'v'; size], 0);
                let value = budget.decompress_or_leave_out(&mut decompressor, &stored)?;
                assert_eq!(value, vec![b'v'; size]);
                Some(size)
            })
            .collect()
    }

    #[cfg(feature = "compression")]
    #[test]
    fn an_expiring_get_many_and_touch_returns_the_values_that_fit_after_one_that_does_not() {
        assert_eq!(
            touched_with_sizes(1000, 100_000, &[600, 601, 300, 200, 100, 0]),
            [600, 300, 100, 0]
        );
    }

    #[cfg(feature = "compression")]
    #[test]
    fn an_expiring_get_many_and_touch_inflates_nothing_more_once_it_has_inflated_its_limit() {
        assert_eq!(
            touched_with_sizes(1000, 1500, &[600, 601, 300, 1, 0]),
            [600, 300]
        );
        assert_eq!(touched_with_sizes(1000, 1500, &[600, 601, 602, 1]), [600]);
        assert_eq!(
            touched_with_sizes(1000, 1500, &[600, 601, 298, 1]),
            [600, 298, 1]
        );
    }

    #[cfg(feature = "compression")]
    #[test]
    fn an_expiring_get_many_and_touch_counts_a_failed_decompression_as_inflated_only() {
        let mut cut_short = crate::compression::compress_value(&vec![b'v'; 200_000], 0);
        cut_short.pop();
        let last = crate::compression::compress_value(b"v", 0);
        let mut decompressor = Decompressor::default();

        let mut budget = TouchedDecompressionBudget::new(100_000, 300_000);
        assert_eq!(
            budget.decompress_or_leave_out(&mut decompressor, &cut_short),
            None
        );
        assert_eq!(
            budget.decompress_or_leave_out(&mut decompressor, &last),
            Some(b"v".to_vec())
        );

        let mut budget = TouchedDecompressionBudget::new(100_000, 100_000);
        assert_eq!(
            budget.decompress_or_leave_out(&mut decompressor, &cut_short),
            None
        );
        assert_eq!(
            budget.decompress_or_leave_out(&mut decompressor, &last),
            None
        );
    }

    #[cfg(feature = "compression")]
    #[test]
    fn a_batch_over_the_cumulative_decompression_budget_is_rejected() {
        let budget = AtomicU64::new(0);
        // First value fits and charges the budget…
        let first = decompress_for_batch(true, raw_marked(8), &budget, 12).unwrap();
        assert_eq!(first.len(), 8);
        // …after which a second value that pushes the cumulative total
        // past the cap is rejected — charged (issue #410a) before the
        // check, so it is the crossing entry itself that is caught, not
        // some later one.
        let error = decompress_for_batch(true, raw_marked(8), &budget, 12)
            .expect_err("second value must trip the cumulative budget");
        match error {
            Error::Decompression(message) => {
                assert!(message.contains("across the batch"), "{message}");
            }
            other => panic!("expected a decompression error, got {other:?}"),
        }
    }

    #[cfg(feature = "compression")]
    #[test]
    fn a_batch_exactly_at_the_cumulative_decompression_budget_passes() {
        let budget = AtomicU64::new(0);
        for _ in 0..2 {
            decompress_for_batch(true, raw_marked(4), &budget, 8).unwrap();
        }
        // budget == cap is not over it: charge-then-check still admits a
        // cumulative total sitting exactly at the cap (the bound is a
        // budget, not a hard ceiling below it).
        assert_eq!(budget.load(Ordering::Relaxed), 8);
    }

    #[cfg(feature = "compression")]
    #[test]
    fn a_value_that_pushes_an_exactly_at_cap_budget_over_it_is_rejected() {
        // Regression (pass-9 audit, issue #410a): under the old
        // check-before-charge order, a budget sitting exactly at the cap
        // passed the pre-charge check, so the next value's charge could
        // push it over without ever being caught. Charge-then-check must
        // reject this crossing entry.
        let budget = AtomicU64::new(0);
        for _ in 0..2 {
            decompress_for_batch(true, raw_marked(4), &budget, 8).unwrap();
        }
        let error = decompress_for_batch(true, raw_marked(1), &budget, 8)
            .expect_err("a value pushing an at-cap budget over it must be rejected");
        match error {
            Error::Decompression(message) => {
                assert!(message.contains("across the batch"), "{message}");
            }
            other => panic!("expected a decompression error, got {other:?}"),
        }
    }

    #[cfg(feature = "compression")]
    #[test]
    fn the_crossing_entry_is_caught_even_when_it_is_the_only_and_last_one() {
        // Regression (pass-9 audit, issue #410a): the cumulative budget
        // used to be checked BEFORE charging the current entry, so the
        // entry that actually crosses the cap always slipped through
        // uncaught — and if it was the last (or only) hit in the
        // response, the guard never fired at all. Charge-then-check must
        // still catch a lone crossing entry.
        let budget = AtomicU64::new(0);
        let error = decompress_for_batch(true, raw_marked(8), &budget, 4)
            .expect_err("the sole, crossing entry must be caught");
        match error {
            Error::Decompression(message) => {
                assert!(message.contains("across the batch"), "{message}");
            }
            other => panic!("expected a decompression error, got {other:?}"),
        }
    }

    #[test]
    fn the_budget_is_not_charged_or_enforced_when_compress_is_disabled() {
        // Regression (pass-9 audit, issue #410b): the budget used to be
        // charged and enforced even when compression is disabled, so a
        // large uncompressed batch could fail with a misleading
        // "decompression bomb" error. With compress=false, decompression
        // is a no-op and plain (unmarked) bytes pass straight through,
        // unbounded by a cap far smaller than either value.
        let budget = AtomicU64::new(0);
        let value = decompress_for_batch(false, vec![b'x'; 8], &budget, 4)
            .expect("compress=false must never charge or enforce the cumulative budget");
        assert_eq!(value.len(), 8);
        let value = decompress_for_batch(false, vec![b'y'; 8], &budget, 4)
            .expect("a second large value must still pass with compress disabled");
        assert_eq!(value.len(), 8);
    }

    use super::*;

    #[test]
    fn validate_key_rejects_a_key_over_max_request_bytes() {
        // A key alone past MAX_REQUEST_BYTES can never fit the server's
        // own request cap, so `validate_key` — called directly by both
        // `get_bytes` and `delete`, not just via `validate_key_and_value`
        // — must reject it on its own, not just an empty key (issue #47
        // audit item R1 follow-up).
        let oversized = vec![0u8; MAX_REQUEST_BYTES + 1];
        assert!(matches!(
            validate_key(DEFAULT_NAMESPACE, &oversized),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn validate_key_accepts_a_key_right_at_max_request_bytes() {
        let boundary = vec![0u8; MAX_REQUEST_BYTES];
        assert!(validate_key(DEFAULT_NAMESPACE, &boundary).is_ok());
    }

    #[test]
    fn validate_key_rejects_an_empty_key() {
        assert!(matches!(
            validate_key(DEFAULT_NAMESPACE, b""),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn validate_key_rejects_an_empty_key_even_with_a_namespace() {
        assert!(matches!(
            validate_key(b"users", b""),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn validate_key_sums_namespace_and_key_against_max_request_bytes() {
        // Neither alone exceeds the bound, but their sum does — the
        // namespace must count toward the same request-size limit as the
        // key (Namespaces, issue #105).
        let namespace = vec![0u8; MAX_REQUEST_BYTES / 2];
        let key = vec![0u8; MAX_REQUEST_BYTES / 2 + 1];
        assert!(validate_key(&namespace, &namespace[..1]).is_ok());
        assert!(matches!(
            validate_key(&namespace, &key),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[tokio::test]
    async fn a_batched_set_remembers_a_lost_reply_whatever_the_resend_answers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};

        for (reply, want_lost) in [("O 1 W\n", vec![0]), ("O 1 S\n", vec![])] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let frames = Arc::new(AtomicUsize::new(0));
            let received = Arc::clone(&frames);
            let server = tokio::spawn(async move {
                loop {
                    let mut stream = BufReader::new(listener.accept().await.unwrap().0);
                    while let Ok(line) = crate::connection::read_line(&mut stream).await {
                        if let Some(rest) = line.strip_prefix("A ") {
                            let secret = rest.split(' ').next().unwrap().parse().unwrap();
                            stream.read_exact(&mut vec![0; secret]).await.unwrap();
                            stream.write_all(b"On\n").await.unwrap();
                        } else {
                            assert_eq!(line, "o 0 1 1 1");
                            stream.read_exact(&mut [0; 2]).await.unwrap();
                            if received.fetch_add(1, Ordering::SeqCst) == 0 {
                                break;
                            }
                            stream.write_all(reply.as_bytes()).await.unwrap();
                        }
                    }
                }
            });
            let client = NanocachedClient::connect(Options::new().addresses([("127.0.0.1", port)]))
                .await
                .unwrap();
            let mut lost = Vec::new();
            let answer = tokio::time::timeout(
                Duration::from_secs(5),
                client.multi_set_chunked(
                    None,
                    b"",
                    &[b"k"],
                    &[b"v"],
                    0,
                    &mut lost,
                    BatchAdmission::Always,
                    |_| {},
                ),
            )
            .await
            .unwrap();
            assert!(answer.is_ok(), "{reply:?}: {answer:?}");
            assert_eq!(frames.load(Ordering::SeqCst), 2, "{reply:?}");
            assert_eq!(lost, want_lost, "{reply:?}");
            client.close().await;
            server.abort();
        }
    }
}
