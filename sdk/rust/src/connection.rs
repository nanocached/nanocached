//! One already-identified connection to a single nanocached-node,
//! speaking the cache protocol (`G`/`S`/`D` — the `A` identify exchange
//! happens in `identify` before a `Connection` exists). Requests are
//! pipelined onto the socket and matched to responses in send order
//! (request pipelining): a dedicated read task, spawned in `new`, consumes
//! responses and dispatches each to the oldest still-pending request,
//! since nanocached-node itself only ever answers in the order it
//! received requests. Enqueuing the pending slot and writing the frame
//! happen under one `tokio::sync::Mutex`, so concurrent callers' queue
//! order always matches the order their frames actually hit the wire.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{split, AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::sync::{oneshot, watch, Mutex};

use crate::error::{Error, Result};
use crate::identify::Stream;

/// The server's own request cap is 1 MiB; this constant doubles that as
/// headroom, so a claimed length beyond it is definitely a corrupt or
/// malicious frame, never just a legitimately large value.
const MAX_VALUE_LENGTH: usize = 2 * 1024 * 1024;

/// Caps a response header line (`read_line`, shared with identify.rs's
/// discovery node-list headers) before it can grow without bound: every
/// real header line (`V <len> <tag>`, `S <tag>`, a discovery `N <count>
/// <r>`/entry line, ...) is a few dozen bytes at most, so a peer that
/// never sends the terminating `\n` is corrupt or hostile, not just slow
/// — 4 KiB is generous headroom while still bounding its memory pressure
/// on the client (issue #47 audit item R2, mirrors `MAX_VALUE_LENGTH`'s
/// rationale for the `V` body).
const MAX_HEADER_LINE_LENGTH: usize = 4 * 1024;

/// Bounds an `M` (multi-get, issue #151) reply's hit bodies summed across
/// the whole reply. Each entry's own declared length is already rejected
/// above `MAX_VALUE_LENGTH`, but that alone doesn't bound the reply as a
/// whole (issue #207, follow-up to #179's per-value fix): a node
/// answering a several-hundred-key multi-get with every entry near the
/// per-value cap could still force hundreds of MB of allocation from a
/// single reply. 64 MiB, matching `compression.rs`'s own
/// `MAX_DECOMPRESSED_LENGTH` — a wire reply legitimately needing more
/// than that in one round trip is unreasonable; callers should batch
/// smaller rather than pushing this cap up. `O` (multi-set) acks carry no
/// bodies at all — just fixed single-character tokens on one header line
/// that's already bounded by `MAX_HEADER_LINE_LENGTH` — so they need no
/// equivalent cumulative bound. Public-but-hidden purely as a test hook,
/// mirroring `REQUEST_TIMEOUT_MS` below — read fresh on every `M` reply
/// rather than once at connect, so a test that lowers it should restore
/// it immediately after the one call it means to affect.
#[doc(hidden)]
pub static MAX_MULTI_GET_RESPONSE_BYTES: AtomicUsize = AtomicUsize::new(64 * 1024 * 1024);

/// Bounds a request's full round trip (write + wait for its matched
/// response), in milliseconds: without it, a half-open server that
/// accepts the TCP connection but never writes back — or stops
/// mid-stream — would hang `get`/`set`/`delete` forever awaiting a
/// response that never comes, wedging every other pending caller behind
/// it (and, transitively, `close()`'s in-flight background-write
/// drain). Generous versus the server's own 10s outbound timeouts.
///
/// Cross-SDK note: like the Go SDK's connection-level deadline this is
/// *progress-based* (issue #488): a request's timer is armed per request,
/// but when it fires the request is only given up if the connection has
/// received no response at all within the last window — if it has, the
/// server is answering, the request is merely queued behind others, and
/// the wait is re-armed for whatever is left of the window since that
/// last response. A slot nothing will ever answer (a half-open server) is
/// therefore still reclaimed within one window of the connection going
/// quiet, while deep pipelining against a slow-but-healthy server no
/// longer times out requests the server is on its way to answering.
/// Public-but-hidden purely as a test hook, mirroring
/// `client::KEEPALIVE_INTERVAL_MS` — but read fresh on every request
/// rather than once at connect, so a test that lowers it should restore
/// it immediately after the one call it means to affect, and should
/// pick a value comfortably above every other test's own simulated
/// server delays to avoid tripping over a concurrently running one.
#[doc(hidden)]
pub static REQUEST_TIMEOUT_MS: AtomicU64 = AtomicU64::new(30_000);

/// A raw response marker byte, its value bytes (`V`/`I` only), and —
/// `I` only (issue #129) — the entry's remaining TTL in seconds, if the
/// response carried one. What the read task parses off the wire, before
/// `get`/`set`/`delete`/`incr` convert it into a [`ResponseKind`] or a
/// `WrongNode`/`NotNumeric`/protocol error. The echoed tag (echoed
/// response tags), when present, is verified against the pending slot's
/// expected tag by the read loop itself and never reaches this type — see
/// `WireResponse`.
/// The fourth field is only ever `Some` for an `M`/`O` response (issue
/// #151, docs/protocol.html#multi) — every other marker leaves it
/// `None`, `value`/`ttl_seconds` unused for those two markers instead.
type RawResponse = (u8, Option<Vec<u8>>, Option<u64>, Option<Vec<MultiEntry>>);
type RawResponseSender = oneshot::Sender<std::result::Result<RawResponse, SlotError>>;

/// Why the read loop failed a pending request. `sent` is true for every
/// failure except one the node is known not to have acted on: then
/// `single_attempt` hands `error` back as it is, and a plain
/// [`Error::ConnectionLost`] keeps the redial and resend a non-idempotent
/// request gets when nothing was sent (issue #2161). Otherwise it passes
/// through `mark_sent`, because the frame was written.
#[derive(Clone)]
struct SlotError {
    error: Error,
    sent: bool,
}

impl SlotError {
    /// A failure of a request the node never read (the requests pipelined
    /// behind one it answered with `En`).
    fn not_run(error: Error) -> Self {
        Self { error, sent: false }
    }
}

impl From<Error> for SlotError {
    fn from(error: Error) -> Self {
        Self { error, sent: true }
    }
}

/// A pending request's queue slot: the sender its response ultimately
/// resolves, plus — on a tagged connection (echoed response tags) — the tag it was
/// sent with, which the read loop checks the response's echoed tag
/// against before handing the response off. `tag` is always `None` on an
/// untagged connection, and simply unused.
struct PendingSlot {
    tag: Option<u32>,
    queued_ms: u64,
    unrepeatable: bool,
    tx: Option<RawResponseSender>,
}

impl PendingSlot {
    fn answer(&mut self, answer: std::result::Result<RawResponse, SlotError>) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(answer);
        }
    }
}

tokio::task_local! {
    static UNREPEATABLE: ();
}

pub(crate) async fn unrepeatable<T>(request: impl std::future::Future<Output = T>) -> T {
    UNREPEATABLE.scope((), request).await
}

struct WriteState {
    /// `None` once poisoned (or for the pre-poisoned placeholder,
    /// `dead()`, which never opened a socket) — further requests fail
    /// as connection-lost rather than reusing a torn-down half.
    write_half: Option<WriteHalf<Stream>>,
    /// Echoed response tags: this connection's tag counter, a u32 wrapping at its
    /// width — claimed under this same lock, in the same critical section
    /// that enqueues the pending slot and writes the frame, so tag order
    /// can never skew from queue/wire order (request pipelining's invariant).
    /// Unused (stays 0) on an untagged connection.
    next_tag: u32,
}

struct Shared {
    /// Held by a request for its whole write, which can block for as long
    /// as the server isn't reading. It therefore must not guard anything
    /// the read task needs to dispatch a response — that is `pending`
    /// below, in its own lock. With one lock for both, a large write
    /// blocked on a server that is itself blocked writing responses to a
    /// read task waiting for that lock deadlocked until the request
    /// timeout poisoned the connection.
    write_state: Mutex<WriteState>,
    /// Requests written (or being written) and awaiting their response,
    /// oldest first — the read task pops, writers push (always while
    /// holding `write_state`, so queue order is wire order). A plain
    /// `std` mutex: every critical section is a push or a pop, never
    /// held across an `.await`.
    pending: std::sync::Mutex<VecDeque<PendingSlot>>,
    closed: AtomicBool,
    retired: AtomicBool,
    /// Set (before `closed` wakes the read task) when the connection was
    /// closed because a request's deadline expired, so the read loop's
    /// drain fails every request queued with it as timed out too (issue
    /// #2162) rather than as a plain loss that would be redialed and sent
    /// again.
    timed_out: AtomicBool,
    /// Milliseconds since `epoch` of the last request — what the
    /// keep-alive timer checks against its interval.
    last_used_ms: AtomicU64,
    /// Milliseconds since `epoch` at which the read task last parsed a
    /// complete response of any kind — what `Connection::request` and
    /// `response_overdue` take as "the connection is making progress"
    /// (issue #488). Zero until the
    /// first response.
    last_response_ms: AtomicU64,
    /// Whether a keep-alive ping is outstanding on this connection — see
    /// `Connection::begin_keepalive_ping`.
    keepalive_ping_in_flight: AtomicBool,
    epoch: Instant,
    /// The open-targets key this connection was counted against (see
    /// `open_targets`) — `None` for the pre-poisoned `dead()` placeholder,
    /// which never opened a socket and so was never counted.
    tracking_key: Option<String>,
    /// Echoed response tags: negotiated during identify (see `identify::Identified`) —
    /// when true, every request carries a tag the server echoes, and the
    /// read loop verifies the echo against the oldest pending slot before
    /// resolving it.
    tagged: bool,
}

impl Shared {
    /// Flips `closed` and wakes the read task, which performs the actual
    /// async cleanup (draining pending, dropping the write half) on its
    /// own exit — see `read_loop`. Sync and safe to call more than once;
    /// only the first call has any effect, so every poison trigger
    /// (a failed write, a failed read, a caller-detected mismatch, an
    /// explicit `close()`, a write cancelled mid-flight) can call this
    /// directly without coordinating with the others.
    fn mark_closed(&self, shutdown: &watch::Sender<bool>) {
        self.mark_closed_because(shutdown, false);
    }

    /// As [`Self::mark_closed`], recording whether a request deadline is
    /// the cause (`timed_out`) when this call is the one that closes it.
    fn mark_closed_because(&self, shutdown: &watch::Sender<bool>, timed_out: bool) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        if timed_out {
            self.timed_out.store(true, Ordering::SeqCst);
        }
        if let Some(key) = &self.tracking_key {
            crate::open_targets::decrement(key);
        }
        let _ = shutdown.send(true);
    }

    fn closed_error(&self) -> Error {
        // Issue #2162: closed because a request ahead of this one ran
        // out its deadline with no response at all, which this one
        // would wait out again if it were redialed and sent again. The
        // other SDKs fail it as timed out too; the client does not
        // resend a timed-out request.
        if self.timed_out.load(Ordering::SeqCst) {
            Error::ConnectionLostTimedOut("nanocached: request timed out: no response from the server within the request timeout".to_string())
        } else {
            Error::ConnectionLost("nanocached: connection closed".to_string())
        }
    }

    fn elapsed_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    fn response_window_left(&self, timeout: Duration) -> Duration {
        let Some(queued_ms) = self.pending.lock().unwrap().front().map(|s| s.queued_ms) else {
            return timeout;
        };
        let since = queued_ms.max(self.last_response_ms.load(Ordering::SeqCst));
        timeout.saturating_sub(Duration::from_millis(
            self.elapsed_ms().saturating_sub(since),
        ))
    }
}

const ABANDONED_REQUEST_SLACK: Duration = Duration::from_millis(100);

pub(crate) type Admit<'a> = Option<&'a (dyn Fn() -> bool + Sync)>;

pub(crate) struct Connection {
    shared: Arc<Shared>,
    shutdown: watch::Sender<bool>,
    /// Per-request round-trip deadline (see `request`). Resolved once per
    /// client from `Options::request_timeout` (falling back to the
    /// `REQUEST_TIMEOUT_MS` static) and carried per connection, so tests can
    /// shorten it on their own client without mutating the shared static —
    /// which, read on every request while the suite runs concurrently, could
    /// time out an unrelated test's request.
    request_timeout: Duration,
    /// Retryable-error status `R` (issue #125): every `R` this connection
    /// ever receives increments this — shared with every other connection
    /// this client opens (see `NanocachedClient::connect`'s
    /// `transient_retries` and `slot_connection`/`reconnect_proxy`'s
    /// reuse of `Inner.stats.transient_retries`), so the count survives
    /// this one connection being replaced by a later redial. Never read
    /// directly here; `NanocachedClient::stats()` is the only reader.
    transient_retries: Arc<AtomicU64>,
}

pub(crate) enum ResponseKind {
    Value(Vec<u8>),
    NotFound,
    Stored,
    Deleted,
    /// `C` — issue #106's `clear`/`clear_all` ack. Neither `c` nor `F` is
    /// key-addressed, so this is the only outcome besides an error; there
    /// is no `NotFound`/`W` counterpart to distinguish (clearing an
    /// already-empty namespace still acks `C`).
    Cleared,
    /// `I` — issue #129's `incr`/`decr` ack: the entry's new counter
    /// value, plus its remaining TTL in seconds when it has one (mirrors
    /// `S`'s own optional TTL field, just on the response side). The
    /// key-missing (`N`) and not-numeric (`T`) outcomes are surfaced as
    /// [`ResponseKind::NotFound`] and [`Error::NotNumeric`] respectively,
    /// not as variants here — see `Connection::incr`.
    Incr(i64, Option<u64>),
    /// `V <len> <ttl>` — issue #825's get-and-touch reply: the value, with
    /// the TTL now in effect (not surfaced). A plain `get` is never
    /// answered this way, so `get` treats it as a desync; `get_and_touch`
    /// accepts it as well as a bare [`ResponseKind::Value`] (no TTL left
    /// on the entry).
    TouchedValue(Vec<u8>),
    /// `M` (multi-get) or `O` (multi-set) — issue #151,
    /// docs/protocol.html#multi. One entry per requested key, in request
    /// order; see [`MultiEntry`].
    Multi(Vec<MultiEntry>),
    /// `Y` — issue #871's batched touch reply (without `G`): one entry per
    /// requested key, in request order — [`MultiEntry::Stored`] (`S`,
    /// touched), [`MultiEntry::Miss`] (`N`, no live entry) or
    /// [`MultiEntry::WrongNode`]. With `G` the reply is an ordinary
    /// [`ResponseKind::Multi`] (`M`).
    MultiTouch(Vec<MultiEntry>),
}

/// One key's outcome inside an `M` (multi-get) or `O` (multi-set)
/// response (issue #151, docs/protocol.html#multi) — a batch never
/// fails as a whole, so each key's result is independent of every
/// other key's. Reused for both response kinds rather than two
/// near-identical types:
/// - `M`: [`Self::Hit`] (the value, possibly empty) or [`Self::Miss`]
///   (`-`); [`Self::WrongNode`] is a per-key `W`.
/// - `O`: [`Self::Stored`] (`S`) or [`Self::WrongNode`] (`W`); there is
///   no miss shape (`O` never uses [`Self::Hit`]/[`Self::Miss`]).
/// - `Y` (issue #871): [`Self::Stored`] (`S`, touched), [`Self::Miss`]
///   (`N`) or [`Self::WrongNode`]. With `G` the reply is an `M`.
#[derive(Debug, Clone)]
pub(crate) enum MultiEntry {
    Hit(Vec<u8>),
    Miss,
    Stored,
    WrongNode,
}

/// The three `<cond>` shapes `k`/`x` accept (compare-and-set, issue
/// #141) — see `cas_condition_token`, `Connection::cas_set`, and
/// `Connection::cas_delete`. `x` only ever uses `Digest` (an
/// absent/present-only conditioned delete is already the plain,
/// unconditional `D`/`d` — see `Connection::cas_delete`'s doc comment),
/// but the type is shared with `k` rather than split in two, since
/// `Digest` is identical either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CasCondition {
    /// Wire `A`: succeeds only if the key is absent (including lazily
    /// expired) — `add`/`putIfAbsent`.
    Absent,
    /// Wire `P`: succeeds only if the key currently holds any (unexpired)
    /// value, whatever it is — the two-argument `replace(key, value)`.
    Present,
    /// Wire: the 32-character lowercase hex encoding of this digest —
    /// succeeds only if the key holds an unexpired value whose
    /// [`crate::cas::content_digest`] equals it exactly.
    Digest([u8; 16]),
}

/// The literal wire token for one of [`CasCondition`]'s three shapes:
/// `A`/`P` bare, or the digest's 32-character lowercase hex encoding
/// (reusing [`crate::cas::CasToken`]'s `Display` so the hex-encoding
/// logic isn't duplicated between the wire-writing and the public-API
/// sides of CAS).
fn cas_condition_token(condition: CasCondition) -> String {
    match condition {
        CasCondition::Absent => "A".to_string(),
        CasCondition::Present => "P".to_string(),
        CasCondition::Digest(digest) => crate::cas::CasToken::from(digest).to_string(),
    }
}

/// RAII guard around the write half of a round trip: if the enclosing
/// future is dropped while `write_all` or the `flush` after it is still
/// pending (a caller abandoning the request, e.g. via
/// `tokio::time::timeout`), the frame may be only partially on the wire — desyncing every request queued
/// behind this one too, unlike abandoning a request *after* its write
/// completed (see `Connection::request`, which leaves that case for the
/// read task to handle by simply finding no one listening). `completed`
/// is set only once the write and flush actually return (Ok or Err); Drop
/// while it's still `false` means we were cancelled mid-write.
struct WriteGuard<'a> {
    shared: &'a Shared,
    shutdown: &'a watch::Sender<bool>,
    completed: bool,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.shared.mark_closed(self.shutdown);
        }
    }
}

/// An outstanding keep-alive ping's claim on its connection — see
/// `Connection::begin_keepalive_ping`.
pub(crate) struct KeepalivePing {
    shared: Arc<Shared>,
}

impl Drop for KeepalivePing {
    fn drop(&mut self) {
        self.shared
            .keepalive_ping_in_flight
            .store(false, Ordering::SeqCst);
    }
}

/// Safety net for a `Connection` discarded without `close()`: the read
/// task only exits on the shutdown signal, so without this it — and the
/// socket it holds — would outlive the handle for as long as the server
/// kept the connection open. Every current call site does call `close()`
/// first, in which case this is a no-op (`mark_closed` is idempotent).
impl Drop for Connection {
    fn drop(&mut self) {
        self.shared.mark_closed(&self.shutdown);
    }
}

impl Connection {
    /// `tracking_key` is the client's winning connect address ("host:port"
    /// of whichever configured address answered `connect()`) — every
    /// socket the client ever opens, regardless of which node it dials,
    /// is counted against that one key (see `open_targets`). `transient_retries`
    /// is the client-wide counter (issue #125) every connection this
    /// client ever opens shares — see the field's own doc comment.
    pub(crate) fn new(
        stream: Stream,
        tracking_key: String,
        tagged: bool,
        transient_retries: Arc<AtomicU64>,
        request_timeout: Duration,
    ) -> Self {
        crate::open_targets::increment(&tracking_key);
        let (read_half, write_half) = split(stream);
        // Issue #191: every response header (`read_line`, below) was read
        // one byte at a time straight off the raw `ReadHalf`, costing a
        // syscall/poll per byte. Wrapping it here, in `BufReader::new`
        // (freshly created, never populated from an existing socket read),
        // means the buffer lives for exactly this connection's lifetime —
        // it's moved into `read_loop`, this connection's only reader (see
        // that fn's own doc comment), and dropped with it, so a poisoned
        // or dropped connection can never leak buffered bytes into another
        // one. Mirrors `identify.rs`'s `BufReader::new(stream)` for the
        // same auth/discovery header reads.
        let read_half = BufReader::new(read_half);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let shared = Arc::new(Shared {
            write_state: Mutex::new(WriteState {
                write_half: Some(write_half),
                next_tag: 0,
            }),
            pending: std::sync::Mutex::new(VecDeque::new()),
            closed: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            timed_out: AtomicBool::new(false),
            last_used_ms: AtomicU64::new(0),
            last_response_ms: AtomicU64::new(0),
            keepalive_ping_in_flight: AtomicBool::new(false),
            epoch: Instant::now(),
            tracking_key: Some(tracking_key),
            tagged,
        });

        let read_shared = Arc::clone(&shared);
        let read_shutdown_tx = shutdown_tx.clone();
        tokio::spawn(read_loop(
            read_half,
            read_shared,
            read_shutdown_tx,
            shutdown_rx,
            request_timeout + ABANDONED_REQUEST_SLACK,
        ));

        Self {
            shared,
            shutdown: shutdown_tx,
            transient_retries,
            request_timeout,
        }
    }

    /// A pre-poisoned placeholder for a newly discovered node — see the
    /// `write_state` field docs. Never actually processes a request (it
    /// fails closed before touching the wire), so its own
    /// `transient_retries` counter is a throwaway, never shared with — or
    /// read back through — the client's real one.
    pub(crate) fn dead() -> Self {
        let (shutdown_tx, _) = watch::channel(true);
        Self {
            shared: Arc::new(Shared {
                write_state: Mutex::new(WriteState {
                    write_half: None,
                    next_tag: 0,
                }),
                pending: std::sync::Mutex::new(VecDeque::new()),
                closed: AtomicBool::new(true),
                retired: AtomicBool::new(false),
                timed_out: AtomicBool::new(false),
                last_used_ms: AtomicU64::new(0),
                last_response_ms: AtomicU64::new(0),
                keepalive_ping_in_flight: AtomicBool::new(false),
                epoch: Instant::now(),
                tracking_key: None,
                tagged: false,
            }),
            shutdown: shutdown_tx,
            transient_retries: Arc::new(AtomicU64::new(0)),
            // Never runs a request (fails closed first), so the value is
            // immaterial; the static default keeps it self-consistent.
            request_timeout: Duration::from_millis(REQUEST_TIMEOUT_MS.load(Ordering::SeqCst)),
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::SeqCst)
    }

    pub(crate) fn close(&self) {
        self.shared.mark_closed(&self.shutdown);
    }

    pub(crate) fn close_after_unrepeatable_replies(&self) {
        let awaited = {
            let mut pending = self.shared.pending.lock().unwrap();
            if self.shared.retired.swap(true, Ordering::SeqCst) {
                return;
            }
            let awaited = pending
                .iter()
                .rposition(|slot| slot.unrepeatable)
                .map_or(0, |last| last + 1);
            for slot in pending.iter_mut().filter(|slot| !slot.unrepeatable) {
                slot.answer(Err(self.shared.closed_error().into()));
            }
            pending.truncate(awaited);
            awaited
        };
        if awaited == 0 {
            self.close();
        }
    }

    pub(crate) fn idle(&self) -> Duration {
        let last = self.shared.last_used_ms.load(Ordering::SeqCst);
        self.shared
            .epoch
            .elapsed()
            .saturating_sub(Duration::from_millis(last))
    }

    /// Claims this connection's single keep-alive ping slot: `None` while
    /// an earlier ping is still outstanding (a half-open node, whose ping
    /// blocks until the request timeout) so the keep-alive loop doesn't
    /// stack pings behind it. The returned guard releases the slot when it
    /// is dropped, however the ping task ends.
    pub(crate) fn begin_keepalive_ping(&self) -> Option<KeepalivePing> {
        if self
            .shared
            .keepalive_ping_in_flight
            .swap(true, Ordering::SeqCst)
        {
            return None;
        }
        Some(KeepalivePing {
            shared: Arc::clone(&self.shared),
        })
    }

    /// `namespace` empty means the default namespace — see `encode_get`
    /// for the legacy/namespaced wire split (issue #105).
    pub(crate) async fn get(&self, namespace: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.request(|tag| encode_get(namespace, key, tag)).await? {
            ResponseKind::Value(value) => Ok(Some(value)),
            ResponseKind::NotFound => Ok(None),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `t` (issue #825) to this one node only: replaces the TTL of
    /// the entry at (`namespace`, `key`) without rewriting its value and
    /// returns whether the key existed (`false` on a miss, which a touch
    /// never creates). `ttl_seconds` counts from the node's receipt of
    /// the request: `None` removes the TTL, `Some(0)` expires the entry at
    /// once. Like `incr`, `t` has no legacy uppercase form. Unlike it, a
    /// touch is idempotent and not primary-only — this talks to the ONE
    /// node this connection is dialed to, and [`crate::client::NanocachedClient`]
    /// sends it to every owner. A node that predates the command answers
    /// `En`, which surfaces as [`Error::ServerTooOld`]; any other `E` (the
    /// proxy's outcome-unknown, issue #939) as [`Error::ConnectionLostAfterSend`].
    pub(crate) async fn touch(
        &self,
        namespace: &[u8],
        key: &[u8],
        ttl_seconds: Option<u64>,
        admit: Admit<'_>,
    ) -> Result<bool> {
        match self
            .request_if(admit, |tag| {
                encode_touch(namespace, key, ttl_seconds, false, tag)
            })
            .await
            .map_err(|error| Self::server_too_old(error, "t"))?
        {
            ResponseKind::Stored => Ok(true),
            ResponseKind::NotFound => Ok(false),
            other => Err(self.mismatch(&other)),
        }
    }

    /// As [`Self::touch`] with the `G` flag: also returns the value
    /// (`None` on a miss).
    pub(crate) async fn get_and_touch(
        &self,
        namespace: &[u8],
        key: &[u8],
        ttl_seconds: Option<u64>,
        admit: Admit<'_>,
    ) -> Result<Option<Vec<u8>>> {
        match self
            .request_if(admit, |tag| {
                encode_touch(namespace, key, ttl_seconds, true, tag)
            })
            .await
            .map_err(|error| Self::server_too_old(error, "t"))?
        {
            ResponseKind::TouchedValue(value) | ResponseKind::Value(value) => Ok(Some(value)),
            ResponseKind::NotFound => Ok(None),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Turns the node's `En` (an unknown command) into
    /// [`Error::ServerTooOld`] naming `command`, leaving every other error
    /// as it was. Only the touch methods call this, so every other
    /// command keeps surfacing the `Protocol` error it always did for an
    /// `En`. Any other `E` (the proxy's outcome-unknown, issue #939) is
    /// already a connection loss after the send (see `read_one_response`).
    fn server_too_old(error: Error, command: &'static str) -> Error {
        match error {
            Error::Protocol(message) if message == SERVER_REJECTED_MESSAGE => {
                Error::ServerTooOld { command }
            }
            other => other,
        }
    }

    /// `ttl_seconds == 0` means no expiry — mapped to the wire exactly as
    /// the absent-TTL frame always was. `namespace` empty means the
    /// default namespace — see `encode_set` (issue #105).
    pub(crate) async fn set(
        &self,
        namespace: &[u8],
        key: &[u8],
        value: &[u8],
        ttl_seconds: u64,
        admit: Admit<'_>,
    ) -> Result<()> {
        match self
            .request_if(admit, |tag| {
                encode_set(namespace, key, value, ttl_seconds, tag)
            })
            .await?
        {
            ResponseKind::Stored => Ok(()),
            other => Err(self.mismatch(&other)),
        }
    }

    /// `namespace` empty means the default namespace — see `encode_delete`
    /// (issue #105).
    pub(crate) async fn delete(
        &self,
        namespace: &[u8],
        key: &[u8],
        admit: Admit<'_>,
    ) -> Result<bool> {
        match self
            .request_if(admit, |tag| encode_delete(namespace, key, tag))
            .await?
        {
            ResponseKind::Deleted => Ok(true),
            ResponseKind::NotFound => Ok(false),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Drops every entry in `namespace` on this one node (issue #106's
    /// `c`) — `namespace` empty clears the default namespace. Not
    /// key-addressed (a namespace's keys are spread over every node by
    /// HRW), so unlike `get`/`set`/`delete` this alone never sees a `W`;
    /// fanning the call out to every node and aggregating the result is
    /// [`crate::client::NanocachedClient`]'s job, not this connection's.
    pub(crate) async fn clear(&self, namespace: &[u8], admit: Admit<'_>) -> Result<()> {
        match self
            .request_if(admit, |tag| encode_clear(namespace, tag))
            .await?
        {
            ResponseKind::Cleared => Ok(()),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Drops every namespace on this one node, the default one included
    /// (issue #106's `F`). See `clear`'s doc comment for the
    /// not-key-addressed / fan-out note, which applies here too.
    pub(crate) async fn clear_all(&self, admit: Admit<'_>) -> Result<()> {
        match self.request_if(admit, encode_clear_all).await? {
            ResponseKind::Cleared => Ok(()),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `i` (issue #129) to this one node only, and returns the new
    /// counter value plus its remaining TTL (if any) — `None` on a
    /// key-missing `N`, or `Err(Error::NotNumeric)` (propagated by `?` off
    /// `request`) on a not-numeric/overflow `T`. `namespace` empty means
    /// the default namespace, exactly like `get`/`set`/`delete` — but
    /// unlike those, `i` has no legacy uppercase form; even the default
    /// namespace goes out namespaced (see `encode_incr`).
    ///
    /// Deliberately dumb: this alone never fans anything out to replicas.
    /// Cluster replication of the result — forwarding the literal new
    /// value to the remaining owners as an ordinary `set`, never replaying
    /// `i` on them — is [`crate::client::NanocachedClient`]'s job (see its
    /// `incr_in`), precisely because replaying the increment on a replica
    /// could let it drift from the primary (a dropped earlier replica
    /// write, an independent eviction) instead of staying byte-identical.
    pub(crate) async fn incr(
        &self,
        namespace: &[u8],
        key: &[u8],
        delta: i64,
    ) -> Result<Option<(i64, Option<u64>)>> {
        match self
            .request(|tag| encode_incr(namespace, key, delta, tag))
            .await?
        {
            ResponseKind::Incr(value, ttl_seconds) => Ok(Some((value, ttl_seconds))),
            ResponseKind::NotFound => Ok(None),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `k` (compare-and-set, issue #141) to this one node only, and
    /// returns whether `condition` held: `true` (wire `S`, the same
    /// acknowledgement a plain `set` gives) means `value` is now stored;
    /// `false` (wire `N`, the same "nothing to act on" status a miss
    /// already uses) means the condition didn't hold and nothing changed
    /// — a mismatch is a plain boolean outcome here, never an error.
    /// `namespace` empty means the default namespace, exactly like
    /// `incr` — `k` has no legacy uppercase form either.
    ///
    /// Deliberately dumb, exactly like `incr`: never fans anything out to
    /// replicas on its own. Cluster replication of a success — forwarding
    /// the literal new value to the remaining owners as an ordinary
    /// `set`, never replaying `k` on them — is
    /// [`crate::client::NanocachedClient`]'s job (see its `cas_set_once`),
    /// for exactly the reason `incr`'s replication is: a replica
    /// evaluating `condition` against its own possibly-different copy
    /// could reach a different outcome than the primary just did.
    pub(crate) async fn cas_set(
        &self,
        namespace: &[u8],
        key: &[u8],
        value: &[u8],
        condition: CasCondition,
        ttl_seconds: u64,
    ) -> Result<bool> {
        match self
            .request(|tag| encode_cas_set(namespace, key, value, condition, ttl_seconds, tag))
            .await?
        {
            ResponseKind::Stored => Ok(true),
            ResponseKind::NotFound => Ok(false),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `x` (compare-and-set, issue #141) to this one node only —
    /// the two-argument `remove(key, old)`. `condition` here is always a
    /// digest: an absent- or present-only conditioned delete is already
    /// the plain, unconditional `delete`. See `cas_set`'s doc comment for
    /// the boolean-not-error mismatch convention (wire `D`/`N`, same as a
    /// plain `delete`'s own hit/miss) and the "replicate the result,
    /// never the op" replication rule, both of which apply here
    /// identically — a success replicates as a plain `delete`.
    pub(crate) async fn cas_delete(
        &self,
        namespace: &[u8],
        key: &[u8],
        digest: [u8; 16],
    ) -> Result<bool> {
        match self
            .request(|tag| encode_cas_delete(namespace, key, digest, tag))
            .await?
        {
            ResponseKind::Deleted => Ok(true),
            ResponseKind::NotFound => Ok(false),
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `m` (issue #151, docs/protocol.html#multi) — one round trip
    /// for every key in `keys`. `entries[i]` answers `keys[i]`, in
    /// request order. A reply whose roster length doesn't match
    /// `keys.len()` is treated as a desynced connection, same stance as
    /// [`Self::mismatch`] — a malformed reply can't be trusted
    /// key-for-key.
    pub(crate) async fn multi_get(
        &self,
        namespace: &[u8],
        keys: &[Vec<u8>],
    ) -> Result<Vec<MultiEntry>> {
        match self
            .request(|tag| encode_multi_get(namespace, keys, tag))
            .await?
        {
            ResponseKind::Multi(entries) if entries.len() == keys.len() => Ok(entries),
            ResponseKind::Multi(entries) => {
                self.close();
                Err(Error::ConnectionLost(format!(
                    "nanocached: multi-get response roster length {} does not match request key count {} (connection desynced)",
                    entries.len(),
                    keys.len()
                )))
            }
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `o` (issue #151) — stores every key/value pair in one round
    /// trip, one shared `ttl_seconds` (0 means no expiry) for the whole
    /// batch rather than per key. `entries[i]` answers
    /// `keys[i]`/`values[i]`, in request order; see [`Self::multi_get`]
    /// for the same "only a desynced roster is an error" stance.
    /// Generic over the key/value byte container (issue #233) — see
    /// [`crate::client::NanocachedClient::multi_set_chunked`]'s own doc
    /// comment for why.
    pub(crate) async fn multi_set<B: AsRef<[u8]>>(
        &self,
        namespace: &[u8],
        keys: &[B],
        values: &[B],
        ttl_seconds: u64,
        admit: Admit<'_>,
    ) -> Result<Vec<MultiEntry>> {
        match self
            .request_if(admit, |tag| {
                encode_multi_set(namespace, keys, values, ttl_seconds, tag)
            })
            .await?
        {
            ResponseKind::Multi(entries) if entries.len() == keys.len() => Ok(entries),
            ResponseKind::Multi(entries) => {
                self.close();
                Err(Error::ConnectionLostAfterSend(format!(
                    "nanocached: multi-set response roster length {} does not match request key count {} (connection desynced)",
                    entries.len(),
                    keys.len()
                )))
            }
            other => Err(self.mismatch(&other)),
        }
    }

    /// Sends `y` (issue #871) — the batched touch: one round trip replaces
    /// the TTL of every entry in `keys`, one shared `ttl_seconds` for the
    /// whole batch (`None` removes the TTL, `Some(0)` expires the entries
    /// at once). Without `with_value` the reply is `Y`, one entry per key —
    /// [`MultiEntry::Stored`] (touched), [`MultiEntry::Miss`] or
    /// [`MultiEntry::WrongNode`]; with it (the `G` flag) the reply is
    /// `m`'s `M` roster for the keys touched — [`MultiEntry::Hit`] with
    /// the value, and a value that did not fit the node's reply is a
    /// [`MultiEntry::Miss`], left untouched. `entries[i]` answers
    /// `keys[i]`; a roster of the wrong length is a desynced connection,
    /// as for [`Self::multi_get`]. A node that predates the command
    /// answers `En`, which surfaces as [`Error::ServerTooOld`]; any other `E`
    /// (the proxy's outcome-unknown, issue #939) as
    /// [`Error::ConnectionLostAfterSend`].
    pub(crate) async fn multi_touch<B: AsRef<[u8]>>(
        &self,
        namespace: &[u8],
        keys: &[B],
        ttl_seconds: Option<u64>,
        with_value: bool,
        admit: Admit<'_>,
    ) -> Result<Vec<MultiEntry>> {
        let response = self
            .request_if(admit, |tag| {
                encode_multi_touch(namespace, keys, ttl_seconds, with_value, tag)
            })
            .await
            .map_err(|error| Self::server_too_old(error, "y"))?;
        match response {
            ResponseKind::Multi(entries) if with_value && entries.len() == keys.len() => {
                Ok(entries)
            }
            ResponseKind::MultiTouch(entries) if !with_value && entries.len() == keys.len() => {
                Ok(entries)
            }
            ResponseKind::Multi(entries) | ResponseKind::MultiTouch(entries)
                if entries.len() != keys.len() =>
            {
                self.close();
                Err(Error::ConnectionLostAfterSend(format!(
                    "nanocached: multi-touch response roster length {} does not match request key count {} (connection desynced)",
                    entries.len(),
                    keys.len()
                )))
            }
            other => Err(self.mismatch(&other)),
        }
    }

    async fn request<F>(&self, build: F) -> Result<ResponseKind>
    where
        F: Fn(Option<u32>) -> Vec<u8>,
    {
        self.request_if(None, build).await
    }

    /// Wraps `request_uncapped` in the request timeout, progress-aware
    /// (issue #488, see `REQUEST_TIMEOUT_MS`): when the timer fires and
    /// the connection has received no response at all for a whole window,
    /// the server is presumed dead (a half-open server that accepts but
    /// never answers looks identical to one that's still slow) and this
    /// connection is poisoned so the abandoned request's queue slot —
    /// otherwise stuck forever with no receiver ever coming back for it,
    /// since nothing will ever answer — gets cleared and the socket
    /// released. If a response did arrive within the window, the server
    /// is merely working through the queue ahead of this request, and the
    /// wait continues for the remainder of the window since that last
    /// response. The pending future is kept alive across re-arms (only
    /// the timer wrapper is recreated), so `WriteGuard`'s
    /// cancelled-mid-write handling is never tripped by a re-arm.
    async fn request_if<F>(&self, admit: Admit<'_>, build: F) -> Result<ResponseKind>
    where
        F: Fn(Option<u32>) -> Vec<u8>,
    {
        let timeout = self.request_timeout;
        let pending = self.request_uncapped(admit, build);
        tokio::pin!(pending);
        let mut wait = timeout;
        loop {
            match tokio::time::timeout(wait, &mut pending).await {
                Ok(result) => return result,
                Err(_) => {
                    let now_ms = self.shared.elapsed_ms();
                    let last_ms = self.shared.last_response_ms.load(Ordering::SeqCst);
                    let since_last = Duration::from_millis(now_ms.saturating_sub(last_ms));
                    if last_ms != 0 && since_last < timeout {
                        // Progress within the window: keep waiting for
                        // what's left of it, measured from that response.
                        wait = timeout - since_last;
                        continue;
                    }
                    // Issue #2162: every request pipelined behind this one
                    // is failed as timed out with it (see `reject_pending`).
                    self.shared.mark_closed_because(&self.shutdown, true);
                    return Err(Error::ConnectionLostTimedOut(format!(
                        "nanocached: request timed out after {timeout:?} with no response from the server"
                    )));
                }
            }
        }
    }

    /// Retryable-error status `R` (issue #125): up to 2 retries (3
    /// attempts total) of the same request on this same connection, no
    /// redial, no teardown — see the module-level `R` notes on
    /// `read_one_response`/`read_loop`. Slept before the first and
    /// second retry respectively; `RETRY_DELAYS_MS.len()` is the number
    /// of retries, one less than the attempt count.
    const RETRY_DELAYS_MS: [u64; 2] = [50, 100];

    /// Runs `build` against this connection, transparently retrying up to
    /// [`Self::RETRY_DELAYS_MS`]'s length more times (issue #125) whenever
    /// the server answers `R` — this request specifically failed
    /// transiently (e.g. a proxy's upstream node was briefly unreachable)
    /// and the connection itself is fine, so unlike a `ConnectionLost`
    /// this never redials: the exact same connection just tries again,
    /// after the matching delay. Every `R` received — including the
    /// last, exhausting one — counts in `transient_retries`. If every
    /// attempt answers `R`, this gives up (without closing anything) and
    /// returns [`Error::Retryable`] instead.
    ///
    /// `build` must be callable more than once (`Fn`, not `FnOnce`) since
    /// a retry claims a fresh tag and rebuilds the frame from scratch —
    /// every call site here only ever closes over `Copy` data (references,
    /// a `u64` TTL), so this is free.
    async fn request_uncapped<F>(&self, admit: Admit<'_>, build: F) -> Result<ResponseKind>
    where
        F: Fn(Option<u32>) -> Vec<u8>,
    {
        const ATTEMPTS: usize = Connection::RETRY_DELAYS_MS.len() + 1;
        for attempt in 0..ATTEMPTS {
            let raw = self.single_attempt(admit, &build).await?;
            if raw.0 != b'R' {
                return ResponseKind::try_from(raw);
            }
            self.transient_retries.fetch_add(1, Ordering::Relaxed);
            if let Some(&delay_ms) = Self::RETRY_DELAYS_MS.get(attempt) {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
        }
        Err(Error::Retryable(format!(
            "nanocached: request failed transiently {ATTEMPTS} times in a row"
        )))
    }

    /// One request/response round trip: enqueues a pending slot and
    /// writes `frame` under one lock (see the module doc comment), then
    /// waits on its own oneshot receiver — not the socket. If this future
    /// is dropped while awaiting that receiver (the write already
    /// completed), the slot is simply left in the queue: the read task
    /// will eventually find no receiver listening and move on, exactly
    /// like the TypeScript SDK's Connection, whose plain Promises can't
    /// be cancelled out from under `pending` at all — every request
    /// behind it in the queue is unaffected. (`request`'s timeout wrapper
    /// additionally poisons the connection outright when it fires, since
    /// in that case nothing is ever going to answer.)
    ///
    /// Returns the raw `(marker, value)` rather than a [`ResponseKind`] —
    /// `request_uncapped` inspects the marker itself first (`R`, issue
    /// #125, never becomes a `ResponseKind` at all) before converting.
    async fn single_attempt<F>(&self, admit: Admit<'_>, build: &F) -> Result<RawResponse>
    where
        F: Fn(Option<u32>) -> Vec<u8>,
    {
        if self.is_closed() {
            return Err(Error::ConnectionLost(
                "nanocached: connection is closed".to_string(),
            ));
        }

        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.shared.write_state.lock().await;
            if state.write_half.is_none() {
                return Err(Error::ConnectionLost(
                    "nanocached: connection is closed".to_string(),
                ));
            }
            if admit.is_some_and(|admit| !admit()) {
                return Err(Error::NotAdmitted);
            }
            let queued_ms = self.shared.elapsed_ms();
            self.shared.last_used_ms.store(queued_ms, Ordering::SeqCst);

            // Echoed response tags: claim this connection's next tag (if tagged) and
            // build the frame in the same critical section that enqueues
            // the pending slot and writes it, so tag order can never skew
            // from queue/wire order (request pipelining's invariant). `None` on an
            // untagged connection produces exactly the pre-0019 frame.
            let tag = if self.shared.tagged {
                let tag = state.next_tag;
                state.next_tag = state.next_tag.wrapping_add(1);
                Some(tag)
            } else {
                None
            };
            let frame = build(tag);

            {
                let mut pending = self.shared.pending.lock().unwrap();
                if self.shared.retired.load(Ordering::SeqCst) {
                    return Err(Error::ConnectionLost(
                        "nanocached: connection is closed".to_string(),
                    ));
                }
                pending.push_back(PendingSlot {
                    tag,
                    queued_ms,
                    unrepeatable: UNREPEATABLE.try_with(|_| ()).is_ok(),
                    tx: Some(tx),
                });
            }
            let write_half = state.write_half.as_mut().expect("checked above");

            let mut guard = WriteGuard {
                shared: &self.shared,
                shutdown: &self.shutdown,
                completed: false,
            };
            // A writer blocked here because the peer stopped reading (its
            // receive window is full) must still be released by `close()`:
            // the read task's drain cannot take `write_state` while this
            // write holds it, so without this the writer — and every
            // request queued behind it for the lock — outlived `close()`
            // until the request deadline. The shutdown signal is the same
            // one `close()` flips, so a close that already happened is
            // seen at once (`borrow_and_update`), not waited for.
            let mut shutdown_rx = self.shutdown.subscribe();
            let write_result = if *shutdown_rx.borrow_and_update() {
                Err(Error::ConnectionLost(
                    "nanocached: connection failed: connection closed".to_string(),
                ))
            } else {
                tokio::select! {
                    // `flush` as well as `write_all`: over TLS, `write_all`
                    // returns once rustls has accepted the plaintext, which
                    // can leave up to ~64 KiB of the frame queued inside
                    // rustls, and nothing else on this connection ever
                    // pushes it to the socket (the read half never writes).
                    // On plain TCP `flush` is a no-op. A shutdown while
                    // flushing cancels it exactly as a shutdown while
                    // writing does.
                    result = async {
                        write_half.write_all(&frame).await?;
                        write_half.flush().await
                    } => result.map_err(Error::from),
                    _ = shutdown_rx.changed() => Err(self.shared.closed_error()),
                }
            };
            guard.completed = true;

            if let Err(error) = write_result {
                drop(state);
                self.close();
                return Err(error);
            }
        }

        // Everything past this point runs only once the write and flush above
        // have returned `Ok` — the frame is fully on the wire, so any failure
        // from here on can no longer be reported as "never sent" (issue
        // #225): `apply_reconnecting_no_replay`'s non-idempotent callers
        // (incr/decr, CAS, delete_if_matches) key off exactly this
        // distinction to decide whether redialing and replaying `op` could
        // double-apply an effect the server already committed.
        match rx.await {
            Ok(Ok(raw)) => Ok(raw),
            Ok(Err(SlotError { error, sent: true })) => Err(Self::mark_sent(error)),
            // Issue #2161: the read loop knows the node never read it.
            Ok(Err(SlotError { error, sent: false })) => Err(error),
            Err(_) => Err(Error::ConnectionLostAfterSend(
                "nanocached: connection is closed".to_string(),
            )),
        }
    }

    /// Reclassifies a plain [`Error::ConnectionLost`] as
    /// [`Error::ConnectionLostAfterSend`] — see that variant's doc comment.
    /// Any other error (the `Protocol` a node's `En` gives the request it
    /// refuses, say) is already never replayed by
    /// `apply_reconnecting`/`apply_reconnecting_no_replay` regardless of
    /// this distinction, so it passes through unchanged.
    fn mark_sent(error: Error) -> Error {
        match error {
            Error::ConnectionLost(message) => Error::ConnectionLostAfterSend(message),
            other => other,
        }
    }

    /// A well-formed response of the wrong kind (a `S` answering a G)
    /// means the request/response streams are misaligned — every later
    /// response would answer the wrong request, silently returning other
    /// keys' data. Poison the connection, and classify as connection-lost
    /// so the client's retry layer redials and retries once. Requests
    /// still pending behind this one may already have been resolved with
    /// misaligned data by the time this runs — an inherent limitation of
    /// matching-by-order pipelining (documented once, for every SDK, at docs/protocol.html#untagged-desync) shared with the TypeScript SDK's
    /// Connection (request pipelining), not something this SDK introduces.
    fn mismatch(&self, kind: &ResponseKind) -> Error {
        let name = match kind {
            ResponseKind::Value(_) => "value",
            ResponseKind::NotFound => "not-found",
            ResponseKind::Stored => "stored",
            ResponseKind::Deleted => "deleted",
            ResponseKind::Cleared => "cleared",
            ResponseKind::Incr(_, _) => "incr",
            ResponseKind::TouchedValue(_) => "touched-value",
            ResponseKind::Multi(_) => "multi",
            ResponseKind::MultiTouch(_) => "multi-touch",
        };
        self.close();
        // The reply being parsed means the frame was written, so this is a
        // loss after the send: an expiring touch must not be replayed on it.
        Error::ConnectionLostAfterSend(format!(
            "nanocached: response \"{name}\" does not match the request (connection desynced)"
        ))
    }
}

/// Builds a `G`/`g` frame (Namespaces, issue #105): the default (empty)
/// namespace always produces the legacy `G <key-len>[ <tag>]\n<key>`
/// bytes untouched — the SDK rule that keeps an unchanged client talking
/// to a pre-namespace server working — and only a non-empty namespace
/// switches to `g <ns-len> <key-len>[ <tag>]\n<namespace><key>`. The
/// namespace is never interpreted (no delimiter, no escaping): it is
/// simply sliced by its declared length like every other body field, so
/// it may contain any bytes.
fn encode_get(namespace: &[u8], key: &[u8], tag: Option<u32>) -> Vec<u8> {
    let mut frame = if namespace.is_empty() {
        match tag {
            Some(tag) => format!("G {} {tag}\n", key.len()),
            None => format!("G {}\n", key.len()),
        }
    } else {
        match tag {
            Some(tag) => format!("g {} {} {tag}\n", namespace.len(), key.len()),
            None => format!("g {} {}\n", namespace.len(), key.len()),
        }
    }
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame
}

/// Builds an `S`/`s` frame — see `encode_get` for the legacy/namespaced
/// split. The tag, when present, is always the header's last field,
/// after the TTL when there is one, on both the uppercase and lowercase
/// forms alike.
fn encode_set(
    namespace: &[u8],
    key: &[u8],
    value: &[u8],
    ttl_seconds: u64,
    tag: Option<u32>,
) -> Vec<u8> {
    let header = if namespace.is_empty() {
        match (ttl_seconds, tag) {
            (0, None) => format!("S {} {}\n", key.len(), value.len()),
            (0, Some(tag)) => format!("S {} {} {tag}\n", key.len(), value.len()),
            (ttl, None) => format!("S {} {} {ttl}\n", key.len(), value.len()),
            (ttl, Some(tag)) => format!("S {} {} {ttl} {tag}\n", key.len(), value.len()),
        }
    } else {
        match (ttl_seconds, tag) {
            (0, None) => format!("s {} {} {}\n", namespace.len(), key.len(), value.len()),
            (0, Some(tag)) => {
                format!(
                    "s {} {} {} {tag}\n",
                    namespace.len(),
                    key.len(),
                    value.len()
                )
            }
            (ttl, None) => {
                format!(
                    "s {} {} {} {ttl}\n",
                    namespace.len(),
                    key.len(),
                    value.len()
                )
            }
            (ttl, Some(tag)) => format!(
                "s {} {} {} {ttl} {tag}\n",
                namespace.len(),
                key.len(),
                value.len()
            ),
        }
    };
    let mut frame = header.into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.extend_from_slice(value);
    frame
}

/// Builds a `D`/`d` frame — see `encode_get` for the legacy/namespaced
/// split.
fn encode_delete(namespace: &[u8], key: &[u8], tag: Option<u32>) -> Vec<u8> {
    let mut frame = if namespace.is_empty() {
        match tag {
            Some(tag) => format!("D {} {tag}\n", key.len()),
            None => format!("D {}\n", key.len()),
        }
    } else {
        match tag {
            Some(tag) => format!("d {} {} {tag}\n", namespace.len(), key.len()),
            None => format!("d {} {}\n", namespace.len(), key.len()),
        }
    }
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame
}

/// Builds a `c` frame (issue #106): `c <namespace-length>[ <tag>]\n<namespace>`.
/// Unlike `encode_get`/`encode_set`/`encode_delete`, there is no legacy
/// uppercase form to preserve here — `clear` is new as of #106, so even
/// the default (empty) namespace goes out as `c 0[ <tag>]\n` rather than
/// switching frames.
fn encode_clear(namespace: &[u8], tag: Option<u32>) -> Vec<u8> {
    let mut frame = match tag {
        Some(tag) => format!("c {} {tag}\n", namespace.len()),
        None => format!("c {}\n", namespace.len()),
    }
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame
}

/// Builds an `F` frame (issue #106): `F[ <tag>]\n` — no body at all, since
/// flushing every namespace names nothing.
fn encode_clear_all(tag: Option<u32>) -> Vec<u8> {
    match tag {
        Some(tag) => format!("F {tag}\n"),
        None => "F\n".to_string(),
    }
    .into_bytes()
}

/// Builds an `i` frame (issue #129): `i <namespace-length> <key-length>
/// <delta>[ <tag>]\n<namespace><key>`. Unlike `encode_get`/`encode_set`/
/// `encode_delete`, there is no legacy uppercase form to preserve — `incr`
/// is new as of #129, so even the default (empty) namespace goes out
/// namespaced rather than switching command letters (mirrors
/// `encode_clear`'s own no-legacy-form rule, issue #106). `delta` is
/// always emitted in its canonical signed-decimal form — `i64::to_string()`
/// (which `{delta}` uses via `Display`) already produces exactly that: an
/// optional leading `-`, no leading zeros, no `+`.
fn encode_incr(namespace: &[u8], key: &[u8], delta: i64, tag: Option<u32>) -> Vec<u8> {
    let mut frame = match tag {
        Some(tag) => format!("i {} {} {delta} {tag}\n", namespace.len(), key.len()),
        None => format!("i {} {} {delta}\n", namespace.len(), key.len()),
    }
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame
}

/// Builds a `t` frame (issue #825): `t <namespace-length> <key-length>
/// [<ttl-seconds>][ G][ <tag>]\n<namespace><key>` — always namespaced, no
/// legacy uppercase form, exactly like `encode_incr`. `None` omits the TTL
/// field (removes the TTL); `Some(0)` is sent, and expires the entry at
/// once — the opposite of `encode_set`, where 0 means no expiry.
fn encode_touch(
    namespace: &[u8],
    key: &[u8],
    ttl_seconds: Option<u64>,
    with_value: bool,
    tag: Option<u32>,
) -> Vec<u8> {
    let mut header = format!("t {} {}", namespace.len(), key.len());
    if let Some(ttl_seconds) = ttl_seconds {
        let _ = write!(header, " {ttl_seconds}");
    }
    if with_value {
        header.push_str(" G");
    }
    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');
    let mut frame = header.into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame
}

/// Builds a `k` frame (compare-and-set, issue #141): `k <namespace-length>
/// <key-length> <value-length> <cond> [<ttl-seconds>] [<tag>]\n<namespace><key><value>`
/// — always namespaced, no legacy uppercase form, exactly like
/// `encode_incr`. `<cond>` is a mandatory bare token ahead of `encode_set`'s
/// own optional trailing `[ttl] [tag]` pair, which this reuses verbatim
/// (same tagged-mode-aware trailing-field-count idiom).
fn encode_cas_set(
    namespace: &[u8],
    key: &[u8],
    value: &[u8],
    condition: CasCondition,
    ttl_seconds: u64,
    tag: Option<u32>,
) -> Vec<u8> {
    let cond = cas_condition_token(condition);
    let mut frame = match (ttl_seconds, tag) {
        (0, None) => format!(
            "k {} {} {} {cond}\n",
            namespace.len(),
            key.len(),
            value.len()
        ),
        (0, Some(tag)) => format!(
            "k {} {} {} {cond} {tag}\n",
            namespace.len(),
            key.len(),
            value.len()
        ),
        (ttl, None) => format!(
            "k {} {} {} {cond} {ttl}\n",
            namespace.len(),
            key.len(),
            value.len()
        ),
        (ttl, Some(tag)) => format!(
            "k {} {} {} {cond} {ttl} {tag}\n",
            namespace.len(),
            key.len(),
            value.len()
        ),
    }
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.extend_from_slice(value);
    frame
}

/// Builds an `x` frame (compare-and-set, issue #141): `x <namespace-length>
/// <key-length> <cond> [<tag>]\n<namespace><key>` — `<cond>` is always a
/// digest here (never `A`/`P`, which are already the plain, unconditional
/// `D`/`d` — see `Connection::cas_delete`'s doc comment).
fn encode_cas_delete(namespace: &[u8], key: &[u8], digest: [u8; 16], tag: Option<u32>) -> Vec<u8> {
    let cond = cas_condition_token(CasCondition::Digest(digest));
    let mut frame = match tag {
        Some(tag) => format!("x {} {} {cond} {tag}\n", namespace.len(), key.len()),
        None => format!("x {} {} {cond}\n", namespace.len(), key.len()),
    }
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame
}

/// Builds an `m` frame (issue #151, batched get/set,
/// docs/protocol.html#multi): `m <namespace-length> <n> <key-length-1>
/// ... <key-length-n>[ <tag>]\n<namespace><key-1>...<key-n>` — always
/// namespaced, no legacy uppercase form, exactly like `encode_incr`/
/// `encode_cas_set`.
fn encode_multi_get(namespace: &[u8], keys: &[Vec<u8>], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("m {} {}", namespace.len(), keys.len());
    // Issue #233: `write!` straight into `header` instead of a per-key
    // `format!` + `push_str` (an extra `String` allocated and thrown away
    // per key).
    for key in keys {
        let _ = write!(header, " {}", key.len());
    }
    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');
    let mut frame = header.into_bytes();
    frame.extend_from_slice(namespace);
    for key in keys {
        frame.extend_from_slice(key);
    }
    frame
}

/// Builds a `y` frame (issue #871, the batched touch): `y <namespace-length>
/// <n> <key-length-1> ... <key-length-n>[ <ttl-seconds>][ G][ <tag>]\n<namespace>
/// <key-1>...<key-n>` — always namespaced, like `encode_multi_get`. `None`
/// omits the TTL field (removes the TTL); `Some(0)` is sent, and expires
/// the entries at once — the opposite of `encode_multi_set`, where 0 means
/// no expiry.
fn encode_multi_touch<B: AsRef<[u8]>>(
    namespace: &[u8],
    keys: &[B],
    ttl_seconds: Option<u64>,
    with_value: bool,
    tag: Option<u32>,
) -> Vec<u8> {
    let mut header = format!("y {} {}", namespace.len(), keys.len());
    for key in keys {
        let _ = write!(header, " {}", key.as_ref().len());
    }
    if let Some(ttl_seconds) = ttl_seconds {
        let _ = write!(header, " {ttl_seconds}");
    }
    if with_value {
        header.push_str(" G");
    }
    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');
    let mut frame = header.into_bytes();
    frame.extend_from_slice(namespace);
    for key in keys {
        frame.extend_from_slice(key.as_ref());
    }
    frame
}

/// Builds an `o` frame (issue #151): `o <namespace-length> <n>
/// <key-length-1> <value-length-1> ... <key-length-n> <value-length-n>
/// [<ttl-seconds>][ <tag>]\n<namespace><key-1><value-1>...<key-n><value-n>`.
/// The optional TTL sits ahead of the tag, same convention `encode_set`'s
/// own `[ttl] [tag]` uses.
fn encode_multi_set<B: AsRef<[u8]>>(
    namespace: &[u8],
    keys: &[B],
    values: &[B],
    ttl_seconds: u64,
    tag: Option<u32>,
) -> Vec<u8> {
    let mut header = format!("o {} {}", namespace.len(), keys.len());
    // Issue #233: `write!` straight into `header` instead of a per-key
    // `format!` + `push_str`.
    for (key, value) in keys.iter().zip(values) {
        let _ = write!(header, " {} {}", key.as_ref().len(), value.as_ref().len());
    }
    if ttl_seconds != 0 {
        let _ = write!(header, " {ttl_seconds}");
    }
    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');
    let mut frame = header.into_bytes();
    frame.extend_from_slice(namespace);
    for (key, value) in keys.iter().zip(values) {
        frame.extend_from_slice(key.as_ref());
        frame.extend_from_slice(value.as_ref());
    }
    frame
}

async fn response_overdue(
    shared: &Shared,
    request_timeout: Duration,
    mut deadline: std::pin::Pin<&mut tokio::time::Sleep>,
) {
    loop {
        deadline.as_mut().await;
        let left = shared.response_window_left(request_timeout);
        if left.is_zero() {
            return;
        }
        deadline.as_mut().reset(tokio::time::Instant::now() + left);
    }
}

/// This connection's only reader, for its whole lifetime — nothing else
/// may read from `read_half`. Consumes responses off the wire and
/// dispatches each to the oldest pending request (FIFO —
/// Request pipelining), until told to stop (poisoned by any of the
/// triggers in `Shared::mark_closed`) or a read itself fails.
async fn read_loop(
    mut read_half: BufReader<ReadHalf<Stream>>,
    shared: Arc<Shared>,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
    request_timeout: Duration,
) {
    let deadline = tokio::time::sleep(request_timeout);
    tokio::pin!(deadline);
    loop {
        let response = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                drain_pending(&shared, None).await;
                return;
            }
            result = read_one_response(
                &mut read_half,
                shared.tagged,
                // Production reads the process-wide default here; the bound
                // is a parameter only so tests can pass an explicit value
                // (see read_one_response).
                MAX_MULTI_GET_RESPONSE_BYTES.load(Ordering::SeqCst),
            ) => result,
            _ = response_overdue(&shared, request_timeout, deadline.as_mut()) => {
                shared.mark_closed_because(&shutdown_tx, true);
                drain_pending(&shared, None).await;
                return;
            }
        };

        let (marker, value, ttl_seconds, tag, entries) = match response {
            Ok(response) => {
                // Issue #488: a complete response of any kind is progress
                // for `Connection::request`'s progress-aware deadline.
                shared
                    .last_response_ms
                    .store(shared.elapsed_ms(), Ordering::SeqCst);
                response
            }
            Err(error) => {
                // error belongs to whichever request has been waiting
                // longest — the read loop only ever reads one response
                // at a time, in order, so a failure here is always about
                // the oldest pending request specifically, not the
                // connection in general (see drain_pending).
                shared.mark_closed(&shutdown_tx);
                // Issue #1873: a node's `En` refuses that oldest request
                // alone (mirrors Go's `poisonRejecting`, issue #940).
                // Everything pipelined behind it was never answered and
                // merely shares the dead connection, so it gets the plain
                // connection loss that keeps its redial and replay, not a
                // clone of the rejection, which no retry path sends again.
                // The node reads nothing after the frame it answers with
                // `En` (docs/protocol.html), so those requests were never
                // run, and are failed as not sent (issue #2161, Go's
                // `notSent`): an incr, CAS or expiring touch among them is
                // resent too, instead of failing as outcome unknown.
                if matches!(&error, Error::Protocol(message) if message == SERVER_REJECTED_MESSAGE)
                {
                    let oldest = shared.pending.lock().unwrap().pop_front();
                    if let Some(mut slot) = oldest {
                        slot.answer(Err(error.into()));
                    }
                    drain_pending(
                        &shared,
                        Some(SlotError::not_run(Error::ConnectionLost(
                            "nanocached: the server closed the connection after rejecting a request"
                                .to_string(),
                        ))),
                    )
                    .await;
                } else {
                    drain_pending(&shared, Some(poisoned(error).into())).await;
                }
                return;
            }
        };

        let (was_empty, slot, last_of_retired, outcome_unknown) = {
            // Not `write_state`: a request blocked mid-write holds that,
            // and must not stall dispatching the responses already read.
            let mut pending = shared.pending.lock().unwrap();
            let was_empty = pending.is_empty();
            let slot = if was_empty { None } else { pending.pop_front() };
            let retired = shared.retired.load(Ordering::SeqCst);
            let last_of_retired = slot.is_some() && pending.is_empty() && retired;
            let outcome_unknown = retired
                && slot.as_ref().is_some_and(|slot| slot.unrepeatable)
                && reply_may_follow_an_applied_request(marker, entries.as_deref());
            (was_empty, slot, last_of_retired, outcome_unknown)
        };

        // An unsolicited "busy" response means the server hit its
        // connection limit right after accept and is about to close the
        // connection; it isn't an answer to anything we sent (mirrors
        // the TypeScript SDK's Connection.onData).
        if marker == b'B' && was_empty {
            shared.mark_closed(&shutdown_tx);
            drain_pending(&shared, None).await;
            return;
        }
        let Some(mut slot) = slot else {
            // Unsolicited and not the known busy case — desync.
            shared.mark_closed(&shutdown_tx);
            drain_pending(&shared, None).await;
            return;
        };

        // A `B` (busy) while requests are waiting: the server hit its
        // connection limit and is closing the connection, so it answers
        // none of them. Report it as the connection loss it is, tagged
        // or not (mirrors Go), instead of a tag mismatch or a `Protocol`
        // error depending on whether the connection negotiated tags.
        if marker == b'B' {
            let message = "nanocached: server is at its connection limit (busy)".to_string();
            shared.mark_closed(&shutdown_tx);
            slot.answer(Err(Error::ConnectionLost(message.clone()).into()));
            drain_pending(&shared, Some(Error::ConnectionLost(message).into())).await;
            return;
        }

        // Echoed response tags: on a tagged connection, verify the echoed tag against
        // the request this response is about to answer — *before* it can
        // reach any caller. A mismatch means the streams are misaligned;
        // unlike the caller-side kind check (`mismatch()`), catching it
        // here stops the misdelivery instead of merely noticing it later.
        if shared.tagged && tag != slot.tag {
            let message = format!(
                "nanocached: response tag {tag:?} does not answer request tag {:?} (connection desynced)",
                slot.tag
            );
            shared.mark_closed(&shutdown_tx);
            // The popped slot is no longer in `pending`, so drain_pending
            // won't reach it — reject it here. Every request still queued
            // behind it never got any response at all, but is just as
            // misaligned, so it gets the same "desynced" error rather
            // than the generic "connection closed" drain_pending would
            // otherwise give it.
            slot.answer(Err(Error::ConnectionLost(message.clone()).into()));
            drain_pending(&shared, Some(Error::ConnectionLost(message).into())).await;
            return;
        }

        // A marker that answers no request kind at all (the only one a
        // server ever emits is `B`, and that only before identify) means
        // the streams are misaligned just as surely as a wrong tag: the
        // popped slot wasn't answered, and nothing queued behind it is
        // lined up with what comes next. Handing it to the caller as a
        // plain `Protocol` error would leave the connection open and
        // permanently off by one — poison it here instead, the same way
        // as a tag mismatch (mirrors Go's `default: mismatch`).
        if !matches!(
            marker,
            b'V' | b'N' | b'S' | b'D' | b'W' | b'C' | b'R' | b'I' | b'T' | b'M' | b'O' | b'Y'
        ) {
            let message = format!(
                "nanocached: unexpected response from server: {} (connection desynced)",
                marker as char
            );
            shared.mark_closed(&shutdown_tx);
            // Issue #2163: a connection loss after the send, as for a reply
            // that cannot be parsed (see `poisoned`).
            slot.answer(Err(Error::ConnectionLost(message.clone()).into()));
            drain_pending(&shared, Some(Error::ConnectionLost(message).into())).await;
            return;
        }

        // An Err here just means the caller abandoned this request after
        // its write completed (see `Connection::request`) — nothing to
        // do, the queue position was already correctly consumed above.
        if outcome_unknown {
            slot.answer(Err(shared.closed_error().into()));
        } else {
            slot.answer(Ok((marker, value, ttl_seconds, entries)));
        }
        if last_of_retired {
            shared.mark_closed(&shutdown_tx);
            drain_pending(&shared, None).await;
            return;
        }
    }
}

/// The error a reply the read loop could not parse fails the queued
/// requests with (issue #2163). The stream is desynced, so the connection
/// is poisoned, and the message names what was wrong with the reply, but
/// it is a connection loss: `single_attempt` marks it as after the send
/// (every queued frame was written), so the retry layer redials and resends
/// an idempotent request once and fails a non-idempotent one as outcome
/// unknown, as in the other SDKs. A `Protocol` error kept the connection's
/// whole queue from ever being retried. Any other error passes through.
fn poisoned(error: Error) -> Error {
    match error {
        Error::Protocol(message) => Error::ConnectionLost(message),
        other => other,
    }
}

/// Rejects every request still queued, and drops the write half so the
/// socket actually closes now rather than waiting for the last
/// `Connection` clone to drop. When `first_error` is given — the specific
/// error that actually triggered the read loop's exit (a malformed
/// frame, a tag mismatch, a read failure) — every still-queued request
/// gets a *clone* of that same error, matching the Go/TypeScript/Python
/// SDKs: none of them have any better answer for "why did my request
/// never get a response" than the one error that's actually known to be
/// true, so broadcasting a generic "connection closed" to everyone but
/// the oldest request only threw that information away for no reason
/// (`Error`'s `Clone` derive exists precisely to make this cheap — see
/// its doc comment in error.rs). When `first_error` is `None` — the
/// read loop was told to shut down (`close()`, or another poison trigger
/// with no parseable cause of its own) rather than having failed a read
/// itself — there is no specific cause to attribute, so every request
/// still falls back to the generic "connection closed".
///
/// The queue is rejected before `write_state` is taken: a request blocked
/// mid-write holds that lock, and waiting for it first would leave every
/// queued request unanswered until that write ended. A request that
/// enqueues in the window between the first rejection and the lock (it
/// was already past its closed check) is rejected by the second one.
async fn drain_pending(shared: &Shared, first_error: Option<SlotError>) {
    reject_pending(shared, first_error.as_ref());
    let mut state = shared.write_state.lock().await;
    state.write_half = None;
    reject_pending(shared, first_error.as_ref());
}

fn reject_pending(shared: &Shared, first_error: Option<&SlotError>) {
    let pending: Vec<PendingSlot> = shared.pending.lock().unwrap().drain(..).collect();
    for mut slot in pending {
        let error = match first_error {
            Some(error) => error.clone(),
            None => shared.closed_error().into(),
        };
        slot.answer(Err(error));
    }
}

/// True for a non-empty ASCII-digits-only field (`^[0-9]+$`) — the wire
/// grammar every plain integer field this SDK reads off the wire (a
/// length, a count, a ttl, a tag, a port, ...) must match (issue #462).
/// Rust's `FromStr` impls for the unsigned/signed integer types already
/// reject `_`, internal whitespace, and exponents on their own, but they
/// accept a leading `+` that this wire grammar does not — so every such
/// field is checked against this predicate (via [`parse_strict`]) before
/// ever reaching `.parse()`, rather than relying on that stdlib leniency
/// to happen to line up with the grammar. Leading zeros (`"007"`) ARE
/// allowed, matching the server's own `parse_length` grammar
/// (`src/command.rs`, repo root), which loops byte-by-byte over ASCII
/// digits with no such restriction.
fn is_strict_digits(field: &str) -> bool {
    !field.is_empty() && field.bytes().all(|byte| byte.is_ascii_digit())
}

/// [`is_strict_digits`]'s one exception: the INCR/DECR counter body (the
/// decimal value the `I` response echoes back) additionally allows
/// exactly one leading `-` (never `+`), mirroring the request's own
/// `delta` field grammar. Reference precedent: Python's
/// `_INCR_VALUE_RE = re.compile(rb"-?[0-9]{1,19}")`
/// (`sdk/python/src/nanocached/_connection.py`) and .NET's
/// `TryParseWireCounter`, which explicitly rejects a leading `+` before
/// parsing (`sdk/dotnet/src/Nanocached/Connection.cs`).
fn is_strict_counter(field: &str) -> bool {
    is_strict_digits(field.strip_prefix('-').unwrap_or(field))
}

/// Parses `field` as `T`, first rejecting anything that doesn't match
/// [`is_strict_digits`] — the single point of truth every non-counter
/// integer field on the wire is routed through, so `.parse()`'s own
/// leniency (a leading `+`) never becomes this SDK's leniency.
pub(crate) fn parse_strict<T: std::str::FromStr>(field: &str) -> Option<T> {
    if is_strict_digits(field) {
        field.parse().ok()
    } else {
        None
    }
}

/// A marker byte, its value bytes (`V`/`I` only), its TTL in seconds
/// (`I` only, issue #129, when the entry has one), and — on a tagged
/// connection (echoed response tags) — the tag it echoed, straight off the wire
/// before the read loop has verified that tag against anything. Only
/// `read_one_response`/`read_loop` ever see this fourth field; once
/// verified it's stripped down to a plain [`RawResponse`] before being
/// handed to a waiting caller.
type WireResponse = (
    u8,
    Option<Vec<u8>>,
    Option<u64>,
    Option<u32>,
    Option<Vec<MultiEntry>>,
);

async fn read_one_response(
    read_half: &mut BufReader<ReadHalf<Stream>>,
    tagged: bool,
    // The multi-get cumulative-reply cap, passed in rather than read from
    // the `MAX_MULTI_GET_RESPONSE_BYTES` static here, so a unit test can
    // exercise the bound with an explicit value instead of mutating the
    // process-wide static — which, read on each connection's background
    // read task while `cargo test` runs the suite concurrently, would let
    // one test's lowered bound reject another's ordinary reply (a rare
    // flake, reproduced in CI on 2026-09-01).
    max_multi_get_response_bytes: usize,
) -> Result<WireResponse> {
    let marker = read_half.read_u8().await?;
    match marker {
        b'V' => {
            let header = read_line(read_half).await?;
            // Untagged: `V <len>`. Tagged: `V <len> <tag>` (echoed response tags) —
            // the tag rides as a second field on the same header line.
            // issue #825: get-and-touch's reply also carries the TTL now in
            // effect — `V <len> <ttl>`, tagged `V <len> <ttl> <tag>` —
            // disambiguated by the field count, like `I` below.
            let invalid_header =
                || Error::Protocol("nanocached: invalid value header in response".to_string());
            let fields = split_header_fields(&header).ok_or_else(invalid_header)?;
            let (length_field, ttl_field, tag) = match (tagged, fields.as_slice()) {
                (false, [length]) => (*length, None, None),
                (false, [length, ttl]) => (*length, Some(*ttl), None),
                (true, [length, tag]) => (*length, None, Some(parse_tag(tag)?)),
                (true, [length, ttl, tag]) => (*length, Some(*ttl), Some(parse_tag(tag)?)),
                _ => return Err(invalid_header()),
            };
            let ttl_seconds = match ttl_field {
                Some(field) => Some(parse_strict::<u64>(field).ok_or_else(|| {
                    Error::Protocol("nanocached: invalid ttl in value response".to_string())
                })?),
                None => None,
            };
            // The server never stores values above its 1 MiB request
            // limit, so a claimed length beyond MAX_VALUE_LENGTH is a
            // corrupt or malicious frame (issue #12); reject before
            // allocating.
            let length: usize = parse_strict(length_field)
                .filter(|length| *length <= MAX_VALUE_LENGTH)
                .ok_or_else(|| {
                    Error::Protocol("nanocached: invalid value length in response".to_string())
                })?;
            let mut value = vec![0u8; length];
            read_half.read_exact(&mut value).await?;
            Ok((marker, Some(value), ttl_seconds, tag, None))
        }
        b'I' => {
            // INCR success (issue #129): `<value-length> [<ttl-seconds>]
            // [<tag>]`. Disambiguating whether a trailing field is the ttl
            // or the tag is the *decoding* side of the exact same
            // "count trailing fields, tagged-mode-aware" idiom
            // `encode_set` already uses to *build* `S`'s own optional
            // `[ttl] [tag]` header fields: untagged, 0 trailing fields
            // after the length means no ttl, 1 means ttl; tagged, 1
            // trailing field means "just the tag", 2 means "ttl then tag"
            // — decided purely by whether this connection is tagged, never
            // guessed frame by frame.
            let header = read_line(read_half).await?;
            let mut fields = split_header_fields(&header)
                .ok_or_else(|| {
                    Error::Protocol("nanocached: invalid incr response header".to_string())
                })?
                .into_iter();
            let length_field = fields.next().ok_or_else(|| {
                Error::Protocol("nanocached: invalid incr response header".to_string())
            })?;
            let rest: Vec<&str> = fields.collect();
            let (ttl_field, tag) = if tagged {
                match rest.as_slice() {
                    [tag] => (None, Some(parse_tag(tag)?)),
                    [ttl, tag] => (Some(*ttl), Some(parse_tag(tag)?)),
                    _ => {
                        return Err(Error::Protocol(
                            "nanocached: invalid incr response header".to_string(),
                        ));
                    }
                }
            } else {
                match rest.as_slice() {
                    [] => (None, None),
                    [ttl] => (Some(*ttl), None),
                    _ => {
                        return Err(Error::Protocol(
                            "nanocached: invalid incr response header".to_string(),
                        ));
                    }
                }
            };
            let length: usize = parse_strict(length_field)
                .filter(|length| *length <= MAX_VALUE_LENGTH)
                .ok_or_else(|| {
                    Error::Protocol("nanocached: invalid value length in response".to_string())
                })?;
            let ttl_seconds = match ttl_field {
                Some(field) => Some(parse_strict::<u64>(field).ok_or_else(|| {
                    Error::Protocol("nanocached: invalid ttl in incr response".to_string())
                })?),
                None => None,
            };
            let mut value = vec![0u8; length];
            read_half.read_exact(&mut value).await?;
            Ok((marker, Some(value), ttl_seconds, tag, None))
        }
        b'B' => {
            // `B` (busy) is always untagged — unsolicited, sent before
            // auth (and so before tagging) even completes (echoed response tags).
            expect_lf(read_half).await?;
            Ok((marker, None, None, None, None))
        }
        b'S' | b'D' | b'N' | b'W' | b'C' | b'R' | b'T' => {
            if tagged {
                // `S <tag>\n` / `D <tag>\n` / `N <tag>\n` / `W <tag>\n` /
                // `C <tag>\n` (issue #106) / `R <tag>\n` (retryable-error
                // status, issue #125) / `T <tag>\n` (not-numeric, issue
                // #129) — every no-value marker's tag rides as its header
                // line's sole field.
                let line = read_line(read_half).await?;
                let tag = match split_header_fields(&line).as_deref() {
                    Some([tag]) => parse_tag(tag)?,
                    _ => {
                        return Err(Error::Protocol(
                            "nanocached: invalid tagged status header in response".to_string(),
                        ));
                    }
                };
                Ok((marker, None, None, Some(tag), None))
            } else {
                expect_lf(read_half).await?;
                Ok((marker, None, None, None, None))
            }
        }
        // issue #151 — batched get/set (docs/protocol.html#multi): `M`
        // answers `m` (multi-get), `O` answers `o` (multi-set). `M <n>
        // <result-1> ... <result-n>[ <tag>]\n<hit values, concatenated in
        // request order>` — each result token is "-" (miss), "W" (wrong
        // node), or a decimal byte length (a hit — that many trailing
        // body bytes belong to this key, read here, inline, in token
        // order, since only hit tokens consume body bytes). `O`'s
        // reply has the same header shape but no body (a set has
        // nothing to echo back) and only "S"/"W" tokens. issue #871: `Y`
        // answers `y` (the batched touch, without `G`) in the same shape as
        // `O`, with "N" (no live entry) as a third token; with `G` the
        // reply is an ordinary `M`.
        b'M' | b'O' | b'Y' => {
            let what = match marker {
                b'M' => "get",
                b'O' => "set",
                _ => "touch",
            };
            let header = read_line(read_half).await?;
            let mut fields = split_header_fields(&header)
                .ok_or_else(|| {
                    Error::Protocol(format!(
                        "nanocached: invalid multi-{what} header in response"
                    ))
                })?
                .into_iter();
            let count: usize = fields.next().and_then(parse_strict).ok_or_else(|| {
                Error::Protocol(format!(
                    "nanocached: invalid multi-{what} header in response"
                ))
            })?;
            let rest: Vec<&str> = fields.collect();
            // `count` is untrusted (a buggy or hostile node picks it): every
            // other length field in this crate is bounded, so bound this one
            // too. Compare against `rest.len()` rather than computing
            // `count + 1`, which overflows to 0 for `count == usize::MAX` and
            // in release builds would slip past the check straight into an
            // out-of-bounds `rest[..count]` panic. `checked_sub` on the
            // known-good `rest.len()` cannot overflow.
            let (result_tokens, tag): (&[&str], Option<u32>) = if tagged {
                if rest.len().checked_sub(1) != Some(count) {
                    return Err(Error::Protocol(format!(
                        "nanocached: invalid multi-{what} header in response"
                    )));
                }
                (&rest[..count], Some(parse_tag(rest[count])?))
            } else {
                if rest.len() != count {
                    return Err(Error::Protocol(format!(
                        "nanocached: invalid multi-{what} header in response"
                    )));
                }
                (&rest[..], None)
            };

            let mut entries = Vec::with_capacity(count);
            if marker == b'M' {
                // issue #207: each entry's own `length` is already capped
                // above by MAX_VALUE_LENGTH, but the reply as a whole
                // isn't — track the running total of every hit body this
                // reply has claimed so far, and reject before allocating
                // or reading a body that would push it past
                // MAX_MULTI_GET_RESPONSE_BYTES (see that static's own doc
                // comment).
                let mut total_bytes: usize = 0;
                let max_response_bytes = max_multi_get_response_bytes;
                for token in result_tokens {
                    match *token {
                        "-" => entries.push(MultiEntry::Miss),
                        "W" => entries.push(MultiEntry::WrongNode),
                        length_field => {
                            let length: usize = parse_strict(length_field)
                                .filter(|length| *length <= MAX_VALUE_LENGTH)
                                .ok_or_else(|| {
                                    Error::Protocol(
                                        "nanocached: invalid multi-get result length in response"
                                            .to_string(),
                                    )
                                })?;
                            total_bytes = total_bytes.saturating_add(length);
                            if total_bytes > max_response_bytes {
                                return Err(Error::Protocol(format!(
                                    "nanocached: multi-get response exceeds {max_response_bytes} bytes"
                                )));
                            }
                            let mut value = vec![0u8; length];
                            read_half.read_exact(&mut value).await?;
                            entries.push(MultiEntry::Hit(value));
                        }
                    }
                }
            } else {
                // `O` (multi-set) and `Y` (batched touch, issue #871) acks
                // carry no bodies — just "S"/"W" (and, for `Y`, "N")
                // tokens on this one already-length-bounded header line
                // (MAX_HEADER_LINE_LENGTH), so `count` itself is already
                // bounded and there's nothing analogous to `M`'s
                // cumulative-bytes check to add here (issue #207).
                for token in result_tokens {
                    match *token {
                        "S" => entries.push(MultiEntry::Stored),
                        "N" if marker == b'Y' => entries.push(MultiEntry::Miss),
                        "W" => entries.push(MultiEntry::WrongNode),
                        _ => {
                            return Err(Error::Protocol(format!(
                                "nanocached: invalid multi-{what} result token in response"
                            )));
                        }
                    }
                }
            }
            Ok((marker, None, None, tag, Some(entries)))
        }
        // issue #825: `En` — a node that does not know the command just
        // sent. It closes the connection right after; only the touch
        // methods tell this apart from other garbage (see `server_too_old`),
        // and only the oldest pending request receives it (issue #1873,
        // see the read loop).
        // Any other `E` is not a node's `En`: the proxy answers a bare `E`
        // (untagged even on a tagged connection; an `E` with a tag is read
        // the same way) when it could not tell whether a request was
        // applied (issue #939). That is a connection lost after the frame
        // was written (mirrors Go): idempotent requests replay it as any
        // lost reply, an incr/CAS or expiring touch does not, and every
        // request behind it gets the same loss. The rest of the line is
        // read either way, so the two are told apart by the byte that
        // follows the `E`.
        b'E' => {
            let line = read_line(read_half).await?;
            if line.starts_with('n') {
                Err(Error::Protocol(SERVER_REJECTED_MESSAGE.to_string()))
            } else {
                Err(Error::ConnectionLost(format!(
                    "nanocached: the server answered E: the outcome of the request is unknown ({line:?})"
                )))
            }
        }
        other => Err(Error::Protocol(format!(
            "nanocached: unexpected response from server: {}",
            other as char
        ))),
    }
}

/// Splits a response header line (the bytes after the marker, without the
/// `\n` that [`read_line`] strips) into its fields, or `None` when the line
/// deviates from the wire grammar: it must start with exactly one space and
/// its fields are separated by single spaces, with no empty field and no
/// trailing whitespace. A `\r` or a tab is never a separator, so it stays
/// inside a field and fails that field's own grammar. Mirrors Go's
/// `splitHeaderFields`; a deviation is a protocol error, which poisons the
/// connection (#1999).
fn split_header_fields(line: &str) -> Option<Vec<&str>> {
    let rest = line.strip_prefix(' ')?;
    let fields: Vec<&str> = rest.split(' ').collect();
    if fields.iter().any(|field| field.is_empty()) {
        return None;
    }
    Some(fields)
}

/// The `Protocol` message for a node's `En` — the same text the generic
/// unknown-marker arm has always produced for that byte, so a node's `En`
/// to any command other than touch keeps surfacing exactly what it did
/// before. The read loop gives it to the oldest pending request only
/// (issue #1873) and the touch methods map it to `ServerTooOld`.
const SERVER_REJECTED_MESSAGE: &str = "nanocached: unexpected response from server: E";

fn reply_may_follow_an_applied_request(marker: u8, entries: Option<&[MultiEntry]>) -> bool {
    if marker == b'W' || marker == b'R' {
        return false;
    }
    match entries {
        Some(entries) if !entries.is_empty() => entries
            .iter()
            .any(|entry| !matches!(entry, MultiEntry::WrongNode)),
        _ => true,
    }
}

pub(crate) fn may_have_been_applied(error: &Error) -> bool {
    match error {
        Error::ConnectionLostAfterSend(_) | Error::ConnectionLostTimedOut(_) => true,
        Error::Protocol(message) => message != SERVER_REJECTED_MESSAGE,
        _ => false,
    }
}

/// Parses a response's echoed tag (echoed response tags): a `u32` in decimal,
/// matching the wire width the client itself claims tags from.
fn parse_tag(field: &str) -> Result<u32> {
    parse_strict(field)
        .ok_or_else(|| Error::Protocol("nanocached: invalid response tag".to_string()))
}

/// Converts `request`'s raw `(marker, value)` into the higher-level kind
/// `get`/`set`/`delete` switch on, or `Error::WrongNode` for `W`.
impl TryFrom<RawResponse> for ResponseKind {
    type Error = Error;

    fn try_from((marker, value, ttl_seconds, entries): RawResponse) -> Result<Self> {
        match marker {
            // issue #825: a TTL field on `V` marks get-and-touch's reply.
            b'V' if ttl_seconds.is_some() => {
                Ok(ResponseKind::TouchedValue(value.unwrap_or_default()))
            }
            b'V' => Ok(ResponseKind::Value(value.unwrap_or_default())),
            b'N' => Ok(ResponseKind::NotFound),
            b'S' => Ok(ResponseKind::Stored),
            b'D' => Ok(ResponseKind::Deleted),
            b'C' => Ok(ResponseKind::Cleared),
            // issue #151: M/O always carry `entries` (see `RawResponse`'s
            // own doc comment) — `unwrap_or_default` only ever matters
            // for tests that construct a bare `RawResponse` by hand.
            b'M' | b'O' => Ok(ResponseKind::Multi(entries.unwrap_or_default())),
            // issue #871: `Y` answers the batched touch's plain form.
            b'Y' => Ok(ResponseKind::MultiTouch(entries.unwrap_or_default())),
            b'I' => {
                let text = value.unwrap_or_default();
                // The counter body is the one field allowed a leading `-`
                // (issue #462, `is_strict_counter`'s own doc comment) — every
                // other integer field on the wire goes through
                // `parse_strict`/`is_strict_digits` instead.
                let counter = std::str::from_utf8(&text)
                    .ok()
                    .filter(|text| is_strict_counter(text))
                    .and_then(|text| text.parse::<i64>().ok())
                    .ok_or_else(|| {
                        Error::Protocol("nanocached: invalid incr value in response".to_string())
                    })?;
                Ok(ResponseKind::Incr(counter, ttl_seconds))
            }
            // Not-numeric (issue #129): the key exists but its stored
            // value isn't INCR's counter grammar, or the delta would
            // overflow `i64` — never a `ResponseKind`, just like `W`
            // is never one, since every caller must handle it as an
            // error rather than a value to switch on.
            b'T' => Err(Error::NotNumeric),
            b'W' => Err(Error::WrongNode),
            other => Err(Error::Protocol(format!(
                "nanocached: unexpected response from server: {}",
                other as char
            ))),
        }
    }
}

pub(crate) async fn read_line<R: tokio::io::AsyncRead + Unpin>(stream: &mut R) -> Result<String> {
    let mut line = Vec::new();
    loop {
        let byte = stream.read_u8().await?;
        if byte == b'\n' {
            return String::from_utf8(line)
                .map_err(|_| Error::Protocol("nanocached: non-UTF-8 response header".to_string()));
        }
        line.push(byte);
        if line.len() > MAX_HEADER_LINE_LENGTH {
            return Err(Error::Protocol(format!(
                "nanocached: response header line exceeds {MAX_HEADER_LINE_LENGTH} bytes without a terminator"
            )));
        }
    }
}

/// Reads the `\n` that ends an untagged no-body marker (`S`, `D`, `B`, ...).
/// Anything else means the stream is desynchronised (`Sx` is not `S`), so it
/// is a protocol error, which poisons the connection (#1848).
async fn expect_lf<R: tokio::io::AsyncRead + Unpin>(stream: &mut R) -> Result<()> {
    if stream.read_u8().await? == b'\n' {
        Ok(())
    } else {
        Err(Error::Protocol(
            "nanocached: expected a newline after the response marker".to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── strict wire-integer grammar (issue #462) ────────────────────

    #[test]
    fn is_strict_digits_accepts_only_ascii_digits_only_and_non_empty() {
        for (field, expected) in [
            ("5", true),
            ("0", true),
            ("007", true),
            ("+5", false),
            (" 5", false),
            ("5 ", false),
            ("1_000", false),
            ("1e2", false),
            ("-5", false),
            ("", false),
        ] {
            assert_eq!(
                is_strict_digits(field),
                expected,
                "is_strict_digits({field:?}) should be {expected}"
            );
        }
    }

    #[test]
    fn is_strict_counter_additionally_allows_exactly_one_leading_minus() {
        for (field, expected) in [
            ("5", true),
            ("0", true),
            ("007", true),
            ("-5", true),
            ("-007", true),
            ("+5", false),
            (" 5", false),
            ("5 ", false),
            ("1_000", false),
            ("1e2", false),
            ("--5", false),
            ("-", false),
            ("", false),
        ] {
            assert_eq!(
                is_strict_counter(field),
                expected,
                "is_strict_counter({field:?}) should be {expected}"
            );
        }
    }

    #[test]
    fn parse_strict_rejects_non_digit_grammar_and_accepts_leading_zeros() {
        assert_eq!(parse_strict::<u64>("5"), Some(5));
        assert_eq!(parse_strict::<u64>("007"), Some(7));
        assert_eq!(parse_strict::<u64>("0"), Some(0));
        assert_eq!(parse_strict::<u64>("+5"), None);
        assert_eq!(parse_strict::<u64>(" 5"), None);
        assert_eq!(parse_strict::<u64>("5 "), None);
        assert_eq!(parse_strict::<u64>("1_000"), None);
        assert_eq!(parse_strict::<u64>("1e2"), None);
        assert_eq!(parse_strict::<u64>("-5"), None);
        assert_eq!(parse_strict::<u64>(""), None);
    }

    #[test]
    fn parse_strict_still_enforces_the_target_type_range() {
        // The digits-only grammar check is layered on top of, not instead
        // of, `FromStr`'s own overflow rejection — a field that is all
        // digits but too big for the target type must still fail.
        assert_eq!(parse_strict::<u16>("65535"), Some(65535));
        assert_eq!(parse_strict::<u16>("65536"), None);
        assert_eq!(parse_strict::<u8>("255"), Some(255));
        assert_eq!(parse_strict::<u8>("256"), None);
    }

    /// Feeds `wire` to `read_one_response` over a real socket pair (the
    /// function is generic only over `tagged`, not the stream, so a
    /// concrete `Stream::Plain` is the only way to drive it) and returns
    /// its result.
    async fn read_one_from_bytes(
        wire: &[u8],
        tagged: bool,
        max_multi_get_response_bytes: usize,
    ) -> Result<WireResponse> {
        use tokio::net::{TcpListener, TcpStream};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let wire = wire.to_vec();
        let writer = tokio::spawn(async move {
            let mut client = TcpStream::connect(addr).await.unwrap();
            client.write_all(&wire).await.unwrap();
            // Hold the connection open so a well-formed frame isn't
            // truncated by an early close mid-read.
            client.shutdown().await.unwrap();
        });
        let (server, _) = listener.accept().await.unwrap();
        let (read_half, _write_half) = split(Stream::Plain(server));
        let mut read_half = BufReader::new(read_half);
        let result = read_one_response(&mut read_half, tagged, max_multi_get_response_bytes).await;
        writer.await.unwrap();
        result
    }

    /// A bound large enough not to interfere, for tests unconcerned with it.
    const UNBOUNDED_MULTI_GET: usize = usize::MAX;

    #[tokio::test]
    async fn an_untagged_no_body_marker_must_end_with_a_newline() {
        // Issue #1848: `Sx` used to be accepted as `S` because the byte after
        // the marker was read and dropped without being compared with '\n'.
        for marker in *b"BSDNWCRT" {
            let result = read_one_from_bytes(&[marker, b'x'], false, UNBOUNDED_MULTI_GET).await;
            assert!(
                matches!(result, Err(Error::Protocol(_))),
                "'{}x' must be a protocol error, got {result:?}",
                marker as char
            );
            let ok = read_one_from_bytes(&[marker, b'\n'], false, UNBOUNDED_MULTI_GET).await;
            assert!(ok.is_ok(), "'{}\\n' must parse, got {ok:?}", marker as char);
        }
    }

    #[tokio::test]
    async fn a_header_with_stray_whitespace_or_empty_fields_is_a_protocol_error() {
        // Issue #1999: header lines used to be trimmed and (for `I`, `M`,
        // `O` and `Y`) empty fields dropped, so these desynced forms were
        // accepted. Fields are separated by exactly one space, with no
        // leading or trailing whitespace and LF only.
        for (wire, tagged) in [
            (&b"V 5 \nhello"[..], false),
            (b"V5\nhello", false),
            (b"V\t5\r\nhello", false),
            (b"V 5\r\nhello", false),
            (b"V  5\nhello", false),
            (b"V\nhello", false),
            (b"V \nhello", false),
            (b"S 3 \n", true),
            (b"S  3\n", true),
            (b"S3\n", true),
            (b"S 3\r\n", true),
            (b"I 1 \n5", false),
            (b"I  1\n5", false),
            (b"I 1 60  3\n5", true),
            (b"M 2  5 -\nhello", false),
            (b"M 2 5 - \nhello", false),
            (b"O 1  S\n", false),
            (b"Y 1 N \n", false),
        ] {
            let result = read_one_from_bytes(wire, tagged, UNBOUNDED_MULTI_GET).await;
            assert!(
                matches!(result, Err(Error::Protocol(_))),
                "{:?} (tagged={tagged}) must be a protocol error, got {result:?}",
                String::from_utf8_lossy(wire)
            );
        }
        // The well-formed counterparts still parse.
        for (wire, tagged) in [
            (&b"V 5\nhello"[..], false),
            (b"V 5 60\nhello", false),
            (b"V 5 7\nhello", true),
            (b"S 3\n", true),
            (b"I 1\n5", false),
            (b"I 1 60 3\n5", true),
            (b"M 2 5 -\nhello", false),
            (b"O 1 S\n", false),
            (b"Y 1 N 4\n", true),
        ] {
            let result = read_one_from_bytes(wire, tagged, UNBOUNDED_MULTI_GET).await;
            assert!(
                result.is_ok(),
                "{:?} (tagged={tagged}) must parse, got {result:?}",
                String::from_utf8_lossy(wire)
            );
        }
    }

    #[tokio::test]
    async fn a_value_length_with_a_leading_plus_is_a_protocol_error_not_silently_accepted() {
        // Issue #462: `str::parse::<usize>()` alone would accept a leading
        // `+` here, unlike the server's own `^[0-9]+$` length grammar
        // (`parse_length` in `src/command.rs`). A reply that violates the
        // grammar must be rejected as a protocol error, which — one layer
        // up, in `read_loop` — poisons the connection rather than being
        // coerced or silently accepted.
        let result = read_one_from_bytes(b"V +5\nhello", false, UNBOUNDED_MULTI_GET).await;
        assert!(
            matches!(result, Err(Error::Protocol(ref message)) if message.contains("invalid value length")),
            "a value length with a leading '+' must be a protocol error, got {result:?}"
        );
    }

    #[tokio::test]
    async fn a_malformed_value_length_poisons_the_connection_for_later_requests() {
        // Issue #462, connection-level: once `read_one_response` rejects a
        // reply's wire grammar, `read_loop` treats that exactly like any
        // other malformed frame — `mark_closed` before `drain_pending`
        // (see `read_loop`'s own doc comment) — so a request on the same
        // `Connection` *after* the malformed one must also fail, not
        // silently keep using a desynced stream.
        use tokio::net::{TcpListener, TcpStream};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            // Don't bother parsing the request frame — any bytes at all
            // trigger this canned, wire-grammar-violating reply (a
            // leading `+`, issue #462).
            let mut buf = [0u8; 64];
            let _ = socket.read(&mut buf).await;
            socket.write_all(b"V +5\nhello").await.unwrap();
            // Hold the socket open so the second request (which never
            // gets an actual answer) can't race an early close.
            tokio::time::sleep(Duration::from_secs(1)).await;
        });

        let client = TcpStream::connect(addr).await.unwrap();
        let connection = Connection::new(
            Stream::Plain(client),
            "127.0.0.1:0".to_string(),
            false,
            Arc::new(AtomicU64::new(0)),
            Duration::from_millis(200),
        );

        let first = connection.get(b"", b"key").await;
        assert!(
            matches!(first, Err(Error::ConnectionLostAfterSend(ref message)) if message.contains("invalid value length")),
            "a malformed value length must be a connection lost after the send (issue #2163), got {first:?}"
        );

        let second = connection.get(b"", b"key2").await;
        assert!(
            matches!(second, Err(Error::ConnectionLost(_))),
            "a request after a malformed reply must see the connection already closed \
             (poisoned), got {second:?}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn multi_get_header_with_an_overflowing_count_is_a_protocol_error_not_a_panic() {
        // Regression (pass-7 audit): `count` is untrusted. `usize::MAX`
        // once made `count + 1` wrap to 0 in release builds, slipping past
        // the field-count check straight into an out-of-bounds
        // `rest[..count]` panic inside the spawned read loop. It must be a
        // clean protocol error instead.
        let result =
            read_one_from_bytes(b"M 18446744073709551615\n", true, UNBOUNDED_MULTI_GET).await;
        assert!(
            matches!(result, Err(Error::Protocol(_))),
            "an overflowing multi-get count must be a protocol error, got {result:?}"
        );
    }

    #[tokio::test]
    async fn multi_get_reply_over_the_cumulative_bound_is_rejected_before_the_last_body() {
        // Issue #207, moved off the process-wide MAX_MULTI_GET_RESPONSE_BYTES
        // static (2026-09-01): a reply whose hit bodies sum past the cap is
        // a protocol error, rejected before the offending body is read. Two
        // 2-byte hits (running total 4) trip a bound of 3. Passing the bound
        // explicitly here — instead of shrinking the shared static — keeps
        // this from racing any concurrently-running multi-get test.
        let result = read_one_from_bytes(b"M 2 2 2\nxyzz", false, 3).await;
        assert!(
            matches!(result, Err(Error::Protocol(ref message)) if message.contains("exceeds 3 bytes")),
            "a reply over the cumulative bound must be a protocol error, got {result:?}"
        );
    }

    #[tokio::test]
    async fn multi_get_reply_within_the_cumulative_bound_is_accepted() {
        // The bound-not-tripped counterpart: two hits summing to exactly the
        // 3-byte bound (2 + 1) are accepted, proving the check doesn't reject
        // a reply merely for being close to the bound.
        let result = read_one_from_bytes(b"M 2 2 1\nxyz", false, 3).await;
        let marker = result.expect("a reply within the bound must be accepted").0;
        assert_eq!(marker, b'M');
    }

    #[test]
    fn encode_get_emits_the_legacy_frame_for_the_default_namespace() {
        assert_eq!(encode_get(b"", b"name", None), b"G 4\nname".to_vec());
    }

    #[test]
    fn encode_get_emits_the_tagged_legacy_frame() {
        assert_eq!(encode_get(b"", b"name", Some(7)), b"G 4 7\nname".to_vec());
    }

    #[test]
    fn encode_get_emits_the_namespaced_frame() {
        assert_eq!(
            encode_get(b"users", b"alpha", None),
            [b"g 5 5\n".as_slice(), b"users", b"alpha"].concat()
        );
    }

    #[test]
    fn encode_get_emits_the_tagged_namespaced_frame() {
        assert_eq!(
            encode_get(b"users", b"alpha", Some(3)),
            [b"g 5 5 3\n".as_slice(), b"users", b"alpha"].concat()
        );
    }

    #[test]
    fn encode_get_accepts_a_binary_namespace() {
        // No delimiter, no escaping — a namespace may contain any bytes,
        // including ones that would be ambiguous in text (0xff, 0x00).
        assert_eq!(
            encode_get(b"\xff\x00", b"beta", None),
            [b"g 2 4\n".as_slice(), b"\xff\x00", b"beta"].concat()
        );
    }

    #[test]
    fn encode_set_omits_the_ttl_field_when_zero_for_the_default_namespace() {
        assert_eq!(
            encode_set(b"", b"k", b"v", 0, None),
            [b"S 1 1\n".as_slice(), b"k", b"v"].concat()
        );
    }

    #[test]
    fn encode_set_includes_ttl_for_the_default_namespace() {
        assert_eq!(
            encode_set(b"", b"k", b"v", 60, None),
            [b"S 1 1 60\n".as_slice(), b"k", b"v"].concat()
        );
    }

    #[test]
    fn encode_set_namespaced_without_ttl_or_tag() {
        assert_eq!(
            encode_set(b"ns", b"k", b"v", 0, None),
            [b"s 2 1 1\n".as_slice(), b"ns", b"k", b"v"].concat()
        );
    }

    #[test]
    fn encode_set_namespaced_with_ttl_and_tag() {
        // The spec's own callout: the ttl+tag `s` form.
        assert_eq!(
            encode_set(b"ns", b"k", b"v", 60, Some(9)),
            [b"s 2 1 1 60 9\n".as_slice(), b"ns", b"k", b"v"].concat()
        );
    }

    #[test]
    fn encode_set_namespaced_with_tag_but_no_ttl() {
        assert_eq!(
            encode_set(b"ns", b"k", b"v", 0, Some(9)),
            [b"s 2 1 1 9\n".as_slice(), b"ns", b"k", b"v"].concat()
        );
    }

    #[test]
    fn encode_delete_emits_the_legacy_frame_for_the_default_namespace() {
        assert_eq!(encode_delete(b"", b"name", None), b"D 4\nname".to_vec());
    }

    #[test]
    fn encode_delete_emits_the_tagged_namespaced_frame() {
        assert_eq!(
            encode_delete(b"users", b"alpha", Some(3)),
            [b"d 5 5 3\n".as_slice(), b"users", b"alpha"].concat()
        );
    }

    #[test]
    fn encode_clear_untagged_default_namespace() {
        // Unlike get/set/delete, clear has no legacy uppercase frame to
        // preserve — even the empty (default) namespace goes out as `c 0`
        // rather than switching command letters (issue #106).
        assert_eq!(encode_clear(b"", None), b"c 0\n".to_vec());
    }

    #[test]
    fn encode_clear_tagged_default_namespace() {
        assert_eq!(encode_clear(b"", Some(5)), b"c 0 5\n".to_vec());
    }

    #[test]
    fn encode_clear_untagged_named_namespace() {
        assert_eq!(
            encode_clear(b"users", None),
            [b"c 5\n".as_slice(), b"users"].concat()
        );
    }

    #[test]
    fn encode_clear_tagged_named_namespace() {
        assert_eq!(
            encode_clear(b"users", Some(3)),
            [b"c 5 3\n".as_slice(), b"users"].concat()
        );
    }

    #[test]
    fn encode_clear_all_untagged() {
        assert_eq!(encode_clear_all(None), b"F\n".to_vec());
    }

    #[test]
    fn encode_clear_all_tagged() {
        assert_eq!(encode_clear_all(Some(9)), b"F 9\n".to_vec());
    }

    #[test]
    fn cleared_response_converts_from_the_c_marker() {
        assert!(matches!(
            ResponseKind::try_from((b'C', None, None, None)),
            Ok(ResponseKind::Cleared)
        ));
    }

    // ── touch (issue #825) ───────────────────────────────────────────

    #[test]
    fn encode_touch_emits_every_ttl_and_get_flag_combination() {
        for (ttl, with_value, header) in [
            (Some(30), false, "t 0 4 30\n"),
            (None, false, "t 0 4\n"),
            (Some(0), false, "t 0 4 0\n"),
            (Some(45), true, "t 0 4 45 G\n"),
            (None, true, "t 0 4 G\n"),
        ] {
            assert_eq!(
                encode_touch(b"", b"hits", ttl, with_value, None),
                [header.as_bytes(), b"hits"].concat(),
                "ttl {ttl:?}, G {with_value}"
            );
        }
    }

    #[test]
    fn encode_touch_emits_the_namespace_and_the_tag_last() {
        assert_eq!(
            encode_touch(b"ns", b"hits", Some(30), true, Some(7)),
            [b"t 2 4 30 G 7\n".as_slice(), b"ns", b"hits"].concat()
        );
    }

    // ── batched touch (issue #871) ───────────────────────────────────

    #[test]
    fn encode_multi_touch_emits_every_ttl_and_get_flag_combination() {
        let keys = vec![b"a".to_vec(), b"bcd".to_vec()];
        for (ttl, with_value, header) in [
            (Some(30), false, "y 0 2 1 3 30\n"),
            (None, false, "y 0 2 1 3\n"),
            (Some(0), false, "y 0 2 1 3 0\n"),
            (Some(45), true, "y 0 2 1 3 45 G\n"),
            (None, true, "y 0 2 1 3 G\n"),
        ] {
            assert_eq!(
                encode_multi_touch(b"", &keys, ttl, with_value, None),
                [header.as_bytes(), b"abcd"].concat(),
                "ttl {ttl:?}, G {with_value}"
            );
        }
    }

    #[test]
    fn encode_multi_touch_emits_the_namespace_and_the_tag_last() {
        let keys = vec![b"a".to_vec()];
        assert_eq!(
            encode_multi_touch(b"ns", &keys, Some(30), true, Some(7)),
            [b"y 2 1 1 30 G 7\n".as_slice(), b"ns", b"a"].concat()
        );
    }

    #[tokio::test]
    async fn a_y_reply_maps_s_n_and_w_to_entries() {
        let (marker, _, _, tag, entries) =
            read_one_from_bytes(b"Y 3 S N W 9\n", true, UNBOUNDED_MULTI_GET)
                .await
                .expect("a well-formed Y reply parses");
        assert_eq!(marker, b'Y');
        assert_eq!(tag, Some(9));
        assert!(matches!(
            entries.unwrap().as_slice(),
            [MultiEntry::Stored, MultiEntry::Miss, MultiEntry::WrongNode]
        ));
    }

    #[tokio::test]
    async fn a_y_reply_rejects_a_token_it_does_not_define() {
        for reply in [&b"Y 1 -\n"[..], b"Y 1 5\n", b"Y 2 S\n"] {
            let result = read_one_from_bytes(reply, false, UNBOUNDED_MULTI_GET).await;
            assert!(
                matches!(result, Err(Error::Protocol(_))),
                "{:?} must be a protocol error, got {result:?}",
                String::from_utf8_lossy(reply)
            );
        }
        // `N` belongs to Y alone: an `O` (multi-set) reply never carries it.
        let result = read_one_from_bytes(b"O 1 N\n", false, UNBOUNDED_MULTI_GET).await;
        assert!(matches!(result, Err(Error::Protocol(_))), "got {result:?}");
    }

    // ── incr (issue #129) ────────────────────────────────────────────

    #[test]
    fn encode_incr_emits_the_namespaced_frame_for_the_default_namespace() {
        // Unlike get/set/delete, incr has no legacy uppercase frame to
        // preserve — even the empty (default) namespace goes out as
        // `i 0 ...` rather than switching command letters (issue #129,
        // mirrors encode_clear's own no-legacy-form rule).
        assert_eq!(
            encode_incr(b"", b"hits", 5, None),
            [b"i 0 4 5\n".as_slice(), b"hits"].concat()
        );
    }

    #[test]
    fn encode_incr_emits_a_negative_delta_in_canonical_form() {
        assert_eq!(
            encode_incr(b"", b"hits", -5, None),
            [b"i 0 4 -5\n".as_slice(), b"hits"].concat()
        );
    }

    #[test]
    fn encode_incr_emits_the_tagged_frame() {
        assert_eq!(
            encode_incr(b"", b"hits", 5, Some(7)),
            [b"i 0 4 5 7\n".as_slice(), b"hits"].concat()
        );
    }

    #[test]
    fn encode_incr_emits_the_namespaced_frame() {
        assert_eq!(
            encode_incr(b"users", b"hits", 5, None),
            [b"i 5 4 5\n".as_slice(), b"users", b"hits"].concat()
        );
    }

    #[test]
    fn encode_incr_emits_the_tagged_namespaced_frame() {
        assert_eq!(
            encode_incr(b"users", b"hits", -3, Some(9)),
            [b"i 5 4 -3 9\n".as_slice(), b"users", b"hits"].concat()
        );
    }

    #[test]
    fn incr_response_converts_from_the_i_marker_without_a_ttl() {
        assert!(matches!(
            ResponseKind::try_from((b'I', Some(b"42".to_vec()), None, None)),
            Ok(ResponseKind::Incr(42, None))
        ));
    }

    #[test]
    fn incr_response_converts_from_the_i_marker_with_a_ttl() {
        assert!(matches!(
            ResponseKind::try_from((b'I', Some(b"42".to_vec()), Some(60), None)),
            Ok(ResponseKind::Incr(42, Some(60)))
        ));
    }

    #[test]
    fn incr_response_converts_a_negative_value_from_the_i_marker() {
        assert!(matches!(
            ResponseKind::try_from((b'I', Some(b"-7".to_vec()), None, None)),
            Ok(ResponseKind::Incr(-7, None))
        ));
    }

    // ── compare-and-set (issue #141) ────────────────────────────────

    #[test]
    fn encode_cas_set_emits_the_absent_condition_for_the_default_namespace() {
        // Like incr, k has no legacy uppercase frame — even the empty
        // (default) namespace goes out as `k 0 ...`.
        assert_eq!(
            encode_cas_set(b"", b"name", b"Alice", CasCondition::Absent, 0, None),
            [b"k 0 4 5 A\n".as_slice(), b"name", b"Alice"].concat()
        );
    }

    #[test]
    fn encode_cas_set_emits_the_present_condition() {
        assert_eq!(
            encode_cas_set(b"", b"name", b"Bob", CasCondition::Present, 0, None),
            [b"k 0 4 3 P\n".as_slice(), b"name", b"Bob"].concat()
        );
    }

    #[test]
    fn encode_cas_set_emits_the_digest_condition_as_lowercase_hex() {
        let digest = crate::cas::content_digest(b"Alice");
        let expected_header = format!("k 0 4 3 {}\n", crate::cas::CasToken::from(digest));
        assert_eq!(
            encode_cas_set(b"", b"name", b"Bob", CasCondition::Digest(digest), 0, None),
            [expected_header.as_bytes(), b"name", b"Bob"].concat()
        );
    }

    #[test]
    fn encode_cas_set_emits_the_ttl_field_when_present() {
        assert_eq!(
            encode_cas_set(b"", b"name", b"Alice", CasCondition::Absent, 60, None),
            [b"k 0 4 5 A 60\n".as_slice(), b"name", b"Alice"].concat()
        );
    }

    #[test]
    fn encode_cas_set_emits_the_tagged_frame_without_a_ttl() {
        assert_eq!(
            encode_cas_set(b"", b"name", b"Alice", CasCondition::Absent, 0, Some(7)),
            [b"k 0 4 5 A 7\n".as_slice(), b"name", b"Alice"].concat()
        );
    }

    #[test]
    fn encode_cas_set_emits_the_tagged_frame_with_a_ttl() {
        assert_eq!(
            encode_cas_set(b"", b"name", b"Alice", CasCondition::Absent, 60, Some(7)),
            [b"k 0 4 5 A 60 7\n".as_slice(), b"name", b"Alice"].concat()
        );
    }

    #[test]
    fn encode_cas_set_emits_the_namespaced_frame() {
        assert_eq!(
            encode_cas_set(b"users", b"name", b"Alice", CasCondition::Present, 0, None),
            [b"k 5 4 5 P\n".as_slice(), b"users", b"name", b"Alice"].concat()
        );
    }

    #[test]
    fn encode_cas_delete_emits_the_digest_condition() {
        let digest = crate::cas::content_digest(b"Alice");
        let expected_header = format!("x 0 4 {}\n", crate::cas::CasToken::from(digest));
        assert_eq!(
            encode_cas_delete(b"", b"name", digest, None),
            [expected_header.as_bytes(), b"name"].concat()
        );
    }

    #[test]
    fn encode_cas_delete_emits_the_tagged_frame() {
        let digest = crate::cas::content_digest(b"Alice");
        let expected_header = format!("x 0 4 {} 9\n", crate::cas::CasToken::from(digest));
        assert_eq!(
            encode_cas_delete(b"", b"name", digest, Some(9)),
            [expected_header.as_bytes(), b"name"].concat()
        );
    }

    #[test]
    fn encode_cas_delete_emits_the_namespaced_frame() {
        let digest = crate::cas::content_digest(b"Alice");
        let expected_header = format!("x 5 4 {}\n", crate::cas::CasToken::from(digest));
        assert_eq!(
            encode_cas_delete(b"users", b"name", digest, None),
            [expected_header.as_bytes(), b"users", b"name"].concat()
        );
    }

    #[test]
    fn cas_condition_token_matches_the_pinned_cross_language_vector() {
        // Same vector docs/protocol.html#cas pins, exercised through the
        // wire-token path this module actually sends.
        let digest = crate::cas::content_digest(b"nanocached-cas-vector");
        assert_eq!(
            cas_condition_token(CasCondition::Digest(digest)),
            "36287141940ca57acbd7695ccdde9d43"
        );
    }

    #[test]
    fn not_found_response_converts_from_the_n_marker() {
        assert!(matches!(
            ResponseKind::try_from((b'N', None, None, None)),
            Ok(ResponseKind::NotFound)
        ));
    }

    #[test]
    fn not_numeric_response_converts_from_the_t_marker_to_an_error() {
        assert!(matches!(
            ResponseKind::try_from((b'T', None, None, None)),
            Err(Error::NotNumeric)
        ));
    }

    #[tokio::test]
    async fn a_request_that_is_not_admitted_is_not_sent_and_leaves_the_connection_open() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut received = vec![0u8; b"S 1 3\nknew".len()];
            tcp.read_exact(&mut received).await.unwrap();
            tcp.write_all(b"S\n").await.unwrap();
            (received, tcp)
        });
        let connection = Connection::new(
            Stream::Plain(tokio::net::TcpStream::connect(address).await.unwrap()),
            "127.0.0.1:0".to_string(),
            false,
            Arc::new(AtomicU64::new(0)),
            Duration::from_secs(5),
        );
        let refused = connection.set(b"", b"k", b"old", 0, Some(&|| false)).await;
        assert!(matches!(refused, Err(Error::NotAdmitted)), "{refused:?}");
        connection.set(b"", b"k", b"new", 0, None).await.unwrap();
        let (received, _tcp) = server.await.unwrap();
        assert_eq!(received, b"S 1 3\nknew");
        connection.close();
    }

    /// A request must be flushed out of the TLS session, not just handed to
    /// it. tokio-rustls's `poll_write` accepts plaintext into rustls and
    /// returns `Ready` once the socket would block, leaving up to ~64 KiB of
    /// encrypted output queued inside rustls; only `flush` pushes that tail
    /// to the socket, and nothing else on a connection does (the read half
    /// never writes). A large frame to a server that reads slowly therefore
    /// stopped short, the server never saw its end and never answered, and
    /// the request timed out.
    ///
    /// Kernel socket buffers are what normally decide whether a write blocks
    /// (and they differ per OS), so this test sets both ends' buffers small
    /// and has the server read nothing for a while after the request header,
    /// then drain the body in small steps: the kernel buffers and rustls's
    /// queue are then full when the client's last plaintext is accepted, so
    /// without a flush ~64 KiB is left in rustls and never sent.
    #[cfg(feature = "tls")]
    mod tls_flush {
        use super::*;
        use crate::identify::resolve_tls;
        use tokio::net::{TcpSocket, TcpStream};
        use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
        use tokio_rustls::rustls::{crypto::aws_lc_rs, ServerConfig};
        use tokio_rustls::{TlsAcceptor, TlsConnector};

        // Throwaway test-only credentials (100-year validity): a CA and a
        // `localhost` / `127.0.0.1` server leaf signed by it.
        const CA_PATH: &str = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/tls-test-ca.pem"
        );
        const SERVER_CERT_PEM: &str = include_str!("../tests/fixtures/tls-test-server.pem");
        const SERVER_KEY_PEM: &str = include_str!("../tests/fixtures/tls-test-server-key.pem");

        const VALUE_LEN: usize = 1_000_000;
        const SMALL_SOCKET_BUFFER: u32 = 4096;
        /// How long the server reads nothing after the request header.
        const STALL: Duration = Duration::from_millis(300);
        const DRAIN_CHUNK: usize = 4096;
        const DRAIN_PAUSE: Duration = Duration::from_micros(200);
        const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

        async fn read_line<R: AsyncReadExt + Unpin>(reader: &mut R) -> String {
            let mut line = Vec::new();
            loop {
                let byte = reader.read_u8().await.unwrap();
                if byte == b'\n' {
                    return String::from_utf8(line).unwrap();
                }
                line.push(byte);
            }
        }

        /// Serves one untagged `S <key-len> <value-len>` request: stalls,
        /// drains the body slowly, and answers `S` only once its last byte
        /// has arrived.
        async fn serve_one_set(tcp: TcpStream, acceptor: TlsAcceptor) {
            let mut tls = acceptor.accept(tcp).await.unwrap();
            let header = read_line(&mut tls).await;
            let fields: Vec<&str> = header.split(' ').collect();
            assert_eq!(fields[0], "S", "unexpected request header {header:?}");
            let body: usize =
                fields[1].parse::<usize>().unwrap() + fields[2].parse::<usize>().unwrap();
            tokio::time::sleep(STALL).await;
            let mut buf = vec![0u8; DRAIN_CHUNK];
            let mut got = 0;
            while got < body {
                let want = (body - got).min(DRAIN_CHUNK);
                if tls.read_exact(&mut buf[..want]).await.is_err() {
                    return; // the client gave up (test failure) or closed
                }
                got += want;
                tokio::time::sleep(DRAIN_PAUSE).await;
            }
            tls.write_all(b"S\n").await.unwrap();
            tls.flush().await.unwrap();
            // Hold the connection open until the client has read the reply.
            let _ = tls.read_u8().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_large_set_over_tls_is_flushed_to_a_slow_reading_server() {
            let certs: Vec<CertificateDer<'static>> =
                rustls_pemfile::certs(&mut SERVER_CERT_PEM.as_bytes())
                    .map(|cert| cert.unwrap())
                    .collect();
            let key: PrivateKeyDer<'static> =
                rustls_pemfile::private_key(&mut SERVER_KEY_PEM.as_bytes())
                    .unwrap()
                    .unwrap();
            let server_config =
                ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(certs, key)
                    .unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(server_config));

            // Set before `listen`, so the accepted socket inherits it.
            let listener_socket = TcpSocket::new_v4().unwrap();
            listener_socket
                .set_recv_buffer_size(SMALL_SOCKET_BUFFER)
                .unwrap();
            listener_socket
                .bind("127.0.0.1:0".parse().unwrap())
                .unwrap();
            let listener = listener_socket.listen(1).unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                serve_one_set(tcp, acceptor).await;
            });

            let client_config = resolve_tls(true, Some(std::path::Path::new(CA_PATH)))
                .await
                .unwrap()
                .unwrap();
            let client_socket = TcpSocket::new_v4().unwrap();
            client_socket
                .set_send_buffer_size(SMALL_SOCKET_BUFFER)
                .unwrap();
            let tcp = client_socket.connect(addr).await.unwrap();
            tcp.set_nodelay(true).unwrap();
            let tls = TlsConnector::from(client_config)
                .connect(ServerName::try_from("localhost").unwrap(), tcp)
                .await
                .unwrap();

            let connection = Connection::new(
                Stream::Tls(Box::new(tls)),
                "127.0.0.1:0".to_string(),
                false,
                Arc::new(AtomicU64::new(0)),
                REQUEST_TIMEOUT,
            );
            let value: Vec<u8> = (0..VALUE_LEN as u32)
                .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
                .collect();

            let started = Instant::now();
            let result =
                tokio::time::timeout(REQUEST_TIMEOUT, connection.set(b"", b"k", &value, 0, None))
                    .await;
            assert!(
                matches!(result, Ok(Ok(()))),
                "a {VALUE_LEN}-byte set over TLS did not complete: {result:?} after {:?} \
                 (the tail of the request is stuck in rustls's send buffer without a flush)",
                started.elapsed()
            );
            connection.close();
            server.abort();
        }
    }
}
