//! nanocached-proxy — connection fan-in and routing (issue #109).
//!
//! # Why a proxy
//!
//! The SDKs do proxyless client-side sharding: one lazy, persistent,
//! pipelined connection per node per client process. That gives every
//! client process N connections (N = cluster size), and — the binding
//! ceiling — gives every node one connection from every client process:
//! with a node's `MAX_CONNECTIONS = 1024` (256 per source IP), the
//! *fleet* caps out at ~1024 client processes regardless of data volume.
//! The standard remedy (the mcrouter/twemproxy model) is a proxy tier
//! that terminates many client connections and fans them into few
//! backend connections.
//!
//! # Design: routing and multiplexing together
//!
//! A proxy without backend multiplexing merely moves the FD problem one
//! hop and adds latency, so the two halves were designed together
//! (#109) and are now both implemented — routing in #109, backend
//! multiplexing in #110 — building on exactly the protocol primitives
//! that already exist:
//!
//! - **Routing (this binary).** The proxy is a discovery client: it
//!   fetches `L` (member roster + replication factor R) at startup and
//!   re-fetches periodically and on every `W`, and routes each key by
//!   the same HRW ring every SDK computes (`fmix64(fnv1a(name) XOR
//!   key_hash)`, with #105's namespaced `key_hash`). Reads go to the
//!   key's primary, falling to the next owner if the primary is
//!   unreachable; writes and deletes fan out to all R owners with the
//!   primary's ack answering the client (replica failures are logged
//!   and swallowed, the SDKs' own stance; `t` (issue #824) goes the same
//!   way, with the value of a `G` touch coming from the primary alone and
//!   a lost connection re-sent rather than failed, since a touch is
//!   idempotent). A delete, like an expiring touch, reaches the other
//!   owners only once the primary has answered, so a primary that fails or
//!   answers `W` is retried with no copy deleted yet. A `W` from a node
//!   means the
//!   proxy's roster is stale — refresh once and retry, never forwarded
//!   to the client. `c`/`F` (#106) fan out to every member; any failure
//!   forces one refresh-and-retry before the operation fails. To a
//!   client the proxy therefore looks like a single node that owns every
//!   key: it answers `A` with the node identity (`On`/`OnT`), so every
//!   existing SDK in single-address mode — and any bare protocol client
//!   — works against it unchanged. Cluster-internal frames (`M`/`X`)
//!   are rejected: the proxy is not a member. One documented gap in
//!   "looks like a single node" (issue #463): the *initial* backend
//!   enqueue of every request happens in the client's request order,
//!   but a retry (a `W` refresh-and-retry, a replica fallback) is
//!   re-enqueued later and so runs outside that order. A client that
//!   pipelines `G k` immediately followed by `S k` on one connection —
//!   without waiting for the `G`'s reply — can therefore, when the `G`
//!   hits a stale-view `W` during a ring change, receive the value its
//!   own `S` just wrote. This is not a linearizability violation (the
//!   `S` was on the wire before the `G` was answered) and is exactly
//!   what an SDK's own `W` retry or a retry-capable client re-issuing
//!   after `R` would observe in cluster-direct mode; closing it would
//!   mean serialising same-key requests per client connection (each
//!   waiting for the previous same-key reply, `c`/`F` waiting for all
//!   of them), which was judged not worth the pipelining cost for a
//!   pattern — read-then-overwrite of one key without awaiting the
//!   read — that no SDK or adapter emits. Clients that need the read
//!   to strictly precede the write must await the `G` reply first.
//!
//!   The result of an `i`/`k`/`x` is inside the order (issue #1659). The
//!   proxy runs those on the key's primary and writes the result to the
//!   replicas as a plain `Set`/`Delete` once the primary has answered, so
//!   without more a request pipelined behind it on the same key reached
//!   the replica first and the late result overwrote it (`i` then `D`:
//!   primary empty, replica holding the counter; two `i`: replica one
//!   behind). Each connection therefore keeps a `ConnectionOrder`: an
//!   `i`/`k`/`x` registers its key, and a later request of the connection
//!   that touches the key — a single-key request, an `m`/`o`/`y` carrying
//!   it, a `c`/`F` covering it — is dispatched from a task that first waits
//!   for the registration to be released, which happens once the result's
//!   frames are enqueued on every replica (enqueued, not acknowledged; or
//!   when the command ends without a replica write). Nothing else waits:
//!   the reader goes on with requests on other keys, other connections have
//!   their own `ConnectionOrder`, and a request with nothing to wait for
//!   takes the inline path unchanged. An expiring touch (`t`/`y` with TTL
//!   0) registers its keys the same way (issue #1847), and so does a
//!   delete: its replica legs are sent only after the primary has
//!   answered, so a later write on the key would otherwise reach the
//!   replica first and be expired or deleted by the late leg; the
//!   registration is released once those legs are enqueued. The
//!   exception is an `i`/`k`/`x`
//!   behind other `i`/`k`/`x` that were themselves dispatched inline: its
//!   primary frame is enqueued inline too, so a run of increments of one
//!   key stays pipelined at the primary (which applies and answers them in
//!   order), and only its driver waits — before it hands its result to the
//!   replicas and before it releases its own registration, so the replicas
//!   get the results of a run in request order and a plain request behind
//!   the run waits for all of it. Behind anything else (a deferred
//!   request, a clear, a deferred `i`/`k`/`x`) it is deferred like any
//!   request. The wait is bounded by what bounds
//!   the primary's reply (the backend timeouts), and replies still reach
//!   the client in request order through the writer's FIFO. Outside the
//!   order, like every retry: a replica leg whose first attempt failed and
//!   is re-sent (it can land behind a later result for the key), and an
//!   `i`/`k`/`x` re-run after a primary `W` or a not-sent failure (its
//!   registration is released as soon as the first attempt fails). Two
//!   connections incrementing one counter stay unordered, as in
//!   cluster-direct mode (docs/architecture.html, accepted behaviour).
//!
//! - **Multiplexing (#110, implemented here).** Response tags +
//!   pipelining are the multiplexing primitive: one shared per-node
//!   backend connection (`SharedBackends`) carries interleaved requests
//!   from every client connection, each stamped with a proxy-chosen
//!   sequence tag, and the tag on each reply routes it back to its
//!   waiting client — no new framing. The proxy holds one tagged
//!   connection per (node × proxy), and the node-side connection count
//!   collapses from fleet size to proxy count. Each backend connection
//!   is a writer/reader pair: the writer pumps queued frames without
//!   waiting for replies (genuine pipelining — `run_backend`), the
//!   reader resolves replies FIFO by tag. Scheduling is FIFO across
//!   clients with three bounded stages (`CLIENT_IN_FLIGHT` per client
//!   connection, `BACKEND_QUEUE_DEPTH` admission per backend,
//!   `MAX_BACKEND_IN_FLIGHT` written-but-unanswered per backend) —
//!   fairness by arrival order plus per-client allowances, and
//!   backpressure instead of unbounded queues. A poisoned backend
//!   connection (desynced stream, half-dead peer, per-reply progress
//!   timeout) is dropped whole: every request in flight on it errors,
//!   the tag match having bounded the blast radius to exactly those
//!   requests, and the next request redials — with the drivers'
//!   retry/fallback paths (`retry_get_on`, `refan_write`,
//!   `finish_clear`) absorbing a node-side close so a long-lived shared
//!   connection's death is invisible to clients. Issue #514: a backend
//!   connection with nothing written for `BACKEND_KEEPALIVE_INTERVAL`
//!   probes the node itself (the SDKs' reserved keep-alive key), so a
//!   proxy with no client connected never lets the node's idle timeout
//!   close its connections underneath it. A connection the node closed
//!   anyway (restart, scale-in ahead of the roster refresh) is noticed
//!   the moment its EOF arrives: the reader watches the socket while no
//!   reply is pending, so the close is never found by the next request
//!   — which, for an INCR/CAS, would have been written into a dead
//!   socket and answered `E` although it never reached a node.
//!   Thin-client mode falls out of the client-facing contract above
//!   (one proxy address, no ring view, no discovery client) and shipped
//!   with #109/#122 (`via_proxy`).
//!
//! # Pipelining and response order
//!
//! Clients pipeline; responses must come back in request order even when
//! consecutive requests route to different nodes. The connection handler
//! therefore splits into a reader (parses frames, dispatches each to a
//! driver task, pushes the driver's completion into a FIFO) and a writer
//! (awaits each completion in FIFO order and writes it back), so a slow
//! node stalls delivery but never reorders it, and requests to other
//! nodes still make progress in the meantime.
//!
//! # Deployment, TLS, auth, limits
//!
//! - Deployment: proxies are stateless and horizontally scalable. Each
//!   announces itself to discovery (`Y`, issue #122) on its refresh
//!   cadence, so clients can fetch the proxy roster from discovery (`Q`)
//!   instead of being handed a proxy address out of band — a DNS/LB/VIP
//!   in front of the proxies keeps working too. SDKs in discovery mode
//!   keep working cluster-direct; the proxy is opt-in per client.
//! - Auth: the shared secret (env `NANOCACHED_AUTH_SECRET`, same as node
//!   and discovery) is required of clients exactly as a node requires it,
//!   and presented by the proxy on every backend and discovery
//!   connection. One trust domain, pass-through by re-authentication.
//! - TLS: `--tls-cert`/`--tls-key` terminate TLS for clients (same
//!   flags as node); `--tls-ca` makes every backend/discovery connection
//!   TLS with that CA (same flag the node uses toward discovery). The
//!   two are independent, so plaintext-in/TLS-out and the reverse both
//!   work.
//! - Limits: `--max-connections` (default 1024) client connections,
//!   over-limit connections answered `B\n` and closed, mirroring the
//!   node. `--max-connections-per-ip` (default 256) caps how many of
//!   those one source IP may hold, so a single client cannot take the
//!   whole budget; a fleet behind one NAT or on Kubernetes shares one
//!   source IP, and there this cap is the effective fleet ceiling, so
//!   raise it. Requests are bounded by the node's own 1 MiB request cap,
//!   enforced here too so a hostile client can't balloon proxy memory.
//! - Failure surface (issue #125): for a client that declared the
//!   retryable-error capability (`A ... R`), an upstream failure that
//!   survives one refresh-and-retry answers that request `R` (+tag) and
//!   the connection stays open — the client retries the request itself,
//!   bounded, against a backend the proxy has already dropped for
//!   redial. A legacy client (no `R` in its `A`) keeps the old
//!   contract: `E\n` and close, which its existing `E` handling
//!   understands; single-address SDK clients reconnect and retry
//!   exactly as they do against a restarting node.
//!
//! Protocol code is deliberately self-contained rather than shared with
//! `nanocached-node`/`nanocached-discovery` (see `verify-staged-join`'s
//! module docs): the HRW ring, the `L` client and the frame grammar are
//! independent re-implementations of the same wire contracts, pinned by
//! the same cross-implementation vectors every SDK is pinned by too — a
//! bug a single shared implementation could hide from every caller at
//! once. Connection- and process-level glue that has nothing to do with
//! either protocol (TLS setup, the metrics HTTP responder, shutdown
//! handling, accept-loop backoff) *is* shared, via `nanocached::infra` —
//! see that crate's own module docs for exactly where the line is drawn.

use bytes::{BufMut, Bytes, BytesMut};
use nanocached::infra::{
    ACCEPT_ERROR_BACKOFF, LogLimiter, METRICS_MAX_CONNECTIONS, PerIpConnections,
    read_http_request_path, reject_over_limit, should_backoff_after_accept_error, shutdown_signal,
    try_acquire_per_ip, write_http_response,
};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::{Arc, Weak};
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

/// Mirrors the node's own request-size bound so the proxy never buffers
/// more per request than a node would accept.
const MAX_REQUEST_SIZE: usize = 1_048_576;

/// The most a frame grows when the proxy re-heads it for a backend: every
/// backend frame carries the connection's own tag (`{tag}`, a `u32`), a space
/// and up to ten digits, where the client's frame may carry none.
const BACKEND_TAG_MAX_BYTES: usize = 1 + 10;

/// The largest frame accepted from an authenticated client. The node refuses
/// a request over `MAX_REQUEST_SIZE` and closes the connection, so a client
/// frame at that size, re-headed with a tag, would be refused, and the reply
/// the proxy cannot match poisons the shared backend connection for every
/// other client on it. Taking the tag's bytes off the bound keeps every
/// backend frame within what a node accepts.
const MAX_CLIENT_FRAME_SIZE: usize = MAX_REQUEST_SIZE - BACKEND_TAG_MAX_BYTES;

/// The most a backend frame's header grows when its `{tag}` placeholder is
/// replaced with a connection tag: a `u32` is at most ten digits.
const TAG_MAX_DIGITS: usize = 10;

/// What a replica `S`/`s` frame built from an INCR result adds to the
/// namespace and key it carries: its header (`s <ns> <key> <len> <ttl>
/// <tag>`, the two lengths up to seven digits each, the value's length two,
/// the TTL and the tag ten) is 43 bytes, and the value, an `i64` in
/// decimal, 20. The client's `i` frame carries only a delta, so this is
/// growth `MAX_CLIENT_FRAME_SIZE` does not cover.
const INCR_RESULT_FRAME_OVERHEAD: usize = 64;

/// The most namespace and key bytes an `i` request may carry: the replica
/// write of its result must fit the node's request limit as well.
const MAX_INCR_NAMESPACE_KEY_BYTES: usize = MAX_REQUEST_SIZE - INCR_RESULT_FRAME_OVERHEAD;

/// Mirrors the node's `MAX_MULTI_NAMESPACE_KEY_BYTES`: the most a namespace's
/// length times the number of keys of one `o` or `y` frame may come to. A
/// node forwards each key of such a frame as a `U` of its own, repeating the
/// namespace, while a join, a decommission or a re-replication window is
/// open, and refuses a frame over the bound with `En` and a close, whether
/// or not a window is open. That close would land on a backend connection
/// every client of this proxy shares, so a frame over the bound is refused
/// here, when its header is read: the client is answered `En` and its own
/// connection is closed, like any other frame over a client limit, and
/// nothing is sent to a backend. Every frame this proxy builds from a client
/// frame (the per-owner `o`/`y` sub-frames, their retries after a `W`, the
/// deferred legs of an expiring batch) carries the client's namespace and a
/// subset of its keys, so it is within the bound when the client frame is.
const MAX_MULTI_NAMESPACE_KEY_BYTES: usize = 64 * 1024 * 1024;

/// Mirrors the node's `MAX_MULTI_REPLY_VALUE_BYTES`: the most value bytes
/// one `M` reply carries. A node's reply can legitimately exceed the 1 MiB
/// request bound (a few large hits in one batch), so `read_reply` must
/// accept up to this much, and the client-facing reassembly in
/// `finish_multi_get` is held to the same figure.
const MAX_MULTI_REPLY_VALUE_BYTES: usize = 16 * 1024 * 1024;

/// The most a node's `M` reply header line may take. Such a header has one
/// token per key, so it grows with the request, not with
/// `MAX_REQUEST_SIZE`: a 1 MiB `m` of one-byte keys holds about 349,000
/// keys (three bytes each: ` 1`, the key), and the node answers them with
/// up to eight digits and a space apiece, about 3.1 MB, with typical
/// short values already past 1 MiB (349,000 keys with 2-3 digit lengths
/// make 1.19 MB). Held to the 1 MiB request bound that legitimate reply
/// poisoned the backend connection and failed the whole batch. The line is
/// charged to the request's admission cost at
/// `MULTI_REPLY_HEADER_BYTES_PER_KEY` a key (`multi_request_cost`).
const MAX_MULTI_REPLY_HEADER_BYTES: usize = 4 * 1024 * 1024;

/// The most one key adds to an `M` reply's header line: a length of up to
/// eight digits (`MAX_MULTI_REPLY_VALUE_BYTES` is 16 MiB) and its space.
/// A request that is answered with an `M` is charged this for every key,
/// on top of `MULTI_KEY_OVERHEAD_BYTES`, for the line read off the wire
/// (the roster parsed out of it is part of that overhead).
const MULTI_REPLY_HEADER_BYTES_PER_KEY: usize = 8 + 1;

/// Client connections accepted at once (`--max-connections`); the
/// default mirrors the node's `MAX_CONNECTIONS`.
const DEFAULT_MAX_CONNECTIONS: usize = 1024;

// The header cap holds the header of any reply to any frame the proxy
// accepts: the most keys a frame holds, each at the longest token.
const _: () = {
    const SMALLEST_KEY_ON_THE_WIRE: usize = 3; // " 1" and a one-byte key
    assert!(
        (MAX_REQUEST_SIZE / SMALLEST_KEY_ON_THE_WIRE + 1) * MULTI_REPLY_HEADER_BYTES_PER_KEY + 64
            <= MAX_MULTI_REPLY_HEADER_BYTES
    );
};

/// Default for `--max-connections-per-ip` (issue #520): how many live
/// client connections one source IP may hold at once, layered under the
/// global `--max-connections` semaphore. Mirrors the node's own cap
/// (`--max-connections-per-ip`, issue #126) — the proxy is the tier that
/// faces application clients directly, and until #520 it was the only
/// listener without one: a single IP could hold the whole
/// `--max-connections` budget in idle connections and every other client
/// got `B`. Deliberately coarse, like the node's: a pooled application
/// host or a fleet behind one NAT legitimately holds many connections,
/// and this only stops one source from monopolising the proxy. Behind
/// NAT or on Kubernetes, where clients share one source IP, *this* is
/// the effective fleet ceiling — raise it there. See
/// `try_acquire_per_ip`.
const DEFAULT_MAX_CONNECTIONS_PER_IP: usize = 256;

/// Client connections idle longer than this are closed — the node's own
/// idle policy, mirrored so a proxy hop doesn't change lifecycle
/// expectations (SDK keep-alives flow through and reset it). Applies to
/// *client* connections only; the shared backend connections keep
/// themselves alive instead (`BACKEND_KEEPALIVE_INTERVAL`).
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Pre-auth bound on buffered bytes (only when an auth secret is
/// configured): until a connection authenticates, the only frame it may
/// send is `A`, so it may never make the proxy buffer more than this —
/// header and secret together. Without it the read loop buffered up to
/// `MAX_REQUEST_SIZE` (1 MiB) per unauthenticated connection before any
/// secret check, ~1 GiB across `--max-connections`. Mirrors discovery's
/// own 4096-byte request cap, which already makes this the fleet-wide
/// ceiling on a secret (all three binaries share one
/// `NANOCACHED_AUTH_SECRET`).
const PREAUTH_MAX_BYTES: usize = 4096;

/// Pre-auth bound on time (only when an auth secret is configured): the
/// fixed deadline, measured from when the connection was accepted, by
/// which it must have completed its `A`. Not reset by reads, unlike
/// `IDLE_TIMEOUT` — a peer that trickles one byte per 59 s resets that
/// forever without finishing a frame. A well-behaved client sends `A` in
/// its first write, so this only ever fires on a connection already
/// behaving like an attack; equal to `IDLE_TIMEOUT` like discovery's
/// `UNIDENTIFIED_CONNECTION_TIMEOUT`.
#[cfg(not(test))]
const AUTH_DEADLINE: Duration = IDLE_TIMEOUT;
/// Shrunk under test like `CLIENT_WRITE_TIMEOUT`, so a test that
/// trickles bytes pre-auth doesn't pay out 60 real seconds.
#[cfg(test)]
const AUTH_DEADLINE: Duration = Duration::from_millis(600);

/// Issue #514: how long a shared backend connection may sit with nothing
/// written before `run_backend` sends a keep-alive probe on it. SDK
/// keep-alives only reach a node while a client is connected to the
/// proxy, so without a probe of its own a proxy with no clients (a quiet
/// period, or a tier provisioned ahead of its first application) let
/// every backend connection go stale at exactly the node's 60 s idle
/// timeout — the first request after that was written to a socket the
/// node had already closed, failed once, and was redialed under a
/// `WARN`. Half the node's idle timeout, the same margin the SDKs use.
const BACKEND_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Issue #514: the key the keep-alive probe reads — the same reserved
/// key every SDK pings with, so it can never collide with an application
/// key (a leading 0x00 keeps it out of any UTF-8 key space). Always the
/// default namespace: the key is reserved wire-wide, not per-namespace.
/// The node answers `N` (or `W` when it doesn't own the key); either
/// proves liveness and resets its idle deadline, and the reply is
/// discarded.
const KEEPALIVE_KEY: &[u8] = b"\x00nanocached-keepalive";

/// Issue #420: bounds each write to a client socket, the same way
/// `IDLE_TIMEOUT` bounds a client's reads. Without this, a client that
/// stops reading its socket leaves `handle_client`'s writer task parked
/// forever inside `write_all` — and since `IDLE_TIMEOUT` firing on the
/// reader side only leads to `drop(fifo_tx); writer.await`, that wait
/// itself would then block forever on the stuck writer, so
/// `handle_client` never returns and its `max_connections` permit is
/// never released. Kept equal to `IDLE_TIMEOUT` in production — both are
/// "how unresponsive can this client be" bounds on the same connection.
#[cfg(not(test))]
const CLIENT_WRITE_TIMEOUT: Duration = IDLE_TIMEOUT;
/// Issue #420: shrunk under test like `UPSTREAM_IO_TIMEOUT`, so a test
/// that stalls a client's reads to exercise this timeout doesn't have to
/// pay out `IDLE_TIMEOUT`'s full 60 real seconds.
#[cfg(test)]
const CLIENT_WRITE_TIMEOUT: Duration = Duration::from_millis(600);

/// Tenth-pass audit (2026-09-02): bounds the TLS handshake performed on
/// an accepted connection, once TLS is configured (`--tls-cert`/
/// `--tls-key`). Without it, a peer that completes the TCP handshake and
/// then never sends a ClientHello holds its `max_connections` permit
/// (acquired before the handshake, same as the node) forever, and enough
/// such connections starve every legitimate client with indefinite `B`
/// busy replies. Mirrors the node's own `TLS_HANDSHAKE_TIMEOUT`.
#[cfg(not(test))]
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Tenth-pass audit (2026-09-02): shrunk under test like
/// `CLIENT_WRITE_TIMEOUT`, so a test that stalls a client's ClientHello
/// to exercise this timeout doesn't have to pay out 10 real seconds.
#[cfg(test)]
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(600);

/// Every backend/discovery I/O interaction is bounded by this, so one
/// hung upstream can't pin a driver task forever.
#[cfg(not(test))]
const UPSTREAM_IO_TIMEOUT: Duration = Duration::from_secs(5);
/// Issue #177: shrunk under test so the black-hole/dial-backoff tests
/// (which pay this out in real wall-clock time — `tokio::time::pause`'s
/// auto-advance isn't reliable once a real, permanently-unresponsive
/// socket is in the mix) run in milliseconds instead of seconds.
/// Comfortably above every mock node's own injected `get_delay` (the
/// largest in this suite is 200ms), so existing delay-based tests are
/// unaffected.
#[cfg(test)]
const UPSTREAM_IO_TIMEOUT: Duration = Duration::from_millis(600);

/// Issue #2048: how long `fetch_roster` holds a later discovery replica's
/// roster while an earlier-listed one has neither answered nor failed. A
/// healthy replica answers `L` well within it; one that does not is passed
/// over after this rather than after its whole `UPSTREAM_IO_TIMEOUT`.
#[cfg(not(test))]
const ROSTER_PREFERENCE_WINDOW: Duration = Duration::from_secs(1);
/// Shrunk under test like `UPSTREAM_IO_TIMEOUT`, and well below half of it.
#[cfg(test)]
const ROSTER_PREFERENCE_WINDOW: Duration = Duration::from_millis(150);

/// How often the roster is re-fetched in the background. `W` answers
/// force an immediate refresh regardless, so this only bounds how stale
/// the view can get while nothing is being rerouted.
const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// The least time between two roster fetches when the second is
/// `force_refresh`-triggered. Every `W` path nudges the refresher, and
/// each fetch is a full `L` round plus a `Y` announce to every discovery
/// replica — so without a floor, a burst of `W`s (a node mid-handoff
/// answers `W` for every key it no longer owns) drove one fetch-and-
/// announce per nudge, back to back, against discovery. Nudges inside the
/// window are coalesced into one fetch at its end; short enough that the
/// first refresh after a genuine ring change is still prompt (a retry
/// waits `UPSTREAM_IO_TIMEOUT`).
#[cfg(not(test))]
const MIN_FORCED_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// Shrunk under test like `UPSTREAM_IO_TIMEOUT`, so the many tests that
/// force a refresh don't each pay a second.
#[cfg(test)]
const MIN_FORCED_REFRESH_INTERVAL: Duration = Duration::from_millis(100);

/// Issue #110: how many requests may sit written-but-unanswered on one
/// shared backend connection. The writer stalls (backpressuring every
/// client queued behind it) once this many replies are outstanding, so
/// one slow node bounds memory instead of growing an unbounded reply
/// ledger.
const MAX_BACKEND_IN_FLIGHT: usize = 256;

/// Issue #2275: a backend writer stops adding queued frames to one write
/// once the frames it holds reach this many bytes. It bounds the copy and
/// how long the first frame of a batch waits behind the rest.
const BACKEND_WRITE_BATCH_BYTES: usize = 64 * 1024;

/// Issue #2275: a frame body at least this long is written from its own
/// buffer instead of being copied into the batch (issue #335: a body is
/// up to `MAX_VALUE_SIZE` and goes to the socket from the client's frame
/// unmodified).
const BACKEND_WRITE_COPY_MAX: usize = 16 * 1024;

/// Issue #110: how many requests may queue for a backend connection's
/// writer before enqueueing clients start waiting. Queueing is FIFO
/// across client connections — that, plus this bound and
/// `CLIENT_IN_FLIGHT`, is the fairness story: no client can occupy more
/// of a shared backend than its own in-flight allowance, and admission
/// is strictly arrival-ordered.
const BACKEND_QUEUE_DEPTH: usize = 256;

/// Issue #177: how long `SharedBackends::enqueue` remembers a failed
/// dial to one address before it will try dialing that address again.
/// Within this window a fresh `enqueue`/`call` fails immediately with
/// the address's last-known-bad status instead of re-dialing and paying
/// another full `UPSTREAM_IO_TIMEOUT` — a black-holed node's repeat
/// traffic should cost one timeout, not one per request. Cleared the
/// instant a dial to that address succeeds.
const DIAL_BACKOFF: Duration = Duration::from_secs(1);

/// How many responses one client connection may have outstanding (the
/// reader stops parsing new requests once this many are undelivered) —
/// both the per-client in-flight cap and the per-client share bound on
/// any shared backend. A count alone does not bound memory (see
/// `CLIENT_IN_FLIGHT_BYTES`); it bounds the share of a shared backend
/// connection's reply ledger.
const CLIENT_IN_FLIGHT: usize = 256;

/// The most bytes one client connection may hold in flight: the worst
/// case of every undelivered request and its reply, as `request_cost`
/// charges it, reserved before the request is dispatched and released
/// once its reply has been written to the client. `CLIENT_IN_FLIGHT`
/// counts requests, and a count bounds nothing when a 79-byte `m`
/// naming a 1 MiB value seventeen times is answered with 16 MiB: 256 of
/// those, pipelined by one client that then stops reading, used to
/// sit in the writer's FIFO as 4 GiB. Likewise 256 pipelined 1 MiB
/// `S` frames against a stalled node pinned their values plus one
/// re-framed copy per owner.
///
/// Four largest `M` replies. Pipelined single `G`s are charged a full
/// value each, so this admits 64 of them at once instead of 256 — far
/// above the bandwidth-delay product of a proxy on the application's
/// network, and the reader resumes the moment a reply has gone out.
/// A request charged more than the budget takes the whole budget and
/// runs alone; nothing is refused.
#[cfg(not(test))]
const CLIENT_IN_FLIGHT_BYTES: usize = 4 * MAX_MULTI_REPLY_VALUE_BYTES;
/// Shrunk under test to three single-value reads, so the admission
/// tests can fill it with a handful of pipelined `G`s.
#[cfg(test)]
const CLIENT_IN_FLIGHT_BYTES: usize = 3 * MAX_REQUEST_SIZE + 4096;

/// Default for `--max-in-flight-bytes`: the proxy-wide counterpart of
/// `CLIENT_IN_FLIGHT_BYTES`, shared by every client connection, so the
/// process's working memory is bounded regardless of how many
/// connections pipeline at once (1,024 × 64 MiB is not a bound). Half
/// the 512 MiB the deployment guides size a proxy at; the rest is
/// connection buffers, the frames of requests waiting for admission
/// (bounded to this much again by the parked-frame pool,
/// `InFlightAdmission::parked`, which a proxy with that much waiting at
/// once has outgrown), the backend reply ledgers and the runtime.
const DEFAULT_MAX_IN_FLIGHT_BYTES: usize = 256 * 1024 * 1024;

/// How long a request waits for in-flight bytes (its connection's, its
/// source IP's share and the proxy's) before it is answered `R` (`B` to
/// a client that did not declare the capability) instead. Without a
/// bound a handful of connections that read their replies slowly hold
/// the whole proxy-wide budget indefinitely: `CLIENT_WRITE_TIMEOUT`
/// bounds one write, not the client's read rate, and `IDLE_TIMEOUT` does
/// not cover this wait, so every other client stalled behind them for as
/// long as they cared to dribble. Equal to `IDLE_TIMEOUT`: a request
/// that has waited as long as a silent client may stay silent is not
/// going to be admitted by waiting longer.
const ADMISSION_WAIT: Duration = IDLE_TIMEOUT;

/// A source IP may hold at most `1 / IP_IN_FLIGHT_SHARE_DIVISOR` of the
/// proxy-wide in-flight budget (`--max-in-flight-bytes`) at once, so a
/// client that fills its own share, with one connection or many (the
/// per-IP connection cap does not limit bytes), still leaves the rest of
/// the budget to everyone else.
const IP_IN_FLIGHT_SHARE_DIVISOR: usize = 4;

/// Smallest accepted `--max-in-flight-bytes`: one request-sized frame.
/// Below that every request would run alone (a request costing more
/// than the budget takes all of it), which is a serialising proxy, not
/// a bound worth configuring.
const MIN_MAX_IN_FLIGHT_BYTES: usize = MAX_REQUEST_SIZE;

/// The most `--max-connections` or `--max-in-flight-bytes` may ask for:
/// `tokio::sync::Semaphore::new` panics above `MAX_PERMITS`, and a flag
/// value is not a reason to crash at startup.
const MAX_SEMAPHORE_PERMITS: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// What one key of an `m`/`o` frame costs the proxy beyond its wire
/// bytes while the frame is in flight: the key handle, its slot in the
/// per-owner grouping, the position map and its entry in the reassembled
/// reply. Measured at about 77 bytes per key while a frame waits and
/// about 140 once the reply has landed (a 1 MiB frame of 349,500
/// one-byte keys cost 27 MB waiting, 50 MB answered); rounded up.
const MULTI_KEY_OVERHEAD_BYTES: usize = 160;

/// A client connection's read buffer grows to fit whatever request it
/// is mid-receiving, up to `MAX_REQUEST_SIZE`, and `BytesMut` never
/// shrinks it back on its own — so a connection that once sent one
/// large request kept about 1 MiB allocated for the rest of its life,
/// and 256 idle connections from one source IP held 250 MB. Once the
/// unparsed remainder is at or under this, an oversized buffer is
/// reallocated down to it. The node's own threshold.
const REQUEST_BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;

/// Bounds on the `L` response: a corrupt header must not drive
/// allocations or blocking reads. The entry count is the fleet's one
/// (`MAX_REGISTRY_SIZE` on discovery, the node's and the SDKs' `L`/`T`
/// parsers): it used to be 4096 here, so a roster above that failed
/// every refresh on the proxy alone (issue #1246).
const MAX_ROSTER_ENTRIES: usize = 1 << 16;
const MAX_NAME_OR_ADDR_LENGTH: usize = 1024;

/// This process's own identity toward discovery (issue #122): a random
/// per-process name (like a node's) and the token that pins it — see the
/// discovery side's `ProxyInfo::token`.
struct ProxyIdentity {
    name: String,
    token: String,
}

impl ProxyIdentity {
    fn generate() -> Self {
        Self {
            name: uuid::Uuid::new_v4().to_string(),
            token: format!("tk-{}", uuid::Uuid::new_v4()),
        }
    }
}

const AUTH_SECRET_ENV_VAR: &str = "NANOCACHED_AUTH_SECRET";
/// The name the proxy read before issue #165 — node and discovery always
/// used `NANOCACHED_AUTH_SECRET`, so an operator following the docs got a
/// proxy with auth silently off. It was honoured for a while as a fallback,
/// with a warning. It is no longer read: a proxy that has only this name
/// set refuses to start (reading nothing would leave a deployment that
/// relied on it with authentication silently off — the very problem the
/// rename fixed).
const LEGACY_AUTH_SECRET_ENV_VAR: &str = "NANOCACHED_SECRET";

fn read_auth_secret() -> io::Result<Option<Bytes>> {
    // Either name set to a value that is not UTF-8 is refused, not
    // skipped: `read_auth_secret_from`'s `None` for it would fall through
    // to "no secret" (see `infra::read_env_secret`).
    for name in [AUTH_SECRET_ENV_VAR, LEGACY_AUTH_SECRET_ENV_VAR] {
        infra::read_env_secret(name)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
    }
    read_auth_secret_from(|name| std::env::var(name).ok())
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))
}

fn read_auth_secret_from(var: impl Fn(&str) -> Option<String>) -> Result<Option<Bytes>, String> {
    let non_empty = |value: String| (!value.is_empty()).then_some(value);
    let legacy_set = var(LEGACY_AUTH_SECRET_ENV_VAR)
        .and_then(non_empty)
        .is_some();
    if let Some(secret) = var(AUTH_SECRET_ENV_VAR).and_then(non_empty) {
        if legacy_set {
            eprintln!(
                "WARN {LEGACY_AUTH_SECRET_ENV_VAR} is set and ignored; {AUTH_SECRET_ENV_VAR} is used"
            );
        }
        return Ok(Some(Bytes::from(secret)));
    }
    if legacy_set {
        return Err(format!(
            "{LEGACY_AUTH_SECRET_ENV_VAR} is no longer read; set {AUTH_SECRET_ENV_VAR} to the same \
             value (the name node and discovery use). Refusing to start rather than run without \
             authentication"
        ));
    }
    Ok(None)
}

// ─── HRW ring (independent re-implementation, see module docs) ───────

fn fnv1a(bytes: &[u8]) -> u64 {
    fnv1a_continue(0xcbf29ce484222325, bytes)
}

fn fnv1a_continue(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn fmix64(mut hash: u64) -> u64 {
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51afd7ed558ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ceb9fe1a85ec53);
    hash ^= hash >> 33;
    hash
}

/// The hash state after a namespace: what `key_hash` continues with the
/// key's own bytes. Computed once per frame and reused for every key of
/// an `m`/`o`, because hashing the whole namespace again per key made a
/// 1 MiB frame (512 KiB namespace, 174,000 keys) cost 230 CPU-seconds
/// on the connection's task, stalling every other client of the proxy.
/// The node's ring does the same (`KeyHasher`).
#[derive(Clone, Copy)]
struct NamespaceHash(u64);

impl NamespaceHash {
    /// The legacy form for the default namespace (`fnv1a(key)` continues
    /// from the offset basis), `fnv1a(be32(len(ns)) || ns)` otherwise.
    fn of(namespace: &[u8]) -> Self {
        if namespace.is_empty() {
            return Self(0xcbf29ce484222325);
        }
        let length = u32::try_from(namespace.len())
            .expect("a namespace is bounded by the request-size limit")
            .to_be_bytes();
        Self(fnv1a_continue(fnv1a(&length), namespace))
    }

    fn key(self, key: &[u8]) -> u64 {
        fnv1a_continue(self.0, key)
    }
}

/// The canonical key-side hash (issue #105): the legacy form for the
/// default namespace, `fnv1a(be32(len(ns)) || ns || key)` otherwise. The
/// one-shot form, which the tests check the per-frame form against.
#[cfg(test)]
fn key_hash(namespace: &[u8], key: &[u8]) -> u64 {
    NamespaceHash::of(namespace).key(key)
}

/// One fetched roster: the cluster members (name, addr) and discovery's
/// replication factor, plus the members' precomputed name hashes.
struct RingView {
    nodes: Vec<(String, String)>,
    node_hashes: Vec<u64>,
    /// Per node, the index of the first node with the same address — the
    /// identity batch grouping uses (`AddrGroups`), so two names sharing
    /// an address still land in one backend sub-frame.
    addr_slot: Vec<usize>,
    replication: usize,
}

impl RingView {
    /// How many distinct backend addresses the ring has: the most primaries
    /// any one batch can spread over, and so the most `M` replies a batched
    /// read can be answered with (`request_cost`).
    fn distinct_addresses(&self) -> usize {
        self.addr_slot
            .iter()
            .enumerate()
            .filter(|&(index, &slot)| index == slot)
            .count()
    }

    fn new(nodes: Vec<(String, String)>, replication: usize) -> Self {
        let node_hashes = nodes
            .iter()
            .map(|(name, _)| fnv1a(name.as_bytes()))
            .collect();
        let mut first_with_addr: HashMap<&str, usize> = HashMap::new();
        let addr_slot = nodes
            .iter()
            .enumerate()
            .map(|(index, (_, addr))| *first_with_addr.entry(addr.as_str()).or_insert(index))
            .collect();
        Self {
            nodes,
            node_hashes,
            addr_slot,
            replication,
        }
    }

    /// Whether `a` outranks `b` in the one total order every
    /// implementation uses: descending score, ties to the
    /// lexicographically smaller name. Entries are `(score, node index)`.
    fn outranks(&self, a: (u64, usize), b: (u64, usize)) -> bool {
        a.0 > b.0 || (a.0 == b.0 && self.nodes[a.1].0 < self.nodes[b.1].0)
    }

    /// Fills `top` with the key's top-`limit` owners as `(score, node
    /// index)`, best first — `limit` capped at the replication factor and
    /// the roster size, so `0` replication or an empty roster leave it
    /// empty. Each member's score is computed once, and only the `limit`
    /// best are ever kept (no per-key sort of the whole roster, no
    /// per-key allocation once `top` has grown): a large `m`/`o` frame
    /// calls this once per key, on a tokio worker, so the old sort-everything
    /// `owners` was O(N log N) per key — hundreds of thousands of times.
    /// `top` is caller-owned scratch so a loop reuses one buffer, and
    /// `namespace` is hashed once by the caller (`NamespaceHash::of`) so
    /// a loop over a frame's keys never re-hashes it.
    fn rank_owners(
        &self,
        namespace: NamespaceHash,
        key: &[u8],
        limit: usize,
        top: &mut Vec<(u64, usize)>,
    ) {
        top.clear();
        let limit = limit.min(self.replication).min(self.nodes.len());
        if limit == 0 {
            return;
        }
        let key_hash = namespace.key(key);
        let scores = self
            .node_hashes
            .iter()
            .enumerate()
            .map(|(index, node_hash)| (fmix64(node_hash ^ key_hash), index));

        // A large replication factor makes the insertion below O(N * R);
        // past a handful, sorting everything is the cheaper shape (and
        // it is the degenerate configuration anyway).
        if limit > 8 {
            top.extend(scores);
            top.sort_unstable_by(|a, b| {
                if self.outranks(*a, *b) {
                    std::cmp::Ordering::Less
                } else if self.outranks(*b, *a) {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Equal
                }
            });
            top.truncate(limit);
            return;
        }

        for candidate in scores {
            if top.len() == limit && !self.outranks(candidate, top[limit - 1]) {
                continue;
            }
            let position = top.partition_point(|&held| self.outranks(held, candidate));
            if top.len() == limit {
                top.pop();
            }
            top.insert(position, candidate);
        }
    }

    /// The key's owner *addresses*, primary first — top-R by the same
    /// total order every implementation uses (see `outranks`).
    fn owners(&self, namespace: &[u8], key: &[u8]) -> Vec<String> {
        let mut top = Vec::new();
        self.rank_owners(
            NamespaceHash::of(namespace),
            key,
            self.replication,
            &mut top,
        );
        top.into_iter()
            .map(|(_, index)| self.nodes[index].1.clone())
            .collect()
    }

    /// Whether `other` describes the same cluster: the same members in
    /// the same order and the same replication factor. Everything else
    /// in a `RingView` is derived from these.
    fn same_roster(&self, other: &RingView) -> bool {
        self.replication == other.replication && self.nodes == other.nodes
    }

    /// Every member address — `c`/`F`'s fan-out set.
    fn all_addresses(&self) -> Vec<String> {
        self.nodes.iter().map(|(_, addr)| addr.clone()).collect()
    }
}

/// Groups a batch's items by the backend address that must receive them,
/// in first-appearance order, without cloning an address per item or
/// string-comparing against every earlier group: items are filed by node
/// index and the address `String` is cloned once per *group*
/// (`into_named`). A large `m`/`o` frame files hundreds of thousands of
/// keys through this on a tokio worker.
struct AddrGroups<'r, T> {
    ring: &'r RingView,
    /// By `RingView::addr_slot`: where that address's group lives in
    /// `groups`, or `usize::MAX`.
    slot_of: Vec<usize>,
    /// `(addr_slot index, items)` per group.
    groups: Vec<(usize, T)>,
}

impl<'r, T: Default> AddrGroups<'r, T> {
    fn new(ring: &'r RingView) -> Self {
        Self {
            ring,
            slot_of: vec![usize::MAX; ring.nodes.len()],
            groups: Vec::new(),
        }
    }

    /// The group for `node`'s address, created on first use.
    fn group_for(&mut self, node: usize) -> &mut T {
        let canonical = self.ring.addr_slot[node];
        let slot = &mut self.slot_of[canonical];
        if *slot == usize::MAX {
            *slot = self.groups.len();
            self.groups.push((canonical, T::default()));
        }
        &mut self.groups[*slot].1
    }

    fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// The groups with their addresses, in first-appearance order.
    fn into_named(self) -> Vec<(String, T)> {
        self.groups
            .into_iter()
            .map(|(node, items)| (self.ring.nodes[node].1.clone(), items))
            .collect()
    }
}

// ─── args ────────────────────────────────────────────────────────────

struct Args {
    host: String,
    port: u16,
    discovery: Vec<String>,
    max_connections: usize,
    /// Issue #520: `--max-connections-per-ip`. `None` until the flag is
    /// seen; resolved by `connection_limits` to
    /// `min(default, max_connections)` — keeping the raw `Option` until
    /// then is what lets an explicit value be validated against
    /// `--max-connections` regardless of flag order, while an implicit
    /// default silently shrinks to fit a lowered total instead of
    /// failing (the node's own shape, issue #126).
    max_connections_per_ip: Option<usize>,
    /// `--max-in-flight-bytes`: the proxy-wide in-flight byte budget
    /// (`DEFAULT_MAX_IN_FLIGHT_BYTES`).
    max_in_flight_bytes: usize,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    tls_ca: Option<String>,
    /// Issue #124: port for /metrics + /healthz + /readyz on `host`;
    /// `None` = no operations endpoint.
    metrics_port: Option<u16>,
    /// Issue #124: how long a drain (SIGTERM/SIGINT) waits for open
    /// client connections to finish their in-flight requests before the
    /// process exits anyway. Must fit inside the orchestrator's kill
    /// grace (ECS `stopTimeout`, k8s `terminationGracePeriodSeconds`).
    drain_timeout: Duration,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8358,
            discovery: Vec::new(),
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_connections_per_ip: None,
            max_in_flight_bytes: DEFAULT_MAX_IN_FLIGHT_BYTES,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            metrics_port: None,
            drain_timeout: Duration::from_secs(25),
        }
    }
}

enum ArgsError {
    Help(String),
    Invalid(String),
}

impl From<String> for ArgsError {
    fn from(message: String) -> Self {
        ArgsError::Invalid(message)
    }
}

fn usage() -> String {
    "usage: nanocached-proxy --discovery <host:port>[,<host:port>...] \
     [--host <host>] [--port <port>] [--max-connections <n>] \
     [--max-connections-per-ip <n>] [--max-in-flight-bytes <bytes>] \
     [--tls-cert <pem> --tls-key <pem>] [--tls-ca <pem>] [--metrics-port <port>]\n\
     [--drain-timeout <secs>]\n\
     A source IP may hold 1/4 of --max-in-flight-bytes; that share decides how many large batched \
     reads (m, or y with G) one address runs at once.\n\
     The shared auth secret is read from NANOCACHED_AUTH_SECRET."
        .to_string()
}

fn parse_args_from(mut raw: impl Iterator<Item = String>) -> Result<Args, ArgsError> {
    let mut args = Args::default();

    while let Some(flag) = raw.next() {
        let mut value = || raw.next().ok_or_else(|| format!("{flag} requires a value"));

        match flag.as_str() {
            "--host" => args.host = value()?,
            "--port" => {
                args.port = value()?
                    .parse()
                    .map_err(|_| "--port must be a number between 0 and 65535".to_string())?;
            }
            "--discovery" => {
                args.discovery = value()?
                    .split(',')
                    .map(|address| address.trim().to_string())
                    .filter(|address| !address.is_empty())
                    .collect();
            }
            "--max-connections" => {
                let parsed: usize = value()?
                    .parse()
                    .map_err(|_| "--max-connections must be a number".to_string())?;
                if parsed == 0 {
                    return Err("--max-connections must be at least 1".to_string().into());
                }
                if parsed > MAX_SEMAPHORE_PERMITS {
                    return Err(format!(
                        "--max-connections must be at most {MAX_SEMAPHORE_PERMITS}"
                    )
                    .into());
                }
                args.max_connections = parsed;
            }
            "--max-connections-per-ip" => {
                let parsed: usize = value()?
                    .parse()
                    .map_err(|_| "--max-connections-per-ip must be a number".to_string())?;
                if parsed == 0 {
                    return Err("--max-connections-per-ip must be at least 1"
                        .to_string()
                        .into());
                }
                args.max_connections_per_ip = Some(parsed);
            }
            "--max-in-flight-bytes" => {
                let parsed: usize = value()?
                    .parse()
                    .map_err(|_| "--max-in-flight-bytes must be a number of bytes".to_string())?;
                if parsed < MIN_MAX_IN_FLIGHT_BYTES {
                    return Err(format!(
                        "--max-in-flight-bytes must be at least {MIN_MAX_IN_FLIGHT_BYTES} \
                         (one request-sized frame)"
                    )
                    .into());
                }
                if parsed > MAX_SEMAPHORE_PERMITS {
                    return Err(format!(
                        "--max-in-flight-bytes must be at most {MAX_SEMAPHORE_PERMITS}"
                    )
                    .into());
                }
                args.max_in_flight_bytes = parsed;
            }
            "--tls-cert" => args.tls_cert = Some(value()?),
            "--tls-key" => args.tls_key = Some(value()?),
            "--tls-ca" => args.tls_ca = Some(value()?),
            "--metrics-port" => {
                args.metrics_port = Some(value()?.parse().map_err(|_| {
                    "--metrics-port must be a number between 0 and 65535".to_string()
                })?);
            }
            "--drain-timeout" => {
                let secs: u64 = value()?
                    .parse()
                    .map_err(|_| "--drain-timeout must be a number of seconds".to_string())?;
                args.drain_timeout = Duration::from_secs(secs);
            }
            "-h" | "--help" => return Err(ArgsError::Help(usage())),
            unknown => return Err(format!("unknown flag: {unknown}\n{}", usage()).into()),
        }
    }

    if args.discovery.is_empty() {
        return Err(
            "--discovery is required (the proxy routes by the cluster's roster)"
                .to_string()
                .into(),
        );
    }
    for address in &args.discovery {
        infra::check_host_port(address)
            .map_err(|why| format!("invalid --discovery address {why}"))?;
    }
    if args.tls_cert.is_some() != args.tls_key.is_some() {
        return Err("--tls-cert and --tls-key must be set together"
            .to_string()
            .into());
    }
    // Issue #520 (the node's #126 rule): an explicit per-IP cap above the
    // total is a misconfiguration (it could never bind); the implicit
    // default instead shrinks to fit a lowered total. Checked here, after
    // the loop, so the two flags may appear in either order.
    if let Some(per_ip) = args.max_connections_per_ip
        && per_ip > args.max_connections
    {
        return Err(format!(
            "--max-connections-per-ip ({per_ip}) must not exceed --max-connections ({})",
            args.max_connections
        )
        .into());
    }

    Ok(args)
}

/// The two accepted-connection caps, resolved from `--max-connections` /
/// `--max-connections-per-ip` (issue #520) and threaded to the global
/// semaphore and the per-IP reservation in `serve`.
#[derive(Clone, Copy)]
struct ConnectionLimits {
    max_connections: usize,
    max_connections_per_ip: usize,
    /// `--max-in-flight-bytes`: the proxy-wide in-flight byte budget
    /// every client connection draws on (see `CLIENT_IN_FLIGHT_BYTES`
    /// for the per-connection one).
    max_in_flight_bytes: usize,
    /// The part of `max_in_flight_bytes` one source IP may hold
    /// (`IP_IN_FLIGHT_SHARE_DIVISOR`).
    max_in_flight_bytes_per_ip: usize,
    /// How long a request waits for in-flight bytes (`ADMISSION_WAIT`).
    admission_wait: Duration,
}

/// An unset per-IP cap follows a lowered total down (a 100-connection
/// proxy shouldn't keep a 256 per-IP default that could never bind); an
/// explicit value was already validated by `parse_args_from` to not
/// exceed the total.
fn connection_limits(args: &Args) -> ConnectionLimits {
    ConnectionLimits {
        max_connections: args.max_connections,
        max_connections_per_ip: args
            .max_connections_per_ip
            .unwrap_or_else(|| DEFAULT_MAX_CONNECTIONS_PER_IP.min(args.max_connections)),
        max_in_flight_bytes: args.max_in_flight_bytes,
        max_in_flight_bytes_per_ip: ip_in_flight_share(args.max_in_flight_bytes),
        admission_wait: ADMISSION_WAIT,
    }
}

/// One source IP's share of a proxy-wide in-flight budget of `total`
/// bytes.
fn ip_in_flight_share(total: usize) -> usize {
    (total / IP_IN_FLIGHT_SHARE_DIVISOR).max(1)
}

// ─── TLS plumbing ───────────────────────────────────────────────────

use nanocached::infra::{self, MaybeTls, load_tls_acceptor, load_tls_connector};
use tokio_rustls::{TlsAcceptor, TlsConnector};

type ServerStream = infra::MaybeTls<TcpStream, tokio_rustls::server::TlsStream<TcpStream>>;
type UpstreamStream = infra::MaybeTls<TcpStream, tokio_rustls::client::TlsStream<TcpStream>>;

/// What `force_refresh` hands the refresher: completed (by sending `()`)
/// once a roster fetch that began after the nudge succeeded.
type RefreshWaiter = oneshot::Sender<()>;

/// Everything the per-connection tasks need, shared once.
struct ProxyContext {
    secret: Option<Bytes>,
    tls_connector: Option<TlsConnector>,
    /// The latest fetched roster; `None` until the first successful
    /// fetch (connections arriving before that answer `B` — the same
    /// "not ready yet, retry" clients already handle from discovery).
    ring: watch::Receiver<Option<Arc<RingView>>>,
    /// Nudges the refresher for a prompt re-fetch (a `W` was seen or a
    /// clear fan-out failed) instead of waiting out the interval. Carries
    /// a `RefreshWaiter` that the refresher completes once a fetch that
    /// started after the nudge has landed — see `force_refresh`.
    refresh_now: mpsc::Sender<RefreshWaiter>,
    /// Issue #110: the proxy-wide shared backend connections — one
    /// tagged, pipelined connection per node, multiplexing every client
    /// connection's traffic. This is what collapses the node-side
    /// connection count from "client connections × nodes" to "one per
    /// node per proxy". `Arc`-wrapped so the roster refresher (issue
    /// #220: pruning stale addresses on each fresh `RingView`) can hold
    /// the same instance independently of this context.
    backends: Arc<SharedBackends>,
    /// Issue #124: flips to `true` when a drain begins (SIGTERM/SIGINT).
    /// Connection readers stop taking new requests (writers still
    /// deliver what is in flight), the accept loop stops, `/readyz`
    /// answers 503, and the refresher deregisters from discovery.
    drain: watch::Receiver<bool>,
    /// Issue #124: requests dispatched (any op), for the metrics
    /// endpoint's rate signal.
    requests_total: std::sync::atomic::AtomicU64,
    /// Issue #124: requests that ended in the fatal `E` path (upstream
    /// failure that survived the retry) — the error-rate signal.
    upstream_failures_total: std::sync::atomic::AtomicU64,
    /// Replica legs of a write a node refused (`W`) or rejected (`E`).
    /// The primary's answer decided the request, so the client saw
    /// success, but that replica holds no copy, or a stale one, until the
    /// next write — the one trace a stale owner after a membership
    /// change leaves on the proxy.
    replica_refusals_total: std::sync::atomic::AtomicU64,
}

// ─── shared line/frame helpers ───────────────────────────────────────

/// One header line (no newline) off `stream`, through the shared bounded
/// reader: at most `MAX_REQUEST_SIZE` bytes, and `UPSTREAM_IO_TIMEOUT` for
/// the whole line. Whatever a read pulled in past the newline stays in `buf`
/// for `read_exact_into` and the next line.
async fn read_line<S: AsyncRead + Unpin>(stream: &mut S, buf: &mut BytesMut) -> io::Result<String> {
    read_line_up_to(stream, buf, MAX_REQUEST_SIZE).await
}

/// `read_line` with the cap given: a reply header that lists a token per key
/// outgrows the request bound (`MAX_MULTI_REPLY_HEADER_BYTES`).
async fn read_line_up_to<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
    limit: usize,
) -> io::Result<String> {
    let mut line = Vec::new();
    infra::read_line_bounded(
        &mut infra::CarryReader::new(stream, buf),
        limit,
        Instant::now() + UPSTREAM_IO_TIMEOUT,
        &mut line,
    )
    .await?;
    line.pop(); // the newline
    String::from_utf8(line)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 header"))
}

async fn read_exact_into<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
    length: usize,
) -> io::Result<()> {
    while buf.len() < length {
        let mut chunk = [0u8; 4096];
        let bytes_read = stream.read(&mut chunk).await?;
        if bytes_read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed mid-frame",
            ));
        }
        buf.extend_from_slice(&chunk[..bytes_read]);
    }
    Ok(())
}

// ─── discovery client ────────────────────────────────────────────────

/// Fetches `L` from the discovery replicas in their configured order, as
/// the SDKs and nodes do: a replica's roster is adopted only once every
/// replica listed before it has failed (a `B` for its startup grace, an
/// empty roster, a connect or read failure), or has gone unanswered for
/// `ROSTER_PREFERENCE_WINDOW`. `Err` only once every replica has failed.
///
/// Issue #409: every replica is still dialed at once (`first_ok_in_order`)
/// rather than tried one at a time. A `for` loop here meant a black-holed
/// first replica cost a full `UPSTREAM_IO_TIMEOUT` on every refresh cycle
/// (`run_refresher`'s `REFRESH_INTERVAL` tick and every `force_refresh`)
/// before the next replica was even dialed, delaying `/readyz` and
/// `force_refresh` convergence behind it; now it costs the window.
///
/// Issue #2048: the fastest roster used to win outright. Replicas that
/// briefly disagree (one has dropped a node the other still lists) then
/// gave the proxy whichever ring answered first on each refresh, so it
/// could flip between them, where every SDK keeps to its first replica.
async fn fetch_roster(
    context_discovery: &[String],
    secret: &Option<Bytes>,
    tls_connector: &Option<TlsConnector>,
) -> io::Result<Arc<RingView>> {
    if context_discovery.is_empty() {
        return Err(io::Error::other("no discovery replicas configured"));
    }

    let futs: Vec<RaceFuture<'_, Arc<RingView>>> = context_discovery
        .iter()
        .map(|addr| {
            let fut = async move {
                match timeout(
                    UPSTREAM_IO_TIMEOUT,
                    fetch_roster_from(addr, secret, tls_connector),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("L fetch from {addr} timed out"),
                    )),
                }
            };
            Box::pin(fut) as RaceFuture<'_, Arc<RingView>>
        })
        .collect();

    first_ok_in_order(futs, ROSTER_PREFERENCE_WINDOW).await
}

async fn fetch_roster_from(
    addr: &str,
    secret: &Option<Bytes>,
    tls_connector: &Option<TlsConnector>,
) -> io::Result<Arc<RingView>> {
    let mut stream = connect_upstream(addr, tls_connector).await?;
    let mut buf = BytesMut::new();

    if let Some(secret) = secret {
        let mut auth = format!("A {}\n", secret.len()).into_bytes();
        auth.extend_from_slice(secret);
        stream.write_all(&auth).await?;
        let ack = read_line(&mut stream, &mut buf).await?;
        if !ack.starts_with("Od") && !ack.starts_with("On") {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("discovery at {addr} rejected authentication: {ack:?}"),
            ));
        }
    }

    stream.write_all(b"L\n").await?;
    let header = read_line(&mut stream, &mut buf).await?;

    if header == "B" {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("discovery at {addr} is in its startup grace"),
        ));
    }

    let bad_header = || io::Error::new(io::ErrorKind::InvalidData, "bad L header");
    let mut parts = header.strip_prefix("N ").ok_or_else(bad_header)?.split(' ');
    let count: usize = parts
        .next()
        .and_then(|c| c.parse().ok())
        .ok_or_else(bad_header)?;
    let replication: usize = parts
        .next()
        .and_then(|r| r.parse().ok())
        .ok_or_else(bad_header)?;
    // Issue #1856: the node's `read_roster` rejects extra fields and a
    // replication factor outside 1..=MAX_ROSTER_ENTRIES; so does this.
    if parts.next().is_some() {
        return Err(bad_header());
    }

    if count > MAX_ROSTER_ENTRIES || !(1..=MAX_ROSTER_ENTRIES).contains(&replication) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "L header out of bounds",
        ));
    }
    // A replica with no node registered (a fresh process, or one the
    // nodes stopped heartbeating to) answers `N 0 R`. Like `B` it has no
    // roster to give yet, so it is a failed fetch: `fetch_roster` then moves
    // on to the replicas that do, instead of the first-listed empty one
    // winning every refresh and emptying the ring.
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("discovery at {addr} has no node registered"),
        ));
    }

    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        let entry_header = read_line(&mut stream, &mut buf).await?;
        let mut parts = entry_header.split(' ');
        let bad_entry = || io::Error::new(io::ErrorKind::InvalidData, "bad L entry header");
        let name_length: usize = parts
            .next()
            .and_then(|p| p.parse().ok())
            .ok_or_else(bad_entry)?;
        let addr_length: usize = parts
            .next()
            .and_then(|p| p.parse().ok())
            .ok_or_else(bad_entry)?;
        if parts.next().is_some() {
            return Err(bad_entry());
        }
        if name_length > MAX_NAME_OR_ADDR_LENGTH || addr_length > MAX_NAME_OR_ADDR_LENGTH {
            return Err(bad_entry());
        }
        // +1: discovery writes a trailing '\n' after each entry body. If it
        // is not there the lengths and the body disagree, and every later
        // entry would be cut from a shifted offset (issue #1856).
        read_exact_into(&mut stream, &mut buf, name_length + addr_length + 1).await?;
        let entry = buf.split_to(name_length + addr_length + 1);
        if entry[name_length + addr_length] != b'\n' {
            return Err(bad_entry());
        }
        let name = String::from_utf8_lossy(&entry[..name_length]).into_owned();
        let node_addr =
            String::from_utf8_lossy(&entry[name_length..name_length + addr_length]).into_owned();
        nodes.push((name, node_addr));
    }

    Ok(Arc::new(RingView::new(nodes, replication)))
}

async fn connect_upstream(
    addr: &str,
    tls_connector: &Option<TlsConnector>,
) -> io::Result<UpstreamStream> {
    let stream = TcpStream::connect(addr).await?;
    let _ = stream.set_nodelay(true);
    match tls_connector {
        None => Ok(MaybeTls::Plain(stream)),
        Some(connector) => {
            let server_name = infra::server_name_from_addr(addr)?;
            let tls = connector.connect(server_name, stream).await?;
            Ok(MaybeTls::Tls(Box::new(tls)))
        }
    }
}

/// One `Y` announce to one discovery replica (issue #122): the declared
/// port composes with this connection's source IP on the discovery side,
/// exactly like a node's `J`/`P` (same NAT caveat).
async fn announce_to(
    addr: &str,
    secret: &Option<Bytes>,
    tls_connector: &Option<TlsConnector>,
    identity: &ProxyIdentity,
    port: u16,
) -> io::Result<()> {
    timeout(UPSTREAM_IO_TIMEOUT, async {
        let mut stream = connect_upstream(addr, tls_connector).await?;
        let mut buf = BytesMut::new();

        if let Some(secret) = secret {
            let mut auth = format!("A {}\n", secret.len()).into_bytes();
            auth.extend_from_slice(secret);
            stream.write_all(&auth).await?;
            let ack = read_line(&mut stream, &mut buf).await?;
            if !ack.starts_with("Od") && !ack.starts_with("On") {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("discovery at {addr} rejected authentication: {ack:?}"),
                ));
            }
        }

        let mut frame = format!(
            "Y {} {port} {}\n",
            identity.name.len(),
            identity.token.len()
        )
        .into_bytes();
        frame.extend_from_slice(identity.name.as_bytes());
        frame.extend_from_slice(identity.token.as_bytes());
        stream.write_all(&frame).await?;

        let ack = read_line(&mut stream, &mut buf).await?;
        if ack != "R" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("discovery at {addr} rejected the proxy announce: {ack:?}"),
            ));
        }
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "proxy announce timed out"))?
}

/// The background roster refresher: one fetch at startup, then again
/// every `REFRESH_INTERVAL` or whenever something sends on `refresh_rx`
/// (a `W`, a failed fan-out). Failures keep the last good view.
/// `run_refresher`'s inputs, bundled (clippy's argument-count lint).
struct RefresherConfig {
    discovery: Vec<String>,
    secret: Option<Bytes>,
    tls_connector: Option<TlsConnector>,
    announce: Option<(ProxyIdentity, u16)>,
    /// Issue #124: when this flips, the refresher deregisters (`Z`) from
    /// every replica and exits — running the deregistration in the same
    /// task that sends announces is what guarantees no `Y` follows the
    /// `Z` and quietly re-registers a draining proxy.
    drain: watch::Receiver<bool>,
    /// One source IP's in-flight byte share (`ip_in_flight_share`), what
    /// `batch_read_share_warning` compares a batched read's worst-case
    /// charge to.
    ip_in_flight_share: usize,
}

/// Appended to a backend failure when this proxy dials in plaintext and the
/// peer closed the connection before answering the first frame: that is what
/// a TLS-only discovery server or node does to a plaintext request, and the
/// proxy has no other way to tell. The start-up warning covers a proxy that
/// was launched half-configured; this covers one whose cluster moved to TLS
/// under it, and names the flag either way.
fn plaintext_hint(tls_connector: &Option<TlsConnector>, error: &io::Error) -> &'static str {
    if tls_connector.is_none() && error.kind() == io::ErrorKind::UnexpectedEof {
        " (sent in plaintext; a peer that requires TLS closes the connection like this — is --tls-ca missing?)"
    } else {
        ""
    }
}

/// The `WARN` line a failed roster refresh logs: the error, plus the
/// plaintext hint when the failure looks like a TLS-only peer hanging up
/// on a plaintext dial. One function so the hint cannot be dropped from
/// the log line without a test noticing.
fn roster_refresh_warning(tls_connector: &Option<TlsConnector>, error: &io::Error) -> String {
    format!(
        "WARN roster refresh failed: {error}{}",
        plaintext_hint(tls_connector, error)
    )
}

/// The start-up warning for a half-configured TLS setup, or `None` when
/// both sides or neither side is configured. Client-side and backend-side
/// TLS are independent (the proxy is dialled by applications *and* dials
/// discovery and every node, carrying the shared secret both ways), and
/// a proxy with no `--tls-ca` against a TLS-only cluster looks fine to its
/// clients and never obtains a roster.
fn half_tls_warning(client_tls: bool, backend_tls: bool) -> Option<&'static str> {
    match (client_tls, backend_tls) {
        (true, false) => Some(
            "nanocached-proxy: WARN TLS is enabled for client connections only (no --tls-ca): \
             connections to discovery and to every node — and the shared secret they carry — \
             go out in plaintext",
        ),
        (false, true) => Some(
            "nanocached-proxy: WARN TLS is enabled for backend connections only \
             (no --tls-cert/--tls-key): client traffic — and the shared secret — arrives in plaintext",
        ),
        _ => None,
    }
}

/// The startup-time warning for a cluster so large that one batched read
/// (`m`, or `y` with `G`), charged at its worst case of
/// `MAX_MULTI_REPLY_VALUE_BYTES` for every primary it reaches
/// (`request_cost`), leaves room in a source IP's share for no second one:
/// clients behind one address, a NAT or a load balancer then run such reads
/// one at a time. `None` while two fit (or the ring is empty).
fn batch_read_share_warning(primaries: usize, ip_share: usize) -> Option<String> {
    let cost = primaries.checked_mul(MAX_MULTI_REPLY_VALUE_BYTES)?;
    if cost == 0 || ip_share / cost >= 2 {
        return None;
    }
    const MIB: usize = 1024 * 1024;
    Some(format!(
        "WARN a batched read of {} or more keys on {primaries} nodes is charged {} MiB of \
         in-flight bytes against a source IP's share of {} MiB (1/{IP_IN_FLIGHT_SHARE_DIVISOR} \
         of --max-in-flight-bytes), so clients behind one address run such reads one at a \
         time; --max-in-flight-bytes {} allows two at once (the proxy's memory limit has to \
         grow with it)",
        cost / MAX_REQUEST_SIZE,
        cost / MIB,
        ip_share / MIB,
        cost.saturating_mul(2)
            .saturating_mul(IP_IN_FLIGHT_SHARE_DIVISOR),
    ))
}

async fn run_refresher(
    config: RefresherConfig,
    ring_tx: watch::Sender<Option<Arc<RingView>>>,
    mut refresh_rx: mpsc::Receiver<RefreshWaiter>,
    backends: Arc<SharedBackends>,
) {
    let RefresherConfig {
        discovery,
        secret,
        tls_connector,
        announce,
        mut drain,
        ip_in_flight_share,
    } = config;
    // Said once, the first time the roster is that large.
    let mut warned_about_batch_share = false;

    // `force_refresh` callers waiting on the next successful fetch. Kept
    // across a failed fetch (the old wait was for "the view changes", which
    // a failed fetch never did, so a caller still got the next periodic
    // refresh's chance), and dropped when the caller gives up.
    let mut waiters: Vec<RefreshWaiter> = Vec::new();

    loop {
        if *drain.borrow() {
            break;
        }

        match fetch_roster(&discovery, &secret, &tls_connector).await {
            Ok(ring) => {
                // Issue #220: prune `slots`/`dial_failures` against the
                // fresh view right here, where the new roster is known —
                // an address that dropped off the ring stops accumulating
                // map entries from this point on.
                backends.prune(&ring);
                if !warned_about_batch_share
                    && let Some(warning) =
                        batch_read_share_warning(ring.distinct_addresses(), ip_in_flight_share)
                {
                    warned_about_batch_share = true;
                    eprintln!("{warning}");
                }
                // An identical roster is not republished: `send` would
                // wake every `ring` subscriber for nothing.
                ring_tx.send_if_modified(|current| {
                    if current.as_ref().is_some_and(|held| held.same_roster(&ring)) {
                        false
                    } else {
                        #[cfg(test)]
                        if let Some(key) = observed_key() {
                            record(Observed::Ring {
                                owners: ring.owners(b"", &key),
                            });
                        }
                        *current = Some(ring);
                        true
                    }
                });
                for waiter in waiters.drain(..) {
                    let _ = waiter.send(());
                }
            }
            Err(error) => {
                eprintln!("{}", roster_refresh_warning(&tls_connector, &error));
                waiters.retain(|waiter| !waiter.is_closed());
            }
        }
        let fetched_at = tokio::time::Instant::now();

        // Issue #122: (re-)announce this proxy on the same cadence, to
        // every replica — each keeps its own proxy map (they don't
        // gossip), and re-announcing is what keeps the entry alive past
        // the liveness timeout. Failures only warn: an unreachable
        // replica can't take the proxy down, it just won't list it.
        // Checked against the drain flag before sending, so a drain
        // already in progress at the start of a cycle can't re-register
        // this proxy. Fanned out concurrently (like every other
        // multi-replica path here) rather than serially, so one slow or
        // unreachable replica can't stretch a cycle to the sum of all
        // replicas' round-trips.
        //
        // The fan-out is polled by the wait below rather than awaited on
        // its own: it only ends when the slowest replica has answered or
        // timed out, so with one replica black-holed it kept the refresher
        // from reading `refresh_rx` for up to `UPSTREAM_IO_TIMEOUT` of
        // every cycle, and a `W`'s forced refresh waited for it. An
        // announce still running when the cycle ends is dropped with the
        // cycle (the next one sends it again), so none is left to land
        // after the deregistration below.
        let mut announce_done = true;
        let mut announcing: Pin<Box<dyn Future<Output = ()> + Send + '_>> =
            Box::pin(std::future::ready(()));
        if let Some((identity, port)) = &announce
            && !*drain.borrow()
        {
            // Bind shared references once so each `async move` future
            // captures a Copy of the reference, not the owned value.
            let (secret_ref, tls_ref, port_val) = (&secret, &tls_connector, *port);
            let futs: Vec<Pin<Box<dyn Future<Output = ()> + Send>>> = discovery
                .iter()
                .map(|addr| {
                    Box::pin(async move {
                        if let Err(error) =
                            announce_to(addr, secret_ref, tls_ref, identity, port_val).await
                        {
                            eprintln!(
                                "WARN proxy announce to {addr} failed: {error}{}",
                                plaintext_hint(tls_ref, &error)
                            );
                        }
                    }) as Pin<Box<dyn Future<Output = ()> + Send>>
                })
                .collect();
            announcing = Box::pin(async move {
                join_all(futs).await;
            });
            announce_done = false;
        }

        let refresh_sleep = sleep(REFRESH_INTERVAL);
        tokio::pin!(refresh_sleep);
        let nudged = loop {
            tokio::select! {
                _ = &mut refresh_sleep => break false,
                () = drained(&mut drain) => break false,
                received = refresh_rx.recv() => match received {
                    None => return,
                    Some(waiter) => {
                        waiters.push(waiter);
                        break true;
                    }
                },
                () = &mut announcing, if !announce_done => announce_done = true,
            }
        };
        if nudged {
            // Coalesce a burst of W-triggered nudges into one fetch, and
            // hold it to `MIN_FORCED_REFRESH_INTERVAL` after the last one
            // — a nudge arriving later than that is served at once.
            //
            // The announce goes on in the meantime: a burst of nudges
            // (a node mid-handoff) must not keep a healthy replica from
            // ever hearing from this proxy. Whatever is still pending when
            // the wait ends is dropped with the cycle.
            let floor = tokio::time::sleep_until(fetched_at + MIN_FORCED_REFRESH_INTERVAL);
            tokio::pin!(floor);
            loop {
                tokio::select! {
                    () = &mut floor => break,
                    () = drained(&mut drain) => break,
                    () = &mut announcing, if !announce_done => announce_done = true,
                }
            }
            while let Ok(waiter) = refresh_rx.try_recv() {
                waiters.push(waiter);
            }
        }
    }

    // Issue #124: leave `Q` immediately — a stopped proxy must not
    // linger there until the liveness timeout, where new clients would
    // keep dialing it. Fanned out concurrently so the shutdown's single
    // `UPSTREAM_IO_TIMEOUT` budget (see `run`) covers all replicas'
    // deregistrations in parallel rather than needing their sum, which
    // would let a slow replica eat the budget before the others' `Z`
    // frames go out.
    if let Some((identity, _)) = &announce {
        let (secret_ref, tls_ref) = (&secret, &tls_connector);
        let futs: Vec<Pin<Box<dyn Future<Output = ()> + Send>>> = discovery
            .iter()
            .map(|addr| {
                Box::pin(async move {
                    if let Err(error) = deregister_from(addr, secret_ref, tls_ref, identity).await {
                        eprintln!(
                            "WARN proxy deregister to {addr} failed: {error}{}",
                            plaintext_hint(tls_ref, &error)
                        );
                    }
                }) as Pin<Box<dyn Future<Output = ()> + Send>>
            })
            .collect();
        join_all(futs).await;
    }
}

/// One `Z` deregistration to one discovery replica (issue #124).
async fn deregister_from(
    addr: &str,
    secret: &Option<Bytes>,
    tls_connector: &Option<TlsConnector>,
    identity: &ProxyIdentity,
) -> io::Result<()> {
    timeout(UPSTREAM_IO_TIMEOUT, async {
        let mut stream = connect_upstream(addr, tls_connector).await?;
        let mut buf = BytesMut::new();

        if let Some(secret) = secret {
            let mut auth = format!("A {}\n", secret.len()).into_bytes();
            auth.extend_from_slice(secret);
            stream.write_all(&auth).await?;
            let ack = read_line(&mut stream, &mut buf).await?;
            if !ack.starts_with("Od") && !ack.starts_with("On") {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("discovery at {addr} rejected authentication: {ack:?}"),
                ));
            }
        }

        let mut frame =
            format!("Z {} {}\n", identity.name.len(), identity.token.len()).into_bytes();
        frame.extend_from_slice(identity.name.as_bytes());
        frame.extend_from_slice(identity.token.as_bytes());
        stream.write_all(&frame).await?;

        let ack = read_line(&mut stream, &mut buf).await?;
        if ack != "R" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("discovery at {addr} rejected the proxy deregister: {ack:?}"),
            ));
        }
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "proxy deregister timed out"))?
}

// ─── client frames ───────────────────────────────────────────────────

/// One parsed client request. The proxy fully parses (rather than
/// splicing bytes through) because routing needs the namespace and key,
/// and because backend frames are re-tagged with proxy-chosen tags.
#[derive(Debug, PartialEq)]
enum Request {
    Get {
        namespace: Bytes,
        key: Bytes,
    },
    Set {
        namespace: Bytes,
        key: Bytes,
        value: Bytes,
        ttl: Option<u64>,
    },
    Delete {
        namespace: Bytes,
        key: Bytes,
    },
    /// Issue #129: always namespaced on the wire (an empty `namespace`
    /// addresses the default one) — `INCR` has no pre-namespace legacy
    /// form, unlike `Get`/`Set`/`Delete`.
    Incr {
        namespace: Bytes,
        key: Bytes,
        delta: i64,
    },
    /// Issue #141: `k` (compare-and-set). Always namespaced, same
    /// reasoning as `Incr` — this op has no pre-namespace legacy form.
    CasSet {
        namespace: Bytes,
        key: Bytes,
        condition: CasCondition,
        value: Bytes,
        ttl: Option<u64>,
    },
    /// Issue #141: `x` (compare-and-delete). `condition` is always a
    /// digest here — the node rejects `A`/`P` for `x` as a fatal parse
    /// error (an absent- or present-only conditioned delete is already
    /// the plain, unconditional `d`), and this parser holds `x` to the
    /// same rule.
    CasDelete {
        namespace: Bytes,
        key: Bytes,
        expected_digest: [u8; 16],
    },
    /// Issue #824: `t` (refresh or remove a TTL in place, with an
    /// optional get). Always namespaced, same reasoning as `Incr`.
    /// `ttl` is `None` when the field was omitted, which asks the node to
    /// remove the TTL. Unlike `Incr`/CAS this is idempotent, so it is
    /// written like `Set`: to every owner, with a lost connection
    /// re-sent (see `finish_touch`).
    Touch {
        namespace: Bytes,
        key: Bytes,
        ttl: Option<u64>,
        get: bool,
    },
    Clear {
        namespace: Bytes,
    },
    ClearAll,
    /// Issues #128/#150: `m` (batched get). Always namespaced, same
    /// reasoning as `Incr`/CAS — no pre-namespace legacy form. See
    /// `dispatch_request`'s arm for the owner-grouping fan-out.
    MultiGet {
        namespace: Bytes,
        keys: Vec<Bytes>,
    },
    /// Issue #150: `o` (batched set). Always namespaced. One shared
    /// `ttl` for the whole batch, not per-key — see `Command::MultiSet`'s
    /// (`src/command.rs`) doc comment for why. See `dispatch_request`'s
    /// arm for the by-owner-address fan-out (unlike `MultiGet`'s
    /// by-primary grouping, since a write must reach every owner).
    MultiSet {
        namespace: Bytes,
        keys: Vec<Bytes>,
        values: Vec<Bytes>,
        ttl: Option<u64>,
    },
    /// Issue #871: `y` (batched touch, with an optional get). Always
    /// namespaced. One `ttl` for the whole batch (`None` removes the TTL);
    /// `get` makes it a read as well. Idempotent like `Touch`, so every
    /// owner of a key is sent it; see `dispatch_request`'s arm for how the
    /// primary's keys carry `G` and the replicas' do not.
    MultiTouch {
        namespace: Bytes,
        keys: Vec<Bytes>,
        ttl: Option<u64>,
        get: bool,
    },
}

/// Issue #141: `k`'s (and `x`'s) `<cond>` field, decoded. Independent
/// reimplementation of the node's `crate::cache::CasCondition` — this
/// binary shares no modules with the node (see `parse_delta_field`'s doc
/// comment for the established policy).
#[derive(Debug, Clone, Copy, PartialEq)]
enum CasCondition {
    Absent,
    Present,
    Digest([u8; 16]),
}

/// Which multi-key command a `MultiFrame` is.
#[derive(Debug, Clone, Copy, PartialEq)]
enum MultiKind {
    /// `m`
    Get,
    /// `o`
    Set,
    /// `y`, with `get` when it carries `G`
    Touch { get: bool },
}

/// What admission needs to know about a fully buffered `m`/`o`/`y` frame
/// before the parser builds its key vectors (`ParseOutcome::ChargeRequired`):
/// all of it comes from the header, so the request can be admitted for what
/// it will cost while nothing per-key exists yet.
#[derive(Debug, Clone, Copy, PartialEq)]
struct MultiFrame {
    kind: MultiKind,
    /// The number of keys the header declares.
    keys: usize,
    /// The frame's length in bytes (header and body), from the start of the
    /// buffer.
    frame_len: usize,
}

#[derive(Debug, PartialEq)]
enum ParseOutcome {
    /// A full request (plus the client's tag in tagged mode) was
    /// consumed from the buffer.
    Ready(Request, Option<u32>),
    /// A fully buffered `m`/`o`/`y` frame that has not been admitted yet
    /// (`RequestScanState::frame_charged`). Like `Incomplete` it leaves
    /// the buffer untouched and keeps the scan state: the vectors of key
    /// handles it would build (32 bytes per key, 64 for `o`; 11 MB for a
    /// 1 MiB frame of one-byte keys) are charged by nothing but the
    /// request's admission, which can wait for `admission_wait`, so the
    /// caller admits the frame first and parses it again afterwards. The
    /// tag is the client's, for the reply if admission gives up.
    ChargeRequired(MultiFrame, Option<u32>),
    /// More bytes are needed; the buffer is untouched.
    Incomplete,
    /// `A <len> [T] [R]` — handled by the caller (auth state lives
    /// there). `retry_capable` (issue #125): the client understands the
    /// retryable-error status `R`.
    Auth {
        secret: Bytes,
        tagging: bool,
        retry_capable: bool,
    },
}

fn parse_length_field(field: &str) -> io::Result<usize> {
    if field.is_empty() || !field.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid("bad length field"));
    }
    field
        .parse()
        .map_err(|_| invalid("length field out of range"))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

/// Issue #129: `INCR`'s canonical decimal-ASCII `i64` grammar for the
/// wire `<delta>` field — mirrors the node's own `parse_decimal_i64`
/// (`src/cache.rs`) rather than sharing it: this binary re-implements
/// the node's parsing independently throughout (see `RingView`'s own
/// hash functions below for the established precedent — no modules are
/// shared between the node and proxy binaries), pinned against the same
/// grammar by `incr_delta_matches_the_node_grammar`.
fn parse_delta_field(field: &str) -> io::Result<i64> {
    let (negative, digits) = match field.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, field),
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid("bad delta field"));
    }
    if digits.len() > 1 && digits.starts_with('0') {
        return Err(invalid("bad delta field"));
    }
    let magnitude: u64 = digits
        .parse()
        .map_err(|_| invalid("delta field out of range"))?;
    if negative {
        // i64::MIN's magnitude has no positive i64 representation, so it
        // can't go through `i64::try_from` and negate like every other
        // value — same special case `parse_decimal_i64` handles.
        if magnitude == i64::MIN.unsigned_abs() {
            Ok(i64::MIN)
        } else {
            i64::try_from(magnitude)
                .map(|value| -value)
                .map_err(|_| invalid("delta field out of range"))
        }
    } else {
        i64::try_from(magnitude).map_err(|_| invalid("delta field out of range"))
    }
}

/// Issue #141: `k`'s (and `x`'s) `<cond>` field — a fixed-shape bare
/// token, not a length field: exactly `A`, exactly `P` (only when
/// `allow_absent_present`, which `x`'s parse arm sets false — see
/// `Request::CasDelete`'s doc comment), or exactly 32 lowercase hex
/// digits. Independent reimplementation of the node's
/// `command::parse_cas_condition`, same "no shared modules" policy as
/// `parse_delta_field`.
fn parse_cas_condition_field(field: &str, allow_absent_present: bool) -> io::Result<CasCondition> {
    if allow_absent_present && field == "A" {
        return Ok(CasCondition::Absent);
    }
    if allow_absent_present && field == "P" {
        return Ok(CasCondition::Present);
    }
    let bytes = field.as_bytes();
    if bytes.len() == 32 {
        let mut digest = [0u8; 16];
        for (byte, chunk) in digest.iter_mut().zip(bytes.as_chunks::<2>().0) {
            *byte = (hex_nibble_field(chunk[0])? << 4) | hex_nibble_field(chunk[1])?;
        }
        return Ok(CasCondition::Digest(digest));
    }
    Err(invalid("bad cas condition field"))
}

fn hex_nibble_field(byte: u8) -> io::Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(invalid("bad cas condition field")),
    }
}

/// Per-connection state for `parse_request`'s header-`\n` scan, carried
/// across calls the same way the node's `MigrateProgress` carries its
/// resumable scans (`src/command.rs`). Without this, a header trickling
/// in one small `read()` at a time made `handle_client`'s parse loop
/// re-scan the whole buffered prefix for `\n` on every call — quadratic
/// in the header length, and reachable pre-auth. `header_end`, once
/// found, is reused outright; otherwise `header_scanned_to` records how
/// far the scan already confirmed there is no `\n`, so the next call
/// only examines newly arrived bytes.
///
/// Valid only while `input`'s front is unchanged: `parse_request` resets
/// this on every outcome other than `Incomplete` (a full parse consumes
/// the front via `split_to`; an error tears the connection down), never
/// on `Incomplete` alone, and the caller must not otherwise mutate
/// `input`'s front while reusing the same state.
#[derive(Debug, Default)]
struct RequestScanState {
    header_end: Option<usize>,
    header_scanned_to: usize,
    /// Where the frame ends, once its header has been parsed in full. An
    /// `m`/`o` header is O(keys) tokens to validate, so a body trickling in
    /// one small read at a time must not repeat that on every read
    /// (pre-auth): until the buffer reaches this length the answer is
    /// `Incomplete` without looking at the header again.
    frame_end: Option<usize>,
    /// Whether the caller has admitted the multi-key frame at the front
    /// of the buffer (`ParseOutcome::ChargeRequired`); until it has, such
    /// a frame is not parsed. Reset with the rest on a parsed frame.
    frame_charged: bool,
}

/// Finds the header-terminating `\n`, resuming `scan`'s prior progress
/// instead of re-scanning bytes already confirmed `\n`-free.
fn find_header_end(input: &[u8], scan: &mut RequestScanState) -> Option<usize> {
    if let Some(end) = scan.header_end
        && input.len() > end
    {
        return Some(end);
    }
    // Shouldn't happen (see the invariant above), but fall through to a
    // fresh scan rather than trust a now out-of-range `header_end`.
    let start = scan.header_scanned_to.min(input.len());
    #[cfg(test)]
    LF_SCAN_BYTES.with(|scanned| scanned.set(scanned.get() + (input.len() - start)));
    match input[start..].iter().position(|byte| *byte == b'\n') {
        Some(relative) => {
            let end = start + relative;
            scan.header_end = Some(end);
            Some(end)
        }
        None => {
            scan.header_scanned_to = input.len();
            None
        }
    }
}

// Total bytes ever handed to `find_header_end`'s `\n` scan on the current
// thread — a proxy for "did the header scan go quadratic" that a unit
// test can check without relying on wall-clock timing (flaky under CI
// load). Reset with `reset_lf_scan_counter` at the start of a test.
#[cfg(test)]
thread_local! {
    static LF_SCAN_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// How many per-key `Bytes` handles the parser has built on the current
// thread, for the tests that check a frame still waiting for admission
// has none.
#[cfg(test)]
thread_local! {
    static KEY_HANDLES_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// How many times `handle_client` has allocated a bigger read buffer on the
// current thread, for the test that checks a large frame's buffer is
// allocated and charged once, not again on every read.
#[cfg(test)]
thread_local! {
    static READ_BUFFER_GROWTHS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn count_read_buffer_growth() {
    READ_BUFFER_GROWTHS.with(|growths| growths.set(growths.get() + 1));
}

#[cfg(test)]
fn read_buffer_growths() -> usize {
    READ_BUFFER_GROWTHS.with(|growths| growths.get())
}

#[cfg(test)]
fn count_key_handles(handles: usize) {
    KEY_HANDLES_BUILT.with(|built| built.set(built.get() + handles));
}

#[cfg(test)]
fn key_handles_built() -> usize {
    KEY_HANDLES_BUILT.with(|built| built.get())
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
#[derive(Clone, Debug, PartialEq)]
enum Observed {
    Read {
        request: u64,
        kind: &'static str,
        deferred: bool,
    },
    Released {
        request: u64,
    },
    Replied {
        request: u64,
    },
    Ring {
        owners: Vec<String>,
    },
    Draining,
    Closed,
    Applied {
        node: String,
        command: String,
        holds: Option<Vec<u8>>,
    },
}

#[cfg(test)]
struct Observer {
    key: Vec<u8>,
    events: ObservedLog,
}

#[cfg(test)]
#[derive(Clone, Default)]
struct ObservedLog(std::rc::Rc<std::cell::RefCell<Vec<Observed>>>);

#[cfg(test)]
impl ObservedLog {
    fn snapshot(&self) -> Vec<Observed> {
        self.0.borrow().clone()
    }
}

#[cfg(test)]
thread_local! {
    static OBSERVER: std::cell::RefCell<Option<Observer>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn observe_on_this_thread(key: &[u8]) -> ObservedLog {
    let events = ObservedLog::default();
    OBSERVER.with(|observer| {
        *observer.borrow_mut() = Some(Observer {
            key: key.to_vec(),
            events: events.clone(),
        });
    });
    events
}

#[cfg(test)]
fn observed_key() -> Option<Vec<u8>> {
    OBSERVER.with(|observer| {
        observer
            .borrow()
            .as_ref()
            .map(|observer| observer.key.clone())
    })
}

#[cfg(test)]
fn record(event: Observed) {
    OBSERVER.with(|observer| {
        if let Some(observer) = observer.borrow().as_ref() {
            observer.events.0.borrow_mut().push(event);
        }
    });
}

#[cfg(test)]
fn observed_kind(request: &Request) -> &'static str {
    match request {
        Request::Get { .. } => "get",
        Request::Set { .. } => "set",
        Request::Delete { .. } => "del",
        Request::Incr { .. } => "incr",
        Request::CasSet { .. } => "cas_set",
        Request::CasDelete { .. } => "cas_delete",
        Request::Touch { ttl, .. } if expires_at_once(*ttl) => "expire",
        Request::Touch { .. } => "touch",
        Request::MultiGet { .. } => "multi_get",
        Request::MultiSet { .. } => "multi_set",
        Request::MultiTouch { .. } => "multi_touch",
        Request::Clear { .. } => "clear",
        Request::ClearAll => "clear_all",
    }
}

#[cfg(test)]
fn record_read(request: &Request, mut ticket: OrderTicket, read: &mut u64) -> (OrderTicket, u64) {
    *read += 1;
    record(Observed::Read {
        request: *read,
        kind: observed_kind(request),
        deferred: ticket.defer,
    });
    if let Some(signal) = ticket.signal.as_mut() {
        signal.recorded = Some(RecordsRelease(*read));
    }
    (ticket, *read)
}

#[cfg(test)]
struct RecordsRelease(u64);

#[cfg(test)]
impl Drop for RecordsRelease {
    fn drop(&mut self) {
        record(Observed::Released { request: self.0 });
    }
}

/// Parses one frame from the front of `input` (untouched on
/// `Incomplete`), mirroring the node's own grammar for the client-facing
/// commands. `M`/`X` and anything unknown error — the proxy is not a
/// cluster member (see the module docs). `scan` carries the header `\n`
/// scan's progress across calls — see `RequestScanState`. Production code
/// goes through `parse_request_limited` directly; this is the
/// full-size-bound form the unit tests use.
#[cfg(test)]
fn parse_request(
    input: &mut BytesMut,
    tagged: bool,
    scan: &mut RequestScanState,
) -> io::Result<ParseOutcome> {
    // The unit tests parse multi-key frames outright; the admission gate
    // is `handle_client`'s business.
    scan.frame_charged = true;
    parse_request_limited(input, tagged, scan, MAX_CLIENT_FRAME_SIZE)
}

/// `parse_request` with the frame bound lowered to `max_frame` (header
/// plus body) — the pre-auth form (`PREAUTH_MAX_BYTES`). A frame whose
/// header already declares more than the bound is rejected as soon as the
/// header is parsed, before its body is buffered.
fn parse_request_limited(
    input: &mut BytesMut,
    tagged: bool,
    scan: &mut RequestScanState,
    max_frame: usize,
) -> io::Result<ParseOutcome> {
    let result = parse_request_body(input, tagged, scan, max_frame);
    if !matches!(
        result,
        Ok(ParseOutcome::Incomplete | ParseOutcome::ChargeRequired(..))
    ) {
        *scan = RequestScanState::default();
    }
    result
}

fn parse_request_body(
    input: &mut BytesMut,
    tagged: bool,
    scan: &mut RequestScanState,
    max_frame: usize,
) -> io::Result<ParseOutcome> {
    let Some(header_end) = find_header_end(input, scan) else {
        if input.len() > max_frame {
            return Err(invalid("header exceeds the request-size limit"));
        }
        return Ok(ParseOutcome::Incomplete);
    };

    if scan.frame_end.is_some_and(|end| input.len() < end) {
        return Ok(ParseOutcome::Incomplete);
    }

    let header =
        String::from_utf8(input[..header_end].to_vec()).map_err(|_| invalid("non-UTF-8 header"))?;
    let mut parts = header.split(' ');
    let command = parts.next().ok_or_else(|| invalid("empty header"))?;
    let fields: Vec<&str> = parts.collect();

    // In tagged mode every command's last header field is the client's
    // tag (`A` excepted — it *establishes* the mode).
    let split_tag = |fields: &[&str]| -> io::Result<(Vec<usize>, Option<u32>)> {
        if !tagged {
            let lengths = fields
                .iter()
                .map(|field| parse_length_field(field))
                .collect::<io::Result<Vec<_>>>()?;
            return Ok((lengths, None));
        }
        let (tag_field, rest) = fields.split_last().ok_or_else(|| invalid("missing tag"))?;
        let tag = u32::try_from(parse_length_field(tag_field)?)
            .map_err(|_| invalid("tag out of range"))?;
        let lengths = rest
            .iter()
            .map(|field| parse_length_field(field))
            .collect::<io::Result<Vec<_>>>()?;
        Ok((lengths, Some(tag)))
    };

    // The length of the frame whose body is `body_length` bytes, once it
    // is fully buffered; `Incomplete` until then.
    macro_rules! frame_end {
        ($body_length:expr) => {{
            let body_length: usize = $body_length;
            let frame_end = header_end
                .checked_add(1)
                .and_then(|start| start.checked_add(body_length))
                .ok_or_else(|| invalid("frame length overflow"))?;
            if frame_end > max_frame {
                return Err(invalid("request exceeds the request-size limit"));
            }
            if input.len() < frame_end {
                scan.frame_end = Some(frame_end);
                return Ok(ParseOutcome::Incomplete);
            }
            frame_end
        }};
    }

    // Consumes header + `body_length` bytes once fully buffered.
    macro_rules! body {
        ($body_length:expr) => {{
            let frame_end = frame_end!($body_length);
            input.split_to(frame_end).freeze().slice(header_end + 1..)
        }};
    }

    // `body!` for an `m`/`o`/`y` frame of `keys` keys: once the frame is
    // fully buffered it is handed back unparsed (`ChargeRequired`) until
    // the caller has admitted it, so the key vectors it is parsed into
    // exist only for an admitted request.
    macro_rules! multi_body {
        ($body_length:expr, $kind:expr, $keys:expr, $tag:expr) => {{
            let frame_end = frame_end!($body_length);
            if !scan.frame_charged {
                let frame = MultiFrame {
                    kind: $kind,
                    keys: $keys,
                    frame_len: frame_end,
                };
                return Ok(ParseOutcome::ChargeRequired(frame, $tag));
            }
            input.split_to(frame_end).freeze().slice(header_end + 1..)
        }};
    }

    match command {
        "A" => {
            // `A <len> [T] [R]`; never carries a tag. The trailing `R`
            // (issue #125) is the client declaring it understands the
            // retryable-error status — the gate for answering `R`
            // instead of the fatal `E`-and-close below.
            let (length_field, tagging, retry_capable) = match fields.as_slice() {
                [length] => (*length, false, false),
                [length, "T"] => (*length, true, false),
                [length, "R"] => (*length, false, true),
                [length, "T", "R"] => (*length, true, true),
                _ => return Err(invalid("bad A header")),
            };
            let secret_length = parse_length_field(length_field)?;
            if secret_length == 0 {
                return Err(invalid("empty secret"));
            }
            let body = body!(secret_length);
            Ok(ParseOutcome::Auth {
                secret: body,
                tagging,
                retry_capable,
            })
        }

        "G" | "D" | "g" | "d" => {
            let (lengths, tag) = split_tag(&fields)?;
            let namespaced = command == "g" || command == "d";
            let (namespace_length, key_length) = match (namespaced, lengths.as_slice()) {
                (false, [key_length]) => (0, *key_length),
                (true, [namespace_length, key_length]) => (*namespace_length, *key_length),
                _ => return Err(invalid("bad get/delete header")),
            };
            if key_length == 0 {
                return Err(invalid("empty key"));
            }
            let body = body!(
                namespace_length
                    .checked_add(key_length)
                    .ok_or_else(|| invalid("frame length overflow"))?
            );
            let namespace = body.slice(..namespace_length);
            let key = body.slice(namespace_length..);
            let request = if command == "G" || command == "g" {
                Request::Get { namespace, key }
            } else {
                Request::Delete { namespace, key }
            };
            Ok(ParseOutcome::Ready(request, tag))
        }

        // Issue #128 measurement prototype: `m <ns-len> <n>
        // <key-len-1>...<key-len-n> [tag]` — every field up to the
        // optional tag is a plain length, so `split_tag` (which parses
        // every field as one) handles the whole header in one call,
        // unlike `i`/`k`'s hand-peeled non-length fields.
        "m" => {
            let (lengths, tag) = split_tag(&fields)?;
            let [namespace_length, count, key_lengths @ ..] = lengths.as_slice() else {
                return Err(invalid("bad multi-get header"));
            };
            if *count == 0 || key_lengths.len() != *count {
                return Err(invalid("bad multi-get header"));
            }
            if key_lengths.contains(&0) {
                return Err(invalid("empty key in multi-get"));
            }
            let body_length = key_lengths
                .iter()
                .try_fold(*namespace_length, |sum, &length| sum.checked_add(length))
                .ok_or_else(|| invalid("frame length overflow"))?;
            let body = multi_body!(body_length, MultiKind::Get, key_lengths.len(), tag);
            let namespace = body.slice(..*namespace_length);
            let mut cursor = *namespace_length;
            let mut keys = Vec::with_capacity(key_lengths.len());
            for &length in key_lengths {
                keys.push(body.slice(cursor..cursor + length));
                cursor += length;
            }
            #[cfg(test)]
            count_key_handles(keys.len());
            Ok(ParseOutcome::Ready(
                Request::MultiGet { namespace, keys },
                tag,
            ))
        }

        // Issue #150: `o <ns-len> <n> <key-len-1> <value-len-1>...
        // <key-len-n> <value-len-n> [ttl] [tag]` — `split_tag` still
        // handles the whole header in one call (ttl is a plain length
        // too), but unlike `m`'s flat list, the field count after
        // `<n>` is ambiguous between "no ttl" (`2n` fields) and "ttl"
        // (`2n + 1`) until `n` itself resolves it.
        "o" => {
            let (lengths, tag) = split_tag(&fields)?;
            let [namespace_length, count, rest @ ..] = lengths.as_slice() else {
                return Err(invalid("bad multi-set header"));
            };
            let count = *count;
            if count == 0 {
                return Err(invalid("bad multi-set header"));
            }
            if namespace_length.saturating_mul(count) > MAX_MULTI_NAMESPACE_KEY_BYTES {
                return Err(invalid(
                    "multi-set namespace and key count exceed the limit",
                ));
            }
            let pairs_len = count
                .checked_mul(2)
                .ok_or_else(|| invalid("bad multi-set header"))?;
            let (pairs, ttl) = match rest.len().checked_sub(pairs_len) {
                Some(0) => (rest, None),
                Some(1) => (&rest[..pairs_len], Some(rest[pairs_len] as u64)),
                _ => return Err(invalid("bad multi-set header")),
            };

            let mut lengths_pairs = Vec::with_capacity(count);
            for pair in pairs.as_chunks::<2>().0 {
                let (key_length, value_length) = (pair[0], pair[1]);
                if key_length == 0 {
                    return Err(invalid("empty key in multi-set"));
                }
                lengths_pairs.push((key_length, value_length));
            }

            let body_length = lengths_pairs
                .iter()
                .try_fold(*namespace_length, |sum, &(key_length, value_length)| {
                    sum.checked_add(key_length)
                        .and_then(|sum| sum.checked_add(value_length))
                })
                .ok_or_else(|| invalid("frame length overflow"))?;
            let body = multi_body!(body_length, MultiKind::Set, count, tag);
            let namespace = body.slice(..*namespace_length);
            let mut cursor = *namespace_length;
            let mut keys = Vec::with_capacity(count);
            let mut values = Vec::with_capacity(count);
            for (key_length, value_length) in lengths_pairs {
                keys.push(body.slice(cursor..cursor + key_length));
                cursor += key_length;
                values.push(body.slice(cursor..cursor + value_length));
                cursor += value_length;
            }
            #[cfg(test)]
            count_key_handles(2 * count);

            Ok(ParseOutcome::Ready(
                Request::MultiSet {
                    namespace,
                    keys,
                    values,
                    ttl,
                },
                tag,
            ))
        }

        "S" | "s" => {
            let (lengths, tag) = split_tag(&fields)?;
            let namespaced = command == "s";
            let (namespace_length, key_length, value_length, ttl) =
                match (namespaced, lengths.as_slice()) {
                    (false, [key_length, value_length]) => (0, *key_length, *value_length, None),
                    (false, [key_length, value_length, ttl]) => {
                        (0, *key_length, *value_length, Some(*ttl as u64))
                    }
                    (true, [namespace_length, key_length, value_length]) => {
                        (*namespace_length, *key_length, *value_length, None)
                    }
                    (true, [namespace_length, key_length, value_length, ttl]) => (
                        *namespace_length,
                        *key_length,
                        *value_length,
                        Some(*ttl as u64),
                    ),
                    _ => return Err(invalid("bad set header")),
                };
            if key_length == 0 {
                return Err(invalid("empty key"));
            }
            let body_length = namespace_length
                .checked_add(key_length)
                .and_then(|length| length.checked_add(value_length))
                .ok_or_else(|| invalid("frame length overflow"))?;
            let body = body!(body_length);
            let namespace = body.slice(..namespace_length);
            let key = body.slice(namespace_length..namespace_length + key_length);
            let value = body.slice(namespace_length + key_length..);
            Ok(ParseOutcome::Ready(
                Request::Set {
                    namespace,
                    key,
                    value,
                    ttl,
                },
                tag,
            ))
        }

        // Issue #129: `i <ns-len> <key-len> <delta> [tag]` — `<delta>` is
        // signed decimal, so it can't go through `split_tag`'s
        // unsigned-only length parser; peeled off by hand first, mirroring
        // `split_tag`'s own tag-then-lengths logic for the two fields that
        // remain.
        "i" => {
            let (rest, tag) = if tagged {
                let (tag_field, rest) =
                    fields.split_last().ok_or_else(|| invalid("missing tag"))?;
                let tag = u32::try_from(parse_length_field(tag_field)?)
                    .map_err(|_| invalid("tag out of range"))?;
                (rest, Some(tag))
            } else {
                (fields.as_slice(), None)
            };
            let [namespace_length, key_length, delta] = rest else {
                return Err(invalid("bad incr header"));
            };
            let namespace_length = parse_length_field(namespace_length)?;
            let key_length = parse_length_field(key_length)?;
            if key_length == 0 {
                return Err(invalid("empty key"));
            }
            let delta = parse_delta_field(delta)?;
            let namespace_key_length = namespace_length
                .checked_add(key_length)
                .ok_or_else(|| invalid("frame length overflow"))?;
            // The replica write of the result carries the value and the TTL
            // as well; see `INCR_RESULT_FRAME_OVERHEAD`.
            if namespace_key_length > MAX_INCR_NAMESPACE_KEY_BYTES {
                return Err(invalid("incr namespace and key exceed the request limit"));
            }
            let body = body!(namespace_key_length);
            let namespace = body.slice(..namespace_length);
            let key = body.slice(namespace_length..);
            Ok(ParseOutcome::Ready(
                Request::Incr {
                    namespace,
                    key,
                    delta,
                },
                tag,
            ))
        }

        // Issue #141: `k <ns-len> <key-len> <val-len> <cond> [ttl] [tag]`
        // — `<cond>` is a bare token, so it's peeled off by hand like
        // `i`'s `<delta>`, with `s`'s own optional trailing `[ttl] [tag]`
        // layered on top of the fields that remain.
        "k" => {
            let (rest, tag) = if tagged {
                let (tag_field, rest) =
                    fields.split_last().ok_or_else(|| invalid("missing tag"))?;
                let tag = u32::try_from(parse_length_field(tag_field)?)
                    .map_err(|_| invalid("tag out of range"))?;
                (rest, Some(tag))
            } else {
                (fields.as_slice(), None)
            };
            let (namespace_length, key_length, value_length, cond, ttl) = match rest {
                [namespace_length, key_length, value_length, cond] => {
                    (namespace_length, key_length, value_length, cond, None)
                }
                [namespace_length, key_length, value_length, cond, ttl] => {
                    (namespace_length, key_length, value_length, cond, Some(*ttl))
                }
                _ => return Err(invalid("bad cas-set header")),
            };
            let namespace_length = parse_length_field(namespace_length)?;
            let key_length = parse_length_field(key_length)?;
            let value_length = parse_length_field(value_length)?;
            if key_length == 0 {
                return Err(invalid("empty key"));
            }
            let condition = parse_cas_condition_field(cond, true)?;
            let ttl = ttl
                .map(parse_length_field)
                .transpose()?
                .map(|ttl| ttl as u64);

            let body_length = namespace_length
                .checked_add(key_length)
                .and_then(|length| length.checked_add(value_length))
                .ok_or_else(|| invalid("frame length overflow"))?;
            let body = body!(body_length);
            let namespace = body.slice(..namespace_length);
            let key = body.slice(namespace_length..namespace_length + key_length);
            let value = body.slice(namespace_length + key_length..);
            Ok(ParseOutcome::Ready(
                Request::CasSet {
                    namespace,
                    key,
                    condition,
                    value,
                    ttl,
                },
                tag,
            ))
        }

        // Issue #141: `x <ns-len> <key-len> <cond> [tag]` — `<cond>` must
        // be a digest (`allow_absent_present: false` — see
        // `Request::CasDelete`'s doc comment).
        "x" => {
            let (rest, tag) = if tagged {
                let (tag_field, rest) =
                    fields.split_last().ok_or_else(|| invalid("missing tag"))?;
                let tag = u32::try_from(parse_length_field(tag_field)?)
                    .map_err(|_| invalid("tag out of range"))?;
                (rest, Some(tag))
            } else {
                (fields.as_slice(), None)
            };
            let [namespace_length, key_length, cond] = rest else {
                return Err(invalid("bad cas-delete header"));
            };
            let namespace_length = parse_length_field(namespace_length)?;
            let key_length = parse_length_field(key_length)?;
            if key_length == 0 {
                return Err(invalid("empty key"));
            }
            let expected_digest = match parse_cas_condition_field(cond, false)? {
                CasCondition::Digest(digest) => digest,
                CasCondition::Absent | CasCondition::Present => {
                    unreachable!("parse_cas_condition_field(cond, false) never returns those")
                }
            };
            let body = body!(
                namespace_length
                    .checked_add(key_length)
                    .ok_or_else(|| invalid("frame length overflow"))?
            );
            let namespace = body.slice(..namespace_length);
            let key = body.slice(namespace_length..);
            Ok(ParseOutcome::Ready(
                Request::CasDelete {
                    namespace,
                    key,
                    expected_digest,
                },
                tag,
            ))
        }

        // Issue #824: `t <ns-len> <key-len> [ttl] [G] [tag]` — see
        // `Request::Touch`. The tag comes off the end first (tagged mode),
        // and what is left is `[ttl] [G]`, which content alone tells apart.
        "t" => {
            let (rest, tag) = if tagged {
                let (tag_field, rest) =
                    fields.split_last().ok_or_else(|| invalid("missing tag"))?;
                let tag = u32::try_from(parse_length_field(tag_field)?)
                    .map_err(|_| invalid("tag out of range"))?;
                (rest, Some(tag))
            } else {
                (fields.as_slice(), None)
            };
            let [namespace_length, key_length, tail @ ..] = rest else {
                return Err(invalid("bad touch header"));
            };
            let (tail, get) = match tail {
                [head @ .., "G"] => (head, true),
                _ => (tail, false),
            };
            let ttl = match tail {
                [] => None,
                [ttl] => Some(parse_length_field(ttl)? as u64),
                _ => return Err(invalid("bad touch header")),
            };
            let namespace_length = parse_length_field(namespace_length)?;
            let key_length = parse_length_field(key_length)?;
            if key_length == 0 {
                return Err(invalid("empty key"));
            }
            let body = body!(
                namespace_length
                    .checked_add(key_length)
                    .ok_or_else(|| invalid("frame length overflow"))?
            );
            let namespace = body.slice(..namespace_length);
            let key = body.slice(namespace_length..);
            Ok(ParseOutcome::Ready(
                Request::Touch {
                    namespace,
                    key,
                    ttl,
                    get,
                },
                tag,
            ))
        }

        // Issue #871: `y <ns-len> <n> <key-len-1>...<key-len-n> [ttl] [G]
        // [tag]` — see `Request::MultiTouch`. As for `t`, the tag comes off
        // the end first and what is left after the `n` key lengths is
        // `[ttl] [G]`.
        "y" => {
            let (rest, tag) = if tagged {
                let (tag_field, rest) =
                    fields.split_last().ok_or_else(|| invalid("missing tag"))?;
                let tag = u32::try_from(parse_length_field(tag_field)?)
                    .map_err(|_| invalid("tag out of range"))?;
                (rest, Some(tag))
            } else {
                (fields.as_slice(), None)
            };
            let [namespace_length, count, tail @ ..] = rest else {
                return Err(invalid("bad multi-touch header"));
            };
            let namespace_length = parse_length_field(namespace_length)?;
            let count = parse_length_field(count)?;
            if count == 0 || tail.len() < count {
                return Err(invalid("bad multi-touch header"));
            }
            if namespace_length.saturating_mul(count) > MAX_MULTI_NAMESPACE_KEY_BYTES {
                return Err(invalid(
                    "multi-touch namespace and key count exceed the limit",
                ));
            }
            let (key_length_fields, tail) = tail.split_at(count);
            let (tail, get) = match tail {
                [head @ .., "G"] => (head, true),
                _ => (tail, false),
            };
            let ttl = match tail {
                [] => None,
                [ttl] => Some(parse_length_field(ttl)? as u64),
                _ => return Err(invalid("bad multi-touch header")),
            };
            let key_lengths = key_length_fields
                .iter()
                .map(|field| parse_length_field(field))
                .collect::<io::Result<Vec<_>>>()?;
            if key_lengths.contains(&0) {
                return Err(invalid("empty key in multi-touch"));
            }
            let body_length = key_lengths
                .iter()
                .try_fold(namespace_length, |sum, &length| sum.checked_add(length))
                .ok_or_else(|| invalid("frame length overflow"))?;
            let body = multi_body!(
                body_length,
                MultiKind::Touch { get },
                key_lengths.len(),
                tag
            );
            let namespace = body.slice(..namespace_length);
            let mut cursor = namespace_length;
            let mut keys = Vec::with_capacity(key_lengths.len());
            for length in key_lengths {
                keys.push(body.slice(cursor..cursor + length));
                cursor += length;
            }
            #[cfg(test)]
            count_key_handles(keys.len());
            Ok(ParseOutcome::Ready(
                Request::MultiTouch {
                    namespace,
                    keys,
                    ttl,
                    get,
                },
                tag,
            ))
        }

        "c" => {
            let (lengths, tag) = split_tag(&fields)?;
            let [namespace_length] = lengths.as_slice() else {
                return Err(invalid("bad clear header"));
            };
            let body = body!(*namespace_length);
            Ok(ParseOutcome::Ready(Request::Clear { namespace: body }, tag))
        }

        "F" => {
            let (lengths, tag) = split_tag(&fields)?;
            if !lengths.is_empty() {
                return Err(invalid("bad flush header"));
            }
            let _ = body!(0);
            Ok(ParseOutcome::Ready(Request::ClearAll, tag))
        }

        _ => Err(invalid("unknown or cluster-internal command")),
    }
}

// ─── backend connections ─────────────────────────────────────────────

/// What a driver expects back for one forwarded request, so the backend
/// reader knows how to frame the reply.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Expect {
    /// `V <len> <tag>` + body, or `N`/`W`/`E`.
    Value,
    /// `S`, or `W`/`E`.
    Stored,
    /// `D`/`N`, or `W`/`E`.
    Deleted,
    /// `C`, or `E`.
    Cleared,
    /// Issue #129: `I <len> [ttl] <tag>` + body, or `N`/`T`/`W`/`E`.
    Incremented,
    /// Issue #141: `k`'s reply — `S` (condition held) or `N` (mismatch),
    /// or `W`/`E`. `x`'s reply reuses `Expect::Deleted` unchanged (`D`/`N`
    /// is already exactly that shape).
    CasSet,
    /// Issue #824: `t`'s reply without `G` — `S` (touched) or `N`, or
    /// `W`/`E`.
    Touch,
    /// Issue #824: `t ... G`'s reply — `V <len> [ttl] <tag>` + body, or
    /// `N`/`W`/`E`.
    Touched,
    /// Issues #128/#150: `M <n> <r-1>...<r-n> <tag>` + concatenated hit
    /// values, or `E`. Parsed specially in `read_reply` (a variable
    /// roster, unlike every other reply's fixed field count), never
    /// reaches the generic `(marker, fields)` match there.
    Multi,
    /// Issue #150: `O <n> <r-1>...<r-n> <tag>`, no body, or `E`. Parsed
    /// specially in `read_reply` alongside `Expect::Multi`, same reason.
    MultiAck,
    /// Issue #871: a plain `y`'s reply — `Y <n> <r-1>...<r-n> <tag>` with
    /// `S`, `N` or `W` per key, no body, or `E`. A `y ... G` is answered
    /// `M` and expects `Expect::Multi`.
    MultiTouch,
}

/// One key's outcome inside a backend's `M` reply (issues #128/#150) —
/// independent reimplementation of the node's `crate::response::MultiEntry`
/// (this binary shares no modules with the node, see `CasCondition`'s
/// doc comment for the established policy).
#[derive(Debug, Clone, PartialEq)]
enum ProxyMultiEntry {
    Value(Bytes),
    Miss,
    WrongNode,
}

/// One key's outcome inside a backend's `O` reply (issue #150) —
/// independent reimplementation of the node's
/// `crate::response::MultiAckEntry`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ProxyAckEntry {
    Stored,
    WrongNode,
}

/// One reply from a node, already tag-verified.
#[derive(Debug, PartialEq)]
enum NodeReply {
    Value(Bytes),
    /// Issue #129: `INCR`'s new value plus its entry's remaining TTL in
    /// whole seconds, if it had one — carried through so a successful
    /// primary INCR's *result* can be fanned out to replicas as a plain
    /// `Set` without silently dropping the TTL (see `PrimaryCommand`).
    Incremented(Bytes, Option<u64>),
    /// Issue #824: a get-and-touch's `V <len> <ttl> <tag>` — the value
    /// with the TTL now in effect in whole seconds. A `V` without a TTL
    /// field (the entry has none) reads as `Value`, which `Expect::Touched`
    /// accepts too.
    Touched(Bytes, u64),
    /// Issue #129: the key exists but its value isn't `INCR`'s counter
    /// grammar, or `delta` would overflow — the wire's `T` status.
    NotNumeric,
    NotFound,
    Stored,
    Deleted,
    Cleared,
    WrongNode,
    /// Issues #128/#150: `M`'s per-key roster, already decoded — see
    /// `Expect::Multi`.
    Multi(Vec<ProxyMultiEntry>),
    /// Issue #150: `O`'s per-key roster, already decoded — see
    /// `Expect::MultiAck`.
    MultiAck(Vec<ProxyAckEntry>),
    /// Issue #871: `Y`'s per-key roster, decoded into `M`'s entry type so a
    /// batch can be reduced the same way whether its sub-frames asked for
    /// values or not: `S` is a `Value` with no bytes, `N` a `Miss`.
    MultiTouch(Vec<ProxyMultiEntry>),
    /// `E`, or a reply that doesn't fit `Expect` — the connection is
    /// dropped by the reader either way.
    Error,
}

struct BackendRequest {
    /// Issue #177: `Bytes`, not `Vec<u8>` — a write/clear fanned out to
    /// several owners shares this one buffer across every replica leg's
    /// `BackendRequest` (a cheap refcount bump), instead of each leg
    /// carrying its own deep copy of the payload.
    frame: Bytes,
    expect: Expect,
    reply: oneshot::Sender<io::Result<NodeReply>>,
}

/// Hands out a unique id per dialed backend connection so `run_backend`'s
/// teardown, and `enqueue`'s poisoned-handle recheck, can tell "the
/// connection I am holding" from "a replacement another task redialed into
/// this slot" — without keeping a `Sender` clone alive for the comparison
/// (that would pin the queue open and defeat the drop-ends-the-task
/// invariant `BackendHandle` documents; see `run_backend`).
static NEXT_BACKEND_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A live, authenticated, tagged connection to one node, owned by a
/// task: requests are written in arrival order and replies matched
/// FIFO by tag. Dropping every sender ends the task and the connection —
/// so nothing outside the slot map (and any in-flight `enqueue`) may hold
/// one, or a pruned backend's task and socket would leak.
#[derive(Clone)]
struct BackendHandle {
    id: u64,
    sender: mpsc::Sender<BackendRequest>,
}

impl BackendHandle {
    async fn connect(
        addr: &str,
        secret: &Option<Bytes>,
        tls_connector: &Option<TlsConnector>,
        slot: Arc<tokio::sync::Mutex<Option<BackendHandle>>>,
        dialed: Arc<std::sync::atomic::AtomicUsize>,
        keepalive_interval: Duration,
        exit_log: Arc<BackendExitLog>,
    ) -> io::Result<Self> {
        let mut stream = timeout(UPSTREAM_IO_TIMEOUT, connect_upstream(addr, tls_connector))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "backend connect timed out"))??;

        // Authenticate and negotiate tagged mode. With no secret
        // configured a node accepts any non-empty secret (the probe
        // convention the SDKs use), so `T` can always be negotiated.
        let probe = Bytes::from_static(b"proxy");
        let secret_bytes = secret.as_ref().unwrap_or(&probe);
        let mut auth = format!("A {} T\n", secret_bytes.len()).into_bytes();
        auth.extend_from_slice(secret_bytes);

        let mut buf = BytesMut::new();
        timeout(UPSTREAM_IO_TIMEOUT, async {
            stream.write_all(&auth).await?;
            let ack = read_line(&mut stream, &mut buf).await?;
            if ack != "OnT" {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("backend at {addr} rejected the tagged handshake: {ack:?}"),
                ));
            }
            Ok(())
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "backend handshake timed out"))??;

        let (sender, receiver) = mpsc::channel(BACKEND_QUEUE_DEPTH);
        let id = NEXT_BACKEND_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // `run_backend` gets a *weak* handle to the slot: it must be able to
        // clear the slot at teardown, but holding a strong `Arc` would keep
        // the `Option<BackendHandle>` — and so this connection's own
        // `Sender` — alive even after `prune` drops the map's entry, which
        // would stop `receiver.recv()` from ever returning `None` and leak
        // the task and socket for a retired address (pass-7 audit).
        tokio::spawn(run_backend(
            stream,
            buf,
            receiver,
            BackendIdentity {
                addr: addr.to_string(),
                slot: Arc::downgrade(&slot),
                dialed,
                own_id: id,
                keepalive_interval,
                exit_log,
            },
        ));
        Ok(Self { id, sender })
    }
}

/// What `run_backend` needs to know about the connection it owns beyond
/// the stream itself: where it goes, the pool slot to clear and the
/// gauge to decrement at teardown, its own id for the slot recheck, and
/// (issue #514) how long it may sit idle before probing.
struct BackendIdentity {
    addr: String,
    slot: std::sync::Weak<tokio::sync::Mutex<Option<BackendHandle>>>,
    dialed: Arc<std::sync::atomic::AtomicUsize>,
    own_id: u64,
    keepalive_interval: Duration,
    /// The budget for this address's exit lines (shared by every
    /// connection dialed to it, so a node that closes each connection
    /// right after the handshake does not log once per redial).
    exit_log: Arc<BackendExitLog>,
}

/// The shared backend connection's writer half (issue #110): assigns
/// each queued request the next sequence tag, reserves its slot in the
/// reader's pending FIFO (blocking — the in-flight cap,
/// `MAX_BACKEND_IN_FLIGHT`), then writes the frame — together with every
/// frame already queued behind it that gets a slot without waiting, in
/// one write (issue #2275; see `BackendWriteBatch`). Requests from every
/// client connection interleave here in strict queue order; replies are
/// matched by the reader half. Unlike #109's serial
/// write-then-await-reply loop, writing never waits for replies — the
/// connection is genuinely pipelined, so N clients sharing it cost
/// queueing, not N round-trips.
///
/// Poisoning: any reader-side failure (I/O error, tag mismatch,
/// malformed or ill-fitting reply, per-reply timeout) kills the reader,
/// which fails this writer's next pending-slot reservation; the writer
/// exits, dropping the request queue, and every queued/in-flight
/// request's oneshot resolves as an error. The tag verification is what
/// bounds the blast radius to exactly the requests on this connection
/// (see the module docs); the next `enqueue` redials.
///
/// Keep-alive (issue #514): once nothing has been written for
/// `keepalive_interval`, the writer sends a `G` on `KEEPALIVE_KEY` down
/// the same tag/reservation/write path as a request, with no reply
/// sender — the reader verifies the tag and discards the reply. That
/// keeps the node's idle deadline re-armed while no client is connected
/// to the proxy (SDK keep-alives only flow through while one is), and
/// turns a connection the node closed anyway into a poison the probe
/// finds — logged at `INFO`, since no client request was on it — so the
/// next request dials fresh instead of being the one written to a dead
/// socket (which, for an INCR/CAS, could not be retried once written).
async fn run_backend(
    stream: UpstreamStream,
    buf: BytesMut,
    mut receiver: mpsc::Receiver<BackendRequest>,
    identity: BackendIdentity,
) {
    let BackendIdentity {
        addr,
        slot,
        dialed,
        own_id,
        keepalive_interval,
        exit_log,
    } = identity;
    let (mut read_half, mut write_half) = tokio::io::split(stream);
    // Issue #514: the reply sender is `None` for a keep-alive probe the
    // writer sent on its own (nobody is waiting for that reply), `Some`
    // for a client's request.
    let (pending_tx, mut pending_rx) =
        mpsc::channel::<(u32, Expect, Option<oneshot::Sender<io::Result<NodeReply>>>)>(
            MAX_BACKEND_IN_FLIGHT,
        );

    // issue #192: lets the reader wake the writer the instant it
    // poisons, even with no further request queued to trip the
    // `pending_tx.send` failure below — otherwise, with no more traffic
    // to this node, the writer (and so this whole task, and the
    // `dialed`-gauge decrement at the bottom) could sit parked on
    // `receiver.recv()` forever after a poison, well past the point the
    // connection is actually dead. `notify_one` before any waiter
    // subscribes still delivers: the permit is stored and consumed by
    // the writer's first `notified().await`.
    let poisoned = Arc::new(tokio::sync::Notify::new());
    let reader_poisoned = Arc::clone(&poisoned);
    // Issue #514: whether the poison resolved any *client* request with
    // an error, as opposed to only a keep-alive probe of our own. The
    // exit log below is a `WARN` only in the former case: a connection
    // the node closed while nothing but the probe was on it is an
    // expected idle close (the node restarted, or was scaled in and the
    // roster hasn't caught up yet), and no client saw it.
    let clients_affected = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_clients_affected = Arc::clone(&clients_affected);
    let reader_addr = addr.clone();
    let reader_exit_log = Arc::clone(&exit_log);

    // The reader half: resolves pending replies in FIFO order. The
    // per-reply timeout is a *progress* bound (each reply must arrive
    // within it once the reader starts waiting), not an end-to-end
    // per-request deadline — under pipelining a deep queue's total wait
    // is the sum of its predecessors', which is exactly the
    // backpressure `MAX_BACKEND_IN_FLIGHT` exists to bound.
    let reader = tokio::spawn(async move {
        let mut buf = buf;
        loop {
            // While no reply is pending the socket is watched for the
            // node closing it (or sending something unsolicited, which
            // means the stream is desynced). Without this the reader sat
            // in `recv` alone and a close from the node went unnoticed
            // until the next frame — up to a whole keep-alive interval —
            // was written into the dead connection and answered with a
            // plain error: for an INCR/CAS one the client could not
            // retry, although the frame never reached a node.
            let next = match next_reply_slot(&mut read_half, &mut buf, &mut pending_rx).await {
                Ok(next) => next,
                Err(idle) => {
                    // Nothing was pending, so no client request is on
                    // this connection: the writer's next reservation
                    // fails before it writes (`not_sent`, redialled).
                    log_backend_exit(
                        &reader_exit_log,
                        &reader_addr,
                        format!(
                            "INFO backend connection to {reader_addr} {idle}; will redial on next request"
                        ),
                        false,
                    );
                    pending_rx.close();
                    while let Some((_, _, reply)) = pending_rx.recv().await {
                        let Some(reply) = reply else {
                            continue;
                        };
                        reader_clients_affected.store(true, std::sync::atomic::Ordering::Relaxed);
                        let _ = reply.send(Err(io::Error::other(
                            "backend connection poisoned after the request was written",
                        )));
                    }
                    reader_poisoned.notify_one();
                    return;
                }
            };
            let Some((tag, expect, reply)) = next else {
                return;
            };
            let result = timeout(
                UPSTREAM_IO_TIMEOUT,
                read_reply_and_shrink(&mut read_half, &mut buf, tag, expect),
            )
            .await
            .unwrap_or_else(|_| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "backend reply timed out",
                ))
            });

            let poisoned = result.is_err();
            if let Some(reply) = reply {
                if poisoned {
                    reader_clients_affected.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                let _ = reply.send(result);
            }
            if poisoned {
                // Issue #497: everything still queued behind the failed
                // reply was reserved *before* its frame was written (see
                // the writer's `pending_tx.send` below), so by now each of
                // those frames is on the wire, mid-write or in the batch
                // the writer is about to write (issue #2275), and the
                // node may already have applied it. Returning here and
                // just dropping the queue would resolve every one of them
                // as `RecvError`, which `SharedBackends::enqueue` maps to
                // `not_sent` — the marker INCR/CAS trust as "safe to
                // replay" (#272/#293), so the pipelined follow-ups of a
                // timed-out reply would be double-applied on the redial.
                // Close the queue first (so the writer's next reservation
                // fails before it writes — that one really is unsent),
                // then drain what was already reserved with a plain,
                // non-`not_sent` error.
                pending_rx.close();
                while let Some((_, _, reply)) = pending_rx.recv().await {
                    let Some(reply) = reply else {
                        continue;
                    };
                    reader_clients_affected.store(true, std::sync::atomic::Ordering::Relaxed);
                    let _ = reply.send(Err(io::Error::other(
                        "backend connection poisoned after the request was written",
                    )));
                }
                reader_poisoned.notify_one();
                return;
            }
        }
    });

    let mut next_tag: u32 = 0;
    // Distinguishes the two exit reasons for the log below: a broken/
    // timed-out stream (poison) versus every sender being dropped —
    // which now includes `SharedBackends::prune` retiring this address,
    // the case that previously leaked because `run_backend` used to hold
    // its own `Sender` clone and so `receiver.recv()` never returned
    // `None`. Holding no sender here is what lets a pruned, idle backend
    // wind down promptly instead.
    let mut poisoned_exit = false;

    // Issue #514: when the last frame went out, for the keep-alive timer.
    // The node re-arms its idle deadline whenever a full command arrives,
    // so "time since our last write" tracks its view of this connection's
    // idleness to within one network hop.
    let mut last_write = tokio::time::Instant::now();
    let keepalive_frame = frame_get(b"", KEEPALIVE_KEY);

    loop {
        let (frame, expect, reply) = tokio::select! {
            request = receiver.recv() => match request {
                Some(request) => (request.frame, request.expect, Some(request.reply)),
                None => break,
            },
            () = poisoned.notified() => {
                poisoned_exit = true;
                break;
            }
            // Issue #514: nothing written for a whole interval — probe the
            // node so its idle timeout never closes a connection we still
            // hold, and so a connection it *has* closed (restart, scale-in
            // ahead of the roster refresh) is found by this probe rather
            // than by the next client's request. Goes through the same
            // tag/reservation/write path as a request, so it is ordered
            // and accounted like one.
            () = tokio::time::sleep_until(last_write + keepalive_interval) => {
                (keepalive_frame.clone(), Expect::Value, None)
            }
        };

        // Issue #2275: one write for every frame already queued, not
        // two (header, body) per frame. Every request routed to this node
        // passes through this one loop, so per-frame syscalls were the
        // proxy's throughput ceiling. The first frame's slot is reserved
        // the way it always was, waiting for the in-flight cap. The ones
        // after it are taken only while a slot is free *right now*
        // (`try_reserve`): the reader pulls each reserved slot off the
        // queue and waits for its reply, and a frame that is reserved but
        // not yet written gets no reply, so a reservation that waited
        // behind it would wait for good.
        let mut batch = BackendWriteBatch::default();
        let tag = next_tag;
        next_tag = next_tag.wrapping_add(1);
        let (header, body) = substitute_tag(frame, tag);

        // Reserve the reply slot before writing: if the reader is gone
        // (poisoned), this fails and the request errors without touching
        // a desynced stream.
        if pending_tx.send((tag, expect, reply)).await.is_err() {
            poisoned_exit = true;
            break;
        }
        batch.push(&header, body);

        // A slot is reserved before its request is taken off `receiver`,
        // so a reservation that fails here leaves that request queued and
        // unsent (`not_sent` once the queue is dropped below). The frames
        // already reserved are written first, as a reserved frame always
        // was: the reader resolves every reserved slot as possibly
        // written.
        //
        // The price: when the write itself fails, every frame of the
        // batch resolves as possibly written, where one frame per write
        // left only the frame being written that way and the rest
        // `not_sent`. An INCR/CAS among them answers the client with an
        // error instead of being replayed on a redial. Nothing is applied
        // twice. The batch is at most `BACKEND_WRITE_BATCH_BYTES`, and the
        // frames it can hold were queued at the moment the node went away.
        let mut reader_gone = false;
        while batch.len() < BACKEND_WRITE_BATCH_BYTES {
            let permit = match pending_tx.try_reserve() {
                Ok(permit) => permit,
                Err(mpsc::error::TrySendError::Full(())) => break,
                Err(mpsc::error::TrySendError::Closed(())) => {
                    reader_gone = true;
                    break;
                }
            };
            let Ok(request) = receiver.try_recv() else {
                break;
            };
            let tag = next_tag;
            next_tag = next_tag.wrapping_add(1);
            let (header, body) = substitute_tag(request.frame, tag);
            permit.send((tag, request.expect, Some(request.reply)));
            batch.push(&header, body);
        }

        // Issue #420: bounded by `UPSTREAM_IO_TIMEOUT`, like every other
        // I/O site against this connection. A node that stops draining
        // its receive buffer while keeping the connection open would
        // otherwise park this write forever — the reader's own per-reply
        // timeout can't help here: `poisoned.notified()` above is only
        // checked between requests, not while a write is in flight, so
        // nothing would ever bring this task back around to notice it.
        // A write timeout is treated exactly like a write error: poison
        // and stop, so the slot clears and the next `enqueue` redials.
        //
        // Flushed inside the same timeout: over TLS, `write_all` can
        // return with ciphertext still buffered in rustls when the socket
        // is full, and nothing polls this stream for writing afterwards
        // (the reader only reads), so the tail of a large frame would
        // never reach the node, the reply would never come and the
        // reader's timeout would poison the connection. The client-facing
        // writes already go through `infra::write_all_within`, which
        // flushes for the same reason.
        let write_result = timeout(UPSTREAM_IO_TIMEOUT, batch.write_to(&mut write_half)).await;
        if !matches!(write_result, Ok(Ok(()))) {
            // The reader will observe the broken stream (or time out)
            // and poison; nothing more to write here.
            poisoned_exit = true;
            break;
        }
        last_write = tokio::time::Instant::now();
        if reader_gone {
            poisoned_exit = true;
            break;
        }
    }

    // The writer is done, whatever the reason, but the receiver would
    // live until `reader.await` below returns: up to a whole
    // `UPSTREAM_IO_TIMEOUT` when the reader is only now waiting for a
    // reply the node was late with. For that long `enqueue`'s send would
    // go on succeeding into a queue nobody serves, and the requests
    // already in it would wait. Close it, so a later send fails at once
    // (`enqueue` clears the slot and redials), and drop what was queued
    // so those requests resolve now. None of them was reserved on the
    // reader's queue or written, so each resolves as `RecvError`, which
    // `enqueue` maps to `not_sent` (safe to replay).
    receiver.close();
    while receiver.try_recv().is_ok() {}

    // Queue closed (handle dropped or poisoned): let the reader drain
    // what is still pending, then stop.
    drop(pending_tx);
    let _ = reader.await;

    // issue #192: name which backend went away — previously this task
    // exited silently and the operator only learned from a downstream
    // "backend connection is gone" error with no address attached. A
    // clean drain (every sender dropped, e.g. prune retired the address)
    // is expected teardown, not a fault, so it is logged differently.
    let clients_affected = clients_affected.load(std::sync::atomic::Ordering::Relaxed);
    log_backend_exit(
        &exit_log,
        &addr,
        backend_exit_log_line(&addr, poisoned_exit, clients_affected),
        backend_exit_is_poison(poisoned_exit, clients_affected),
    );

    // issue #192: eagerly clear this connection's slot and decrement the
    // `dialed` gauge right when the task actually exits, rather than
    // leaving it counted as live until some later caller's send against
    // it fails and `SharedBackends::enqueue` lazily notices.
    //
    // Exactly one `-1` must pair with this connection's dial `+1`, split
    // across three teardown shapes (the slot lock serializes them against
    // `enqueue`'s own recheck, so each sees a consistent slot):
    //   * slot still ours (`id == own_id`): we clear it and decrement.
    //   * slot holds a different id, or is already `None`: `enqueue`'s
    //     failed-send recheck already found this connection dead, cleared
    //     it and decremented (possibly redialing a replacement) — we must
    //     not decrement again.
    //   * slot gone entirely (`prune` dropped the map's only strong ref,
    //     which is what closed our queue): nobody else will account for
    //     this dial, so we decrement here.
    match slot.upgrade() {
        Some(slot) => {
            let mut guard = slot.lock().await;
            if guard.as_ref().is_some_and(|current| current.id == own_id) {
                *guard = None;
                dialed.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        None => {
            dialed.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// The reader's next reserved reply slot (`None` once the writer is gone
/// and the queue is drained), watching the socket while no reply is
/// pending for the node to close it (EOF) or to fail it; `Err` is what
/// happened, for the log line. Data arriving with nothing pending is a
/// desynced stream (the node never speaks unsolicited once
/// authenticated), so it counts as a failure too rather than being parsed
/// against a later reply. `biased` so a reservation that is already
/// queued is always taken first, and the idle read is a readiness poll
/// that consumes nothing unless it completes: a reservation winning the
/// `select!` leaves the stream untouched.
///
/// Issue #1892: the queue was empty when `select!` polled it, but the
/// writer runs on another thread and can reserve a request, write it and
/// be answered before this one polls the read — it only has to be
/// preempted for a node round trip in between. The read then returns the
/// start of that request's reply, which used to be taken for unsolicited
/// data: the connection was poisoned and the request failed as written
/// (an `E` for an INCR/CAS). So once data has arrived the queue is checked
/// again. The writer reserves before it writes, so any request the data
/// can answer is queued by now, and its reply is read on from the bytes
/// already in `buf`; only data with still nothing reserved is a desync
/// (and bytes that are not that reply fail its tag check).
async fn next_reply_slot<S: AsyncRead + Unpin, T>(
    stream: &mut S,
    buf: &mut BytesMut,
    pending: &mut mpsc::Receiver<T>,
) -> Result<Option<T>, String> {
    let mut chunk = [0u8; 64];
    let read = tokio::select! {
        biased;
        slot = pending.recv() => return Ok(slot),
        read = stream.read(&mut chunk) => read,
    };
    match read {
        Ok(0) => Err("closed by the node while idle".to_string()),
        Ok(n) => {
            buf.extend_from_slice(&chunk[..n]);
            pending
                .try_recv()
                .map(Some)
                .map_err(|_| "sent data with no request pending".to_string())
        }
        Err(error) => Err(format!("failed while idle ({error})")),
    }
}

/// Lines a backend address may log about its connections going away, per
/// `BACKEND_EXIT_LOG_WINDOW`. A node that closes every connection right
/// after the handshake resets the redial backoff each time, so without a
/// budget the line was written once per request.
const BACKEND_EXIT_LOG_LINES: u32 = 3;
const BACKEND_EXIT_LOG_WINDOW: Duration = Duration::from_secs(10);

/// One address's connection-line budgets. Issue #1824: the WARN for a
/// connection poisoned by a frame the node rejected is the diagnosis for a
/// real fault, so it has a budget of its own: a flapping address that
/// closes connections cleanly spends `ordinary` and cannot hide a
/// poisoning. Issue #2260: a failed dial (a TLS mismatch, a bad
/// certificate, a refused secret, a node at its connection cap) has one
/// too, so neither kind of exit line can hide why the next dial fails.
/// All stay bounded per window, so a dead or flapping address under load
/// still logs a bounded number of lines.
struct BackendExitLog {
    ordinary: LogLimiter,
    poison: LogLimiter,
    dial: LogLimiter,
}

impl BackendExitLog {
    fn new() -> Self {
        Self {
            ordinary: LogLimiter::new(BACKEND_EXIT_LOG_LINES, BACKEND_EXIT_LOG_WINDOW),
            poison: LogLimiter::new(BACKEND_EXIT_LOG_LINES, BACKEND_EXIT_LOG_WINDOW),
            dial: LogLimiter::new(BACKEND_EXIT_LOG_LINES, BACKEND_EXIT_LOG_WINDOW),
        }
    }

    /// Like `take_summary`, but only for counts whose window has ended by
    /// `now` (a live address that stopped flapping).
    fn take_summary_after_window(&self, addr: &str, now: tokio::time::Instant) -> Option<String> {
        let suppressed = self.ordinary.take_suppressed_after_window(now)
            + self.poison.take_suppressed_after_window(now)
            + self.dial.take_suppressed_after_window(now);
        (suppressed > 0).then(|| backend_exit_summary(addr, suppressed))
    }

    /// The summary line for lines that were counted and never written,
    /// `None` when there are none; takes the counts.
    fn take_summary(&self, addr: &str) -> Option<String> {
        let suppressed = self.ordinary.take_suppressed()
            + self.poison.take_suppressed()
            + self.dial.take_suppressed();
        (suppressed > 0).then(|| backend_exit_summary(addr, suppressed))
    }
}

fn backend_exit_summary(addr: &str, suppressed: u64) -> String {
    format!("WARN {suppressed} more backend connection lines for {addr} (not logged individually)")
}

/// What to write for one backend exit line at `now`: nothing when the
/// address's budget is spent (the line is counted), otherwise the line,
/// preceded by a summary of the lines dropped since the last one written.
fn backend_exit_lines(
    log: &BackendExitLog,
    addr: &str,
    line: String,
    poison: bool,
    now: tokio::time::Instant,
) -> Vec<String> {
    let limiter = if poison { &log.poison } else { &log.ordinary };
    limited_backend_lines(limiter, addr, line, now)
}

/// `line` through `limiter` at `now`: nothing when its budget is spent (the
/// line is counted), otherwise the line, preceded by a summary of the lines
/// dropped since the last one written.
fn limited_backend_lines(
    limiter: &LogLimiter,
    addr: &str,
    line: String,
    now: tokio::time::Instant,
) -> Vec<String> {
    let Some(suppressed) = limiter.admit_at(now) else {
        return Vec::new();
    };
    if suppressed > 0 {
        vec![backend_exit_summary(addr, suppressed), line]
    } else {
        vec![line]
    }
}

/// The `WARN` line for a failed dial to a backend (the TCP connect, the TLS
/// handshake or the tagged `A`): the error, plus the plaintext hint when it
/// looks like a TLS-only node hanging up on a plaintext dial.
fn backend_dial_failure_line(
    addr: &str,
    tls_connector: &Option<TlsConnector>,
    error: &io::Error,
) -> String {
    format!(
        "WARN dial to backend {addr} failed: {error}{}",
        plaintext_hint(tls_connector, error)
    )
}

/// What to write for one failed dial to `addr` at `now`, under the
/// address's dial budget (see `limited_backend_lines`).
fn backend_dial_failure_lines(
    log: &BackendExitLog,
    addr: &str,
    tls_connector: &Option<TlsConnector>,
    error: &io::Error,
    now: tokio::time::Instant,
) -> Vec<String> {
    let line = backend_dial_failure_line(addr, tls_connector, error);
    limited_backend_lines(&log.dial, addr, line, now)
}

fn log_backend_exit(log: &BackendExitLog, addr: &str, line: String, poison: bool) {
    for line in backend_exit_lines(log, addr, line, poison, tokio::time::Instant::now()) {
        eprintln!("{line}");
    }
}

/// Whether the exit line is the WARN for a poison that failed a client's
/// request (`backend_exit_log_line` writes it at `WARN`), which has its
/// own budget.
fn backend_exit_is_poison(poisoned_exit: bool, clients_affected: bool) -> bool {
    poisoned_exit && clients_affected
}

/// `run_backend`'s exit line. Issue #514: a connection that died with
/// only our own keep-alive probe on it — no client request was resolved
/// with an error — is an idle-side loss (the node closed it, restarted,
/// left, or stopped answering; the next request simply redials), logged
/// at `INFO`. `WARN` is reserved for a poison that failed at least one
/// client's request.
fn backend_exit_log_line(addr: &str, poisoned_exit: bool, clients_affected: bool) -> String {
    if !poisoned_exit {
        format!("INFO backend connection to {addr} closed; no callers remain")
    } else if clients_affected {
        format!("WARN backend connection to {addr} poisoned; will redial on next request")
    } else {
        format!("INFO backend connection to {addr} lost while idle; will redial on next request")
    }
}

/// The `{tag}` placeholder the framers leave in the header, replaced
/// with the connection's own sequence tag at send time (the tag must be
/// chosen by the connection task — requests are queued before their
/// send order, and with it their tag, is known).
const TAG_PLACEHOLDER: &str = "{tag}";

/// The most bytes `frame` takes on the wire once `substitute_tag` has put a
/// connection tag in its header.
fn backend_frame_wire_bound(frame: &Bytes) -> usize {
    frame
        .len()
        .saturating_sub(TAG_PLACEHOLDER.len())
        .saturating_add(TAG_MAX_DIGITS)
}

/// Issue #2275: the frames one pass of `run_backend`'s writer sends,
/// in tag order. Headers and short bodies are copied into one buffer.
/// A body of `BACKEND_WRITE_COPY_MAX` or more stays in its own buffer
/// and is written between the copied parts around it, so a large value
/// still goes to the socket uncopied.
#[derive(Default)]
struct BackendWriteBatch {
    /// Parts already closed off by a large body, in order.
    parts: Vec<Bytes>,
    /// Copied bytes after the last part.
    staged: Vec<u8>,
    /// Every frame byte in the batch, copied or not.
    len: usize,
}

impl BackendWriteBatch {
    fn push(&mut self, header: &[u8], body: Bytes) {
        self.len += header.len() + body.len();
        self.staged.extend_from_slice(header);
        if body.len() >= BACKEND_WRITE_COPY_MAX {
            self.parts
                .push(Bytes::from(std::mem::take(&mut self.staged)));
            self.parts.push(body);
        } else {
            self.staged.extend_from_slice(&body);
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    async fn write_to<W: tokio::io::AsyncWrite + Unpin>(self, writer: &mut W) -> io::Result<()> {
        for part in self
            .parts
            .iter()
            .chain(std::iter::once(&Bytes::from(self.staged)))
        {
            if part.is_empty() {
                continue;
            }
            #[cfg(test)]
            BACKEND_WRITES.with(|writes| writes.set(writes.get() + 1));
            writer.write_all(part).await?;
        }
        writer.flush().await
    }
}

// How many `write_all` calls backend writers have made on the current
// thread, for the tests that check queued frames go out in one write.
#[cfg(test)]
thread_local! {
    static BACKEND_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Splits `frame` into its header — with `{tag}` substituted for `tag` —
/// and its body, so the body need not be copied after the new header:
/// `BackendWriteBatch` copies a short one into its batch and writes a
/// long one from this slice as it is.
///
/// Issue #335: this used to `extend_from_slice` the body onto the
/// rebuilt header and return the result as a single `Bytes`, which
/// recopies the *entire* body (up to `MAX_VALUE_SIZE`, 1MiB) on every
/// request just to attach a handful of substituted header bytes ahead
/// of it — on top of the copy that already assembled `frame` itself.
/// The body never changes here, so it is returned as a slice of `frame`
/// instead: `Bytes::slice` is a cheap refcount bump over the same
/// backing allocation, not a copy, so it costs the same whether the
/// body is empty or at the size limit.
fn substitute_tag(frame: Bytes, tag: u32) -> (Bytes, Bytes) {
    let header_end = frame
        .iter()
        .position(|byte| *byte == b'\n')
        .expect("framers always emit a complete header");
    let header =
        String::from_utf8(frame[..header_end].to_vec()).expect("framers always emit ASCII headers");
    let header = header.replace(TAG_PLACEHOLDER, &tag.to_string());
    let mut header = header.into_bytes();
    header.push(b'\n');
    let body = frame.slice(header_end + 1..);
    (header.into(), body)
}

/// `read_reply`, then gives a read buffer that grew for a large reply back
/// (`shrink_drained_buffer`). A backend connection is long-lived and its
/// buffer is not charged against anything: after one 16 MiB `M` it would
/// keep most of that allocated until the connection closes. The values
/// already split off the buffer keep their own allocation alive only as
/// long as a reply holds them.
async fn read_reply_and_shrink<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
    tag: u32,
    expect: Expect,
) -> io::Result<NodeReply> {
    let reply = read_reply(stream, buf, tag, expect).await;
    shrink_drained_buffer(buf);
    reply
}

async fn read_reply<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
    tag: u32,
    expect: Expect,
) -> io::Result<NodeReply> {
    // Only `M` lists a token that can run to eight digits per key. `O` and
    // `Y` take two bytes a key, 700 KB for the most keys a frame holds, and
    // every other header is a few fields, so a backend that rambles on in
    // answer to a `G` is still cut off at the request bound.
    let header_limit = match expect {
        Expect::Multi => MAX_MULTI_REPLY_HEADER_BYTES,
        _ => MAX_REQUEST_SIZE,
    };
    let line = read_line_up_to(stream, buf, header_limit).await?;
    let mut parts = line.split(' ');
    let marker = parts.next().unwrap_or_default();

    // `B` is unsolicited and untagged; everything else must echo the tag
    // as its last field.
    if marker == "B" {
        return Err(io::Error::other("backend answered busy"));
    }

    // A node refuses a request it will not run (one it cannot parse, such
    // as a frame an older node does not know, or one over its size limit)
    // with the bare `En\n`, never a tagged form, and then closes the
    // connection. It reads, runs and answers a connection's requests one at
    // a time, in order, so by the time it refuses one every earlier reply
    // has been written: the `En` answers the oldest request still waiting,
    // which is the one this read is for. The close that follows reaches the
    // reader as an end of stream, handled like any other close of the
    // connection: what is still reserved behind this request fails as
    // written-but-unanswered, and the next request redials.
    if line == "En" {
        return Ok(NodeReply::Error);
    }

    let fields: Vec<&str> = parts.collect();

    // Issue #128 measurement prototype: `M`'s roster is variable-length
    // (`n` per-key tokens, not `V`/`I`'s fixed field count), so it's
    // decoded here rather than joining the generic `(marker, fields)`
    // match below.
    if marker == "M" {
        let (tag_field, rest) = fields
            .split_last()
            .ok_or_else(|| invalid("malformed M reply"))?;
        if *tag_field != tag.to_string() {
            return Err(invalid(&format!(
                "backend reply tag mismatch: expected {tag}, got {tag_field}"
            )));
        }

        let (count_field, roster) = rest
            .split_first()
            .ok_or_else(|| invalid("malformed M reply"))?;
        let count = parse_length_field(count_field)?;
        if roster.len() != count {
            return Err(invalid("M roster length does not match its own count"));
        }

        enum RosterToken {
            Value(usize),
            Miss,
            WrongNode,
        }

        let mut total_value_bytes: usize = 0;
        let tokens = roster
            .iter()
            .map(|token| match *token {
                "-" => Ok(RosterToken::Miss),
                "W" => Ok(RosterToken::WrongNode),
                length => {
                    let length = parse_length_field(length)?;
                    total_value_bytes = total_value_bytes
                        .checked_add(length)
                        .ok_or_else(|| invalid("M roster value length overflow"))?;
                    Ok(RosterToken::Value(length))
                }
            })
            .collect::<io::Result<Vec<_>>>()?;

        if total_value_bytes > MAX_MULTI_REPLY_VALUE_BYTES {
            return Err(invalid("M reply values exceed the multi-reply limit"));
        }

        read_exact_into(stream, buf, total_value_bytes).await?;
        let mut body = buf.split_to(total_value_bytes).freeze();

        let entries = tokens
            .into_iter()
            .map(|token| match token {
                RosterToken::Value(length) => ProxyMultiEntry::Value(body.split_to(length)),
                RosterToken::Miss => ProxyMultiEntry::Miss,
                RosterToken::WrongNode => ProxyMultiEntry::WrongNode,
            })
            .collect();

        let reply = NodeReply::Multi(entries);
        if !matches!(expect, Expect::Multi) {
            return Err(invalid("backend reply does not fit the request"));
        }
        return Ok(reply);
    }

    // Issue #150: `O`'s roster is variable-length like `M`'s, but has no
    // body — a set has nothing to echo back.
    if marker == "O" {
        let (tag_field, rest) = fields
            .split_last()
            .ok_or_else(|| invalid("malformed O reply"))?;
        if *tag_field != tag.to_string() {
            return Err(invalid(&format!(
                "backend reply tag mismatch: expected {tag}, got {tag_field}"
            )));
        }

        let (count_field, roster) = rest
            .split_first()
            .ok_or_else(|| invalid("malformed O reply"))?;
        let count = parse_length_field(count_field)?;
        if roster.len() != count {
            return Err(invalid("O roster length does not match its own count"));
        }

        let entries = roster
            .iter()
            .map(|token| match *token {
                "S" => Ok(ProxyAckEntry::Stored),
                "W" => Ok(ProxyAckEntry::WrongNode),
                _ => Err(invalid("malformed O roster token")),
            })
            .collect::<io::Result<Vec<_>>>()?;

        let reply = NodeReply::MultiAck(entries);
        if !matches!(expect, Expect::MultiAck) {
            return Err(invalid("backend reply does not fit the request"));
        }
        return Ok(reply);
    }

    // Issue #871: `Y`'s roster is variable-length like `O`'s, with no body.
    if marker == "Y" {
        let (tag_field, rest) = fields
            .split_last()
            .ok_or_else(|| invalid("malformed Y reply"))?;
        if *tag_field != tag.to_string() {
            return Err(invalid(&format!(
                "backend reply tag mismatch: expected {tag}, got {tag_field}"
            )));
        }

        let (count_field, roster) = rest
            .split_first()
            .ok_or_else(|| invalid("malformed Y reply"))?;
        let count = parse_length_field(count_field)?;
        if roster.len() != count {
            return Err(invalid("Y roster length does not match its own count"));
        }

        let entries = roster
            .iter()
            .map(|token| match *token {
                "S" => Ok(ProxyMultiEntry::Value(Bytes::new())),
                "N" => Ok(ProxyMultiEntry::Miss),
                "W" => Ok(ProxyMultiEntry::WrongNode),
                _ => Err(invalid("malformed Y roster token")),
            })
            .collect::<io::Result<Vec<_>>>()?;

        let reply = NodeReply::MultiTouch(entries);
        if !matches!(expect, Expect::MultiTouch) {
            return Err(invalid("backend reply does not fit the request"));
        }
        return Ok(reply);
    }

    // Issue #129: `I`'s header carries an extra optional `<ttl>` field
    // ahead of the tag — same "present-but-unlabeled trailing field"
    // shape `S`'s own optional TTL has, but backend connections are
    // *always* tagged (`BackendHandle::connect` negotiates `T`), so there
    // is no untagged case to disambiguate against here: `[length,
    // tag_field]` is untimed, `[length, ttl_field, tag_field]` carries a
    // TTL.
    let (echoed, value_length, ttl) = match (marker, fields.as_slice()) {
        ("V", [length, tag_field]) => (*tag_field, Some(parse_length_field(length)?), None),
        ("V", [length, ttl_field, tag_field]) => (
            *tag_field,
            Some(parse_length_field(length)?),
            Some(parse_length_field(ttl_field)? as u64),
        ),
        ("I", [length, tag_field]) => (*tag_field, Some(parse_length_field(length)?), None),
        ("I", [length, ttl_field, tag_field]) => (
            *tag_field,
            Some(parse_length_field(length)?),
            Some(parse_length_field(ttl_field)? as u64),
        ),
        ("S" | "D" | "N" | "T" | "W" | "C" | "E", [tag_field]) => (*tag_field, None, None),
        _ => return Err(invalid(&format!("malformed backend reply: {line:?}"))),
    };
    if echoed != tag.to_string() {
        return Err(invalid(&format!(
            "backend reply tag mismatch: expected {tag}, got {echoed}"
        )));
    }

    let reply = match (marker, value_length) {
        ("V", Some(length)) => {
            if length > MAX_REQUEST_SIZE {
                return Err(invalid("backend value exceeds the request-size limit"));
            }
            read_exact_into(stream, buf, length).await?;
            let value = buf.split_to(length).freeze();
            match ttl {
                Some(ttl) => NodeReply::Touched(value, ttl),
                None => NodeReply::Value(value),
            }
        }
        ("I", Some(length)) => {
            if length > MAX_REQUEST_SIZE {
                return Err(invalid("backend value exceeds the request-size limit"));
            }
            read_exact_into(stream, buf, length).await?;
            NodeReply::Incremented(buf.split_to(length).freeze(), ttl)
        }
        ("N", _) => NodeReply::NotFound,
        ("T", _) => NodeReply::NotNumeric,
        ("S", _) => NodeReply::Stored,
        ("D", _) => NodeReply::Deleted,
        ("C", _) => NodeReply::Cleared,
        ("W", _) => NodeReply::WrongNode,
        ("E", _) => NodeReply::Error,
        _ => unreachable!("matched above"),
    };

    // A reply shape `expect` rules out means a desynced stream, not a
    // negotiable answer.
    let shape_ok = matches!(
        (&reply, expect),
        (
            NodeReply::Value(_) | NodeReply::NotFound | NodeReply::WrongNode | NodeReply::Error,
            Expect::Value
        ) | (
            NodeReply::Value(_)
                | NodeReply::Touched(..)
                | NodeReply::NotFound
                | NodeReply::WrongNode
                | NodeReply::Error,
            Expect::Touched
        ) | (
            NodeReply::Stored | NodeReply::NotFound | NodeReply::WrongNode | NodeReply::Error,
            Expect::Touch
        ) | (
            NodeReply::Stored | NodeReply::WrongNode | NodeReply::Error,
            Expect::Stored
        ) | (
            NodeReply::Deleted | NodeReply::NotFound | NodeReply::WrongNode | NodeReply::Error,
            Expect::Deleted
        ) | (NodeReply::Cleared | NodeReply::Error, Expect::Cleared)
            | (
                NodeReply::Incremented(..)
                    | NodeReply::NotFound
                    | NodeReply::NotNumeric
                    | NodeReply::WrongNode
                    | NodeReply::Error,
                Expect::Incremented
            )
            | (
                NodeReply::Stored | NodeReply::NotFound | NodeReply::WrongNode | NodeReply::Error,
                Expect::CasSet
            )
            | (NodeReply::Error, Expect::Multi)
            | (NodeReply::Error, Expect::MultiAck)
            | (NodeReply::Error, Expect::MultiTouch)
    );
    if !shape_ok {
        return Err(invalid("backend reply does not fit the request"));
    }

    Ok(reply)
}

// ─── backend frame builders (proxy → node, always tagged) ────────────

fn frame_get(namespace: &[u8], key: &[u8]) -> Bytes {
    let mut frame = if namespace.is_empty() {
        format!("G {} {TAG_PLACEHOLDER}\n", key.len()).into_bytes()
    } else {
        format!("g {} {} {TAG_PLACEHOLDER}\n", namespace.len(), key.len()).into_bytes()
    };
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.into()
}

/// `" <len>"` for every key, in one `String`: building it from a `format!`
/// per key allocated once per key (about 350,000 times for a 1 MiB frame of
/// one-byte keys).
fn key_length_fields(keys: &[Bytes]) -> String {
    let mut fields = String::with_capacity(keys.len() * 2);
    for key in keys {
        let _ = write!(fields, " {}", key.len());
    }
    fields
}

/// Issue #128 measurement prototype: one sub-frame per owner, carrying
/// only that owner's slice of the original request's keys — see
/// `dispatch_request`'s `Request::MultiGet` arm.
fn frame_multi_get(namespace: &[u8], keys: &[Bytes]) -> Bytes {
    let key_lengths = key_length_fields(keys);
    let mut frame = format!(
        "m {} {}{key_lengths} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        keys.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    for key in keys {
        frame.extend_from_slice(key);
    }
    frame.into()
}

/// Issue #150: one sub-frame per involved owner *address* — see
/// `dispatch_request`'s `Request::MultiSet` arm for why grouping is by
/// address rather than by rank (a batch's keys can put the same node in
/// different roles). One shared `ttl` for the whole frame.
fn frame_multi_set(namespace: &[u8], keys: &[Bytes], values: &[Bytes], ttl: Option<u64>) -> Bytes {
    // One growing `String`, not one per pair: a 1 MiB frame holds up to
    // ~175,000 pairs.
    let mut lengths = String::with_capacity(keys.len() * 4);
    for (key, value) in keys.iter().zip(values) {
        let _ = write!(lengths, " {} {}", key.len(), value.len());
    }
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let mut frame = format!(
        "o {} {}{lengths}{ttl_field} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        keys.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    for (key, value) in keys.iter().zip(values) {
        frame.extend_from_slice(key);
        frame.extend_from_slice(value);
    }
    frame.into()
}

/// Files one key's leg under an address group. A key's owners can share an
/// address (two roster names on one IP:port, as when a node restarts under
/// a new name while its old entry is still registered), so ranks 0 and 1
/// of the same key land in one group; the node must be sent that key once,
/// not once per rank. The caller files a key's ranks consecutively, best
/// first, so a repeat is always the group's last leg — and the leg already
/// there keeps its primary flag.
fn push_leg(legs: &mut Vec<(usize, bool)>, position: usize, is_primary: bool) {
    if legs.last().is_some_and(|&(last, _)| last == position) {
        return;
    }
    legs.push((position, is_primary));
}

/// One address's share of an `o` batch: the address and its legs.
type SetGroup = (String, Vec<(usize, bool)>);

/// Files `positions` of an `o` batch under every owner address of each key:
/// the positions that have no owner at all (an empty ring) and, per
/// address, the `(position, is that address the key's primary)` legs to
/// put in its sub-frame. Shared by the first dispatch and `retry_multi_set`.
fn plan_multi_set(
    ring: &RingView,
    namespace: &[u8],
    keys: &[Bytes],
    positions: impl IntoIterator<Item = usize>,
) -> (Vec<usize>, Vec<SetGroup>) {
    let mut groups: AddrGroups<Vec<(usize, bool)>> = AddrGroups::new(ring);
    let mut missing = Vec::new();
    let mut top = Vec::new();
    let namespace_hash = NamespaceHash::of(namespace);
    for position in positions {
        ring.rank_owners(namespace_hash, &keys[position], ring.replication, &mut top);
        if top.is_empty() {
            missing.push(position);
            continue;
        }
        for (rank, &(_, owner)) in top.iter().enumerate() {
            push_leg(groups.group_for(owner), position, rank == 0);
        }
    }
    (missing, groups.into_named())
}

/// Issue #871: one `y` sub-frame per involved owner address and role — see
/// `plan_multi_touch`. No `ttl` asks the node to remove the TTL; `get` adds
/// the `G` token.
fn frame_multi_touch(namespace: &[u8], keys: &[Bytes], ttl: Option<u64>, get: bool) -> Bytes {
    let key_lengths = key_length_fields(keys);
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let get_field = if get { " G" } else { "" };
    let mut frame = format!(
        "y {} {}{key_lengths}{ttl_field}{get_field} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        keys.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    for key in keys {
        frame.extend_from_slice(key);
    }
    frame.into()
}

fn frame_set(namespace: &[u8], key: &[u8], value: &[u8], ttl: Option<u64>) -> Bytes {
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let mut frame = if namespace.is_empty() {
        format!(
            "S {} {}{ttl_field} {TAG_PLACEHOLDER}\n",
            key.len(),
            value.len()
        )
        .into_bytes()
    } else {
        format!(
            "s {} {} {}{ttl_field} {TAG_PLACEHOLDER}\n",
            namespace.len(),
            key.len(),
            value.len()
        )
        .into_bytes()
    };
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.extend_from_slice(value);
    frame.into()
}

fn frame_delete(namespace: &[u8], key: &[u8]) -> Bytes {
    let mut frame = if namespace.is_empty() {
        format!("D {} {TAG_PLACEHOLDER}\n", key.len()).into_bytes()
    } else {
        format!("d {} {} {TAG_PLACEHOLDER}\n", namespace.len(), key.len()).into_bytes()
    };
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.into()
}

/// Issue #824: always the lowercase, namespaced `t`. No `ttl` asks the
/// node to remove the TTL; `get` adds the `G` token.
fn frame_touch(namespace: &[u8], key: &[u8], ttl: Option<u64>, get: bool) -> Bytes {
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let get_field = if get { " G" } else { "" };
    let mut frame = format!(
        "t {} {}{ttl_field}{get_field} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        key.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.into()
}

/// Issue #129: always the lowercase, namespaced `i` — `INCR` has no
/// uppercase legacy form (see `Request::Incr`'s doc comment).
fn frame_incr(namespace: &[u8], key: &[u8], delta: i64) -> Bytes {
    let mut frame = format!(
        "i {} {} {delta} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        key.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.into()
}

/// Issue #141: `<cond>`'s wire form for the outgoing `k`/`x` frame — the
/// exact inverse of `parse_cas_condition_field`.
fn cas_condition_field(condition: CasCondition) -> String {
    match condition {
        CasCondition::Absent => "A".to_string(),
        CasCondition::Present => "P".to_string(),
        CasCondition::Digest(digest) => digest.iter().map(|byte| format!("{byte:02x}")).collect(),
    }
}

/// Issue #141: always the lowercase, namespaced `k` — like `INCR`, this
/// op has no uppercase legacy form.
fn frame_cas_set(
    namespace: &[u8],
    key: &[u8],
    condition: CasCondition,
    value: &[u8],
    ttl: Option<u64>,
) -> Bytes {
    let cond = cas_condition_field(condition);
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let mut frame = format!(
        "k {} {} {} {cond}{ttl_field} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        key.len(),
        value.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.extend_from_slice(value);
    frame.into()
}

/// Issue #141: always the lowercase, namespaced `x`.
fn frame_cas_delete(namespace: &[u8], key: &[u8], expected_digest: [u8; 16]) -> Bytes {
    let cond = cas_condition_field(CasCondition::Digest(expected_digest));
    let mut frame = format!(
        "x {} {} {cond} {TAG_PLACEHOLDER}\n",
        namespace.len(),
        key.len()
    )
    .into_bytes();
    frame.extend_from_slice(namespace);
    frame.extend_from_slice(key);
    frame.into()
}

fn frame_clear(namespace: &[u8]) -> Bytes {
    let mut frame = format!("c {} {TAG_PLACEHOLDER}\n", namespace.len()).into_bytes();
    frame.extend_from_slice(namespace);
    frame.into()
}

fn frame_clear_all() -> Bytes {
    format!("F {TAG_PLACEHOLDER}\n").into_bytes().into()
}

// ─── request drivers ─────────────────────────────────────────────────

/// Issue #272: marks an `io::Error` returned by `SharedBackends::enqueue`
/// as one where the frame provably never reached the backend's socket —
/// a dial failure, the dial backoff fast-fail, or the request never got
/// pulled off `run_backend`'s queue (and so never reached
/// `write_half.write_all`) before the connection poisoned. Issue #497:
/// a request that *was* reserved on the reader's queue is never in this
/// class — once the reader poisons it drains that queue with a plain
/// error, because each of those frames was written, mid-write or in the
/// batch about to be written (issue #2275), and may have been applied. Wraps the
/// original error rather than replacing it, so logging still shows the
/// real cause; `request_not_sent` is how a caller tests for the marker.
/// Mirrors `sdk/go`'s `errRequestNotSent` (issue #225) — the same
/// "definitely not sent" vs. "possibly sent" split, applied here instead
/// of at the SDK layer.
#[derive(Debug)]
struct RequestNotSent(io::Error);

impl std::fmt::Display for RequestNotSent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::error::Error for RequestNotSent {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// Wraps `error` with the `RequestNotSent` marker (see its doc comment).
fn not_sent(error: io::Error) -> io::Error {
    io::Error::other(RequestNotSent(error))
}

/// Whether `error` (from `SharedBackends::enqueue`) was wrapped by
/// `not_sent` — i.e. the frame provably never reached the backend's
/// socket, so a non-idempotent caller (INCR — issue #272) may safely
/// retry it. Any other error means the frame may have reached the wire
/// and must not be replayed.
fn request_not_sent(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|inner| inner.downcast_ref::<RequestNotSent>().is_some())
}

/// Issue #110: the proxy-wide backend pool — one shared, tagged,
/// pipelined connection per node, multiplexing every client
/// connection's traffic. (#109 kept one per client connection per node,
/// which merely moved the fleet's connection count one hop; sharing is
/// what collapses it to "proxy count × nodes".)
///
/// Dialing is per-address: the outer map lock is only ever held to
/// fetch/insert an address's slot, and the dial itself happens under
/// that slot's own async mutex — so one node being slow to accept
/// never blocks traffic to the others, and concurrent first-users of
/// the same node coalesce onto a single dial instead of racing.
struct SharedBackends {
    slots: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<Option<BackendHandle>>>>>,
    /// Issue #124: live backend connections, for the metrics gauge —
    /// incremented on a successful dial, decremented when the
    /// connection's own task exits (issue #192: eagerly, not merely
    /// lazily on some later caller's failed send). `Arc`-wrapped so a
    /// clone can be moved into `run_backend`, which does that decrement
    /// itself.
    dialed: Arc<std::sync::atomic::AtomicUsize>,
    /// Issue #177: when an address's last dial attempt failed, and how
    /// long ago — `enqueue` fails fast against `DIAL_BACKOFF` instead of
    /// re-dialing. Cleared on the next successful dial to that address.
    dial_failures: std::sync::Mutex<HashMap<String, std::time::Instant>>,
    /// Issue #514: passed to every `run_backend` this pool dials —
    /// `BACKEND_KEEPALIVE_INTERVAL` in production, shortened only by
    /// tests that exercise the keep-alive itself (`with_keepalive_interval`).
    keepalive_interval: Duration,
    /// Per address, the budget of its backend exit lines. It has to
    /// outlive the connection: the one that flaps is replaced by a new
    /// task each time.
    exit_logs: std::sync::Mutex<HashMap<String, Arc<BackendExitLog>>>,
}

impl SharedBackends {
    fn new() -> Self {
        Self::with_keepalive_interval(BACKEND_KEEPALIVE_INTERVAL)
    }

    fn with_keepalive_interval(keepalive_interval: Duration) -> Self {
        Self {
            slots: std::sync::Mutex::new(HashMap::new()),
            dialed: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            dial_failures: std::sync::Mutex::new(HashMap::new()),
            keepalive_interval,
            exit_logs: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn exit_log(&self, addr: &str) -> Arc<BackendExitLog> {
        let mut logs = self
            .exit_logs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(
            logs.entry(addr.to_string())
                .or_insert_with(|| Arc::new(BackendExitLog::new())),
        )
    }

    fn slot(&self, addr: &str) -> Arc<tokio::sync::Mutex<Option<BackendHandle>>> {
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(slots.entry(addr.to_string()).or_default())
    }

    /// Issue #177: whether `addr`'s most recent dial attempt failed
    /// within the last `DIAL_BACKOFF`.
    fn dial_recently_failed(&self, addr: &str) -> bool {
        let failures = self
            .dial_failures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        failures
            .get(addr)
            .is_some_and(|at| at.elapsed() < DIAL_BACKOFF)
    }

    fn note_dial_failure(&self, addr: &str) {
        let mut failures = self
            .dial_failures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        failures.insert(addr.to_string(), std::time::Instant::now());
    }

    fn note_dial_success(&self, addr: &str) {
        let mut failures = self
            .dial_failures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        failures.remove(addr);
    }

    /// Issue #220: drops `slots`/`dial_failures` entries for addresses no
    /// longer present in `ring` — otherwise a long-running proxy in an
    /// autoscaling deployment (ECS/EKS) accumulates one entry per address
    /// the cluster has ever used, growing without bound.
    ///
    /// Safe against a connection in flight on a pruned address: `slot()`
    /// callers (and `run_backend`'s own teardown) hold their own `Arc`
    /// clone of that address's slot, independent of the map entry, so
    /// dropping the entry here neither drops nor disturbs a live
    /// connection — it just stops being reachable through this map. If
    /// the address later rejoins the ring, the next `slot()` call for it
    /// creates a fresh, empty entry and redials, exactly as it would for
    /// an address seen for the first time. `dialed` accounting is
    /// unaffected: it is tracked by `run_backend`'s own teardown (see
    /// issue #192) against the specific handle it owns, not by map
    /// membership.
    fn prune(&self, ring: &RingView) {
        let live = ring.all_addresses();
        {
            let mut slots = self
                .slots
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slots.retain(|addr, _| live.contains(addr));
        }
        {
            let mut failures = self
                .dial_failures
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            failures.retain(|addr, _| live.contains(addr));
        }
        for line in self.prune_exit_logs(&live, tokio::time::Instant::now()) {
            eprintln!("{line}");
        }
    }

    /// Drops the exit budgets of addresses not in `live`. Issue #1824:
    /// lines an address still had counted and unwritten are returned as
    /// summary lines for the caller to write, or they never would be.
    /// A live address whose window has ended with lines still counted
    /// (the flapping stopped) gets its summary now too, and its count
    /// reset; its entry stays.
    fn prune_exit_logs(&self, live: &[String], now: tokio::time::Instant) -> Vec<String> {
        let mut logs = self
            .exit_logs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let summaries = logs
            .iter()
            .filter_map(|(addr, log)| {
                if live.contains(addr) {
                    log.take_summary_after_window(addr, now)
                } else {
                    log.take_summary(addr)
                }
            })
            .collect();
        logs.retain(|addr, _| live.contains(addr));
        summaries
    }

    /// Enqueues one tag-checked request on `addr`'s shared connection
    /// (dialing it if needed) and returns the pending reply.
    ///
    /// This is the ordering-critical half of a request (see
    /// `handle_client`'s dispatch note): one client's requests are
    /// enqueued sequentially by its reader, so they enter this queue —
    /// and the wire — in that client's request order; different
    /// clients' requests interleave in arrival order, which is exactly
    /// a node's own accept-order semantics. A dial failure resolves the
    /// pending reply immediately with the error.
    async fn enqueue(
        &self,
        context: &ProxyContext,
        addr: &str,
        frame: Bytes,
        expect: Expect,
    ) -> PendingReply {
        // A node answers a request over `MAX_REQUEST_SIZE` with a bare `En`
        // and closes the connection, which this one shares with every other
        // client of the proxy: their requests already written on it would
        // fail with an unknown outcome. Whatever built the frame, one that
        // would not fit is never written.
        let wire_bound = backend_frame_wire_bound(&frame);
        if wire_bound > MAX_REQUEST_SIZE {
            return PendingReply::failed(not_sent(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "request for {addr} would be {wire_bound} bytes, over the node's \
                     {MAX_REQUEST_SIZE}-byte limit"
                ),
            )));
        }

        // Issue #177: a fast-fail check before even touching the
        // per-address slot lock — a black-holed address that just
        // failed shouldn't make every concurrent caller queue up behind
        // the lock only to hit the same backoff once they get it.
        if self.dial_recently_failed(addr) {
            return PendingReply::failed(not_sent(dial_backoff_error(addr)));
        }

        let slot = self.slot(addr);

        // Two passes: a cached handle whose task has exited (the node's
        // idle timeout closed the connection, or an earlier request
        // poisoned it) is detected by the failed queue send, dropped —
        // only if it is still the *same* handle, another client may
        // have redialed already — and replaced by a fresh dial.
        for _ in 0..2 {
            let handle = {
                let mut guard = slot.lock().await;
                match guard.as_ref() {
                    Some(handle) => handle.clone(),
                    None => {
                        // Recheck under the lock: another task may have
                        // just recorded a failure (or a success) for
                        // this address while we were waiting for it —
                        // this is what bounds concurrent first-dialers
                        // of a dead address to one real dial, the rest
                        // fail fast on the recheck instead of each
                        // paying their own `UPSTREAM_IO_TIMEOUT`.
                        if self.dial_recently_failed(addr) {
                            return PendingReply::failed(not_sent(dial_backoff_error(addr)));
                        }
                        let exit_log = self.exit_log(addr);
                        match BackendHandle::connect(
                            addr,
                            &context.secret,
                            &context.tls_connector,
                            Arc::clone(&slot),
                            Arc::clone(&self.dialed),
                            self.keepalive_interval,
                            Arc::clone(&exit_log),
                        )
                        .await
                        {
                            Ok(handle) => {
                                *guard = Some(handle.clone());
                                self.dialed
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                self.note_dial_success(addr);
                                handle
                            }
                            Err(error) => {
                                self.note_dial_failure(addr);
                                // Issue #2260: the caller turns this into an
                                // `R`, a `B` or an `E` without saying why, so
                                // this is the only place a TLS mismatch, a
                                // bad certificate or a refused secret shows.
                                // `DIAL_BACKOFF` already holds the address to
                                // one real dial a second; the budget bounds
                                // the lines further.
                                for line in backend_dial_failure_lines(
                                    &exit_log,
                                    addr,
                                    &context.tls_connector,
                                    &error,
                                    tokio::time::Instant::now(),
                                ) {
                                    eprintln!("{line}");
                                }
                                return PendingReply::failed(not_sent(error));
                            }
                        }
                    }
                }
            };

            let (reply_tx, reply_rx) = oneshot::channel();
            if handle
                .sender
                .send(BackendRequest {
                    frame: frame.clone(),
                    expect,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                return Box::pin(async move {
                    // `RecvError` here means `run_backend` dropped the
                    // request before ever reserving it on the reader's
                    // queue — i.e. before `write_all` (issue #497: once
                    // reserved, a poisoned reader resolves it with a
                    // plain error instead, never by dropping it).
                    reply_rx.await.map_err(|_| {
                        not_sent(io::Error::other("backend connection dropped mid-request"))
                    })?
                });
            }

            let mut guard = slot.lock().await;
            if guard
                .as_ref()
                .is_some_and(|current| current.id == handle.id)
            {
                *guard = None;
                self.dialed
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        PendingReply::failed(not_sent(io::Error::other("backend connection is gone")))
    }

    /// `enqueue` + await, with one transparent redial when the shared
    /// handle turned out dead — for the retry/fallback paths that run
    /// *after* initial dispatch, where ordering no longer applies.
    ///
    /// Issue #272: this retries unconditionally on ANY failure of the
    /// first attempt, including one where the frame may already have
    /// reached the wire — safe only for an idempotent frame (`Set`/
    /// `Delete`, or the plain `Set` a successful `INCR`/`k` result is
    /// fanned out to replicas as — see `fan_out_to_replicas`). A
    /// non-idempotent frame (`INCR`) must use `call_non_idempotent`
    /// below instead.
    async fn call(
        &self,
        context: &ProxyContext,
        addr: &str,
        frame: Bytes,
        expect: Expect,
    ) -> io::Result<NodeReply> {
        let first = self.enqueue(context, addr, frame.clone(), expect).await;
        self.finish_call(context, addr, frame, expect, first).await
    }

    /// `call`'s second half: awaits the reply of a `first` attempt that was
    /// already `enqueue`d (so the caller chose the moment the frame entered
    /// the queue) and re-sends the frame once through `enqueue` if it
    /// failed. The re-send is a later enqueue than the first attempt's, so
    /// it is outside whatever order the first attempt was enqueued in.
    async fn finish_call(
        &self,
        context: &ProxyContext,
        addr: &str,
        frame: Bytes,
        expect: Expect,
        first: PendingReply,
    ) -> io::Result<NodeReply> {
        match first.await {
            Ok(reply) => Ok(reply),
            Err(_) => self.enqueue(context, addr, frame, expect).await.await,
        }
    }

    /// `call`'s counterpart for a non-idempotent frame (`INCR` — issue
    /// #272, mirrors `sdk/go`'s `applyNonIdempotent` fix for #225):
    /// retries via redial exactly like `call` (covering the same
    /// idle-closed-connection case its doc comment describes), but ONLY
    /// when `enqueue`'s failure is marked `request_not_sent` — the frame
    /// provably never reached the backend's socket, so replaying it is
    /// safe. Once a frame may have reached the wire, the failure is
    /// returned to the caller as-is: the primary may already have
    /// applied the delta, so replaying here would risk double-applying
    /// it.
    async fn call_non_idempotent(
        &self,
        context: &ProxyContext,
        addr: &str,
        frame: Bytes,
        expect: Expect,
    ) -> io::Result<NodeReply> {
        let first = self
            .enqueue(context, addr, frame.clone(), expect)
            .await
            .await;
        match first {
            Ok(reply) => Ok(reply),
            Err(error) if request_not_sent(&error) => {
                self.enqueue(context, addr, frame, expect).await.await
            }
            Err(error) => Err(error),
        }
    }

    /// `enqueue` on every `(addr, frame)` in `requests` concurrently (issue
    /// #177: one owner slow to dial, or black-holed, must not delay issuing
    /// the request to the others), returning the pending replies in
    /// `requests` order.
    async fn enqueue_each<'a>(
        &'a self,
        context: &'a ProxyContext,
        requests: impl IntoIterator<Item = (&'a str, Bytes)>,
        expect: Expect,
    ) -> Vec<PendingReply> {
        let futs = requests
            .into_iter()
            .map(|(addr, frame)| {
                Box::pin(self.enqueue(context, addr, frame, expect))
                    as Pin<Box<dyn Future<Output = PendingReply> + Send + 'a>>
            })
            .collect();
        join_all(futs).await
    }

    /// `enqueue_each` for requests that do not all expect the same reply:
    /// a get-and-touch asks the primary for the value and every replica
    /// for a bare ack.
    async fn enqueue_mixed<'a>(
        &'a self,
        context: &'a ProxyContext,
        requests: impl IntoIterator<Item = (&'a str, Bytes, Expect)>,
    ) -> Vec<PendingReply> {
        let futs = requests
            .into_iter()
            .map(|(addr, frame, expect)| {
                Box::pin(self.enqueue(context, addr, frame, expect))
                    as Pin<Box<dyn Future<Output = PendingReply> + Send + 'a>>
            })
            .collect();
        join_all(futs).await
    }

    /// `call` on every `(addr, frame)` in `requests` concurrently — the
    /// retry-path counterpart of `enqueue_each`, same ordering.
    /// `call_each` for requests that do not all expect the same reply.
    /// `replay_sent` is `call`'s behaviour; without it a frame that may
    /// have reached the backend is not sent again (`call_non_idempotent`),
    /// for a batch whose effect a second application would undo (a
    /// `ttl=0` touch, which expires the keys it answers).
    async fn call_mixed<'a>(
        &'a self,
        context: &'a ProxyContext,
        requests: impl IntoIterator<Item = (&'a str, Bytes, Expect)>,
        replay_sent: bool,
    ) -> Vec<io::Result<NodeReply>> {
        let futs = requests
            .into_iter()
            .map(|(addr, frame, expect)| {
                Box::pin(async move {
                    if replay_sent {
                        self.call(context, addr, frame, expect).await
                    } else {
                        self.call_non_idempotent(context, addr, frame, expect).await
                    }
                })
                    as Pin<Box<dyn Future<Output = io::Result<NodeReply>> + Send + 'a>>
            })
            .collect();
        join_all(futs).await
    }

    async fn call_each<'a>(
        &'a self,
        context: &'a ProxyContext,
        requests: impl IntoIterator<Item = (&'a str, Bytes)>,
        expect: Expect,
    ) -> Vec<io::Result<NodeReply>> {
        let futs = requests
            .into_iter()
            .map(|(addr, frame)| {
                Box::pin(self.call(context, addr, frame, expect))
                    as Pin<Box<dyn Future<Output = io::Result<NodeReply>> + Send + 'a>>
            })
            .collect();
        join_all(futs).await
    }
}

/// Issue #177: the error `enqueue` fails fast with while `addr` is
/// within its dial backoff window — a black-holed node's second and
/// later requests in the same short window shouldn't each pay another
/// `UPSTREAM_IO_TIMEOUT` finding that out for themselves.
fn dial_backoff_error(addr: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("backend at {addr} is in dial backoff after a recent failure"),
    )
}

/// A reply still in flight on a backend connection.
type PendingReply = Pin<Box<dyn std::future::Future<Output = io::Result<NodeReply>> + Send>>;

trait PendingReplyExt {
    fn failed(error: io::Error) -> PendingReply;
}

impl PendingReplyExt for PendingReply {
    fn failed(error: io::Error) -> PendingReply {
        Box::pin(async move { Err(error) })
    }
}

/// Issue #177: runs every future in `futs` concurrently on the current
/// task and returns their outputs in the same order as `futs` — a tiny
/// local `join_all`, since the crate carries no `futures` dependency.
/// Every fan-out site below (a write/clear/multi-set batch's per-owner
/// `enqueue`/`call`) used to run these one at a time in a `for` loop, so
/// one address that was slow to dial (or is being black-holed) delayed
/// issuing the request to every other owner behind it in the loop —
/// `tokio::spawn` isn't an option here since these futures borrow
/// `context`/`addr`/... with a lifetime shorter than `'static`, so this
/// polls them all in place instead of spawning them onto the runtime.
async fn join_all<'a, T>(futs: Vec<Pin<Box<dyn Future<Output = T> + Send + 'a>>>) -> Vec<T> {
    let len = futs.len();
    let mut slots: Vec<Option<Pin<Box<dyn Future<Output = T> + Send + 'a>>>> =
        futs.into_iter().map(Some).collect();
    let mut outputs: Vec<Option<T>> = (0..len).map(|_| None).collect();
    let mut remaining = len;
    std::future::poll_fn(move |cx| {
        for i in 0..len {
            if let Some(fut) = slots[i].as_mut()
                && let Poll::Ready(value) = fut.as_mut().poll(cx)
            {
                outputs[i] = Some(value);
                slots[i] = None;
                remaining -= 1;
            }
        }
        if remaining == 0 {
            Poll::Ready(
                outputs
                    .iter_mut()
                    .map(|value| value.take().unwrap())
                    .collect(),
            )
        } else {
            Poll::Pending
        }
    })
    .await
}

/// One future in a `first_ok_in_order` fan-out.
type RaceFuture<'a, T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send + 'a>>;

/// Where one future of a `first_ok_in_order` fan-out stands.
enum InOrderSlot<'a, T> {
    Pending(RaceFuture<'a, T>),
    Done(T),
    Failed,
}

/// Issue #2048: runs every future at once and returns the success of the
/// earliest-listed one, the configured order deciding rather than speed.
/// A later future's success is held while an earlier one is still pending,
/// until `window` has elapsed: from then on the earliest success at hand
/// wins, so a black-holed first entry delays the answer by `window`, not by
/// its own timeout (issue #409). The rest are dropped once one is returned.
/// If every future resolves `Err` (or `futs` is empty), returns the last
/// error seen.
async fn first_ok_in_order<'a, T>(futs: Vec<RaceFuture<'a, T>>, window: Duration) -> io::Result<T> {
    let mut slots: Vec<InOrderSlot<'a, T>> = futs.into_iter().map(InOrderSlot::Pending).collect();
    let mut last_error: Option<io::Error> = None;
    let mut window_timer = Box::pin(sleep(window));
    let mut window_over = false;
    std::future::poll_fn(move |cx| {
        if !window_over && window_timer.as_mut().poll(cx).is_ready() {
            window_over = true;
        }
        for slot in slots.iter_mut() {
            if let InOrderSlot::Pending(fut) = slot
                && let Poll::Ready(value) = fut.as_mut().poll(cx)
            {
                *slot = match value {
                    Ok(value) => InOrderSlot::Done(value),
                    Err(error) => {
                        last_error = Some(error);
                        InOrderSlot::Failed
                    }
                };
            }
        }
        let mut pending = false;
        for slot in slots.iter_mut() {
            match slot {
                InOrderSlot::Failed => {}
                InOrderSlot::Pending(_) => {
                    if !window_over {
                        // An earlier entry may still answer: nothing listed
                        // after it is adopted yet.
                        return Poll::Pending;
                    }
                    pending = true;
                }
                InOrderSlot::Done(_) => {
                    let InOrderSlot::Done(value) = std::mem::replace(slot, InOrderSlot::Failed)
                    else {
                        unreachable!("matched Done above");
                    };
                    return Poll::Ready(Ok(value));
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Err(last_error
                .take()
                .unwrap_or_else(|| io::Error::other("no futures to race"))))
        }
    })
    .await
}

/// The current ring, or `None` before the first successful fetch.
fn current_ring(context: &ProxyContext) -> Option<Arc<RingView>> {
    context.ring.borrow().clone()
}

/// Nudges the refresher and waits for a fresh fetch to land (or a short
/// deadline) — a `W` means the current view is stale, so retrying on the
/// same view would just get the same `W`. The refresher spaces forced
/// fetches by `MIN_FORCED_REFRESH_INTERVAL` and coalesces the nudges in
/// between, and it does not republish a roster identical to the current
/// one — so this waits on the fetch completing, not on the ring watch
/// changing, which would never fire for an unchanged roster.
async fn force_refresh(context: &ProxyContext) {
    let (waiter, done) = oneshot::channel();
    let _ = timeout(UPSTREAM_IO_TIMEOUT, async {
        if context.refresh_now.send(waiter).await.is_ok() {
            let _ = done.await;
        }
    })
    .await;
}

/// What a driver hands back for the writer to send: the full client-form
/// response bytes.
fn respond(marker: &str, tag: Option<u32>) -> Vec<u8> {
    match tag {
        Some(tag) => format!("{marker} {tag}\n").into_bytes(),
        None => format!("{marker}\n").into_bytes(),
    }
}

fn respond_value(value: &[u8], tag: Option<u32>) -> Vec<u8> {
    let header = match tag {
        Some(tag) => format!("V {} {tag}\n", value.len()),
        None => format!("V {}\n", value.len()),
    };
    let mut framed = header.into_bytes();
    framed.extend_from_slice(value);
    framed
}

/// Issue #128 measurement prototype: `M <n> <r-1>...<r-n> [tag]\n<hit
/// values, concatenated>` — the client-facing reassembly of every group's
/// `finish_multi_get` result, mirroring the node's own `Response::Multi`
/// wire form (`src/response.rs`) byte-for-byte.
fn respond_multi(entries: &[ProxyMultiEntry], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("M {}", entries.len());
    let mut values_len = 0;

    for entry in entries {
        match entry {
            ProxyMultiEntry::Value(value) => {
                let _ = write!(header, " {}", value.len());
                values_len += value.len();
            }
            ProxyMultiEntry::Miss => header.push_str(" -"),
            ProxyMultiEntry::WrongNode => header.push_str(" W"),
        }
    }
    if let Some(tag) = tag {
        header.push(' ');
        header.push_str(&tag.to_string());
    }
    header.push('\n');

    let mut framed = Vec::with_capacity(header.len() + values_len);
    framed.extend_from_slice(header.as_bytes());
    for entry in entries {
        if let ProxyMultiEntry::Value(value) = entry {
            framed.extend_from_slice(value);
        }
    }
    framed
}

/// Issue #150: `O <n> <r-1>...<r-n> [tag]\n` — the client-facing
/// reassembly of every group's `finish_multi_set` result, mirroring the
/// node's own `Response::MultiAck` wire form (`src/response.rs`)
/// byte-for-byte. No body, unlike `respond_multi`'s hit values.
fn respond_multi_ack(entries: &[ProxyAckEntry], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("O {}", entries.len());

    for entry in entries {
        match entry {
            ProxyAckEntry::Stored => header.push_str(" S"),
            ProxyAckEntry::WrongNode => header.push_str(" W"),
        }
    }
    if let Some(tag) = tag {
        header.push(' ');
        header.push_str(&tag.to_string());
    }
    header.push('\n');

    header.into_bytes()
}

/// Issue #871: `Y <n> <r-1>...<r-n> [tag]\n` — the client-facing answer to
/// a plain `y`, mirroring `Response::MultiTouch` on the node side
/// (`src/response.rs`). A hit (`Value`, whatever its bytes) is `S`.
fn respond_multi_touch(entries: &[ProxyMultiEntry], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("Y {}", entries.len());

    for entry in entries {
        match entry {
            ProxyMultiEntry::Value(_) => header.push_str(" S"),
            ProxyMultiEntry::Miss => header.push_str(" N"),
            ProxyMultiEntry::WrongNode => header.push_str(" W"),
        }
    }
    if let Some(tag) = tag {
        header.push(' ');
        header.push_str(&tag.to_string());
    }
    header.push('\n');

    header.into_bytes()
}

/// Issue #824: a get-and-touch's reply — `V <len> [ttl] [tag]\n<value>`,
/// mirroring `Response::Touched`'s wire form on the node side
/// (`src/response.rs`).
fn respond_touched(value: &[u8], ttl: Option<u64>, tag: Option<u32>) -> Vec<u8> {
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let header = match tag {
        Some(tag) => format!("V {}{ttl_field} {tag}\n", value.len()),
        None => format!("V {}{ttl_field}\n", value.len()),
    };
    let mut framed = header.into_bytes();
    framed.extend_from_slice(value);
    framed
}

/// Issue #129: `INCR`'s success reply — `I <len> [ttl] [tag]\n<value>`,
/// mirroring `Response::Incremented`'s own wire form on the node side
/// (`src/response.rs`).
fn respond_incremented(value: &[u8], ttl: Option<u64>, tag: Option<u32>) -> Vec<u8> {
    let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
    let header = match tag {
        Some(tag) => format!("I {}{ttl_field} {tag}\n", value.len()),
        None => format!("I {}{ttl_field}\n", value.len()),
    };
    let mut framed = header.into_bytes();
    framed.extend_from_slice(value);
    framed
}

/// Errors that end the client connection: encoded as `E` (+tag), the
/// writer closes after sending. See the module docs' failure-surface
/// note for why upstream failure is fatal to the connection.
/// Why a request could not be answered. `Transient` is softened to `R`
/// for a client that declared the retryable-error capability: the
/// request was provably not applied (not sent, a node answered `E`, no
/// roster), so re-sending it is safe. `OutcomeUnknown` never is: the
/// connection to the node failed after an `i`, `k` or `x` may have
/// reached it, and a re-send could apply a non-idempotent command twice
/// — the client gets the fatal `E` and must read the key to learn what
/// happened. Idempotent writes (`S`, `D`, `o`) never need this: they
/// are re-fanned here instead.
enum Fatal {
    Transient,
    OutcomeUnknown,
}

type DriverResult = Result<Vec<u8>, Fatal>;

/// The sending half of a dispatched request's result, held by the driver
/// that completes it. It also holds a share of the request's in-flight
/// charge (issue #1488): the driver's frames, keys and values stay alive
/// until it has settled the request, and the connection's writer may be
/// gone before that (a failed or timed-out write drops the queue behind
/// it), so the charge cannot be owned by the queued reply alone. The share
/// goes when the result is sent (or the driver is dropped without sending);
/// the queued reply's share goes when its response has been written or
/// dropped, and the bytes are free once both are.
struct DriverTx {
    result: oneshot::Sender<DriverResult>,
    _charge: Arc<InFlightCharge>,
}

impl DriverTx {
    fn send(self, result: DriverResult) -> Result<(), DriverResult> {
        self.result.send(result)
    }
}

/// Issue #125: on a connection whose client declared the retryable-error
/// capability (`A ... R`), an upstream failure that would otherwise be
/// the fatal `E`-and-close becomes a per-request `R` (+tag) and the
/// connection stays open — "this request failed transiently, retry it
/// shortly" is the honest answer, and the poisoned backend has already
/// been dropped for redial by the time this reply is written, so the
/// retry has a fresh connection to land on. Counted as an upstream
/// failure either way (the writer counts the fatal path; this counts
/// the softened one).
/// Issue #125: the per-request "no roster / no owners yet" reply. For a
/// retry-capable client this is a tagged `R` — it is answering one
/// specific request, and the bare untagged `B` desyncs a tagged
/// connection's response pairing. Legacy clients keep the exact
/// pre-#125 bytes (bare `B`), warts and all, rather than being handed
/// a frame shape they never learned.
fn transient_reply(retry_capable: bool, tag: Option<u32>) -> Vec<u8> {
    if retry_capable {
        respond("R", tag)
    } else {
        respond("B", None)
    }
}

fn soften(
    result: DriverResult,
    retry_capable: bool,
    tag: Option<u32>,
    context: &ProxyContext,
) -> DriverResult {
    match result {
        Err(Fatal::Transient) if retry_capable => {
            context
                .upstream_failures_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(respond("R", tag))
        }
        other => other,
    }
}

/// Dispatches one parsed request: performs the *initial* backend
/// enqueues inline — in the reader's request order, which is what
/// preserves a pipelined connection's dependency chains (same key →
/// same backend queue; a clear fans out to every backend queue before
/// any later request reaches any of them) — then spawns the remainder
/// (awaiting replies, `W` refresh-and-retry, replica fallback) and
/// returns the receiver the writer will await in FIFO order. Retry
/// paths re-enqueue *after* initial dispatch and so run outside the
/// ordering guarantee; they only ever fire when a node already refused
/// or dropped the ordered attempt. The client-visible consequence (a
/// pipelined same-key `G` retried after `W` can observe the client's
/// own later `S`) is a documented limitation — see the module docs and
/// issue #463 for why it is left as is.
///
/// `slot` is this request's place in the connection's order
/// (`ConnectionOrder`, issue #1659); the default for a request nothing
/// waits on. Its signal fires when the request is out of this function —
/// its initial enqueues are done — except for `i`/`k`/`x`, which hand the
/// slot to their completion: the result's replica frames are an enqueue the
/// next request on the key has to come after, and (`OrderSlot::after`) one
/// that comes after the result of the `i`/`k`/`x` dispatched inline before.
async fn dispatch_request(
    context: Arc<ProxyContext>,
    request: Request,
    tag: Option<u32>,
    retry_capable: bool,
    charge: Arc<InFlightCharge>,
    slot: OrderSlot,
) -> oneshot::Receiver<DriverResult> {
    context
        .requests_total
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let (result, result_rx) = oneshot::channel();
    let result_tx = DriverTx {
        result,
        _charge: charge,
    };

    let Some(ring) = current_ring(&context) else {
        // No roster yet: `R` for a retry-capable client (tagged — this
        // answers a specific request), the legacy bare `B` otherwise.
        let _ = result_tx.send(Ok(transient_reply(retry_capable, tag)));
        slot.release_after_waits();
        return result_rx;
    };

    match request {
        Request::Get { namespace, key } => {
            let owners = ring.owners(&namespace, &key);
            let Some(primary) = owners.first() else {
                let _ = result_tx.send(Ok(transient_reply(retry_capable, tag)));
                return result_rx;
            };
            let pending = context
                .backends
                .enqueue(
                    &context,
                    primary,
                    frame_get(&namespace, &key),
                    Expect::Value,
                )
                .await;
            tokio::spawn(async move {
                let result = finish_get(&context, &namespace, &key, owners, pending, tag).await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        Request::Set {
            namespace,
            key,
            value,
            ttl,
        } => {
            let enqueued =
                enqueue_write(&context, &ring, &namespace, &key, Some((&value, ttl))).await;
            tokio::spawn(async move {
                let write = Some((value, ttl));
                let result = finish_write(
                    &context,
                    &namespace,
                    &key,
                    write,
                    enqueued,
                    (tag, retry_capable),
                    None,
                )
                .await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        Request::Delete { namespace, key } => {
            let enqueued = enqueue_write(&context, &ring, &namespace, &key, None).await;
            // Like an expiring touch's, a delete's replica legs are enqueued
            // by `finish_write`, once the primary has answered, so it holds
            // its slot's signal until then.
            let signal = slot.signal;
            tokio::spawn(async move {
                let result = finish_write(
                    &context,
                    &namespace,
                    &key,
                    None,
                    enqueued,
                    (tag, retry_capable),
                    signal,
                )
                .await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        Request::Touch {
            namespace,
            key,
            ttl,
            get,
        } => {
            let enqueued = enqueue_touch(&context, &ring, &namespace, &key, ttl, get).await;
            // Only an expiring touch holds its slot's signal (issue #1847):
            // its replica legs are enqueued by `finish_touch`. Any other
            // touch has enqueued every frame by now, so its signal goes with
            // the slot when this returns (issue #1865), not once every owner
            // has answered.
            let signal = if expires_at_once(ttl) {
                slot.signal
            } else {
                None
            };
            tokio::spawn(async move {
                let result = finish_touch(
                    &context,
                    &namespace,
                    &key,
                    (ttl, get),
                    enqueued,
                    (tag, retry_capable),
                    signal,
                )
                .await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        Request::Incr {
            namespace,
            key,
            delta,
        } => {
            let request = PrimaryRequest {
                namespace,
                key,
                command: PrimaryCommand::Incr { delta },
            };
            dispatch_primary_evaluated(
                context,
                &ring,
                request,
                tag,
                retry_capable,
                result_tx,
                slot,
            )
            .await;
        }
        Request::CasSet {
            namespace,
            key,
            condition,
            value,
            ttl,
        } => {
            let request = PrimaryRequest {
                namespace,
                key,
                command: PrimaryCommand::CasSet {
                    condition,
                    value,
                    ttl,
                },
            };
            dispatch_primary_evaluated(
                context,
                &ring,
                request,
                tag,
                retry_capable,
                result_tx,
                slot,
            )
            .await;
        }
        Request::CasDelete {
            namespace,
            key,
            expected_digest,
        } => {
            let request = PrimaryRequest {
                namespace,
                key,
                command: PrimaryCommand::CasDelete { expected_digest },
            };
            dispatch_primary_evaluated(
                context,
                &ring,
                request,
                tag,
                retry_capable,
                result_tx,
                slot,
            )
            .await;
        }
        // Issue #150: group keys by primary owner — this is the one
        // dispatch shape that splits a single client frame across
        // multiple backend sub-frames (every other op resolves to
        // exactly one key's worth of backend traffic). The first pass is
        // primary only, matching `Request::Get`'s own primary-first
        // first attempt in `finish_get`. A failed or `W` sub-batch gets
        // one bounded refresh-and-retry in
        // `finish_multi_get`/`retry_multi_get`; issue #221 made that
        // retry fall through the remaining owners (replicas) exactly
        // like `retry_get_on` does for single-key `Get`, instead of
        // giving up after the fresh primary alone; issue #2083 made a
        // sub-batch that failed outright ask its primary last there, as
        // `finish_get` does.
        Request::MultiGet { namespace, keys } => {
            let mut groups: AddrGroups<(Vec<usize>, Vec<Bytes>)> = AddrGroups::new(&ring);
            let mut missing = Vec::new();
            let mut top = Vec::new();
            let namespace_hash = NamespaceHash::of(&namespace);

            for (position, key) in keys.iter().enumerate() {
                ring.rank_owners(namespace_hash, key, 1, &mut top);
                let Some(&(_, primary)) = top.first() else {
                    missing.push(position);
                    continue;
                };

                let (positions, group_keys) = groups.group_for(primary);
                positions.push(position);
                group_keys.push(key.clone());
            }

            if groups.is_empty() {
                let _ = result_tx.send(Ok(transient_reply(retry_capable, tag)));
                return result_rx;
            }

            let groups = groups.into_named();
            let requests = groups.iter().map(|(owner, (_, group_keys))| {
                (owner.as_str(), frame_multi_get(&namespace, group_keys))
            });
            let pending = context
                .backends
                .enqueue_each(&context, requests, Expect::Multi)
                .await;
            let positions: Vec<(String, Vec<usize>)> = groups
                .into_iter()
                .map(|(owner, (positions, _))| (owner, positions))
                .collect();

            tokio::spawn(async move {
                let result = finish_multi_get(
                    &context, &namespace, &keys, missing, positions, pending, tag,
                )
                .await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        // Issue #150: unlike `MultiGet`'s by-primary grouping, a write
        // must reach every owner, so this groups by owner *address* —
        // a batch's keys can put the same node in different roles
        // (primary for one key, replica for another), and grouping by
        // address collapses that into one sub-frame per node either
        // way. Each leg remembers whether its owner is that key's
        // primary: only the primary's outcome decides the key's
        // client-facing status; replica outcomes are logged and
        // swallowed, exactly like `finish_write`'s existing stance.
        Request::MultiSet {
            namespace,
            keys,
            values,
            ttl,
        } => {
            let (missing, groups) = plan_multi_set(&ring, &namespace, &keys, 0..keys.len());

            if groups.is_empty() {
                let _ = result_tx.send(Ok(transient_reply(retry_capable, tag)));
                return result_rx;
            }

            let requests = groups.iter().map(|(owner, legs)| {
                let group_keys: Vec<Bytes> = legs
                    .iter()
                    .map(|(position, _)| keys[*position].clone())
                    .collect();
                let group_values: Vec<Bytes> = legs
                    .iter()
                    .map(|(position, _)| values[*position].clone())
                    .collect();
                (
                    owner.as_str(),
                    frame_multi_set(&namespace, &group_keys, &group_values, ttl),
                )
            });
            let pending = context
                .backends
                .enqueue_each(&context, requests, Expect::MultiAck)
                .await;

            tokio::spawn(async move {
                let result = finish_multi_set(
                    &context,
                    MultiSetBatch {
                        namespace: &namespace,
                        keys: &keys,
                        values: &values,
                        ttl,
                    },
                    missing,
                    groups,
                    pending,
                    tag,
                )
                .await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        // Issue #871: like `Touch`, written to every owner. The keys are
        // grouped by owner address, and a `G` batch splits each address's
        // share by role: the keys it is primary for go in one `y ... G`
        // sub-frame (the value the client asked for comes from the primary),
        // the keys it is only a replica for in a plain `y` one. A plain
        // batch is one sub-frame per address either way. Only a key's
        // primary decides its client-facing status.
        Request::MultiTouch {
            namespace,
            keys,
            ttl,
            get,
        } => {
            let (missing, groups) =
                plan_multi_touch(&ring, &namespace, &keys, 0..keys.len(), ttl, get);

            if groups.is_empty() {
                let _ = result_tx.send(Ok(transient_reply(retry_capable, tag)));
                return result_rx;
            }

            let requests = groups
                .iter()
                .map(|group| (group.addr.as_str(), group.frame.clone(), group.expect));
            let pending = context.backends.enqueue_mixed(&context, requests).await;
            // As for `t` (issues #1847, #1865): only an expiring batch
            // enqueues frames after its primaries answer.
            let signal = if expires_at_once(ttl) {
                slot.signal
            } else {
                None
            };

            tokio::spawn(async move {
                let result = finish_multi_touch(
                    &context,
                    MultiTouchBatch {
                        namespace: &namespace,
                        keys: &keys,
                        ttl,
                        get,
                    },
                    missing,
                    groups,
                    pending,
                    tag,
                    signal,
                )
                .await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        Request::Clear { namespace } => {
            let pending = enqueue_clear(&context, &ring, Some(&namespace)).await;
            tokio::spawn(async move {
                let result = finish_clear(&context, Some(namespace), pending, tag).await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
        Request::ClearAll => {
            let pending = enqueue_clear(&context, &ring, None).await;
            tokio::spawn(async move {
                let result = finish_clear(&context, None, pending, tag).await;
                let _ = result_tx.send(soften(result, retry_capable, tag, &context));
            });
        }
    }

    result_rx
}

/// A read's completion: the primary's ordered reply first; a `W` forces
/// one refresh-and-reroute, an unreachable owner falls through to the
/// next (the key's replicas hold live copies — the SDKs' dead-primary
/// stance).
async fn finish_get(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    owners: Vec<String>,
    pending: PendingReply,
    tag: Option<u32>,
) -> DriverResult {
    match pending.await {
        Ok(NodeReply::Value(value)) => return Ok(respond_value(&value, tag)),
        Ok(NodeReply::NotFound) => return Ok(respond("N", tag)),
        Ok(NodeReply::WrongNode) => {
            force_refresh(context).await;
            let Some(ring) = current_ring(context) else {
                return Err(Fatal::Transient);
            };
            return retry_get_on(context, namespace, key, ring.owners(namespace, key), tag).await;
        }
        Ok(_) | Err(_) => {}
    }

    // The ordered primary attempt failed outright: try the remaining
    // owners *first* (issue #177) — a black-holed primary shouldn't
    // cost another full `UPSTREAM_IO_TIMEOUT` before a live replica
    // even gets a chance. The primary is still retried last rather than
    // dropped, in case this was merely an idle-closed shared connection
    // recovering via `call`'s own transparent redial (issue #110 — a
    // long-lived shared connection makes that the common case, not the
    // rare one); by the time it's retried it also falls within
    // `enqueue`'s dial backoff window, so a genuinely dead primary fails
    // that last attempt fast instead of costing a second full timeout.
    let mut retry_owners = owners;
    if !retry_owners.is_empty() {
        let failed_primary = retry_owners.remove(0);
        retry_owners.push(failed_primary);
    }
    retry_get_on(context, namespace, key, retry_owners, tag).await
}

async fn retry_get_on(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    owners: Vec<String>,
    tag: Option<u32>,
) -> DriverResult {
    for addr in &owners {
        match context
            .backends
            .call(context, addr, frame_get(namespace, key), Expect::Value)
            .await
        {
            Ok(NodeReply::Value(value)) => return Ok(respond_value(&value, tag)),
            Ok(NodeReply::NotFound) => return Ok(respond("N", tag)),
            Ok(_) | Err(_) => continue,
        }
    }
    Err(Fatal::Transient)
}

/// Issue #150: awaits every owner group's `M` sub-reply and splices the
/// per-key results back into the client's original request order.
/// `missing` (no roster entry at all — only possible together with an
/// empty ring, which the dispatch arm already answers `transient_reply`
/// for before this is ever called) is answered `WrongNode` immediately.
/// A group whose reply is malformed, transport-failed, or carries a
/// per-key `WrongNode` gets exactly one bounded refresh-and-retry via
/// `retry_multi_get` — never a second one, and never a whole-frame
/// failure: partial-result semantics mean a key that's still wrong after
/// the retry degrades to its own `WrongNode` entry, same as every other
/// key's independent outcome.
///
/// `positions` pairs each group's positions with the primary address it
/// was sent to. A group that failed outright (transport, malformed reply)
/// hands that address to the retry, which tries it last for those keys —
/// `finish_get`'s failed-primary-last order (issue #2083): retried first,
/// a black-holed primary cost a second `UPSTREAM_IO_TIMEOUT` before the
/// replica got a chance. A per-key `W` names no failed node: the node
/// answered, its roster view differs, and the fresh primary goes first.
async fn finish_multi_get(
    context: &ProxyContext,
    namespace: &[u8],
    keys: &[Bytes],
    missing: Vec<usize>,
    positions: Vec<(String, Vec<usize>)>,
    pending: Vec<PendingReply>,
    tag: Option<u32>,
) -> DriverResult {
    let mut entries: Vec<Option<ProxyMultiEntry>> = vec![None; keys.len()];
    let mut retry_positions: Vec<(usize, Option<&str>)> = Vec::new();

    for position in missing {
        entries[position] = Some(ProxyMultiEntry::WrongNode);
    }

    for ((addr, group_positions), reply) in positions.iter().zip(pending) {
        match reply.await {
            Ok(NodeReply::Multi(results)) if results.len() == group_positions.len() => {
                for (&position, entry) in group_positions.iter().zip(results) {
                    if matches!(entry, ProxyMultiEntry::WrongNode) {
                        retry_positions.push((position, None));
                    } else {
                        entries[position] = Some(entry);
                    }
                }
            }
            _ => retry_positions.extend(
                group_positions
                    .iter()
                    .map(|&position| (position, Some(addr.as_str()))),
            ),
        }
        // Held to the cap as each group lands, not once all have: `entries`
        // never carries more than the cap plus the one group just added.
        cap_multi_reply_values(entries.iter_mut().flatten());
    }

    if !retry_positions.is_empty() {
        retry_multi_get(context, namespace, keys, &retry_positions, &mut entries).await;
    }

    let entries: Vec<ProxyMultiEntry> = entries
        .into_iter()
        .map(|entry| entry.unwrap_or(ProxyMultiEntry::WrongNode))
        .collect();
    Ok(respond_multi(&entries, tag))
}

/// Holds the client-facing `M` reply to `MAX_MULTI_REPLY_VALUE_BYTES` of
/// values: each node caps its own group, but a batch spread over several
/// primaries can sum to more. Hits past the budget become misses, the same
/// answer the node gives for its own overflow. Applied after every group's
/// reply is merged (`finish_multi_get`, `retry_multi_get`, the `y` batch's
/// equivalents), so the values a batch holds stay within the cap while the
/// groups are consumed rather than only once all of them have been.
fn cap_multi_reply_values<'a>(entries: impl IntoIterator<Item = &'a mut ProxyMultiEntry>) {
    let mut value_bytes: usize = 0;
    for entry in entries {
        if let ProxyMultiEntry::Value(value) = entry {
            if value_bytes + value.len() > MAX_MULTI_REPLY_VALUE_BYTES {
                *entry = ProxyMultiEntry::Miss;
            } else {
                value_bytes += value.len();
            }
        }
    }
}

/// Issue #150/#221: the one bounded refresh-and-retry pass for keys the
/// first pass left inconclusive — mirrors `finish_get`'s "a single
/// refresh-and-reroute, not a loop," but, like `retry_get_on`, that one
/// reroute can still fall through every remaining owner for a key, not
/// just its fresh primary. Retried keys are first regrouped by their
/// *fresh* top owner (which can differ per key even though they shared a
/// primary before the refresh — a stale ring can be wrong about more
/// than one key's placement at once). A key whose fresh-primary attempt
/// transport-fails, or comes back `W` (that owner's own view says it
/// isn't responsible — "unknown here," not a miss, same reading
/// `retry_get_on` gives a non-final `WrongNode`), moves on to the next
/// owner in its ranking; a real `Value`/`Miss` is trusted immediately and
/// never retried further, matching `retry_get_on`'s trust of a replica's
/// `NotFound`. Each rank (primary, first replica, second replica, ...)
/// gets exactly one dispatched attempt per still-unresolved key, bounded
/// by that key's own owner count — the replication factor — so this
/// can't loop indefinitely. Fills every position in `retry_positions` —
/// with a real result or a final `WrongNode` once every owner is
/// exhausted — so the caller never sees a gap.
///
/// A position paired with the address whose first-pass sub-batch failed
/// has that address moved to the end of its fresh ranking (issue #2083),
/// so its other owners are asked first, as `finish_get` asks them. It is
/// still asked last rather than dropped, for the same reason as there: the
/// failure may have been an idle-closed shared connection that `call`'s
/// redial recovers. Matched by address, not by node index: the ring was
/// refreshed, and two roster names can share one address.
async fn retry_multi_get(
    context: &ProxyContext,
    namespace: &[u8],
    keys: &[Bytes],
    retry_positions: &[(usize, Option<&str>)],
    entries: &mut [Option<ProxyMultiEntry>],
) {
    force_refresh(context).await;

    let Some(ring) = current_ring(context) else {
        for &(position, _) in retry_positions {
            entries[position] = Some(ProxyMultiEntry::WrongNode);
        }
        return;
    };

    let mut owners_by_position: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut unresolved: Vec<usize> = Vec::new();
    let mut top = Vec::new();
    let namespace_hash = NamespaceHash::of(namespace);
    for &(position, failed) in retry_positions {
        let key = &keys[position];
        ring.rank_owners(namespace_hash, key, ring.replication, &mut top);
        if top.is_empty() {
            entries[position] = Some(ProxyMultiEntry::WrongNode);
            continue;
        }
        let mut owners: Vec<usize> = top.iter().map(|&(_, node)| node).collect();
        if let Some(failed) = failed {
            // Stable: the other owners keep their order, the failed
            // address's ranks go last.
            owners.sort_by_key(|&node| ring.nodes[node].1 == failed);
        }
        owners_by_position.insert(position, owners);
        unresolved.push(position);
    }

    let mut rank = 0;
    while !unresolved.is_empty() {
        let mut groups: AddrGroups<(Vec<usize>, Vec<Bytes>)> = AddrGroups::new(&ring);
        let mut still_unresolved = Vec::new();

        for position in unresolved {
            let owner = match owners_by_position[&position].get(rank) {
                Some(&owner) => owner,
                None => {
                    // Every owner for this key has now been tried once.
                    entries[position] = Some(ProxyMultiEntry::WrongNode);
                    continue;
                }
            };
            let (positions, group_keys) = groups.group_for(owner);
            positions.push(position);
            group_keys.push(keys[position].clone());
        }

        if groups.is_empty() {
            break;
        }

        let groups = groups.into_named();
        let requests = groups.iter().map(|(owner, (_, group_keys))| {
            (owner.as_str(), frame_multi_get(namespace, group_keys))
        });
        let replies = context
            .backends
            .call_each(context, requests, Expect::Multi)
            .await;

        for ((_, (group_positions, _)), reply) in groups.into_iter().zip(replies) {
            match reply {
                Ok(NodeReply::Multi(results)) if results.len() == group_positions.len() => {
                    for (position, entry) in group_positions.into_iter().zip(results) {
                        if matches!(entry, ProxyMultiEntry::WrongNode) {
                            still_unresolved.push(position);
                        } else {
                            entries[position] = Some(entry);
                        }
                    }
                }
                _ => still_unresolved.extend(group_positions),
            }
            cap_multi_reply_values(entries.iter_mut().flatten());
        }

        unresolved = still_unresolved;
        rank += 1;
    }
}

/// Issue #1162: the budget for replica-leg warnings, lines per second.
/// With a node down, every write that has it as a replica logs, and
/// `eprintln!` is a blocking write under the stderr lock: unbounded, a
/// backed-up log pipe stalls the runtime workers exactly while a node is
/// failing. Small, because the lines say the same thing; the count of
/// what was dropped is reported ahead of the next line written.
const REPLICA_WARN_LINES_PER_SECOND: u32 = 5;

#[cfg(not(test))]
static REPLICA_WARN_LOG: LogLimiter =
    LogLimiter::new(REPLICA_WARN_LINES_PER_SECOND, Duration::from_secs(1));

// Per thread under test, so that tests running side by side neither spend
// each other's budget nor count each other's lines (the tests that count
// them run on one thread).
#[cfg(test)]
thread_local! {
    static REPLICA_WARN_LOG: LogLimiter =
        const { LogLimiter::new(REPLICA_WARN_LINES_PER_SECOND, Duration::from_secs(1)) };
    static REPLICA_WARN_LINES_WRITTEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn write_replica_warning(line: std::fmt::Arguments<'_>) {
    #[cfg(test)]
    REPLICA_WARN_LINES_WRITTEN.with(|written| written.set(written.get() + 1));
    eprintln!("{line}");
}

/// Writes one replica-leg warning through `REPLICA_WARN_LOG`: when the
/// budget allows, with the count of the lines dropped since the last one
/// ahead of it; otherwise it is only counted (issue #1162).
fn log_replica_warning(line: std::fmt::Arguments<'_>) {
    #[cfg(not(test))]
    let admitted = REPLICA_WARN_LOG.admit();
    #[cfg(test)]
    let admitted = REPLICA_WARN_LOG.with(LogLimiter::admit);
    let Some(suppressed) = admitted else {
        return;
    };
    if suppressed > 0 {
        write_replica_warning(format_args!(
            "WARN {suppressed} more replica leg warnings (not logged individually)"
        ));
    }
    write_replica_warning(line);
}

/// The replica legs of one request (or one retry pass) that failed or that
/// a node refused, tallied across its groups so they are logged as one
/// line each, not one per key (issue #1162): a batch of a million-odd
/// one-byte keys with a node down fails a leg per key. Only the log is
/// aggregated; `replica_refusals_total` still counts every leg.
#[derive(Default)]
struct ReplicaLegTally {
    failed: usize,
    first_failure: Option<String>,
    refused: usize,
}

impl ReplicaLegTally {
    /// `legs` replica legs went with a group that failed or came back
    /// malformed; `reason` describes that, kept for the first group only.
    fn failed(&mut self, legs: usize, reason: impl FnOnce() -> String) {
        if legs == 0 {
            return;
        }
        self.failed += legs;
        if self.first_failure.is_none() {
            self.first_failure = Some(reason());
        }
    }

    /// `legs` replica legs a node answered `W`.
    fn refused(&mut self, legs: usize) {
        self.refused += legs;
    }

    /// Counts the refused legs, each one, and writes the request's lines:
    /// at most one for the failed legs and one for the refused ones. `what`
    /// names the write.
    fn log(self, context: &ProxyContext, what: &str) {
        count_refused_replica_legs(context, self.refused);
        if let Some(reason) = self.first_failure {
            log_replica_warning(format_args!(
                "WARN replica {what}: {} leg(s) failed, first: {reason}",
                self.failed
            ));
        }
        if self.refused > 0 {
            log_refused_replica_legs(what, None, "W (wrong node)", self.refused);
        }
    }
}

/// Why a group's reply did not carry its legs' results, for
/// `ReplicaLegTally::failed`.
fn describe_group_failure<E: std::fmt::Display>(reply: &Result<NodeReply, E>) -> String {
    match reply {
        Err(error) => error.to_string(),
        Ok(_) => "malformed reply".to_string(),
    }
}

/// Issue #150: the batch a `finish_multi_set`/`retry_multi_set` pass
/// works against — bundled purely to stay under clippy's argument-count
/// lint; `keys`/`values` are parallel, `ttl` is the one shared value for
/// the whole batch (see `Command::MultiSet`'s doc comment).
struct MultiSetBatch<'a> {
    namespace: &'a [u8],
    keys: &'a [Bytes],
    values: &'a [Bytes],
    ttl: Option<u64>,
}

/// Issue #150: awaits every owner group's `O` sub-reply and reduces it to
/// each key's client-facing status. Only a *primary* leg's outcome
/// matters for that key; a replica leg's `WrongNode` or transport
/// failure is logged and swallowed, exactly like `finish_write`'s
/// existing stance (the primary already has — or, after the retry
/// below, will have — the authoritative copy). A primary `WrongNode` or
/// a whole group that failed/came back malformed marks its primary legs
/// for the same one-bounded-retry pass `finish_multi_get` uses.
/// Logs and counts a replica leg a node refused (`W`) or rejected (`E`).
/// The primary's answer decided the request and the client saw success,
/// so without this line nothing records that the copy on `addr` is
/// missing or stale until the next write.
fn note_refused_replica_leg(
    context: &ProxyContext,
    what: &str,
    addr: Option<&str>,
    reply: &NodeReply,
) {
    let status = match reply {
        NodeReply::WrongNode => "W (wrong node)",
        NodeReply::Error => "E",
        _ => return,
    };
    count_refused_replica_legs(context, 1);
    log_refused_replica_legs(what, addr, status, 1);
}

/// Counts `legs` refused replica legs, one by one: the metric is the
/// per-leg record the log lines are not (issue #1162).
fn count_refused_replica_legs(context: &ProxyContext, legs: usize) {
    context
        .replica_refusals_total
        .fetch_add(legs as u64, std::sync::atomic::Ordering::Relaxed);
}

/// The log line for `legs` replica legs refused with `status`.
fn log_refused_replica_legs(what: &str, addr: Option<&str>, status: &str, legs: usize) {
    let on = match addr {
        Some(addr) => format!(" to {addr}"),
        None => String::new(),
    };
    let which = if legs == 1 {
        String::new()
    } else {
        format!(" ({legs} legs)")
    };
    log_replica_warning(format_args!(
        "WARN replica {what}{on}{which} answered {status} — the client saw success; \
         {} missing or stale until the next write",
        if legs == 1 {
            "that copy is"
        } else {
            "those copies are"
        }
    ));
}

/// Issue #2308: what a batched write's follow-up to its refused replica
/// legs needs. `sent` holds, per position, every owner address the request
/// has sent the key to; `refused` the positions a replica answered `W` for.
/// Once the passes are over, `follow_up_refused_batch` sends each refused
/// key to the owners a refreshed ring adds, claiming them in `sent`.
struct BatchFollowUp {
    sent: Vec<Vec<String>>,
    refused: std::collections::BTreeSet<usize>,
}

impl BatchFollowUp {
    fn new(positions: usize) -> Self {
        Self {
            sent: vec![Vec::new(); positions],
            refused: std::collections::BTreeSet::new(),
        }
    }

    /// Records that `addr` was sent the key at `position`; `false` if it
    /// already had been.
    fn claim(&mut self, position: usize, addr: &str) -> bool {
        let sent = &mut self.sent[position];
        if sent.iter().any(|seen| seen == addr) {
            return false;
        }
        sent.push(addr.to_string());
        true
    }

    /// Records that `addr` was sent the keys of `legs`.
    fn sent_group(&mut self, addr: &str, legs: &[(usize, bool)]) {
        for &(position, _) in legs {
            self.claim(position, addr);
        }
    }
}

/// Issue #2308's follow-up to the refused replica legs of a batch, once its
/// passes are over: one forced refresh, then each refused key to every
/// owner of the refreshed ring the request has not sent it to, grouped per
/// added address into one frame (`frame` builds it from the positions),
/// since a displaced replica refuses its whole share of a batch. One round:
/// a key a follow-up leg does not store is only logged and counted, like
/// any replica leg.
///
/// `gate` as in `send_to_added_owners`, per key; the later requests it holds
/// back wait until the follow-up's replies are in.
async fn follow_up_refused_batch(
    context: &ProxyContext,
    (namespace, keys): (&[u8], &[Bytes]),
    follow_up: &mut BatchFollowUp,
    (frame, expect, what): (impl Fn(&[usize]) -> Bytes, Expect, &str),
    gate: Option<&FollowUpGate>,
) {
    if follow_up.refused.is_empty() {
        return;
    }
    let _turn = match gate {
        Some(gate) => {
            let (signal, superseded) = gate.begin();
            follow_up
                .refused
                .retain(|&position| !superseded.covers(&keys[position]));
            if follow_up.refused.is_empty() {
                return;
            }
            Some(signal)
        }
        None => None,
    };
    force_refresh(context).await;
    let Some(ring) = current_ring(context) else {
        return;
    };
    let mut added: AddrGroups<Vec<usize>> = AddrGroups::new(&ring);
    let namespace_hash = NamespaceHash::of(namespace);
    let mut top = Vec::new();
    let refused: Vec<usize> = follow_up.refused.iter().copied().collect();
    for position in refused {
        ring.rank_owners(namespace_hash, &keys[position], ring.replication, &mut top);
        for &(_, owner) in &top {
            if follow_up.claim(position, &ring.nodes[owner].1) {
                added.group_for(owner).push(position);
            }
        }
    }
    if added.is_empty() {
        return;
    }
    let groups = added.into_named();
    let requests: Vec<(&str, Bytes)> = groups
        .iter()
        .map(|(addr, positions)| (addr.as_str(), frame(positions)))
        .collect();
    let replies = context.backends.call_each(context, requests, expect).await;
    let mut replica_legs = ReplicaLegTally::default();
    for ((_, positions), reply) in groups.iter().zip(replies) {
        match reply {
            Ok(NodeReply::MultiAck(results)) if results.len() == positions.len() => {
                let refused = results
                    .iter()
                    .filter(|entry| matches!(entry, ProxyAckEntry::WrongNode))
                    .count();
                replica_legs.refused(refused);
            }
            Ok(NodeReply::MultiTouch(results)) if results.len() == positions.len() => {
                let refused = results
                    .iter()
                    .filter(|entry| matches!(entry, ProxyMultiEntry::WrongNode))
                    .count();
                replica_legs.refused(refused);
            }
            reply => replica_legs.failed(positions.len(), || describe_group_failure(&reply)),
        }
    }
    replica_legs.log(context, what);
}

/// Issue #2308: a replica answered `W` for a single-key write, so the ring
/// the request was routed by is stale and an owner the current ring names
/// may never have been sent it. One forced refresh, then `frame` to every
/// owner of the refreshed ring not in `sent`. One round: a follow-up leg
/// that fails or answers `W` is only logged and counted.
///
/// `gate` is the request's `FollowUpGate` when its replica legs are in the
/// connection's order (issue #2341): the follow-up is then dropped if a
/// later request on the connection has written the key since, and a later
/// request waits for its frames to be enqueued otherwise.
async fn send_to_added_owners(
    context: &ProxyContext,
    (namespace, key): (&[u8], &[u8]),
    (frame, expect, what): (Bytes, Expect, &str),
    sent: &[String],
    gate: Option<&FollowUpGate>,
) {
    let mut turn = None;
    if let Some(gate) = gate {
        let (signal, superseded) = gate.begin();
        if superseded.covers(key) {
            return;
        }
        turn = Some(signal);
    }
    force_refresh(context).await;
    let Some(ring) = current_ring(context) else {
        return;
    };
    let mut added: Vec<String> = Vec::new();
    for addr in ring.owners(namespace, key) {
        if !sent.contains(&addr) && !added.contains(&addr) {
            added.push(addr);
        }
    }
    if added.is_empty() {
        return;
    }
    fan_out_to_replicas(context, &added, frame, expect, what, turn).await;
}

async fn finish_multi_set(
    context: &ProxyContext,
    batch: MultiSetBatch<'_>,
    missing: Vec<usize>,
    groups: Vec<SetGroup>,
    pending: Vec<PendingReply>,
    tag: Option<u32>,
) -> DriverResult {
    let MultiSetBatch {
        namespace,
        keys,
        values,
        ttl,
    } = batch;
    let mut entries: Vec<Option<ProxyAckEntry>> = vec![None; keys.len()];
    let mut retry_positions = Vec::new();

    for position in missing {
        entries[position] = Some(ProxyAckEntry::WrongNode);
    }

    // Issue #1162: the replica legs are tallied and logged once per
    // request, not once per key.
    let mut replica_legs = ReplicaLegTally::default();
    let mut follow_up = BatchFollowUp::new(keys.len());
    for ((addr, legs), reply) in groups.into_iter().zip(pending) {
        follow_up.sent_group(&addr, &legs);
        match reply.await {
            Ok(NodeReply::MultiAck(results)) if results.len() == legs.len() => {
                for ((position, is_primary), result) in legs.into_iter().zip(results) {
                    if !is_primary {
                        if matches!(result, ProxyAckEntry::WrongNode) {
                            replica_legs.refused(1);
                            follow_up.refused.insert(position);
                        }
                        continue;
                    }
                    match result {
                        ProxyAckEntry::Stored => entries[position] = Some(ProxyAckEntry::Stored),
                        ProxyAckEntry::WrongNode => retry_positions.push(position),
                    }
                }
            }
            reply => {
                let mut replicas = 0;
                for (position, is_primary) in legs {
                    if is_primary {
                        retry_positions.push(position);
                    } else {
                        replicas += 1;
                    }
                }
                replica_legs.failed(replicas, || describe_group_failure(&reply));
            }
        }
    }
    replica_legs.log(context, "multi-set");

    if !retry_positions.is_empty() {
        retry_multi_set(
            context,
            MultiSetBatch {
                namespace,
                keys,
                values,
                ttl,
            },
            &retry_positions,
            (&mut entries, &mut follow_up),
        )
        .await;
    }
    // Issue #2308: what a replica refused goes to the owners a refreshed
    // ring adds, once the passes are over and before the client is
    // answered.
    follow_up_refused_batch(
        context,
        (namespace, keys),
        &mut follow_up,
        (
            |positions: &[usize]| {
                let group_keys: Vec<Bytes> = positions.iter().map(|&p| keys[p].clone()).collect();
                let group_values: Vec<Bytes> =
                    positions.iter().map(|&p| values[p].clone()).collect();
                frame_multi_set(namespace, &group_keys, &group_values, ttl)
            },
            Expect::MultiAck,
            "multi-set (follow-up)",
        ),
        None,
    )
    .await;

    let entries: Vec<ProxyAckEntry> = entries
        .into_iter()
        .map(|entry| entry.unwrap_or(ProxyAckEntry::WrongNode))
        .collect();
    Ok(respond_multi_ack(&entries, tag))
}

/// Issue #150: the one bounded refresh-and-retry pass for multi-set,
/// mirroring `refan_write`'s "re-send to every owner including
/// replicas" — a retried key's whole write is re-fanned from the fresh
/// ring, not just its primary, since the replicas that already got the
/// first pass's write are harmless to write again (the op is
/// idempotent, same reasoning `refan_write` relies on for single-key
/// writes).
async fn retry_multi_set(
    context: &ProxyContext,
    batch: MultiSetBatch<'_>,
    retry_positions: &[usize],
    (entries, follow_up): (&mut [Option<ProxyAckEntry>], &mut BatchFollowUp),
) {
    let MultiSetBatch {
        namespace,
        keys,
        values,
        ttl,
    } = batch;
    force_refresh(context).await;

    let Some(ring) = current_ring(context) else {
        for &position in retry_positions {
            entries[position] = Some(ProxyAckEntry::WrongNode);
        }
        return;
    };

    let (missing, groups) = plan_multi_set(&ring, namespace, keys, retry_positions.iter().copied());
    for position in missing {
        entries[position] = Some(ProxyAckEntry::WrongNode);
    }

    // Issue #177: same concurrent fan-out as `retry_multi_get` above.
    let requests = groups.iter().map(|(owner, legs)| {
        let group_keys: Vec<Bytes> = legs
            .iter()
            .map(|(position, _)| keys[*position].clone())
            .collect();
        let group_values: Vec<Bytes> = legs
            .iter()
            .map(|(position, _)| values[*position].clone())
            .collect();
        (
            owner.as_str(),
            frame_multi_set(namespace, &group_keys, &group_values, ttl),
        )
    });
    let replies = context
        .backends
        .call_each(context, requests, Expect::MultiAck)
        .await;

    let mut replica_legs = ReplicaLegTally::default();
    for ((addr, legs), reply) in groups.into_iter().zip(replies) {
        follow_up.sent_group(&addr, &legs);
        match reply {
            Ok(NodeReply::MultiAck(results)) if results.len() == legs.len() => {
                for ((position, is_primary), result) in legs.into_iter().zip(results) {
                    if is_primary {
                        entries[position] = Some(result);
                    } else if matches!(result, ProxyAckEntry::WrongNode) {
                        replica_legs.refused(1);
                        follow_up.refused.insert(position);
                    }
                }
            }
            reply => {
                let mut replicas = 0;
                for (position, is_primary) in legs {
                    if is_primary {
                        entries[position] = Some(ProxyAckEntry::WrongNode);
                    } else {
                        replicas += 1;
                    }
                }
                replica_legs.failed(replicas, || describe_group_failure(&reply));
            }
        }
    }
    replica_legs.log(context, "multi-set (retry)");
}

/// One backend sub-frame of a batched touch: where it goes, what it asks
/// and expects back, and the batch positions it covers, each with whether
/// that address is the key's primary.
struct TouchGroup {
    addr: String,
    frame: Bytes,
    expect: Expect,
    legs: Vec<(usize, bool)>,
}

/// Issue #871: files `positions` of a `y` batch under the owners of each
/// key, as the sub-frames to send. Returns the positions that have no owner
/// at all (an empty ring) and the groups. With `get`, a key's primary gets
/// it in a `G` group (expecting `M`) and the other owners in a plain one
/// (expecting `Y`); without it every owner's share is one plain group.
fn plan_multi_touch(
    ring: &RingView,
    namespace: &[u8],
    keys: &[Bytes],
    positions: impl IntoIterator<Item = usize>,
    ttl: Option<u64>,
    get: bool,
) -> (Vec<usize>, Vec<TouchGroup>) {
    let mut primaries: AddrGroups<Vec<(usize, bool)>> = AddrGroups::new(ring);
    let mut plain: AddrGroups<Vec<(usize, bool)>> = AddrGroups::new(ring);
    let mut missing = Vec::new();
    let mut top = Vec::new();
    let namespace_hash = NamespaceHash::of(namespace);
    // Issue #934: an expiring batch goes to the primaries alone; the other
    // owners get theirs from `expire_batch_on_other_owners` once the
    // primaries have answered (see `enqueue_touch` for why).
    let expiring = expires_at_once(ttl);

    for position in positions {
        ring.rank_owners(namespace_hash, &keys[position], ring.replication, &mut top);
        if top.is_empty() {
            missing.push(position);
            continue;
        }
        for (rank, &(_, owner)) in top.iter().enumerate() {
            if expiring && rank > 0 {
                continue;
            }
            if get && rank == 0 {
                primaries.group_for(owner).push((position, true));
            } else {
                push_leg(plain.group_for(owner), position, rank == 0);
            }
        }
    }

    let mut groups = Vec::new();
    for (named, get, expect) in [
        (primaries.into_named(), true, Expect::Multi),
        (plain.into_named(), false, Expect::MultiTouch),
    ] {
        for (addr, legs) in named {
            let group_keys: Vec<Bytes> = legs
                .iter()
                .map(|(position, _)| keys[*position].clone())
                .collect();
            groups.push(TouchGroup {
                addr,
                frame: frame_multi_touch(namespace, &group_keys, ttl, get),
                expect,
                legs,
            });
        }
    }
    (missing, groups)
}

/// The batch a `finish_multi_touch`/`retry_multi_touch` pass works against.
#[derive(Clone, Copy)]
struct MultiTouchBatch<'a> {
    namespace: &'a [u8],
    keys: &'a [Bytes],
    ttl: Option<u64>,
    get: bool,
}

/// Reduces one sub-reply to its keys' outcomes. Only a *primary* leg
/// decides a key's client-facing entry: a `W` pushes it to
/// `retry_positions`, and so does a group that failed or came back
/// malformed. A replica leg's `W` or failure is logged and swallowed, like
/// `finish_touch`'s stance on a replica. The group's `addr`, the node this
/// sub-reply came from, is recorded in `settled_by` for every entry it decides
/// (issue #966): the one node an expiring batch's deferred replica legs
/// must not send the touch to again.
///
/// With `expiring` (`ttl=0`) a sent frame cannot be sent again: it expired
/// the keys it found, so a second one would answer them as misses. A primary
/// leg whose reply is lost or malformed after the frame may have reached the
/// node is then not retried but reported to the caller (`true`), who fails
/// the whole frame as an outcome unknown. A frame that provably never left
/// (`request_not_sent`) or that the node refused is retried as before.
///
/// Issue #2046: an expiring group whose primary leg failed in transport
/// also records its `addr` in `settled_by` for its keys: as `Reached` when
/// the frame may have reached the node (the outcome is unknown), as
/// `NotSent` when it provably never left. `finish_multi_touch` expires the
/// other owners of a `Reached` key before the client is answered — left
/// holding the value, a replica would serve a later `G` that falls back to
/// it, and be promoted with it once the primary is dropped — but those of
/// a `NotSent` key only when the frame is answered `E` (issue #2074). A key
/// the retry pass sends again starts unsettled (see `retry_multi_touch`);
/// a `W` or `E` refusal settles nothing, since nothing was expired.
fn settle_multi_touch_group(
    group: &TouchGroup,
    reply: io::Result<NodeReply>,
    entries: &mut [Option<ProxyMultiEntry>],
    settled_by: &mut [Option<SettledOn>],
    retry_positions: &mut Vec<usize>,
    (replica_legs, follow_up): (&mut ReplicaLegTally, &mut BatchFollowUp),
    expiring: bool,
) -> bool {
    let legs = &group.legs;
    follow_up.sent_group(&group.addr, legs);
    let may_have_applied = expiring
        && match &reply {
            Err(error) => !request_not_sent(error),
            Ok(NodeReply::Multi(results) | NodeReply::MultiTouch(results)) => {
                results.len() != legs.len()
            }
            Ok(_) => false,
        };
    if may_have_applied && legs.iter().any(|&(_, is_primary)| is_primary) {
        for &(position, is_primary) in legs {
            if is_primary {
                settled_by[position] = Some(SettledOn::Reached(group.addr.clone()));
            }
        }
        return true;
    }
    match reply {
        Ok(NodeReply::Multi(results) | NodeReply::MultiTouch(results))
            if results.len() == legs.len() =>
        {
            for (&(position, is_primary), result) in legs.iter().zip(results) {
                if !is_primary {
                    if matches!(result, ProxyMultiEntry::WrongNode) {
                        replica_legs.refused(1);
                        follow_up.refused.insert(position);
                    }
                } else if matches!(result, ProxyMultiEntry::WrongNode) {
                    retry_positions.push(position);
                } else {
                    entries[position] = Some(result);
                    settled_by[position] = Some(SettledOn::Reached(group.addr.clone()));
                }
            }
        }
        reply => {
            // An `Err` here never left: one that may have reached a primary
            // returned above.
            let not_sent = expiring && reply.is_err();
            let mut replicas = 0;
            for &(position, is_primary) in legs {
                if is_primary {
                    retry_positions.push(position);
                    if not_sent {
                        settled_by[position] = Some(SettledOn::NotSent(group.addr.clone()));
                    }
                } else {
                    replicas += 1;
                }
            }
            replica_legs.failed(replicas, || describe_group_failure(&reply));
        }
    }
    false
}

/// How an expiring batch's primary leg settled a key, and on which node
/// (see `settle_multi_touch_group`).
#[derive(Clone)]
enum SettledOn {
    /// The node answered the key, or the frame may have reached it and
    /// expired the key there.
    Reached(String),
    /// The frame provably never left for the node: nothing was expired.
    NotSent(String),
}

/// Issue #871: awaits every sub-reply of a `y` batch and splices the
/// per-key outcomes back into the client's request order, then answers `M`
/// (with `G`) or `Y`. Like `finish_multi_set`, a primary's `W` or a failed
/// group gets one bounded refresh-and-retry, never a whole-frame failure: a
/// key that is still wrong after it is answered `W` on its own.
async fn finish_multi_touch(
    context: &ProxyContext,
    batch: MultiTouchBatch<'_>,
    missing: Vec<usize>,
    groups: Vec<TouchGroup>,
    pending: Vec<PendingReply>,
    tag: Option<u32>,
    signal: Option<OrderSignal>,
) -> DriverResult {
    let get = batch.get;
    let mut entries: Vec<Option<ProxyMultiEntry>> = vec![None; batch.keys.len()];
    let mut retry_positions = Vec::new();

    for position in missing {
        entries[position] = Some(ProxyMultiEntry::WrongNode);
    }
    let mut settled_by: Vec<Option<SettledOn>> = vec![None; batch.keys.len()];
    let expiring = batch.ttl == Some(0);
    let mut unknown = false;
    let mut replica_legs = ReplicaLegTally::default();
    let mut follow_up = BatchFollowUp::new(batch.keys.len());
    let gate = follow_up_gate(signal.as_ref());
    for (group, reply) in groups.into_iter().zip(pending) {
        unknown |= settle_multi_touch_group(
            &group,
            reply.await,
            &mut entries,
            &mut settled_by,
            &mut retry_positions,
            (&mut replica_legs, &mut follow_up),
            expiring,
        );
        if get {
            cap_multi_reply_values(entries.iter_mut().flatten());
        }
    }
    replica_legs.log(context, "multi-touch");
    if !unknown && !retry_positions.is_empty() {
        unknown = retry_multi_touch(
            context,
            batch,
            &retry_positions,
            (&mut entries, &mut settled_by),
            &mut follow_up,
        )
        .await;
    }
    if expiring {
        // Before the frame is answered, whatever that answer is (issue
        // #966): the keys a primary answered have expired their copies
        // there, so their other owners get theirs even when another leg's
        // outcome is unknown and the client is told `E` — as the SDKs do.
        // So do the keys whose primary leg's outcome is unknown (issue
        // #2046). A key whose frame never left expired nothing, and is
        // answered `W` on its own: its other owners get nothing then
        // (issue #2074), so the client's resend still finds their copies.
        // Only once the whole frame is `E`, which promises no safe resend,
        // do they get theirs too.
        let settled_by: Vec<Option<String>> = settled_by
            .into_iter()
            .map(|settled| match settled {
                Some(SettledOn::Reached(addr)) => Some(addr),
                Some(SettledOn::NotSent(addr)) if unknown => Some(addr),
                _ => None,
            })
            .collect();
        expire_batch_on_other_owners(context, &batch, &settled_by, signal, &mut follow_up).await;
    }
    // Issue #2308: what a replica refused goes to the owners a refreshed
    // ring adds, once the passes and the deferred fan-out are over and
    // before the client is answered.
    follow_up_refused_batch(
        context,
        (batch.namespace, batch.keys),
        &mut follow_up,
        (
            |positions: &[usize]| {
                let group_keys: Vec<Bytes> =
                    positions.iter().map(|&p| batch.keys[p].clone()).collect();
                frame_multi_touch(batch.namespace, &group_keys, batch.ttl, false)
            },
            Expect::MultiTouch,
            "multi-touch (follow-up)",
        ),
        gate.as_deref(),
    )
    .await;
    if unknown {
        return Err(Fatal::OutcomeUnknown);
    }

    let entries: Vec<ProxyMultiEntry> = entries
        .into_iter()
        .map(|entry| entry.unwrap_or(ProxyMultiEntry::WrongNode))
        .collect();
    if get {
        Ok(respond_multi(&entries, tag))
    } else {
        Ok(respond_multi_touch(&entries, tag))
    }
}

/// The keys `expire_batch_on_other_owners` sends, per owner address. A key
/// is listed once per address: two of its owner ranks can share one (two
/// roster names on one IP:port, as right after a same-address restart), and
/// the node needs the key once, not once per rank. A key is listed when
/// `settled_by` names the node its primary leg settled on (see
/// `settle_multi_touch_group`) and `finish_multi_touch` kept it; a key
/// still `W` gets none.
fn plan_expire_on_other_owners(
    ring: &RingView,
    batch: &MultiTouchBatch<'_>,
    settled_by: &[Option<String>],
) -> Vec<(String, Vec<usize>)> {
    let mut others: AddrGroups<Vec<usize>> = AddrGroups::new(ring);
    let namespace_hash = NamespaceHash::of(batch.namespace);
    let mut top = Vec::new();
    for (position, settled) in settled_by.iter().enumerate() {
        let Some(answered) = settled.as_deref() else {
            continue;
        };
        ring.rank_owners(
            namespace_hash,
            &batch.keys[position],
            ring.replication,
            &mut top,
        );
        for &(_, owner) in &top {
            if ring.nodes[owner].1 != answered {
                // A key's owners are filed together, so a repeat is the
                // group's last position.
                let positions = others.group_for(owner);
                if positions.last() != Some(&position) {
                    positions.push(position);
                }
            }
        }
    }
    others.into_named()
}

/// Issue #934: the deferred replica legs of an expiring batch — one plain
/// `y ... 0` per other owner on the current ring, covering every key whose
/// primary answered (a value or a miss: a miss on the primary can still
/// have a replica copy a fire-and-forget write left, and the client asked
/// for the key to expire everywhere) or whose primary leg's outcome is
/// unknown (issue #2046). Keys still `W` get none, nor does a key whose
/// frame never left unless the whole frame is `E` (issue #2074). Sent after
/// the primaries answered, these run outside the pipelined-order guarantee
/// like every retry path; a failure is logged and swallowed as for any
/// replica leg.
///
/// A key's other owners are every owner on the ring in force now except
/// the node that answered for it (`settled_by`), as `expire_on_other_owners`
/// and the SDKs pick them (issue #966) — not the ring's rank 1 and below:
/// the retry pass refreshes the ring, so a key answered in the first pass
/// can have a new first owner, which must be expired too, while the node
/// that answered has already expired its copy.
async fn expire_batch_on_other_owners(
    context: &ProxyContext,
    batch: &MultiTouchBatch<'_>,
    settled_by: &[Option<String>],
    signal: Option<OrderSignal>,
    follow_up: &mut BatchFollowUp,
) {
    let Some(ring) = current_ring(context) else {
        return;
    };
    let others = plan_expire_on_other_owners(&ring, batch, settled_by);
    if others.is_empty() {
        return;
    }
    let frames: Vec<(String, Bytes)> = others
        .iter()
        .map(|(addr, positions)| {
            let keys: Vec<Bytes> = positions
                .iter()
                .map(|&position| batch.keys[position].clone())
                .collect();
            for &position in positions {
                follow_up.claim(position, addr);
            }
            (
                addr.clone(),
                frame_multi_touch(batch.namespace, &keys, Some(0), false),
            )
        })
        .collect();
    let requests = frames
        .iter()
        .map(|(addr, frame)| (addr.as_str(), frame.clone()));
    // One share of the signal per leg: the last leg to enqueue fires it
    // (issue #1847), as in `fan_out_to_replicas`.
    let signal = signal.map(Arc::new);
    let legs = requests
        .map(|(addr, frame)| {
            let signal = signal.clone();
            Box::pin(async move {
                let first = context
                    .backends
                    .enqueue(context, addr, frame.clone(), Expect::MultiTouch)
                    .await;
                drop(signal);
                context
                    .backends
                    .finish_call(context, addr, frame, Expect::MultiTouch, first)
                    .await
            }) as Pin<Box<dyn Future<Output = io::Result<NodeReply>> + Send + '_>>
        })
        .collect::<Vec<_>>();
    drop(signal);
    let results = join_all(legs).await;
    for (((addr, _), (_, positions)), result) in frames.iter().zip(&others).zip(results) {
        match result {
            Err(error) => log_replica_warning(format_args!(
                "WARN replica multi-touch to {addr} failed: {error}"
            )),
            Ok(NodeReply::MultiTouch(results)) => {
                // Issue #2308: a refused key is followed up once the
                // fan-out is over.
                for (&position, entry) in positions.iter().zip(&results) {
                    if matches!(entry, ProxyMultiEntry::WrongNode) {
                        follow_up.refused.insert(position);
                    }
                }
                // One line per node, not per key (issue #1162); the
                // metric still counts each key.
                let refused = results
                    .iter()
                    .filter(|entry| matches!(entry, ProxyMultiEntry::WrongNode))
                    .count();
                if refused > 0 {
                    count_refused_replica_legs(context, refused);
                    log_refused_replica_legs(
                        "multi-touch leg",
                        Some(addr),
                        "W (wrong node)",
                        refused,
                    );
                }
            }
            Ok(reply) => note_refused_replica_leg(context, "multi-touch leg", Some(addr), &reply),
        }
    }
}

/// Issue #871: the one refresh-and-retry pass of a `y` batch, mirroring
/// `retry_multi_set`: the retried keys are re-sent to every owner on the
/// fresh ring, not just the primary, which is harmless because a touch is
/// idempotent — except for an expiring batch, whose other owners wait for
/// `expire_batch_on_other_owners` (issue #934). A key whose primary is still
/// `W` or unreachable is answered `W`. Returns `true` when an expiring
/// (`ttl=0`) batch's primary leg may have been applied and its reply is lost
/// (see `settle_multi_touch_group`).
async fn retry_multi_touch(
    context: &ProxyContext,
    batch: MultiTouchBatch<'_>,
    retry_positions: &[usize],
    (entries, settled_by): (&mut [Option<ProxyMultiEntry>], &mut [Option<SettledOn>]),
    follow_up: &mut BatchFollowUp,
) -> bool {
    force_refresh(context).await;

    // Sent again, a key is settled by this pass alone: a first-pass primary
    // whose frame never left expired nothing (issue #2046).
    for &position in retry_positions {
        settled_by[position] = None;
    }
    let Some(ring) = current_ring(context) else {
        for &position in retry_positions {
            entries[position] = Some(ProxyMultiEntry::WrongNode);
        }
        return false;
    };

    let (missing, groups) = plan_multi_touch(
        &ring,
        batch.namespace,
        batch.keys,
        retry_positions.iter().copied(),
        batch.ttl,
        batch.get,
    );
    for position in missing {
        entries[position] = Some(ProxyMultiEntry::WrongNode);
    }

    let requests = groups
        .iter()
        .map(|group| (group.addr.as_str(), group.frame.clone(), group.expect));
    let expiring = batch.ttl == Some(0);
    let replies = context
        .backends
        .call_mixed(context, requests, !expiring)
        .await;

    let mut unresolved = Vec::new();
    let mut unknown = false;
    let mut replica_legs = ReplicaLegTally::default();
    for (group, reply) in groups.iter().zip(replies) {
        unknown |= settle_multi_touch_group(
            group,
            reply,
            entries,
            settled_by,
            &mut unresolved,
            (&mut replica_legs, &mut *follow_up),
            expiring,
        );
        if batch.get {
            cap_multi_reply_values(entries.iter_mut().flatten());
        }
    }
    replica_legs.log(context, "multi-touch (retry)");
    for position in unresolved {
        entries[position] = Some(ProxyMultiEntry::WrongNode);
    }
    unknown
}

/// Enqueues a write on every owner concurrently (issue #177: one owner
/// slow to dial must not delay the others); returns the pending replies in
/// owner order, primary first. A delete goes to the primary alone, like an
/// expiring touch (`enqueue_touch`), and `finish_write` sends the other
/// owners theirs once the primary has answered: sent together, a replica
/// deleted its copy while the primary leg was still failing (unreachable,
/// or `W` from a stale ring), and the re-fan over the refreshed ring asked
/// that replica, now the primary, for a key it no longer held — `N` for a
/// key that existed.
async fn enqueue_write(
    context: &ProxyContext,
    ring: &RingView,
    namespace: &[u8],
    key: &[u8],
    write: Option<(&Bytes, Option<u64>)>,
) -> EnqueuedWrite {
    let owners = ring.owners(namespace, key);
    let (frame, expect) = write_frame(namespace, key, write);
    let legs = if write.is_some() {
        &owners[..]
    } else {
        &owners[..owners.len().min(1)]
    };
    let requests = legs.iter().map(|addr| (addr.as_str(), frame.clone()));
    let pending = context
        .backends
        .enqueue_each(context, requests, expect)
        .await;
    EnqueuedWrite { owners, pending }
}

/// A write fanned out to its owners: the owner addresses in ring order
/// (primary first) and the matching replies, so a replica leg's answer
/// can be attributed to the node that gave it.
struct EnqueuedWrite {
    owners: Vec<String>,
    pending: Vec<PendingReply>,
}

fn write_frame(
    namespace: &[u8],
    key: &[u8],
    write: Option<(&Bytes, Option<u64>)>,
) -> (Bytes, Expect) {
    match write {
        Some((value, ttl)) => (frame_set(namespace, key, value, ttl), Expect::Stored),
        None => (frame_delete(namespace, key), Expect::Deleted),
    }
}

/// The client's answer to a write or delete, from the primary's reply.
fn write_answer(reply: &NodeReply, tag: Option<u32>) -> Option<Vec<u8>> {
    match reply {
        NodeReply::Stored => Some(respond("S", tag)),
        NodeReply::Deleted => Some(respond("D", tag)),
        NodeReply::NotFound => Some(respond("N", tag)),
        _ => None,
    }
}

/// A write/delete's completion: the primary's ack answers the client,
/// replica failures are logged and swallowed (the SDKs' replica-leg
/// stance) — but awaited before answering, so a client that reads its
/// own write through a replica isn't racing the leg. A primary `W`
/// forces one refresh-and-refan.
///
/// A delete's other owners were not enqueued with the primary (see
/// `enqueue_write`): `delete_on_other_owners` sends them theirs here, once
/// the primary has answered, and only then releases `signal`. A primary
/// that failed or answered `W` is re-fanned with no copy deleted yet.
async fn finish_write(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    write: Option<(Bytes, Option<u64>)>,
    enqueued: EnqueuedWrite,
    (tag, retry_capable): (Option<u32>, bool),
    signal: Option<OrderSignal>,
) -> DriverResult {
    let EnqueuedWrite { owners, pending } = enqueued;
    let write_ref = write.as_ref().map(|(value, ttl)| (value, *ttl));
    let mut replies = Vec::with_capacity(pending.len());
    for reply in pending {
        replies.push(reply.await);
    }
    let Some(primary_reply) = replies.first() else {
        // Empty roster at enqueue time — same transient class as the
        // dispatch-time check above.
        return Ok(transient_reply(retry_capable, tag));
    };
    let mut refused = false;
    for (index, replica_reply) in replies.iter().enumerate().skip(1) {
        let addr = owners.get(index).map(String::as_str);
        match replica_reply {
            Err(error) => match addr {
                Some(addr) => log_replica_warning(format_args!(
                    "WARN replica write to {addr} failed: {error}"
                )),
                None => log_replica_warning(format_args!("WARN replica write failed: {error}")),
            },
            Ok(reply) => {
                refused |= matches!(reply, NodeReply::WrongNode);
                note_refused_replica_leg(context, "write", addr, reply);
            }
        }
    }

    match primary_reply {
        Ok(NodeReply::WrongNode) => {
            // Stale roster: refresh, then re-fan on the new owner set.
            force_refresh(context).await;
            refan_write(
                context,
                namespace,
                key,
                write_ref,
                (tag, retry_capable),
                signal,
            )
            .await
        }
        // A transport failure on the ordered attempt: the shared
        // connection may simply have been idle-closed by the node
        // (issue #110 — long-lived shared connections make that the
        // common case). Re-fan once via `call`, whose transparent
        // redial recovers it; a second failure is real.
        Err(_) => {
            refan_write(
                context,
                namespace,
                key,
                write_ref,
                (tag, retry_capable),
                signal,
            )
            .await
        }
        Ok(reply) => {
            let answer = write_answer(reply, tag).ok_or(Fatal::Transient)?;
            if write.is_none()
                && let Some(primary) = owners.first()
            {
                delete_on_other_owners(context, namespace, key, primary, signal).await;
            } else if refused {
                // Issue #2308: only once the primary has answered — a
                // primary `W` or failure re-fans over the refreshed ring
                // instead, which reaches the added owners itself.
                let (frame, expect) = write_frame(namespace, key, write_ref);
                send_to_added_owners(
                    context,
                    (namespace, key),
                    (frame, expect, "write"),
                    &owners,
                    None,
                )
                .await;
            }
            Ok(answer)
        }
    }
}

/// One whole write fan-out over the *current* ring via `call` (redials
/// dead shared connections) — `finish_write`'s retry path for both a
/// primary `W` and a transport failure. A delete reaches the other owners
/// only once the primary has answered (see `finish_write`) or this retry
/// of it has failed too.
async fn refan_write(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    write: Option<(&Bytes, Option<u64>)>,
    (tag, retry_capable): (Option<u32>, bool),
    signal: Option<OrderSignal>,
) -> DriverResult {
    let Some(ring) = current_ring(context) else {
        return Err(Fatal::Transient);
    };
    let owners = ring.owners(namespace, key);
    let (frame, expect) = write_frame(namespace, key, write);
    let Some((primary, replicas)) = owners.split_first() else {
        return Ok(transient_reply(retry_capable, tag));
    };
    let refused = write.is_some()
        && fan_out_to_replicas(context, replicas, frame.clone(), expect, "write", None).await;
    match context
        .backends
        .call(context, primary, frame.clone(), expect)
        .await
    {
        Ok(reply) => {
            let answer = write_answer(&reply, tag).ok_or(Fatal::Transient)?;
            if write.is_none() {
                delete_on_other_owners(context, namespace, key, primary, signal).await;
            } else if refused {
                send_to_added_owners(
                    context,
                    (namespace, key),
                    (frame, expect, "write"),
                    &owners,
                    None,
                )
                .await;
            }
            Ok(answer)
        }
        Err(_) => {
            // The primary stayed unreachable (or the frame was not sent)
            // through the retry: the client gets an error, but the other
            // owners still get their delete first. Left holding the value,
            // a replica would answer a later `G` that falls back to it, and
            // be promoted with it once the primary is dropped.
            if write.is_none() {
                delete_on_other_owners(context, namespace, key, primary, signal).await;
            }
            Err(Fatal::Transient)
        }
    }
}

/// The deferred replica legs of a delete (see `finish_write`): the plain
/// `D`/`d` to every owner of `key` on the current ring other than
/// `answered`, as `expire_on_other_owners` does for an expiring touch.
async fn delete_on_other_owners(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    answered: &str,
    signal: Option<OrderSignal>,
) {
    let others = other_owners(context, namespace, key, answered);
    if others.is_empty() {
        return;
    }
    let frame = frame_delete(namespace, key);
    let gate = follow_up_gate(signal.as_ref());
    if fan_out_to_replicas(
        context,
        &others,
        frame.clone(),
        Expect::Deleted,
        "delete",
        signal,
    )
    .await
    {
        // Issue #2308: whatever the primary answered, as these legs are
        // sent regardless of it.
        let mut sent = others;
        sent.push(answered.to_string());
        send_to_added_owners(
            context,
            (namespace, key),
            (frame, Expect::Deleted, "delete"),
            &sent,
            gate.as_deref(),
        )
        .await;
    }
}

/// Every owner of `key` on the current ring other than `answered`, the
/// node whose definitive reply the client is about to get.
fn other_owners(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    answered: &str,
) -> Vec<String> {
    let Some(ring) = current_ring(context) else {
        return Vec::new();
    };
    ring.owners(namespace, key)
        .into_iter()
        .filter(|addr| addr != answered)
        .collect()
}

/// The frames of a touch for its owners, primary first, and what each
/// leg expects back. A replica is always sent the plain touch, whatever
/// the client asked: the client's answer is the primary's, so a replica
/// has no value to return, and sending it `G` would only move the value
/// over the wire for nothing.
fn touch_legs<'a>(
    owners: &'a [String],
    namespace: &[u8],
    key: &[u8],
    ttl: Option<u64>,
    get: bool,
) -> Vec<(&'a str, Bytes, Expect)> {
    let primary_expect = if get { Expect::Touched } else { Expect::Touch };
    let plain = frame_touch(namespace, key, ttl, false);
    owners
        .iter()
        .enumerate()
        .map(|(index, addr)| match (index, get) {
            (0, true) => (
                addr.as_str(),
                frame_touch(namespace, key, ttl, true),
                primary_expect,
            ),
            (0, false) => (addr.as_str(), plain.clone(), primary_expect),
            _ => (addr.as_str(), plain.clone(), Expect::Touch),
        })
        .collect()
}

/// Issue #824: enqueues a touch on every owner concurrently, like
/// `enqueue_write` — except an expiring one (issue #934): a `ttl=0` touch
/// goes to the primary alone here, and `finish_touch` sends the other
/// owners theirs once the primary has answered. Sent together, a plain
/// `t ... 0` would expire a replica's copy while the primary leg was
/// still failing (unreachable, or `W` from a stale ring); the re-fan over
/// the refreshed ring then asks that replica, now the primary, for a key
/// it no longer holds, and a `G` loses the value for good.
async fn enqueue_touch(
    context: &ProxyContext,
    ring: &RingView,
    namespace: &[u8],
    key: &[u8],
    ttl: Option<u64>,
    get: bool,
) -> EnqueuedWrite {
    let owners = ring.owners(namespace, key);
    let legs = if expires_at_once(ttl) {
        touch_legs(&owners[..owners.len().min(1)], namespace, key, ttl, get)
    } else {
        touch_legs(&owners, namespace, key, ttl, get)
    };
    let pending = context.backends.enqueue_mixed(context, legs).await;
    EnqueuedWrite { owners, pending }
}

/// Whether a touch's TTL expires the keys it finds (`0`), which is what
/// makes a frame that may have reached a node unsafe to send again
/// (issue #919) and the replica legs unsafe to send ahead of the primary
/// (issue #934).
fn expires_at_once(ttl: Option<u64>) -> bool {
    ttl == Some(0)
}

/// Issue #934: the deferred replica legs of an expiring touch — the plain
/// `t ... 0` to every owner of `key` on the current ring other than
/// `answered`, the node whose definitive reply the client is about to get
/// (or whose leg's outcome is unknown, issue #2046).
/// Sent only now, after that reply, these run outside the pipelined-order
/// guarantee the initial dispatch gives, like every retry path; a replica
/// failure is logged and swallowed as for any replica leg.
async fn expire_on_other_owners(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    answered: &str,
    signal: Option<OrderSignal>,
) {
    let others = other_owners(context, namespace, key, answered);
    if others.is_empty() {
        return;
    }
    let plain = frame_touch(namespace, key, Some(0), false);
    let gate = follow_up_gate(signal.as_ref());
    if fan_out_to_replicas(
        context,
        &others,
        plain.clone(),
        Expect::Touch,
        "touch",
        signal,
    )
    .await
    {
        // Issue #2308, as in `delete_on_other_owners`.
        let mut sent = others;
        sent.push(answered.to_string());
        send_to_added_owners(
            context,
            (namespace, key),
            (plain, Expect::Touch, "touch"),
            &sent,
            gate.as_deref(),
        )
        .await;
    }
}

/// The client's answer to a touch, from the primary's reply.
fn touch_answer(reply: &NodeReply, tag: Option<u32>) -> Option<Vec<u8>> {
    match reply {
        NodeReply::Stored => Some(respond("S", tag)),
        NodeReply::Value(value) => Some(respond_touched(value, None, tag)),
        NodeReply::Touched(value, ttl) => Some(respond_touched(value, Some(*ttl), tag)),
        NodeReply::NotFound => Some(respond("N", tag)),
        _ => None,
    }
}

/// A touch's completion, shaped like `finish_write`: the primary's reply
/// answers the client, a replica's failure is logged and swallowed (a
/// replica that answers `N` simply has no copy to touch, which is not
/// worth a line), and a primary `W` or transport failure forces one
/// re-fan over the refreshed ring.
///
/// Unlike `i`, `k` and `x` a touch is idempotent (its TTL is absolute from
/// receipt and it never changes the value), so a connection that failed
/// after the frame may have reached the node is re-sent, and a second
/// failure is `Fatal::Transient`, which a client that declared the
/// retryable-error capability is answered `R` — never `OutcomeUnknown`,
/// with one exception: a `ttl=0` touch expires the key it finds, so a frame
/// that may have reached the node is not sent again (the second would answer
/// `N`, and a `G` would lose the value the first one consumed) and its
/// failure is `OutcomeUnknown`. A node's `W` or `E` to such a frame is not a
/// failure of that kind: the frame was refused, nothing was expired, and it
/// is `Fatal::Transient` like a refusal of `i`, `k` or `x`. For the same
/// reason its replica legs were not enqueued with the primary's (see
/// `enqueue_touch`): they are sent here, once the primary has answered, by
/// `expire_on_other_owners` — or once its leg's outcome is unknown (here or
/// in the re-fan), before the client gets the `E`. A re-fan whose frame
/// never left sends them nothing: the client is answered `R`, and its
/// resend must still find the replicas' copies.
async fn finish_touch(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    (ttl, get): (Option<u64>, bool),
    enqueued: EnqueuedWrite,
    (tag, retry_capable): (Option<u32>, bool),
    signal: Option<OrderSignal>,
) -> DriverResult {
    let EnqueuedWrite { owners, pending } = enqueued;
    let mut replies = Vec::with_capacity(pending.len());
    for reply in pending {
        replies.push(reply.await);
    }
    let Some(primary_reply) = replies.first() else {
        return Ok(transient_reply(retry_capable, tag));
    };
    let mut refused = false;
    for (index, replica_reply) in replies.iter().enumerate().skip(1) {
        let addr = owners.get(index).map(String::as_str);
        match replica_reply {
            Err(error) => match addr {
                Some(addr) => log_replica_warning(format_args!(
                    "WARN replica touch to {addr} failed: {error}"
                )),
                None => log_replica_warning(format_args!("WARN replica touch failed: {error}")),
            },
            Ok(reply) => {
                refused |= matches!(reply, NodeReply::WrongNode);
                note_refused_replica_leg(context, "touch", addr, reply);
            }
        }
    }

    match primary_reply {
        Ok(NodeReply::WrongNode) => {
            force_refresh(context).await;
            refan_touch(
                context,
                namespace,
                key,
                (ttl, get),
                (tag, retry_capable),
                signal,
            )
            .await
        }
        Err(error) if expires_at_once(ttl) && !request_not_sent(error) => {
            // Not sent again, so this is the last word on the primary leg,
            // and it may have expired the key there. Issue #2046: the other
            // owners still get theirs before the client gets the error;
            // left holding the value, a replica would answer a later `G`
            // that falls back to it, and be promoted with it once the
            // primary is dropped.
            if let Some(primary) = owners.first() {
                expire_on_other_owners(context, namespace, key, primary, signal).await;
            }
            Err(Fatal::OutcomeUnknown)
        }
        Err(_) => {
            refan_touch(
                context,
                namespace,
                key,
                (ttl, get),
                (tag, retry_capable),
                signal,
            )
            .await
        }
        Ok(reply) => {
            let answer = touch_answer(reply, tag);
            if expires_at_once(ttl) {
                // A reply that is no touch answer (`E`; a `W` was handled
                // above) is a refusal: the node did not expire anything, so
                // the client may simply send the touch again.
                let Some(answer) = answer else {
                    return Err(Fatal::Transient);
                };
                if let Some(primary) = owners.first() {
                    expire_on_other_owners(context, namespace, key, primary, signal).await;
                }
                return Ok(answer);
            }
            let answer = answer.ok_or(Fatal::Transient)?;
            if refused {
                // Issue #2308, as in `finish_write`.
                let plain = frame_touch(namespace, key, ttl, false);
                send_to_added_owners(
                    context,
                    (namespace, key),
                    (plain, Expect::Touch, "touch"),
                    &owners,
                    None,
                )
                .await;
            }
            Ok(answer)
        }
    }
}

/// `refan_write` for a touch: one whole fan-out over the current ring via
/// `call` (which redials a dead shared connection).
async fn refan_touch(
    context: &ProxyContext,
    namespace: &[u8],
    key: &[u8],
    (ttl, get): (Option<u64>, bool),
    (tag, retry_capable): (Option<u32>, bool),
    signal: Option<OrderSignal>,
) -> DriverResult {
    let Some(ring) = current_ring(context) else {
        return Err(Fatal::Transient);
    };
    let owners = ring.owners(namespace, key);
    let Some((primary, replicas)) = owners.split_first() else {
        return Ok(transient_reply(retry_capable, tag));
    };
    let (frame, expect) = if get {
        (frame_touch(namespace, key, ttl, true), Expect::Touched)
    } else {
        (frame_touch(namespace, key, ttl, false), Expect::Touch)
    };
    if expires_at_once(ttl) {
        // A frame that may have reached the node is not sent again, and
        // the other owners get theirs only once the primary has answered
        // (issue #934; see `enqueue_touch`).
        return match context
            .backends
            .call_non_idempotent(context, primary, frame, expect)
            .await
        {
            Ok(reply) => {
                // `W` and `E` are refusals, not outcomes: nothing was
                // expired, so a retry-capable client is answered `R`.
                let answer = touch_answer(&reply, tag).ok_or(Fatal::Transient)?;
                expire_on_other_owners(context, namespace, key, primary, signal).await;
                Ok(answer)
            }
            // The frame never left: nothing was expired, and a
            // retry-capable client is answered `R`, which promises a resend
            // is safe. So no other owner is touched either (issue #2074): a
            // replica expired here would answer the resent `t ... 0 G` `N`
            // once the reroute reached it, and the value would be lost.
            Err(error) if request_not_sent(&error) => Err(Fatal::Transient),
            Err(_) => {
                // The frame may have expired the key on the primary and is
                // not sent again, so the client is told `E`; the other
                // owners still get theirs first (issue #2046), or a replica
                // would keep the value and serve it to a later read.
                expire_on_other_owners(context, namespace, key, primary, signal).await;
                Err(Fatal::OutcomeUnknown)
            }
        };
    }
    let plain = frame_touch(namespace, key, ttl, false);
    let refused = fan_out_to_replicas(
        context,
        replicas,
        plain.clone(),
        Expect::Touch,
        "touch",
        None,
    )
    .await;
    match context.backends.call(context, primary, frame, expect).await {
        Ok(reply) => {
            let answer = touch_answer(&reply, tag).ok_or(Fatal::Transient)?;
            if refused {
                send_to_added_owners(
                    context,
                    (namespace, key),
                    (plain, Expect::Touch, "touch"),
                    &owners,
                    None,
                )
                .await;
            }
            Ok(answer)
        }
        Err(_) => Err(Fatal::Transient),
    }
}

/// A command the primary evaluates against its own copy of the entry:
/// `i`, `k` and `x`. Unlike a plain write, the replicas are never sent
/// the command itself. A replica evaluating it against its own (possibly
/// different) copy could reach another outcome than the primary just did,
/// and replaying `i` on one would let it drift (after an eviction, or a
/// replica leg that missed an earlier write) — the same reasoning
/// `src/server.rs`'s node-side forwarding documents. Only once the primary
/// has succeeded is that *result* fanned out to the other owners, as a
/// plain `Set` (carrying the TTL the primary's reply or the request had)
/// or `Delete`.
///
/// Each command is also not idempotent: once its frame may have reached
/// the primary, replaying it could apply it twice, or re-evaluate its
/// condition against a value the first attempt already changed. So it is
/// retried only when it provably never reached the wire (issues #272,
/// #293, #322), and any other failure is `Fatal::OutcomeUnknown`.
enum PrimaryCommand {
    Incr {
        delta: i64,
    },
    CasSet {
        condition: CasCondition,
        value: Bytes,
        ttl: Option<u64>,
    },
    CasDelete {
        expected_digest: [u8; 16],
    },
}

/// What a successful primary-evaluated command hands the replicas.
struct ReplicaResult {
    frame: Bytes,
    expect: Expect,
    /// Names the write in the log line (`fan_out_to_replicas`).
    what: &'static str,
}

/// The primary's reply to a `PrimaryCommand`, read as the client's answer.
enum PrimaryVerdict {
    /// What to answer the client. `replicate` is set only when the command
    /// changed the entry; a no-op (`N`, `T`) fans nothing out.
    Answer {
        response: Vec<u8>,
        replicate: Option<ReplicaResult>,
    },
    /// The primary no longer owns the key: refresh the ring, then redo.
    WrongNode,
    /// A reply this command can never get.
    Unexpected,
}

impl PrimaryCommand {
    fn frame(&self, namespace: &[u8], key: &[u8]) -> Bytes {
        match self {
            Self::Incr { delta } => frame_incr(namespace, key, *delta),
            Self::CasSet {
                condition,
                value,
                ttl,
            } => frame_cas_set(namespace, key, *condition, value, *ttl),
            Self::CasDelete { expected_digest } => {
                frame_cas_delete(namespace, key, *expected_digest)
            }
        }
    }

    fn expect(&self) -> Expect {
        match self {
            Self::Incr { .. } => Expect::Incremented,
            Self::CasSet { .. } => Expect::CasSet,
            Self::CasDelete { .. } => Expect::Deleted,
        }
    }

    fn verdict(
        &self,
        namespace: &[u8],
        key: &[u8],
        reply: NodeReply,
        tag: Option<u32>,
    ) -> PrimaryVerdict {
        let answer = |marker: &str| PrimaryVerdict::Answer {
            response: respond(marker, tag),
            replicate: None,
        };
        match (self, reply) {
            (Self::Incr { .. }, NodeReply::NotNumeric) => answer("T"),
            (Self::Incr { .. }, NodeReply::Incremented(value, ttl)) => PrimaryVerdict::Answer {
                response: respond_incremented(&value, ttl, tag),
                replicate: Some(ReplicaResult {
                    frame: frame_set(namespace, key, &value, ttl),
                    expect: Expect::Stored,
                    what: "incr-result",
                }),
            },
            (Self::CasSet { value, ttl, .. }, NodeReply::Stored) => PrimaryVerdict::Answer {
                response: respond("S", tag),
                replicate: Some(ReplicaResult {
                    frame: frame_set(namespace, key, value, *ttl),
                    expect: Expect::Stored,
                    what: "cas-result",
                }),
            },
            (Self::CasDelete { .. }, NodeReply::Deleted) => PrimaryVerdict::Answer {
                response: respond("D", tag),
                replicate: Some(ReplicaResult {
                    frame: frame_delete(namespace, key),
                    expect: Expect::Deleted,
                    what: "cas-delete",
                }),
            },
            // What every command shares comes last, so a command whose
            // node reply means something else can put its own arm first.
            (_, NodeReply::NotFound) => answer("N"),
            (_, NodeReply::WrongNode) => PrimaryVerdict::WrongNode,
            _ => PrimaryVerdict::Unexpected,
        }
    }
}

/// Hands a successful result to the replicas, then returns the client's
/// answer — the replica legs are awaited so a client that reads its own
/// write through a replica isn't racing them. `owners` is the key's owner
/// list, primary first. `enqueued` is the ordering signal of the request
/// that produced the result (see `fan_out_to_replicas`); it is released when
/// the replica frames are enqueued, or here when there are none.
///
/// The result goes to each distinct address other than the primary's. Two
/// roster names can share one address (a node restarted at the same
/// address while its old name has not yet timed out), so the ring can rank
/// that address as both primary and replica: the result sent to it again
/// would arrive as a later, unordered `Set`/`Delete` at the node that just
/// evaluated the command, and overwrite what a concurrent writer left
/// there since.
async fn answer_after_fan_out(
    context: &ProxyContext,
    (namespace, key): (&[u8], &[u8]),
    owners: &[String],
    response: Vec<u8>,
    (replicate, enqueued): (Option<ReplicaResult>, Option<OrderSignal>),
) -> Vec<u8> {
    if let Some(result) = replicate {
        let gate = follow_up_gate(enqueued.as_ref());
        let replicas = replica_addresses(owners);
        let refused = fan_out_to_replicas(
            context,
            &replicas,
            result.frame.clone(),
            result.expect,
            result.what,
            enqueued,
        )
        .await;
        if refused {
            // Issue #2308: the primary has already succeeded.
            send_to_added_owners(
                context,
                (namespace, key),
                (result.frame, result.expect, result.what),
                owners,
                gate.as_deref(),
            )
            .await;
        }
    }
    response
}

/// The addresses of `owners` (primary first) that are neither the
/// primary's nor listed twice, in ring order.
fn replica_addresses(owners: &[String]) -> Vec<String> {
    let Some((primary, replicas)) = owners.split_first() else {
        return Vec::new();
    };
    let mut distinct: Vec<String> = Vec::with_capacity(replicas.len());
    for addr in replicas {
        if addr != primary && !distinct.contains(addr) {
            distinct.push(addr.clone());
        }
    }
    distinct
}

/// A primary-evaluated command's completion: the primary's ordered reply
/// drives the result (see `PrimaryCommand`). A primary `W`, or a transport
/// failure that provably never reached the wire (`request_not_sent` — the
/// "shared connection may simply have been idle-closed" case), re-runs the
/// whole command (primary leg, then the replica fan-out) on the refreshed
/// ring via `refan_primary_evaluated`. Any other failure is
/// `OutcomeUnknown`: the client gets the fatal `E` (never a retryable
/// `R`) and must read the key to learn what happened.
///
/// The ordering signal (`leg.enqueued`, issue #1659) is released when the
/// result's replica frames are enqueued, or as soon as the command ends
/// without a replica write — an error, an unexpected reply, or a retry,
/// which is outside the order (`refan_primary_evaluated` carries none), so
/// a request waiting behind this one never waits for a retry's refresh.
/// Whatever the primary's answer, the signal is not released before the
/// points in `leg.after` are — those of the `i`/`k`/`x` dispatched inline
/// ahead of this one on the key — so the replicas get the results of a run
/// in request order and a request waiting for this signal is behind all of
/// it. The wait comes after the primary's reply, so it holds back nothing
/// but this command's replica write; it ends when the earlier command
/// does, which the backend timeouts bound.
async fn finish_primary_evaluated(
    context: &ProxyContext,
    command: &PrimaryCommand,
    // `(namespace, key)`, grouped into one parameter purely to stay under
    // clippy's argument-count lint — always used together.
    address: (&[u8], &[u8]),
    owners: Vec<String>,
    leg: impl Into<PrimaryLeg>,
    tag: Option<u32>,
    retry_capable: bool,
) -> DriverResult {
    let (namespace, key) = address;
    let PrimaryLeg {
        pending,
        enqueued,
        after,
    } = leg.into();
    let answer = pending.await;
    for wait in after {
        order_wait(wait).await;
    }
    match answer {
        Ok(reply) => match command.verdict(namespace, key, reply, tag) {
            PrimaryVerdict::Answer {
                response,
                replicate,
            } => Ok(answer_after_fan_out(
                context,
                address,
                &owners,
                response,
                (replicate, enqueued),
            )
            .await),
            PrimaryVerdict::WrongNode => {
                drop(enqueued);
                force_refresh(context).await;
                refan_primary_evaluated(context, command, address, tag, retry_capable).await
            }
            PrimaryVerdict::Unexpected => Err(Fatal::Transient),
        },
        Err(error) if request_not_sent(&error) => {
            drop(enqueued);
            refan_primary_evaluated(context, command, address, tag, retry_capable).await
        }
        Err(_) => Err(Fatal::OutcomeUnknown),
    }
}

/// The first, ordered leg of a primary-evaluated command: the primary's
/// pending reply and the ordering signal that must be released once the
/// result has been enqueued on the replicas (`fan_out_to_replicas`), and
/// the points of earlier commands that must be released first.
struct PrimaryLeg {
    pending: PendingReply,
    enqueued: Option<OrderSignal>,
    after: Vec<OrderWait>,
}

/// A leg nothing waits on.
impl From<PendingReply> for PrimaryLeg {
    fn from(pending: PendingReply) -> Self {
        Self {
            pending,
            enqueued: None,
            after: Vec::new(),
        }
    }
}

/// `finish_primary_evaluated`'s retry path for both a primary `W` and a
/// request-not-sent transport failure: re-fetches the current ring and
/// runs the whole command (primary leg, then the replica fan-out) again
/// via `call_non_idempotent`, whose transparent redial recovers a dead
/// shared connection WITHOUT replaying the frame once it may have reached
/// the wire — unlike `refan_write`'s `call`, which is safe to retry
/// unconditionally only because `Set`/`Delete` are idempotent.
async fn refan_primary_evaluated(
    context: &ProxyContext,
    command: &PrimaryCommand,
    address: (&[u8], &[u8]),
    tag: Option<u32>,
    retry_capable: bool,
) -> DriverResult {
    let (namespace, key) = address;
    let Some(ring) = current_ring(context) else {
        return Err(Fatal::Transient);
    };
    let owners = ring.owners(namespace, key);
    let Some(primary) = owners.first() else {
        return Ok(transient_reply(retry_capable, tag));
    };
    match context
        .backends
        .call_non_idempotent(
            context,
            primary,
            command.frame(namespace, key),
            command.expect(),
        )
        .await
    {
        Ok(reply) => match command.verdict(namespace, key, reply, tag) {
            PrimaryVerdict::Answer {
                response,
                replicate,
            } => Ok(
                answer_after_fan_out(context, address, &owners, response, (replicate, None)).await,
            ),
            PrimaryVerdict::WrongNode | PrimaryVerdict::Unexpected => Err(Fatal::Transient),
        },
        // `call_non_idempotent` already re-sent a frame that provably never
        // left this proxy; any other failure may have applied the command.
        Err(error) if request_not_sent(&error) => Err(Fatal::Transient),
        Err(_) => Err(Fatal::OutcomeUnknown),
    }
}

/// A primary-evaluated command and the key it is for.
struct PrimaryRequest {
    namespace: Bytes,
    key: Bytes,
    command: PrimaryCommand,
}

/// Sends the first frame of a primary-evaluated command to its primary
/// inline (so a pipelined connection keeps its request order) and spawns
/// its completion. `slot` is the command's place in the connection's order
/// (`ConnectionOrder`): the spawned completion releases its signal when the
/// result has been enqueued on the replicas, which is what holds back a
/// later request on the same key until then, after the points in
/// `slot.after`.
async fn dispatch_primary_evaluated(
    context: Arc<ProxyContext>,
    ring: &RingView,
    request: PrimaryRequest,
    tag: Option<u32>,
    retry_capable: bool,
    result_tx: DriverTx,
    slot: OrderSlot,
) {
    let PrimaryRequest {
        namespace,
        key,
        command,
    } = request;
    let owners = ring.owners(&namespace, &key);
    let Some(primary) = owners.first() else {
        let _ = result_tx.send(Ok(transient_reply(retry_capable, tag)));
        slot.release_after_waits();
        return;
    };
    let pending = context
        .backends
        .enqueue(
            &context,
            primary,
            command.frame(&namespace, &key),
            command.expect(),
        )
        .await;
    tokio::spawn(async move {
        let result = finish_primary_evaluated(
            &context,
            &command,
            (&namespace, &key),
            owners,
            PrimaryLeg {
                pending,
                enqueued: slot.signal,
                after: slot.after,
            },
            tag,
            retry_capable,
        )
        .await;
        let _ = result_tx.send(soften(result, retry_capable, tag, &context));
    });
}

/// Sends `frame` to every replica in `replicas` concurrently via `call`
/// (issue #177: a black-holed replica must not delay the others, or delay
/// reaching the primary), logging and swallowing failures — the SDKs'
/// replica-leg stance: an under-replicated entry is recovered by the next
/// node-list refresh, never fails the client's already-successful write.
/// `what` names the write in the log line.
///
/// Besides a plain write's own re-fan (`refan_write`), this is how a
/// successful primary `INCR`/`k`/`x` *result* reaches the replicas — as a
/// plain `Set`/`Delete`, never the `i`/`k`/`x` frame itself (see
/// `PrimaryCommand`'s doc comment): the primary
/// computes or accepts a value that a replica must not be left to
/// (re)derive on its own.
///
/// `enqueued` is the connection's ordering signal for that result (issue
/// #1659, `ConnectionOrder`): it fires once every leg's first attempt has
/// been enqueued on its replica's queue — enqueued, not answered — or at
/// once when there is no leg. Two results for one key therefore reach each
/// replica in the order of the requests that produced them. A leg whose
/// first attempt fails is re-sent by `finish_call`, which enqueues again
/// after the signal has fired, so a re-sent result can land behind a later
/// one; that retry stays outside the order, like every other retry.
///
/// Returns whether a replica answered `W` (issue #2308): the caller then
/// follows up on the owners a refreshed ring adds (`send_to_added_owners`).
async fn fan_out_to_replicas(
    context: &ProxyContext,
    replicas: &[String],
    frame: Bytes,
    expect: Expect,
    what: &str,
    enqueued: Option<OrderSignal>,
) -> bool {
    // One share of the signal per leg: the last leg to enqueue fires it.
    let enqueued = enqueued.map(Arc::new);
    let legs = replicas
        .iter()
        .map(|addr| {
            let enqueued = enqueued.clone();
            let frame = frame.clone();
            Box::pin(async move {
                let first = context
                    .backends
                    .enqueue(context, addr, frame.clone(), expect)
                    .await;
                drop(enqueued);
                context
                    .backends
                    .finish_call(context, addr, frame, expect, first)
                    .await
            }) as Pin<Box<dyn Future<Output = io::Result<NodeReply>> + Send + '_>>
        })
        .collect();
    // Every leg holds its share now; this one must not outlive the enqueues.
    drop(enqueued);
    let results = join_all(legs).await;
    let mut refused = false;
    for (addr, result) in replicas.iter().zip(results) {
        match result {
            Err(error) => log_replica_warning(format_args!(
                "WARN replica {what} to {addr} failed: {error}"
            )),
            Ok(reply) => {
                refused |= matches!(reply, NodeReply::WrongNode);
                note_refused_replica_leg(context, what, Some(addr), &reply);
            }
        }
    }
    refused
}

/// Enqueues `c`/`F` on every member in one ordered pass.
async fn enqueue_clear(
    context: &ProxyContext,
    ring: &RingView,
    namespace: Option<&Bytes>,
) -> Vec<(String, PendingReply)> {
    let frame = match namespace {
        Some(namespace) => frame_clear(namespace),
        None => frame_clear_all(),
    };
    let addrs = ring.all_addresses();
    let requests = addrs.iter().map(|addr| (addr.as_str(), frame.clone()));
    let replies = context
        .backends
        .enqueue_each(context, requests, Expect::Cleared)
        .await;
    addrs.into_iter().zip(replies).collect()
}

/// `c`/`F`'s completion: every member must ack. Any failure forces one
/// refresh-and-retry of the whole fan-out (the SDKs' own clear
/// semantics); a second failure is fatal — never a silent partial clear.
async fn finish_clear(
    context: &ProxyContext,
    namespace: Option<Bytes>,
    pending: Vec<(String, PendingReply)>,
    tag: Option<u32>,
) -> DriverResult {
    let mut all_ok = true;
    for (_, reply) in pending {
        all_ok &= matches!(reply.await, Ok(NodeReply::Cleared));
    }
    if all_ok {
        return Ok(respond("C", tag));
    }

    force_refresh(context).await;
    let Some(ring) = current_ring(context) else {
        return Err(Fatal::Transient);
    };
    let frame = match &namespace {
        Some(namespace) => frame_clear(namespace),
        None => frame_clear_all(),
    };
    let addrs = ring.all_addresses();
    let requests = addrs.iter().map(|addr| (addr.as_str(), frame.clone()));
    let all_ok = context
        .backends
        .call_each(context, requests, Expect::Cleared)
        .await
        .into_iter()
        .all(|result| matches!(result, Ok(NodeReply::Cleared)));
    if all_ok {
        Ok(respond("C", tag))
    } else {
        Err(Fatal::Transient)
    }
}

// ─── the client connection ───────────────────────────────────────────

/// Constant-time secret comparison, mirroring the node's.
fn secrets_match(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// One accepted client connection: authenticates, then splits into this
/// reader (parsing frames and dispatching drivers) and a writer task
/// that delivers each driver's response in FIFO order — see the module
/// docs on pipelining. Any parse error or fatal driver result answers
/// `E` and closes, the node's own stance.
/// A budget of in-flight bytes: a semaphore whose permits are bytes
/// (`CLIENT_IN_FLIGHT_BYTES` per connection, `--max-in-flight-bytes`
/// proxy-wide). `charge` reserves a request's worst case before it is
/// dispatched and the permit rides the writer's FIFO with the reply, so
/// the bytes are released exactly when the reply has been written and
/// dropped. A cost above the budget is clamped to it: such a request
/// takes the whole budget and runs alone, rather than being refused or
/// waiting forever.
#[derive(Clone)]
struct InFlightBudget {
    permits: Arc<Semaphore>,
    bytes: usize,
    /// The source IP's budgets this one belongs to, when it is a share of
    /// one (`IpBudgets`): every permit it hands out keeps them alive.
    owner: Weak<IpBudgets>,
}

/// Bytes reserved on an `InFlightBudget`, released on drop. A permit of a
/// source IP's share also keeps that IP's `IpBudgets` registered (see
/// there): its connection may be gone while a request it dispatched is
/// still charged.
struct BudgetPermit {
    permit: tokio::sync::OwnedSemaphorePermit,
    _owner: Option<Arc<IpBudgets>>,
}

impl BudgetPermit {
    /// Folds a further permit of the same budget into this one.
    fn merge(&mut self, more: BudgetPermit) {
        self.permit.merge(more.permit);
    }
}

impl InFlightBudget {
    fn new(bytes: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(bytes)),
            bytes,
            owner: Weak::new(),
        }
    }

    /// Waits until `cost` bytes (clamped to the budget) are free and
    /// reserves them. `None` only if the semaphore was closed, which
    /// nothing does.
    async fn charge(&self, cost: usize) -> Option<BudgetPermit> {
        self.charge_exact(self.clamp(cost)).await
    }

    async fn charge_exact(&self, cost: usize) -> Option<BudgetPermit> {
        let permits = u32::try_from(cost).unwrap_or(u32::MAX);
        let permit = Arc::clone(&self.permits)
            .acquire_many_owned(permits)
            .await
            .ok()?;
        Some(self.permit(permit))
    }

    /// `charge` without the wait: reserves `cost` bytes (clamped to the
    /// budget) if they are free right now, else nothing.
    fn try_charge(&self, cost: usize) -> Option<BudgetPermit> {
        let permits = u32::try_from(self.clamp(cost)).unwrap_or(u32::MAX);
        let permit = Arc::clone(&self.permits)
            .try_acquire_many_owned(permits)
            .ok()?;
        Some(self.permit(permit))
    }

    fn permit(&self, permit: tokio::sync::OwnedSemaphorePermit) -> BudgetPermit {
        BudgetPermit {
            permit,
            _owner: self.owner.upgrade(),
        }
    }

    /// The most one holder can charge: a cost above the budget takes all
    /// of it. A holder that charges in steps (a connection's receive
    /// buffer) clamps its running total here, so the steps never add up
    /// to more than exists and wait on themselves.
    fn clamp(&self, cost: usize) -> usize {
        cost.min(self.bytes)
    }
}

/// One source IP's budgets: its share of the proxy-wide in-flight
/// budget and, of the same size, its share of the parked-frame pool
/// (what its connections hold while their requests wait for admission;
/// see `admit_request`).
///
/// An entry lives as long as anything holds its budgets: a connection's
/// share, or a permit charged on them. A connection whose writer exited
/// early is gone while the requests it dispatched are still charged, and
/// the next connection of that IP must find the same budgets with those
/// charges on them, not a fresh full share.
struct IpBudgets {
    in_flight: InFlightBudget,
    parked: InFlightBudget,
    shares: IpBudgetsRegistry,
    ip: std::net::IpAddr,
}

type IpBudgetsRegistry = Arc<std::sync::Mutex<HashMap<std::net::IpAddr, Weak<IpBudgets>>>>;

impl Drop for IpBudgets {
    /// Forgets the IP once its last holder is gone, so the map does not
    /// grow with every address that ever connected. A connection that
    /// arrived in between has already replaced the dead entry.
    fn drop(&mut self) {
        let mut shares = self
            .shares
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if shares
            .get(&self.ip)
            .is_some_and(|entry| entry.strong_count() == 0)
        {
            shares.remove(&self.ip);
        }
    }
}

/// The proxy-wide in-flight budget's per-source-IP shares: one
/// `IpBudgets` of `share_bytes` per IP with a live connection (keyed
/// like the per-IP connection cap, so an IPv6 source counts per /64),
/// shared by that IP's connections and dropped with the last of them. A
/// request is charged against its IP's share before the proxy-wide
/// budget, so an IP at its share waits on itself and never in the
/// proxy-wide queue ahead of other sources.
#[derive(Clone)]
struct IpInFlightShares {
    budgets: IpBudgetsRegistry,
    share_bytes: usize,
}

impl IpInFlightShares {
    fn new(share_bytes: usize) -> Self {
        Self {
            budgets: Arc::new(std::sync::Mutex::new(HashMap::new())),
            share_bytes,
        }
    }

    fn acquire(&self, ip: std::net::IpAddr) -> IpInFlightShare {
        let ip = infra::per_ip_key(ip);
        let mut budgets = self
            .budgets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // An entry whose holders are all gone but whose `Drop` has not
        // taken the lock yet no longer upgrades: it is replaced here.
        let budget = budgets.get(&ip).and_then(Weak::upgrade).unwrap_or_else(|| {
            let budget = Arc::new_cyclic(|owner| IpBudgets {
                in_flight: InFlightBudget {
                    owner: owner.clone(),
                    ..InFlightBudget::new(self.share_bytes)
                },
                parked: InFlightBudget {
                    owner: owner.clone(),
                    ..InFlightBudget::new(self.share_bytes)
                },
                shares: Arc::clone(&self.budgets),
                ip,
            });
            budgets.insert(ip, Arc::downgrade(&budget));
            budget
        });
        drop(budgets);
        IpInFlightShare { budgets: budget }
    }
}

/// One connection's hold on its source IP's budgets (`IpBudgets`).
struct IpInFlightShare {
    budgets: Arc<IpBudgets>,
}

/// What `serve` builds the in-flight budgets of each accepted connection
/// from.
#[derive(Clone)]
struct InFlightAdmission {
    proxy: InFlightBudget,
    /// The parked-frame pool: what connections hold while their requests
    /// wait for admission, bounded to the in-flight budget's size again
    /// (`admit_request`).
    parked: InFlightBudget,
    ip_shares: IpInFlightShares,
    admission_wait: Duration,
}

impl InFlightAdmission {
    fn new(limits: &ConnectionLimits) -> Self {
        Self {
            proxy: InFlightBudget::new(limits.max_in_flight_bytes),
            parked: InFlightBudget::new(limits.max_in_flight_bytes),
            ip_shares: IpInFlightShares::new(limits.max_in_flight_bytes_per_ip),
            admission_wait: limits.admission_wait,
        }
    }

    fn for_connection(&self, ip: std::net::IpAddr) -> ClientBudgets {
        ClientBudgets {
            proxy: self.proxy.clone(),
            parked: self.parked.clone(),
            ip: self.ip_shares.acquire(ip),
            admission_wait: self.admission_wait,
        }
    }
}

/// The budgets a connection's requests are admitted against besides its
/// own, the pool what it holds while they wait is charged to, and how
/// long it waits.
struct ClientBudgets {
    proxy: InFlightBudget,
    parked: InFlightBudget,
    ip: IpInFlightShare,
    admission_wait: Duration,
}

/// What a client request is charged against the in-flight byte budgets
/// while it is undelivered: its own frame plus the worst case of what
/// the proxy will hold for it. `frame_bytes` is what the request took
/// on the wire (its value slices are pinned until the backend legs are
/// written), `replication` the ring's owner count.
///
/// - a read is answered with up to one full value (`G`), or (`m`, `y` with
///   `G`) with up to one value per key and at most
///   `MAX_MULTI_REPLY_VALUE_BYTES` per primary the batch can reach:
///   `primaries` is the ring's address count, the most primaries any batch
///   can spread over (an upper bound, so the keys need not be hashed a
///   second time before dispatch hashes them);
/// - a write is re-framed once per owner leg on top of its pinned slice;
/// - an `m`/`o` key costs `MULTI_KEY_OVERHEAD_BYTES` of bookkeeping
///   beyond its bytes, and a key of a read that is answered with an `M`
///   `MULTI_REPLY_HEADER_BYTES_PER_KEY` more for its header line.
fn request_cost(
    request: &Request,
    frame_bytes: usize,
    replication: usize,
    primaries: usize,
) -> usize {
    let legs = replication.max(1) + 1;
    match request {
        Request::Get { .. } => frame_bytes.saturating_add(MAX_REQUEST_SIZE),
        // A get-and-touch is answered with up to one full value, like `G`,
        // and re-framed once per owner leg like a write.
        Request::Touch { get: true, .. } => frame_bytes
            .saturating_mul(legs)
            .saturating_add(MAX_REQUEST_SIZE),
        Request::Touch { get: false, .. }
        | Request::Set { .. }
        | Request::Delete { .. }
        | Request::Incr { .. }
        | Request::CasSet { .. }
        | Request::CasDelete { .. }
        | Request::Clear { .. }
        | Request::ClearAll => frame_bytes.saturating_mul(legs),
        Request::MultiGet { keys, .. } => multi_request_cost(
            MultiKind::Get,
            keys.len(),
            frame_bytes,
            replication,
            primaries,
        ),
        Request::MultiSet { keys, .. } => multi_request_cost(
            MultiKind::Set,
            keys.len(),
            frame_bytes,
            replication,
            primaries,
        ),
        Request::MultiTouch { keys, get, .. } => multi_request_cost(
            MultiKind::Touch { get: *get },
            keys.len(),
            frame_bytes,
            replication,
            primaries,
        ),
    }
}

/// `request_cost` of an `m`/`o`/`y` frame from what its header says
/// (`keys`, `frame_bytes`), so that it can be admitted before its key
/// vectors are built; `request_cost` itself prices a parsed one with this.
fn multi_request_cost(
    kind: MultiKind,
    keys: usize,
    frame_bytes: usize,
    replication: usize,
    primaries: usize,
) -> usize {
    let legs = replication.max(1) + 1;
    // What a batched read can be answered with: one value per key, and at
    // most one `MAX_MULTI_REPLY_VALUE_BYTES` reply per primary it reaches
    // (each node caps its own group's reply; nothing caps the replies of
    // different groups against each other until they are merged).
    // Plus the header line each such `M` is read as, a token per key
    // (issue #1283: it grows with the keys, not with the request bound).
    let batch_reply = keys
        .saturating_mul(MAX_REQUEST_SIZE)
        .min(primaries.saturating_mul(MAX_MULTI_REPLY_VALUE_BYTES))
        .saturating_add(keys.saturating_mul(MULTI_REPLY_HEADER_BYTES_PER_KEY));
    let overhead = keys.saturating_mul(MULTI_KEY_OVERHEAD_BYTES);
    match kind {
        MultiKind::Get => frame_bytes
            .saturating_add(overhead)
            .saturating_add(batch_reply),
        MultiKind::Set => frame_bytes.saturating_mul(legs).saturating_add(overhead),
        // Re-framed once per owner leg like a write; with `G` also answered
        // with up to what an `m` is.
        MultiKind::Touch { get } => {
            let framed = frame_bytes.saturating_mul(legs).saturating_add(overhead);
            if get {
                framed.saturating_add(batch_reply)
            } else {
                framed
            }
        }
    }
}

/// Reallocates a client read buffer that grew for a large request back
/// down once its unparsed remainder fits `REQUEST_BUFFER_SHRINK_THRESHOLD`
/// (see the constant). Checked on the remainder rather than on exact
/// emptiness so a connection whose next header always lands in the same
/// read as the previous frame's tail still releases the allocation.
/// Returns whether it did, so the caller releases the buffer's charge on
/// the in-flight budgets with it (issue #1034).
fn shrink_drained_buffer(buf: &mut BytesMut) -> bool {
    if buf.capacity() > REQUEST_BUFFER_SHRINK_THRESHOLD
        && buf.len() <= REQUEST_BUFFER_SHRINK_THRESHOLD
    {
        let mut shrunk = BytesMut::with_capacity(buf.len());
        shrunk.extend_from_slice(buf);
        *buf = shrunk;
        return true;
    }
    false
}

/// Copies `buf` into a buffer of exactly its length when its allocation
/// has more than the free threshold of slack, so what a request that is
/// going to wait for admission parks (`admit_request`) is what its
/// connection holds, not the growth it was given: a doubling leaves up to
/// half the buffer empty, and a multi-key header that outgrows the free
/// 64 KiB is given the largest frame's worth at once.
fn shrink_to_contents(buf: &mut BytesMut) {
    if buf.capacity() - buf.len() > REQUEST_BUFFER_SHRINK_THRESHOLD {
        let mut shrunk = BytesMut::with_capacity(buf.len());
        shrunk.extend_from_slice(buf);
        *buf = shrunk;
    }
}

/// One entry of a client connection's writer FIFO: the reply to send
/// and, for a dispatched request, the in-flight bytes it holds until
/// that reply has been written.
struct ClientReply {
    result: oneshot::Receiver<DriverResult>,
    /// Shared with the request's driver (`DriverTx`), so the bytes stay
    /// charged while either still needs them.
    charge: Option<Arc<InFlightCharge>>,
    #[cfg(test)]
    request: Option<u64>,
}

impl ClientReply {
    /// A reply the connection produced itself (handshake, protocol
    /// error): nothing was reserved for it.
    fn uncharged(result: oneshot::Receiver<DriverResult>) -> Self {
        Self {
            result,
            charge: None,
            #[cfg(test)]
            request: None,
        }
    }

    /// Issue #1891: the `E` for the client's own protocol error (a request
    /// before authentication, a second `A`, a malformed or oversized
    /// frame). Resolved as an ordinary reply, not `Err`: the writer counts
    /// every `Err` in `upstream_failures_total`, and no backend failed
    /// here. The reader closes the connection right after queueing it, so
    /// the writer still sends nothing behind this `E`.
    fn protocol_error() -> Self {
        let (response_tx, response_rx) = oneshot::channel();
        let _ = response_tx.send(Ok(b"E\n".to_vec()));
        Self::uncharged(response_rx)
    }
}

/// The per-connection, per-source-IP and proxy-wide reservations of one
/// request, in the order they were taken.
struct InFlightCharge {
    _connection: BudgetPermit,
    _ip: BudgetPermit,
    _proxy: BudgetPermit,
}

impl InFlightCharge {
    /// The three reservations if every budget has `cost` free right now,
    /// else none (a budget reserved before the one that had no room is
    /// released again).
    fn try_charge(cost: usize, budgets: [&InFlightBudget; 3]) -> Option<InFlightCharge> {
        let [connection, ip, proxy] = budgets;
        Some(InFlightCharge {
            _connection: connection.try_charge(cost)?,
            _ip: ip.try_charge(cost)?,
            _proxy: proxy.try_charge(cost)?,
        })
    }

    /// Folds a further charge on the same three budgets into this one,
    /// so a receive buffer that grew in steps holds one charge.
    fn merge(&mut self, more: InFlightCharge) {
        self._connection.merge(more._connection);
        self._ip.merge(more._ip);
        self._proxy.merge(more._proxy);
    }
}

/// The ring's owner count and the most primaries a batch can spread over,
/// for pricing a request (`request_cost`).
fn admission_shape(context: &ProxyContext) -> (usize, usize) {
    let ring = current_ring(context);
    let replication = ring.as_ref().map_or(1, |ring| ring.replication);
    let primaries = ring
        .as_ref()
        .map_or(1, |ring| ring.distinct_addresses().max(1));
    (replication, primaries)
}

/// How a request's admission ended.
enum Admission {
    /// The bytes are reserved; the charge holds them.
    Granted(InFlightCharge),
    /// `admission_wait` ran out: nothing was reserved.
    TimedOut,
    /// The request would have had to wait, and the parked-frame pool (its
    /// source IP's share of it, or the proxy's) had no room for what its
    /// connection holds: nothing was reserved, and nothing waited.
    Refused,
    /// The connection is over (a drain, or the writer is gone).
    Closed,
}

/// Reserves a request's `cost` on the connection's, its source IP's and
/// the proxy's budgets (`budgets`, in that order). The caller holds
/// nothing of them while it waits: see `handle_client` on its receive
/// buffer's charge. What the connection does hold meanwhile, its receive
/// buffer (the request's frame, whatever is pipelined behind it, and the
/// buffer's slack), is outside the in-flight budgets until the request
/// is admitted, so a request that has to wait charges it to the
/// parked-frame pool (`parked`: the IP's share, then the proxy's, each
/// the size of the matching in-flight budget) for as long as it waits.
/// `held` is asked for those bytes only once the request is going to
/// wait, so the caller may shrink its buffer to what it holds in there
/// (`shrink_to_contents`). That pool never waits: a request that would
/// have to wait while it is full is refused at once (issue #1146: the
/// pool bounds what waiting requests hold to the in-flight budget's size
/// again, and refusing beats waiting `admission_wait` for bytes that are
/// not coming). Stops waiting for the same reasons the read in
/// `handle_client` does, and after `admission_wait`.
async fn admit_request(
    cost: usize,
    held: impl FnOnce() -> usize,
    budgets: [&InFlightBudget; 3],
    parked: [&InFlightBudget; 2],
    admission_wait: Duration,
    drain: &mut watch::Receiver<bool>,
    fifo_tx: &mpsc::Sender<ClientReply>,
) -> Admission {
    // Free right now: nothing waits, so nothing is parked.
    if let Some(charge) = InFlightCharge::try_charge(cost, budgets) {
        return Admission::Granted(charge);
    }
    let held = held();
    let [ip_parked, proxy_parked] = parked;
    let park = || {
        let ip = ip_parked.try_charge(held)?;
        let proxy = proxy_parked.try_charge(held)?;
        Some((ip, proxy))
    };
    let _parked = match park() {
        Some(parked) => parked,
        None => {
            // A full pool is not always a pool of requests that are
            // still waiting. The bytes this request just waited on may
            // have been handed to another waiting request (the semaphore
            // assigns them as they are released), which has not run yet
            // and so still holds what it parked: the request that
            // released them gets here in the same poll, before that one
            // can give its parked bytes back, and would be refused for
            // room that is about to be there. One turn of the scheduler
            // lets it run; then look again, at the in-flight budgets as
            // well, which may be free by now. A pool that is really full
            // refuses as before, one turn later.
            tokio::task::yield_now().await;
            if let Some(charge) = InFlightCharge::try_charge(cost, budgets) {
                return Admission::Granted(charge);
            }
            match park() {
                Some(parked) => parked,
                None => return Admission::Refused,
            }
        }
    };
    let [connection, ip, proxy] = budgets;
    tokio::select! {
        admitted = timeout(admission_wait, async {
            let connection = connection.charge(cost).await?;
            let ip = ip.charge(cost).await?;
            let proxy = proxy.charge(cost).await?;
            Some(InFlightCharge {
                _connection: connection,
                _ip: ip,
                _proxy: proxy,
            })
        }) => match admitted {
            Ok(Some(charge)) => Admission::Granted(charge),
            Ok(None) => Admission::Closed,
            Err(_) => Admission::TimedOut,
        },
        () = drained(drain) => Admission::Closed,
        () = fifo_tx.closed() => Admission::Closed,
    }
}

/// Queues the transient reply for a request that gave up waiting for its
/// bytes (`R` for a retry-capable client, else `B`); `false` if the
/// connection's writer is gone.
async fn send_transient(
    fifo_tx: &mpsc::Sender<ClientReply>,
    retry_capable: bool,
    tag: Option<u32>,
) -> bool {
    let (response_tx, response_rx) = oneshot::channel();
    let _ = response_tx.send(Ok(transient_reply(retry_capable, tag)));
    fifo_tx
        .send(ClientReply::uncharged(response_rx))
        .await
        .is_ok()
}

// ─── per-connection request order (issue #1659) ──────────────────────

/// A point in a client connection's request order that a later request may
/// have to wait for: it resolves once the signal's `OrderSignal` is dropped.
type OrderWait = watch::Receiver<()>;

/// The holder's promise that a later request may go ahead, kept by dropping
/// it: the request's backend frames are enqueued (for `i`/`k`/`x`, including
/// the replica frames of its result), or the request ended without any, or
/// its task is gone. Dropping rather than sending means no ending —
/// failure, timeout, cancellation — can leave a waiter behind.
struct OrderSignal {
    _released: watch::Sender<()>,
    /// The request's `FollowUpGate`, for a request whose replica legs are in
    /// the order (`ConnectionOrder::admit`).
    gate: Option<Arc<FollowUpGate>>,
    #[cfg(test)]
    recorded: Option<RecordsRelease>,
}

fn order_signal() -> (OrderSignal, OrderWait) {
    let (released, wait) = watch::channel(());
    (
        OrderSignal {
            _released: released,
            gate: None,
            #[cfg(test)]
            recorded: None,
        },
        wait,
    )
}

/// The gate of the request `signal` releases, if it has one. Taken before
/// the signal is handed to the legs that drop it.
fn follow_up_gate(signal: Option<&OrderSignal>) -> Option<Arc<FollowUpGate>> {
    signal.and_then(|signal| signal.gate.clone())
}

/// Issue #2341: keeps a replica-`W` follow-up (issue #2308) in a client
/// connection's order. The replica legs of an `i`/`k`/`x` result, a delete
/// or an expiring touch are in the order (`ConnectionOrder`), but whether
/// one of them is refused is known only from its reply, after the order has
/// let a later request on the key go. Sent then, the follow-up to the
/// owners a refreshed ring adds could land on top of that later request,
/// already routed by the new ring: a deleted key back, an older counter.
///
/// So each such request carries a gate, registered with it. A later request
/// on the key that writes it (anything but a read or a touch that does not
/// expire) records the key here while the gate is open: by the time the
/// follow-up would go, the later write is already on its way to the owners
/// (or follows up itself), and the follow-up leaves that key out. Once the
/// follow-up has started, a later request on the key waits for its frames
/// to be enqueued instead, as for any registration. Both happen under one
/// lock, so a later request either is left out of the follow-up's keys or
/// comes after its frames. A key left out has no copy on the added owner
/// from this request, as before issue #2308, rather than an older one.
struct FollowUpGate {
    state: std::sync::Mutex<GateState>,
    /// Issue #2376: for a batch wider than `ORDER_MULTI_KEYS_MAX` (whose
    /// gate a namespace's `wide` registration carries), `order_hash` of its
    /// keys, sorted and deduplicated. A later request visits such a gate
    /// once with all its keys (`later_keys`) rather than once per key, and
    /// records only the keys the batch holds: the only ones the follow-up
    /// ever asks about (`Superseded::covers`). What a gate keeps is then
    /// bounded by its own batch, and admitting a request costs its keys
    /// plus, per gate, the smaller of the two batches — not gates × keys.
    keys: Option<Box<[u64]>>,
}

enum GateState {
    /// No follow-up yet: the keys later requests have written since.
    Open(Superseded),
    /// The follow-up has started; released once its frames are enqueued.
    FollowingUp(OrderWait),
}

/// The keys of a gated request that later requests have written.
#[derive(Default)]
enum Superseded {
    #[default]
    None,
    /// `order_hash` of each key.
    Keys(std::collections::HashSet<u64>),
    /// A clear covered every key.
    All,
}

impl Superseded {
    fn add(&mut self, key: Option<u64>) {
        match (key, &mut *self) {
            (_, Superseded::All) => {}
            (None, _) => *self = Superseded::All,
            (Some(key), Superseded::Keys(keys)) => {
                keys.insert(key);
            }
            (Some(key), Superseded::None) => {
                *self = Superseded::Keys(std::iter::once(key).collect());
            }
        }
    }

    fn covers(&self, key: &[u8]) -> bool {
        match self {
            Superseded::None => false,
            Superseded::Keys(keys) => keys.contains(&order_hash(key)),
            Superseded::All => true,
        }
    }
}

impl FollowUpGate {
    fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(GateState::Open(Superseded::None)),
            keys: None,
        }
    }

    /// The gate of a batch registered for its namespace as a whole.
    ///
    /// Built eagerly at admission, even if nothing ever queues behind the
    /// batch: one hash and a sort of 8-byte values per key, next to the
    /// ring hash per key the batch already pays to be planned and the
    /// `MULTI_KEY_OVERHEAD_BYTES` per key it is charged. Building it on the
    /// first later request instead would mean keeping a clone of the
    /// request's key handles in the gate (32 bytes each against 8), and
    /// would move the build onto that later request's admission, in the
    /// same reader, so nothing would be saved where it matters.
    fn for_wide_batch(keys: &[Bytes]) -> Self {
        let mut hashes: Vec<u64> = keys.iter().map(|key| order_hash(key)).collect();
        hashes.sort_unstable();
        hashes.dedup();
        Self {
            keys: Some(hashes.into_boxed_slice()),
            ..Self::new()
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A later request on the connection touches `key` (`None`: every key
    /// of the scope, a clear). Returns the follow-up's wait if it has
    /// started and is still to be released; otherwise records `key` if the
    /// request `writes` it.
    fn later(&self, key: Option<u64>, writes: bool) -> Option<OrderWait> {
        match &mut *self.lock() {
            GateState::FollowingUp(wait) => order_pending(wait).then(|| wait.clone()),
            GateState::Open(superseded) => {
                if writes {
                    superseded.add(key);
                }
                None
            }
        }
    }

    /// `later` for every key of a later request at once, for a gate a
    /// `wide` registration carries (issue #2376): returns the follow-up's
    /// wait once, or records those of `later`'s keys that this gate's batch
    /// holds. Deciding under the same lock as `later`, it keeps the same
    /// guarantee: each key is either left out of the follow-up or comes
    /// after its frames.
    ///
    /// `later`'s hashes (and the set, when this gate's batch is the smaller
    /// side) are built before the lock is taken, so the driver's `begin`
    /// never waits for a large request to be hashed; only the lookups run
    /// under it.
    fn later_keys(&self, later: &mut LaterKeys<'_>, writes: bool) -> Option<OrderWait> {
        enum Probe<'a> {
            /// Walk this gate's own keys and look each up in the request's.
            Own(&'a [u64], &'a std::collections::HashSet<u64>),
            /// Walk the request's keys, keeping those this gate holds (all
            /// of them for a gate that is not a wide batch's, as `later`).
            Later(&'a [u64]),
        }
        let probe = writes.then(|| match self.keys.as_deref() {
            Some(own) if own.len() <= later.keys.len() => Probe::Own(own, later.set()),
            _ => Probe::Later(later.hashes()),
        });
        match &mut *self.lock() {
            GateState::FollowingUp(wait) => order_pending(wait).then(|| wait.clone()),
            GateState::Open(superseded) => {
                match probe {
                    None => {}
                    Some(Probe::Own(own, set)) => {
                        for &key in own.iter().filter(|key| set.contains(key)) {
                            superseded.add(Some(key));
                        }
                    }
                    Some(Probe::Later(hashes)) => {
                        let own = self.keys.as_deref();
                        for &key in hashes {
                            if own.is_none_or(|own| own.binary_search(&key).is_ok()) {
                                superseded.add(Some(key));
                            }
                        }
                    }
                }
                None
            }
        }
    }

    /// Starts the follow-up: later requests on the request's keys wait for
    /// the returned signal from now on. Also returns the keys written since,
    /// which the follow-up leaves out.
    fn begin(&self) -> (OrderSignal, Superseded) {
        let (signal, wait) = order_signal();
        let previous = std::mem::replace(&mut *self.lock(), GateState::FollowingUp(wait));
        let superseded = match previous {
            GateState::Open(superseded) => superseded,
            GateState::FollowingUp(_) => Superseded::None,
        };
        (signal, superseded)
    }
}

/// Whether `request` writes the keys it touches, for `FollowUpGate`: every
/// request but a read and a touch that does not expire. Decided at
/// admission, so an `i`/`k`/`x` that turns out to write nothing (a failed
/// condition, a missing key) counts too: the follow-up it kept a key out of
/// cannot wait for its verdict without every later registration carrying
/// the gates before it, which a pipelined run of increments would pile up.
/// The key is then left without the earlier request's copy on the added
/// owner, as before issue #2308.
fn writes_its_keys(request: &Request) -> bool {
    match request {
        Request::Get { .. } | Request::MultiGet { .. } => false,
        Request::Touch { ttl, .. } | Request::MultiTouch { ttl, .. } => expires_at_once(*ttl),
        _ => true,
    }
}

/// The keys of a request that visits a `wide` registration's gates
/// (`FollowUpGate::later_keys`), hashed once for all of them, and only if a
/// gate asks.
struct LaterKeys<'a> {
    keys: &'a [Bytes],
    hashes: Option<Vec<u64>>,
    set: Option<std::collections::HashSet<u64>>,
}

impl<'a> LaterKeys<'a> {
    fn new(keys: &'a [Bytes]) -> Self {
        Self {
            keys,
            hashes: None,
            set: None,
        }
    }

    fn hashes(&mut self) -> &[u64] {
        let keys = self.keys;
        self.hashes
            .get_or_insert_with(|| keys.iter().map(|key| order_hash(key)).collect())
    }

    fn set(&mut self) -> &std::collections::HashSet<u64> {
        let keys = self.keys;
        let hashes = self
            .hashes
            .get_or_insert_with(|| keys.iter().map(|key| order_hash(key)).collect());
        self.set
            .get_or_insert_with(|| hashes.iter().copied().collect())
    }
}

/// Whether `wait` is still to be released.
fn order_pending(wait: &OrderWait) -> bool {
    wait.has_changed().is_ok()
}

/// What `ConnectionOrder` identifies a namespace or a key by. A request's
/// `Bytes` are slices of the connection's receive buffer, and keeping one
/// would keep the whole allocation (up to a frame's size) alive, outside
/// every budget, for as long as the registration stays in the map — a
/// connection gone idle after one `i` would hold it until it closed. A
/// hash holds nothing. Two names that collide only make a request wait that
/// did not have to, on a connection that sent both.
fn order_hash(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

async fn order_wait(mut wait: OrderWait) {
    // Nothing is ever sent: this returns when the sender is dropped.
    while wait.changed().await.is_ok() {}
}

/// What a client connection's reader has to know to keep one request from
/// overtaking an earlier one on the same key (issue #1659).
///
/// The reader enqueues each request's first backend frames inline, in
/// request order, and that order is all a same-key chain needs — except for
/// `i`/`k`/`x`: the replica frames of their result (a plain `Set`/`Delete`)
/// cannot be enqueued before the primary has answered, so they used to go
/// out after a later request on the key was already on the replica, and
/// overwrote it. So an `i`/`k`/`x` registers here, per key, a signal that
/// fires once its result is enqueued on the replicas (or the command ends
/// without one), and a later request that touches the key waits for it
/// before it is dispatched.
///
/// Only that request waits. The reader does not: a request with something
/// to wait for is dispatched from its own task (`dispatch_ordered`) while
/// the reader goes on, so requests on other keys, and every other
/// connection, are unaffected — a connection that never pipelines a
/// same-key request behind an `i`/`k`/`x` takes the old inline path with
/// one hash lookup per request. A request that waits is itself registered
/// until it is dispatched, so a third request on the key waits for it in
/// turn: waiting for the latest registration is waiting for all earlier
/// ones. `m`/`o`/`y` touch every key they carry (a batch of more than
/// `ORDER_MULTI_KEYS_MAX` keys is registered for its whole namespace, to
/// bound what the connection keeps); `c` covers every key of its
/// namespace and `F` every key, and later requests in that scope wait for
/// the clear in the same way.
///
/// One request does not wait to be dispatched: an `i`/`k`/`x` whose pending
/// registrations are all of `i`/`k`/`x` that were themselves dispatched
/// inline. Its primary frame is enqueued inline too, behind theirs on the
/// same primary (which applies and answers them in that order), and what
/// waits is its driver, which holds back the replica frames of its result
/// until theirs are enqueued (`OrderSlot::after`). A run of increments of
/// one key therefore stays pipelined at the primary while the replicas still
/// receive their results in request order. Anything else in the way — a
/// deferred request, a clear, an `i`/`k`/`x` that was itself deferred (its
/// primary frame is not yet enqueued, so one dispatched inline would
/// overtake it) — defers the request as above.
///
/// The maps hold hashes (`order_hash`), not the request's bytes.
struct ConnectionOrder {
    /// Keyed by `order_hash` of the namespace.
    namespaces: HashMap<u64, NamespaceOrder>,
    /// The latest registered `F`.
    everything: Option<OrderWait>,
    /// Registrations since the maps were last swept of released entries.
    registered: usize,
    /// Registrations after which they are swept again.
    sweep_after: usize,
}

#[derive(Default)]
struct NamespaceOrder {
    /// The latest registered `c` of the namespace.
    clear: Option<OrderWait>,
    /// The latest registered `m`/`o`/`y` with more than
    /// `ORDER_MULTI_KEYS_MAX` keys: registered for the namespace as a whole
    /// instead of per key, so what a connection keeps of it does not grow
    /// with the request. A request on any key of the namespace waits for it.
    wide: Option<Registration>,
    /// Keyed by `order_hash` of the key.
    keys: HashMap<u64, Registration>,
}

/// The latest registration of a key.
struct Registration {
    wait: OrderWait,
    /// Registered by an `i`/`k`/`x` whose primary frame was enqueued inline,
    /// in request order: another `i`/`k`/`x` may follow it inline.
    inline_primary: bool,
    /// The `FollowUpGate`s a later request on the key has to reach (issue
    /// #2341): the registering request's own, and those of the registration
    /// it replaced that are still held, unless it wrote the key. A request
    /// that writes the key has recorded it on those gates, or waits for
    /// their follow-up, so a later one need not reach them again; one that
    /// only reads it has not, and they stay reachable through it.
    ///
    /// Weak: only the request's driver holds its gate, so a gate is gone
    /// once its follow-up can no longer start, however many registrations
    /// (one per key of a batch) name it.
    gates: Vec<Weak<FollowUpGate>>,
}

impl Registration {
    /// What a later request touching `key` (`None`: the whole scope) has
    /// to wait for here.
    fn push_into(&self, pending: &mut Pending, key: Option<u64>, writes: bool) {
        pending.push(&self.wait, self.inline_primary);
        self.push_gates(pending, key, writes);
    }

    /// The gates' part of `push_into`.
    fn push_gates(&self, pending: &mut Pending, key: Option<u64>, writes: bool) {
        for gate in self.gates.iter().filter_map(Weak::upgrade) {
            if let Some(wait) = gate.later(key, writes) {
                pending.push(&wait, false);
            }
        }
    }

    /// `push_gates` for every key of a later request at once, visiting
    /// each gate once (issue #2376): what a `wide` registration, whose
    /// gates every request in the namespace reaches, has to do.
    fn push_gates_once(&self, pending: &mut Pending, keys: &[Bytes], writes: bool) {
        let mut later = LaterKeys::new(keys);
        for gate in self.gates.iter().filter_map(Weak::upgrade) {
            if let Some(wait) = gate.later_keys(&mut later, writes) {
                pending.push(&wait, false);
            }
        }
    }

    /// Whether the registration still matters to a later request.
    fn live(&self) -> bool {
        order_pending(&self.wait) || self.gates.iter().any(|gate| gate.strong_count() > 0)
    }

    /// The gates a new registration has: `own`, and those of `replaced`
    /// still held when `carry`.
    fn carried_gates(
        own: Option<&Arc<FollowUpGate>>,
        replaced: Option<&Registration>,
        carry: bool,
    ) -> Vec<Weak<FollowUpGate>> {
        let mut gates: Vec<Weak<FollowUpGate>> = own.map(Arc::downgrade).into_iter().collect();
        if let Some(replaced) = replaced.filter(|_| carry) {
            gates.extend(
                replaced
                    .gates
                    .iter()
                    .filter(|gate| gate.strong_count() > 0)
                    .cloned(),
            );
        }
        gates
    }
}

/// What `ConnectionOrder::admit` collected for a request.
struct Pending {
    waits: Vec<OrderWait>,
    /// Whether every pending wait is an `inline_primary` registration.
    only_inline_primary: bool,
}

impl Pending {
    fn new() -> Self {
        Self {
            waits: Vec::new(),
            only_inline_primary: true,
        }
    }

    fn push(&mut self, wait: &OrderWait, inline_primary: bool) {
        if order_pending(wait) {
            self.waits.push(wait.clone());
            self.only_inline_primary &= inline_primary;
        }
    }
}

/// What `dispatch_request` is given of the connection's order for a request.
#[derive(Default)]
struct OrderSlot {
    /// Released once the request's frames are enqueued; see
    /// `dispatch_request`.
    signal: Option<OrderSignal>,
    /// For an `i`/`k`/`x` dispatched inline behind earlier ones: the points
    /// its driver has to wait for before it hands its result to the
    /// replicas, and before it releases `signal` — a request waiting for
    /// `signal` is thereby behind the whole run.
    after: Vec<OrderWait>,
}

impl OrderSlot {
    /// Ends a slot whose request returned without a command of its own to
    /// wait for (no ring, no owner): its signal is released only once the
    /// points in `after` are, as it would have been after the command, so a
    /// request waiting for it is still behind the `i`/`k`/`x` dispatched
    /// inline ahead of this one.
    fn release_after_waits(self) {
        let OrderSlot { signal, after } = self;
        if after.is_empty() {
            return;
        }
        tokio::spawn(async move {
            for wait in after {
                order_wait(wait).await;
            }
            drop(signal);
        });
    }
}

/// What `ConnectionOrder::admit` decided about one request.
struct OrderTicket {
    /// Points in the connection's order the request has to come after.
    waits: Vec<OrderWait>,
    /// Released when the request's frames are enqueued; `None` when nothing
    /// needs to wait for this request.
    signal: Option<OrderSignal>,
    /// Whether the request is dispatched only after `waits` (from
    /// `dispatch_ordered`). When not, `waits` is empty or belongs to an
    /// `i`/`k`/`x` that goes inline and hands them to its driver.
    defer: bool,
}

impl OrderTicket {
    /// The slot for a request dispatched inline.
    fn into_slot(self) -> OrderSlot {
        OrderSlot {
            signal: self.signal,
            after: self.waits,
        }
    }
}

/// Whether `request`'s replica legs are enqueued only after the primary's
/// reply: a touch that expires the keys it finds, or a delete.
fn replicas_after_primary(request: &Request) -> bool {
    match request {
        Request::Touch { ttl, .. } | Request::MultiTouch { ttl, .. } => expires_at_once(*ttl),
        Request::Delete { .. } => true,
        _ => false,
    }
}

/// Registrations between sweeps of released entries, at least.
const ORDER_SWEEP_MIN: usize = 1024;

/// The most keys of one `m`/`o`/`y` that `ConnectionOrder` registers one by
/// one. The entries outlive the request until the next sweep (or the end of
/// the connection), outside every in-flight budget, so a batch of a million
/// short keys would leave tens of megabytes behind per connection. A wider
/// batch registers for its namespace as a whole (`NamespaceOrder::wide`):
/// a later request on any key of that namespace waits for it, which only a
/// connection that pipelines behind such a batch notices.
const ORDER_MULTI_KEYS_MAX: usize = 64;

impl ConnectionOrder {
    fn new() -> Self {
        Self {
            namespaces: HashMap::new(),
            everything: None,
            registered: 0,
            sweep_after: ORDER_SWEEP_MIN,
        }
    }

    /// Decides what `request` has to wait for and whether later requests
    /// have to wait for it, and registers it for them if so. A request that
    /// waits on nothing and is not an `i`/`k`/`x` is enqueued inline before
    /// the reader parses the next one, so nothing can overtake it and it
    /// registers nothing.
    fn admit(&mut self, request: &Request) -> OrderTicket {
        let pending = self.pending_for(request);
        let primary_evaluated = matches!(
            request,
            Request::Incr { .. } | Request::CasSet { .. } | Request::CasDelete { .. }
        );
        // An expiring touch (`t`/`y` with ttl 0) and a delete register too:
        // their replica legs go out only after the primary has answered
        // (issue #1847).
        if pending.waits.is_empty() && !primary_evaluated && !replicas_after_primary(request) {
            return OrderTicket {
                waits: pending.waits,
                signal: None,
                defer: false,
            };
        }
        let inline_primary = primary_evaluated && pending.only_inline_primary;
        let (mut signal, wait) = order_signal();
        // Issue #2341: the requests whose replica legs are in the order keep
        // a follow-up of them in it too.
        if primary_evaluated || replicas_after_primary(request) {
            signal.gate = Some(Arc::new(match request {
                Request::MultiTouch { keys, .. } if keys.len() > ORDER_MULTI_KEYS_MAX => {
                    FollowUpGate::for_wide_batch(keys)
                }
                _ => FollowUpGate::new(),
            }));
        }
        self.register_gated(request, wait, inline_primary, signal.gate.as_ref());
        OrderTicket {
            defer: !pending.waits.is_empty() && !inline_primary,
            waits: pending.waits,
            signal: Some(signal),
        }
    }

    fn pending_for(&self, request: &Request) -> Pending {
        let mut pending = Pending::new();
        if self.namespaces.is_empty() && self.everything.is_none() {
            return pending;
        }
        let writes = writes_its_keys(request);
        if let Some(wait) = &self.everything {
            pending.push(wait, false);
        }
        match request {
            Request::Get { namespace, key }
            | Request::Set { namespace, key, .. }
            | Request::Delete { namespace, key }
            | Request::Incr { namespace, key, .. }
            | Request::CasSet { namespace, key, .. }
            | Request::CasDelete { namespace, key, .. }
            | Request::Touch { namespace, key, .. } => {
                self.push_keys(&mut pending, namespace, std::slice::from_ref(key), writes);
            }
            Request::MultiGet { namespace, keys }
            | Request::MultiSet {
                namespace, keys, ..
            }
            | Request::MultiTouch {
                namespace, keys, ..
            } => self.push_keys(&mut pending, namespace, keys, writes),
            Request::Clear { namespace } => {
                if let Some(order) = self.namespaces.get(&order_hash(namespace)) {
                    order.push_all(&mut pending, writes);
                }
            }
            Request::ClearAll => {
                for order in self.namespaces.values() {
                    order.push_all(&mut pending, writes);
                }
            }
        }
        pending
    }

    fn push_keys(&self, pending: &mut Pending, namespace: &Bytes, keys: &[Bytes], writes: bool) {
        let Some(order) = self.namespaces.get(&order_hash(namespace)) else {
            return;
        };
        if let Some(wait) = &order.clear {
            pending.push(wait, false);
        }
        if let Some(wide) = &order.wide {
            pending.push(&wide.wait, false);
            if !keys.is_empty() {
                wide.push_gates_once(pending, keys, writes);
            }
        }
        for key in keys {
            let key = order_hash(key);
            if let Some(registration) = order.keys.get(&key) {
                registration.push_into(pending, Some(key), writes);
            }
        }
    }

    #[cfg(test)]
    fn register(&mut self, request: &Request, wait: OrderWait, inline_primary: bool) {
        self.register_gated(request, wait, inline_primary, None);
    }

    fn register_gated(
        &mut self,
        request: &Request,
        wait: OrderWait,
        inline_primary: bool,
        gate: Option<&Arc<FollowUpGate>>,
    ) {
        self.registered += 1;
        match request {
            Request::Get { namespace, key }
            | Request::Set { namespace, key, .. }
            | Request::Delete { namespace, key }
            | Request::Incr { namespace, key, .. }
            | Request::CasSet { namespace, key, .. }
            | Request::CasDelete { namespace, key, .. }
            | Request::Touch { namespace, key, .. } => {
                let keys = &mut self
                    .namespaces
                    .entry(order_hash(namespace))
                    .or_default()
                    .keys;
                let key = order_hash(key);
                let gates =
                    Registration::carried_gates(gate, keys.get(&key), !writes_its_keys(request));
                keys.insert(
                    key,
                    Registration {
                        wait,
                        inline_primary,
                        gates,
                    },
                );
            }
            Request::MultiGet { namespace, keys }
            | Request::MultiSet {
                namespace, keys, ..
            }
            | Request::MultiTouch {
                namespace, keys, ..
            } => {
                let order = self.namespaces.entry(order_hash(namespace)).or_default();
                if keys.len() > ORDER_MULTI_KEYS_MAX {
                    // Whatever this request waited for is behind `wide`
                    // too: it waited for every earlier registration it
                    // touched, and later requests wait for this one. The
                    // gates of the replaced `wide` are kept (issue #2341):
                    // this request wrote only its own keys of the
                    // namespace. Those of per-key registrations stay where
                    // they are.
                    let gates = Registration::carried_gates(gate, order.wide.as_ref(), true);
                    order.wide = Some(Registration {
                        wait,
                        inline_primary: false,
                        gates,
                    });
                } else {
                    self.registered += keys.len();
                    for key in keys {
                        let key = order_hash(key);
                        let gates = Registration::carried_gates(
                            gate,
                            order.keys.get(&key),
                            !writes_its_keys(request),
                        );
                        order.keys.insert(
                            key,
                            Registration {
                                wait: wait.clone(),
                                inline_primary: false,
                                gates,
                            },
                        );
                    }
                }
            }
            // The clear waited for everything in its scope, so waiting for
            // the clear is waiting for all of it. It also wrote every key of
            // the scope, which every gate there recorded (issue #2341).
            Request::Clear { namespace } => {
                let order = self.namespaces.entry(order_hash(namespace)).or_default();
                order.keys.clear();
                order.wide = None;
                order.clear = Some(wait);
            }
            Request::ClearAll => {
                self.namespaces.clear();
                self.everything = Some(wait);
            }
        }
        if self.registered >= self.sweep_after {
            self.sweep();
        }
    }

    /// Drops the entries that have been released: a connection that
    /// registers keys without end must not grow without bound.
    fn sweep(&mut self) {
        let mut live = 0;
        self.namespaces.retain(|_, order| {
            order.keys.retain(|_, registration| registration.live());
            if order
                .clear
                .as_ref()
                .is_some_and(|wait| !order_pending(wait))
            {
                order.clear = None;
            }
            if order.wide.as_ref().is_some_and(|wide| !wide.live()) {
                order.wide = None;
            }
            live += order.keys.len();
            !order.keys.is_empty() || order.clear.is_some() || order.wide.is_some()
        });
        if self
            .everything
            .as_ref()
            .is_some_and(|wait| !order_pending(wait))
        {
            self.everything = None;
        }
        self.registered = 0;
        self.sweep_after = ORDER_SWEEP_MIN.max(live.saturating_mul(2));
    }
}

impl NamespaceOrder {
    fn push_all(&self, pending: &mut Pending, writes: bool) {
        if let Some(wait) = &self.clear {
            pending.push(wait, false);
        }
        if let Some(wide) = &self.wide {
            wide.push_into(pending, None, writes);
        }
        for registration in self.keys.values() {
            registration.push_into(pending, None, writes);
        }
    }
}

/// `dispatch_request` for a request that has to come after earlier ones on
/// its keys (`ConnectionOrder`): a task of its own waits for them, then
/// dispatches the request and forwards its result to the receiver returned
/// here, which the reader queues for the writer at the request's place in
/// the connection's reply order straight away. Each wait ends when the
/// request it is for has its frames enqueued, so it is bounded by what
/// bounds that request — the primary's reply, for an `i`/`k`/`x`, which
/// the proxy's backend timeouts bound whether or not the primary is alive.
fn dispatch_ordered(
    context: Arc<ProxyContext>,
    request: Request,
    tag: Option<u32>,
    retry_capable: bool,
    charge: Arc<InFlightCharge>,
    ticket: OrderTicket,
) -> oneshot::Receiver<DriverResult> {
    let (mut result_tx, result_rx) = oneshot::channel();
    tokio::spawn(async move {
        let OrderTicket { waits, signal, .. } = ticket;
        for wait in waits {
            tokio::select! {
                () = order_wait(wait) => {}
                // The client is gone (its writer dropped the queue): the
                // request is not applied, like one still in the buffer.
                () = result_tx.closed() => return,
            }
        }
        let slot = OrderSlot {
            signal,
            after: Vec::new(),
        };
        let driver = dispatch_request(context, request, tag, retry_capable, charge, slot).await;
        if let Ok(result) = driver.await {
            let _ = result_tx.send(result);
        }
    });
    result_rx
}

async fn handle_client(
    stream: ServerStream,
    context: Arc<ProxyContext>,
    budgets: ClientBudgets,
) -> io::Result<()> {
    let ClientBudgets {
        proxy: proxy_in_flight_bytes,
        parked: parked_in_flight_bytes,
        ip: ip_in_flight_share,
        admission_wait,
    } = budgets;
    let (mut read_half, mut write_half) = tokio::io::split(stream);

    // The FIFO between reader and writer: each entry resolves to the
    // bytes to send. Bounded, so a client that pipelines without reading
    // responses back-pressures the reader instead of growing a queue.
    let (fifo_tx, mut fifo_rx) = mpsc::channel::<ClientReply>(CLIENT_IN_FLIGHT);
    // This connection's share of in-flight bytes; the proxy-wide budget
    // is charged after it (see `InFlightCharge`).
    let connection_in_flight_bytes = InFlightBudget::new(CLIENT_IN_FLIGHT_BYTES);

    let writer_context = Arc::clone(&context);
    let writer = tokio::spawn(async move {
        while let Some(reply) = fifo_rx.recv().await {
            #[cfg(test)]
            let replied = reply.request;
            let ClientReply { result, charge, .. } = reply;
            match result.await {
                Ok(Ok(response)) => {
                    // Issue #420: bounded like every other write in this
                    // module. A client that stops reading its socket
                    // would otherwise park this `write_all` forever —
                    // and `handle_client`'s teardown (`drop(fifo_tx);
                    // writer.await`) would then hang right along with
                    // it, leaking this connection's `max_connections`
                    // permit for good. A timeout is treated exactly like
                    // a write error: stop delivering and let the caller
                    // tear the connection down.
                    if infra::write_all_within(&mut write_half, &response, CLIENT_WRITE_TIMEOUT)
                        .await
                        .is_err()
                    {
                        // The queue behind this reply is dropped with its
                        // charges' shares; a request that is still being
                        // served keeps the share its driver holds
                        // (`DriverTx`) until the driver finishes.
                        return (write_half, false);
                    }
                    #[cfg(test)]
                    if let Some(request) = replied {
                        record(Observed::Replied { request });
                    }
                    // Written and about to be dropped: the bytes this
                    // request was charged are free again, unless its
                    // driver is still working on it.
                    drop(response);
                    drop(charge);
                }
                Ok(Err(_)) | Err(_) => {
                    writer_context
                        .upstream_failures_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let _ = infra::write_all_within(&mut write_half, b"E\n", CLIENT_WRITE_TIMEOUT)
                        .await;
                    // Frames pipelined behind the failed request are still
                    // arriving: the teardown drains them, as it does after
                    // the client's own rejections, so the close is a FIN
                    // and not a reset that can discard the `E`.
                    return (write_half, true);
                }
            }
        }
        (write_half, false)
    });

    let mut buf = BytesMut::new();
    // Issue #1034: what `buf`'s capacity beyond
    // `REQUEST_BUFFER_SHRINK_THRESHOLD` is charged against the in-flight
    // budgets (this connection's, its source IP's, the proxy's), and the
    // charge holding it: grown before the buffer is, released when the
    // buffer shrinks. A request is charged only once its frame is fully
    // parsed; without this, each of a thousand authenticated connections
    // could buffer a declared 1 MiB frame outside the budget that is
    // meant to bound the proxy's working memory. The node charges its
    // receive buffer the same way.
    let mut receive_charge: Option<InFlightCharge> = None;
    let mut receive_charged = 0usize;
    // The admission of the `m`/`o`/`y` frame at the front of `buf`, taken
    // before the frame was parsed (`ParseOutcome::ChargeRequired`) and
    // handed to the request that parse then yields.
    let mut frame_charge: Option<InFlightCharge> = None;
    let mut authenticated = context.secret.is_none();
    // Whether an `A` handshake has already been processed on this
    // connection. Distinct from `authenticated` (true from the start in
    // no-secret mode), so the first `A` still negotiates tagging while a
    // second one is rejected rather than allowed to flip `tagged`
    // mid-stream and desync every following frame.
    let mut auth_negotiated = false;
    let mut tagged = false;
    // Issue #125: set when the client's `A` carried the `R` token.
    // Stable before any request is dispatched (auth precedes requests),
    // so it can be passed to `dispatch_request` by value.
    let mut retry_capable = false;
    let mut drain = context.drain.clone();
    let mut scan = RequestScanState::default();
    // Issue #1659: which keys have an earlier request of this connection
    // still to hand its frames to the backends.
    let mut order = ConnectionOrder::new();
    #[cfg(test)]
    let mut requests_read = 0;
    // The fixed pre-auth deadline (`AUTH_DEADLINE`): never moved, so no
    // amount of slow trickling extends it. Irrelevant in no-secret mode,
    // where `authenticated` starts true and is never consulted.
    let auth_deadline = tokio::time::Instant::now() + AUTH_DEADLINE;
    // The read deadline after the handshake: anchored to accept time
    // here and re-anchored to `now + IDLE_TIMEOUT` only when a frame
    // completes (the handshake, or a request as it is dispatched) —
    // never on a bare read, which used to let a client that trickled
    // one byte every few seconds hold the connection, its permits and a
    // ~1 MiB unfinished frame forever. The node anchors its deadline
    // the same way.
    let mut deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;

    let mut drain_rejected = false;
    let result: io::Result<()> = 'connection: loop {
        // Parse everything already buffered before reading more.
        loop {
            // Until the secret is checked the only acceptable frame is a
            // small `A` (`PREAUTH_MAX_BYTES`); anything bigger is a parse
            // error here, before its body is ever buffered.
            let max_frame = if authenticated {
                MAX_CLIENT_FRAME_SIZE
            } else {
                PREAUTH_MAX_BYTES
            };
            let buffered = buf.len();
            // What the connection holds if a parsed request has to wait
            // for admission: the buffer's whole allocation (the frame,
            // anything pipelined behind it, and its slack), which the
            // request's value slices keep alive.
            let buffered_capacity = buf.capacity();
            match parse_request_limited(&mut buf, tagged, &mut scan, max_frame) {
                Ok(ParseOutcome::Incomplete) => break,
                Ok(ParseOutcome::Auth {
                    secret,
                    tagging,
                    retry_capable: retryable,
                }) => {
                    deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;
                    if auth_negotiated {
                        // A repeat `A` after the handshake is a protocol
                        // violation — answer `E` and close (the node's
                        // stance on any protocol error) rather than let it
                        // re-negotiate tagging on a live connection. The
                        // connection has authenticated by now, so the `E`
                        // is followed by the same bounded drain as a
                        // malformed frame's (#1941): closing with pipelined
                        // frames still unread sends a reset, which can
                        // discard the `E` before the client reads it.
                        drain_rejected = true;
                        let _ = fifo_tx.send(ClientReply::protocol_error()).await;
                        break 'connection Ok(());
                    }
                    let accepted = match &context.secret {
                        Some(required) => secrets_match(&secret, required),
                        // No secret configured: any non-empty secret is
                        // accepted, same as the node.
                        None => true,
                    };
                    let (response_tx, response_rx) = oneshot::channel();
                    let reply: &[u8] = if accepted {
                        authenticated = true;
                        auth_negotiated = true;
                        tagged = tagging;
                        retry_capable = retryable;
                        if tagging { b"OnT\n" } else { b"On\n" }
                    } else if tagging {
                        // A refusal echoes the `T` the client asked for, as
                        // a node's does, so a client reads the same three
                        // or four bytes whichever of the two it dialed.
                        b"EnT\n"
                    } else {
                        b"En\n"
                    };
                    let _ = response_tx.send(Ok(reply.to_vec()));
                    if fifo_tx
                        .send(ClientReply::uncharged(response_rx))
                        .await
                        .is_err()
                    {
                        break 'connection Ok(());
                    }
                    if !accepted {
                        break 'connection Ok(());
                    }
                }
                Ok(ParseOutcome::Ready(request, tag)) => {
                    if !authenticated {
                        let _ = fifo_tx.send(ClientReply::protocol_error()).await;
                        break 'connection Ok(());
                    }
                    // The writer is gone (it answered `E`, or a write
                    // failed or timed out): the client has been told the
                    // connection is over, so a frame it already sent must
                    // not be applied to the backends now — a `S`/`i` here
                    // would land with no reply ever delivered.
                    if fifo_tx.is_closed() {
                        break 'connection Ok(());
                    }
                    // Admission: reserve the request's worst-case bytes
                    // (this connection's share first, then its source
                    // IP's, then the proxy's) before it is dispatched,
                    // so a client that pipelines faster than its replies
                    // drain stops here instead of growing the proxy.
                    // Stops waiting for the same reasons the read below
                    // does, and after `admission_wait`: a request that
                    // cannot get its bytes by then is answered with the
                    // transient reply and the connection goes on.
                    let charge = match frame_charge.take() {
                        // An `m`/`o`/`y` frame was admitted before it was
                        // parsed (`ChargeRequired` below): that is this
                        // request's charge.
                        Some(charge) => charge,
                        None => {
                            let (replication, primaries) = admission_shape(&context);
                            let cost = request_cost(
                                &request,
                                buffered - buf.len(),
                                replication,
                                primaries,
                            );
                            // The frame's bytes are part of `cost`, so the
                            // receive buffer's charge goes before the wait
                            // (issue #1146); see the same step below. What
                            // the connection holds meanwhile (its receive
                            // buffer, `buffered_capacity`) is charged to
                            // the parked-frame pool for as long as the
                            // request waits.
                            receive_charge = None;
                            receive_charged = 0;
                            let admitted = admit_request(
                                cost,
                                || buffered_capacity,
                                [
                                    &connection_in_flight_bytes,
                                    &ip_in_flight_share.budgets.in_flight,
                                    &proxy_in_flight_bytes,
                                ],
                                [&ip_in_flight_share.budgets.parked, &parked_in_flight_bytes],
                                admission_wait,
                                &mut drain,
                                &fifo_tx,
                            )
                            .await;
                            match admitted {
                                Admission::Granted(charge) => charge,
                                Admission::Closed => break 'connection Ok(()),
                                Admission::TimedOut | Admission::Refused => {
                                    // Nothing was dispatched, so the request
                                    // was not applied. The request is done
                                    // with, so the idle deadline starts over
                                    // like after any completed frame.
                                    deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;
                                    if !send_transient(&fifo_tx, retry_capable, tag).await {
                                        break 'connection Ok(());
                                    }
                                    continue;
                                }
                            }
                        }
                    };
                    deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;
                    // Dispatch inline (awaiting the ordered backend
                    // enqueues) before parsing the next request — see
                    // `dispatch_request` on why order matters here.
                    let charge = Arc::new(charge);
                    // Issue #1659: a request on a key an earlier `i`/`k`/`x`
                    // of this connection has not yet handed its result to
                    // the replicas for is dispatched from a task that waits
                    // for that; the reader goes on. (An `i`/`k`/`x` behind
                    // others dispatched inline goes inline too.)
                    let ticket = order.admit(&request);
                    #[cfg(test)]
                    let (ticket, observed_request) =
                        record_read(&request, ticket, &mut requests_read);
                    let result = if !ticket.defer {
                        dispatch_request(
                            Arc::clone(&context),
                            request,
                            tag,
                            retry_capable,
                            Arc::clone(&charge),
                            ticket.into_slot(),
                        )
                        .await
                    } else {
                        dispatch_ordered(
                            Arc::clone(&context),
                            request,
                            tag,
                            retry_capable,
                            Arc::clone(&charge),
                            ticket,
                        )
                    };
                    if fifo_tx
                        .send(ClientReply {
                            result,
                            charge: Some(charge),
                            #[cfg(test)]
                            request: Some(observed_request),
                        })
                        .await
                        .is_err()
                    {
                        break 'connection Ok(());
                    }
                }
                Ok(ParseOutcome::ChargeRequired(frame, tag)) => {
                    // An `m`/`o`/`y` frame is admitted before it is
                    // parsed: its key vectors are 32 bytes per key (64
                    // for `o`) that nothing charges but the admission,
                    // which can wait for `admission_wait` (issue #1144).
                    // The cost is known from the header alone, so it is
                    // charged now, while no per-key memory exists, and the
                    // parse that follows hands the request this charge.
                    if !authenticated {
                        let _ = fifo_tx.send(ClientReply::protocol_error()).await;
                        break 'connection Ok(());
                    }
                    if fifo_tx.is_closed() {
                        break 'connection Ok(());
                    }
                    let (replication, primaries) = admission_shape(&context);
                    let cost = multi_request_cost(
                        frame.kind,
                        frame.keys,
                        frame.frame_len,
                        replication,
                        primaries,
                    );
                    // Issue #1146: the connection holds no receive-buffer
                    // charge while it waits. The frame's bytes are part of
                    // `cost` (`frame_len`), so it asks for that in full
                    // and the receive charge, which would otherwise be
                    // waited on by whoever is ahead of it in the queue
                    // and wait on whoever is behind, is given back first.
                    // Two connections of one source IP, one finishing a
                    // frame over the free threshold while the other's
                    // request costs the whole share, otherwise each held
                    // what the other needed until `admission_wait` ran
                    // out. A pipelined remainder still in the buffer is
                    // charged again below, as the buffer's growth. What
                    // the connection holds while the request waits (its
                    // receive buffer, shrunk to the frame first: nothing
                    // pins its slack yet) is charged to the parked-frame
                    // pool instead, which bounds it to the budget's size
                    // again and refuses, at once, a request that would
                    // wait while the pool is full.
                    receive_charge = None;
                    receive_charged = 0;
                    let admitted = admit_request(
                        cost,
                        || {
                            shrink_to_contents(&mut buf);
                            buf.capacity()
                        },
                        [
                            &connection_in_flight_bytes,
                            &ip_in_flight_share.budgets.in_flight,
                            &proxy_in_flight_bytes,
                        ],
                        [&ip_in_flight_share.budgets.parked, &parked_in_flight_bytes],
                        admission_wait,
                        &mut drain,
                        &fifo_tx,
                    )
                    .await;
                    match admitted {
                        Admission::Granted(charge) => {
                            frame_charge = Some(charge);
                            scan.frame_charged = true;
                        }
                        Admission::Closed => break 'connection Ok(()),
                        Admission::TimedOut | Admission::Refused => {
                            // As for any request that gives up waiting (or
                            // was refused the wait), except that this one
                            // is still in the buffer: drop its bytes, or
                            // the next parse would read them as a new
                            // frame.
                            let _ = buf.split_to(frame.frame_len);
                            scan = RequestScanState::default();
                            deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;
                            if !send_transient(&fifo_tx, retry_capable, tag).await {
                                break 'connection Ok(());
                            }
                        }
                    }
                }
                Err(_) => {
                    // A request this proxy refuses to read on (over the
                    // size limit, or malformed) has usually been sent in
                    // part or whole behind its header. Once the client has
                    // authenticated, the `E` is followed by a bounded read
                    // of what is still arriving (`drain_rejected_request`,
                    // below the loop); before that, a peer does not get to
                    // hold its connection for that long.
                    drain_rejected = authenticated;
                    let _ = fifo_tx.send(ClientReply::protocol_error()).await;
                    break 'connection Ok(());
                }
            }
        }
        // The released capacity is released from the budgets too. A
        // buffer whose capacity fell to the free threshold on its own
        // (`split_to` leaves a frame's bytes with the frame, so a 128 KiB
        // buffer that gave up a 70 KiB frame has 58 KiB) is not shrunk
        // but holds nothing chargeable either: its charge goes as well,
        // or an idle connection would keep part of its source IP's share
        // until it closed, and a neighbour asking for the whole share
        // would wait for it.
        //
        // A buffer already grown to the length of the frame it is filling
        // is neither: with the header in, it holds 4 KiB of a 1 MB frame
        // and is exactly as big as the frame needs. Shrinking it there
        // would give the charge back and make the growth below allocate
        // and charge the whole frame again, on every read until 64 KiB had
        // arrived, each time at the back of the budgets' queues.
        let sized_to_pending_frame = scan
            .frame_end
            .is_some_and(|end| end > buf.len() && end <= buf.capacity());
        if (!sized_to_pending_frame && shrink_drained_buffer(&mut buf))
            || buf.capacity() <= REQUEST_BUFFER_SHRINK_THRESHOLD
        {
            receive_charge = None;
            receive_charged = 0;
        } else if receive_charged == 0 {
            // Admission gave the charge back (above) and the buffer still
            // holds more than the free threshold of the next frame: copy it
            // into a buffer of its own size, which the growth below
            // charges again before reading on, rather than let the old
            // allocation, which the admitted frame shares, fill up
            // uncharged.
            let mut compact = BytesMut::with_capacity(buf.len());
            compact.extend_from_slice(&buf);
            buf = compact;
        }

        // Issue #124: a drain stops the intake — everything already
        // dispatched still flows back through the writer's FIFO below.
        if *drain.borrow() {
            break 'connection Ok(());
        }

        let read_deadline = if authenticated {
            deadline
        } else {
            auth_deadline
        };

        // Grow the buffer under control (issue #1034): charged against
        // the in-flight budgets *before* it is allocated, so what a
        // thousand connections mid-frame hold is bounded by the budgets
        // rather than by the connection count. The first 64 KiB of every
        // connection are free (a pre-handshake buffer never gets past
        // them); a connection that cannot get the growth by its frame
        // deadline is closed, like one that trickled.
        //
        // Once a frame's header is in, its length is known, and the buffer
        // is grown to exactly that in one step (issue #1147): in
        // doublings a connection kept every earlier step while it waited
        // for the next, so enough uploads at once (about 66 of 1 MiB
        // against a 64 MiB share) each held part of the share and waited
        // for more, none finishing to give any back, until the frame
        // deadline closed them. A connection waiting for its one step
        // holds nothing it could be waited on for. A header that is still
        // arriving doubles the buffer within the free 64 KiB and, if it
        // outgrows them (a multi-key header of tens of thousands of keys),
        // takes the largest frame's worth in one step for the same reason.
        const READ_CHUNK: usize = 4096;
        let frame_end = scan.frame_end.filter(|end| *end > buf.len());
        let grown = match frame_end {
            Some(end) => (end > buf.capacity()).then_some(end),
            None if buf.capacity() - buf.len() >= READ_CHUNK => None,
            // A header still arriving doubles the buffer only while the
            // doubling stays within the free threshold; past it, it takes
            // the largest frame's worth in one step. (It used to reach
            // that step by accident: doubling from 65,456 bytes to 130,912
            // was shrunk back the moment a 4 KiB-aligned read left exactly
            // 64 KiB in it, which a read of whatever had arrived did not.)
            None if buf.capacity() >= REQUEST_BUFFER_SHRINK_THRESHOLD
                || buf.capacity() * 2 > REQUEST_BUFFER_SHRINK_THRESHOLD =>
            {
                let max_frame = if authenticated {
                    MAX_CLIENT_FRAME_SIZE
                } else {
                    PREAUTH_MAX_BYTES
                };
                Some(max_frame.max(buf.len() + READ_CHUNK))
            }
            None => Some((buf.capacity() * 2).max(buf.len() + READ_CHUNK)),
        };
        if let Some(grown) = grown {
            #[cfg(test)]
            count_read_buffer_growth();
            let want = [
                &connection_in_flight_bytes,
                &ip_in_flight_share.budgets.in_flight,
                &proxy_in_flight_bytes,
            ]
            .into_iter()
            .fold(
                grown.saturating_sub(REQUEST_BUFFER_SHRINK_THRESHOLD),
                |want, budget| budget.clamp(want),
            );
            if want > receive_charged {
                let more = want - receive_charged;
                let charged = tokio::select! {
                    charged = tokio::time::timeout_at(read_deadline, async {
                        let connection = connection_in_flight_bytes.charge(more).await?;
                        let ip = ip_in_flight_share.budgets.in_flight.charge(more).await?;
                        let proxy = proxy_in_flight_bytes.charge(more).await?;
                        Some(InFlightCharge {
                            _connection: connection,
                            _ip: ip,
                            _proxy: proxy,
                        })
                    }) => charged,
                    () = drained(&mut drain) => break 'connection Ok(()),
                    () = fifo_tx.closed() => break 'connection Ok(()),
                };
                match charged {
                    Ok(Some(more)) => {
                        receive_charged = want;
                        match receive_charge.as_mut() {
                            Some(held) => held.merge(more),
                            None => receive_charge = Some(more),
                        }
                    }
                    Ok(None) => break 'connection Ok(()),
                    Err(_) => {
                        break 'connection Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "in-flight byte budget exhausted while receiving a request",
                        ));
                    }
                }
            }
            // Exactly what was charged: `reserve` may round up past it.
            let mut grown_buf = BytesMut::with_capacity(grown);
            grown_buf.extend_from_slice(&buf);
            buf = grown_buf;
        }

        // Straight into the buffer's own spare room — which is what was
        // charged above, so a read cannot grow it — and not past the end of
        // a frame whose buffer was sized to it. (A 4 KiB stack chunk copied
        // out cost 256 reads and copies for a 1 MiB frame; `room` is never
        // 0, the growth above leaves at least `READ_CHUNK` spare or the
        // frame's remainder.)
        let room = frame_end.map_or(buf.capacity() - buf.len(), |end| end - buf.len());
        let mut window = (&mut buf).limit(room);
        let read = tokio::select! {
            read = tokio::time::timeout_at(read_deadline, read_half.read_buf(&mut window)) => read,
            () = drained(&mut drain) => break 'connection Ok(()),
            // The writer returning drops the FIFO's receiver: stop at once
            // instead of sitting in `read` for `IDLE_TIMEOUT` holding the
            // socket, the global permit and the per-IP slot.
            () = fifo_tx.closed() => break 'connection Ok(()),
        };
        match read {
            Err(_) | Ok(Ok(0)) => break Ok(()),
            Ok(Ok(_)) => {}
            Ok(Err(error)) => break Err(error),
        }
    };

    #[cfg(test)]
    if *drain.borrow() {
        record(Observed::Draining);
    }
    // Closing the FIFO lets the writer drain what's pending, then stop.
    drop(fifo_tx);
    let writer_result = writer.await;
    #[cfg(test)]
    record(Observed::Closed);
    if let Ok((mut write_half, upstream_failed)) = writer_result
        && (drain_rejected || upstream_failed)
    {
        drain_rejected_request(&mut read_half, &mut write_half).await;
    }
    result
}

/// How long `drain_rejected_request` keeps reading after the `E` for the
/// client to close first. The node's `REJECTED_REQUEST_DRAIN_WINDOW`.
const REJECTED_REQUEST_DRAIN_WINDOW: Duration = Duration::from_secs(1);

/// After a refused request's `E`: half-close the write side (the client
/// sees the reply and EOF at once), then read and discard what is still
/// arriving, until the client closes, for at most
/// `REJECTED_REQUEST_DRAIN_WINDOW` and a request's worth of bytes. Closing
/// a socket that still has unread bytes in its receive buffer sends a
/// reset, which can discard the `E` on the client's side before it is
/// read; a client that keeps writing the body of an oversized request is
/// exactly that. The node does the same for the same limit.
async fn drain_rejected_request<R, W>(read_half: &mut R, write_half: &mut W)
where
    R: AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    // The half-close is inside the window too: over TLS it first flushes
    // the pending records, which blocks for as long as a peer that has
    // stopped reading keeps the send buffer full.
    let drain = async {
        let _ = write_half.shutdown().await;
        let mut sink = [0_u8; 8192];
        let mut discarded = 0;
        while discarded < MAX_REQUEST_SIZE {
            match read_half.read(&mut sink).await {
                Ok(0) | Err(_) => break,
                Ok(n) => discarded += n,
            }
        }
    };
    let _ = timeout(REJECTED_REQUEST_DRAIN_WINDOW, drain).await;
}

// ─── main ────────────────────────────────────────────────────────────

fn main() -> ExitCode {
    let args = match infra::command_line_args()
        .map_err(ArgsError::Invalid)
        .and_then(|raw| parse_args_from(raw.into_iter()))
    {
        Ok(args) => args,
        Err(ArgsError::Help(message)) => {
            println!("{message}");
            return ExitCode::SUCCESS;
        }
        Err(ArgsError::Invalid(message)) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };

    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("no other rustls crypto provider is installed this early in the process");

    let tls_acceptor = match (&args.tls_cert, &args.tls_key) {
        (Some(cert), Some(key)) => match load_tls_acceptor(cert, key) {
            Ok(acceptor) => Some(acceptor),
            Err(error) => {
                eprintln!("failed to load TLS certificate/key: {error}");
                return ExitCode::FAILURE;
            }
        },
        _ => None,
    };
    let tls_connector = match &args.tls_ca {
        Some(ca) => match load_tls_connector(ca) {
            Ok(connector) => Some(connector),
            Err(error) => {
                eprintln!("failed to load TLS CA: {error}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };

    // Client-side and backend-side TLS are configured independently (the
    // proxy is dialled by applications *and* dials discovery and every
    // node, carrying the shared secret both ways). Half-configuring it is
    // easy to do and otherwise silent: a proxy with no `--tls-ca` against
    // a TLS-only cluster looks fine to its clients and never obtains a
    // roster. Same check as the node and discovery binaries.
    if let Some(warning) = half_tls_warning(tls_acceptor.is_some(), tls_connector.is_some()) {
        eprintln!("{warning}");
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("failed to start the async runtime: {error}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(args, tls_acceptor, tls_connector)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("fatal: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(
    args: Args,
    tls_acceptor: Option<TlsAcceptor>,
    tls_connector: Option<TlsConnector>,
) -> io::Result<()> {
    let secret = read_auth_secret()?;

    let (ring_tx, ring_rx) = watch::channel(None);
    let (refresh_tx, refresh_rx) = mpsc::channel(16);
    let (drain_tx, drain_rx) = watch::channel(false);
    let identity = ProxyIdentity::generate();
    println!("INFO proxy identity: {}", identity.name);
    let backends = Arc::new(SharedBackends::new());

    // Issue #124: SIGTERM/SIGINT begin the drain — the orchestrator's
    // ordinary stop signal is the graceful path.
    tokio::spawn(async move {
        let _ = shutdown_signal().await;
        println!("INFO drain: stop signal received — deregistering and finishing in-flight work");
        let _ = drain_tx.send(true);
    });

    let context = Arc::new(ProxyContext {
        secret,
        tls_connector,
        ring: ring_rx,
        refresh_now: refresh_tx,
        drain: drain_rx.clone(),
        backends: Arc::clone(&backends),
        requests_total: std::sync::atomic::AtomicU64::new(0),
        upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
        replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
    });

    let listener = TcpListener::bind((args.host.as_str(), args.port)).await?;
    let local = listener.local_addr()?;
    println!(
        "INFO nanocached-proxy listening on {local} (discovery: {})",
        args.discovery.join(",")
    );
    nanocached::infra::warn_if_exposed_without_secret(
        "nanocached-proxy",
        local,
        context.secret.is_some(),
    );

    let limits = connection_limits(&args);
    let permits = Arc::new(Semaphore::new(limits.max_connections));
    let per_ip_connections: PerIpConnections = Arc::new(std::sync::Mutex::new(HashMap::new()));

    // Issue #124: the operations sidecar — /metrics + /healthz + /readyz
    // on its own listener. The HTTP framing and the listener's own
    // connection cap are `nanocached::infra` (shared with the node and
    // discovery); what each endpoint reports is this binary's own.
    if let Some(port) = args.metrics_port {
        let metrics_listener = TcpListener::bind((args.host.as_str(), port)).await?;
        let metrics_local = metrics_listener.local_addr()?;
        println!("INFO metrics endpoint listening on {metrics_local}");
        let metrics_permits = Arc::new(Semaphore::new(METRICS_MAX_CONNECTIONS));
        tokio::spawn(run_metrics_server(
            metrics_listener,
            Arc::clone(&context),
            Arc::clone(&permits),
            limits.max_connections,
            metrics_permits,
        ));
    }

    // Issue #2098: the refresher, which announces this proxy to discovery,
    // starts only once both listeners are bound. Started before, it sent
    // `Y` while a bind could still fail, and the error return sends no `Z`:
    // discovery listed a proxy that never listened until the liveness
    // timeout. And it announces the port the listener bound, not
    // `--port`: with `--port 0` that is the kernel's pick, where `0` itself
    // is refused (`Ed`) and the proxy never appeared in `Q`.
    let refresher = tokio::spawn(run_refresher(
        RefresherConfig {
            discovery: args.discovery.clone(),
            secret: context.secret.clone(),
            tls_connector: context.tls_connector.clone(),
            announce: Some((identity, local.port())),
            drain: drain_rx.clone(),
            ip_in_flight_share: ip_in_flight_share(args.max_in_flight_bytes),
        },
        ring_tx,
        refresh_rx,
        backends,
    ));

    serve(
        listener,
        context,
        tls_acceptor,
        ClientAdmission {
            permits,
            per_ip_connections,
            max_connections_per_ip: limits.max_connections_per_ip,
            in_flight: InFlightAdmission::new(&limits),
        },
        args.drain_timeout,
    )
    .await?;

    // The refresher exits after sending the deregistration; give it its
    // moment so `Z` reliably reaches discovery before the process ends.
    let _ = timeout(UPSTREAM_IO_TIMEOUT, refresher).await;
    println!("INFO drain complete");
    Ok(())
}

/// Resolves when the drain flag is (or becomes) `true`. A dropped
/// sender means "no drain will ever be signalled" (tests, or shutdown
/// paths that never arm it) — park forever rather than resolving, so a
/// `select!` arm built on this can never misread sender-drop as a
/// drain.
async fn drained(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Issue #124: minimal, dependency-free HTTP responder for Prometheus
/// text-format metrics and orchestrator probes. `/readyz` answers `503`
/// until the first roster fetch has landed — a proxy with no ring view
/// would answer clients `B`, so keep it out of rotation until then.
/// Unauthenticated by design (operational telemetry; keep the port
/// internal). Issue #233: `metrics_permits` bounds this listener's own
/// concurrent connections (`METRICS_MAX_CONNECTIONS`) — separate from
/// `permits`/`max_connections`, which this only reads for the client
/// connection gauge.
async fn run_metrics_server(
    listener: TcpListener,
    context: Arc<ProxyContext>,
    permits: Arc<Semaphore>,
    max_connections: usize,
    metrics_permits: Arc<Semaphore>,
) {
    // Tracked in a `JoinSet` and reaped as it goes (same shape as the node's
    // `run_metrics_server`), instead of bare detached `tokio::spawn`s whose
    // panic in `serve_metrics_connection` would go unobserved. Bounded by
    // `metrics_permits` regardless, so this never grows past that many
    // outstanding at once; when the process shuts down the runtime drops
    // this task and the set aborts whatever is left.
    let mut connection_tasks: JoinSet<()> = JoinSet::new();

    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,

            result = connection_tasks.join_next(), if !connection_tasks.is_empty() => {
                if let Some(Err(error)) = result {
                    eprintln!("WARN metrics connection task failed: {error}");
                }
                continue;
            }
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(error) => {
                // Issue #184: an unadorned `continue` here would
                // busy-loop this task hot under EMFILE/ENFILE instead of
                // backing off, making recovery harder right when file
                // descriptors are already scarce.
                if should_backoff_after_accept_error(&error) {
                    sleep(ACCEPT_ERROR_BACKOFF).await;
                }
                continue;
            }
        };

        // Issue #233: this listener has no client-listener-style busy
        // reply — cap it with its own small semaphore instead, dropping
        // the connection outright once it's exhausted rather than
        // spawning an unbounded number of handler tasks.
        let Ok(metrics_permit) = Arc::clone(&metrics_permits).try_acquire_owned() else {
            drop(stream);
            continue;
        };

        let context = Arc::clone(&context);
        let permits = Arc::clone(&permits);
        connection_tasks.spawn(async move {
            let _metrics_permit = metrics_permit;
            let _ = timeout(
                Duration::from_secs(5),
                serve_metrics_connection(stream, context, permits, max_connections),
            )
            .await;
        });
    }
}

async fn serve_metrics_connection(
    mut stream: TcpStream,
    context: Arc<ProxyContext>,
    permits: Arc<Semaphore>,
    max_connections: usize,
) -> io::Result<()> {
    let path = read_http_request_path(&mut stream).await?;

    let (status, body): (&str, String) = match path.as_str() {
        "/metrics" => {
            let client_connections = max_connections.saturating_sub(permits.available_permits());
            let backend_connections = context
                .backends
                .dialed
                .load(std::sync::atomic::Ordering::Relaxed);
            let requests = context
                .requests_total
                .load(std::sync::atomic::Ordering::Relaxed);
            let failures = context
                .upstream_failures_total
                .load(std::sync::atomic::Ordering::Relaxed);
            let replica_refusals = context
                .replica_refusals_total
                .load(std::sync::atomic::Ordering::Relaxed);
            let body = format!(
                "# HELP nanocached_proxy_client_connections Client connections currently held.\n\
                 # TYPE nanocached_proxy_client_connections gauge\n\
                 nanocached_proxy_client_connections {client_connections}\n\
                 # HELP nanocached_proxy_client_connections_max The --max-connections bound.\n\
                 # TYPE nanocached_proxy_client_connections_max gauge\n\
                 nanocached_proxy_client_connections_max {max_connections}\n\
                 # HELP nanocached_proxy_backend_connections Live shared connections to nodes.\n\
                 # TYPE nanocached_proxy_backend_connections gauge\n\
                 nanocached_proxy_backend_connections {backend_connections}\n\
                 # HELP nanocached_proxy_requests_total Requests dispatched (all ops).\n\
                 # TYPE nanocached_proxy_requests_total counter\n\
                 nanocached_proxy_requests_total {requests}\n\
                 # HELP nanocached_proxy_upstream_failures_total Requests that failed upstream after retries (answered E, or R to a retry-capable client).\n\
                 # TYPE nanocached_proxy_upstream_failures_total counter\n\
                 nanocached_proxy_upstream_failures_total {failures}\n\
                 # HELP nanocached_proxy_replica_refusals_total Replica legs of a write a node answered W or E: the client saw success, but that replica's copy is missing or stale until the next write.\n\
                 # TYPE nanocached_proxy_replica_refusals_total counter\n\
                 nanocached_proxy_replica_refusals_total {replica_refusals}\n"
            );
            ("200 OK", body)
        }
        "/healthz" => ("200 OK", "ok\n".to_string()),
        "/readyz" => {
            if *context.drain.borrow() {
                ("503 Service Unavailable", "draining\n".to_string())
            } else if context.ring.borrow().is_some() {
                ("200 OK", "ok\n".to_string())
            } else {
                ("503 Service Unavailable", "no roster yet\n".to_string())
            }
        }
        _ => ("404 Not Found", "not found\n".to_string()),
    };

    write_http_response(&mut stream, status, &body).await
}

/// What `serve` admits a client connection against: the global and
/// per-IP connection caps and the proxy-wide in-flight byte budget.
#[derive(Clone)]
struct ClientAdmission {
    permits: Arc<Semaphore>,
    per_ip_connections: PerIpConnections,
    max_connections_per_ip: usize,
    in_flight: InFlightAdmission,
}

/// How many connection-level log lines (a failed accept, a failed or
/// timed-out TLS handshake, a connection that ended in an error) the
/// proxy writes per second; the rest are counted and reported in one
/// summary line ahead of the next one written. Every one of these is
/// reachable by a peer that has not authenticated, one short connection
/// per line, and `eprintln!` is a blocking write on a runtime worker: a
/// flood within the connection caps wrote thousands of lines a second,
/// and a log sink that pushed back stalled the accept loop and the
/// backend tasks with it. The node and discovery bound their own the
/// same way.
const CONNECTION_LOG_LINES_PER_SECOND: u32 = 50;

static CONNECTION_LOG: LogLimiter =
    LogLimiter::new(CONNECTION_LOG_LINES_PER_SECOND, Duration::from_secs(1));

/// One connection-level line, through `CONNECTION_LOG`: written when the
/// budget allows, with the count of the lines dropped since the last one
/// ahead of it; otherwise only counted.
fn log_connection(line: std::fmt::Arguments<'_>) {
    let Some(suppressed) = CONNECTION_LOG.admit() else {
        return;
    };
    if suppressed > 0 {
        eprintln!("WARN {suppressed} more connection log lines (not logged individually)");
    }
    eprintln!("{line}");
}

/// The node's own `reject_over_limit` on an over-limit connection, off the
/// accept loop (a peer that never reads the `B` must not stall accepts):
/// no plaintext reply once TLS is configured, otherwise `B` bounded by
/// `TLS_HANDSHAKE_TIMEOUT`, then a half-close and a bounded drain, so a
/// client whose `A` frame is already sitting unread sees the `B` and a
/// FIN rather than a reset (#1940).
fn spawn_reject_over_limit(
    stream: TcpStream,
    peer: std::net::SocketAddr,
    tls_acceptor: &Option<TlsAcceptor>,
) {
    let tls_acceptor = tls_acceptor.clone();
    tokio::spawn(async move {
        reject_over_limit(
            stream,
            peer,
            &tls_acceptor,
            TLS_HANDSHAKE_TIMEOUT,
            b"B\n",
            log_connection,
        )
        .await;
    });
}

/// The accept loop, factored from `run` so tests can drive it against a
/// listener they bound themselves.
async fn serve(
    listener: TcpListener,
    context: Arc<ProxyContext>,
    tls_acceptor: Option<TlsAcceptor>,
    admission: ClientAdmission,
    drain_timeout: Duration,
) -> io::Result<()> {
    let ClientAdmission {
        permits,
        per_ip_connections,
        max_connections_per_ip,
        in_flight,
    } = admission;
    let mut connections = tokio::task::JoinSet::new();
    let mut drain = context.drain.clone();

    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            // Issue #124: drain — stop accepting; the listener drops at
            // the end of this function, so new dials are refused and a
            // bootstrapping client moves on to another proxy.
            () = drained(&mut drain) => break,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                // Issue #271: this used to be `return Err(error)`, tearing
                // down the whole proxy process on any accept() failure —
                // most of which (ECONNABORTED: the peer reset before the
                // handshake completed; EMFILE/ENFILE: transient resource
                // pressure) are recoverable and say nothing about this
                // listener's own health. Log and keep serving instead;
                // only a backoff (fd exhaustion specifically) changes the
                // loop's pace, never its continuation — matches the
                // metrics accept loop and discovery's accept loop.
                log_connection(format_args!("WARN accept failed: {error}"));
                if should_backoff_after_accept_error(&error) {
                    sleep(ACCEPT_ERROR_BACKOFF).await;
                }
                continue;
            }
        };
        let _ = stream.set_nodelay(true);

        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
            // Over the connection budget: answer busy and move on, the
            // node's own stance.
            spawn_reject_over_limit(stream, peer, &tls_acceptor);
            continue;
        };

        // Issue #520: the per-source-IP cap, layered under the global
        // permit above — without it a single source could hold every
        // `max_connections` permit by itself and starve every other
        // client, with the global semaphore never reporting anything
        // unusual short of the very last permit. Reserved before the
        // TLS handshake for the same reason as the global permit (a peer
        // that dials and stalls its handshake must not spend handshake
        // CPU/fds past the cap). Rejected exactly like the global cap:
        // same `B`, same close.
        let Some(per_ip_permit) =
            try_acquire_per_ip(&per_ip_connections, peer.ip(), max_connections_per_ip)
        else {
            spawn_reject_over_limit(stream, peer, &tls_acceptor);
            continue;
        };

        let context = Arc::clone(&context);
        let acceptor = tls_acceptor.clone();
        let budgets = in_flight.for_connection(peer.ip());
        connections.spawn(async move {
            let _permit = permit;
            let _per_ip_permit = per_ip_permit;
            let stream: ServerStream = match acceptor {
                None => MaybeTls::Plain(stream),
                // Tenth-pass audit (2026-09-02): bounded by
                // `TLS_HANDSHAKE_TIMEOUT` — without this, a peer that opens
                // the TCP connection and never sends a ClientHello holds
                // `_permit` (already acquired, above) forever, and enough
                // such connections exhaust `max_connections` and starve
                // legitimate clients. Mirrors the node's own accept path.
                Some(acceptor) => {
                    match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        Ok(Ok(tls)) => MaybeTls::Tls(Box::new(tls)),
                        Ok(Err(error)) => {
                            log_connection(format_args!(
                                "WARN TLS handshake with {peer} failed: {error}"
                            ));
                            return;
                        }
                        Err(_) => {
                            log_connection(format_args!(
                                "WARN TLS handshake with {peer} timed out"
                            ));
                            return;
                        }
                    }
                }
            };
            if let Err(error) = handle_client(stream, context, budgets).await {
                log_connection(format_args!("WARN connection error from {peer}: {error}"));
            }
        });

        // Reap finished connection tasks as we go so the set doesn't
        // grow with connection *history*.
        while connections.try_join_next().is_some() {}
    }

    // Issue #124: connection readers observe the same drain flag and
    // stop taking requests; their writers deliver everything already in
    // flight. Give them the drain window, then cut whatever remains —
    // the orchestrator's SIGKILL would arrive anyway.
    drop(listener);
    let deadline = tokio::time::Instant::now() + drain_timeout;
    while !connections.is_empty() {
        if tokio::time::timeout_at(deadline, connections.join_next())
            .await
            .is_err()
        {
            eprintln!(
                "WARN drain window elapsed with {} connection(s) still open; closing them",
                connections.len()
            );
            connections.abort_all();
            break;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanocached::infra::is_fd_exhaustion;
    use rustls::pki_types::{PrivateKeyDer, ServerName};
    use rustls::{ClientConfig, RootCertStore, ServerConfig};
    use std::collections::HashMap as StdHashMap;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    /// A roster address with an IPv6 host is dialed whether discovery wrote
    /// it in brackets (`[::1]:p`) or bare, as an older discovery did
    /// (`::1:p`), so the proxy keeps reaching its nodes while the discovery
    /// servers are upgraded. Skipped without an IPv6 loopback.
    #[tokio::test]
    async fn connect_upstream_dials_a_bracketed_or_a_bare_ipv6_address() {
        let Ok(listener) = TcpListener::bind("[::1]:0").await else {
            eprintln!("skipped: no IPv6 loopback");
            return;
        };
        let port = listener.local_addr().unwrap().port();
        let accepter = tokio::spawn(async move {
            loop {
                let _ = listener.accept().await;
            }
        });
        for address in [format!("[::1]:{port}"), format!("::1:{port}")] {
            let dialed = timeout(Duration::from_secs(5), connect_upstream(&address, &None))
                .await
                .expect("dial timed out");
            assert!(dialed.is_ok(), "{address}: {:?}", dialed.err());
        }
        accepter.abort();
    }

    // A node's M reply may carry more than the 1 MiB request bound (a few
    // large hits in one batch). It used to be rejected as a protocol
    // error, which poisoned the shared backend connection for every client.
    #[tokio::test]
    async fn read_reply_accepts_an_m_reply_larger_than_the_request_bound() {
        let value_len = 600 * 1024;
        let mut wire = format!("M 3 {value_len} {value_len} {value_len} 7\n").into_bytes();
        wire.extend(std::iter::repeat_n(b'v', value_len * 3));
        let mut stream = std::io::Cursor::new(wire);
        let mut buf = BytesMut::new();

        let reply = read_reply(&mut stream, &mut buf, 7, Expect::Multi)
            .await
            .expect("an M reply under the multi-reply limit is valid");

        let NodeReply::Multi(entries) = reply else {
            panic!("expected a Multi reply");
        };
        assert_eq!(entries.len(), 3);
        assert!(
            entries
                .iter()
                .all(|e| matches!(e, ProxyMultiEntry::Value(v) if v.len() == value_len))
        );
    }

    #[tokio::test]
    async fn read_reply_rejects_an_m_reply_over_the_multi_reply_limit() {
        let value_len = MAX_MULTI_REPLY_VALUE_BYTES + 1;
        let wire = format!("M 1 {value_len} 7\n").into_bytes();
        let mut stream = std::io::Cursor::new(wire);
        let mut buf = BytesMut::new();

        let error = read_reply(&mut stream, &mut buf, 7, Expect::Multi)
            .await
            .expect_err("values past the limit are refused before being read");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    /// A roster of `keys` hits in the shape a 1 MiB `m` of one-byte keys is
    /// answered with: mostly 10 B values (three header bytes a key) and some
    /// 100 B ones (four).
    fn wide_multi_reply(keys: usize, tag: u32) -> (Vec<u8>, usize) {
        let long = 30_000;
        let mut header = format!("M {keys}");
        let mut body = 0;
        for key in 0..keys {
            let length = if key < long { 100 } else { 10 };
            header.push_str(&format!(" {length}"));
            body += length;
        }
        header.push_str(&format!(" {tag}\n"));
        let mut wire = header.into_bytes();
        wire.extend(std::iter::repeat_n(b'v', body));
        (wire, body)
    }

    // A node answers a 1 MiB `m` of 349,000 short keys with a header of
    // about 1.08 MB: one length token per key. It used to be refused as
    // "line exceeded its size cap", which poisoned the backend connection
    // and failed the whole batch.
    #[tokio::test]
    async fn read_reply_accepts_an_m_reply_header_larger_than_the_request_bound() {
        let (wire, body) = wide_multi_reply(349_000, 7);
        let header_bytes = wire.len() - body;
        assert!(header_bytes > MAX_REQUEST_SIZE, "{header_bytes}");
        let mut stream = std::io::Cursor::new(wire);
        let mut buf = BytesMut::new();

        let reply = read_reply(&mut stream, &mut buf, 7, Expect::Multi)
            .await
            .expect("a roster past 1 MiB is a legitimate reply");

        let NodeReply::Multi(entries) = reply else {
            panic!("expected a Multi reply");
        };
        assert_eq!(entries.len(), 349_000);
        assert!(
            matches!(&entries[0], ProxyMultiEntry::Value(v) if v.len() == 100),
            "{:?}",
            entries[0]
        );
        assert!(matches!(&entries[348_999], ProxyMultiEntry::Value(v) if v.len() == 10));
    }

    #[tokio::test]
    async fn read_reply_still_bounds_a_header_line() {
        // A roster past the batch bound is refused...
        let mut wire = b"M 1".to_vec();
        wire.extend(std::iter::repeat_n(b'1', MAX_MULTI_REPLY_HEADER_BYTES));
        wire.extend_from_slice(b" 7\n");
        let error = read_reply(
            &mut std::io::Cursor::new(wire),
            &mut BytesMut::new(),
            7,
            Expect::Multi,
        )
        .await
        .expect_err("a header line past the batch bound is refused");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        // ...and a reply to anything but a batch keeps the request bound.
        let mut wire = b"V ".to_vec();
        wire.extend(std::iter::repeat_n(b'1', MAX_REQUEST_SIZE));
        wire.extend_from_slice(b" 7\n");
        let error = read_reply(
            &mut std::io::Cursor::new(wire),
            &mut BytesMut::new(),
            7,
            Expect::Value,
        )
        .await
        .expect_err("a single-key reply header stays within the request bound");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn client_facing_multi_reply_is_held_to_the_value_budget() {
        let chunk = Bytes::from(vec![b'x'; 1024 * 1024]);
        let fits = MAX_MULTI_REPLY_VALUE_BYTES / chunk.len();
        let mut entries: Vec<ProxyMultiEntry> = (0..fits + 3)
            .map(|_| ProxyMultiEntry::Value(chunk.clone()))
            .collect();
        entries.insert(1, ProxyMultiEntry::WrongNode);

        cap_multi_reply_values(&mut entries);

        let hits = entries
            .iter()
            .filter(|e| matches!(e, ProxyMultiEntry::Value(_)))
            .count();
        assert_eq!(hits, fits);
        assert_eq!(entries[1], ProxyMultiEntry::WrongNode);
        assert_eq!(entries.last(), Some(&ProxyMultiEntry::Miss));
    }

    #[cfg(unix)]
    #[test]
    fn fd_exhaustion_is_detected_for_emfile_and_enfile() {
        // Issue #184: the metrics accept loop used to `continue` on any
        // accept() error with no backoff, busy-looping under EMFILE/
        // ENFILE — matches `infra::is_fd_exhaustion`, shared with the
        // node's and discovery's own accept loops.
        assert!(is_fd_exhaustion(&io::Error::from_raw_os_error(24))); // EMFILE
        assert!(is_fd_exhaustion(&io::Error::from_raw_os_error(23))); // ENFILE
    }

    #[test]
    fn fd_exhaustion_is_not_reported_for_other_accept_errors() {
        // ECONNABORTED is a recoverable per-connection failure, not one
        // that means the process is out of descriptors — it shouldn't
        // trigger the backoff.
        assert!(!is_fd_exhaustion(&io::Error::from(
            io::ErrorKind::ConnectionAborted
        )));
    }

    #[test]
    fn auth_secret_comes_from_nanocached_auth_secret() {
        // Issue #165: the proxy used to read NANOCACHED_SECRET while node
        // and discovery read NANOCACHED_AUTH_SECRET.
        let env = |name: &str| match name {
            "NANOCACHED_AUTH_SECRET" => Some("shared".to_string()),
            _ => None,
        };
        assert_eq!(
            read_auth_secret_from(env),
            Ok(Some(Bytes::from_static(b"shared")))
        );
    }

    #[test]
    fn the_legacy_name_alone_refuses_to_start() {
        let env = |name: &str| match name {
            "NANOCACHED_SECRET" => Some("legacy".to_string()),
            _ => None,
        };
        let error = read_auth_secret_from(env).unwrap_err();
        assert!(
            error.contains("NANOCACHED_SECRET is no longer read"),
            "{error}"
        );
        assert!(error.contains("NANOCACHED_AUTH_SECRET"), "{error}");
        // An empty AUTH value does not count as set, so it does not
        // rescue the legacy one.
        let empty_new = |name: &str| match name {
            "NANOCACHED_AUTH_SECRET" => Some(String::new()),
            "NANOCACHED_SECRET" => Some("legacy".to_string()),
            _ => None,
        };
        assert!(read_auth_secret_from(empty_new).is_err());
    }

    #[test]
    fn the_new_name_wins_and_empty_values_are_unset() {
        let both = |name: &str| match name {
            "NANOCACHED_AUTH_SECRET" => Some("new".to_string()),
            "NANOCACHED_SECRET" => Some("legacy".to_string()),
            _ => None,
        };
        assert_eq!(
            read_auth_secret_from(both),
            Ok(Some(Bytes::from_static(b"new")))
        );
        assert_eq!(read_auth_secret_from(|_| Some(String::new())), Ok(None));
        assert_eq!(read_auth_secret_from(|_| None), Ok(None));
    }

    // ── request framing ──────────────────────────────────────────────

    #[test]
    fn substitute_tag_replaces_the_placeholder_and_leaves_the_body_untouched() {
        let frame: Bytes = Bytes::from_static(b"G 4 {tag}\nname");
        let (header, body) = substitute_tag(frame, 7);
        assert_eq!(&header[..], b"G 4 7\n");
        assert_eq!(&body[..], b"name");
    }

    #[test]
    fn substitute_tag_returns_the_body_as_a_zero_copy_slice_of_the_frame() {
        // Issue #335: `substitute_tag` used to `extend_from_slice` the
        // body into a freshly allocated buffer alongside the rebuilt
        // header — a full recopy of up to `MAX_VALUE_SIZE` on every
        // request, on top of the copy that already assembled the frame.
        // Proves the fix: the returned body is a `Bytes::slice` over the
        // very same backing allocation as the input frame, not a copy —
        // same underlying pointer, not merely equal bytes.
        let frame: Bytes = Bytes::from(b"S 3 5 {tag}\nkeyvalue".to_vec());
        let body_offset = frame.iter().position(|byte| *byte == b'\n').unwrap() + 1;
        let original_body_ptr = frame[body_offset..].as_ptr();

        let (_, body) = substitute_tag(frame, 3);

        assert_eq!(
            body.as_ptr(),
            original_body_ptr,
            "the body must be sliced from the original frame, not recopied"
        );
        assert_eq!(&body[..], b"keyvalue");
    }

    #[test]
    fn parse_request_trickled_multi_field_header_matches_one_shot_parse() {
        // A multi-field header (key-len, value-len, ttl, tag) trickled in
        // one byte at a time, then a body trickled the same way —
        // regression coverage for caching the header's `\n` scan
        // (`RequestScanState`): before that, every call re-scanned the
        // whole buffered prefix for `\n`.
        let frame = b"S 4 5 10 9\nnameAlice";
        let mut expected_input = BytesMut::from(&frame[..]);
        let expected =
            parse_request(&mut expected_input, true, &mut RequestScanState::default()).unwrap();

        let mut input = BytesMut::new();
        let mut scan = RequestScanState::default();
        let mut parsed = None;

        for (index, byte) in frame.iter().enumerate() {
            input.extend_from_slice(&[*byte]);
            match parse_request(&mut input, true, &mut scan) {
                Ok(ParseOutcome::Incomplete) => {}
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

    // An `m`/`o` header is O(keys) tokens; once it is validated and the
    // frame length known, a body trickling in must not walk it again.
    // White-box: with the frame end cached, a buffer still short of it
    // answers `Incomplete` even when an already-validated header field is
    // made unparseable, which only holds if the header isn't re-read.
    #[test]
    fn parse_request_does_not_reparse_a_multi_header_while_the_body_is_short() {
        for header in ["m 2 3 1 1 1\n", "o 2 2 1 2 1 3\n"] {
            let mut input = BytesMut::from(header);
            input.extend_from_slice(b"ns");
            let mut scan = RequestScanState::default();
            assert!(matches!(
                parse_request(&mut input, false, &mut scan),
                Ok(ParseOutcome::Incomplete)
            ));
            assert!(scan.frame_end.is_some_and(|end| end > input.len()));

            // The namespace-length field: `x` is not a length.
            input[2] = b'x';
            assert!(matches!(
                parse_request(&mut input, false, &mut scan),
                Ok(ParseOutcome::Incomplete)
            ));
        }
    }

    #[test]
    fn a_multi_key_frame_exactly_at_the_namespace_bound_is_parsed() {
        // 524,288 x 128 is `MAX_MULTI_NAMESPACE_KEY_BYTES` exactly: within
        // the bound, as on the node; one namespace byte more is over it.
        let keys = 128;
        let namespace_len = MAX_MULTI_NAMESPACE_KEY_BYTES / keys;
        for touch in [false, true] {
            let frame = |namespace_len| {
                if touch {
                    big_namespace_multi_touch(namespace_len, keys, 30)
                } else {
                    big_namespace_multi_set(namespace_len, keys)
                }
            };
            let mut input = BytesMut::from(&frame(namespace_len)[..]);
            match parse_request(&mut input, false, &mut RequestScanState::default()) {
                Ok(ParseOutcome::Ready(
                    Request::MultiSet { keys: parsed, .. }
                    | Request::MultiTouch { keys: parsed, .. },
                    None,
                )) => assert_eq!(parsed.len(), keys, "touch: {touch}"),
                Ok(_) => panic!("touch: {touch}: not the multi-key request"),
                Err(error) => panic!("touch: {touch}: refused at the bound: {error}"),
            }

            let mut input = BytesMut::from(&frame(namespace_len + 1)[..]);
            let error = match parse_request(&mut input, false, &mut RequestScanState::default()) {
                Ok(_) => panic!("touch: {touch}: accepted over the bound"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains("exceed the limit"),
                "touch: {touch}: {error}"
            );
        }
    }

    #[test]
    fn parse_request_trickled_multi_frames_match_one_shot_parse() {
        for frame in [
            &b"m 2 3 1 1 1\nnsabc"[..],
            &b"o 2 2 1 2 1 3 60\nnsaXvvbYvvv"[..],
        ] {
            let mut expected_input = BytesMut::from(frame);
            let expected =
                parse_request(&mut expected_input, false, &mut RequestScanState::default())
                    .unwrap();

            let mut input = BytesMut::new();
            let mut scan = RequestScanState::default();
            let mut parsed = None;
            for byte in frame {
                input.extend_from_slice(&[*byte]);
                match parse_request(&mut input, false, &mut scan) {
                    Ok(ParseOutcome::Incomplete) => {}
                    Ok(result) => {
                        parsed = Some(result);
                        break;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }

            assert_eq!(parsed, Some(expected));
            assert!(input.is_empty());
            assert_eq!(scan.frame_end, None);
        }
    }

    #[test]
    fn parse_request_header_scan_never_rescans_already_buffered_bytes() {
        // Same trickle as above, but asserting the *cost* rather than
        // just the outcome: the header `\n` scan's total bytes-examined
        // count (a `#[cfg(test)]`-only instrument, since wall-clock
        // timing assertions are flaky under CI load) must grow by
        // exactly one per newly buffered header byte and then stop
        // growing once the header is found — never by the whole buffered
        // prefix on every call, which is what made this quadratic in the
        // header length.
        reset_lf_scan_counter();

        let frame = b"S 4 5 10 9\nnameAlice";
        let header_len = 11; // `"S 4 5 10 9\n"`, `\n` included

        let mut input = BytesMut::new();
        let mut scan = RequestScanState::default();
        let mut parsed = None;

        for (index, byte) in frame.iter().enumerate() {
            input.extend_from_slice(&[*byte]);
            match parse_request(&mut input, true, &mut scan) {
                Ok(ParseOutcome::Incomplete) => {
                    assert_eq!(
                        lf_scan_bytes(),
                        (index + 1).min(header_len),
                        "at byte {index}: the header scan should examine only \
                         newly buffered bytes, and none at all once the \
                         header's `\\n` is already cached"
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
            "the body's bytes should never reach the header scan"
        );
    }

    // ── arg parsing ──────────────────────────────────────────────────

    fn args(list: &[&str]) -> Result<Args, ArgsError> {
        parse_args_from(list.iter().map(|s| s.to_string()))
    }

    #[test]
    fn a_discovery_address_without_a_port_is_refused_at_startup() {
        let Err(ArgsError::Invalid(message)) = args(&["--discovery", "10.0.0.1:8357,10.0.0.2"])
        else {
            panic!("an address without a port must be rejected");
        };
        assert_eq!(
            message,
            "invalid --discovery address \"10.0.0.2\" is not a host:port address: no port"
        );
        // A link-local host with its scope id connects, so it is accepted.
        assert!(args(&["--discovery", "[::1]:8357,[fe80::1%2]:8357"]).is_ok());
    }

    #[test]
    fn parses_the_full_flag_set() {
        let parsed = args(&[
            "--host",
            "0.0.0.0",
            "--port",
            "9999",
            "--discovery",
            "10.0.0.1:8357, 10.0.0.2:8357",
            "--max-connections",
            "9",
        ])
        .ok()
        .unwrap();
        assert_eq!(parsed.host, "0.0.0.0");
        assert_eq!(parsed.port, 9999);
        assert_eq!(
            parsed.discovery,
            vec!["10.0.0.1:8357".to_string(), "10.0.0.2:8357".to_string()]
        );
        assert_eq!(parsed.max_connections, 9);
    }

    #[test]
    fn plaintext_hint_names_the_flag_only_for_an_eof_on_a_plaintext_dial() {
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed mid-frame");
        let refused = io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
        assert!(plaintext_hint(&None, &eof).contains("--tls-ca"));
        assert_eq!(plaintext_hint(&None, &refused), "");
        let (_acceptor, connector) = self_signed_tls();
        assert_eq!(plaintext_hint(&Some(connector), &eof), "");
    }

    #[test]
    fn a_failed_roster_refresh_logs_the_error_and_the_plaintext_hint() {
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed mid-frame");
        let line = roster_refresh_warning(&None, &eof);
        assert!(
            line.starts_with("WARN roster refresh failed: connection closed mid-frame"),
            "{line}"
        );
        assert!(line.ends_with("is --tls-ca missing?)"), "{line}");
        let refused = io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
        assert_eq!(
            roster_refresh_warning(&None, &refused),
            "WARN roster refresh failed: refused"
        );
    }

    #[test]
    fn a_half_configured_tls_setup_warns_at_start_up_and_a_consistent_one_does_not() {
        let client_only = half_tls_warning(true, false).expect("client-only TLS warns");
        assert!(
            client_only.contains("client connections only (no --tls-ca)"),
            "{client_only}"
        );
        assert!(client_only.contains("plaintext"), "{client_only}");
        let backend_only = half_tls_warning(false, true).expect("backend-only TLS warns");
        assert!(
            backend_only.contains("backend connections only"),
            "{backend_only}"
        );
        assert!(
            backend_only.contains("--tls-cert/--tls-key"),
            "{backend_only}"
        );
        assert_eq!(half_tls_warning(true, true), None);
        assert_eq!(half_tls_warning(false, false), None);
    }

    #[test]
    fn a_frame_of_many_keys_under_a_large_namespace_is_routed_in_milliseconds() {
        // A 512 KiB namespace and 170,000 one-byte keys — one 1 MiB `m`
        // frame — used to hash the namespace again for every key:
        // about 10^11 byte-steps, 230 CPU-seconds on the connection's
        // task. The namespace is hashed once per frame now, so the
        // routing is bounded by the keys' own bytes and the ring size.
        let ring = RingView::new(
            (0..3)
                .map(|i| (format!("node-{i}"), format!("10.0.0.{i}:8356")))
                .collect(),
            2,
        );
        let namespace = vec![b'n'; 512 * 1024];
        let namespace_hash = NamespaceHash::of(&namespace);
        let keys: Vec<Vec<u8>> = (0..170_000u32).map(|i| i.to_le_bytes().to_vec()).collect();
        let started = std::time::Instant::now();
        let mut top = Vec::new();
        let mut routed = 0usize;
        for key in &keys {
            ring.rank_owners(namespace_hash, key, ring.replication, &mut top);
            routed += top.len();
        }
        assert_eq!(routed, keys.len() * 2);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "routing 170,000 keys under a 512 KiB namespace took {:?}",
            started.elapsed()
        );
        // The per-frame state is the one-shot hash.
        assert_eq!(namespace_hash.key(b"k"), key_hash(&namespace, b"k"));
    }

    #[test]
    fn requires_discovery_and_paired_tls_flags() {
        assert!(matches!(args(&[]), Err(ArgsError::Invalid(_))));
        assert!(matches!(
            args(&["--discovery", "d:1", "--tls-cert", "x.pem"]),
            Err(ArgsError::Invalid(_))
        ));
        assert!(matches!(
            args(&["--discovery", "d:1", "--max-connections", "0"]),
            Err(ArgsError::Invalid(_))
        ));
    }

    #[test]
    fn connection_limit_flags_parse_and_default_correctly() {
        // Issue #520: defaults match the node's when the flags are
        // omitted...
        let limits = connection_limits(&args(&["--discovery", "d:1"]).ok().unwrap());
        assert_eq!(limits.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(
            limits.max_connections_per_ip,
            DEFAULT_MAX_CONNECTIONS_PER_IP
        );

        // ...and both configurable when given.
        let limits = connection_limits(
            &args(&[
                "--discovery",
                "d:1",
                "--max-connections",
                "4096",
                "--max-connections-per-ip",
                "1000",
            ])
            .ok()
            .unwrap(),
        );
        assert_eq!(limits.max_connections, 4096);
        assert_eq!(limits.max_connections_per_ip, 1000);

        assert!(matches!(
            args(&["--discovery", "d:1", "--max-connections-per-ip", "0"]),
            Err(ArgsError::Invalid(_))
        ));
        assert!(matches!(
            args(&["--discovery", "d:1", "--max-connections-per-ip", "many"]),
            Err(ArgsError::Invalid(_))
        ));
    }

    #[test]
    fn an_unset_per_ip_cap_follows_a_lowered_total_down() {
        // Issue #520 (the node's #126 rule): --max-connections 100 alone
        // must not keep the 256 per-IP default — a per-IP cap above the
        // total could never bind.
        let limits = connection_limits(
            &args(&["--discovery", "d:1", "--max-connections", "100"])
                .ok()
                .unwrap(),
        );
        assert_eq!(limits.max_connections, 100);
        assert_eq!(limits.max_connections_per_ip, 100);
    }

    #[test]
    fn max_in_flight_bytes_flag_is_parsed_and_floored() {
        let parsed = args(&[
            "--discovery",
            "d:1",
            "--max-in-flight-bytes",
            &(64 * 1024 * 1024).to_string(),
        ])
        .ok()
        .unwrap();
        assert_eq!(parsed.max_in_flight_bytes, 64 * 1024 * 1024);
        assert_eq!(
            connection_limits(&parsed).max_in_flight_bytes,
            64 * 1024 * 1024
        );
        assert_eq!(
            connection_limits(&args(&["--discovery", "d:1"]).ok().unwrap()).max_in_flight_bytes,
            DEFAULT_MAX_IN_FLIGHT_BYTES
        );

        for bad in [
            (MIN_MAX_IN_FLIGHT_BYTES - 1).to_string(),
            "0".to_string(),
            "lots".to_string(),
        ] {
            assert!(
                matches!(
                    args(&["--discovery", "d:1", "--max-in-flight-bytes", &bad]),
                    Err(ArgsError::Invalid(_))
                ),
                "{bad} must be rejected"
            );
        }
    }

    #[test]
    fn request_cost_charges_the_worst_case_of_request_and_reply() {
        let key = Bytes::from_static(b"k");
        let get = Request::Get {
            namespace: Bytes::new(),
            key: key.clone(),
        };
        // A read is its frame plus one full value.
        assert_eq!(request_cost(&get, 7, 2, 3), 7 + MAX_REQUEST_SIZE);

        let set = Request::Set {
            namespace: Bytes::new(),
            key: key.clone(),
            value: Bytes::from_static(b"v"),
            ttl: None,
        };
        // A write is pinned once and re-framed once per owner.
        assert_eq!(request_cost(&set, 1000, 2, 3), 3000);
        assert_eq!(request_cost(&set, 1000, 0, 3), 2000);

        let keys = |n: usize| vec![key.clone(); n];
        let small = Request::MultiGet {
            namespace: Bytes::new(),
            keys: keys(3),
        };
        // A small batch can be answered with one value per key...
        assert_eq!(
            request_cost(&small, 20, 1, 1),
            20 + 3 * MULTI_KEY_OVERHEAD_BYTES
                + 3 * MAX_REQUEST_SIZE
                + 3 * MULTI_REPLY_HEADER_BYTES_PER_KEY
        );
        let large = Request::MultiGet {
            namespace: Bytes::new(),
            keys: keys(100_000),
        };
        // ...a large one with at most the reply cap, plus per-key
        // bookkeeping that dwarfs its wire size.
        assert_eq!(
            request_cost(&large, 200_000, 1, 1),
            200_000
                + 100_000 * MULTI_KEY_OVERHEAD_BYTES
                + MAX_MULTI_REPLY_VALUE_BYTES
                + 100_000 * MULTI_REPLY_HEADER_BYTES_PER_KEY
        );

        let multi_set = Request::MultiSet {
            namespace: Bytes::new(),
            keys: keys(4),
            values: vec![Bytes::from_static(b"v"); 4],
            ttl: None,
        };
        assert_eq!(
            request_cost(&multi_set, 100, 2, 3),
            300 + 4 * MULTI_KEY_OVERHEAD_BYTES
        );
    }

    fn ring_of(nodes: usize) -> RingView {
        RingView::new(
            (0..nodes)
                .map(|i| (format!("node-{i}"), format!("10.0.0.{i}:8356")))
                .collect(),
            2,
        )
    }

    #[test]
    fn a_batched_read_is_charged_a_reply_per_primary_it_can_reach() {
        let key = Bytes::from_static(b"k");
        let keys = |n: usize| vec![key.clone(); n];
        let batch = |n: usize| Request::MultiGet {
            namespace: Bytes::new(),
            keys: keys(n),
        };
        let touch = |n: usize| Request::MultiTouch {
            namespace: Bytes::new(),
            keys: keys(n),
            ttl: Some(1),
            get: true,
        };
        let primaries = ring_of(4).distinct_addresses();
        assert_eq!(primaries, 4);

        // Fewer keys than a reply per primary: one value (1 MiB) per key.
        let few = 20;
        assert!(few * MAX_REQUEST_SIZE < primaries * MAX_MULTI_REPLY_VALUE_BYTES);
        assert_eq!(
            request_cost(&batch(few), 100, 2, primaries),
            100 + few * MULTI_KEY_OVERHEAD_BYTES
                + few * MAX_REQUEST_SIZE
                + few * MULTI_REPLY_HEADER_BYTES_PER_KEY
        );

        // More: a full reply from every primary, however many keys.
        for many in [100, 100_000] {
            assert!(many * MAX_REQUEST_SIZE > primaries * MAX_MULTI_REPLY_VALUE_BYTES);
            assert_eq!(
                request_cost(&batch(many), 100, 2, primaries),
                100 + many * MULTI_KEY_OVERHEAD_BYTES
                    + primaries * MAX_MULTI_REPLY_VALUE_BYTES
                    + many * MULTI_REPLY_HEADER_BYTES_PER_KEY
            );
        }

        // A single primary keeps the one-reply bound.
        assert_eq!(
            request_cost(&batch(100), 100, 2, 1),
            100 + 100 * MULTI_KEY_OVERHEAD_BYTES
                + MAX_MULTI_REPLY_VALUE_BYTES
                + 100 * MULTI_REPLY_HEADER_BYTES_PER_KEY
        );

        // A get-and-touch batch is charged the same reply on top of its
        // re-framed copies.
        assert_eq!(
            request_cost(&touch(100), 100, 2, primaries),
            100 * 3
                + 100 * MULTI_KEY_OVERHEAD_BYTES
                + primaries * MAX_MULTI_REPLY_VALUE_BYTES
                + 100 * MULTI_REPLY_HEADER_BYTES_PER_KEY
        );
    }

    #[test]
    fn a_ring_that_leaves_room_for_one_batched_read_per_ip_is_warned_about() {
        let share = ip_in_flight_share(DEFAULT_MAX_IN_FLIGHT_BYTES);
        // Two nodes: two 32 MiB reads fit in the 64 MiB share.
        assert_eq!(batch_read_share_warning(2, share), None);
        assert_eq!(batch_read_share_warning(0, share), None);
        // Four nodes: one read takes the whole share.
        let warning = batch_read_share_warning(4, share).expect("4 nodes");
        assert!(warning.starts_with("WARN a batched read of 64 or more keys on 4 nodes"));
        assert!(warning.contains("64 MiB of in-flight bytes"), "{warning}");
        assert!(
            warning.contains("--max-in-flight-bytes 536870912"),
            "{warning}"
        );
        assert!(batch_read_share_warning(3, share).is_some());
        // Raising the total until two fit silences it.
        assert_eq!(
            batch_read_share_warning(4, ip_in_flight_share(512 << 20)),
            None
        );
        assert!(batch_read_share_warning(usize::MAX, share).is_none());
    }

    #[test]
    fn the_ring_counts_a_shared_address_once() {
        assert_eq!(ring_of(0).distinct_addresses(), 0);
        assert_eq!(ring_of(3).distinct_addresses(), 3);
        let shared = RingView::new(
            vec![
                ("a".to_string(), "10.0.0.1:8356".to_string()),
                ("b".to_string(), "10.0.0.1:8356".to_string()),
                ("c".to_string(), "10.0.0.2:8356".to_string()),
            ],
            2,
        );
        assert_eq!(shared.distinct_addresses(), 2);
    }

    #[test]
    fn groups_merged_one_at_a_time_never_hold_more_than_the_value_budget() {
        // Three groups of ten 1 MiB hits each, merged into the batch's
        // entries as `finish_multi_get` does: the values held never pass the
        // cap after any group, where merging all three first would hold 30.
        let chunk = Bytes::from(vec![b'x'; MAX_REQUEST_SIZE]);
        let mut entries: Vec<Option<ProxyMultiEntry>> = vec![None; 30];
        let held = |entries: &[Option<ProxyMultiEntry>]| -> usize {
            entries
                .iter()
                .flatten()
                .map(|entry| match entry {
                    ProxyMultiEntry::Value(value) => value.len(),
                    _ => 0,
                })
                .sum()
        };
        for group in 0..3 {
            for entry in &mut entries[group * 10..(group + 1) * 10] {
                *entry = Some(ProxyMultiEntry::Value(chunk.clone()));
            }
            cap_multi_reply_values(entries.iter_mut().flatten());
            assert!(held(&entries) <= MAX_MULTI_REPLY_VALUE_BYTES);
        }
        assert_eq!(held(&entries), MAX_MULTI_REPLY_VALUE_BYTES);
    }

    #[tokio::test]
    async fn a_multi_get_over_several_primaries_is_answered_within_the_value_budget() {
        let chunk = Bytes::from(vec![b'x'; MAX_REQUEST_SIZE]);
        let context = bare_context();
        let keys = vec![Bytes::from_static(b"k"); 30];
        let positions: Vec<(String, Vec<usize>)> = (0..3)
            .map(|g| (format!("node-{g}"), (g * 10..(g + 1) * 10).collect()))
            .collect();
        let pending: Vec<PendingReply> = (0..3)
            .map(|_| {
                let group = vec![ProxyMultiEntry::Value(chunk.clone()); 10];
                Box::pin(async move { Ok(NodeReply::Multi(group)) }) as PendingReply
            })
            .collect();

        let reply = finish_multi_get(&context, b"", &keys, Vec::new(), positions, pending, None)
            .await
            .unwrap_or_else(|_| panic!("the groups answered"));

        let newline = reply.iter().position(|byte| *byte == b'\n').unwrap();
        let header = std::str::from_utf8(&reply[..newline]).unwrap();
        let hits = header
            .split(' ')
            .skip(2)
            .filter(|token| token.parse::<usize>().is_ok())
            .count();
        let misses = header.split(' ').filter(|token| *token == "-").count();
        assert_eq!(hits, MAX_MULTI_REPLY_VALUE_BYTES / MAX_REQUEST_SIZE);
        assert_eq!(hits + misses, 30);
        assert_eq!(
            reply.len() - newline - 1,
            MAX_MULTI_REPLY_VALUE_BYTES,
            "the client reply carries exactly the budget"
        );
    }

    #[tokio::test]
    async fn a_backend_buffer_is_released_after_a_large_reply() {
        let value_len = MAX_REQUEST_SIZE;
        let values = MAX_MULTI_REPLY_VALUE_BYTES / value_len;
        let mut wire =
            format!("M {values}{} 7\n", format!(" {value_len}").repeat(values)).into_bytes();
        wire.extend(std::iter::repeat_n(b'v', values * value_len));

        // The plain read leaves the buffer sized for the whole reply...
        let mut buf = BytesMut::new();
        read_reply(
            &mut std::io::Cursor::new(wire.clone()),
            &mut buf,
            7,
            Expect::Multi,
        )
        .await
        .expect("a full-size M reply is valid");
        assert!(buf.capacity() > REQUEST_BUFFER_SHRINK_THRESHOLD);

        // ...the backend reader's read hands it back.
        let mut buf = BytesMut::new();
        let reply =
            read_reply_and_shrink(&mut std::io::Cursor::new(wire), &mut buf, 7, Expect::Multi)
                .await
                .expect("a full-size M reply is valid");
        assert!(buf.capacity() <= REQUEST_BUFFER_SHRINK_THRESHOLD);
        let NodeReply::Multi(entries) = reply else {
            panic!("expected a Multi reply");
        };
        assert_eq!(entries.len(), values);
        assert!(entries.iter().all(
            |e| matches!(e, ProxyMultiEntry::Value(v) if v.len() == value_len && v[0] == b'v')
        ));
    }

    #[test]
    fn a_drained_oversized_read_buffer_is_released() {
        let mut buf = BytesMut::with_capacity(MAX_REQUEST_SIZE);
        buf.extend_from_slice(&[b'x'; 10]);
        shrink_drained_buffer(&mut buf);
        assert!(buf.capacity() <= REQUEST_BUFFER_SHRINK_THRESHOLD);
        assert_eq!(&buf[..], &[b'x'; 10]);

        // A buffer still holding most of a large frame keeps its room.
        let mut mid_frame = BytesMut::with_capacity(MAX_REQUEST_SIZE);
        mid_frame.extend_from_slice(&vec![b'x'; REQUEST_BUFFER_SHRINK_THRESHOLD + 1]);
        shrink_drained_buffer(&mut mid_frame);
        assert!(mid_frame.capacity() >= MAX_REQUEST_SIZE);

        // An ordinary small buffer is left alone (no churn).
        let mut small = BytesMut::with_capacity(4096);
        shrink_drained_buffer(&mut small);
        assert_eq!(small.capacity(), 4096);
    }

    /// Issue #1034: a frame that is still arriving is charged to the
    /// in-flight budgets as its buffer grows past the shrink threshold,
    /// and the charge goes with the connection.
    #[tokio::test(flavor = "current_thread")]
    async fn a_partial_frame_is_charged_to_the_in_flight_budgets_while_it_is_buffered() {
        let (mut client, server) = tcp_pair().await;
        let context = Arc::new(bare_context());
        let budgets = standalone_budgets();
        let proxy_budget = budgets.proxy.clone();
        let connection = tokio::spawn(handle_client(ServerStream::Plain(server), context, budgets));

        let mut buf = BytesMut::new();
        client.write_all(b"A 1\nx").await.unwrap();
        assert_eq!(read_line(&mut client, &mut buf).await.unwrap(), "On");
        assert_eq!(
            proxy_budget.permits.available_permits(),
            proxy_budget.bytes,
            "nothing is charged for an idle connection"
        );

        // A 300,000-byte value declared, 200,000 bytes of it sent.
        let declared = 300_000;
        let sent = 200_000;
        client
            .write_all(format!("S 3 {declared}\nkey").as_bytes())
            .await
            .unwrap();
        client.write_all(&vec![b'v'; sent]).await.unwrap();
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if proxy_budget.permits.available_permits() < proxy_budget.bytes {
                break;
            }
        }
        let held = proxy_budget.bytes - proxy_budget.permits.available_permits();
        assert!(
            held >= sent - REQUEST_BUFFER_SHRINK_THRESHOLD,
            "{held} bytes charged for a {sent}-byte partial frame"
        );
        assert!(
            held <= 2 * declared,
            "{held} bytes charged: more than a doubling"
        );

        // The client gives up: the connection ends and the charge with it.
        drop(client);
        connection.await.unwrap().unwrap();
        assert_eq!(
            proxy_budget.permits.available_permits(),
            proxy_budget.bytes,
            "the charge is released with the connection"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_trickles_a_frame_is_closed_at_the_deadline_of_its_last_complete_frame() {
        // Slowloris: the read deadline used to be re-anchored on every
        // read, so a client sending one byte of an unfinished frame
        // every few seconds held the connection, its permits and up to
        // a 1 MiB partial frame forever. The deadline is now anchored
        // to the last complete frame (here the handshake).
        let (mut client, server) = tcp_pair().await;
        let context = Arc::new(bare_context());
        let connection = tokio::spawn(handle_client(
            ServerStream::Plain(server),
            context,
            standalone_budgets(),
        ));

        // The handshake runs in real time: pausing the clock before an
        // await on the socket would let the runtime auto-advance to the
        // 60 s deadline while the reply is in flight. From here on only
        // writes (which complete at once on loopback) and virtual sleeps
        // await, so the deadline fires when the virtual clock says so.
        let mut buf = BytesMut::new();
        client.write_all(b"A 1\nx").await.unwrap();
        assert_eq!(read_line(&mut client, &mut buf).await.unwrap(), "On");
        tokio::time::pause();

        // One byte of a `G` every 10 s for two minutes: twelve reads,
        // each of which used to buy another full IDLE_TIMEOUT. Each
        // virtual sleep parks the runtime, which is when the proxy's
        // read of the previous byte is delivered and runs.
        let mut closed_at = None;
        for (step, byte) in b"G 11\nkey-trick".iter().enumerate() {
            tokio::time::advance(Duration::from_secs(10)).await;
            // A fired deadline wakes the connection task; let it (and
            // its writer, which it awaits) run before looking.
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            if connection.is_finished() {
                closed_at = Some((step + 1) * 10);
                break;
            }
            // A write after the proxy closed may still succeed (the
            // peer's RST has not arrived) or fail; neither matters.
            let _ = client.write_all(&[*byte]).await;
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        if closed_at.is_none() && connection.is_finished() {
            closed_at = Some(130);
        }

        // Closed at IDLE_TIMEOUT after the handshake (an expired timer
        // is processed at the next park, so up to two steps later), not
        // kept alive by the trickle: with the deadline re-anchored on
        // every read the task is still running after two minutes.
        assert!(
            matches!(closed_at, Some(60..=80)),
            "the trickling client must be closed at the handshake's deadline, not at {closed_at:?}"
        );
        assert!(read_line(&mut client, &mut buf).await.is_err());
    }

    /// Fills `node`'s store with `key` and returns a proxy in front of
    /// it whose node answers each read after `delay`.
    async fn slow_single_node(
        key: &[u8],
        delay: Duration,
        limits: Option<ConnectionLimits>,
    ) -> (MockNode, String, Arc<ProxyContext>) {
        let node = MockNode::start().await;
        node.store
            .lock()
            .unwrap()
            .insert((Vec::new(), key.to_vec()), b"v".to_vec());
        *node.get_delay.lock().unwrap() = delay;
        let roster = vec![("node".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let (proxy, _drain, context) = start_proxy_full(
            &discovery,
            None,
            limits.unwrap_or_else(|| test_limits(8)),
            None,
            Arc::new(SharedBackends::new()),
        )
        .await;
        (node, proxy, context)
    }

    // Issue #1488: a request's in-flight bytes are held by what is still
    // working on it, not only by the reply queued for its client. A write
    // error to a client that went away ends its writer and drops the queue
    // behind it; the requests already dispatched are still at the node, and
    // their keys and values still pinned, so their bytes stay charged until
    // the drivers finish.
    #[tokio::test(flavor = "current_thread")]
    async fn a_dispatched_requests_bytes_stay_charged_after_its_client_writer_ends() {
        let node = MockNode::start().await;
        node.store
            .lock()
            .unwrap()
            .insert((Vec::new(), b"k".to_vec()), b"v".to_vec());
        *node.get_delay.lock().unwrap() = Duration::from_millis(300);
        let roster = vec![("node".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let (proxy, _drain, _context, budget, _) = start_proxy_observed(
            &discovery,
            None,
            test_limits(8),
            None,
            Arc::new(SharedBackends::new()),
        )
        .await;
        let total = budget.bytes;
        assert_eq!(budget.permits.available_permits(), total);

        // Two pipelined reads on one connection. The node answers them in
        // order: the first after 300 ms, the second 1.5 s after that.
        let (mut client, _buf) = connect_and_auth(&proxy).await;
        client.write_all(b"G 1\nkG 1\nk").await.unwrap();
        sleep(Duration::from_millis(50)).await;
        *node.get_delay.lock().unwrap() = Duration::from_millis(1500);
        assert!(
            budget.permits.available_permits() <= total - 2 * MAX_REQUEST_SIZE,
            "both reads should be charged"
        );

        // The client resets the connection, so the writer's write of the
        // first reply fails and the writer ends with the second still at
        // the node.
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        sleep(Duration::from_millis(700)).await;
        let held = total - budget.permits.available_permits();
        assert!(
            held >= MAX_REQUEST_SIZE,
            "the read still at the node must stay charged, but only {held} bytes are held"
        );

        // Once the node has answered it, everything is free again.
        let freed = timeout(Duration::from_secs(5), async {
            while budget.permits.available_permits() != total {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(freed.is_ok(), "the charge was never released");
    }

    // A source IP's share outlives its last connection for as long as a
    // request that connection dispatched is still charged. Otherwise a
    // client that sends reads and resets repeatedly is handed a fresh full
    // share by each new connection while the earlier ones' requests are
    // still held by a slow node, and can hold more than one share.
    #[tokio::test(flavor = "current_thread")]
    async fn a_source_ips_share_stays_charged_for_requests_left_by_its_closed_connection() {
        let node = MockNode::start().await;
        node.store
            .lock()
            .unwrap()
            .insert((Vec::new(), b"k".to_vec()), b"v".to_vec());
        *node.get_delay.lock().unwrap() = Duration::from_millis(300);
        let roster = vec![("node".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let (proxy, _drain, _context, _budget, shares) = start_proxy_observed(
            &discovery,
            None,
            test_limits(8),
            None,
            Arc::new(SharedBackends::new()),
        )
        .await;
        let localhost: std::net::IpAddr = std::net::Ipv4Addr::LOCALHOST.into();
        let share = shares.share_bytes;

        // Two pipelined reads; the node answers the first after 300 ms and
        // the second 1.5 s after it was asked.
        let (mut client, _buf) = connect_and_auth(&proxy).await;
        client.write_all(b"G 1\nkG 1\nk").await.unwrap();
        sleep(Duration::from_millis(50)).await;
        *node.get_delay.lock().unwrap() = Duration::from_millis(1500);

        // The client resets, the writer fails on the first reply and the
        // connection ends with the second read still at the node.
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        sleep(Duration::from_millis(700)).await;

        // The next connection of that IP finds the read charged.
        let next = shares.acquire(localhost);
        let held = share - next.budgets.in_flight.permits.available_permits();
        assert!(
            held >= MAX_REQUEST_SIZE,
            "the read still at the node must stay charged to the IP, but only {held} bytes are"
        );
        drop(next);

        // Once the node has answered it, the share is whole again and the
        // IP is forgotten.
        let freed = timeout(Duration::from_secs(5), async {
            while !shares.budgets.lock().unwrap().is_empty() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(freed.is_ok(), "the IP's share was never forgotten");
        let fresh = shares.acquire(localhost);
        assert_eq!(fresh.budgets.in_flight.permits.available_permits(), share);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_connection_stops_being_read_once_its_in_flight_bytes_are_spent() {
        // Six pipelined `G`s against a node that answers each after
        // 300 ms. Each read is charged a full value, and the test-sized
        // per-connection budget holds three: the fourth is not even
        // dispatched until the first reply has been written to the
        // client. Count-based admission alone would dispatch all six.
        let (node, proxy, context) = slow_single_node(b"k", Duration::from_millis(300), None).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        for _ in 0..6 {
            stream.write_all(b"G 1\nk").await.unwrap();
        }
        sleep(Duration::from_millis(120)).await;
        assert_eq!(
            context.requests_total.load(Ordering::Relaxed),
            3,
            "only the budget's worth of reads may be dispatched while none is answered"
        );

        for _ in 0..6 {
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
            read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
            let _ = buf.split_to(1);
        }
        assert_eq!(context.requests_total.load(Ordering::Relaxed), 6);
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_over_the_budget_runs_alone() {
        // An `m` naming 20 keys is charged more than the test-sized
        // budget (it could be answered with 16 MiB), so it takes the
        // whole budget: the `G` pipelined behind it waits until the `M`
        // reply has been written, then is answered too. Nothing is
        // refused.
        let (node, proxy, context) = slow_single_node(b"k", Duration::from_millis(300), None).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut frame = b"m 0 20".to_vec();
        frame.extend(std::iter::repeat_n(b" 1", 20).flatten());
        frame.push(b'\n');
        frame.extend(std::iter::repeat_n(b'k', 20));
        stream.write_all(&frame).await.unwrap();
        stream.write_all(b"G 1\nk").await.unwrap();
        sleep(Duration::from_millis(120)).await;
        assert_eq!(
            context.requests_total.load(Ordering::Relaxed),
            1,
            "the oversized batch must hold the whole budget"
        );

        let header = read_line(&mut stream, &mut buf).await.unwrap();
        assert!(header.starts_with("M 20 "), "{header}");
        read_exact_into(&mut stream, &mut buf, 20).await.unwrap();
        let _ = buf.split_to(20);
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        let _ = buf.split_to(1);
        assert_eq!(context.requests_total.load(Ordering::Relaxed), 2);
        drop(node);
    }

    /// An `m` of 400 keys of 200 bytes: an 80 KiB frame, so receiving it
    /// charges the buffer's growth beyond the free 64 KiB, and a batch
    /// cost (one 16 MiB reply) above every test-sized budget.
    fn over_threshold_multi_get_frame() -> Vec<u8> {
        let mut frame = b"m 0 400".to_vec();
        frame.extend(std::iter::repeat_n(b" 200", 400).flatten());
        frame.push(b'\n');
        frame.extend(std::iter::repeat_n(b'k', 400 * 200));
        frame
    }

    fn short_admission_wait_limits() -> ConnectionLimits {
        ConnectionLimits {
            max_connections: 8,
            max_connections_per_ip: 8,
            max_in_flight_bytes: 8 * MAX_REQUEST_SIZE + 4096,
            max_in_flight_bytes_per_ip: 2 * MAX_REQUEST_SIZE + 4096,
            admission_wait: Duration::from_secs(2),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_costing_the_whole_budget_does_not_wait_on_its_own_receive_charge() {
        // The frame is over the free threshold, so while it is parsed the
        // connection holds part of every budget as its receive buffer's
        // charge. Its cost takes the whole budget: asked for in full, the
        // request would wait for the connection's own charge until
        // `admission_wait` and be answered `B`. It asks only for the rest.
        let (node, proxy, _context) =
            slow_single_node(b"k", Duration::ZERO, Some(short_admission_wait_limits())).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream
            .write_all(&over_threshold_multi_get_frame())
            .await
            .unwrap();
        let header = timeout(
            Duration::from_millis(1500),
            read_line(&mut stream, &mut buf),
        )
        .await
        .expect("an over-threshold batch is admitted at once, not after admission_wait")
        .unwrap();
        assert!(header.starts_with("M 400 "), "{header}");
        drop(node);
    }

    /// An `m` of 1,000 keys of 100 bytes, 104,009 bytes on the wire: over
    /// the free threshold, and costing a whole test-sized IP share.
    fn kilokey_multi_get_frame(tag: u8) -> Vec<u8> {
        let mut frame = b"m 0 1000".to_vec();
        frame.extend(std::iter::repeat_n(b" 100", 1000).flatten());
        frame.push(b'\n');
        for key in 0..1000 {
            frame.extend(format!("{}{key:05}", tag as char).bytes());
            frame.extend(std::iter::repeat_n(b'x', 100 - 6));
        }
        frame
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_waiting_for_the_whole_share_does_not_wait_on_a_neighbours_receive_charge() {
        // Issue #1146. Connection B, of the same source IP as A, is part
        // way through a frame over the free threshold and so holds a
        // receive charge. A finishes a request that costs the whole share:
        // it could not have it while B held part, and B, finishing its
        // frame, then asked for the share behind A while still holding
        // that part: each waited for the other until `admission_wait`, and
        // A was answered `B`. A request waits only for what is charged to
        // requests, never for another connection's receive buffer.
        let (node, proxy, _context) =
            slow_single_node(b"k", Duration::ZERO, Some(short_admission_wait_limits())).await;
        let (mut a, mut a_buf) = connect_and_auth(&proxy).await;
        let (mut b, mut b_buf) = connect_and_auth(&proxy).await;
        let (a_frame, b_frame) = (kilokey_multi_get_frame(b'a'), kilokey_multi_get_frame(b'b'));
        assert_eq!((a_frame.len(), b_frame.len()), (104_009, 104_009));

        b.write_all(&b_frame[..70_000]).await.unwrap();
        sleep(Duration::from_millis(300)).await;
        a.write_all(&a_frame).await.unwrap();
        sleep(Duration::from_millis(300)).await;
        b.write_all(&b_frame[70_000..]).await.unwrap();

        // Well inside `admission_wait` (2 s), where they used to end.
        for (name, stream, buf) in [("a", &mut a, &mut a_buf), ("b", &mut b, &mut b_buf)] {
            let header = timeout(Duration::from_millis(1200), read_line(stream, buf))
                .await
                .unwrap_or_else(|_| panic!("{name} was not answered before admission_wait"))
                .unwrap();
            assert!(header.starts_with("M 1000 "), "{name}: {header}");
        }
        drop(node);
    }

    /// An untagged `S` of a 300,000-byte value: a frame whose buffer takes
    /// three steps past the free threshold when it grows by doubling.
    fn big_set_frame(key: &str) -> Vec<u8> {
        let mut frame = format!("S {} 300000\n{key}", key.len()).into_bytes();
        frame.extend(std::iter::repeat_n(b'v', 300_000));
        frame
    }

    #[tokio::test(flavor = "current_thread")]
    async fn uploads_that_together_outgrow_their_ip_share_queue_for_it_instead_of_deadlocking() {
        // Issue #1147. Six uploads of ~300 KB from one address against a
        // 1 MiB share. Charged in doublings, the buffer of each took
        // 64 KiB, then 192 KiB, then 448 KiB, keeping every step while it
        // waited for the next: five of them held 192 KiB each and all
        // needed 256 KiB more with 64 KiB free, the sixth queued behind,
        // and nothing finished until the frame deadline closed them. The
        // header gives the frame's length, so the charge is taken in one
        // step and the uploads take their turns.
        let (node, proxy, _context) = slow_single_node(
            b"k",
            Duration::ZERO,
            Some(ConnectionLimits {
                max_connections: 16,
                max_connections_per_ip: 16,
                max_in_flight_bytes: 8 * MAX_REQUEST_SIZE,
                max_in_flight_bytes_per_ip: MAX_REQUEST_SIZE,
                admission_wait: Duration::from_secs(30),
            }),
        )
        .await;

        let mut uploads = Vec::new();
        for upload in 0..6 {
            let proxy = proxy.clone();
            uploads.push(tokio::spawn(async move {
                let (mut stream, mut buf) = connect_and_auth(&proxy).await;
                let frame = big_set_frame(&format!("up{upload}"));
                // Every upload gets well into its frame, then the rest.
                stream.write_all(&frame[..200_000]).await.unwrap();
                sleep(Duration::from_millis(300)).await;
                stream.write_all(&frame[200_000..]).await.unwrap();
                read_line(&mut stream, &mut buf).await.unwrap()
            }));
        }
        // Each upload is served, or answered `B` at once: the share holds
        // four receive charges, so the uploads complete their frames in
        // turns while nothing can be admitted (the share's freed bytes go
        // to the next growth in the queue), and the ones that complete
        // while the IP's share of the parked-frame pool (1 MiB: three of
        // these frames) is full are refused the wait (issue #1146). None
        // waits out the frame deadline.
        let mut served = 0;
        for (upload, handle) in uploads.into_iter().enumerate() {
            let reply = timeout(Duration::from_secs(10), handle)
                .await
                .unwrap_or_else(|_| {
                    panic!("upload {upload} was not answered: the share deadlocked")
                })
                .unwrap();
            assert!(reply == "S" || reply == "B", "upload {upload}: {reply}");
            served += usize::from(reply == "S");
        }
        assert!(
            served >= 1,
            "the first upload to complete parks its frame and is served"
        );
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn batches_whose_headers_outgrow_the_free_buffer_queue_for_their_ip_share() {
        // The same deadlock through the header: an `m` of 60,000 one-byte
        // keys has a 120 KB header, which doubled the buffer to 128 KiB
        // (64 KiB charged) and then to 256 KiB before the frame's length
        // was known. Sixteen of them against a 1 MiB share each held 64 KiB
        // (all of it) and waited for 128 KiB more. A header that outgrows
        // the free 64 KiB now takes the largest frame's worth in one step.
        let (node, proxy, _context) = slow_single_node(
            b"k",
            Duration::ZERO,
            Some(ConnectionLimits {
                max_connections: 32,
                max_connections_per_ip: 32,
                max_in_flight_bytes: 8 * MAX_REQUEST_SIZE,
                max_in_flight_bytes_per_ip: MAX_REQUEST_SIZE,
                admission_wait: Duration::from_secs(30),
            }),
        )
        .await;

        let mut batches = Vec::new();
        for _ in 0..16 {
            let proxy = proxy.clone();
            batches.push(tokio::spawn(async move {
                let (mut stream, mut buf) = connect_and_auth(&proxy).await;
                let frame = multi_get_frame(60_000, None);
                stream.write_all(&frame[..100_000]).await.unwrap();
                sleep(Duration::from_millis(300)).await;
                stream.write_all(&frame[100_000..]).await.unwrap();
                read_line(&mut stream, &mut buf).await.unwrap()
            }));
        }
        // Each batch is served, or answered `B` at once: the largest
        // frame's worth is the whole share, so the batches complete their
        // frames one at a time while nothing can be admitted (the share's
        // freed bytes go to the next growth in the queue), and the ones
        // that complete while the IP's share of the parked-frame pool
        // (1 MiB: five of these 180 KB frames) is full are refused the
        // wait (issue #1146). None waits out the frame deadline.
        let mut served = 0;
        for (batch, handle) in batches.into_iter().enumerate() {
            let header = timeout(Duration::from_secs(20), handle)
                .await
                .unwrap_or_else(|_| panic!("batch {batch} was not answered: the share deadlocked"))
                .unwrap();
            assert!(
                header.starts_with("M 60000 ") || header == "B",
                "batch {batch}: {header}"
            );
            served += usize::from(header != "B");
        }
        assert!(
            served >= 1,
            "the first batch to complete parks its frame and is served"
        );
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_large_frames_buffer_is_allocated_once_not_on_every_read() {
        // With the header of a 1 MB `S` in, the buffer is grown to the
        // whole frame and charged in one step. The first 64 KiB of the
        // body used to look like a drained buffer (capacity over the
        // threshold, contents under it): it was shrunk, its charge given
        // back and the whole frame allocated and charged again, about 16
        // times.
        let (node, proxy, _context) = slow_single_node(b"k", Duration::ZERO, None).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let mut frame = b"S 1 1000000\nk".to_vec();
        frame.extend(std::iter::repeat_n(b'v', 1_000_000));
        let before = read_buffer_growths();
        stream.write_all(&frame).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        let growths = read_buffer_growths() - before;
        assert!(
            growths <= 3,
            "one 1 MB frame must take a few buffer growths, not one per read: {growths}"
        );
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn large_frames_pipelined_in_one_write_are_each_read_to_their_own_end() {
        // The buffer for a frame is sized to it, and the read stops at its
        // end: the frame behind it, already on the wire, is read into the
        // next buffer, not past the end of this one.
        let (node, proxy, _context) = slow_single_node(b"k", Duration::ZERO, None).await;
        let (stream, mut buf) = connect_and_auth(&proxy).await;
        let mut wire = Vec::new();
        for upload in 0..3 {
            wire.extend(big_set_frame(&format!("pipe{upload}")));
            wire.extend(b"G 1\nk");
        }
        let writer = {
            let (mut read_half, mut write_half) = tokio::io::split(stream);
            let write = tokio::spawn(async move { write_half.write_all(&wire).await.unwrap() });
            for _ in 0..3 {
                assert_eq!(read_line(&mut read_half, &mut buf).await.unwrap(), "S");
                assert_eq!(read_line(&mut read_half, &mut buf).await.unwrap(), "V 1");
                read_exact_into(&mut read_half, &mut buf, 1).await.unwrap();
                let _ = buf.split_to(1);
            }
            write
        };
        writer.await.unwrap();
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_idle_connection_holds_no_receive_charge_so_a_neighbour_can_take_the_whole_share() {
        // After its over-threshold frame is cut from the buffer, the
        // buffer's capacity is under the free threshold and it is not
        // shrunk; the charge for the growth must go all the same. If it
        // stayed, a second connection from the same source IP whose
        // request costs the whole IP share would wait for the idle one
        // until `admission_wait` and be answered `B`.
        let (node, proxy, _context) =
            slow_single_node(b"k", Duration::ZERO, Some(short_admission_wait_limits())).await;
        let (mut first, mut first_buf) = connect_and_auth(&proxy).await;
        first
            .write_all(&over_threshold_multi_get_frame())
            .await
            .unwrap();
        let header = read_line(&mut first, &mut first_buf).await.unwrap();
        assert!(header.starts_with("M 400 "), "{header}");
        // 400 misses: the reply is its header. The connection now idles.

        let (mut second, mut second_buf) = connect_and_auth(&proxy).await;
        let mut frame = b"m 0 20".to_vec();
        frame.extend(std::iter::repeat_n(b" 1", 20).flatten());
        frame.push(b'\n');
        frame.extend(std::iter::repeat_n(b'k', 20));
        second.write_all(&frame).await.unwrap();
        let header = timeout(
            Duration::from_millis(1500),
            read_line(&mut second, &mut second_buf),
        )
        .await
        .expect("the neighbour's whole-share batch is admitted while the first connection idles")
        .unwrap();
        assert!(header.starts_with("M 20 "), "{header}");
        drop(node);
    }

    /// An `m` of five 10,000-byte keys, 50,037 bytes on the wire: under
    /// the free receive threshold, so it is buffered without a charge
    /// (a frame over it could not even be received while the share is
    /// held), and costing a whole test-sized IP share.
    fn fifty_kb_multi_get_frame(tag: u8) -> Vec<u8> {
        let mut frame = b"m 0 5".to_vec();
        frame.extend(std::iter::repeat_n(b" 10000", 5).flatten());
        frame.push(b'\n');
        for key in 0..5u8 {
            frame.push(tag);
            frame.push(b'0' + key);
            frame.extend(std::iter::repeat_n(b'x', 10_000 - 2));
        }
        frame
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_that_cannot_park_its_frame_is_answered_at_once_instead_of_waiting() {
        // Issue #1146. A holds the IP share (one batched read, against a
        // node that answers after 400 ms). B, C and D, of the same source
        // IP, each send a 50 KB batch: they wait, their frames (50,037
        // bytes each; the buffer is shrunk to the frame before it is
        // parked) parked against the IP's share of the parked-frame pool
        // (200,000 bytes: three fit). E's frame does not fit: E is answered `B`
        // at once, well before A's reply, rather than admitted after D
        // as it was while nothing bounded what waiting requests hold.
        let limits = ConnectionLimits {
            max_connections: 8,
            max_connections_per_ip: 8,
            max_in_flight_bytes: 8 * MAX_REQUEST_SIZE,
            max_in_flight_bytes_per_ip: 200_000,
            admission_wait: Duration::from_secs(5),
        };
        let (node, proxy, _context) =
            slow_single_node(b"k", Duration::from_millis(400), Some(limits)).await;
        let (mut a, mut a_buf) = connect_and_auth(&proxy).await;
        a.write_all(&fifty_kb_multi_get_frame(b'a')).await.unwrap();
        sleep(Duration::from_millis(50)).await;
        let mut parked = Vec::new();
        for tag in *b"bcd" {
            let (mut stream, buf) = connect_and_auth(&proxy).await;
            stream
                .write_all(&fifty_kb_multi_get_frame(tag))
                .await
                .unwrap();
            parked.push((tag, stream, buf));
        }
        sleep(Duration::from_millis(50)).await;

        let (mut e, mut e_buf) = connect_and_auth(&proxy).await;
        e.write_all(&fifty_kb_multi_get_frame(b'e')).await.unwrap();
        let reply = timeout(Duration::from_millis(300), read_line(&mut e, &mut e_buf))
            .await
            .expect("refused at once, not after admission_wait or behind the parked requests")
            .unwrap();
        assert_eq!(reply, "B");

        // The parked requests are admitted in turn once A's reply is
        // out, and E's connection stays usable.
        let header = read_line(&mut a, &mut a_buf).await.unwrap();
        assert!(header.starts_with("M 5 "), "a: {header}");
        for (tag, stream, buf) in parked.iter_mut() {
            let header = read_line(stream, buf).await.unwrap();
            assert!(header.starts_with("M 5 "), "{}: {header}", *tag as char);
        }
        e.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(read_line(&mut e, &mut e_buf).await.unwrap(), "V 1");
        drop(node);
    }

    #[tokio::test]
    async fn the_production_read_line_stops_at_the_request_size_limit() {
        // Through `super::read_line`, not the test helper above.
        let flood = vec![b'x'; MAX_REQUEST_SIZE + 4096];
        let mut stream = &flood[..];
        let mut buf = BytesMut::new();
        let error = super::read_line(&mut stream, &mut buf).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test(start_paused = true)]
    async fn the_production_read_line_gives_up_on_a_silent_peer_after_the_upstream_timeout() {
        let (_client, mut server) = tokio::io::duplex(64);
        let mut buf = BytesMut::new();
        let started = Instant::now();
        let error = super::read_line(&mut server, &mut buf).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), UPSTREAM_IO_TIMEOUT);
    }

    // A write half whose half-close never completes, as a TLS stream's does
    // while the peer has stopped reading and the send buffer is full.
    struct StuckShutdown;

    impl tokio::io::AsyncWrite for StuckShutdown {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_rejected_request_drain_is_bounded_even_when_the_half_close_never_completes() {
        // `_client` stays open and silent, so the read side never ends either.
        let (_client, mut server) = tokio::io::duplex(64);
        let mut write_half = StuckShutdown;
        let started = Instant::now();
        drain_rejected_request(&mut server, &mut write_half).await;
        assert_eq!(started.elapsed(), REJECTED_REQUEST_DRAIN_WINDOW);
    }

    #[tokio::test(start_paused = true)]
    async fn the_rejected_request_drain_reads_a_requests_worth_of_bytes_and_no_more() {
        // A client that keeps writing: the drain discards up to
        // `MAX_REQUEST_SIZE` (a whole number of reads) and stops there,
        // leaving the rest unread rather than draining until EOF.
        let extra = 3 * 8192;
        let data = vec![0_u8; MAX_REQUEST_SIZE + extra];
        let mut read_half = &data[..];
        drain_rejected_request(&mut read_half, &mut tokio::io::sink()).await;
        assert_eq!(read_half.len(), extra);
    }

    #[test]
    fn a_client_frame_at_the_bound_is_still_within_the_nodes_limit_once_re_headed() {
        // The largest `S` the proxy accepts from an untagged client: header
        // `S 1 <value-length>\n`, a 1-byte key and a value filling the bound.
        let header_len = |value_len: usize| format!("S 1 {value_len}\n").len();
        let mut value_len = MAX_CLIENT_FRAME_SIZE;
        while header_len(value_len) + 1 + value_len > MAX_CLIENT_FRAME_SIZE {
            value_len -= 1;
        }
        let mut input = BytesMut::from(&format!("S 1 {value_len}\n").into_bytes()[..]);
        input.extend_from_slice(b"k");
        input.extend_from_slice(&vec![b'v'; value_len]);
        assert_eq!(input.len(), MAX_CLIENT_FRAME_SIZE);

        let ParseOutcome::Ready(request, _) =
            parse_request(&mut input, false, &mut RequestScanState::default()).unwrap()
        else {
            panic!("the largest accepted frame must parse");
        };
        let Request::Set { key, value, .. } = request else {
            panic!("expected a set");
        };

        // Re-headed for a backend with the widest tag: still within the
        // node's own bound.
        let (header, body) = substitute_tag(frame_set(b"", &key, &value, None), u32::MAX);
        assert!(
            header.len() + body.len() <= MAX_REQUEST_SIZE,
            "backend frame is {} bytes",
            header.len() + body.len()
        );
    }

    #[test]
    fn a_client_frame_over_the_bound_is_refused_at_the_header() {
        let value_len = MAX_CLIENT_FRAME_SIZE;
        let mut input = BytesMut::from(&format!("S 1 {value_len}\n").into_bytes()[..]);
        let error = parse_request(&mut input, false, &mut RequestScanState::default()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    /// Issue #1590: the replica `S` built from an INCR result carries the
    /// value and the TTL, which the client's `i` (a delta) does not, so a
    /// key that fits `MAX_CLIENT_FRAME_SIZE` as an `i` could make a replica
    /// write the node refuses. Such an `i` is refused at its header, before
    /// the primary applies anything.
    #[test]
    fn an_incr_whose_replica_write_could_not_fit_is_refused_at_the_header() {
        // The reproduction: a 1,048,533-byte key, a frame at the client bound.
        let header = "i 0 1048533 1000000000000000000\n";
        assert_eq!(header.len() + 1_048_533, MAX_CLIENT_FRAME_SIZE);
        let mut input = BytesMut::from(header.as_bytes());
        let error = parse_request(&mut input, false, &mut RequestScanState::default()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        // The bound is the key and namespace, not the frame: a namespace
        // counts too, and a key that leaves room for the replica write parses.
        let fits = MAX_REQUEST_SIZE - 64;
        let mut input = BytesMut::from(format!("i 5 {} 1\n", fits - 5).as_bytes());
        let error = parse_request(&mut input, false, &mut RequestScanState::default());
        assert!(matches!(error, Ok(ParseOutcome::Incomplete)), "{error:?}");
        let mut input = BytesMut::from(format!("i 5 {} 1\n", fits - 4).as_bytes());
        let error = parse_request(&mut input, false, &mut RequestScanState::default()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    /// Whatever the largest INCR result is, the replica frame fits when the
    /// key is at the INCR bound.
    #[test]
    fn the_replica_write_of_an_incr_result_fits_the_nodes_limit_at_the_incr_bound() {
        let key = vec![b'k'; MAX_REQUEST_SIZE - 64];
        let value = b"-9223372036854775808";
        let frame = frame_set(b"", &key, value, Some(u64::from(u32::MAX)));
        assert!(
            backend_frame_wire_bound(&frame) <= MAX_REQUEST_SIZE,
            "{}",
            backend_frame_wire_bound(&frame)
        );
        let namespaced = frame_set(
            &[b'n'; 4],
            &key[..key.len() - 4],
            value,
            Some(u64::from(u32::MAX)),
        );
        assert!(backend_frame_wire_bound(&namespaced) <= MAX_REQUEST_SIZE);
    }

    /// Issue #1590: a frame over what a node accepts is never written to the
    /// shared connection, whoever built it. The node here would see a
    /// connection, so the test also proves it is never dialed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_frame_over_the_nodes_limit_is_refused_before_it_reaches_the_node() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let context = bare_context();

        // The shape from the issue: an INCR result for a 1,048,533-byte key.
        let reply = NodeReply::Incremented(
            b"1000000000000000000".to_vec().into(),
            Some(u32::MAX.into()),
        );
        let key = vec![b'k'; 1_048_533];
        let PrimaryVerdict::Answer {
            replicate: Some(result),
            ..
        } = PrimaryCommand::Incr { delta: 1 }.verdict(b"", &key, reply, None)
        else {
            panic!("an incremented reply is answered and replicated");
        };
        assert!(backend_frame_wire_bound(&result.frame) > MAX_REQUEST_SIZE);

        let outcome = context
            .backends
            .enqueue(&context, &addr, result.frame.clone(), result.expect)
            .await
            .await;
        let error = outcome.expect_err("the oversized frame must not be sent");
        assert!(request_not_sent(&error), "{error}");

        // Through the fan-out the replica legs use: a warning, no write.
        fan_out_to_replicas(
            &context,
            std::slice::from_ref(&addr),
            result.frame,
            result.expect,
            result.what,
            None,
        )
        .await;
        assert!(
            timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err(),
            "the proxy connected to the node for a frame it could not send"
        );
    }

    /// The other side of the guard: a frame whose widest form is exactly the
    /// node's limit is sent and answered.
    #[tokio::test(flavor = "current_thread")]
    async fn a_frame_at_the_nodes_limit_is_still_sent() {
        let node = MockNode::start().await;
        let context = bare_context();
        let key = b"k".to_vec();
        let mut value_len = MAX_REQUEST_SIZE;
        while backend_frame_wire_bound(&frame_set(b"", &key, &vec![b'v'; value_len], None))
            > MAX_REQUEST_SIZE
        {
            value_len -= 1;
        }
        let frame = frame_set(b"", &key, &vec![b'v'; value_len], None);
        assert_eq!(backend_frame_wire_bound(&frame), MAX_REQUEST_SIZE);

        let reply = context
            .backends
            .call(&context, &node.addr, frame, Expect::Stored)
            .await
            .expect("a frame the node accepts is sent");
        assert!(matches!(reply, NodeReply::Stored));
    }

    #[tokio::test]
    async fn the_production_read_line_leaves_the_bytes_after_the_newline_in_the_buffer() {
        let mut stream = &b"V 3 7\nabc"[..];
        let mut buf = BytesMut::new();
        assert_eq!(
            super::read_line(&mut stream, &mut buf).await.unwrap(),
            "V 3 7"
        );
        assert_eq!(&buf[..], b"abc");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_proxy_wide_budget_caps_in_flight_bytes_across_connections() {
        // `--max-in-flight-bytes` sized for two reads: two connections
        // pipelining three `G`s each get two dispatched between them,
        // whichever connection they come from; all six are answered
        // once replies drain.
        let (node, proxy, context) = slow_single_node(
            b"k",
            Duration::from_millis(300),
            Some(ConnectionLimits {
                max_connections: 8,
                max_connections_per_ip: 8,
                max_in_flight_bytes: 2 * MAX_REQUEST_SIZE + 4096,
                max_in_flight_bytes_per_ip: 2 * MAX_REQUEST_SIZE + 4096,
                admission_wait: ADMISSION_WAIT,
            }),
        )
        .await;
        let (mut first, mut first_buf) = connect_and_auth(&proxy).await;
        let (mut second, mut second_buf) = connect_and_auth(&proxy).await;

        for _ in 0..3 {
            first.write_all(b"G 1\nk").await.unwrap();
            second.write_all(b"G 1\nk").await.unwrap();
        }
        sleep(Duration::from_millis(120)).await;
        assert_eq!(
            context.requests_total.load(Ordering::Relaxed),
            2,
            "the proxy-wide budget must hold across connections"
        );

        for (stream, buf) in [(&mut first, &mut first_buf), (&mut second, &mut second_buf)] {
            for _ in 0..3 {
                assert_eq!(read_line(stream, buf).await.unwrap(), "V 1");
                read_exact_into(stream, buf, 1).await.unwrap();
                let _ = buf.split_to(1);
            }
        }
        assert_eq!(context.requests_total.load(Ordering::Relaxed), 6);
        drop(node);
    }

    /// Budgets sized for exactly one read, so one slow request holds
    /// everything; `admission_wait` short enough to observe.
    fn one_read_limits() -> ConnectionLimits {
        ConnectionLimits {
            max_connections: 8,
            max_connections_per_ip: 8,
            max_in_flight_bytes: MAX_REQUEST_SIZE + 4096,
            max_in_flight_bytes_per_ip: MAX_REQUEST_SIZE + 4096,
            admission_wait: Duration::from_millis(150),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_that_cannot_get_in_flight_bytes_in_time_is_answered_r_and_the_connection_goes_on()
     {
        // One read's worth of budget, held for 400 ms by a slow reply.
        // A second client's read waits 150 ms, is answered `R` with its
        // own tag (not applied, not dispatched), and its connection is
        // still good: the retry is admitted once the first reply has
        // been written.
        let (node, proxy, context) =
            slow_single_node(b"k", Duration::from_millis(400), Some(one_read_limits())).await;
        let (mut holder, mut holder_buf) = connect_and_auth(&proxy).await;
        holder.write_all(b"G 1\nk").await.unwrap();
        sleep(Duration::from_millis(40)).await;
        assert_eq!(context.requests_total.load(Ordering::Relaxed), 1);

        let (mut waiter, mut waiter_buf) = connect_and_auth_tagged(&proxy).await;
        let start = Instant::now();
        waiter.write_all(b"G 1 5\nk").await.unwrap();
        assert_eq!(
            read_line(&mut waiter, &mut waiter_buf).await.unwrap(),
            "R 5"
        );
        let waited = start.elapsed();
        assert!(
            waited >= Duration::from_millis(150) && waited < Duration::from_millis(380),
            "the wait must end at the bound, not at the holder's reply: {waited:?}"
        );
        assert_eq!(
            context.requests_total.load(Ordering::Relaxed),
            1,
            "the refused request must not have been dispatched"
        );

        // The holder's reply frees the budget; only then is the retry sent
        // (sent earlier it would wait out another bound and get `R` again).
        assert_eq!(
            read_line(&mut holder, &mut holder_buf).await.unwrap(),
            "V 1"
        );
        waiter.write_all(b"G 1 6\nk").await.unwrap();
        assert_eq!(
            read_line(&mut waiter, &mut waiter_buf).await.unwrap(),
            "V 1 6"
        );
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_legacy_client_that_cannot_get_in_flight_bytes_in_time_is_answered_b_and_goes_on() {
        let (node, proxy, _context) =
            slow_single_node(b"k", Duration::from_millis(400), Some(one_read_limits())).await;
        let (mut holder, mut holder_buf) = connect_and_auth(&proxy).await;
        holder.write_all(b"G 1\nk").await.unwrap();
        sleep(Duration::from_millis(40)).await;

        let (mut waiter, mut waiter_buf) = connect_and_auth(&proxy).await;
        waiter.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(read_line(&mut waiter, &mut waiter_buf).await.unwrap(), "B");

        assert_eq!(
            read_line(&mut holder, &mut holder_buf).await.unwrap(),
            "V 1"
        );
        waiter.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(
            read_line(&mut waiter, &mut waiter_buf).await.unwrap(),
            "V 1"
        );
        drop(node);
    }

    /// An `m` of `keys` one-byte keys, tagged when `tag` is given.
    fn multi_get_frame(keys: usize, tag: Option<u32>) -> Vec<u8> {
        let mut frame = format!("m 0 {keys}").into_bytes();
        frame.extend(std::iter::repeat_n(b" 1", keys).flatten());
        if let Some(tag) = tag {
            frame.extend(format!(" {tag}").bytes());
        }
        frame.push(b'\n');
        frame.extend(std::iter::repeat_n(b'k', keys));
        frame
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_multi_key_frame_waiting_for_in_flight_bytes_has_no_key_vectors() {
        // Issue #1144. An `m` used to be parsed, key vector and all (32
        // bytes a key, 64 for `o`: 11 MB for a 1 MiB frame of one-byte
        // keys), before it waited for admission, and charged for them only
        // once admitted: a parked connection held them for up to
        // `admission_wait` for nothing. Here the budget is held by a slow
        // read, so the `m` waits; no key handle may exist meanwhile.
        let (node, proxy, context) =
            slow_single_node(b"k", Duration::from_millis(400), Some(one_read_limits())).await;
        let (mut holder, mut holder_buf) = connect_and_auth(&proxy).await;
        holder.write_all(b"G 1\nk").await.unwrap();
        sleep(Duration::from_millis(40)).await;
        assert_eq!(context.requests_total.load(Ordering::Relaxed), 1);

        let (mut waiter, mut waiter_buf) = connect_and_auth_tagged(&proxy).await;
        let before = key_handles_built();
        waiter
            .write_all(&multi_get_frame(500, Some(5)))
            .await
            .unwrap();
        sleep(Duration::from_millis(100)).await;
        assert_eq!(
            key_handles_built() - before,
            0,
            "a frame waiting for admission must not have been parsed into key handles"
        );

        // Giving up drops the frame whole: it is answered `R` with its tag,
        // never parsed, and the next frame on the connection is read as a
        // frame, not as the tail of this one.
        assert_eq!(
            read_line(&mut waiter, &mut waiter_buf).await.unwrap(),
            "R 5"
        );
        assert_eq!(key_handles_built() - before, 0);
        assert_eq!(
            read_line(&mut holder, &mut holder_buf).await.unwrap(),
            "V 1"
        );
        waiter
            .write_all(&multi_get_frame(500, Some(6)))
            .await
            .unwrap();
        let header = read_line(&mut waiter, &mut waiter_buf).await.unwrap();
        assert!(header.starts_with("M 500 "), "{header}");
        assert_eq!(
            key_handles_built() - before,
            500,
            "an admitted frame is parsed once"
        );
        drop(node);
    }

    #[test]
    fn a_multi_key_frame_is_handed_back_unparsed_until_it_is_admitted() {
        let frames: [(&[u8], MultiKind, usize); 5] = [
            (b"m 0 3 1 2 3\nabbccc", MultiKind::Get, 3),
            (b"o 0 2 1 1 2 2\nkvkkvv", MultiKind::Set, 2),
            (b"o 0 2 1 1 2 2 30\nkvkkvv", MultiKind::Set, 2),
            (b"y 0 2 1 1\nab", MultiKind::Touch { get: false }, 2),
            (b"y 0 2 1 1 30 G\nab", MultiKind::Touch { get: true }, 2),
        ];
        for (tagged, tag) in [(false, None), (true, Some(7u32))] {
            for (frame, kind, keys) in frames {
                let mut wire = frame.to_vec();
                if tagged {
                    let newline = wire.iter().position(|byte| *byte == b'\n').unwrap();
                    wire.splice(newline..newline, b" 7".iter().copied());
                }
                let mut input = BytesMut::from(&wire[..]);
                let mut scan = RequestScanState::default();

                // Not all there yet: incomplete, as before.
                let mut partial = BytesMut::from(&wire[..wire.len() - 1]);
                assert_eq!(
                    parse_request_limited(&mut partial, tagged, &mut scan, MAX_CLIENT_FRAME_SIZE)
                        .unwrap(),
                    ParseOutcome::Incomplete
                );

                let before = key_handles_built();
                let outcome =
                    parse_request_limited(&mut input, tagged, &mut scan, MAX_CLIENT_FRAME_SIZE)
                        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&wire)));
                let ParseOutcome::ChargeRequired(multi, outcome_tag) = outcome else {
                    panic!(
                        "{}: expected the admission gate",
                        String::from_utf8_lossy(&wire)
                    );
                };
                assert_eq!((multi.kind, multi.keys, outcome_tag), (kind, keys, tag));
                assert_eq!(multi.frame_len, wire.len());
                assert_eq!(
                    &input[..],
                    &wire[..],
                    "the gate must leave the buffer alone"
                );
                assert_eq!(key_handles_built(), before, "and build nothing per key");

                // Asked again before it is admitted: the same answer.
                assert!(matches!(
                    parse_request_limited(&mut input, tagged, &mut scan, MAX_CLIENT_FRAME_SIZE),
                    Ok(ParseOutcome::ChargeRequired(..))
                ));

                // Admitted: parsed, and priced exactly as the gate priced it.
                scan.frame_charged = true;
                let Ok(ParseOutcome::Ready(request, ready_tag)) =
                    parse_request_limited(&mut input, tagged, &mut scan, MAX_CLIENT_FRAME_SIZE)
                else {
                    panic!("{}: expected a request", String::from_utf8_lossy(&wire));
                };
                assert_eq!(ready_tag, tag);
                assert!(input.is_empty());
                assert!(!scan.frame_charged, "the next frame is gated again");
                for replication in [1, 2, 3] {
                    for primaries in [1, 4] {
                        assert_eq!(
                            multi_request_cost(
                                multi.kind,
                                multi.keys,
                                multi.frame_len,
                                replication,
                                primaries
                            ),
                            request_cost(&request, multi.frame_len, replication, primaries),
                            "{}",
                            String::from_utf8_lossy(&wire)
                        );
                    }
                }
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_source_ip_stops_at_its_share_while_the_proxy_wide_budget_has_room() {
        // The proxy-wide budget holds eight reads and one source IP's
        // share two. Three reads pipelined over two connections of that
        // IP get two dispatched although six reads' worth of the
        // proxy-wide budget is free; the third follows once a reply has
        // been written.
        let (node, proxy, context) = slow_single_node(
            b"k",
            Duration::from_millis(300),
            Some(ConnectionLimits {
                max_connections: 8,
                max_connections_per_ip: 8,
                max_in_flight_bytes: 8 * MAX_REQUEST_SIZE + 4096,
                max_in_flight_bytes_per_ip: 2 * MAX_REQUEST_SIZE + 4096,
                admission_wait: Duration::from_secs(5),
            }),
        )
        .await;
        let (mut first, mut first_buf) = connect_and_auth(&proxy).await;
        let (mut second, mut second_buf) = connect_and_auth(&proxy).await;
        first.write_all(b"G 1\nk").await.unwrap();
        first.write_all(b"G 1\nk").await.unwrap();
        second.write_all(b"G 1\nk").await.unwrap();
        sleep(Duration::from_millis(120)).await;
        assert_eq!(
            context.requests_total.load(Ordering::Relaxed),
            2,
            "one source IP must not hold more than its share"
        );

        for (stream, buf, count) in [
            (&mut first, &mut first_buf, 2),
            (&mut second, &mut second_buf, 1),
        ] {
            for _ in 0..count {
                assert_eq!(read_line(stream, buf).await.unwrap(), "V 1");
                read_exact_into(stream, buf, 1).await.unwrap();
                let _ = buf.split_to(1);
            }
        }
        assert_eq!(context.requests_total.load(Ordering::Relaxed), 3);
        drop(node);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn one_source_ip_holding_its_share_does_not_block_another() {
        // The registry `serve` draws each connection's IP share from:
        // an IP that has spent its whole share waits on itself, while a
        // different IP is admitted at once. An IPv4-mapped IPv6 address
        // counts as the IPv4 address it carries.
        let admission = InFlightAdmission::new(&ConnectionLimits {
            max_connections: 8,
            max_connections_per_ip: 8,
            max_in_flight_bytes: 4 * MAX_REQUEST_SIZE,
            max_in_flight_bytes_per_ip: MAX_REQUEST_SIZE,
            admission_wait: Duration::from_secs(1),
        });
        let greedy: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let mapped: std::net::IpAddr = "::ffff:192.0.2.1".parse().unwrap();
        let other: std::net::IpAddr = "192.0.2.2".parse().unwrap();

        let greedy_budgets = admission.for_connection(greedy);
        let _held = greedy_budgets
            .ip
            .budgets
            .in_flight
            .charge(MAX_REQUEST_SIZE)
            .await
            .expect("the share is free");

        let same_ip_again = admission.for_connection(mapped);
        assert!(
            timeout(
                Duration::from_millis(100),
                same_ip_again.ip.budgets.in_flight.charge(1)
            )
            .await
            .is_err(),
            "a second connection of the same source shares its budget"
        );

        let other_budgets = admission.for_connection(other);
        let _admitted = timeout(
            Duration::from_millis(100),
            other_budgets.ip.budgets.in_flight.charge(MAX_REQUEST_SIZE),
        )
        .await
        .expect("another source is not blocked by the first")
        .expect("admitted");
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_waits_parks_what_its_connection_holds_and_is_refused_when_the_pool_is_full()
     {
        // Issue #1146. While a request waits for admission, what its
        // connection holds (its receive buffer: the frame, up to 1 MiB,
        // and anything pipelined behind it) is charged to no in-flight
        // budget. The
        // parked-frame pool, the in-flight budget's size again with the
        // same per-IP share, bounds it: a request that would wait while
        // the pool is full is refused at once, not after `admission_wait`.
        let admission = InFlightAdmission::new(&ConnectionLimits {
            max_connections: 8,
            max_connections_per_ip: 8,
            max_in_flight_bytes: 4 * MAX_REQUEST_SIZE,
            max_in_flight_bytes_per_ip: MAX_REQUEST_SIZE,
            admission_wait: Duration::from_secs(1),
        });
        let ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let budgets = admission.for_connection(ip);
        let connection = InFlightBudget::new(CLIENT_IN_FLIGHT_BYTES);
        let (_drain_tx, mut drain) = watch::channel(false);
        let (_drain_tx_2, mut drain_2) = watch::channel(false);
        let (fifo_tx, _fifo_rx) = mpsc::channel::<ClientReply>(1);
        let in_flight = [&connection, &budgets.ip.budgets.in_flight, &budgets.proxy];
        let parked = [&budgets.ip.budgets.parked, &budgets.parked];
        let parked_free = || {
            (
                budgets.ip.budgets.parked.permits.available_permits(),
                budgets.parked.permits.available_permits(),
            )
        };
        let wait = Duration::from_secs(1);

        // Free budgets: admitted at once, nothing parked.
        let granted =
            admit_request(1000, || 500, in_flight, parked, wait, &mut drain, &fifo_tx).await;
        assert!(matches!(granted, Admission::Granted(_)));
        assert_eq!(parked_free(), (MAX_REQUEST_SIZE, 4 * MAX_REQUEST_SIZE));
        drop(granted);

        // The IP's share is held: the next request waits, with the
        // 600,000 bytes its connection holds parked against the share of
        // the pool and the pool itself.
        let held = budgets
            .ip
            .budgets
            .in_flight
            .charge(MAX_REQUEST_SIZE)
            .await
            .unwrap();
        let waiting = admit_request(1, || 600_000, in_flight, parked, wait, &mut drain, &fifo_tx);
        tokio::pin!(waiting);
        assert!(
            timeout(Duration::from_millis(100), &mut waiting)
                .await
                .is_err(),
            "the share is held"
        );
        assert_eq!(
            parked_free(),
            (MAX_REQUEST_SIZE - 600_000, 4 * MAX_REQUEST_SIZE - 600_000)
        );

        // Another connection of the same IP holds 500,000 bytes: the
        // share of the pool has 448,576 left, so its request is refused
        // at once, and nothing of it stays reserved anywhere (the waiting
        // request holds its one byte of the connection budget, as any
        // request in the queue does).
        let connection_free = connection.permits.available_permits();
        let refused = timeout(
            Duration::from_millis(100),
            admit_request(
                1,
                || 500_000,
                in_flight,
                parked,
                wait,
                &mut drain_2,
                &fifo_tx,
            ),
        )
        .await
        .expect("refused without waiting");
        assert!(matches!(refused, Admission::Refused));
        assert_eq!(
            parked_free(),
            (MAX_REQUEST_SIZE - 600_000, 4 * MAX_REQUEST_SIZE - 600_000)
        );
        assert_eq!(connection.permits.available_permits(), connection_free);
        assert_eq!(
            budgets.proxy.permits.available_permits(),
            4 * MAX_REQUEST_SIZE
        );

        // The holder finishes: the waiting request is admitted and its
        // parked bytes come back.
        drop(held);
        let admitted = timeout(Duration::from_millis(100), &mut waiting)
            .await
            .expect("admitted once the share is free");
        assert!(matches!(admitted, Admission::Granted(_)));
        assert_eq!(parked_free(), (MAX_REQUEST_SIZE, 4 * MAX_REQUEST_SIZE));
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_is_not_refused_for_parked_bytes_of_one_that_was_just_admitted() {
        // Issue #1218. The IP's share of the pool holds one 600,000-byte
        // frame, not two. A waits for the share with its frame parked;
        // the holder releases the share, which the semaphore hands to A's
        // waiter, and B, a second connection of the IP, goes on in the
        // same poll to ask for the share and for room in the pool before A
        // has run to give its parked bytes back. B used to be refused
        // there, although A is admitted a moment later and B would have
        // been the next to wait; it now looks once more after a turn of
        // the scheduler and waits behind A.
        let admission = InFlightAdmission::new(&ConnectionLimits {
            max_connections: 8,
            max_connections_per_ip: 8,
            max_in_flight_bytes: 4 * MAX_REQUEST_SIZE,
            max_in_flight_bytes_per_ip: MAX_REQUEST_SIZE,
            admission_wait: Duration::from_secs(5),
        });
        let ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let budgets = admission.for_connection(ip);
        let wait = Duration::from_secs(5);
        let (_drain_tx, drain) = watch::channel(false);
        let (fifo_tx, _fifo_rx) = mpsc::channel::<ClientReply>(1);
        let ip_in_flight = budgets.ip.budgets.in_flight.clone();
        let ip_parked = budgets.ip.budgets.parked.clone();
        let proxy = budgets.proxy.clone();
        let proxy_parked = budgets.parked.clone();

        // The holder: the share's whole in-flight budget.
        let held = ip_in_flight.charge(MAX_REQUEST_SIZE).await.unwrap();

        let a = {
            let (ip_in_flight, ip_parked, proxy, proxy_parked) = (
                ip_in_flight.clone(),
                ip_parked.clone(),
                proxy.clone(),
                proxy_parked.clone(),
            );
            let (mut drain, fifo_tx) = (drain.clone(), fifo_tx.clone());
            tokio::spawn(async move {
                let connection = InFlightBudget::new(CLIENT_IN_FLIGHT_BYTES);
                admit_request(
                    MAX_REQUEST_SIZE,
                    || 600_000,
                    [&connection, &ip_in_flight, &proxy],
                    [&ip_parked, &proxy_parked],
                    wait,
                    &mut drain,
                    &fifo_tx,
                )
                .await
            })
        };
        // A is waiting, its frame parked.
        sleep(Duration::from_millis(10)).await;
        assert_eq!(
            ip_parked.permits.available_permits(),
            MAX_REQUEST_SIZE - 600_000
        );

        // The holder gives the share up and B asks, with no await between.
        drop(held);
        let connection = InFlightBudget::new(CLIENT_IN_FLIGHT_BYTES);
        let mut drain_b = drain.clone();
        let b = admit_request(
            MAX_REQUEST_SIZE,
            || 600_000,
            [&connection, &ip_in_flight, &proxy],
            [&ip_parked, &proxy_parked],
            wait,
            &mut drain_b,
            &fifo_tx,
        );
        tokio::pin!(b);
        assert!(
            timeout(Duration::from_millis(100), &mut b).await.is_err(),
            "B waits behind A: it was not refused for A's parked bytes"
        );
        let Admission::Granted(a_charge) = a.await.unwrap() else {
            panic!("A is admitted");
        };
        assert_eq!(
            ip_parked.permits.available_permits(),
            MAX_REQUEST_SIZE - 600_000,
            "only B's frame is parked now"
        );

        // A finishes: B is admitted.
        drop(a_charge);
        assert!(matches!(
            timeout(Duration::from_millis(100), &mut b)
                .await
                .expect("admitted once A's share is free"),
            Admission::Granted(_)
        ));
    }

    #[test]
    fn a_source_ips_share_is_forgotten_with_its_last_connection() {
        let shares = IpInFlightShares::new(1024);
        let ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let first = shares.acquire(ip);
        let second = shares.acquire(ip);
        assert_eq!(shares.budgets.lock().unwrap().len(), 1);
        drop(first);
        assert_eq!(
            shares.budgets.lock().unwrap().len(),
            1,
            "still held by the second connection"
        );
        drop(second);
        assert!(shares.budgets.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_source_ips_share_is_forgotten_with_its_last_charge_not_its_last_connection() {
        let shares = IpInFlightShares::new(1024);
        let ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let first = shares.acquire(ip);
        let charge = first.budgets.in_flight.charge(1000).await.unwrap();
        drop(first);
        assert_eq!(shares.budgets.lock().unwrap().len(), 1, "still charged");

        // A new connection finds the charge on the same share.
        let second = shares.acquire(ip);
        assert_eq!(second.budgets.in_flight.permits.available_permits(), 24);
        drop(second);
        assert_eq!(shares.budgets.lock().unwrap().len(), 1, "still charged");

        drop(charge);
        assert!(shares.budgets.lock().unwrap().is_empty());
        // And the IP starts over, whole.
        let third = shares.acquire(ip);
        assert_eq!(third.budgets.in_flight.permits.available_permits(), 1024);
    }

    #[test]
    fn a_parked_charge_keeps_its_source_ips_share_registered() {
        let shares = IpInFlightShares::new(1024);
        let ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let first = shares.acquire(ip);
        let parked = first.budgets.parked.try_charge(1000).unwrap();
        drop(first);
        assert_eq!(shares.budgets.lock().unwrap().len(), 1, "still parked");

        // A new connection finds the parked bytes on the same share.
        let second = shares.acquire(ip);
        assert_eq!(second.budgets.parked.permits.available_permits(), 24);
        drop(second);
        drop(parked);
        assert!(shares.budgets.lock().unwrap().is_empty());
    }

    #[test]
    fn a_merged_permit_holds_both_charges_until_it_is_dropped() {
        let budget = InFlightBudget::new(10);
        let mut held = budget.try_charge(4).unwrap();
        held.merge(budget.try_charge(3).unwrap());
        assert_eq!(budget.permits.available_permits(), 3);
        drop(held);
        assert_eq!(budget.permits.available_permits(), 10);
    }

    #[test]
    fn a_share_is_a_quarter_of_the_proxy_wide_budget() {
        assert_eq!(
            ip_in_flight_share(DEFAULT_MAX_IN_FLIGHT_BYTES),
            64 * 1024 * 1024
        );
        assert_eq!(ip_in_flight_share(1), 1);
    }

    #[test]
    fn an_explicit_per_ip_cap_above_the_total_is_rejected_in_either_flag_order() {
        for flags in [
            [
                "--discovery",
                "d:1",
                "--max-connections",
                "100",
                "--max-connections-per-ip",
                "101",
            ],
            [
                "--discovery",
                "d:1",
                "--max-connections-per-ip",
                "101",
                "--max-connections",
                "100",
            ],
        ] {
            match args(&flags) {
                Err(ArgsError::Invalid(message)) => assert!(
                    message.contains("must not exceed --max-connections"),
                    "unexpected message: {message}"
                ),
                Err(ArgsError::Help(_)) => panic!("help text instead of a validation error"),
                Ok(_) => panic!("{flags:?} should have been rejected"),
            }
        }
        // Equal to the total is fine (the per-IP cap may bind at the
        // very last permit, same as the node).
        let limits = connection_limits(
            &args(&[
                "--discovery",
                "d:1",
                "--max-connections",
                "100",
                "--max-connections-per-ip",
                "100",
            ])
            .ok()
            .unwrap(),
        );
        assert_eq!(limits.max_connections_per_ip, 100);
    }

    // ── ring: the cross-implementation vectors ───────────────────────

    #[test]
    fn matches_the_cross_implementation_score_vectors() {
        let ring = RingView::new(
            ["node-a", "node-b", "node-c"]
                .iter()
                .map(|name| (name.to_string(), format!("addr-{name}")))
                .collect(),
            3,
        );
        let names = |owners: Vec<String>| -> Vec<String> {
            owners
                .into_iter()
                .map(|addr| addr.trim_start_matches("addr-").to_string())
                .collect()
        };

        assert_eq!(
            names(ring.owners(b"", b"alpha")),
            vec!["node-c", "node-b", "node-a"]
        );
        assert_eq!(
            names(ring.owners(b"", b"beta")),
            vec!["node-a", "node-c", "node-b"]
        );
        assert_eq!(
            NamespaceHash::of(b"users").key(b"alpha"),
            key_hash(b"users", b"alpha")
        );
        assert_eq!(
            NamespaceHash::of(b"").key(b"alpha"),
            key_hash(b"", b"alpha")
        );
        assert_eq!(key_hash(b"users", b"alpha"), 0xfd4ab55027c21df6);
        assert_eq!(key_hash(b"users", b""), 0xa9e9bbca44bb502e);
        assert_eq!(key_hash(b"\xff\x00", b"beta"), 0x8f7c097eccb8e792);
        assert_eq!(
            names(ring.owners(b"users", b"alpha")),
            vec!["node-a", "node-c", "node-b"]
        );
    }

    /// The pre-top-R implementation, verbatim: score every member, sort
    /// them all, truncate. `owners` must stay byte-identical to it.
    fn owners_reference(ring: &RingView, namespace: &[u8], key: &[u8]) -> Vec<String> {
        let key_hash = key_hash(namespace, key);
        let mut scored: Vec<(u64, &(String, String))> = ring
            .node_hashes
            .iter()
            .zip(&ring.nodes)
            .map(|(node_hash, node)| (fmix64(node_hash ^ key_hash), node))
            .collect();
        scored.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.0.cmp(&b.1.0)));
        scored.truncate(ring.replication.min(scored.len()));
        scored
            .into_iter()
            .map(|(_, (_, addr))| addr.clone())
            .collect()
    }

    #[test]
    fn top_r_owners_match_the_sort_everything_reference_over_many_rosters() {
        let namespaces: [&[u8]; 3] = [b"", b"users", b"\xff\x00"];
        for node_count in [1usize, 2, 3, 5, 8, 9, 10, 17, 40, 64] {
            // Names that don't sort in creation order, so the
            // name tie-break and the insertion order are both exercised.
            let nodes: Vec<(String, String)> = (0..node_count)
                .map(|index| {
                    let name = format!("node-{}", (index * 7919 + 13) % 10_007);
                    let addr = format!("10.0.{}.{}:8356", index / 200, index % 200);
                    (name, addr)
                })
                .collect();
            for replication in 0..=node_count + 1 {
                let ring = RingView::new(nodes.clone(), replication);
                for namespace in namespaces {
                    for key_number in 0..150u32 {
                        let key = format!("key-{key_number}-{node_count}");
                        let expected = owners_reference(&ring, namespace, key.as_bytes());
                        assert_eq!(
                            ring.owners(namespace, key.as_bytes()),
                            expected,
                            "nodes={node_count} replication={replication} key={key}"
                        );
                        // The primary-only selection the batch paths use is
                        // the head of the same order.
                        let mut top = Vec::new();
                        ring.rank_owners(NamespaceHash::of(namespace), key.as_bytes(), 1, &mut top);
                        assert_eq!(
                            top.first().map(|&(_, index)| &ring.nodes[index].1),
                            expected.first()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn addr_groups_keep_first_appearance_order_and_merge_shared_addresses() {
        // node-a and node-c share an address: one group, as when the
        // groups were found by comparing address strings.
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), "addr-1".to_string()),
                ("node-b".to_string(), "addr-2".to_string()),
                ("node-c".to_string(), "addr-1".to_string()),
            ],
            2,
        );
        let mut groups: AddrGroups<Vec<usize>> = AddrGroups::new(&ring);
        assert!(groups.is_empty());
        for (item, node) in [(0, 1), (1, 2), (2, 0), (3, 1)] {
            groups.group_for(node).push(item);
        }
        assert_eq!(
            groups.into_named(),
            vec![
                ("addr-2".to_string(), vec![0, 3]),
                ("addr-1".to_string(), vec![1, 2]),
            ]
        );
    }

    // ── mock cluster ─────────────────────────────────────────────────

    type Store = Arc<StdMutex<StdHashMap<(Vec<u8>, Vec<u8>), Vec<u8>>>>;

    /// Issue #824: the `(ttl, get)` of every `t` a mock node received.
    type TouchLog = Arc<StdMutex<Vec<(Option<u64>, bool)>>>;

    /// A mock node speaking the tagged-mode slice of the protocol the
    /// proxy produces, with knobs for W and slowness.
    struct MockNode {
        addr: String,
        store: Store,
        cleared: Arc<AtomicUsize>,
        flushed: Arc<AtomicUsize>,
        wrong_node_once: Arc<AtomicBool>,
        /// Issue #2308: answers every key of the next `o`/`y` frame `W`, as a
        /// node that no longer owns them refuses its whole share of a batch.
        wrong_frame_once: Arc<AtomicBool>,
        /// Issue #110: drop the connection instead of answering the next
        /// request — simulates a node-side close (idle timeout, crash)
        /// on the shared connection.
        close_once: Arc<AtomicBool>,
        /// Issue #1487: refuses the next request as a node refuses one it will
        /// not run: the untagged `En\n`, then the close (`reject_request`).
        /// Unlike `close_once` the node did answer, so the proxy must read
        /// the refusal as that request's answer, not as a lost reply.
        refuse_once: Arc<AtomicBool>,
        /// Issue #272: applies the next `i` (INCR) request to the store,
        /// then drops the connection instead of sending the `I` reply —
        /// simulates the delta having landed at the primary while the
        /// reply itself was lost (as opposed to `close_once`, which drops
        /// before ever touching the store). Proves a retry after this
        /// must not resend `i` and double-apply the delta.
        close_after_incr_apply_once: Arc<AtomicBool>,
        /// Issue #497: the pipelined cousin of `close_after_incr_apply_once`
        /// — applies the next N `i` requests to the store *without*
        /// replying to any of them, then drops the connection after the
        /// Nth. With N=2 both deltas are on the wire (and applied) when
        /// the proxy's shared connection poisons on the first missing
        /// reply; proves the second one is not replayed on the redial.
        close_after_incr_applies: Arc<AtomicUsize>,
        /// Issue #293: same idea as `close_after_incr_apply_once`, but
        /// for the next `k` (CAS set) request — applies it to the store,
        /// then drops the connection instead of sending the `S`/`N`
        /// reply. Proves a retry after this must not resend `k` and
        /// re-evaluate (and possibly re-satisfy) the condition.
        close_after_cas_set_apply_once: Arc<AtomicBool>,
        /// Issue #293: same idea, for the next `x` (CAS delete) request.
        close_after_cas_delete_apply_once: Arc<AtomicBool>,
        /// Issue #824: the `(ttl, get)` of every `t` this node received, in
        /// arrival order — shows which legs were sent `G` and which TTL.
        touches: TouchLog,
        /// Issue #1486: how many pairs each `o` frame this node received
        /// carried, in arrival order — a key sent twice in one frame shows.
        multi_set_sizes: Arc<StdMutex<Vec<usize>>>,
        /// Issue #824: applies the next `t` that finds its key (a touch
        /// changes nothing the mock stores), then drops the connection
        /// instead of replying — the reply lost after the node executed
        /// it. A touch is idempotent, so the proxy must re-send it.
        close_after_touch_apply_once: Arc<AtomicBool>,
        /// Applies the next `D`/`d` to the store, then drops the connection
        /// instead of replying: the delete took effect at the node and its
        /// answer was lost. The proxy re-sends it, and the second attempt
        /// finds nothing to delete.
        close_after_delete_apply_once: Arc<AtomicBool>,
        /// The markers (`"W"`, `"E"`) the next `t` frames are refused with,
        /// one per frame in order, before any is applied — a stale ring
        /// that is still stale after a refresh, or a node that refuses the
        /// frame. `"W"` is answered `W <tag>`; `"E"` as a node does, the
        /// untagged `En` and then the close. Nothing is logged in
        /// `touches` or expired.
        refuse_touches: Arc<StdMutex<std::collections::VecDeque<&'static str>>>,
        get_delay: Arc<StdMutex<Duration>>,
        auth_count: Arc<AtomicUsize>,
        /// Issue #110: set when a request was already buffered before
        /// the previous one was answered — only a genuinely pipelined
        /// sender (not #109's serial write-then-await loop) produces it.
        saw_pipelined: Arc<AtomicBool>,
        /// Issue #129: how many `i` frames this node actually received —
        /// proves a replica never gets the increment replayed on it (see
        /// `an_incr_results_fan_out_never_replays_the_increment_on_a_replica`),
        /// only the primary does.
        incrs: Arc<AtomicUsize>,
        /// Issue #141: how many `k`/`x` frames this node actually
        /// received — same "only the primary does" proof as `incrs`, for
        /// compare-and-set (see
        /// `a_cas_results_fan_out_never_replays_the_operation_on_a_replica`).
        cas_sets: Arc<AtomicUsize>,
        cas_deletes: Arc<AtomicUsize>,
        /// How many `D`/`d` frames this node received, including one it
        /// answered `W` — shows when a replica got its leg, and how often.
        deletes: Arc<AtomicUsize>,
        /// The TTL field (if any) of every `S`/`s` this node received, in
        /// arrival order — shows which TTL a fanned-out result carried.
        set_ttls: Arc<StdMutex<Vec<Option<u64>>>>,
        /// The remaining TTL (seconds) an `I` reply carries; 0 = none.
        incr_reply_ttl: Arc<std::sync::atomic::AtomicU64>,
        /// Issue #514: how many keep-alive probes (`G` on `KEEPALIVE_KEY`)
        /// this node received — proves the proxy pings an idle shared
        /// connection on its own, with no client traffic to carry an
        /// SDK's keep-alive through.
        keepalives: Arc<AtomicUsize>,
        /// Issue #514: when set, a connection with no frame for this long
        /// is closed — the real node's `IDLE_TIMEOUT`, shrunk.
        close_when_idle_for: Arc<StdMutex<Option<Duration>>>,
        /// Closes the connection being served the moment it is notified,
        /// with no frame from the proxy involved — a node restarting or
        /// scaled in while the shared connection sits idle.
        close_now: Arc<tokio::sync::Notify>,
        /// Issue #1659: while set, an `i` is applied to the store but its
        /// reply is held back — the primary being slow to answer an
        /// increment, which keeps the result off the replicas.
        hold_incr_reply: Arc<AtomicBool>,
        /// Issue #2341: how long an `S`/`k` refused by `wrong_node_once`
        /// waits before its `W` goes out — a replica slow to refuse, so a
        /// request pipelined behind the write is dispatched first.
        wrong_node_delay: Arc<StdMutex<Duration>>,
        /// Issue #1659: how many `G`/`g` frames (other than keep-alive
        /// probes) this node received.
        gets: Arc<AtomicUsize>,
    }

    impl MockNode {
        async fn start() -> MockNode {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let node = MockNode {
                addr,
                store: Arc::new(StdMutex::new(StdHashMap::new())),
                cleared: Arc::new(AtomicUsize::new(0)),
                flushed: Arc::new(AtomicUsize::new(0)),
                wrong_node_once: Arc::new(AtomicBool::new(false)),
                wrong_frame_once: Arc::new(AtomicBool::new(false)),
                close_once: Arc::new(AtomicBool::new(false)),
                refuse_once: Arc::new(AtomicBool::new(false)),
                close_after_incr_apply_once: Arc::new(AtomicBool::new(false)),
                close_after_incr_applies: Arc::new(AtomicUsize::new(0)),
                close_after_cas_set_apply_once: Arc::new(AtomicBool::new(false)),
                close_after_cas_delete_apply_once: Arc::new(AtomicBool::new(false)),
                touches: Arc::new(StdMutex::new(Vec::new())),
                multi_set_sizes: Arc::new(StdMutex::new(Vec::new())),
                close_after_touch_apply_once: Arc::new(AtomicBool::new(false)),
                close_after_delete_apply_once: Arc::new(AtomicBool::new(false)),
                refuse_touches: Arc::new(StdMutex::new(std::collections::VecDeque::new())),
                get_delay: Arc::new(StdMutex::new(Duration::ZERO)),
                auth_count: Arc::new(AtomicUsize::new(0)),
                saw_pipelined: Arc::new(AtomicBool::new(false)),
                incrs: Arc::new(AtomicUsize::new(0)),
                cas_sets: Arc::new(AtomicUsize::new(0)),
                cas_deletes: Arc::new(AtomicUsize::new(0)),
                deletes: Arc::new(AtomicUsize::new(0)),
                set_ttls: Arc::new(StdMutex::new(Vec::new())),
                incr_reply_ttl: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                keepalives: Arc::new(AtomicUsize::new(0)),
                close_when_idle_for: Arc::new(StdMutex::new(None)),
                close_now: Arc::new(tokio::sync::Notify::new()),
                hold_incr_reply: Arc::new(AtomicBool::new(false)),
                wrong_node_delay: Arc::new(StdMutex::new(Duration::ZERO)),
                gets: Arc::new(AtomicUsize::new(0)),
            };
            let addr = node.addr.clone();
            let store = Arc::clone(&node.store);
            let cleared = Arc::clone(&node.cleared);
            let flushed = Arc::clone(&node.flushed);
            let wrong_once = Arc::clone(&node.wrong_node_once);
            let wrong_frame = Arc::clone(&node.wrong_frame_once);
            let close_once = Arc::clone(&node.close_once);
            let refuse_once = Arc::clone(&node.refuse_once);
            let close_after_incr_apply_once = Arc::clone(&node.close_after_incr_apply_once);
            let close_after_incr_applies = Arc::clone(&node.close_after_incr_applies);
            let close_after_cas_set_apply_once = Arc::clone(&node.close_after_cas_set_apply_once);
            let close_after_cas_delete_apply_once =
                Arc::clone(&node.close_after_cas_delete_apply_once);
            let touches = Arc::clone(&node.touches);
            let multi_set_sizes = Arc::clone(&node.multi_set_sizes);
            let close_after_touch_apply_once = Arc::clone(&node.close_after_touch_apply_once);
            let close_after_delete_apply_once = Arc::clone(&node.close_after_delete_apply_once);
            let refuse_touches = Arc::clone(&node.refuse_touches);
            let delay = Arc::clone(&node.get_delay);
            let auth_count = Arc::clone(&node.auth_count);
            let saw_pipelined = Arc::clone(&node.saw_pipelined);
            let incrs = Arc::clone(&node.incrs);
            let cas_sets = Arc::clone(&node.cas_sets);
            let cas_deletes = Arc::clone(&node.cas_deletes);
            let deletes = Arc::clone(&node.deletes);
            let set_ttls = Arc::clone(&node.set_ttls);
            let incr_reply_ttl = Arc::clone(&node.incr_reply_ttl);
            let keepalives = Arc::clone(&node.keepalives);
            let close_when_idle_for = Arc::clone(&node.close_when_idle_for);
            let close_now = Arc::clone(&node.close_now);
            let hold_incr_reply = Arc::clone(&node.hold_incr_reply);
            let wrong_node_delay = Arc::clone(&node.wrong_node_delay);
            let gets = Arc::clone(&node.gets);
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    tokio::spawn(serve_mock_node(
                        stream,
                        MockNodeState {
                            addr: addr.clone(),
                            store: Arc::clone(&store),
                            cleared: Arc::clone(&cleared),
                            flushed: Arc::clone(&flushed),
                            wrong_once: Arc::clone(&wrong_once),
                            wrong_frame_once: Arc::clone(&wrong_frame),
                            close_once: Arc::clone(&close_once),
                            refuse_once: Arc::clone(&refuse_once),
                            close_after_incr_apply_once: Arc::clone(&close_after_incr_apply_once),
                            close_after_incr_applies: Arc::clone(&close_after_incr_applies),
                            close_after_cas_set_apply_once: Arc::clone(
                                &close_after_cas_set_apply_once,
                            ),
                            close_after_cas_delete_apply_once: Arc::clone(
                                &close_after_cas_delete_apply_once,
                            ),
                            touches: Arc::clone(&touches),
                            multi_set_sizes: Arc::clone(&multi_set_sizes),
                            close_after_touch_apply_once: Arc::clone(&close_after_touch_apply_once),
                            close_after_delete_apply_once: Arc::clone(
                                &close_after_delete_apply_once,
                            ),
                            refuse_touches: Arc::clone(&refuse_touches),
                            delay: Arc::clone(&delay),
                            auth_count: Arc::clone(&auth_count),
                            saw_pipelined: Arc::clone(&saw_pipelined),
                            incrs: Arc::clone(&incrs),
                            cas_sets: Arc::clone(&cas_sets),
                            cas_deletes: Arc::clone(&cas_deletes),
                            deletes: Arc::clone(&deletes),
                            set_ttls: Arc::clone(&set_ttls),
                            incr_reply_ttl: Arc::clone(&incr_reply_ttl),
                            keepalives: Arc::clone(&keepalives),
                            close_when_idle_for: Arc::clone(&close_when_idle_for),
                            close_now: Arc::clone(&close_now),
                            hold_incr_reply: Arc::clone(&hold_incr_reply),
                            wrong_node_delay: Arc::clone(&wrong_node_delay),
                            gets: Arc::clone(&gets),
                        },
                    ));
                }
            });
            node
        }

        fn incrs(&self) -> usize {
            self.incrs.load(Ordering::SeqCst)
        }

        fn gets(&self) -> usize {
            self.gets.load(Ordering::SeqCst)
        }

        fn cas_sets(&self) -> usize {
            self.cas_sets.load(Ordering::SeqCst)
        }

        fn cas_deletes(&self) -> usize {
            self.cas_deletes.load(Ordering::SeqCst)
        }

        fn deletes(&self) -> usize {
            self.deletes.load(Ordering::SeqCst)
        }

        fn set_ttls(&self) -> Vec<Option<u64>> {
            self.set_ttls.lock().unwrap().clone()
        }

        fn touches(&self) -> Vec<(Option<u64>, bool)> {
            self.touches.lock().unwrap().clone()
        }

        fn multi_set_sizes(&self) -> Vec<usize> {
            self.multi_set_sizes.lock().unwrap().clone()
        }

        fn entry(&self, namespace: &[u8], key: &[u8]) -> Option<Vec<u8>> {
            self.store
                .lock()
                .unwrap()
                .get(&(namespace.to_vec(), key.to_vec()))
                .cloned()
        }

        fn len(&self) -> usize {
            self.store.lock().unwrap().len()
        }
    }

    struct MockNodeState {
        addr: String,
        store: Store,
        cleared: Arc<AtomicUsize>,
        flushed: Arc<AtomicUsize>,
        wrong_once: Arc<AtomicBool>,
        wrong_frame_once: Arc<AtomicBool>,
        close_once: Arc<AtomicBool>,
        refuse_once: Arc<AtomicBool>,
        close_after_incr_apply_once: Arc<AtomicBool>,
        close_after_incr_applies: Arc<AtomicUsize>,
        close_after_cas_set_apply_once: Arc<AtomicBool>,
        close_after_cas_delete_apply_once: Arc<AtomicBool>,
        /// Issue #824: the `(ttl, get)` of every `t` this node received, in
        /// arrival order — shows which legs were sent `G` and which TTL.
        touches: TouchLog,
        multi_set_sizes: Arc<StdMutex<Vec<usize>>>,
        /// Issue #824: applies the next `t` that finds its key (a touch
        /// changes nothing the mock stores), then drops the connection
        /// instead of replying — the reply lost after the node executed
        /// it. A touch is idempotent, so the proxy must re-send it.
        close_after_touch_apply_once: Arc<AtomicBool>,
        close_after_delete_apply_once: Arc<AtomicBool>,
        refuse_touches: Arc<StdMutex<std::collections::VecDeque<&'static str>>>,
        delay: Arc<StdMutex<Duration>>,
        auth_count: Arc<AtomicUsize>,
        saw_pipelined: Arc<AtomicBool>,
        incrs: Arc<AtomicUsize>,
        cas_sets: Arc<AtomicUsize>,
        cas_deletes: Arc<AtomicUsize>,
        deletes: Arc<AtomicUsize>,
        set_ttls: Arc<StdMutex<Vec<Option<u64>>>>,
        incr_reply_ttl: Arc<std::sync::atomic::AtomicU64>,
        keepalives: Arc<AtomicUsize>,
        close_when_idle_for: Arc<StdMutex<Option<Duration>>>,
        close_now: Arc<tokio::sync::Notify>,
        hold_incr_reply: Arc<AtomicBool>,
        wrong_node_delay: Arc<StdMutex<Duration>>,
        gets: Arc<AtomicUsize>,
    }

    /// Issue #141: same content-digest algorithm as the real node's
    /// `crate::cache::content_digest` — SHA-256 truncated to the first 16
    /// bytes, lowercase hex. An independent reimplementation for this
    /// mock, same "no shared modules" policy as the rest of this binary.
    fn mock_content_digest(value: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        let hash = Sha256::digest(value);
        hash[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// The node's own `MAX_MULTI_NAMESPACE_KEY_BYTES`, written out so that the
    /// mock enforces it whatever the proxy's mirror of it says.
    const NODE_MULTI_NAMESPACE_KEY_BYTES: usize = 64 * 1024 * 1024;

    /// What a real node does with an `o` or `y` whose namespace length times
    /// its key count is over `NODE_MULTI_NAMESPACE_KEY_BYTES`: the untagged
    /// `En\n` and the close, whatever else is queued behind the frame on the
    /// connection. The mock's `get_delay` (if set) passes first, so a test
    /// can put other clients' requests on the connection before the close.
    async fn refuse_over_the_namespace_bound(
        stream: &mut TcpStream,
        delay: &Arc<StdMutex<Duration>>,
    ) -> io::Result<()> {
        let pause = *delay.lock().unwrap();
        if !pause.is_zero() {
            sleep(pause).await;
        }
        stream.write_all(b"En\n").await?;
        stream.shutdown().await
    }

    async fn serve_mock_node(mut stream: TcpStream, state: MockNodeState) {
        let MockNodeState {
            addr,
            store,
            cleared,
            flushed,
            wrong_once,
            wrong_frame_once,
            close_once,
            refuse_once,
            close_after_incr_apply_once,
            close_after_incr_applies,
            close_after_cas_set_apply_once,
            close_after_cas_delete_apply_once,
            touches,
            multi_set_sizes,
            close_after_touch_apply_once,
            close_after_delete_apply_once,
            refuse_touches,
            delay,
            auth_count,
            saw_pipelined,
            incrs,
            cas_sets,
            cas_deletes,
            deletes,
            set_ttls,
            incr_reply_ttl,
            keepalives,
            close_when_idle_for,
            close_now,
            hold_incr_reply,
            wrong_node_delay,
            gets,
        } = state;
        let mut buf = BytesMut::new();
        let result: io::Result<()> = async {
            // Issue #1659: `I` replies held back by `hold_incr_reply`.
            let mut held_replies: Vec<u8> = Vec::new();
            loop {
                let idle_limit = *close_when_idle_for.lock().unwrap();
                let line = tokio::select! {
                    line = async {
                        match idle_limit {
                            Some(limit) => match timeout(limit, read_line(&mut stream, &mut buf)).await {
                                Ok(line) => line.map(Some),
                                // Issue #514: the real node's idle timeout —
                                // nothing arrived in time, close the connection.
                                Err(_) => Ok(None),
                            },
                            None => read_line(&mut stream, &mut buf).await.map(Some),
                        }
                    } => match line? {
                        Some(line) => line,
                        None => return Ok(()),
                    },
                    // A close with nothing from the proxy involved.
                    () = close_now.notified() => return Ok(()),
                    // Issue #1659: the hold on `i` replies was lifted.
                    () = async {
                        while hold_incr_reply.load(Ordering::SeqCst) {
                            sleep(Duration::from_millis(5)).await;
                        }
                    }, if !held_replies.is_empty() => {
                        stream.write_all(&held_replies).await?;
                        held_replies.clear();
                        continue;
                    }
                };
                let mut parts = line.split(' ');
                let command = parts.next().unwrap_or_default().to_string();
                if command != "A" && close_once.swap(false, Ordering::SeqCst) {
                    // Simulated node-side drop: no reply, connection gone.
                    return Ok(());
                }
                if command != "A" && refuse_once.swap(false, Ordering::SeqCst) {
                    // As `reject_oversized_request` does: reply, half-close,
                    // read what is still arriving, then drop the socket.
                    stream.write_all(b"En\n").await?;
                    stream.shutdown().await?;
                    let drain = async {
                        let mut sink = [0_u8; 1024];
                        while !matches!(stream.read(&mut sink).await, Ok(0) | Err(_)) {}
                    };
                    let _ = timeout(Duration::from_secs(1), drain).await;
                    return Ok(());
                }
                let fields: Vec<String> = parts.map(str::to_string).collect();
                // The proxy always negotiates tagged mode: every
                // non-A request's last field is the tag.
                let tag = |fields: &[String]| fields.last().cloned().unwrap_or_default();

                match command.as_str() {
                    "A" => {
                        let length: usize = fields[0].parse().unwrap();
                        read_exact_into(&mut stream, &mut buf, length).await?;
                        let _ = buf.split_to(length);
                        auth_count.fetch_add(1, Ordering::SeqCst);
                        stream.write_all(b"OnT\n").await?;
                    }
                    "G" | "g" => {
                        let (namespace, key) = if command == "g" {
                            let ns_length: usize = fields[0].parse().unwrap();
                            let key_length: usize = fields[1].parse().unwrap();
                            read_exact_into(&mut stream, &mut buf, ns_length + key_length).await?;
                            let body = buf.split_to(ns_length + key_length);
                            (body[..ns_length].to_vec(), body[ns_length..].to_vec())
                        } else {
                            let key_length: usize = fields[0].parse().unwrap();
                            read_exact_into(&mut stream, &mut buf, key_length).await?;
                            (Vec::new(), buf.split_to(key_length).to_vec())
                        };
                        if key == KEEPALIVE_KEY {
                            keepalives.fetch_add(1, Ordering::SeqCst);
                        } else {
                            gets.fetch_add(1, Ordering::SeqCst);
                        }
                        let pause = *delay.lock().unwrap();
                        if !pause.is_zero() {
                            sleep(pause).await;
                        }
                        // Issue #110: bytes already buffered while this
                        // request was still unanswered = the sender
                        // pipelines rather than awaiting each reply.
                        if !buf.is_empty() {
                            saw_pipelined.store(true, Ordering::SeqCst);
                        }
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        let stored = store.lock().unwrap().get(&(namespace, key)).cloned();
                        match stored {
                            Some(value) => {
                                stream
                                    .write_all(
                                        format!("V {} {}\n", value.len(), tag(&fields)).as_bytes(),
                                    )
                                    .await?;
                                stream.write_all(&value).await?;
                            }
                            None => {
                                stream
                                    .write_all(format!("N {}\n", tag(&fields)).as_bytes())
                                    .await?;
                            }
                        }
                    }
                    // Issue #128 measurement prototype: mirrors the real
                    // node's `m`/`M` — see `Command::MultiGet` (src/
                    // command.rs) for the frame grammar this reimplements.
                    "m" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let count: usize = fields[1].parse().unwrap();
                        let key_lengths: Vec<usize> = fields[2..2 + count]
                            .iter()
                            .map(|field| field.parse().unwrap())
                            .collect();
                        let total: usize = ns_length + key_lengths.iter().sum::<usize>();
                        read_exact_into(&mut stream, &mut buf, total).await?;
                        let body = buf.split_to(total);
                        let namespace = body[..ns_length].to_vec();
                        let mut cursor = ns_length;
                        let keys: Vec<Vec<u8>> = key_lengths
                            .iter()
                            .map(|&length| {
                                let key = body[cursor..cursor + length].to_vec();
                                cursor += length;
                                key
                            })
                            .collect();

                        let values: Vec<Option<Vec<u8>>> = {
                            let store = store.lock().unwrap();
                            keys.iter()
                                .map(|key| store.get(&(namespace.clone(), key.clone())).cloned())
                                .collect()
                        };
                        let pause = *delay.lock().unwrap();
                        if !pause.is_zero() {
                            sleep(pause).await;
                        }

                        // Issue #150: simulates the real node's own
                        // per-key wrong-node check catching a stale
                        // slice of an otherwise-valid roster — the
                        // proxy's `retry_multi_get` path only ever sees
                        // this shape (a `W` token inside a well-formed
                        // `M` roster), never a whole-frame `W`.
                        let first_wrong = wrong_once.swap(false, Ordering::SeqCst);

                        let mut header = format!("M {count}");
                        for (index, value) in values.iter().enumerate() {
                            if first_wrong && index == 0 {
                                header.push_str(" W");
                                continue;
                            }
                            match value {
                                Some(value) => header.push_str(&format!(" {}", value.len())),
                                None => header.push_str(" -"),
                            }
                        }
                        header.push_str(&format!(" {}\n", tag(&fields)));
                        stream.write_all(header.as_bytes()).await?;
                        for (index, value) in values.into_iter().enumerate() {
                            if first_wrong && index == 0 {
                                continue;
                            }
                            if let Some(value) = value {
                                stream.write_all(&value).await?;
                            }
                        }
                    }
                    // Issue #150: mirrors the real node's own `o`/`O` —
                    // see `Command::MultiSet` (src/command.rs). No TTL
                    // fidelity, same as this mock's `S`/`s` arm.
                    "o" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let count: usize = fields[1].parse().unwrap();
                        multi_set_sizes.lock().unwrap().push(count);
                        if ns_length.saturating_mul(count) > NODE_MULTI_NAMESPACE_KEY_BYTES {
                            refuse_over_the_namespace_bound(&mut stream, &delay).await?;
                            return Ok(());
                        }
                        let mut pairs = Vec::with_capacity(count);
                        for pair in 0..count {
                            let key_length: usize = fields[2 + pair * 2].parse().unwrap();
                            let value_length: usize = fields[3 + pair * 2].parse().unwrap();
                            pairs.push((key_length, value_length));
                        }
                        let total: usize =
                            ns_length + pairs.iter().map(|(k, v)| k + v).sum::<usize>();
                        read_exact_into(&mut stream, &mut buf, total).await?;
                        let body = buf.split_to(total);
                        let namespace = body[..ns_length].to_vec();
                        let mut cursor = ns_length;
                        let mut entries = Vec::with_capacity(count);
                        for (key_length, value_length) in pairs {
                            let key = body[cursor..cursor + key_length].to_vec();
                            cursor += key_length;
                            let value = body[cursor..cursor + value_length].to_vec();
                            cursor += value_length;
                            entries.push((key, value));
                        }

                        // Same per-key wrong-node simulation as the "m"
                        // arm above.
                        let first_wrong = wrong_once.swap(false, Ordering::SeqCst);
                        let all_wrong = wrong_frame_once.swap(false, Ordering::SeqCst);

                        let mut header = format!("O {count}");
                        for (index, (key, value)) in entries.into_iter().enumerate() {
                            if (first_wrong && index == 0) || all_wrong {
                                header.push_str(" W");
                                continue;
                            }
                            store
                                .lock()
                                .unwrap()
                                .insert((namespace.clone(), key), value);
                            header.push_str(" S");
                        }
                        header.push_str(&format!(" {}\n", tag(&fields)));
                        stream.write_all(header.as_bytes()).await?;
                    }
                    "S" | "s" => {
                        let offset = if command == "s" { 1 } else { 0 };
                        let ns_length: usize = if command == "s" {
                            fields[0].parse().unwrap()
                        } else {
                            0
                        };
                        let key_length: usize = fields[offset].parse().unwrap();
                        let value_length: usize = fields[offset + 1].parse().unwrap();
                        let total = ns_length + key_length + value_length;
                        read_exact_into(&mut stream, &mut buf, total).await?;
                        let body = buf.split_to(total);
                        let namespace = body[..ns_length].to_vec();
                        let key = body[ns_length..ns_length + key_length].to_vec();
                        let value = body[ns_length + key_length..].to_vec();
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            let pause = *wrong_node_delay.lock().unwrap();
                            if !pause.is_zero() {
                                sleep(pause).await;
                            }
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        // Fields: lengths, an optional TTL, then the tag (the
                        // proxy always tags, as everywhere in this mock).
                        let has_ttl = fields.len() == offset + 4;
                        let ttl = has_ttl.then(|| fields[offset + 2].parse().unwrap());
                        set_ttls.lock().unwrap().push(ttl);
                        store.lock().unwrap().insert((namespace, key), value);
                        stream
                            .write_all(format!("S {}\n", tag(&fields)).as_bytes())
                            .await?;
                    }
                    // Issue #129: no TTL fidelity, same as this mock's
                    // `S`/`s` arm above (which already ignores any TTL
                    // field) — the mock store has no TTL concept at all.
                    "i" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let key_length: usize = fields[1].parse().unwrap();
                        let delta: i64 = fields[2].parse().unwrap();
                        read_exact_into(&mut stream, &mut buf, ns_length + key_length).await?;
                        let body = buf.split_to(ns_length + key_length);
                        let namespace = body[..ns_length].to_vec();
                        let key = body[ns_length..].to_vec();
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        incrs.fetch_add(1, Ordering::SeqCst);
                        let current = store
                            .lock()
                            .unwrap()
                            .get(&(namespace.clone(), key.clone()))
                            .cloned();
                        match current {
                            None => {
                                stream
                                    .write_all(format!("N {}\n", tag(&fields)).as_bytes())
                                    .await?;
                            }
                            Some(current) => {
                                let parsed = std::str::from_utf8(&current)
                                    .ok()
                                    .and_then(|text| text.parse::<i64>().ok());
                                match parsed {
                                    None => {
                                        stream
                                            .write_all(format!("T {}\n", tag(&fields)).as_bytes())
                                            .await?;
                                    }
                                    Some(current_value) => {
                                        let new_bytes =
                                            (current_value + delta).to_string().into_bytes();
                                        store
                                            .lock()
                                            .unwrap()
                                            .insert((namespace, key), new_bytes.clone());
                                        // Issue #272: the delta is already
                                        // applied above — closing here
                                        // instead of replying simulates the
                                        // reply being lost after the node
                                        // executed the increment, proving a
                                        // retry must not resend `i`.
                                        if close_after_incr_apply_once.swap(false, Ordering::SeqCst)
                                        {
                                            return Ok(());
                                        }
                                        // Issue #497: applied, but hold the
                                        // reply; drop the connection once the
                                        // Nth pipelined delta has landed too.
                                        let held = close_after_incr_applies.load(Ordering::SeqCst);
                                        if held > 0 {
                                            close_after_incr_applies
                                                .store(held - 1, Ordering::SeqCst);
                                            if held == 1 {
                                                return Ok(());
                                            }
                                            continue;
                                        }
                                        let ttl = incr_reply_ttl.load(Ordering::SeqCst);
                                        let ttl_field = if ttl > 0 {
                                            format!(" {ttl}")
                                        } else {
                                            String::new()
                                        };
                                        let mut reply = format!(
                                            "I {}{ttl_field} {}\n",
                                            new_bytes.len(),
                                            tag(&fields)
                                        )
                                        .into_bytes();
                                        reply.extend_from_slice(&new_bytes);
                                        // Issue #1659: applied, reply held
                                        // back (the node goes on reading
                                        // frames) until the hold is lifted.
                                        if hold_incr_reply.load(Ordering::SeqCst) {
                                            held_replies.extend_from_slice(&reply);
                                        } else {
                                            stream.write_all(&held_replies).await?;
                                            held_replies.clear();
                                            stream.write_all(&reply).await?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    // Issue #141: no TTL fidelity, same as `S`/`s`/`i`
                    // above. `<cond>` is always `fields[3]` regardless of
                    // whether the optional `<ttl>` field follows it — the
                    // proxy always tags, so `fields.last()` is the tag
                    // either way.
                    "k" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let key_length: usize = fields[1].parse().unwrap();
                        let value_length: usize = fields[2].parse().unwrap();
                        let cond = fields[3].clone();
                        read_exact_into(
                            &mut stream,
                            &mut buf,
                            ns_length + key_length + value_length,
                        )
                        .await?;
                        let body = buf.split_to(ns_length + key_length + value_length);
                        let namespace = body[..ns_length].to_vec();
                        let key = body[ns_length..ns_length + key_length].to_vec();
                        let value = body[ns_length + key_length..].to_vec();
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            let pause = *wrong_node_delay.lock().unwrap();
                            if !pause.is_zero() {
                                sleep(pause).await;
                            }
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        cas_sets.fetch_add(1, Ordering::SeqCst);
                        let current = store
                            .lock()
                            .unwrap()
                            .get(&(namespace.clone(), key.clone()))
                            .cloned();
                        let condition_holds = match cond.as_str() {
                            "A" => current.is_none(),
                            "P" => current.is_some(),
                            digest => current
                                .as_deref()
                                .is_some_and(|value| mock_content_digest(value) == digest),
                        };
                        if condition_holds {
                            store.lock().unwrap().insert((namespace, key), value);
                            // Issue #293: the store is already updated
                            // above — closing here instead of replying
                            // simulates the reply being lost after the
                            // node executed the CAS, proving a retry
                            // must not resend `k`.
                            if close_after_cas_set_apply_once.swap(false, Ordering::SeqCst) {
                                return Ok(());
                            }
                            stream
                                .write_all(format!("S {}\n", tag(&fields)).as_bytes())
                                .await?;
                        } else {
                            stream
                                .write_all(format!("N {}\n", tag(&fields)).as_bytes())
                                .await?;
                        }
                    }
                    "x" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let key_length: usize = fields[1].parse().unwrap();
                        let cond = fields[2].clone();
                        read_exact_into(&mut stream, &mut buf, ns_length + key_length).await?;
                        let body = buf.split_to(ns_length + key_length);
                        let namespace = body[..ns_length].to_vec();
                        let key = body[ns_length..].to_vec();
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        cas_deletes.fetch_add(1, Ordering::SeqCst);
                        let current = store
                            .lock()
                            .unwrap()
                            .get(&(namespace.clone(), key.clone()))
                            .cloned();
                        let condition_holds = current
                            .as_deref()
                            .is_some_and(|value| mock_content_digest(value) == cond);
                        if condition_holds {
                            store.lock().unwrap().remove(&(namespace, key));
                            // Issue #293: same "applied, then reply
                            // lost" simulation as the `k` arm above, for
                            // `x`.
                            if close_after_cas_delete_apply_once.swap(false, Ordering::SeqCst) {
                                return Ok(());
                            }
                            stream
                                .write_all(format!("D {}\n", tag(&fields)).as_bytes())
                                .await?;
                        } else {
                            stream
                                .write_all(format!("N {}\n", tag(&fields)).as_bytes())
                                .await?;
                        }
                    }
                    // Issue #824: mirrors the real node's `t` (no TTL fidelity,
                    // like `S`/`s` above). The fields after the two lengths are
                    // `[ttl] [G]` and then the tag, which the proxy always adds.
                    "t" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let key_length: usize = fields[1].parse().unwrap();
                        let tail = &fields[2..fields.len() - 1];
                        let get = tail.last().is_some_and(|field| field == "G");
                        let ttl_fields = if get { &tail[..tail.len() - 1] } else { tail };
                        let ttl: Option<u64> = ttl_fields.first().map(|field| field.parse().unwrap());
                        read_exact_into(&mut stream, &mut buf, ns_length + key_length).await?;
                        let body = buf.split_to(ns_length + key_length);
                        let namespace = body[..ns_length].to_vec();
                        let key = body[ns_length..].to_vec();
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        let refusal = refuse_touches.lock().unwrap().pop_front();
                        if let Some(marker) = refusal {
                            // A real node's `E` is the untagged `En\n` and
                            // then the close (`reject_request`); only `W`
                            // is tagged.
                            if marker == "E" {
                                stream.write_all(b"En\n").await?;
                                return Ok(());
                            }
                            stream
                                .write_all(format!("{marker} {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        touches.lock().unwrap().push((ttl, get));
                        let current = store
                            .lock()
                            .unwrap()
                            .get(&(namespace.clone(), key.clone()))
                            .cloned();
                        // A zero TTL expires the entry at once, as the node does.
                        if ttl == Some(0) && current.is_some() {
                            store.lock().unwrap().remove(&(namespace, key));
                        }
                        // The reply, not the apply, is what waits (issue #1847).
                        let pause = *delay.lock().unwrap();
                        if !pause.is_zero() {
                            sleep(pause).await;
                        }
                        match current {
                            None => {
                                stream
                                    .write_all(format!("N {}\n", tag(&fields)).as_bytes())
                                    .await?;
                            }
                            Some(value) => {
                                if close_after_touch_apply_once.swap(false, Ordering::SeqCst) {
                                    return Ok(());
                                }
                                if get {
                                    let ttl_field =
                                        ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
                                    stream
                                        .write_all(
                                            format!(
                                                "V {}{ttl_field} {}\n",
                                                value.len(),
                                                tag(&fields)
                                            )
                                            .as_bytes(),
                                        )
                                        .await?;
                                    stream.write_all(&value).await?;
                                } else {
                                    stream
                                        .write_all(format!("S {}\n", tag(&fields)).as_bytes())
                                        .await?;
                                }
                            }
                        }
                    }
                    // Issue #871: mirrors the real node's `y`/`Y` (and `M` with
                    // `G`) — no TTL fidelity, like the `t` arm above. Every key
                    // that is not answered `W` is logged as one `(ttl, get)`
                    // entry in `touches`.
                    "y" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        let count: usize = fields[1].parse().unwrap();
                        if ns_length.saturating_mul(count) > NODE_MULTI_NAMESPACE_KEY_BYTES {
                            multi_set_sizes.lock().unwrap().push(count);
                            refuse_over_the_namespace_bound(&mut stream, &delay).await?;
                            return Ok(());
                        }
                        let key_lengths: Vec<usize> = fields[2..2 + count]
                            .iter()
                            .map(|field| field.parse().unwrap())
                            .collect();
                        let tail = &fields[2 + count..fields.len() - 1];
                        let get = tail.last().is_some_and(|field| field == "G");
                        let ttl_fields = if get { &tail[..tail.len() - 1] } else { tail };
                        let ttl: Option<u64> =
                            ttl_fields.first().map(|field| field.parse().unwrap());
                        let total: usize = ns_length + key_lengths.iter().sum::<usize>();
                        read_exact_into(&mut stream, &mut buf, total).await?;
                        let body = buf.split_to(total);
                        let namespace = body[..ns_length].to_vec();
                        let mut cursor = ns_length;
                        let keys: Vec<Vec<u8>> = key_lengths
                            .iter()
                            .map(|&length| {
                                let key = body[cursor..cursor + length].to_vec();
                                cursor += length;
                                key
                            })
                            .collect();

                        // The first key answered `W`, as the `m` arm does.
                        let first_wrong = wrong_once.swap(false, Ordering::SeqCst);
                        let all_wrong = wrong_frame_once.swap(false, Ordering::SeqCst);
                        // `None`: wrong node, `Some(None)`: miss.
                        let mut roster: Vec<Option<Option<Vec<u8>>>> = Vec::new();
                        for (index, key) in keys.into_iter().enumerate() {
                            if (first_wrong && index == 0) || all_wrong {
                                roster.push(None);
                                continue;
                            }
                            touches.lock().unwrap().push((ttl, get));
                            let current = store
                                .lock()
                                .unwrap()
                                .get(&(namespace.clone(), key.clone()))
                                .cloned();
                            // A zero TTL expires the entry at once, as the node does.
                            if ttl == Some(0) && current.is_some() {
                                store.lock().unwrap().remove(&(namespace.clone(), key));
                            }
                            roster.push(Some(current));
                        }

                        // Issue #966: as the `t` arm, the node may apply the
                        // batch and drop the connection before answering.
                        if roster.iter().any(|entry| matches!(entry, Some(Some(_))))
                            && close_after_touch_apply_once.swap(false, Ordering::SeqCst)
                        {
                            return Ok(());
                        }

                        let pause = *delay.lock().unwrap();
                        if !pause.is_zero() {
                            sleep(pause).await;
                        }

                        let mut header = format!("{} {count}", if get { "M" } else { "Y" });
                        for entry in &roster {
                            match (entry, get) {
                                (None, _) => header.push_str(" W"),
                                (Some(None), true) => header.push_str(" -"),
                                (Some(None), false) => header.push_str(" N"),
                                (Some(Some(value)), true) => {
                                    header.push_str(&format!(" {}", value.len()))
                                }
                                (Some(Some(_)), false) => header.push_str(" S"),
                            }
                        }
                        header.push_str(&format!(" {}\n", tag(&fields)));
                        stream.write_all(header.as_bytes()).await?;
                        if get {
                            for value in roster.into_iter().flatten().flatten() {
                                stream.write_all(&value).await?;
                            }
                        }
                    }
                    "D" | "d" => {
                        let (namespace, key) = if command == "d" {
                            let ns_length: usize = fields[0].parse().unwrap();
                            let key_length: usize = fields[1].parse().unwrap();
                            read_exact_into(&mut stream, &mut buf, ns_length + key_length).await?;
                            let body = buf.split_to(ns_length + key_length);
                            (body[..ns_length].to_vec(), body[ns_length..].to_vec())
                        } else {
                            let key_length: usize = fields[0].parse().unwrap();
                            read_exact_into(&mut stream, &mut buf, key_length).await?;
                            (Vec::new(), buf.split_to(key_length).to_vec())
                        };
                        deletes.fetch_add(1, Ordering::SeqCst);
                        if wrong_once.swap(false, Ordering::SeqCst) {
                            stream
                                .write_all(format!("W {}\n", tag(&fields)).as_bytes())
                                .await?;
                            continue;
                        }
                        let existed = store.lock().unwrap().remove(&(namespace, key)).is_some();
                        if close_after_delete_apply_once.swap(false, Ordering::SeqCst) {
                            return Ok(());
                        }
                        // The reply, not the apply, is what waits, as for `t`.
                        let pause = *delay.lock().unwrap();
                        if !pause.is_zero() {
                            sleep(pause).await;
                        }
                        let marker = if existed { "D" } else { "N" };
                        stream
                            .write_all(format!("{marker} {}\n", tag(&fields)).as_bytes())
                            .await?;
                    }
                    "c" => {
                        let ns_length: usize = fields[0].parse().unwrap();
                        read_exact_into(&mut stream, &mut buf, ns_length).await?;
                        let namespace = buf.split_to(ns_length).to_vec();
                        store
                            .lock()
                            .unwrap()
                            .retain(|(entry_ns, _), _| *entry_ns != namespace);
                        cleared.fetch_add(1, Ordering::SeqCst);
                        stream
                            .write_all(format!("C {}\n", tag(&fields)).as_bytes())
                            .await?;
                    }
                    "F" => {
                        store.lock().unwrap().clear();
                        flushed.fetch_add(1, Ordering::SeqCst);
                        stream
                            .write_all(format!("C {}\n", tag(&fields)).as_bytes())
                            .await?;
                    }
                    other => panic!("mock node got unexpected command {other:?}"),
                }
                if command != "A"
                    && let Some(key) = observed_key()
                {
                    record(Observed::Applied {
                        node: addr.clone(),
                        command,
                        holds: store.lock().unwrap().get(&(Vec::new(), key)).cloned(),
                    });
                }
            }
        }
        .await;
        let _ = result;
    }

    /// A mock discovery answering `L` with a fixed roster, accepting
    /// `Y` announces, and recording `Z` deregistrations (issue #124).
    async fn start_mock_discovery_recording(
        roster: Vec<(String, String)>,
        replication: usize,
    ) -> (String, Arc<StdMutex<Vec<String>>>) {
        let discovery = start_mock_discovery_handle(roster, replication).await;
        (discovery.addr, discovery.deregistered)
    }

    /// A mock discovery with its observation points exposed: how many `L`
    /// roster fetches it has answered, and the live roster (replace its
    /// contents to change what the next fetch returns).
    struct MockDiscoveryHandle {
        addr: String,
        deregistered: Arc<StdMutex<Vec<String>>>,
        roster_fetches: Arc<AtomicUsize>,
        /// How many `Y` announces it has answered.
        announces: Arc<AtomicUsize>,
        roster: Arc<StdMutex<Vec<(String, String)>>>,
    }

    async fn start_mock_discovery_handle(
        roster: Vec<(String, String)>,
        replication: usize,
    ) -> MockDiscoveryHandle {
        let live_roster = Arc::new(StdMutex::new(roster));
        let roster_cell = Arc::clone(&live_roster);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let deregistered: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let record = Arc::clone(&deregistered);
        let roster_fetches = Arc::new(AtomicUsize::new(0));
        let fetch_counter = Arc::clone(&roster_fetches);
        let announces = Arc::new(AtomicUsize::new(0));
        let announce_counter = Arc::clone(&announces);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let roster_cell = Arc::clone(&roster_cell);
                let record = Arc::clone(&record);
                let fetch_counter = Arc::clone(&fetch_counter);
                let announce_counter = Arc::clone(&announce_counter);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    loop {
                        let Ok(line) = read_line(&mut stream, &mut buf).await else {
                            return;
                        };
                        let mut parts = line.split(' ');
                        let command = parts.next().unwrap_or_default().to_string();
                        let lengths: Vec<usize> = parts
                            .map(|field| field.parse().unwrap_or_default())
                            .collect();
                        match command.as_str() {
                            "A" => {
                                if read_exact_into(&mut stream, &mut buf, lengths[0])
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                                let _ = buf.split_to(lengths[0]);
                                let _ = stream.write_all(b"Od\n").await;
                            }
                            "L" => {
                                fetch_counter.fetch_add(1, Ordering::SeqCst);
                                let roster = roster_cell.lock().unwrap().clone();
                                let mut response =
                                    format!("N {} {replication}\n", roster.len()).into_bytes();
                                for (name, addr) in &roster {
                                    response.extend_from_slice(
                                        format!("{} {}\n{name}{addr}\n", name.len(), addr.len())
                                            .as_bytes(),
                                    );
                                }
                                if stream.write_all(&response).await.is_err() {
                                    return;
                                }
                            }
                            // `Y <name-len> <port> <token-len>`: consume
                            // name+token, ack.
                            "Y" => {
                                let body = lengths[0] + lengths[2];
                                if read_exact_into(&mut stream, &mut buf, body).await.is_err() {
                                    return;
                                }
                                let _ = buf.split_to(body);
                                announce_counter.fetch_add(1, Ordering::SeqCst);
                                let _ = stream.write_all(b"R\n").await;
                            }
                            // `Z <name-len> <token-len>`: record the name.
                            "Z" => {
                                let body = lengths[0] + lengths[1];
                                if read_exact_into(&mut stream, &mut buf, body).await.is_err() {
                                    return;
                                }
                                let body = buf.split_to(body);
                                record.lock().unwrap().push(
                                    String::from_utf8_lossy(&body[..lengths[0]]).into_owned(),
                                );
                                let _ = stream.write_all(b"R\n").await;
                            }
                            other => panic!("mock discovery got {other:?}"),
                        }
                    }
                });
            }
        });
        MockDiscoveryHandle {
            addr,
            deregistered,
            roster_fetches,
            announces,
            roster: live_roster,
        }
    }

    async fn start_mock_discovery(roster: Vec<(String, String)>, replication: usize) -> String {
        start_mock_discovery_recording(roster, replication).await.0
    }

    /// Boots a proxy over the given roster; returns its address and the
    /// drain trigger (issue #124 tests).
    async fn start_proxy_with_drain(
        discovery_addr: &str,
        secret: Option<&str>,
        max_connections: usize,
        announce: Option<ProxyIdentity>,
    ) -> (String, watch::Sender<bool>, Arc<ProxyContext>) {
        start_proxy_full(
            discovery_addr,
            secret,
            test_limits(max_connections),
            announce,
            Arc::new(SharedBackends::new()),
        )
        .await
    }

    /// Issue #520: a proxy with an explicit per-IP cap, for the tests
    /// that exercise it independently of the global total.
    async fn start_proxy_with_limits(discovery_addr: &str, limits: ConnectionLimits) -> String {
        start_proxy_full(
            discovery_addr,
            None,
            limits,
            None,
            Arc::new(SharedBackends::new()),
        )
        .await
        .0
    }

    /// Issue #514: `start_proxy`, on a caller-built `SharedBackends` —
    /// for the keep-alive tests, which need an interval short enough to
    /// observe without slowing every other test's backend connections.
    async fn start_proxy_with_backends(
        discovery_addr: &str,
        backends: Arc<SharedBackends>,
    ) -> (String, Arc<ProxyContext>) {
        let (addr, _drain, context) =
            start_proxy_full(discovery_addr, None, test_limits(64), None, backends).await;
        (addr, context)
    }

    /// The production default resolution for a test-sized total: the
    /// per-IP cap follows the total down, so a `max_connections` of 1
    /// still admits that one connection from localhost.
    fn test_limits(max_connections: usize) -> ConnectionLimits {
        ConnectionLimits {
            max_connections,
            max_connections_per_ip: DEFAULT_MAX_CONNECTIONS_PER_IP.min(max_connections),
            max_in_flight_bytes: DEFAULT_MAX_IN_FLIGHT_BYTES,
            max_in_flight_bytes_per_ip: ip_in_flight_share(DEFAULT_MAX_IN_FLIGHT_BYTES),
            admission_wait: ADMISSION_WAIT,
        }
    }

    /// Default-sized budgets for a test that drives `handle_client` on a
    /// socket pair of its own.
    fn standalone_budgets() -> ClientBudgets {
        InFlightAdmission::new(&test_limits(8)).for_connection(std::net::Ipv4Addr::LOCALHOST.into())
    }

    async fn start_proxy_full(
        discovery_addr: &str,
        secret: Option<&str>,
        limits: ConnectionLimits,
        announce: Option<ProxyIdentity>,
        backends: Arc<SharedBackends>,
    ) -> (String, watch::Sender<bool>, Arc<ProxyContext>) {
        let (addr, drain, context, _, _) =
            start_proxy_observed(discovery_addr, secret, limits, announce, backends).await;
        (addr, drain, context)
    }

    /// `start_proxy_full`, also handing back the proxy-wide in-flight
    /// budget and the per-source-IP shares so a test can read how many
    /// bytes are held.
    async fn start_proxy_observed(
        discovery_addr: &str,
        secret: Option<&str>,
        limits: ConnectionLimits,
        announce: Option<ProxyIdentity>,
        backends: Arc<SharedBackends>,
    ) -> (
        String,
        watch::Sender<bool>,
        Arc<ProxyContext>,
        InFlightBudget,
        IpInFlightShares,
    ) {
        start_proxy_observed_waiting(discovery_addr, secret, limits, announce, backends, true).await
    }

    /// `start_proxy_observed`; `wait_for_ring` false returns without
    /// waiting for the first roster (a discovery that has none to give
    /// never publishes one).
    async fn start_proxy_observed_waiting(
        discovery_addr: &str,
        secret: Option<&str>,
        limits: ConnectionLimits,
        announce: Option<ProxyIdentity>,
        backends: Arc<SharedBackends>,
        wait_for_ring: bool,
    ) -> (
        String,
        watch::Sender<bool>,
        Arc<ProxyContext>,
        InFlightBudget,
        IpInFlightShares,
    ) {
        let (ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, refresh_rx) = mpsc::channel(16);
        let (drain_tx, drain_rx) = watch::channel(false);
        let secret = secret.map(|secret| Bytes::from(secret.to_string()));
        tokio::spawn(run_refresher(
            RefresherConfig {
                discovery: vec![discovery_addr.to_string()],
                secret: secret.clone(),
                tls_connector: None,
                announce: announce.map(|identity| (identity, 0)),
                drain: drain_rx.clone(),
                ip_in_flight_share: ip_in_flight_share(DEFAULT_MAX_IN_FLIGHT_BYTES),
            },
            ring_tx,
            refresh_rx,
            Arc::clone(&backends),
        ));
        let context = Arc::new(ProxyContext {
            secret,
            tls_connector: None,
            ring: ring_rx.clone(),
            refresh_now: refresh_tx,
            drain: drain_rx,
            backends,
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let in_flight = InFlightAdmission::new(&limits);
        let proxy_budget = in_flight.proxy.clone();
        let ip_shares = in_flight.ip_shares.clone();
        tokio::spawn(serve(
            listener,
            Arc::clone(&context),
            None,
            ClientAdmission {
                permits: Arc::new(Semaphore::new(limits.max_connections)),
                per_ip_connections: Arc::new(std::sync::Mutex::new(HashMap::new())),
                max_connections_per_ip: limits.max_connections_per_ip,
                in_flight,
            },
            Duration::from_secs(5),
        ));

        // Wait until the first roster fetch landed, so tests don't race
        // the refresher and see `B`.
        let mut ring = ring_rx;
        while wait_for_ring && ring.borrow().is_none() {
            ring.changed().await.unwrap();
        }
        (addr, drain_tx, context, proxy_budget, ip_shares)
    }

    async fn start_proxy(
        discovery_addr: &str,
        secret: Option<&str>,
        max_connections: usize,
    ) -> String {
        start_proxy_with_drain(discovery_addr, secret, max_connections, None)
            .await
            .0
    }

    /// Installs rustls's default crypto provider if nothing else has yet;
    /// safe to call from multiple tests since a second, redundant install
    /// is just ignored rather than treated as an error. Mirrors the
    /// node's own `ensure_crypto_provider` test helper.
    fn ensure_crypto_provider() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }

    /// A self-signed cert/key pair valid for both "localhost" and
    /// "127.0.0.1", plus a matching acceptor/connector pair that trusts
    /// only that cert, for exercising the proxy's TLS accept path in
    /// tests without touching the filesystem. Mirrors the node's own
    /// `self_signed_tls` test helper.
    fn self_signed_tls() -> (TlsAcceptor, TlsConnector) {
        ensure_crypto_provider();

        let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
        ])
        .unwrap();
        let cert_der = cert.der().clone();
        let key_der = PrivateKeyDer::Pkcs8(signing_key.serialize_der().into());

        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));

        let mut roots = RootCertStore::empty();
        roots.add(cert_der).unwrap();
        let client_config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));

        (acceptor, connector)
    }

    /// A request frame much larger than the kernel's socket buffers,
    /// written over TLS to a node that drains its (4 KiB) receive
    /// buffer slowly, must arrive whole. `write_all` over rustls can
    /// return with ciphertext still buffered inside the TLS stream, and
    /// nothing polls the stream afterwards, so without a `flush` the
    /// tail of the frame never reaches the node: the reply never comes,
    /// the reader times out and poisons the connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_large_backend_write_over_tls_reaches_a_slow_node_whole() {
        let (acceptor, connector) = self_signed_tls();
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let value = vec![b'v'; 400 * 1024];
        let frame = frame_set(b"", b"key", &value, None);
        let (header, body) = substitute_tag(frame.clone(), 0);
        let expected = header.len() + body.len();
        let received = Arc::new(AtomicUsize::new(0));
        let node_received = Arc::clone(&received);
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            let mut buf = [0u8; 4096];
            // The handshake is `A 5 T\nproxy`.
            let mut handshake = 0;
            while handshake < 11 {
                handshake += tls.read(&mut buf).await.unwrap();
            }
            tls.write_all(b"OnT\n").await.unwrap();
            tls.flush().await.unwrap();
            // Let both socket buffers fill before draining, then drain
            // slowly, replying once the whole frame has arrived.
            sleep(Duration::from_millis(100)).await;
            while let Ok(n) = tls.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let total = node_received.fetch_add(n, Ordering::SeqCst) + n;
                if total >= expected {
                    let _ = tls.write_all(b"S 0\n").await;
                    let _ = tls.flush().await;
                }
                sleep(Duration::from_millis(1)).await;
            }
        });
        let slot = Arc::new(tokio::sync::Mutex::new(None));
        let handle = BackendHandle::connect(
            &addr,
            &None,
            &Some(connector),
            slot,
            Arc::new(AtomicUsize::new(0)),
            Duration::from_secs(30),
            Arc::new(BackendExitLog::new()),
        )
        .await
        .unwrap();
        let (reply, outcome) = oneshot::channel();
        handle
            .sender
            .send(BackendRequest {
                frame,
                expect: Expect::Stored,
                reply,
            })
            .await
            .ok()
            .unwrap();
        let outcome = timeout(Duration::from_secs(10), outcome)
            .await
            .expect("the node never answered: the tail of the frame was left unsent")
            .unwrap();
        assert!(
            matches!(outcome, Ok(NodeReply::Stored)),
            "unexpected outcome {:?}; the node received {} of {expected} bytes",
            outcome.map_err(|e| e.to_string()),
            received.load(Ordering::SeqCst),
        );
        assert_eq!(received.load(Ordering::SeqCst), expected);
    }

    /// Tenth-pass audit (2026-09-02): like `start_proxy_with_drain`, but
    /// with a TLS acceptor installed on the client listener, for
    /// exercising `TLS_HANDSHAKE_TIMEOUT` and the busy-reply TLS-skip
    /// behavior.
    async fn start_tls_proxy(
        discovery_addr: &str,
        max_connections: usize,
        tls_acceptor: TlsAcceptor,
    ) -> String {
        let (ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, refresh_rx) = mpsc::channel(16);
        let (_drain_tx, drain_rx) = watch::channel(false);
        let backends = Arc::new(SharedBackends::new());
        tokio::spawn(run_refresher(
            RefresherConfig {
                discovery: vec![discovery_addr.to_string()],
                secret: None,
                tls_connector: None,
                announce: None,
                drain: drain_rx.clone(),
                ip_in_flight_share: ip_in_flight_share(DEFAULT_MAX_IN_FLIGHT_BYTES),
            },
            ring_tx,
            refresh_rx,
            Arc::clone(&backends),
        ));
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: ring_rx.clone(),
            refresh_now: refresh_tx,
            drain: drain_rx,
            backends,
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let limits = test_limits(max_connections);
        tokio::spawn(serve(
            listener,
            Arc::clone(&context),
            Some(tls_acceptor),
            ClientAdmission {
                permits: Arc::new(Semaphore::new(limits.max_connections)),
                per_ip_connections: Arc::new(std::sync::Mutex::new(HashMap::new())),
                max_connections_per_ip: limits.max_connections_per_ip,
                in_flight: InFlightAdmission::new(&limits),
            },
            Duration::from_secs(5),
        ));

        // Wait until the first roster fetch landed, so tests don't race
        // the refresher and see `B`.
        let mut ring = ring_rx;
        while ring.borrow().is_none() {
            ring.changed().await.unwrap();
        }
        addr
    }

    /// A two-node cluster behind a proxy; returns (nodes, proxy addr).
    async fn cluster(replication: usize) -> (Vec<MockNode>, String) {
        let node_a = MockNode::start().await;
        let node_b = MockNode::start().await;
        let roster = vec![
            ("node-a".to_string(), node_a.addr.clone()),
            ("node-b".to_string(), node_b.addr.clone()),
        ];
        let discovery = start_mock_discovery(roster, replication).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        (vec![node_a, node_b], proxy)
    }

    /// The production `read_line` bounds one line by `UPSTREAM_IO_TIMEOUT`
    /// (shrunk under test). A test client waiting on a node it made slow on
    /// purpose, for replies queued behind each other, waits longer than that.
    async fn read_line<S: AsyncRead + Unpin>(
        stream: &mut S,
        buf: &mut BytesMut,
    ) -> io::Result<String> {
        let mut line = Vec::new();
        infra::read_line_bounded(
            &mut infra::CarryReader::new(stream, buf),
            MAX_REQUEST_SIZE,
            Instant::now() + Duration::from_secs(30),
            &mut line,
        )
        .await?;
        line.pop();
        String::from_utf8(line)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 header"))
    }

    async fn connect_and_auth(proxy: &str) -> (TcpStream, BytesMut) {
        let mut stream = TcpStream::connect(proxy).await.unwrap();
        stream.write_all(b"A 1\nx").await.unwrap();
        let mut buf = BytesMut::new();
        let ack = read_line(&mut stream, &mut buf).await.unwrap();
        assert_eq!(ack, "On");
        (stream, buf)
    }

    /// `connect_and_auth`, but negotiating tagged + retry-capable mode
    /// (issue #125/#272) — needed to observe a per-request `R` (rather
    /// than a connection-closing `E`) on a transport failure.
    async fn connect_and_auth_tagged(proxy: &str) -> (TcpStream, BytesMut) {
        let mut stream = TcpStream::connect(proxy).await.unwrap();
        stream.write_all(b"A 1 T R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        let ack = read_line(&mut stream, &mut buf).await.unwrap();
        assert_eq!(ack, "OnT");
        (stream, buf)
    }

    /// Issue #177: a node that accepts a connection and then answers
    /// nothing at all — never even completing the auth handshake. Unlike
    /// a dropped listener (`dead_node_cluster`, connection *refused* —
    /// fails instantly), this is a genuine black hole: the dial only
    /// fails once `BackendHandle::connect`'s own `UPSTREAM_IO_TIMEOUT`
    /// elapses.
    async fn serve_black_hole(stream: TcpStream) {
        let _stream = stream;
        std::future::pending::<()>().await;
    }

    async fn start_black_hole_node() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve_black_hole(stream));
            }
        });
        addr
    }

    /// Issue #420: a node that completes the tagged auth handshake
    /// normally — so `BackendHandle::connect` succeeds and `run_backend`
    /// reaches its established write loop — then reads nothing else ever
    /// again. Unlike `serve_black_hole` (which never answers anything,
    /// including the handshake, so the *dial* itself is what times out),
    /// this exercises a write that stalls on an already-live connection:
    /// once a big enough request is queued, `write_half.write_all` in
    /// `run_backend`'s writer blocks on the unread socket exactly as a
    /// node that stops draining its receive buffer would.
    async fn serve_silent_after_handshake(mut stream: TcpStream) {
        let mut buf = BytesMut::new();
        let Ok(line) = read_line(&mut stream, &mut buf).await else {
            return;
        };
        let mut parts = line.split(' ');
        if parts.next() != Some("A") {
            return;
        }
        let Some(length) = parts.next().and_then(|field| field.parse::<usize>().ok()) else {
            return;
        };
        if read_exact_into(&mut stream, &mut buf, length)
            .await
            .is_err()
        {
            return;
        }
        if stream.write_all(b"OnT\n").await.is_err() {
            return;
        }
        // Never read (or write) again.
        let _stream = stream;
        std::future::pending::<()>().await;
    }

    /// Issue #1191: a node that completes the tagged handshake, answers
    /// the first request (a `G` for a missing key) only after `delay`,
    /// and never reads again. The late reply is what lets the proxy's
    /// reader start waiting for the next one *after* the writer's own
    /// write timeout has begun.
    ///
    /// The listener's receive buffer is set to a few KiB before it listens
    /// (the accepted sockets inherit it): a node that never reads again then
    /// stops a writer after the first frames, and its late reply cannot
    /// open the window again. With the system's default buffer, a frame the
    /// writer was blocked on could complete when the reply arrived, which
    /// started the timeout of the next frame at the very moment the reader's
    /// own began, and the two expired together (issue #1703).
    ///
    /// Returns the node's address and when it sent the late reply, which is
    /// the earliest the reader's timeout can start.
    async fn start_node_late_first_reply_then_silent(
        delay: Duration,
    ) -> (String, Arc<StdMutex<Option<tokio::time::Instant>>>) {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(16).unwrap();
        let replied_at = Arc::new(StdMutex::new(None));
        let node_replied_at = Arc::clone(&replied_at);
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let replied_at = Arc::clone(&node_replied_at);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    let Ok(line) = read_line(&mut stream, &mut buf).await else {
                        return;
                    };
                    let length = line
                        .split(' ')
                        .nth(1)
                        .and_then(|field| field.parse::<usize>().ok())
                        .unwrap();
                    read_exact_into(&mut stream, &mut buf, length)
                        .await
                        .unwrap();
                    stream.write_all(b"OnT\n").await.unwrap();
                    let get = read_line(&mut stream, &mut buf).await.unwrap();
                    let tag = get.split(' ').nth(2).unwrap().to_string();
                    sleep(delay).await;
                    stream
                        .write_all(format!("N {tag}\n").as_bytes())
                        .await
                        .unwrap();
                    *replied_at.lock().unwrap() = Some(tokio::time::Instant::now());
                    // Never read (or write) again.
                    std::future::pending::<()>().await;
                });
            }
        });
        (addr, replied_at)
    }

    async fn start_silent_after_handshake_node() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve_silent_after_handshake(stream));
            }
        });
        addr
    }

    /// A `ProxyContext` with no live discovery/refresher behind it — for
    /// tests that drive `SharedBackends`/the request drivers directly
    /// (`enqueue_write`, `finish_get`, ...) rather than through a full
    /// proxy listener.
    /// A connected client/server socket pair on loopback, for driving
    /// `handle_client` directly. Mirrors the node's own helper.
    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
        (client.unwrap(), server.unwrap().0)
    }

    fn bare_context() -> ProxyContext {
        let (_ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, _refresh_rx) = mpsc::channel(1);
        let (_drain_tx, drain_rx) = watch::channel(false);
        ProxyContext {
            secret: None,
            tls_connector: None,
            ring: ring_rx,
            refresh_now: refresh_tx,
            backends: Arc::new(SharedBackends::new()),
            drain: drain_rx,
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        }
    }

    // ── end-to-end ───────────────────────────────────────────────────

    const DEAD_NODE_ADDR: &str = "127.0.0.1:1";

    /// Issue #125: a roster whose only node is a dead address — every
    /// upstream attempt fails, which is the transient-failure shape the
    /// retryable status exists for.
    async fn dead_node_cluster() -> String {
        let dead_addr = DEAD_NODE_ADDR.to_string();
        let discovery = start_mock_discovery(vec![("node-dead".to_string(), dead_addr)], 1).await;
        start_proxy(&discovery, None, 64).await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_retry_capable_client_gets_r_and_keeps_its_connection() {
        let proxy = dead_node_cluster().await;

        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");

        stream.write_all(b"G 4\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R");

        // The connection survived the failure: a second request gets its
        // own answer instead of a closed socket.
        stream.write_all(b"G 4\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R");
    }

    /// A live node and a permanently dead one (replication 1): a legacy
    /// (not retry-capable) client's `G` for `key_dead` is answered with the
    /// fatal `E`. Returns the live node, the proxy address, and a key on
    /// each node.
    async fn live_and_dead_node_cluster() -> (MockNode, String, String, String) {
        let live = MockNode::start().await;
        let dead_addr = DEAD_NODE_ADDR.to_string();
        let roster = vec![
            ("node-live".to_string(), live.addr.clone()),
            ("node-dead".to_string(), dead_addr.clone()),
        ];
        let discovery = start_mock_discovery(roster.clone(), 1).await;
        let proxy = start_proxy(&discovery, None, 64).await;

        let ring = RingView::new(roster, 1);
        let mut on_live = None;
        let mut on_dead = None;
        for index in 0..32u8 {
            let key = format!("key-{index}");
            let owner = ring.owners(b"", key.as_bytes())[0].clone();
            if owner == live.addr && on_live.is_none() {
                on_live = Some(key);
            } else if owner == dead_addr && on_dead.is_none() {
                on_dead = Some(key);
            }
        }
        (
            live,
            proxy,
            on_live.expect("no key hashed to the live node"),
            on_dead.expect("no key hashed to the dead node"),
        )
    }

    /// After the writer answers `E` the connection is over: the reader
    /// must stop at once instead of sitting in `read` under the 60 s idle
    /// timeout holding the socket, the global permit and the per-IP slot.
    #[tokio::test(flavor = "current_thread")]
    async fn a_fatal_reply_closes_the_client_connection_promptly() {
        let (_live, proxy, _key_live, key_dead) = live_and_dead_node_cluster().await;

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let frame = format!("G {}\n{key_dead}", key_dead.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // EOF (or a reset) well inside the idle timeout; sending nothing
        // further, so only the proxy's own teardown can produce it.
        let mut probe = [0u8; 16];
        match timeout(Duration::from_secs(5), stream.read(&mut probe)).await {
            Ok(Ok(0)) | Ok(Err(_)) => {}
            other => panic!("connection still open after a fatal reply: {other:?}"),
        }
    }

    /// The request that matters: a frame the client had already sent when
    /// the fatal `E` went out must not be dispatched — it used to run
    /// against the backends and only then fail to deliver its reply, so a
    /// `S` could be applied after the client was told the connection was
    /// closed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_frame_after_a_fatal_reply_is_not_dispatched_to_a_backend() {
        let (live, proxy, key_live, key_dead) = live_and_dead_node_cluster().await;

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let frame = format!("G {}\n{key_dead}", key_dead.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // A complete write for the *live* node, sent after `E`. Whether
        // the proxy has already closed (write fails or is reset) is
        // immaterial; what matters is that it never reaches the node.
        let frame = format!("S {} 1\n{key_live}v", key_live.len());
        let _ = stream.write_all(frame.as_bytes()).await;
        sleep(Duration::from_millis(300)).await;
        assert!(
            live.store.lock().unwrap().is_empty(),
            "a write sent after the fatal reply was applied to the backend"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_tagged_retry_capable_client_gets_a_tagged_r() {
        let proxy = dead_node_cluster().await;

        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 T R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "OnT");

        stream.write_all(b"G 4 7\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R 7");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_empty_roster_answers_r_tagged_to_a_capable_client_and_bare_b_to_legacy() {
        // Issue #125: the per-request no-roster reply must not desync a
        // tagged connection — `R <tag>` for capable clients; legacy
        // clients keep the pre-#125 bare `B`.
        // Discovery has no node to list, so the proxy never gets a ring.
        let discovery = start_mock_discovery(Vec::new(), 1).await;
        let (proxy, _drain, _context, _, _) = start_proxy_observed_waiting(
            &discovery,
            None,
            test_limits(64),
            None,
            Arc::new(SharedBackends::new()),
            false,
        )
        .await;

        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 T R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "OnT");
        stream.write_all(b"G 4 9\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R 9");

        let mut legacy = TcpStream::connect(&proxy).await.unwrap();
        legacy.write_all(b"A 1\nx").await.unwrap();
        let mut legacy_buf = BytesMut::new();
        assert_eq!(read_line(&mut legacy, &mut legacy_buf).await.unwrap(), "On");
        legacy.write_all(b"G 4\nname").await.unwrap();
        assert_eq!(read_line(&mut legacy, &mut legacy_buf).await.unwrap(), "B");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_legacy_client_still_gets_the_fatal_e_and_close() {
        // Back-compat (issue #125): no `R` in the client's `A` means the
        // old contract — `E` then close.
        let proxy = dead_node_cluster().await;

        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");

        stream.write_all(b"G 4\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        // The writer is gone after a fatal `E`: a further request gets
        // no reply (either silence until the idle close, or an
        // immediate EOF) — bounded here rather than waiting out the
        // 60s idle timeout for the actual FIN.
        stream.write_all(b"G 4\nname").await.unwrap();
        let more =
            tokio::time::timeout(Duration::from_millis(500), read_line(&mut stream, &mut buf))
                .await;
        assert!(
            match more {
                Err(_elapsed) => true,
                Ok(Err(_eof)) => true,
                Ok(Ok(line)) => panic!("got a reply after the fatal E: {line}"),
            },
            "no further replies after the fatal E"
        );
    }

    /// A request whose declared size is over the limit is answered `E` and
    /// the connection closed; a client that keeps writing the body must
    /// still be able to read that `E`. Closing a socket with unread bytes
    /// in its receive buffer sends a reset, which can discard the reply on
    /// the client's side, so the proxy reads what is still arriving (a
    /// bounded amount, for a bounded time) before it drops the socket, as
    /// the node does.
    #[tokio::test(flavor = "current_thread")]
    async fn a_client_still_writing_an_oversized_request_reads_the_e() {
        let (_nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let declared = 2 * MAX_REQUEST_SIZE;
        stream
            .write_all(format!("S 3 {declared}\nkey").as_bytes())
            .await
            .unwrap();
        // Half a MiB of the body keeps coming after the proxy has made its
        // decision (within what it drains: a request's worth). A write
        // error here (the proxy gone) is what the old behaviour looked
        // like; the reply is what is checked.
        let body = vec![b'v'; 64 * 1024];
        for _ in 0..8 {
            if stream.write_all(&body).await.is_err() {
                break;
            }
        }
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        let n = stream.read_buf(&mut buf).await.unwrap();
        assert_eq!(n, 0, "the proxy closes after the E");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_second_auth_after_the_handshake_is_rejected_and_closes() {
        // Regression (pass-7 audit): a repeat `A` on an already-negotiated
        // connection used to silently overwrite `tagged`/`retry_capable`,
        // desyncing every following frame. It must now be a protocol error
        // (`E`, then close), like any other.
        let (_nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        // A second, differently-shaped `A` (tagged this time).
        stream.write_all(b"A 1 T\nx").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // The connection is closed: the next read sees EOF.
        let n = stream.read_buf(&mut buf).await.unwrap();
        assert_eq!(n, 0, "the proxy must close the connection after the E");
    }

    /// The proxy's `E` is bare on a tagged connection too (issue #2112):
    /// a frame it could not parse has no tag to echo, and like the node's
    /// `En` it answers the oldest request still waiting before the close.
    /// Pinned here for the client's own protocol error; the upstream-failure
    /// `E` is pinned by the tagged tests further down.
    #[tokio::test(flavor = "current_thread")]
    async fn a_malformed_frame_on_a_tagged_connection_gets_a_bare_e_then_eof() {
        let (_nodes, proxy) = cluster(1).await;
        let (mut stream, buf) = connect_and_auth_tagged(&proxy).await;
        assert!(buf.is_empty());

        // An empty key is malformed.
        stream.write_all(b"G 0 7\n").await.unwrap();

        let mut response = Vec::new();
        timeout(UPSTREAM_IO_TIMEOUT, stream.read_to_end(&mut response))
            .await
            .expect("the proxy must close the connection after the E")
            .expect("the close after the E must be a FIN, not a reset");
        assert_eq!(response, b"E\n");
    }

    /// Issue #1941: the repeat-`A` branch closed without the bounded drain
    /// a malformed frame from an authenticated client gets, so frames
    /// pipelined behind the second `A` were still unread at the close,
    /// which sent a reset in place of a FIN (and could discard the `E`).
    #[tokio::test(flavor = "current_thread")]
    async fn a_second_auth_with_frames_pipelined_behind_it_gets_e_then_eof() {
        let (_nodes, proxy) = cluster(1).await;
        let (mut stream, buf) = connect_and_auth(&proxy).await;
        assert!(buf.is_empty());

        let mut frames = b"A 1 T\nx".to_vec();
        for tag in 1..=2000 {
            frames.extend_from_slice(format!("G 1 {tag}\nk").as_bytes());
        }
        stream.write_all(&frames).await.unwrap();

        let mut response = Vec::new();
        timeout(UPSTREAM_IO_TIMEOUT, stream.read_to_end(&mut response))
            .await
            .expect("the proxy must close the connection after the E")
            .expect("the close after the E must be a FIN, not a reset");
        assert_eq!(response, b"E\n");
    }

    /// Issue #1891: the `E` for the client's own protocol error (a request
    /// before `A`, a malformed frame, a second `A`) was counted in
    /// `upstream_failures_total`, so anyone who could reach the port raised
    /// the proxy's upstream error rate without a request or a backend
    /// involved. Only a backend failure counts.
    #[tokio::test(flavor = "current_thread")]
    async fn client_protocol_errors_are_not_counted_as_upstream_failures() {
        let dead_addr = DEAD_NODE_ADDR.to_string();
        let discovery = start_mock_discovery(vec![("node-dead".to_string(), dead_addr)], 1).await;
        let (proxy, _drain, context) = start_proxy_full(
            &discovery,
            Some("s3cret"),
            test_limits(64),
            None,
            Arc::new(SharedBackends::new()),
        )
        .await;
        let failures = || {
            context
                .upstream_failures_total
                .load(std::sync::atomic::Ordering::Relaxed)
        };

        for (sent, replies) in [
            (&b"G 3\nkey"[..], &["E"][..]),
            (&b"hello world\n"[..], &["E"][..]),
            (&b"A 6\ns3cretA 6\ns3cret"[..], &["On", "E"][..]),
        ] {
            let mut stream = TcpStream::connect(&proxy).await.unwrap();
            stream.write_all(sent).await.unwrap();
            let mut buf = BytesMut::new();
            for reply in replies {
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), *reply);
            }
            // The proxy closes after the `E`, and only after its writer
            // has finished: the counter is settled by then.
            assert_eq!(stream.read_buf(&mut buf).await.unwrap(), 0);
        }
        assert_eq!(failures(), 0, "protocol errors are not upstream failures");

        // A request the (dead) backend fails still counts.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 6\ns3cretG 4\nname").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        assert_eq!(stream.read_buf(&mut buf).await.unwrap(), 0);
        assert_eq!(failures(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn round_trips_and_isolates_namespaces_through_the_proxy() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream
            .write_all(
                b"S 4 5\nnameAlices 5 4 3\nusersnameBobG 4\nnameg 5 4\nusersnameg 6 4\nordersname",
            )
            .await
            .unwrap();

        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 5");
        read_exact_into(&mut stream, &mut buf, 5).await.unwrap();
        assert_eq!(&buf.split_to(5)[..], b"Alice");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 3");
        read_exact_into(&mut stream, &mut buf, 3).await.unwrap();
        assert_eq!(&buf.split_to(3)[..], b"Bob");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");

        // With R=2 over two nodes, both hold both entries.
        for node in &nodes {
            assert_eq!(node.entry(b"", b"name"), Some(b"Alice".to_vec()));
            assert_eq!(node.entry(b"users", b"name"), Some(b"Bob".to_vec()));
        }

        stream.write_all(b"D 4\nnameG 4\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
    }

    // Issue #128 measurement prototype: multi-get through the proxy.

    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_returns_hits_and_misses_in_request_order() {
        let (_nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\na1S 1 1\nb2").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        stream.write_all(b"m 0 3 1 1 1\nabc").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 3 1 1 -");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"12");
    }

    /// A node that completes the tagged handshake and answers every `m`
    /// with `reply` (the roster and values of an `M` without its tag),
    /// built before the request arrives so that the proxy's reply timeout
    /// (shortened under test) measures the proxy, not this node.
    async fn start_node_answering_m_with(roster: String, values: Vec<u8>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let (roster, values) = (roster.clone(), values.clone());
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    let Ok(line) = read_line(&mut stream, &mut buf).await else {
                        return;
                    };
                    let length = line.split(' ').nth(1).unwrap().parse().unwrap();
                    read_exact_into(&mut stream, &mut buf, length)
                        .await
                        .unwrap();
                    let _ = buf.split_to(length);
                    stream.write_all(b"OnT\n").await.unwrap();
                    while let Ok(request) = read_line(&mut stream, &mut buf).await {
                        let mut fields = request.split(' ');
                        assert_eq!(fields.next(), Some("m"));
                        let namespace: usize = fields.next().unwrap().parse().unwrap();
                        let keys: usize = fields.next().unwrap().parse().unwrap();
                        let tag = request.rsplit(' ').next().unwrap().to_string();
                        // One-byte keys, as the test sends.
                        read_exact_into(&mut stream, &mut buf, namespace + keys)
                            .await
                            .unwrap();
                        let _ = buf.split_to(namespace + keys);
                        stream
                            .write_all(format!("M {keys}{roster} {tag}\n").as_bytes())
                            .await
                            .unwrap();
                        stream.write_all(&values).await.unwrap();
                    }
                });
            }
        });
        addr
    }

    // Through the whole proxy: a 1 MiB `m` of 349,000 one-byte keys is
    // answered by the node with a header over 1 MiB, and the client gets
    // every hit rather than 349,000 `W`s with the backend connection
    // poisoned.
    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_relays_a_node_reply_header_over_one_mebibyte() {
        let keys = 349_000;
        let long_keys = 30_000;
        let roster: String = (0..keys)
            .map(|key| if key < long_keys { " 100" } else { " 10" })
            .collect();
        let mut values = vec![b'l'; long_keys * 100];
        values.extend(std::iter::repeat_n(b's', (keys - long_keys) * 10));
        let node = start_node_answering_m_with(roster, values.clone()).await;
        let discovery = start_mock_discovery(vec![("node".to_string(), node)], 1).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut frame = format!("m 0 {keys}").into_bytes();
        for _ in 0..keys {
            frame.extend_from_slice(b" 1");
        }
        frame.push(b'\n');
        frame.extend(std::iter::repeat_n(b'k', keys));
        assert!(frame.len() < MAX_CLIENT_FRAME_SIZE, "{}", frame.len());
        stream.write_all(&frame).await.unwrap();

        let mut header = Vec::new();
        infra::read_line_bounded(
            &mut infra::CarryReader::new(&mut stream, &mut buf),
            MAX_MULTI_REPLY_HEADER_BYTES,
            Instant::now() + Duration::from_secs(60),
            &mut header,
        )
        .await
        .unwrap();
        assert!(header.len() > MAX_REQUEST_SIZE, "{}", header.len());
        let header = String::from_utf8(header).unwrap();
        let tokens: Vec<&str> = header.trim_end().split(' ').collect();
        assert_eq!(tokens.len(), keys + 2, "{}", &header[..40]);
        assert_eq!(&tokens[..2], ["M", "349000"]);
        assert!(tokens[2..2 + long_keys].iter().all(|token| *token == "100"));
        assert!(tokens[2 + long_keys..].iter().all(|token| *token == "10"));

        read_exact_into(&mut stream, &mut buf, values.len())
            .await
            .unwrap();
        assert_eq!(&buf[..values.len()], &values[..]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_splits_across_owners_and_preserves_request_order() {
        // R=1: a batch spanning both nodes must fan out to each owner's
        // own sub-frame and splice the results back in request order,
        // regardless of which owner answers first.
        let (nodes, proxy) = cluster(1).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            1,
        );

        let mut on_a = None;
        let mut on_b = None;
        for index in 0..32u8 {
            let key = format!("key-{index}");
            let owner = ring.owners(b"", key.as_bytes())[0].clone();
            if owner == nodes[0].addr && on_a.is_none() {
                on_a = Some(key);
            } else if owner == nodes[1].addr && on_b.is_none() {
                on_b = Some(key);
            }
        }
        let (key_a, key_b) = (
            on_a.expect("no key hashed to node a"),
            on_b.expect("no key hashed to node b"),
        );

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        for key in [&key_a, &key_b] {
            let frame = format!("S {} 1\n{key}v", key.len());
            stream.write_all(frame.as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }

        // Request in a→b order once and b→a order once: the reassembly
        // must always match the request's own order, not arrival order.
        for (first, second) in [(&key_a, &key_b), (&key_b, &key_a)] {
            let frame = format!("m 0 2 {} {}\n{first}{second}", first.len(), second.len());
            stream.write_all(frame.as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
            read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
            assert_eq!(&buf.split_to(2)[..], b"vv");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_retries_a_per_key_wrong_node_after_a_refresh() {
        // Issue #150: the node's own per-key check catches a stale
        // slice of the roster (`wrong_once` makes the mock answer the
        // batch's first key `W` once, exactly like a real node would) —
        // the retry lands on the same node (the ring didn't actually
        // change) and this time it answers for real, so the client
        // still sees every key correctly.
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\na1S 1 1\nb2").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        nodes[0].wrong_node_once.store(true, Ordering::SeqCst);
        nodes[1].wrong_node_once.store(true, Ordering::SeqCst);

        stream.write_all(b"m 0 2 1 1\nab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"12");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_degrades_only_the_unreachable_keys_to_wrong_node() {
        // Issue #150: partial-result semantics — a batch spanning a
        // live owner and a permanently unreachable one must still
        // answer the live owner's keys correctly, and only degrade the
        // unreachable owner's keys to `WrongNode` (never fail the whole
        // frame, and never let one bad group cost the others their
        // answer).
        let live = MockNode::start().await;
        let dead_addr = DEAD_NODE_ADDR.to_string();

        let discovery = start_mock_discovery(
            vec![
                ("node-live".to_string(), live.addr.clone()),
                ("node-dead".to_string(), dead_addr.clone()),
            ],
            1,
        )
        .await;
        let proxy = start_proxy(&discovery, None, 64).await;

        let ring = RingView::new(
            vec![
                ("node-live".to_string(), live.addr.clone()),
                ("node-dead".to_string(), dead_addr.clone()),
            ],
            1,
        );
        let mut on_live = None;
        let mut on_dead = None;
        for index in 0..32u8 {
            let key = format!("key-{index}");
            let owner = ring.owners(b"", key.as_bytes())[0].clone();
            if owner == live.addr && on_live.is_none() {
                on_live = Some(key);
            } else if owner == dead_addr && on_dead.is_none() {
                on_dead = Some(key);
            }
        }
        let (key_live, key_dead) = (
            on_live.expect("no key hashed to the live node"),
            on_dead.expect("no key hashed to the dead node"),
        );

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let frame = format!("S {} 1\n{key_live}v", key_live.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        let frame = format!(
            "m 0 2 {} {}\n{key_live}{key_dead}",
            key_live.len(),
            key_dead.len()
        );
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 W");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
    }

    // Issue #221: multi-get replica fallback — `retry_multi_get` used to
    // give up as soon as the (freshly refreshed) primary failed, instead
    // of falling through to a replica the way `retry_get_on` does for
    // single-key `Get`.

    async fn dead_primary_live_replica_cluster() -> (MockNode, String, String, String) {
        let live = MockNode::start().await;
        let dead_addr = DEAD_NODE_ADDR.to_string();

        let discovery = start_mock_discovery(
            vec![
                ("node-live".to_string(), live.addr.clone()),
                ("node-dead".to_string(), dead_addr.clone()),
            ],
            2,
        )
        .await;
        let proxy = start_proxy(&discovery, None, 64).await;

        let ring = RingView::new(
            vec![
                ("node-live".to_string(), live.addr.clone()),
                ("node-dead".to_string(), dead_addr.clone()),
            ],
            2,
        );
        let mut key = None;
        for index in 0..32u8 {
            let candidate = format!("key-{index}");
            if ring.owners(b"", candidate.as_bytes())[0] == dead_addr {
                key = Some(candidate);
                break;
            }
        }
        let key = key.expect("no key primaried by the dead node");

        (live, dead_addr, proxy, key)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_falls_back_to_a_replica_when_the_primary_is_down() {
        // R=2, primary unreachable: a live replica holding the value
        // must still answer the multi-get, same as a single `Get` of the
        // same key already does via `retry_get_on`.
        let (live, _dead_addr, proxy, key) = dead_primary_live_replica_cluster().await;

        // The replica already holds the value (e.g. replicated before
        // the primary died) — inserted directly, since a `Set` routed
        // through the dead primary would itself fail via the proxy.
        live.store
            .lock()
            .unwrap()
            .insert((Vec::new(), key.as_bytes().to_vec()), b"v".to_vec());

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let frame = format!("m 0 1 {}\n{key}", key.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 1 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_get_replica_miss_matches_single_get_after_a_down_primary() {
        // Same dead-primary/live-replica shape, but neither node holds
        // the key: the replica's `NotFound` must be trusted as a real
        // miss (`-`), not degraded to `WrongNode` — the same answer a
        // single `Get` of the same key gives in this situation.
        let (_live, _dead_addr, proxy, key) = dead_primary_live_replica_cluster().await;

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let frame = format!("m 0 1 {}\n{key}", key.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 1 -");

        let frame = format!("G {}\n{key}", key.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
    }

    /// An `o` of `keys` one-byte-value keys (`k0`, `k1`, ...) under a
    /// `namespace_len`-byte namespace, untagged, as a client sends it.
    fn big_namespace_multi_set(namespace_len: usize, keys: usize) -> Vec<u8> {
        let names: Vec<String> = (0..keys).map(|index| format!("k{index}")).collect();
        let lens: Vec<String> = names
            .iter()
            .map(|name| format!("{} 1", name.len()))
            .collect();
        let mut frame = format!("o {namespace_len} {keys} {}\n", lens.join(" ")).into_bytes();
        frame.extend(std::iter::repeat_n(b'n', namespace_len));
        for name in &names {
            frame.extend_from_slice(name.as_bytes());
            frame.push(b'v');
        }
        frame
    }

    /// `big_namespace_multi_set` for a `y` with a TTL (`ttl` seconds).
    fn big_namespace_multi_touch(namespace_len: usize, keys: usize, ttl: u64) -> Vec<u8> {
        let names: Vec<String> = (0..keys).map(|index| format!("k{index}")).collect();
        let lens: Vec<String> = names.iter().map(|name| name.len().to_string()).collect();
        let mut frame = format!("y {namespace_len} {keys} {} {ttl}\n", lens.join(" ")).into_bytes();
        frame.extend(std::iter::repeat_n(b'n', namespace_len));
        for name in &names {
            frame.extend_from_slice(name.as_bytes());
        }
        frame
    }

    /// 300,000 x 224 keys is 67,200,000, over `MAX_MULTI_NAMESPACE_KEY_BYTES`
    /// (67,108,864); 223 keys (66,900,000) are under it.
    const BIG_NAMESPACE: usize = 300_000;

    /// An `o` or `y` over the bound is refused to its client as any frame
    /// over a client limit is (`En`, and that client's own connection
    /// closed), and no backend receives it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_multi_key_frame_over_the_namespace_bound_is_refused_and_no_backend_receives_it() {
        for touch in [false, true] {
            let (nodes, proxy) = cluster(1).await;
            let (mut stream, mut buf) = connect_and_auth(&proxy).await;
            let frame = if touch {
                big_namespace_multi_touch(BIG_NAMESPACE, 224, 60)
            } else {
                big_namespace_multi_set(BIG_NAMESPACE, 224)
            };
            let _ = stream.write_all(&frame).await;
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
            sleep(Duration::from_millis(200)).await;
            assert!(
                nodes[0].multi_set_sizes().is_empty(),
                "touch={touch}: a backend received the frame"
            );
            assert!(nodes[0].touches().is_empty());
            assert_eq!(nodes[0].len(), 0);
        }
    }

    /// The `En` and close a node answers such a frame with would land on the
    /// backend connection every client shares, and fail what other clients
    /// have behind the frame on it. Here the node takes 400 ms to refuse; a
    /// second client's `i` (never resent after it was written) goes out
    /// meanwhile. With the proxy refusing the frame itself, the `i` is
    /// answered.
    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_multi_key_frame_does_not_fail_another_clients_request_on_the_backend() {
        for touch in [false, true] {
            let node = MockNode::start().await;
            let roster = vec![("node-a".to_string(), node.addr.clone())];
            let discovery = start_mock_discovery(roster, 1).await;
            let proxy = start_proxy(&discovery, None, 16).await;
            *node.get_delay.lock().unwrap() = Duration::from_millis(400);

            let (mut other, mut other_buf) = connect_and_auth(&proxy).await;
            // Dialed and in use before the big frame: it is the same shared
            // connection the big frame would go out on.
            other.write_all(b"S 7 1\ncounter1").await.unwrap();
            assert_eq!(read_line(&mut other, &mut other_buf).await.unwrap(), "S");

            let (mut big, mut big_buf) = connect_and_auth(&proxy).await;
            let frame = if touch {
                big_namespace_multi_touch(BIG_NAMESPACE, 224, 60)
            } else {
                big_namespace_multi_set(BIG_NAMESPACE, 224)
            };
            let _ = big.write_all(&frame).await;
            sleep(Duration::from_millis(100)).await;

            other.write_all(b"i 0 7 5\ncounter").await.unwrap();
            let answer = timeout(
                Duration::from_secs(5),
                read_line(&mut other, &mut other_buf),
            )
            .await
            .expect("the other client was left waiting")
            .unwrap();
            assert_eq!(answer, "I 1", "touch={touch}");
            assert_eq!(read_line(&mut big, &mut big_buf).await.unwrap(), "E");
        }
    }

    /// A frame just under the bound is carried out whole: every frame the
    /// proxy builds from it (the per-owner sub-frames of an `o`, the primary
    /// legs and the deferred plain legs of a `y` that expires its keys) is
    /// within the bound as well, which the mock nodes enforce as a real node
    /// does.
    #[tokio::test(flavor = "current_thread")]
    async fn a_multi_key_frame_just_under_the_namespace_bound_and_its_sub_frames_are_accepted() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream
            .write_all(&big_namespace_multi_set(BIG_NAMESPACE, 223))
            .await
            .unwrap();
        let line = read_line(&mut stream, &mut buf).await.unwrap();
        assert!(
            line.starts_with("O 223 S"),
            "{}",
            &line[..line.len().min(20)]
        );
        for node in &nodes {
            assert!(node.multi_set_sizes().iter().all(|&keys| keys <= 223));
            assert!(!node.multi_set_sizes().is_empty());
        }

        for ttl in [0, 60] {
            stream
                .write_all(&big_namespace_multi_touch(BIG_NAMESPACE, 223, ttl))
                .await
                .unwrap();
            let line = read_line(&mut stream, &mut buf).await.unwrap();
            assert!(
                line.starts_with("Y 223 "),
                "ttl={ttl}: {}",
                &line[..line.len().min(20)]
            );
        }
    }

    // Issue #150: multi-set through the proxy.

    #[tokio::test(flavor = "current_thread")]
    async fn multi_set_stores_every_key_and_replicates() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"o 0 2 1 1 1 1\nabcd").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "O 2 S S");

        for node in &nodes {
            assert_eq!(node.entry(b"", b"a"), Some(b"b".to_vec()));
            assert_eq!(node.entry(b"", b"c"), Some(b"d".to_vec()));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_set_groups_by_address_when_roles_differ_across_keys() {
        // R=2 with 2 nodes: every key's owners are both nodes, but
        // which one is *primary* can differ per key — enough to
        // exercise "group by address, not by rank" (the same node's
        // sub-frame can carry one key it's primary for and another it's
        // only a replica for) without needing a third node.
        let (nodes, proxy) = cluster(2).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );

        let mut primary_a = None;
        let mut primary_b = None;
        for index in 0..32u8 {
            let key = format!("key-{index}");
            let owner = ring.owners(b"", key.as_bytes())[0].clone();
            if owner == nodes[0].addr && primary_a.is_none() {
                primary_a = Some(key);
            } else if owner == nodes[1].addr && primary_b.is_none() {
                primary_b = Some(key);
            }
        }
        let (key_a, key_b) = (
            primary_a.expect("no key primaried by node a"),
            primary_b.expect("no key primaried by node b"),
        );

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let frame = format!(
            "o 0 2 {} 1 {} 1\n{key_a}1{key_b}2",
            key_a.len(),
            key_b.len()
        );
        stream.write_all(frame.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "O 2 S S");

        for node in &nodes {
            assert_eq!(node.entry(b"", key_a.as_bytes()), Some(b"1".to_vec()));
            assert_eq!(node.entry(b"", key_b.as_bytes()), Some(b"2".to_vec()));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multi_set_retries_a_per_key_wrong_node_after_a_refresh() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        nodes[0].wrong_node_once.store(true, Ordering::SeqCst);
        nodes[1].wrong_node_once.store(true, Ordering::SeqCst);

        stream.write_all(b"o 0 2 1 1 1 1\nabcd").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "O 2 S S");
    }

    // Issue #1515: the deferred replica legs of an expiring batch list a key
    // once per address even when two of its owner ranks share one.
    #[test]
    fn an_expiring_batchs_other_owner_frames_list_a_key_once_per_address() {
        // node-b and node-c share addr-2; replication 3 makes every key's
        // owners the whole roster. addr-1 answered every key.
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), "addr-1".to_string()),
                ("node-b".to_string(), "addr-2".to_string()),
                ("node-c".to_string(), "addr-2".to_string()),
            ],
            3,
        );
        let keys: Vec<Bytes> = (0..6).map(|i| Bytes::from(format!("key-{i}"))).collect();
        let batch = MultiTouchBatch {
            namespace: b"",
            keys: &keys,
            ttl: Some(0),
            get: false,
        };
        let settled_by = vec![Some("addr-1".to_string()); keys.len()];

        let plan = plan_expire_on_other_owners(&ring, &batch, &settled_by);
        assert_eq!(plan.len(), 1, "only the address that did not answer");
        let (addr, positions) = &plan[0];
        assert_eq!(addr, "addr-2");
        let listed: Vec<Bytes> = positions.iter().map(|&p| keys[p].clone()).collect();
        assert_eq!(listed, keys, "each key once, in batch order");
        let frame = frame_multi_touch(b"", &listed, Some(0), false);
        assert!(frame.starts_with(format!("y 0 {} ", keys.len()).as_bytes()));
    }

    // Issue #1486: two roster names on one address (a node restarted on the
    // same IP:port under a new name while its old entry is still registered)
    // are both owners of a key at R=2. The key goes to that address once.
    #[tokio::test(flavor = "current_thread")]
    async fn multi_set_sends_a_key_once_when_two_roster_names_share_an_address() {
        let node = MockNode::start().await;
        let roster = vec![
            ("node-a".to_string(), node.addr.clone()),
            ("node-b".to_string(), node.addr.clone()),
        ];
        let discovery = start_mock_discovery(roster, 2).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"o 0 2 1 1 1 1\nabcd").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "O 2 S S");
        assert_eq!(node.multi_set_sizes(), vec![2], "each key once, not twice");
        assert_eq!(node.entry(b"", b"a"), Some(b"b".to_vec()));
        assert_eq!(node.entry(b"", b"c"), Some(b"d".to_vec()));

        // The retry after a per-key `W` rebuilds the frame the same way.
        node.multi_set_sizes.lock().unwrap().clear();
        node.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"o 0 2 1 1 1 1\nefgh").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "O 2 S S");
        assert_eq!(
            node.multi_set_sizes(),
            vec![2, 1],
            "retry: only the refused key"
        );
    }

    #[test]
    fn batch_plans_file_a_key_once_per_address_even_when_names_share_one() {
        // node-a and node-b share addr-1; replication 3 makes every key's
        // top-3 the whole roster, so ranks hit addr-1 twice.
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), "addr-1".to_string()),
                ("node-b".to_string(), "addr-1".to_string()),
                ("node-c".to_string(), "addr-2".to_string()),
            ],
            3,
        );
        let keys: Vec<Bytes> = (0..8).map(|i| Bytes::from(format!("key-{i}"))).collect();

        let (missing, groups) = plan_multi_set(&ring, b"", &keys, 0..keys.len());
        assert!(missing.is_empty());
        assert_eq!(groups.len(), 2);
        for (addr, legs) in &groups {
            let positions: Vec<usize> = legs.iter().map(|&(position, _)| position).collect();
            assert_eq!(positions, (0..keys.len()).collect::<Vec<_>>(), "{addr}");
        }
        // The primary flag is the one the best-ranked name gave it.
        let mut top = Vec::new();
        for (position, key) in keys.iter().enumerate() {
            ring.rank_owners(NamespaceHash::of(b""), key, 3, &mut top);
            let primary_addr = ring.nodes[top[0].1].1.as_str();
            for (addr, legs) in &groups {
                let leg = legs.iter().find(|&&(p, _)| p == position).unwrap();
                assert_eq!(leg.1, addr == primary_addr, "key {position} at {addr}");
            }
        }

        // The same for a touch batch with no `G` and no expiry, where every
        // owner's share is one plain group.
        let (missing, touch_groups) =
            plan_multi_touch(&ring, b"", &keys, 0..keys.len(), Some(30), false);
        assert!(missing.is_empty());
        for group in &touch_groups {
            assert_eq!(group.legs.len(), keys.len(), "{}", group.addr);
        }
    }

    #[test]
    fn a_two_name_ring_on_one_address_sends_a_key_once_in_its_sub_frame() {
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), "addr-1".to_string()),
                ("node-b".to_string(), "addr-1".to_string()),
            ],
            2,
        );
        let keys = [Bytes::from_static(b"k")];
        let values = [Bytes::from_static(b"vv")];
        let (_, groups) = plan_multi_set(&ring, b"ns", &keys, 0..1);
        assert_eq!(groups.len(), 1);
        let (addr, legs) = &groups[0];
        assert_eq!(addr, "addr-1");
        assert_eq!(legs, &vec![(0, true)]);
        let group_keys: Vec<Bytes> = legs.iter().map(|&(p, _)| keys[p].clone()).collect();
        let group_values: Vec<Bytes> = legs.iter().map(|&(p, _)| values[p].clone()).collect();
        let frame = frame_multi_set(b"ns", &group_keys, &group_values, Some(5));
        let expected = format!("o 2 1 1 2 5 {TAG_PLACEHOLDER}\nnskvv");
        assert_eq!(&frame[..], expected.as_bytes());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn routes_by_the_same_ring_as_the_cluster() {
        // R=1: each key lands on exactly the node HRW names.
        let (nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            1,
        );

        for index in 0..16u8 {
            let key = format!("key-{index}");
            let frame = format!("S {} 1\n{key}v", key.len());
            stream.write_all(frame.as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

            let owner = &ring.owners(b"", key.as_bytes())[0];
            let (on_owner, on_other) = if *owner == nodes[0].addr {
                (&nodes[0], &nodes[1])
            } else {
                (&nodes[1], &nodes[0])
            };
            assert!(
                on_owner.entry(b"", key.as_bytes()).is_some(),
                "{key} misplaced"
            );
            assert!(
                on_other.entry(b"", key.as_bytes()).is_none(),
                "{key} duplicated"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pipelined_responses_come_back_in_request_order() {
        // R=1 and a slow first-request owner: the second request (owned
        // by the fast node) completes upstream first, but the client
        // must still see the responses in request order.
        let (nodes, proxy) = cluster(1).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            1,
        );
        // Two keys owned by different nodes.
        let key_on = |node_index: usize| -> String {
            for index in 0..64u32 {
                let key = format!("k{index}");
                if ring.owners(b"", key.as_bytes())[0] == nodes[node_index].addr {
                    return key;
                }
            }
            panic!("no key found for node {node_index}");
        };
        let slow_key = key_on(0);
        let fast_key = key_on(1);

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        for key in [&slow_key, &fast_key] {
            let frame = format!("S {} 2\n{key}vv", key.len());
            stream.write_all(frame.as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }

        *nodes[0].get_delay.lock().unwrap() = Duration::from_millis(150);

        let start = std::time::Instant::now();
        let frames = format!(
            "G {} 1\n{slow_key}G {} 2\n{fast_key}",
            slow_key.len(),
            fast_key.len()
        );
        // Tags: untagged client — order alone matters.
        let frames = frames.replace(" 1\n", &format!(" {}\n", slow_key.len()));
        let _ = frames;
        let mut request = format!("G {}\n{slow_key}", slow_key.len()).into_bytes();
        request.extend_from_slice(format!("G {}\n{fast_key}", fast_key.len()).as_bytes());
        stream.write_all(&request).await.unwrap();

        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        let _ = buf.split_to(2);
        let first_arrived = start.elapsed();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        let _ = buf.split_to(2);

        // The slow response arrived first (order held) and took at least
        // the injected delay — proving the fast one waited rather than
        // overtaking.
        assert!(first_arrived >= Duration::from_millis(140));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_wrong_node_answer_is_retried_after_a_refresh_not_forwarded() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        nodes[0].wrong_node_once.store(true, Ordering::SeqCst);
        nodes[1].wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
    }

    // Issue #2308: a replica leg that answers `W` refreshes the ring once and
    // sends the write to the owners the refreshed ring adds, before the
    // client is answered.

    /// Two nodes at R=2 behind a proxy, with `primary` the primary of every
    /// key in `keys`; `swap_in_added` lists a new node in place of the
    /// replica, which the proxy sees only once it refreshes.
    struct FollowUpCluster {
        primary: MockNode,
        replica: MockNode,
        discovery: MockDiscoveryHandle,
        proxy: String,
        context: Arc<ProxyContext>,
        keys: Vec<String>,
    }

    impl FollowUpCluster {
        async fn start(key_count: usize) -> Self {
            Self::start_with(key_count, 2).await
        }

        async fn start_with(key_count: usize, replication: usize) -> Self {
            let node_a = MockNode::start().await;
            let node_b = MockNode::start().await;
            let roster = vec![
                ("node-a".to_string(), node_a.addr.clone()),
                ("node-b".to_string(), node_b.addr.clone()),
            ];
            let ring = RingView::new(roster.clone(), replication);
            let keys: Vec<String> = (0..)
                .map(|i| format!("k{i}"))
                .filter(|key| ring.owners(b"", key.as_bytes())[0] == node_a.addr)
                .take(key_count)
                .collect();
            let discovery = start_mock_discovery_handle(roster, replication).await;
            let (proxy, _drain, context) =
                start_proxy_with_drain(&discovery.addr, None, 64, None).await;
            // Past the minimum interval between forced fetches, so the
            // follow-up's refresh is not folded into the boot fetch.
            sleep(Duration::from_millis(250)).await;
            Self {
                primary: node_a,
                replica: node_b,
                discovery,
                proxy,
                context,
                keys,
            }
        }

        async fn swap_in_added(&self) -> MockNode {
            let added = MockNode::start().await;
            *self.discovery.roster.lock().unwrap() = vec![
                ("node-a".to_string(), self.primary.addr.clone()),
                ("node-added".to_string(), added.addr.clone()),
            ];
            added
        }

        /// Lists two new nodes in place of both, so both owners of every
        /// key change.
        async fn swap_in_two_new(&self) -> [MockNode; 2] {
            let first = MockNode::start().await;
            let second = MockNode::start().await;
            *self.discovery.roster.lock().unwrap() = vec![
                ("node-new-1".to_string(), first.addr.clone()),
                ("node-new-2".to_string(), second.addr.clone()),
            ];
            [first, second]
        }

        fn refusals(&self) -> u64 {
            self.context
                .replica_refusals_total
                .load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    fn follow_up_set_request(keys: &[String]) -> Vec<u8> {
        let mut request = format!("o 0 {}", keys.len());
        for key in keys {
            request.push_str(&format!(" {} 1", key.len()));
        }
        request.push('\n');
        for key in keys {
            request.push_str(key);
            request.push('v');
        }
        request.into_bytes()
    }

    fn follow_up_touch_request(keys: &[String], ttl: u64) -> Vec<u8> {
        let mut request = format!("y 0 {}", keys.len());
        for key in keys {
            request.push_str(&format!(" {}", key.len()));
        }
        request.push_str(&format!(" {ttl}\n"));
        for key in keys {
            request.push_str(key);
        }
        request.into_bytes()
    }

    fn set_request(key: &str, value: &str) -> Vec<u8> {
        format!("S {} {}\n{key}{value}", key.len(), value.len()).into_bytes()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_set_reaches_the_added_owner_before_the_client_is_answered() {
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;

        stream.write_all(&set_request(&key, "v")).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(added.entry(b"", key.as_bytes()), Some(b"v".to_vec()));
        assert_eq!(
            cluster.primary.entry(b"", key.as_bytes()),
            Some(b"v".to_vec())
        );
        assert_eq!(cluster.replica.entry(b"", key.as_bytes()), None);
        assert_eq!(cluster.refusals(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_set_sends_nothing_more_when_the_refreshed_ring_is_unchanged() {
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        let fetches = cluster.discovery.roster_fetches.load(Ordering::SeqCst);
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;

        stream.write_all(&set_request(&key, "v")).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(
            cluster.discovery.roster_fetches.load(Ordering::SeqCst),
            fetches + 1,
            "one forced fetch"
        );
        // The mock records a stored set only: a resend would have been
        // stored, its one `W` used up.
        assert!(
            cluster.replica.set_ttls().is_empty(),
            "the replica is not sent it again"
        );
        assert_eq!(cluster.primary.set_ttls().len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_increments_replicated_result_reaches_the_added_owner() {
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;
        stream.write_all(&set_request(&key, "41")).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;

        stream
            .write_all(format!("i 0 {} 1\n{key}", key.len()).as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"42");
        assert_eq!(added.entry(b"", key.as_bytes()), Some(b"42".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_reaches_the_added_owner() {
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;
        stream.write_all(&set_request(&key, "v")).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;
        added
            .store
            .lock()
            .unwrap()
            .insert((Vec::new(), key.as_bytes().to_vec()), b"stale".to_vec());

        stream
            .write_all(format!("D {}\n{key}", key.len()).as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
        assert_eq!(
            added.entry(b"", key.as_bytes()),
            None,
            "the added owner kept the deleted key"
        );
    }

    /// Issue #2341: the increment's result is refused by the old replica
    /// after a delete pipelined behind it was already routed by the
    /// refreshed ring. The follow-up to the added owner must not land on
    /// top of that delete.
    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_pipelined_behind_a_refused_increment_is_not_undone_by_its_follow_up() {
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;
        stream.write_all(&set_request(&key, "41")).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        *cluster.replica.wrong_node_delay.lock().unwrap() = Duration::from_millis(400);
        let added = cluster.swap_in_added().await;

        stream
            .write_all(format!("i 0 {} 1\n{key}", key.len()).as_bytes())
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while cluster.primary.incrs.load(Ordering::SeqCst) == 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the primary applies the increment");
        // Another refresh (a periodic fetch, another connection's `W`)
        // publishes the new ring while the old replica has yet to answer.
        force_refresh(&cluster.context).await;
        stream
            .write_all(format!("D {}\n{key}", key.len()).as_bytes())
            .await
            .unwrap();

        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"42");
        // `N` when the refreshed ring ranks the added node first: it never
        // had the key, and the delete reaches node-a as the other owner.
        let deleted = read_line(&mut stream, &mut buf).await.unwrap();
        assert!(deleted == "D" || deleted == "N", "{deleted}");
        assert_eq!(cluster.primary.entry(b"", key.as_bytes()), None);
        assert_eq!(
            added.entry(b"", key.as_bytes()),
            None,
            "the increment's follow-up brought the deleted key back on the added owner"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_conditional_writes_result_reaches_the_added_owner() {
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;

        stream
            .write_all(format!("k 0 {} 1 A\n{key}v", key.len()).as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(added.entry(b"", key.as_bytes()), Some(b"v".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_batched_set_reaches_the_added_owner_in_one_frame() {
        let cluster = FollowUpCluster::start(20).await;
        cluster
            .replica
            .wrong_frame_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;

        stream
            .write_all(&follow_up_set_request(&cluster.keys))
            .await
            .unwrap();
        let reply = read_line(&mut stream, &mut buf).await.unwrap();
        assert_eq!(reply, format!("O 20{}", " S".repeat(20)));
        for key in &cluster.keys {
            assert_eq!(
                added.entry(b"", key.as_bytes()),
                Some(b"v".to_vec()),
                "{key}"
            );
        }
        assert_eq!(
            added.multi_set_sizes(),
            vec![20],
            "one frame with every key"
        );
        assert!(added.set_ttls().is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_batched_touch_reaches_the_added_owner() {
        let cluster = FollowUpCluster::start(20).await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;
        stream
            .write_all(&follow_up_set_request(&cluster.keys))
            .await
            .unwrap();
        read_line(&mut stream, &mut buf).await.unwrap();
        cluster
            .replica
            .wrong_frame_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;
        for key in &cluster.keys {
            added
                .store
                .lock()
                .unwrap()
                .insert((Vec::new(), key.as_bytes().to_vec()), b"v".to_vec());
        }

        stream
            .write_all(&follow_up_touch_request(&cluster.keys, 30))
            .await
            .unwrap();
        assert_eq!(
            read_line(&mut stream, &mut buf).await.unwrap(),
            format!("Y 20{}", " S".repeat(20))
        );
        assert_eq!(added.touches(), vec![(Some(30), false); 20]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_expiring_batched_touch_expires_the_keys_on_the_added_owner() {
        let cluster = FollowUpCluster::start(20).await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;
        stream
            .write_all(&follow_up_set_request(&cluster.keys))
            .await
            .unwrap();
        read_line(&mut stream, &mut buf).await.unwrap();
        cluster
            .replica
            .wrong_frame_once
            .store(true, Ordering::SeqCst);
        let added = cluster.swap_in_added().await;
        for key in &cluster.keys {
            added
                .store
                .lock()
                .unwrap()
                .insert((Vec::new(), key.as_bytes().to_vec()), b"v".to_vec());
        }

        stream
            .write_all(&follow_up_touch_request(&cluster.keys, 0))
            .await
            .unwrap();
        assert_eq!(
            read_line(&mut stream, &mut buf).await.unwrap(),
            format!("Y 20{}", " S".repeat(20))
        );
        assert_eq!(added.touches(), vec![(Some(0), false); 20]);
        for key in &cluster.keys {
            assert_eq!(added.entry(b"", key.as_bytes()), None, "{key} not expired");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_set_whose_primary_and_replica_both_refuse_reaches_each_new_owner_once() {
        // The primary's `W` re-fans the write over the refreshed ring, which
        // reaches the new owners itself: the replica's refusal must not send
        // it to them as well.
        let cluster = FollowUpCluster::start(1).await;
        let key = cluster.keys[0].clone();
        cluster
            .primary
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        cluster
            .replica
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        let new_owners = cluster.swap_in_two_new().await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;

        stream.write_all(&set_request(&key, "v")).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        for node in &new_owners {
            assert_eq!(node.entry(b"", key.as_bytes()), Some(b"v".to_vec()));
            assert_eq!(node.set_ttls().len(), 1);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batched_set_whose_primary_and_replica_both_refuse_reaches_each_new_owner_once() {
        let cluster = FollowUpCluster::start(20).await;
        cluster
            .primary
            .wrong_frame_once
            .store(true, Ordering::SeqCst);
        cluster
            .replica
            .wrong_frame_once
            .store(true, Ordering::SeqCst);
        let new_owners = cluster.swap_in_two_new().await;
        let (mut stream, mut buf) = connect_and_auth(&cluster.proxy).await;

        stream
            .write_all(&follow_up_set_request(&cluster.keys))
            .await
            .unwrap();
        assert_eq!(
            read_line(&mut stream, &mut buf).await.unwrap(),
            format!("O 20{}", " S".repeat(20))
        );
        for node in &new_owners {
            for key in &cluster.keys {
                assert_eq!(
                    node.entry(b"", key.as_bytes()),
                    Some(b"v".to_vec()),
                    "{key}"
                );
            }
            assert_eq!(node.multi_set_sizes(), vec![20], "one frame");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_replica_leg_answered_w_is_counted_while_the_write_still_succeeds() {
        // A refused replica leg never changes the client's answer (the
        // primary decides), so it used to leave no trace at all — the one
        // place a stale owner after a membership change could have been
        // seen from the proxy. It is now counted, for S and D alike.
        let node_a = MockNode::start().await;
        let node_b = MockNode::start().await;
        let roster = vec![
            ("node-a".to_string(), node_a.addr.clone()),
            ("node-b".to_string(), node_b.addr.clone()),
        ];
        let discovery = start_mock_discovery(roster.clone(), 2).await;
        let (proxy, _drain, context) = start_proxy_with_drain(&discovery, None, 64, None).await;
        let owners = RingView::new(roster, 2).owners(b"", b"k");
        let (primary, replica) = if owners[0] == node_a.addr {
            (&node_a, &node_b)
        } else {
            (&node_b, &node_a)
        };
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        replica.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(primary.entry(b"", b"k"), Some(b"v".to_vec()));
        assert_eq!(replica.entry(b"", b"k"), None);
        assert_eq!(
            context
                .replica_refusals_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );

        replica.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"D 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
        assert_eq!(
            context
                .replica_refusals_total
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );

        // An accepted leg is not counted.
        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(
            context
                .replica_refusals_total
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clear_fans_out_to_every_member() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream
            .write_all(b"s 5 1 1\nuserskvS 1 1\nkvc 5\nusersg 5 1\nuserskG 1\nkF\nG 1\nk")
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "C");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        let _ = buf.split_to(1);
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "C");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");

        for node in &nodes {
            assert_eq!(node.cleared.load(Ordering::SeqCst), 1);
            assert_eq!(node.flushed.load(Ordering::SeqCst), 1);
            assert_eq!(node.len(), 0);
        }
    }

    /// A proxy over one live node and one node that refuses connections,
    /// replication 2: the dead node is the replica of about half the keys
    /// and the primary of the rest.
    async fn proxy_with_a_dead_replica() -> (MockNode, String) {
        let live = MockNode::start().await;
        let dead_addr = DEAD_NODE_ADDR.to_string();
        let roster = vec![
            ("node-live".to_string(), live.addr.clone()),
            ("node-dead".to_string(), dead_addr),
        ];
        let discovery = start_mock_discovery(roster, 2).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        (live, proxy)
    }

    /// `o` (`touch: false`) or `y` of `keys` one-byte-value keys.
    fn multi_write_frame(keys: usize, touch: bool) -> Vec<u8> {
        let mut header = format!("{} 0 {keys}", if touch { "y" } else { "o" });
        let mut body = String::new();
        for i in 0..keys {
            if touch {
                header.push_str(" 4");
                body.push_str(&format!("k{i:03}"));
            } else {
                header.push_str(" 4 1");
                body.push_str(&format!("k{i:03}v"));
            }
        }
        if touch {
            header.push_str(" 30");
        }
        header.push('\n');
        format!("{header}{body}").into_bytes()
    }

    fn replica_warn_lines() -> u64 {
        REPLICA_WARN_LINES_WRITTEN.with(std::cell::Cell::get)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_dead_replica_costs_one_warning_line_per_multi_key_request_not_one_per_key() {
        // Issue #1162: the failed replica legs of an `o` or `y` were each
        // logged, so one 200-key `o` against a dead node wrote 109 lines.
        // A request now writes one line for its failed legs (plus one for
        // its retry pass, where a dead primary sends it).
        let (live, proxy) = proxy_with_a_dead_replica().await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        for touch in [false, true] {
            let before = replica_warn_lines();
            stream
                .write_all(&multi_write_frame(200, touch))
                .await
                .unwrap();
            let reply = read_line(&mut stream, &mut buf).await.unwrap();
            let kind = if touch { "Y 200" } else { "O 200" };
            assert!(reply.starts_with(kind), "{reply}");
            let lines = replica_warn_lines() - before;
            assert!(
                (1..=2).contains(&lines),
                "{kind} wrote {lines} replica warning lines for 200 keys"
            );
        }
        drop(live);
    }

    #[test]
    fn replica_warnings_past_the_budget_are_counted_not_written() {
        // Issue #1162: a node that stays down fails a leg of every write,
        // and every site that logs one (the single-key writes and touches,
        // the replica fan-out, the multi-key groups) goes through
        // `log_replica_warning`. Past `REPLICA_WARN_LINES_PER_SECOND` in a
        // window a line is only counted; the count leads the first line
        // of the next window.
        for _ in 0..200 {
            log_replica_warning(format_args!("WARN replica write to 10.0.0.1:8356 failed"));
        }
        assert_eq!(
            replica_warn_lines(),
            u64::from(REPLICA_WARN_LINES_PER_SECOND)
        );
        let later = Instant::now() + Duration::from_secs(2);
        let admitted = REPLICA_WARN_LOG.with(|log| log.admit_at(later));
        assert_eq!(
            admitted,
            Some(200 - u64::from(REPLICA_WARN_LINES_PER_SECOND))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn tagged_clients_get_their_tags_echoed() {
        let (_nodes, proxy) = cluster(2).await;
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();

        stream.write_all(b"A 1 T\nx").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "OnT");

        stream
            .write_all(b"S 1 1 7\nkvG 1 8\nkD 1 9\nkc 5 10\nusers")
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 7");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 8");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        let _ = buf.split_to(1);
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D 9");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "C 10");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn auth_is_required_when_a_secret_is_configured() {
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, Some("s3cret"), 64).await;

        // Wrong secret: En, closed.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        stream.write_all(b"A 5\nwrong").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "En");

        // Wrong secret from a client that asked for tags (with and without
        // the retry capability): the refusal echoes the `T`, as a node's.
        for frame in [&b"A 5 T\nwrong"[..], &b"A 5 T R\nwrong"[..]] {
            let mut stream = TcpStream::connect(&proxy).await.unwrap();
            let mut buf = BytesMut::new();
            stream.write_all(frame).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "EnT");
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).await.unwrap();
            assert!(rest.is_empty(), "closed after the refusal: {rest:?}");
        }

        // No auth at all: E, closed.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        stream.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // Right secret: works end to end.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        stream
            .write_all(b"A 6\ns3cretS 1 1\nkvG 1\nk")
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
    }

    /// Pre-auth bound: with a secret configured, a frame that declares
    /// more than `PREAUTH_MAX_BYTES` is refused from its header alone —
    /// before any of its body is buffered — and so is a header that runs
    /// past the bound without ever ending its line.
    #[tokio::test(flavor = "current_thread")]
    async fn an_unauthenticated_connection_cannot_make_the_proxy_buffer_more_than_the_preauth_bound()
     {
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, Some("s3cret"), 64).await;

        // A huge declared secret: answered `E` on the header, with none of
        // the body sent.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        stream.write_all(b"A 1000000\n").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // Same for a big request frame sent before authenticating.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        stream.write_all(b"S 1 500000\n").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // A header that never ends its line.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        stream
            .write_all(&vec![b'x'; PREAUTH_MAX_BYTES + 1])
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // The bound is pre-auth only: once authenticated, a frame well
        // past it is served.
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        let mut frame = b"A 6\ns3cretS 1 10000\nk".to_vec();
        frame.extend_from_slice(&vec![b'v'; 10_000]);
        stream.write_all(&frame).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
    }

    /// Pre-auth deadline: `IDLE_TIMEOUT` resets on every read, so a peer
    /// trickling bytes of an `A` frame just under it never finished
    /// authenticating and was never dropped. The fixed `AUTH_DEADLINE`
    /// closes it no matter how steadily it trickles.
    #[tokio::test(flavor = "current_thread")]
    async fn an_unauthenticated_connection_that_trickles_is_closed_at_the_auth_deadline() {
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, Some("s3cret"), 64).await;

        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let started = std::time::Instant::now();
        stream.write_all(b"A 1000\n").await.unwrap();
        let mut closed = false;
        while started.elapsed() < AUTH_DEADLINE * 5 {
            sleep(AUTH_DEADLINE / 4).await;
            // One byte at a time, well inside any per-read idle bound.
            if stream.write_all(b"x").await.is_err() {
                closed = true;
                break;
            }
            let mut probe = [0u8; 1];
            if let Ok(Ok(0)) = timeout(Duration::from_millis(5), stream.read(&mut probe)).await {
                closed = true;
                break;
            }
        }
        assert!(closed, "the trickling connection was never closed");
        assert!(
            started.elapsed() < AUTH_DEADLINE * 4,
            "closed only after {:?}",
            started.elapsed()
        );
    }

    /// Every `W` path nudges the refresher, and each fetch is a full `L`
    /// plus announce round. A burst of forced refreshes used to drive one
    /// fetch per nudge back to back; now they are spaced by
    /// `MIN_FORCED_REFRESH_INTERVAL` and the nudges in between coalesce —
    /// while every caller still gets its refresh.
    #[tokio::test(flavor = "current_thread")]
    async fn a_burst_of_forced_refreshes_is_coalesced_into_few_roster_fetches() {
        let node = MockNode::start().await;
        let discovery =
            start_mock_discovery_handle(vec![("node-a".to_string(), node.addr.clone())], 1).await;
        let (_proxy, _drain, context) =
            start_proxy_with_drain(&discovery.addr, None, 64, None).await;
        let baseline = discovery.roster_fetches.load(Ordering::SeqCst);

        let window = MIN_FORCED_REFRESH_INTERVAL * 10;
        let started = std::time::Instant::now();
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let context = Arc::clone(&context);
            callers.spawn(async move {
                let mut calls = 0usize;
                while started.elapsed() < window {
                    force_refresh(&context).await;
                    calls += 1;
                }
                calls
            });
        }
        let mut calls = 0;
        while let Some(done) = callers.join_next().await {
            calls += done.unwrap();
        }

        let fetches = discovery.roster_fetches.load(Ordering::SeqCst) - baseline;
        // One fetch per interval at most (plus slack for the window's
        // edges); unthrottled, a localhost mock answers hundreds.
        assert!(fetches <= 13, "{fetches} roster fetches in {window:?}");
        assert!(
            calls > fetches,
            "{calls} forced refreshes should outnumber the {fetches} fetches they were coalesced into"
        );
    }

    /// An identical roster is not republished (a `ring` subscriber isn't
    /// woken for nothing), yet `force_refresh` still returns as soon as
    /// the fetch completes rather than waiting out `UPSTREAM_IO_TIMEOUT`
    /// for a change that will never come.
    #[tokio::test(flavor = "current_thread")]
    async fn force_refresh_of_an_identical_roster_returns_promptly_without_republishing() {
        let node = MockNode::start().await;
        let discovery =
            start_mock_discovery_handle(vec![("node-a".to_string(), node.addr.clone())], 1).await;
        let (_proxy, _drain, context) =
            start_proxy_with_drain(&discovery.addr, None, 64, None).await;
        let mut ring = context.ring.clone();
        ring.mark_unchanged();
        let before = discovery.roster_fetches.load(Ordering::SeqCst);

        let started = std::time::Instant::now();
        force_refresh(&context).await;

        assert!(
            started.elapsed() < UPSTREAM_IO_TIMEOUT / 2,
            "force_refresh took {:?}",
            started.elapsed()
        );
        assert_eq!(
            discovery.roster_fetches.load(Ordering::SeqCst),
            before + 1,
            "the forced refresh did fetch"
        );
        assert!(
            !ring.has_changed().unwrap(),
            "an identical roster must not wake ring subscribers"
        );
    }

    /// The other side of the same change: a roster that did change is
    /// published, and the first forced refresh after the change is not
    /// delayed past the minimum interval.
    #[tokio::test(flavor = "current_thread")]
    async fn force_refresh_publishes_a_changed_roster_promptly() {
        let node_a = MockNode::start().await;
        let node_b = MockNode::start().await;
        let discovery =
            start_mock_discovery_handle(vec![("node-a".to_string(), node_a.addr.clone())], 1).await;
        let (_proxy, _drain, context) =
            start_proxy_with_drain(&discovery.addr, None, 64, None).await;
        let mut ring = context.ring.clone();
        ring.mark_unchanged();
        assert_eq!(current_ring(&context).unwrap().nodes.len(), 1);

        discovery
            .roster
            .lock()
            .unwrap()
            .push(("node-b".to_string(), node_b.addr.clone()));
        let started = std::time::Instant::now();
        force_refresh(&context).await;

        assert!(
            started.elapsed() < UPSTREAM_IO_TIMEOUT / 2,
            "force_refresh took {:?}",
            started.elapsed()
        );
        assert_eq!(current_ring(&context).unwrap().nodes.len(), 2);
        assert!(ring.has_changed().unwrap());
    }

    /// Issue #1241: the announce fan-out ends only when the slowest
    /// replica has answered or timed out, and the refresher used to await
    /// it before it read a forced-refresh request. With one of the two
    /// discovery replicas black-holed, a refresh requested while that
    /// announce was pending waited for it to time out; it now waits only
    /// for the minimum interval between forced fetches, and the live
    /// replica is still announced to.
    #[tokio::test(flavor = "current_thread")]
    async fn a_black_holed_discovery_replica_does_not_hold_up_a_forced_refresh() {
        let node = MockNode::start().await;
        let live =
            start_mock_discovery_handle(vec![("node-a".to_string(), node.addr.clone())], 1).await;
        let black_hole = start_black_hole_node().await;
        let (ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, refresh_rx) = mpsc::channel(16);
        let (_drain_tx, drain_rx) = watch::channel(false);
        tokio::spawn(run_refresher(
            RefresherConfig {
                // The black hole first: its announce is the one pending.
                discovery: vec![black_hole, live.addr.clone()],
                secret: None,
                tls_connector: None,
                announce: Some((
                    ProxyIdentity {
                        name: "proxy-under-test".to_string(),
                        token: "tk-announce".to_string(),
                    },
                    0,
                )),
                drain: drain_rx,
                ip_in_flight_share: ip_in_flight_share(DEFAULT_MAX_IN_FLIGHT_BYTES),
            },
            ring_tx,
            refresh_rx,
            Arc::new(SharedBackends::new()),
        ));
        let mut ring = ring_rx;
        timeout(UPSTREAM_IO_TIMEOUT, ring.wait_for(Option::is_some))
            .await
            .expect("the first fetch lands")
            .unwrap();

        // The first fetch is in; the announce to the black hole is now
        // pending for a whole `UPSTREAM_IO_TIMEOUT`.
        let (waiter, done) = oneshot::channel();
        let started = std::time::Instant::now();
        refresh_tx.send(waiter).await.unwrap();
        timeout(UPSTREAM_IO_TIMEOUT, done)
            .await
            .expect("the forced refresh completes")
            .unwrap();
        assert!(
            started.elapsed() < UPSTREAM_IO_TIMEOUT / 2,
            "the forced refresh waited {:?} for the announce",
            started.elapsed()
        );
        assert!(
            live.announces.load(Ordering::SeqCst) >= 1,
            "the live replica is announced to all the same"
        );
    }

    /// No-secret mode is untouched by the pre-auth bounds: a connection
    /// that has sent nothing for longer than `AUTH_DEADLINE` still works,
    /// and may send frames past `PREAUTH_MAX_BYTES` without an `A`.
    #[tokio::test(flavor = "current_thread")]
    async fn without_a_secret_the_preauth_bounds_do_not_apply() {
        let (_nodes, proxy) = cluster(1).await;

        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        sleep(AUTH_DEADLINE + AUTH_DEADLINE / 2).await;
        let mut frame = b"S 1 10000\nk".to_vec();
        frame.extend_from_slice(&vec![b'v'; 10_000]);
        stream.write_all(&frame).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cluster_internal_commands_are_rejected() {
        let (_nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"M 1 1 0 2 1\nxyz").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn connections_over_the_budget_are_answered_busy() {
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, None, 1).await;

        let (_held, _buf) = connect_and_auth(&proxy).await;

        let mut second = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut second, &mut buf).await.unwrap(), "B");
    }

    /// Issue #1940: the busy reply dropped the socket right after the `B`,
    /// with the client's `A` frame (every SDK sends it the moment it
    /// connects) still unread, so the close was a reset rather than a FIN
    /// and could discard the `B`. Several dials, since each one races the
    /// client's `A` against the reply.
    #[tokio::test(flavor = "current_thread")]
    async fn an_over_budget_client_that_already_sent_its_auth_gets_busy_then_eof() {
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, None, 1).await;

        let (_held, _buf) = connect_and_auth(&proxy).await;

        for dial in 0..10 {
            let mut over_budget = TcpStream::connect(&proxy).await.unwrap();
            over_budget.write_all(b"A 1 T R\nx").await.unwrap();
            let mut response = Vec::new();
            timeout(UPSTREAM_IO_TIMEOUT, over_budget.read_to_end(&mut response))
                .await
                .expect("the over-budget connection must close promptly")
                .unwrap_or_else(|error| panic!("dial {dial}: reset after the B: {error}"));
            assert_eq!(response, b"B\n", "dial {dial}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn client_connections_share_one_backend_connection_per_node() {
        // Issue #110: the point of the multiplexing — N clients, still
        // exactly one proxy→node connection per node.
        let (nodes, proxy) = cluster(2).await;

        let (mut first, mut first_buf) = connect_and_auth(&proxy).await;
        let (mut second, mut second_buf) = connect_and_auth(&proxy).await;
        let (mut third, mut third_buf) = connect_and_auth(&proxy).await;

        for (stream, buf) in [
            (&mut first, &mut first_buf),
            (&mut second, &mut second_buf),
            (&mut third, &mut third_buf),
        ] {
            stream.write_all(b"S 1 1\nkv").await.unwrap();
            assert_eq!(read_line(stream, buf).await.unwrap(), "S");
            stream.write_all(b"G 1\nk").await.unwrap();
            assert_eq!(read_line(stream, buf).await.unwrap(), "V 1");
            read_exact_into(stream, buf, 1).await.unwrap();
            let _ = buf.split_to(1);
        }

        for node in &nodes {
            assert_eq!(
                node.auth_count.load(Ordering::SeqCst),
                1,
                "three clients must share one backend connection"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_shared_backend_connection_is_genuinely_pipelined() {
        // Issue #110: with #109's serial write-then-await-reply loop the
        // node never sees request N+1 before it answered N; the mock
        // flags bytes that arrive while a delayed request is still
        // unanswered.
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        *node.get_delay.lock().unwrap() = Duration::from_millis(100);
        stream.write_all(b"G 1\nkG 1\nkG 1\nk").await.unwrap();
        for _ in 0..3 {
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
            read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
            let _ = buf.split_to(1);
        }

        assert!(
            node.saw_pipelined.load(Ordering::SeqCst),
            "later requests must reach the node while an earlier one is still unanswered"
        );
    }

    /// Issue #2275: starts `run_backend` on one end of a loopback pair with
    /// `frames` already queued, so its writer finds them all waiting. The
    /// returned sender keeps the queue open; the other end plays the node.
    async fn backend_with_queued(
        frames: Vec<(Bytes, Expect)>,
    ) -> (
        TcpStream,
        Vec<oneshot::Receiver<io::Result<NodeReply>>>,
        mpsc::Sender<BackendRequest>,
    ) {
        let (proxy_end, node_end) = tcp_pair().await;
        let (sender, receiver) = mpsc::channel(frames.len().max(1));
        let mut replies = Vec::new();
        for (frame, expect) in frames {
            let (reply, reply_rx) = oneshot::channel();
            sender
                .try_send(BackendRequest {
                    frame,
                    expect,
                    reply,
                })
                .unwrap();
            replies.push(reply_rx);
        }
        let slot = Arc::new(tokio::sync::Mutex::new(None));
        tokio::spawn(run_backend(
            infra::MaybeTls::Plain(proxy_end),
            BytesMut::new(),
            receiver,
            BackendIdentity {
                addr: "node-under-test".to_string(),
                slot: Arc::downgrade(&slot),
                dialed: Arc::new(AtomicUsize::new(0)),
                own_id: 0,
                keepalive_interval: Duration::from_secs(3600),
                exit_log: Arc::new(BackendExitLog::new()),
            },
        ));
        (node_end, replies, sender)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn frames_already_queued_for_a_backend_go_out_in_one_write() {
        // Issue #2275: the writer wrote each frame's header and body with
        // writes of their own, two syscalls per request on the one loop
        // every request to this node passes through.
        BACKEND_WRITES.with(|writes| writes.set(0));
        let frames: Vec<(Bytes, Expect)> = (0..20)
            .map(|index| {
                (
                    frame_get(b"", format!("k{index:02}").as_bytes()),
                    Expect::Value,
                )
            })
            .collect();
        let (mut node, replies, _queue) = backend_with_queued(frames).await;

        let mut expected = Vec::new();
        for index in 0..20 {
            expected.extend_from_slice(format!("G 3 {index}\nk{index:02}").as_bytes());
        }
        let mut received = vec![0_u8; expected.len()];
        timeout(Duration::from_secs(5), node.read_exact(&mut received))
            .await
            .expect("every queued frame arrives")
            .unwrap();
        assert_eq!(received, expected, "in queue order, each with its own tag");
        assert_eq!(
            BACKEND_WRITES.with(|writes| writes.get()),
            1,
            "twenty short frames already queued are one write"
        );

        let mut answers = Vec::new();
        for index in 0..20 {
            answers.extend_from_slice(format!("N {index}\n").as_bytes());
        }
        node.write_all(&answers).await.unwrap();
        for reply in replies {
            let reply = timeout(Duration::from_secs(5), reply)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(reply, Ok(NodeReply::NotFound)), "{reply:?}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_that_meets_the_in_flight_cap_is_written_rather_than_waiting() {
        // Issue #2275: the reader takes each reserved slot off its queue
        // and waits for that frame's reply. A batch that waited for a slot
        // while holding frames it had reserved but not written would wait
        // for replies to frames the node never got: the in-flight cap is
        // reached with the first frame still unwritten.
        let count = MAX_BACKEND_IN_FLIGHT * 2 + 10;
        let frames: Vec<(Bytes, Expect)> = (0..count)
            .map(|index| {
                (
                    frame_get(b"", format!("{index:04}").as_bytes()),
                    Expect::Value,
                )
            })
            .collect();
        let (node, replies, _queue) = backend_with_queued(frames).await;

        let answer = tokio::spawn(async move {
            let mut node = node;
            let mut buf = BytesMut::new();
            for _ in 0..count {
                let line = read_line(&mut node, &mut buf).await.unwrap();
                let tag = line.rsplit(' ').next().unwrap().to_string();
                read_exact_into(&mut node, &mut buf, 4).await.unwrap();
                let _ = buf.split_to(4);
                node.write_all(format!("N {tag}\n").as_bytes())
                    .await
                    .unwrap();
            }
            node
        });
        for reply in replies {
            let reply = timeout(Duration::from_secs(5), reply)
                .await
                .expect("a full in-flight window is written, not held")
                .unwrap();
            assert!(matches!(reply, Ok(NodeReply::NotFound)), "{reply:?}");
        }
        let _node = answer.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_large_body_in_a_batch_is_written_from_its_own_buffer_in_order() {
        // Issue #2275 keeps issue #335: a body of BACKEND_WRITE_COPY_MAX or
        // more goes to the socket from the client's frame, not through the
        // batch's copy, and still between the frames around it.
        BACKEND_WRITES.with(|writes| writes.set(0));
        let value = vec![b'v'; BACKEND_WRITE_COPY_MAX];
        let frames = vec![
            (frame_get(b"", b"a"), Expect::Value),
            (frame_set(b"", b"b", &value, None), Expect::Stored),
            (frame_get(b"", b"c"), Expect::Value),
        ];
        let (mut node, replies, _queue) = backend_with_queued(frames).await;

        let mut expected = b"G 1 0\na".to_vec();
        expected.extend_from_slice(format!("S 1 {} 1\nb", value.len()).as_bytes());
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"G 1 2\nc");
        let mut received = vec![0_u8; expected.len()];
        timeout(Duration::from_secs(5), node.read_exact(&mut received))
            .await
            .expect("every queued frame arrives")
            .unwrap();
        assert!(received == expected, "the three frames, in order, intact");
        assert_eq!(
            BACKEND_WRITES.with(|writes| writes.get()),
            3,
            "the copied part before the body, the body, the copied part after"
        );

        node.write_all(b"N 0\nS 1\nN 2\n").await.unwrap();
        for reply in replies {
            let reply = timeout(Duration::from_secs(5), reply)
                .await
                .unwrap()
                .unwrap();
            assert!(reply.is_ok(), "{reply:?}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_dropped_shared_connection_is_redialed_transparently() {
        // Issue #110: a node closing the shared connection (idle
        // timeout, restart) fails the in-flight request's ordered
        // attempt; the retry path redials and the client still gets its
        // answer — for reads AND writes.
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        node.close_once.store(true, Ordering::SeqCst);
        stream.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");

        node.close_once.store(true, Ordering::SeqCst);
        stream.write_all(b"S 1 2\nkv2").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        assert_eq!(
            node.auth_count.load(Ordering::SeqCst),
            3,
            "each drop must cost exactly one redial"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_idle_shared_backend_connection_is_kept_alive_inside_the_nodes_idle_timeout() {
        // Issue #514: with no client connected to the proxy, nothing used
        // to flow on a shared backend connection, so the node's idle
        // timeout closed it and the first request after the quiet period
        // was written to a dead socket. The proxy now probes an idle
        // connection on its own, well inside that timeout: a node that
        // closes after 200 ms idle never gets to, and the next request —
        // a non-idempotent INCR, which must not be replayed once written
        // (#272/#497) — rides the same connection and succeeds first try.
        let node = MockNode::start().await;
        *node.close_when_idle_for.lock().unwrap() = Some(Duration::from_millis(200));
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let backends = Arc::new(SharedBackends::with_keepalive_interval(
            Duration::from_millis(50),
        ));
        let (proxy, context) = start_proxy_with_backends(&discovery, backends).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 7 1\ncounter1").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        // Three node idle timeouts with no client traffic at all.
        sleep(Duration::from_millis(600)).await;

        assert!(
            node.keepalives.load(Ordering::SeqCst) >= 4,
            "the proxy must probe the idle connection on its own (saw {} probes)",
            node.keepalives.load(Ordering::SeqCst)
        );
        assert_eq!(
            node.auth_count.load(Ordering::SeqCst),
            1,
            "the probes must keep the original connection open, not redial"
        );
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);

        stream.write_all(b"i 0 7 5\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"6");
        assert_eq!(node.incrs(), 1, "one attempt, on the kept-alive connection");
        assert_eq!(node.auth_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_backend_connection_the_node_closed_while_idle_is_found_by_the_keep_alive() {
        // Issue #514, the other half: a node that does close an idle
        // shared connection (restart, scale-in ahead of the proxy's
        // roster refresh) is noticed by the next keep-alive probe, not by
        // the next client request. The pool clears the slot on its own
        // with no client traffic, and the request that follows dials
        // fresh and reaches the node exactly once — even a non-idempotent
        // INCR, which used to be the request written to the dead socket
        // and, once written, could not be retried.
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let backends = Arc::new(SharedBackends::with_keepalive_interval(
            Duration::from_millis(50),
        ));
        let (proxy, context) = start_proxy_with_backends(&discovery, backends).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 7 1\ncounter1").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);

        // The next frame on the connection — the keep-alive probe, since
        // the client sends nothing — is answered by the node closing it.
        node.close_once.store(true, Ordering::SeqCst);
        timeout(Duration::from_secs(2), async {
            while context.backends.dialed.load(Ordering::Relaxed) != 0 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the keep-alive must find the closed connection with no client traffic");

        stream.write_all(b"i 0 7 5\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"6");
        assert_eq!(node.incrs(), 1, "one attempt, on a fresh connection");
        assert_eq!(
            node.auth_count.load(Ordering::SeqCst),
            2,
            "exactly one redial, made by the request rather than by the probe"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_backend_connection_the_node_closed_while_idle_is_noticed_before_the_next_request() {
        // The node closes the shared connection while it is idle, long
        // before the next keep-alive probe would be sent. The reader
        // used to be parked on the pending queue alone, so the close
        // went unseen and the next INCR was written into the dead
        // connection and answered `E` without ever reaching a node. Now
        // the EOF is noticed as it arrives: the slot is cleared with no
        // frame sent, and the INCR dials fresh and is applied once.
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let backends = Arc::new(SharedBackends::with_keepalive_interval(
            Duration::from_secs(60),
        ));
        let (proxy, context) = start_proxy_with_backends(&discovery, backends).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 7 1\ncounter1").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);

        node.close_now.notify_one();
        timeout(Duration::from_secs(2), async {
            while context.backends.dialed.load(Ordering::Relaxed) != 0 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the idle close must be noticed without a probe or a request");
        assert_eq!(
            node.keepalives.load(Ordering::SeqCst),
            0,
            "no keep-alive probe was due; the EOF itself was noticed"
        );

        stream.write_all(b"i 0 7 5\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"6");
        assert_eq!(node.incrs(), 1, "one attempt, on a fresh connection");
        assert_eq!(
            node.auth_count.load(Ordering::SeqCst),
            2,
            "exactly one redial, made by the request"
        );
    }

    // Issue #1892: a shared backend connection's read half on which the
    // race lands. The reader has just found its pending queue empty, and
    // inside its idle read — after that check, before the read returns —
    // the writer reserves a request (`reserve`) and the node's reply to it
    // starts to arrive. Later reads hand out the rest, then EOF.
    struct RacingBackendRead {
        pending: mpsc::Sender<u32>,
        reserve: Option<u32>,
        chunks: std::collections::VecDeque<&'static [u8]>,
    }

    impl tokio::io::AsyncRead for RacingBackendRead {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            if let Some(tag) = self.reserve.take() {
                self.pending.try_send(tag).unwrap();
            }
            if let Some(chunk) = self.chunks.pop_front() {
                buf.put_slice(chunk);
            }
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reply_that_arrives_as_the_idle_reader_finds_nothing_pending_is_read_as_the_reply() {
        // Issue #1892: the request is reserved after the reader saw its
        // queue empty and before its idle read, which returns the start of
        // that request's reply. That used to be taken for unsolicited data
        // and poisoned the connection under a request already written (an
        // `E` for an INCR/CAS). The data is that request's: its slot is
        // returned and its reply read on from the bytes already buffered.
        let (pending_tx, mut pending_rx) = mpsc::channel(MAX_BACKEND_IN_FLIGHT);
        let mut stream = RacingBackendRead {
            pending: pending_tx,
            reserve: Some(7),
            chunks: [&b"V 5 7\nhel"[..], &b"lo"[..]].into(),
        };
        let mut buf = BytesMut::new();

        assert_eq!(
            next_reply_slot(&mut stream, &mut buf, &mut pending_rx).await,
            Ok(Some(7)),
            "the data answers the request reserved meanwhile"
        );
        let reply = read_reply_and_shrink(&mut stream, &mut buf, 7, Expect::Value)
            .await
            .expect("the buffered bytes are the start of its reply");
        assert_eq!(reply, NodeReply::Value(Bytes::from_static(b"hello")));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn data_from_the_node_with_no_request_pending_still_poisons_the_connection() {
        // Issue #1892: checking the queue again once data arrives must not
        // let genuinely unsolicited bytes through. With nothing reserved
        // they are a desynced stream, not parsed against a later reply.
        let (pending_tx, mut pending_rx) = mpsc::channel::<u32>(MAX_BACKEND_IN_FLIGHT);
        let mut stream = RacingBackendRead {
            pending: pending_tx,
            reserve: None,
            chunks: [&b"V 5 7\nhello"[..]].into(),
        };
        let mut buf = BytesMut::new();

        assert_eq!(
            next_reply_slot(&mut stream, &mut buf, &mut pending_rx).await,
            Err("sent data with no request pending".to_string())
        );
    }

    #[test]
    fn a_flapping_backend_does_not_log_a_line_per_redial() {
        // The node closes every connection right after the handshake, so
        // the backoff resets and the exit line comes once per request.
        let flapping = BackendExitLog::new();
        let other = BackendExitLog::new();
        let start = tokio::time::Instant::now();
        let written = (0..1000)
            .map(|_| {
                backend_exit_lines(
                    &flapping,
                    "10.0.0.1:8356",
                    "INFO exit".to_string(),
                    false,
                    start,
                )
            })
            .map(|lines| lines.len())
            .sum::<usize>();
        assert_eq!(written, BACKEND_EXIT_LOG_LINES as usize);
        // Another address has its own budget.
        assert_eq!(
            backend_exit_lines(
                &other,
                "10.0.0.2:8356",
                "INFO exit".to_string(),
                false,
                start
            ),
            vec!["INFO exit".to_string()]
        );
        // The next window reports what was dropped ahead of the line.
        let later = start + BACKEND_EXIT_LOG_WINDOW;
        assert_eq!(
            backend_exit_lines(
                &flapping,
                "10.0.0.1:8356",
                "INFO exit".to_string(),
                false,
                later
            ),
            vec![
                "WARN 997 more backend connection lines for 10.0.0.1:8356 (not logged individually)"
                    .to_string(),
                "INFO exit".to_string()
            ]
        );
    }

    #[test]
    fn a_flapping_backend_cannot_hide_a_poisoned_connection() {
        // Issue #1824: ordinary exits spend the address's whole budget;
        // the WARN for a connection poisoned by a rejected frame still
        // gets written in the same window.
        let log = BackendExitLog::new();
        let addr = "10.0.0.1:8356";
        let start = tokio::time::Instant::now();
        for _ in 0..100 {
            backend_exit_lines(&log, addr, "INFO exit".to_string(), false, start);
        }
        let poison_line = backend_exit_log_line(addr, true, true);
        assert!(backend_exit_is_poison(true, true));
        assert!(!backend_exit_is_poison(true, false));
        assert!(!backend_exit_is_poison(false, true));
        assert_eq!(
            backend_exit_lines(&log, addr, poison_line.clone(), true, start),
            vec![poison_line.clone()]
        );
        // Poison lines are bounded too.
        let written = (0..100)
            .map(|_| backend_exit_lines(&log, addr, poison_line.clone(), true, start).len())
            .sum::<usize>();
        assert_eq!(written, BACKEND_EXIT_LOG_LINES as usize - 1);
    }

    #[test]
    fn an_exit_log_summary_is_taken_only_for_lines_that_were_counted() {
        let log = BackendExitLog::new();
        let addr = "10.0.0.1:8356";
        let start = tokio::time::Instant::now();
        assert_eq!(log.take_summary(addr), None);
        for _ in 0..BACKEND_EXIT_LOG_LINES {
            backend_exit_lines(&log, addr, "INFO exit".to_string(), false, start);
        }
        assert_eq!(log.take_summary(addr), None, "every line was written");
        backend_exit_lines(&log, addr, "INFO exit".to_string(), false, start);
        assert_eq!(
            log.take_summary(addr),
            Some(format!(
                "WARN 1 more backend connection lines for {addr} (not logged individually)"
            ))
        );
        assert_eq!(log.take_summary(addr), None, "the count was taken");
    }

    #[tokio::test(start_paused = true)]
    async fn logging_a_backend_exit_spends_the_addresss_budget() {
        let log = BackendExitLog::new();
        let addr = "10.0.0.1:8356";
        for _ in 0..BACKEND_EXIT_LOG_LINES + 2 {
            log_backend_exit(&log, addr, "INFO exit".to_string(), false);
        }
        assert_eq!(
            log.take_summary(addr),
            Some(format!(
                "WARN 2 more backend connection lines for {addr} (not logged individually)"
            ))
        );
    }

    #[test]
    fn a_failed_backend_dial_is_logged_with_the_plaintext_hint_under_its_own_budget() {
        // Issue #2260: a failed dial was never logged, so a TLS mismatch or
        // a refused secret showed only as `R`/`B` at the client.
        let log = BackendExitLog::new();
        let addr = "10.0.0.1:8356";
        let start = tokio::time::Instant::now();
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed mid-frame");
        // Ordinary exits spending their budget do not hide a dial failure.
        for _ in 0..100 {
            backend_exit_lines(&log, addr, "INFO exit".to_string(), false, start);
        }
        let lines = backend_dial_failure_lines(&log, addr, &None, &eof, start);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with(
                "WARN dial to backend 10.0.0.1:8356 failed: connection closed mid-frame"
            ),
            "{lines:?}"
        );
        assert!(lines[0].ends_with("is --tls-ca missing?)"), "{lines:?}");
        let (_acceptor, connector) = self_signed_tls();
        assert!(
            !backend_dial_failure_line(addr, &Some(connector), &eof).contains("--tls-ca"),
            "a TLS dial gets no plaintext hint"
        );
        // A dead address under load logs a bounded number of lines.
        let written = (0..1000)
            .map(|_| backend_dial_failure_lines(&log, addr, &None, &eof, start).len())
            .sum::<usize>();
        assert_eq!(written, BACKEND_EXIT_LOG_LINES as usize - 1);
        let later = start + BACKEND_EXIT_LOG_WINDOW;
        assert_eq!(
            backend_dial_failure_lines(&log, addr, &None, &eof, later)[0],
            backend_exit_summary(addr, 998)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_backend_dial_spends_the_addresss_dial_budget() {
        // A peer that hangs up on the handshake, as a TLS-only node does on
        // a plaintext dial.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let acceptor = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                drop(stream);
            }
        });
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(None).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });
        let reply = timeout(
            Duration::from_secs(10),
            context.backends.enqueue(
                &context,
                &addr,
                frame_set(b"", b"k", b"v", None),
                Expect::Stored,
            ),
        )
        .await
        .expect("enqueue is bounded by the dial timeout");
        let error = timeout(Duration::from_secs(10), reply)
            .await
            .expect("a failed dial resolves at once")
            .expect_err("the peer hung up on the handshake");
        assert!(request_not_sent(&error), "{error}");
        acceptor.abort();

        // The failure took one line of the address's dial budget.
        let log = context.backends.exit_log(&addr);
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "eof");
        let now = tokio::time::Instant::now();
        for _ in 1..BACKEND_EXIT_LOG_LINES {
            assert_eq!(
                backend_dial_failure_lines(&log, &addr, &None, &eof, now).len(),
                1
            );
        }
        assert!(
            backend_dial_failure_lines(&log, &addr, &None, &eof, now).is_empty(),
            "the failed dial was logged under the dial budget"
        );
    }

    #[test]
    fn the_last_suppressed_count_is_written_when_the_address_leaves_the_live_set() {
        // Issue #1824: the summary used to go out only ahead of the next
        // admitted line, so when the flapping stopped the final count
        // was never written.
        let backends = SharedBackends::new();
        let addr = "10.0.0.1:8356";
        let kept = "10.0.0.2:8356";
        let start = tokio::time::Instant::now();
        for a in [addr, kept] {
            let log = backends.exit_log(a);
            for _ in 0..10 {
                backend_exit_lines(&log, a, "INFO exit".to_string(), false, start);
            }
        }
        // 3 admitted, 7 counted per address; only the departed address
        // is reported, and only once.
        assert_eq!(
            backends.prune_exit_logs(&[kept.to_string()], start),
            vec![format!(
                "WARN 7 more backend connection lines for {addr} (not logged individually)"
            )]
        );
        assert!(
            backends
                .prune_exit_logs(&[kept.to_string()], start)
                .is_empty()
        );
        assert_eq!(backends.exit_logs.lock().unwrap().len(), 1);
    }

    #[test]
    fn the_last_suppressed_count_of_a_live_address_is_written_once_its_window_ends() {
        // Issue #1824: an address that stopped flapping but stays live
        // never admits another line to carry the summary, so the
        // periodic prune writes it once the window has ended.
        let backends = SharedBackends::new();
        let addr = "10.0.0.1:8356";
        let live = [addr.to_string()];
        let start = tokio::time::Instant::now();
        let log = backends.exit_log(addr);
        for _ in 0..10 {
            backend_exit_lines(&log, addr, "INFO exit".to_string(), false, start);
        }
        // Still inside the window: nothing yet, and the count is kept.
        assert!(backends.prune_exit_logs(&live, start).is_empty());
        let later = start + BACKEND_EXIT_LOG_WINDOW;
        assert_eq!(
            backends.prune_exit_logs(&live, later),
            vec![format!(
                "WARN 7 more backend connection lines for {addr} (not logged individually)"
            )]
        );
        assert!(backends.prune_exit_logs(&live, later).is_empty());
        assert_eq!(backends.exit_logs.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_backend_that_died_with_only_a_keep_alive_on_it_is_logged_at_info() {
        // Issue #514: WARN is reserved for a poison that failed a
        // client's request; an idle-side close found by the probe is
        // expected and logged at INFO, like a clean teardown.
        assert_eq!(
            backend_exit_log_line("10.0.0.1:8356", false, false),
            "INFO backend connection to 10.0.0.1:8356 closed; no callers remain"
        );
        assert_eq!(
            backend_exit_log_line("10.0.0.1:8356", true, false),
            "INFO backend connection to 10.0.0.1:8356 lost while idle; will redial on next request"
        );
        assert_eq!(
            backend_exit_log_line("10.0.0.1:8356", true, true),
            "WARN backend connection to 10.0.0.1:8356 poisoned; will redial on next request"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_poisoned_backend_task_eagerly_decrements_the_dialed_gauge() {
        // issue #192: previously the `dialed` gauge stayed counted for a
        // dead connection until some *later* caller's send against it
        // failed and `SharedBackends::enqueue` lazily noticed. Driving
        // `enqueue` directly (bypassing `call`'s automatic redial, which
        // would itself generate the "further traffic" that used to be
        // required) isolates that: the gauge must reach 0 on its own,
        // with nothing more ever sent to this node.
        let node = MockNode::start().await;
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(None).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });

        let reply = context
            .backends
            .enqueue(
                &context,
                &node.addr,
                frame_set(b"", b"k", b"v", None),
                Expect::Stored,
            )
            .await;
        assert!(matches!(reply.await, Ok(NodeReply::Stored)));
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);

        // The node drops the connection without replying to this next
        // request; nothing further is ever sent to it after that.
        node.close_once.store(true, Ordering::SeqCst);
        let reply = context
            .backends
            .enqueue(&context, &node.addr, frame_get(b"", b"k"), Expect::Value)
            .await;
        assert!(
            reply.await.is_err(),
            "the dropped connection must fail this request"
        );

        // Bounded poll: the backend task's own cleanup runs asynchronously
        // once it observes the closed connection, not synchronously with
        // the failed reply above.
        tokio::time::timeout(Duration::from_secs(5), async {
            while context.backends.dialed.load(Ordering::Relaxed) != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dialed gauge must reach 0 without any further traffic to the node");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pruning_drops_a_stale_addresss_slot_and_dial_failure_entries() {
        // Issue #220: `slots`/`dial_failures` must not accumulate one
        // entry per address the cluster has ever used — the roster
        // refresher prunes both maps against each fresh `RingView`.
        let node = MockNode::start().await;
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(None).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });

        // Dial address A and hold the slot the map hands back — this
        // stands in for a caller that grabbed the slot just before a
        // prune runs, per `slot()`'s own "an in-flight connection holds
        // its own Arc clone" contract.
        let slot_before_prune = context.backends.slot(&node.addr);
        let reply = context
            .backends
            .enqueue(
                &context,
                &node.addr,
                frame_set(b"", b"k", b"v", None),
                Expect::Stored,
            )
            .await;
        assert!(matches!(reply.await, Ok(NodeReply::Stored)));
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);

        // A synthetic dial-failure record for the same address (as if an
        // earlier dial attempt to it had failed) — prune must clear this
        // map too, not just `slots`.
        context.backends.note_dial_failure(&node.addr);
        {
            let slots = context.backends.slots.lock().unwrap();
            assert!(slots.contains_key(&node.addr));
            let failures = context.backends.dial_failures.lock().unwrap();
            assert!(failures.contains_key(&node.addr));
        }

        // Refresh to a ring that no longer includes A.
        let ring = RingView::new(vec![("other".to_string(), "127.0.0.1:1".to_string())], 1);
        context.backends.prune(&ring);

        {
            let slots = context.backends.slots.lock().unwrap();
            assert!(
                !slots.contains_key(&node.addr),
                "prune must drop the stale address's slot entry"
            );
            let failures = context.backends.dial_failures.lock().unwrap();
            assert!(
                !failures.contains_key(&node.addr),
                "prune must drop the stale address's dial-failure entry"
            );
        }

        // Pruning the map must not disturb the live connection itself —
        // the `dialed` gauge is untouched, and the connection captured
        // beforehand still serves requests normally.
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);
        let handle = slot_before_prune
            .lock()
            .await
            .clone()
            .expect("the pre-prune slot still holds its connection");
        let (reply_tx, reply_rx) = oneshot::channel();
        handle
            .sender
            .send(BackendRequest {
                frame: frame_get(b"", b"k"),
                expect: Expect::Value,
                reply: reply_tx,
            })
            .await
            .unwrap();
        assert!(matches!(
            reply_rx.await.unwrap(),
            Ok(NodeReply::Value(ref value)) if value.as_ref() == b"v"
        ));

        // And when that pruned-but-still-referenced connection eventually
        // dies, its own teardown still finds and decrements the *same*
        // `dialed` gauge — accounting stays correct even though the map
        // no longer has an entry to route through.
        node.close_once.store(true, Ordering::SeqCst);
        let (reply_tx, reply_rx) = oneshot::channel();
        handle
            .sender
            .send(BackendRequest {
                frame: frame_get(b"", b"k"),
                expect: Expect::Value,
                reply: reply_tx,
            })
            .await
            .unwrap();
        assert!(
            reply_rx.await.unwrap().is_err(),
            "the dropped connection must fail this request"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while context.backends.dialed.load(Ordering::Relaxed) != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dialed gauge must reach 0 even for a connection pruned from the map");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pruning_an_unreferenced_backend_tears_down_its_task_and_socket() {
        // Regression (pass-7 audit): when autoscaling retires a node,
        // `prune` drops its slot entry, but the backend's task and TCP
        // socket must actually go away. They previously leaked: the task
        // held its own `Sender` clone, so `receiver.recv()` never
        // returned `None` after the slot's handle was dropped, and — with
        // no further traffic to trip the reader into poisoning — the two
        // tokio tasks and the fd lived for the whole proxy's lifetime.
        // The node here stays fully alive, so a dropped-sender teardown is
        // the ONLY thing that can wind the task down.
        let node = MockNode::start().await;
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(None).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });

        // Dial via a normal request and let it complete, so no caller
        // holds a handle clone afterward — the slot map is the sole owner.
        let reply = context
            .backends
            .enqueue(
                &context,
                &node.addr,
                frame_set(b"", b"k", b"v", None),
                Expect::Stored,
            )
            .await;
        assert!(matches!(reply.await, Ok(NodeReply::Stored)));
        assert_eq!(context.backends.dialed.load(Ordering::Relaxed), 1);

        // Retire the address. `prune` drops the slot's handle — the last
        // sender — with the node still alive and no traffic in flight.
        let ring = RingView::new(vec![("other".to_string(), "127.0.0.1:1".to_string())], 1);
        context.backends.prune(&ring);

        tokio::time::timeout(Duration::from_secs(5), async {
            while context.backends.dialed.load(Ordering::Relaxed) != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a pruned backend's task must wind down on its own, not leak");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_deep_pipelined_burst_completes_under_the_in_flight_caps() {
        // Issue #110: 300 outstanding requests exceed every cap in the
        // chain (CLIENT_IN_FLIGHT, BACKEND_QUEUE_DEPTH,
        // MAX_BACKEND_IN_FLIGHT); backpressure must slow them down, not
        // deadlock or drop them.
        let (_nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut request = Vec::new();
        for index in 0..300u32 {
            let key = format!("burst-{index}");
            request.extend_from_slice(format!("S {} 1\n{key}x", key.len()).as_bytes());
        }

        let (mut read_half, mut write_half) = stream.split();
        let writer = async {
            write_half.write_all(&request).await.unwrap();
        };
        let reader = async {
            for _ in 0..300 {
                assert_eq!(read_line(&mut read_half, &mut buf).await.unwrap(), "S");
            }
        };
        tokio::join!(writer, reader);
    }

    /// Issue #124 helper: one plain HTTP GET → (status line, body).
    async fn http_get(addr: &str, path: &str) -> (String, String) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8(response).unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        (head.lines().next().unwrap().to_string(), body.to_string())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn metrics_endpoint_reports_proxy_gauges_and_counters() {
        // A live proxy with real traffic, plus its metrics listener.
        let (_nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 1 1\nkvG 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        let _ = buf.split_to(1);

        // The metrics server shares the live context; reach it through a
        // second context handle is not possible from here, so boot one
        // against the same shape instead: exercised end-to-end below via
        // the standalone constructor used by start_proxy is private —
        // simplest is a dedicated context.
        let (ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, _refresh_rx) = mpsc::channel(4);
        let (_drain_tx, drain_rx) = watch::channel(false);
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: ring_rx,
            refresh_now: refresh_tx,
            drain: drain_rx,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(7),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(2),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(3),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let permits = Arc::new(Semaphore::new(8));
        let held = Arc::clone(&permits).try_acquire_owned().unwrap();
        tokio::spawn(run_metrics_server(
            listener,
            Arc::clone(&context),
            Arc::clone(&permits),
            8,
            Arc::new(Semaphore::new(METRICS_MAX_CONNECTIONS)),
        ));

        let (status, body) = http_get(&addr, "/metrics").await;
        assert_eq!(status, "HTTP/1.1 200 OK");
        assert!(
            body.contains("nanocached_proxy_client_connections 1\n"),
            "{body}"
        );
        assert!(
            body.contains("nanocached_proxy_client_connections_max 8\n"),
            "{body}"
        );
        assert!(
            body.contains("nanocached_proxy_requests_total 7\n"),
            "{body}"
        );
        assert!(
            body.contains("nanocached_proxy_upstream_failures_total 2\n"),
            "{body}"
        );
        assert!(
            body.contains("nanocached_proxy_replica_refusals_total 3\n"),
            "{body}"
        );
        drop(held);

        // Readiness follows the roster.
        let (status, _) = http_get(&addr, "/readyz").await;
        assert_eq!(status, "HTTP/1.1 503 Service Unavailable");
        ring_tx
            .send(Some(Arc::new(RingView::new(
                vec![("a".to_string(), "127.0.0.1:1".to_string())],
                1,
            ))))
            .unwrap();
        let (status, _) = http_get(&addr, "/readyz").await;
        assert_eq!(status, "HTTP/1.1 200 OK");
        let (status, _) = http_get(&addr, "/healthz").await;
        assert_eq!(status, "HTTP/1.1 200 OK");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn metrics_listener_caps_its_own_concurrent_connections() {
        // Issue #233: the metrics listener has no client-listener-style
        // busy reply, so it needs its own connection cap — a scrape
        // storm shouldn't be able to spawn an unbounded number of
        // handler tasks. With the cap exhausted, a new connection must
        // be dropped rather than answered.
        let (ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, _refresh_rx) = mpsc::channel(4);
        let (_drain_tx, drain_rx) = watch::channel(false);
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: ring_rx,
            refresh_now: refresh_tx,
            drain: drain_rx,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });
        drop(ring_tx);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let metrics_permits = Arc::new(Semaphore::new(1));
        // Hold the listener's only permit, as if one scrape were already
        // in flight.
        let held = Arc::clone(&metrics_permits).try_acquire_owned().unwrap();
        tokio::spawn(run_metrics_server(
            listener,
            Arc::clone(&context),
            Arc::new(Semaphore::new(8)),
            8,
            metrics_permits,
        ));

        let mut stream = TcpStream::connect(&addr).await.unwrap();
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        // Some platforms (macOS observed) answer a close of a socket that
        // still has this test's unread request bytes sitting in its
        // kernel buffer with a TCP RST instead of a clean FIN — either
        // way, nothing was ever answered.
        match stream.read_to_end(&mut response).await {
            Ok(read) => assert_eq!(read, 0, "got a response: {response:?}"),
            Err(error) => assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                ),
                "unexpected read error over the metrics cap: {error}"
            ),
        }
        assert!(
            response.is_empty(),
            "over the metrics cap, the connection must be dropped with no response, got {response:?}"
        );

        drop(held);
        // Once the permit is free again, a scrape gets answered normally.
        let (status, _) = http_get(&addr, "/healthz").await;
        assert_eq!(status, "HTTP/1.1 200 OK");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_drain_deregisters_delivers_in_flight_replies_and_stops_accepting() {
        // Issue #124: the whole graceful scale-in story in one pass.
        let events = observe_on_this_thread(b"k");
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let (discovery, deregistered) = start_mock_discovery_recording(roster, 1).await;
        let identity = ProxyIdentity {
            name: "proxy-under-test".to_string(),
            token: "tk-drain".to_string(),
        };
        let (proxy, drain_tx, context) =
            start_proxy_with_drain(&discovery, None, 64, Some(identity)).await;

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        // An in-flight request straddling the drain: 200ms of node
        // delay, drain signalled while it is outstanding.
        *node.get_delay.lock().unwrap() = Duration::from_millis(200);
        stream.write_all(b"G 1\nk").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drain_tx.send(true).unwrap();

        // The reply still arrives — drains finish in-flight work.
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");

        // ... and the connection then closes cleanly (no E, just EOF).
        let closed = read_line(&mut stream, &mut buf).await;
        assert!(closed.is_err(), "the drained connection must close");

        // The deregistration reached discovery (the refresher sends it).
        let mut seen = false;
        for _ in 0..50 {
            if deregistered.lock().unwrap().as_slice() == ["proxy-under-test".to_string()] {
                seen = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(seen, "the drain must deregister the proxy from discovery");

        // New connections are refused: the accept loop is gone.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let refused = TcpStream::connect(&proxy).await;
        assert!(
            refused.is_err() || refused.unwrap().read_u8().await.is_err(),
            "a draining proxy must not take new connections"
        );

        // And readiness reports it.
        assert!(*context.drain.borrow());

        let connection: Vec<Observed> = events
            .snapshot()
            .into_iter()
            .filter(|event| !matches!(event, Observed::Applied { .. } | Observed::Ring { .. }))
            .collect();
        assert_eq!(
            connection,
            [
                Observed::Read {
                    request: 1,
                    kind: "set",
                    deferred: false
                },
                Observed::Replied { request: 1 },
                Observed::Read {
                    request: 2,
                    kind: "get",
                    deferred: false
                },
                Observed::Draining,
                Observed::Replied { request: 2 },
                Observed::Closed,
            ]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn readyz_answers_draining_during_a_drain() {
        let (ring_tx, ring_rx) = watch::channel(None);
        let (refresh_tx, _refresh_rx) = mpsc::channel(4);
        let (drain_tx, drain_rx) = watch::channel(false);
        let context = Arc::new(ProxyContext {
            secret: None,
            tls_connector: None,
            ring: ring_rx,
            refresh_now: refresh_tx,
            drain: drain_rx,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        });
        ring_tx
            .send(Some(Arc::new(RingView::new(
                vec![("a".to_string(), "127.0.0.1:1".to_string())],
                1,
            ))))
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(run_metrics_server(
            listener,
            Arc::clone(&context),
            Arc::new(Semaphore::new(4)),
            4,
            Arc::new(Semaphore::new(METRICS_MAX_CONNECTIONS)),
        ));

        let (status, _) = http_get(&addr, "/readyz").await;
        assert_eq!(status, "HTTP/1.1 200 OK");
        drain_tx.send(true).unwrap();
        let (status, body) = http_get(&addr, "/readyz").await;
        assert_eq!(status, "HTTP/1.1 503 Service Unavailable");
        assert!(body.contains("draining"), "{body}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_write_reaches_all_replicas_before_the_ack() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        // Both owners hold the value the moment the ack is read.
        assert_eq!(nodes[0].entry(b"", b"k"), Some(b"v".to_vec()));
        assert_eq!(nodes[1].entry(b"", b"k"), Some(b"v".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incr_through_the_proxy_returns_the_new_value() {
        // Issue #129: `i` has no uppercase legacy form, so even an
        // unnamespaced key carries an explicit `<ns-len>` of 0.
        let (_nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 2\nk10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        stream.write_all(b"i 0 1 5\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"15");

        // A missing key answers N, same status G/D would.
        stream.write_all(b"i 0 7 1\nmissing").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_incr_results_fan_out_never_replays_the_increment_on_a_replica() {
        // With R=2 over two nodes, a naive fan-out that resent the `i`
        // frame itself would still land on the right *value* here (both
        // owners start from the same seed) — the real proof is that the
        // replica's `incrs` counter stays 0: only the primary ever
        // receives an `i` frame, the replica only ever sees the result as
        // a plain `Set` (see `PrimaryCommand`/`fan_out_to_replicas`).
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let primary_addr = ring.owners(b"", b"counter")[0].clone();
        let (primary, replica) = if primary_addr == nodes[0].addr {
            (&nodes[0], &nodes[1])
        } else {
            (&nodes[1], &nodes[0])
        };

        stream.write_all(b"S 7 2\ncounter10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        stream.write_all(b"i 0 7 5\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"15");

        assert_eq!(primary.incrs(), 1);
        assert_eq!(replica.incrs(), 0);
        assert_eq!(primary.entry(b"", b"counter"), Some(b"15".to_vec()));
        assert_eq!(replica.entry(b"", b"counter"), Some(b"15".to_vec()));
    }

    // Two roster names can share one address (a node restarted at the same
    // address while its old name has not yet timed out). The ring then
    // ranks that address as both primary and replica; the result of an
    // `i` must not be sent back to the primary's own address as a later,
    // unordered `Set`, where it would overwrite a concurrent writer's value.
    #[tokio::test(flavor = "current_thread")]
    async fn an_incr_result_is_not_fanned_out_to_the_primarys_own_address() {
        let node = MockNode::start().await;
        let roster = vec![
            ("node-a".to_string(), node.addr.clone()),
            ("node-b".to_string(), node.addr.clone()),
        ];
        let discovery = start_mock_discovery(roster, 2).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 1 1\nk5").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        let sets_before = node.set_ttls().len();

        stream.write_all(b"i 0 1 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();

        assert_eq!(node.incrs(), 1);
        assert_eq!(
            node.set_ttls().len() - sets_before,
            0,
            "the result must not be sent back to the node that computed it"
        );
    }

    // ── issue #1659: the result of i/k/x reaches the replicas in the
    // client's request order ──────────────────────────────────────────

    /// Reads one `I <len>` reply and its value.
    async fn read_incr_reply(stream: &mut TcpStream, buf: &mut BytesMut) -> String {
        let header = read_line(stream, buf).await.unwrap();
        let length: usize = header
            .strip_prefix("I ")
            .unwrap_or_else(|| panic!("expected an I reply, got {header:?}"))
            .parse()
            .unwrap();
        read_exact_into(stream, buf, length).await.unwrap();
        String::from_utf8(buf.split_to(length).to_vec()).unwrap()
    }

    // The reproduction from the audit: `i` and a `D` of the same key in one
    // write. The `D` used to reach the replica before the `i`'s result did,
    // and the result then put the deleted key back. Half of the rounds put
    // a run of `i` before the `D`, and the test runs on the multi-thread
    // runtime, since the drivers of a run are separate tasks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_pipelined_behind_an_incr_is_not_undone_by_its_result() {
        const ROUNDS: usize = 100;
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut resurrected = Vec::new();
        for round in 0..ROUNDS {
            let key = format!("counter-{round}");
            let (primary, replica) = primary_and_replica(&nodes, key.as_bytes());
            stream
                .write_all(format!("S {} 1\n{key}0", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

            // One `i` in half of the rounds, a run of four in the others.
            let run = if round % 2 == 0 { 1 } else { 4 };
            let len = key.len();
            let incrs = format!("i 0 {len} 1\n{key}").repeat(run);
            stream
                .write_all(format!("{incrs}D {len}\n{key}").as_bytes())
                .await
                .unwrap();
            for expected in 1..=run {
                assert_eq!(
                    read_incr_reply(&mut stream, &mut buf).await,
                    expected.to_string()
                );
            }
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");

            if primary.entry(b"", key.as_bytes()).is_some()
                || replica.entry(b"", key.as_bytes()).is_some()
            {
                resurrected.push(round);
            }
        }
        assert!(
            resurrected.is_empty(),
            "{} of {ROUNDS} rounds left the deleted key on a node (rounds {resurrected:?})",
            resurrected.len()
        );
    }

    // The second reproduction: two `i` on one key in one write. Each result
    // goes to the replica from its own task, and the later one used to be
    // overtaken by the earlier one on the multi-thread runtime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_increments_of_one_key_leave_the_replica_with_the_last_result() {
        const ROUNDS: usize = 200;
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut behind = Vec::new();
        for round in 0..ROUNDS {
            let key = format!("counter-{round}");
            let (primary, replica) = primary_and_replica(&nodes, key.as_bytes());
            stream
                .write_all(format!("S {} 1\n{key}0", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

            let incr = format!("i 0 {} 1\n{key}", key.len());
            stream.write_all(incr.repeat(5).as_bytes()).await.unwrap();
            for expected in ["1", "2", "3", "4", "5"] {
                assert_eq!(read_incr_reply(&mut stream, &mut buf).await, expected);
            }

            let on_primary = primary.entry(b"", key.as_bytes());
            let on_replica = replica.entry(b"", key.as_bytes());
            if on_primary != Some(b"5".to_vec()) || on_replica != on_primary {
                behind.push((round, on_primary, on_replica));
            }
        }
        assert!(
            behind.is_empty(),
            "{} of {ROUNDS} rounds left the replica behind the primary: {:?}",
            behind.len(),
            &behind[..behind.len().min(3)]
        );
    }

    // `k` and `x` have the same gap: their result is a plain `Set`/`Delete`
    // that used to land after a write pipelined behind them.
    #[tokio::test(flavor = "current_thread")]
    async fn a_write_pipelined_behind_a_cas_is_not_undone_by_the_cas_result() {
        const ROUNDS: usize = 30;
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut diverged = Vec::new();
        for round in 0..ROUNDS {
            let key = format!("name-{round}");
            let len = key.len();
            let (primary, replica) = primary_and_replica(&nodes, key.as_bytes());

            // `k` replaces Alice with Bob, then `S` replaces that with Carol.
            stream
                .write_all(format!("S {len} 5\n{key}Alice").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            let alice = mock_content_digest(b"Alice");
            stream
                .write_all(format!("k 0 {len} 3 {alice}\n{key}BobS {len} 5\n{key}Carol").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            let after_set = (
                primary.entry(b"", key.as_bytes()),
                replica.entry(b"", key.as_bytes()),
            );

            // `x` deletes Carol, then `S` writes Dave.
            let carol = mock_content_digest(b"Carol");
            stream
                .write_all(format!("x 0 {len} {carol}\n{key}S {len} 4\n{key}Dave").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            let after_delete = (
                primary.entry(b"", key.as_bytes()),
                replica.entry(b"", key.as_bytes()),
            );

            let carol = Some(b"Carol".to_vec());
            let dave = Some(b"Dave".to_vec());
            if after_set != (carol.clone(), carol) || after_delete != (dave.clone(), dave) {
                diverged.push((round, after_set, after_delete));
            }
        }
        assert!(
            diverged.is_empty(),
            "{} of {ROUNDS} rounds ended with a node holding an older value: {:?}",
            diverged.len(),
            &diverged[..diverged.len().min(2)]
        );
    }

    // The same through the multi-key and clear paths, which are dispatched
    // from the waiting task too: an `o` carrying the key, and a `c` covering
    // it, pipelined behind an `i`.
    #[tokio::test(flavor = "current_thread")]
    async fn a_multi_set_and_a_clear_pipelined_behind_an_incr_are_not_undone_by_its_result() {
        const ROUNDS: usize = 30;
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let mut wrong = Vec::new();
        for round in 0..ROUNDS {
            let key = format!("k-{round}");
            let len = key.len();
            let (primary, replica) = primary_and_replica(&nodes, key.as_bytes());

            // `o` replaces the incremented value with Z.
            stream
                .write_all(format!("S {len} 1\n{key}0").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            stream
                .write_all(format!("i 0 {len} 1\n{key}o 0 1 {len} 1\n{key}Z").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_incr_reply(&mut stream, &mut buf).await, "1");
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "O 1 S");
            let after_multi = (
                primary.entry(b"", key.as_bytes()),
                replica.entry(b"", key.as_bytes()),
            );

            // `c` clears the namespace the `i` incremented in.
            stream
                .write_all(format!("s 2 {len} 1\nzz{key}0").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            stream
                .write_all(format!("i 2 {len} 1\nzz{key}c 2\nzz").as_bytes())
                .await
                .unwrap();
            assert_eq!(read_incr_reply(&mut stream, &mut buf).await, "1");
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "C");
            let after_clear = (
                primary.entry(b"zz", key.as_bytes()),
                replica.entry(b"zz", key.as_bytes()),
            );

            let z = Some(b"Z".to_vec());
            if after_multi != (z.clone(), z) || after_clear != (None, None) {
                wrong.push((round, after_multi, after_clear));
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {ROUNDS} rounds ended with the incr result over a later request: {:?}",
            wrong.len(),
            &wrong[..wrong.len().min(2)]
        );
    }

    // A run of `i` on one key stays pipelined at the primary: with the
    // primary holding every reply, all of the frames are on it before the
    // first reply is released, and only then do the results go to the
    // replica, in order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_of_incrs_on_one_key_reaches_the_primary_before_its_first_reply() {
        const BURST: usize = 50;
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let (primary, replica) = primary_and_replica(&nodes, b"burst");

        stream.write_all(b"S 5 1\nburst0").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.hold_incr_reply.store(true, Ordering::SeqCst);
        let incr = b"i 0 5 1\nburst".repeat(BURST);
        stream.write_all(&incr).await.unwrap();
        timeout(Duration::from_secs(10), async {
            while primary.incrs() < BURST {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "only {} of {BURST} pipelined increments reached the primary while the first reply was outstanding",
                primary.incrs()
            )
        });
        // No result has been handed to the replica yet.
        assert_eq!(replica.entry(b"", b"burst"), Some(b"0".to_vec()));

        primary.hold_incr_reply.store(false, Ordering::SeqCst);
        for expected in 1..=BURST {
            assert_eq!(
                read_incr_reply(&mut stream, &mut buf).await,
                expected.to_string()
            );
        }
        let last = Some(BURST.to_string().into_bytes());
        assert_eq!(primary.entry(b"", b"burst"), last);
        assert_eq!(replica.entry(b"", b"burst"), last);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_observed_connection_records_its_order_and_what_each_owner_applied() {
        let events = observe_on_this_thread(b"seen");
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let (primary, replica) = primary_and_replica(&nodes, b"seen");

        stream.write_all(b"S 4 1\nseen0").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        stream
            .write_all(b"i 0 4 1\nseenS 4 1\nseen7")
            .await
            .unwrap();
        assert_eq!(read_incr_reply(&mut stream, &mut buf).await, "1");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        let events = events.snapshot();
        let of_request = |wanted: u64| -> Vec<&Observed> {
            events
                .iter()
                .filter(|event| {
                    matches!(event,
                        Observed::Read { request, .. }
                        | Observed::Released { request }
                        | Observed::Replied { request } if *request == wanted)
                })
                .collect()
        };
        assert_eq!(
            of_request(1),
            [
                &Observed::Read {
                    request: 1,
                    kind: "set",
                    deferred: false
                },
                &Observed::Replied { request: 1 },
            ]
        );
        assert_eq!(
            of_request(2),
            [
                &Observed::Read {
                    request: 2,
                    kind: "incr",
                    deferred: false
                },
                &Observed::Released { request: 2 },
                &Observed::Replied { request: 2 },
            ]
        );
        assert_eq!(
            of_request(3),
            [
                &Observed::Read {
                    request: 3,
                    kind: "set",
                    deferred: true
                },
                &Observed::Released { request: 3 },
                &Observed::Replied { request: 3 },
            ]
        );
        let applied_on = |node: &MockNode| -> Vec<(usize, String, Vec<u8>)> {
            events
                .iter()
                .enumerate()
                .filter_map(|(at, event)| match event {
                    Observed::Applied {
                        node: addr,
                        command,
                        holds: Some(holds),
                    } if *addr == node.addr => Some((at, command.clone(), holds.clone())),
                    _ => None,
                })
                .collect()
        };
        let (on_primary, on_replica) = (applied_on(primary), applied_on(replica));
        let held = |applied: &[(usize, String, Vec<u8>)]| -> Vec<(String, Vec<u8>)> {
            applied
                .iter()
                .map(|(_, command, holds)| (command.clone(), holds.clone()))
                .collect()
        };
        let frame = |command: &str, holds: &[u8]| (command.to_string(), holds.to_vec());
        assert_eq!(
            held(&on_primary),
            [frame("S", b"0"), frame("i", b"1"), frame("S", b"7")]
        );
        assert_eq!(
            held(&on_replica),
            [frame("S", b"0"), frame("S", b"1"), frame("S", b"7")]
        );
        assert_eq!(
            events.first(),
            Some(&Observed::Ring {
                owners: vec![primary.addr.clone(), replica.addr.clone()]
            })
        );
        let at = |wanted: &Observed| events.iter().position(|event| event == wanted).unwrap();
        assert!(at(&Observed::Released { request: 2 }) < on_replica[1].0);
        assert!(at(&Observed::Released { request: 3 }) < on_primary[2].0);
        assert!(at(&Observed::Released { request: 3 }) < on_replica[2].0);
    }

    // What the order costs, and who: with the primary slow to answer an
    // `i`, a `D` of the same key behind it waits, while a `G` of another key
    // behind that, and another connection, do not. (The mock node serves a
    // connection one frame at a time, so the keys read here have the other
    // node as their primary: a frame queued behind the held `i` on the same
    // backend connection would show nothing.)
    #[tokio::test(flavor = "current_thread")]
    async fn only_a_request_on_the_same_key_waits_for_an_incrs_result() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let (mut other, mut other_buf) = connect_and_auth(&proxy).await;
        let (primary, replica) = primary_and_replica(&nodes, b"held");
        // Keys whose primary is the node the `i` is not held on.
        let elsewhere: Vec<String> = (0..)
            .map(|n| format!("elsewhere-{n}"))
            .filter(|key| std::ptr::eq(primary_and_replica(&nodes, key.as_bytes()).0, replica))
            .take(2)
            .collect();
        let (behind, apart) = (&elsewhere[0], &elsewhere[1]);

        stream.write_all(b"S 4 1\nheld0").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.hold_incr_reply.store(true, Ordering::SeqCst);
        let gets_before = replica.gets();
        stream
            .write_all(format!("i 0 4 1\nheldD 4\nheldG {}\n{behind}", behind.len()).as_bytes())
            .await
            .unwrap();

        // The `G` of the other key reaches its node while the `i` is still
        // unanswered ...
        timeout(Duration::from_secs(10), async {
            while replica.gets() == gets_before {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a request on another key waited for the incr");
        // ... another connection is not held back either ...
        other
            .write_all(format!("G {}\n{apart}", apart.len()).as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut other, &mut other_buf).await.unwrap(), "N");
        // ... but the `D` of the same key is on no node yet: it would
        // already have deleted the key on the replica.
        sleep(Duration::from_millis(100)).await;
        assert_eq!(primary.entry(b"", b"held"), Some(b"1".to_vec()));
        assert_eq!(replica.entry(b"", b"held"), Some(b"0".to_vec()));

        primary.hold_incr_reply.store(false, Ordering::SeqCst);
        assert_eq!(read_incr_reply(&mut stream, &mut buf).await, "1");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(primary.entry(b"", b"held"), None);
        assert_eq!(replica.entry(b"", b"held"), None);
    }

    // A primary that never answers must not hold the connection: the wait of
    // a request behind its `i` ends with the `i`, which the backend timeouts
    // bound, and the connection gets the `E` the `i` would have got alone.
    #[tokio::test(flavor = "current_thread")]
    async fn a_request_behind_an_incr_does_not_outlast_a_silent_primary() {
        let silent = start_silent_after_handshake_node().await;
        let discovery = start_mock_discovery(vec![("node-a".to_string(), silent.clone())], 1).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"i 0 1 1\nkD 1\nkG 1\nk").await.unwrap();
        let reply = timeout(UPSTREAM_IO_TIMEOUT * 20, read_line(&mut stream, &mut buf))
            .await
            .expect("the connection hung behind an increment the primary never answered")
            .unwrap();
        assert_eq!(reply, "E");
    }

    fn order_request(request: &str, key: &str) -> Request {
        let namespace = Bytes::new();
        let key = Bytes::copy_from_slice(key.as_bytes());
        match request {
            "get" => Request::Get { namespace, key },
            "set" => Request::Set {
                namespace,
                key,
                value: Bytes::from_static(b"v"),
                ttl: None,
            },
            "incr" => Request::Incr {
                namespace,
                key,
                delta: 1,
            },
            "multi-get" => Request::MultiGet {
                namespace,
                keys: vec![Bytes::from_static(b"other"), key],
            },
            "clear" => Request::Clear { namespace },
            "clear-elsewhere" => Request::Clear {
                namespace: Bytes::from_static(b"elsewhere"),
            },
            "clear-all" => Request::ClearAll,
            _ => unreachable!(),
        }
    }

    /// The `FollowUpGate` of a gated request's ticket.
    fn ticket_gate(ticket: &OrderTicket) -> Arc<FollowUpGate> {
        follow_up_gate(ticket.signal.as_ref()).expect("a gated request")
    }

    fn registration<'a>(order: &'a ConnectionOrder, key: &[u8]) -> &'a Registration {
        &order.namespaces[&order_hash(b"")].keys[&order_hash(key)]
    }

    // Issue #2341: a write let go by the order before the follow-up starts
    // keeps its key out of the follow-up.
    #[test]
    fn a_write_admitted_before_the_follow_up_leaves_its_key_out() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let gate = ticket_gate(&incr);
        // The replica legs are enqueued: the order lets later requests go.
        drop(incr);
        let set = order.admit(&order_request("set", "k"));
        assert!(set.waits.is_empty() && !set.defer);

        let (_turn, superseded) = gate.begin();
        assert!(superseded.covers(b"k"));
        assert!(!superseded.covers(b"other"));
    }

    #[test]
    fn a_read_neither_leaves_the_key_out_nor_hides_the_gate_from_a_later_write() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let gate = ticket_gate(&incr);
        // Behind the incr, the get is registered in its place.
        let get = order.admit(&order_request("get", "k"));
        assert!(get.signal.is_some());
        assert_eq!(registration(&order, b"k").gates.len(), 1);
        drop((incr, get));
        assert!(matches!(&*gate.lock(), GateState::Open(Superseded::None)));

        let set = order.admit(&order_request("set", "k"));
        assert!(set.waits.is_empty());
        let (_turn, superseded) = gate.begin();
        assert!(superseded.covers(b"k"));
    }

    #[test]
    fn a_request_admitted_once_the_follow_up_has_started_waits_for_its_frames() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let gate = ticket_gate(&incr);
        drop(incr);
        let (turn, superseded) = gate.begin();
        assert!(!superseded.covers(b"k"));

        let get = order.admit(&order_request("get", "k"));
        assert!(get.defer);
        assert_eq!(get.waits.len(), 1);
        let other = order.admit(&order_request("get", "other"));
        assert!(other.waits.is_empty());

        drop(turn);
        assert!(!order_pending(&get.waits[0]));
    }

    #[test]
    fn a_clear_leaves_every_key_out_of_the_follow_up() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let gate = ticket_gate(&incr);
        drop(incr);
        let _clear = order.admit(&order_request("clear", ""));
        let (_turn, superseded) = gate.begin();
        assert!(superseded.covers(b"k") && superseded.covers(b"any"));
    }

    #[test]
    fn a_run_of_writes_on_one_key_does_not_pile_up_gates() {
        let mut order = ConnectionOrder::new();
        let tickets: Vec<OrderTicket> = (0..3)
            .map(|_| order.admit(&order_request("incr", "k")))
            .collect();
        assert_eq!(registration(&order, b"k").gates.len(), 1);
        drop(tickets);
    }

    /// An expiring `y` of `keys` keys named `{prefix}{n}` in the default
    /// namespace: wider than `ORDER_MULTI_KEYS_MAX`, a gated request that
    /// is registered as the namespace's `wide` once it has to wait.
    fn wide_expiring_touch(prefix: &str, keys: usize) -> Request {
        Request::MultiTouch {
            namespace: Bytes::new(),
            keys: (0..keys)
                .map(|n| Bytes::from(format!("{prefix}{n}")))
                .collect(),
            ttl: Some(0),
            get: false,
        }
    }

    /// The keys a gate's `Open` state has recorded so far.
    fn superseded_len(gate: &FollowUpGate) -> usize {
        match &*gate.lock() {
            GateState::Open(Superseded::Keys(keys)) => keys.len(),
            GateState::Open(Superseded::None) => 0,
            GateState::Open(Superseded::All) => panic!("the gate recorded every key (a clear)"),
            GateState::FollowingUp(_) => panic!("the gate's follow-up has already started"),
        }
    }

    /// A pipeline of wide expiring touches, each deferred behind the one
    /// before it, so the namespace's `wide` carries every one's gate.
    fn wide_gated_pipeline(order: &mut ConnectionOrder, batches: usize) -> Vec<OrderTicket> {
        let tickets: Vec<OrderTicket> = (0..batches)
            .map(|batch| order.admit(&wide_expiring_touch(&format!("b{batch}-"), 65)))
            .collect();
        let wide = order.namespaces[&order_hash(b"")].wide.as_ref().unwrap();
        assert_eq!(wide.gates.len(), batches);
        tickets
    }

    // Issue #2376: a later write records on a wide registration's gates
    // only the keys the gated batch holds, so what the gates keep is bounded
    // by the gated batches, not by gates × the later request's keys.
    #[test]
    fn a_wide_gate_records_only_its_own_keys_of_a_later_write() {
        let mut order = ConnectionOrder::new();
        let tickets = wide_gated_pipeline(&mut order, 32);
        // Disjoint keys: the pipeline itself recorded nothing.
        for ticket in &tickets {
            assert_eq!(superseded_len(&ticket_gate(ticket)), 0);
        }

        // A later batch with 4,000 other keys and three of the first batch's.
        let mut keys: Vec<Bytes> = (0..4000)
            .map(|n| Bytes::from(format!("other{n}")))
            .collect();
        keys.extend(["b0-1", "b0-2", "b0-64"].map(Bytes::from));
        let later = order.admit(&Request::MultiTouch {
            namespace: Bytes::new(),
            keys,
            ttl: Some(0),
            get: false,
        });
        assert!(later.defer);

        let first = ticket_gate(&tickets[0]);
        assert_eq!(superseded_len(&first), 3);
        for ticket in &tickets[1..] {
            assert_eq!(superseded_len(&ticket_gate(ticket)), 0);
        }
        let (_turn, superseded) = first.begin();
        assert!(superseded.covers(b"b0-1") && superseded.covers(b"b0-64"));
        assert!(!superseded.covers(b"b0-3"));
        drop((tickets, later));
    }

    // Issue #2376: once their follow-ups have started, a later request
    // waits for each once, not once per key it carries.
    #[test]
    fn a_wide_request_waits_for_each_started_follow_up_once() {
        let mut order = ConnectionOrder::new();
        let tickets = wide_gated_pipeline(&mut order, 32);
        let turns: Vec<OrderSignal> = tickets
            .iter()
            .map(|ticket| ticket_gate(ticket).begin().0)
            .collect();

        let later = order.admit(&Request::MultiGet {
            namespace: Bytes::new(),
            keys: (0..4000)
                .map(|n| Bytes::from(format!("other{n}")))
                .collect(),
        });
        // The wide registration itself, and each follow-up once.
        assert_eq!(later.waits.len(), 1 + turns.len());
        drop((tickets, turns));
        assert!(later.waits.iter().all(|wait| !order_pending(wait)));
    }

    // Issue #2376: the wide path keeps the follow-up's ordering — a later
    // single-key write leaves its key out, a key it did not write stays,
    // and a request after the follow-up has started waits for it.
    #[test]
    fn a_wide_gate_orders_a_later_single_key_request_like_a_key_gate() {
        let mut order = ConnectionOrder::new();
        let tickets = wide_gated_pipeline(&mut order, 2);
        let set = order.admit(&order_request("set", "b1-5"));
        assert!(set.defer);
        let get = order.admit(&order_request("get", "b1-6"));
        assert!(get.defer);

        let gate = ticket_gate(&tickets[1]);
        let (turn, superseded) = gate.begin();
        assert!(superseded.covers(b"b1-5"));
        assert!(!superseded.covers(b"b1-6"));
        assert_eq!(superseded_len(&ticket_gate(&tickets[0])), 0);

        let after = order.admit(&order_request("get", "b1-6"));
        assert!(after.defer);
        drop((tickets, set, get));
        // Only the follow-up is still to be released.
        assert_eq!(after.waits.iter().filter(|w| order_pending(w)).count(), 1);
        drop(turn);
        assert!(after.waits.iter().all(|wait| !order_pending(wait)));
    }

    #[test]
    fn a_released_registration_is_kept_while_its_gate_is_held() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let gate = ticket_gate(&incr);
        drop(incr);
        order.sweep();
        assert!(!registration(&order, b"k").gates.is_empty());

        drop(gate);
        order.sweep();
        assert!(order.namespaces.is_empty());
    }

    #[test]
    fn the_registrations_of_an_expiring_batch_touch_are_swept_once_its_driver_is_done() {
        let mut order = ConnectionOrder::new();
        let touch = order.admit(&Request::MultiTouch {
            namespace: Bytes::new(),
            keys: vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
            ttl: Some(0),
            get: false,
        });
        let gate = ticket_gate(&touch);
        drop(touch);
        order.sweep();
        assert_eq!(order.namespaces[&order_hash(b"")].keys.len(), 2);

        drop(gate);
        order.sweep();
        assert!(order.namespaces.is_empty());
    }

    #[test]
    fn only_the_requests_whose_replica_legs_are_in_the_order_carry_a_gate() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        assert!(follow_up_gate(incr.signal.as_ref()).is_some());
        // Behind it, a set is registered too, but its replica legs are
        // enqueued with it, outside what the order keeps.
        let set = order.admit(&order_request("set", "k"));
        assert!(set.signal.is_some());
        assert!(follow_up_gate(set.signal.as_ref()).is_none());
    }

    #[test]
    fn the_connection_order_holds_back_exactly_the_requests_that_touch_the_key() {
        let mut order = ConnectionOrder::new();

        // Nothing in flight: nothing waits, nothing is registered.
        let ticket = order.admit(&order_request("get", "k"));
        assert!(ticket.waits.is_empty() && ticket.signal.is_none());
        assert!(order.namespaces.is_empty());

        // An `i` registers its key; the first one waits for nothing.
        let incr = order.admit(&order_request("incr", "k"));
        assert!(incr.waits.is_empty() && incr.signal.is_some());

        // Same key, a multi-key request carrying it, a clear covering it:
        // all wait (each on a fresh order, since a request that waits is
        // itself registered).
        for request in ["get", "set", "multi-get", "clear", "clear-all"] {
            let mut order = ConnectionOrder::new();
            let _incr = order.admit(&order_request("incr", "k"));
            let ticket = order.admit(&order_request(request, "k"));
            assert_eq!(ticket.waits.len(), 1, "{request}");
        }
        // Another key, another namespace's clear: do not.
        for (request, key) in [("get", "other"), ("set", "other"), ("clear-elsewhere", "")] {
            let ticket = order.admit(&order_request(request, key));
            assert!(ticket.waits.is_empty(), "{request}");
        }

        // A request that waits is waited for in turn, and the wait ends
        // when the signal it is for is dropped.
        let behind = order.admit(&order_request("set", "k"));
        assert_eq!(behind.waits.len(), 1);
        let after = order.admit(&order_request("get", "k"));
        assert_eq!(after.waits.len(), 1);
        assert!(order_pending(&behind.waits[0]));
        drop(incr);
        assert!(!order_pending(&behind.waits[0]));
        // The released entries are not waited for again.
        let released = order.admit(&order_request("get", "other"));
        assert!(released.waits.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_inline_incr_that_returns_early_keeps_the_run_it_follows_in_the_order() {
        // `i1`, then `i2` inline behind it (`after = [i1]`): when `i2`
        // returns early (no roster) its signal must not be released ahead of
        // `i1`'s, or a same-key request admitted next sees nothing to wait
        // for and is enqueued on the replica before `i1`'s result.
        let context = Arc::new(bare_context());
        let mut order = ConnectionOrder::new();
        let first = order.admit(&order_request("incr", "k"));
        let second = order.admit(&order_request("incr", "k"));
        assert_eq!(second.waits.len(), 1);
        assert!(!second.defer);

        let budget = InFlightBudget::new(1024);
        let charge = Arc::new(InFlightCharge::try_charge(1, [&budget, &budget, &budget]).unwrap());
        let _reply = dispatch_request(
            context,
            order_request("incr", "k"),
            None,
            false,
            charge,
            second.into_slot(),
        )
        .await;

        let behind = order.admit(&order_request("get", "k"));
        assert_eq!(
            behind.waits.len(),
            1,
            "the second incr's signal was released while the first was still pending"
        );
        tokio::task::yield_now().await;
        assert!(order_pending(&behind.waits[0]));
        drop(first);
        timeout(Duration::from_secs(5), order_wait(behind.waits[0].clone()))
            .await
            .expect("the wait ends once the first incr's signal does");
    }

    #[test]
    fn a_wide_multi_key_request_does_not_leave_an_entry_per_key_behind() {
        // An `i`, then a 300,000-key `m` of the same namespace deferred
        // behind it: both over, the connection idle. The entries used to
        // stay until a later registration crossed the sweep threshold.
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let mut keys: Vec<Bytes> = (0..300_000)
            .map(|index| Bytes::from(format!("key-{index}")))
            .collect();
        keys.push(Bytes::from_static(b"k"));
        let wide = order.admit(&Request::MultiGet {
            namespace: Bytes::new(),
            keys,
        });
        assert_eq!(wide.waits.len(), 1);
        assert!(wide.defer);
        let entries: usize = order.namespaces.values().map(|n| n.keys.len()).sum();
        assert!(entries <= ORDER_MULTI_KEYS_MAX + 1, "{entries} entries");

        // Any key of the namespace still waits for the batch, and for the
        // `i` behind which it waits; a key of another namespace does not.
        let behind = order.admit(&order_request("get", "unrelated"));
        assert_eq!(behind.waits.len(), 1);
        let elsewhere = order.admit(&Request::Get {
            namespace: Bytes::from_static(b"elsewhere"),
            key: Bytes::from_static(b"unrelated"),
        });
        assert!(elsewhere.waits.is_empty());
        drop(incr);
        assert!(order_pending(&behind.waits[0]));
        drop(wide);
        assert!(!order_pending(&behind.waits[0]));

        // A batch of a few keys is still tracked per key.
        let mut order = ConnectionOrder::new();
        let _incr = order.admit(&order_request("incr", "k"));
        let _small = order.admit(&order_request("multi-get", "k"));
        let other = order.admit(&order_request("get", "unrelated"));
        assert!(other.waits.is_empty());
    }

    #[test]
    fn an_incr_behind_incrs_goes_inline_unless_something_deferred_is_in_the_way() {
        // A run of `i`: each goes inline and hands its driver the wait for
        // the one before; a plain request behind the run waits for the last.
        let mut order = ConnectionOrder::new();
        let first = order.admit(&order_request("incr", "k"));
        let second = order.admit(&order_request("incr", "k"));
        let third = order.admit(&order_request("incr", "k"));
        assert!(first.waits.is_empty() && !first.defer);
        for ticket in [&second, &third] {
            assert_eq!(ticket.waits.len(), 1);
            assert!(!ticket.defer);
        }
        let behind = order.admit(&order_request("get", "k"));
        assert!(behind.defer && behind.waits.len() == 1);
        // It is the last `i`'s signal it waits for, not an earlier one's.
        drop(first);
        drop(second);
        assert!(order_pending(&behind.waits[0]));
        drop(third);
        assert!(!order_pending(&behind.waits[0]));

        // Behind a deferred plain request, or a clear, an `i` is deferred
        // (its frame would overtake the request it follows), and so is the
        // `i` after that one.
        for blocker in ["set", "clear"] {
            let mut order = ConnectionOrder::new();
            let _incr = order.admit(&order_request("incr", "k"));
            let _blocker = order.admit(&order_request(blocker, "k"));
            let deferred = order.admit(&order_request("incr", "k"));
            assert!(deferred.defer, "{blocker}");
            let after = order.admit(&order_request("incr", "k"));
            assert!(after.defer, "after a deferred incr, behind {blocker}");
        }

        // Another key's run is its own.
        let other = order.admit(&order_request("incr", "other"));
        assert!(other.waits.is_empty() && !other.defer);
    }

    #[test]
    fn a_registered_clear_is_waited_for_by_later_requests_in_its_scope() {
        let mut order = ConnectionOrder::new();
        let incr = order.admit(&order_request("incr", "k"));
        let clear = order.admit(&order_request("clear", ""));
        assert_eq!(clear.waits.len(), 1);

        // A key of the cleared namespace waits for the clear, which waits
        // for the incr; a key of another namespace does not.
        let same = order.admit(&order_request("get", "unrelated"));
        assert_eq!(same.waits.len(), 1);
        let elsewhere = order.admit(&Request::Get {
            namespace: Bytes::from_static(b"elsewhere"),
            key: Bytes::from_static(b"k"),
        });
        assert!(elsewhere.waits.is_empty());

        drop(incr);
        assert!(order_pending(&same.waits[0]));
        drop(clear);
        assert!(!order_pending(&same.waits[0]));
    }

    #[test]
    fn the_connection_order_sweeps_released_entries() {
        let mut order = ConnectionOrder::new();
        for index in 0..(ORDER_SWEEP_MIN * 3) {
            let ticket = order.admit(&order_request("incr", &format!("key-{index}")));
            // The `i` is over as soon as it is registered.
            drop(ticket);
        }
        let held = order.admit(&order_request("incr", "held"));
        let entries: usize = order.namespaces.values().map(|n| n.keys.len()).sum();
        assert!(
            entries <= ORDER_SWEEP_MIN + 1,
            "{entries} released entries were kept"
        );
        assert!(held.signal.is_some());
    }

    #[test]
    fn a_multi_key_request_of_exactly_the_per_key_bound_is_registered_per_key() {
        let keys = |count: usize| {
            (0..count)
                .map(|index| Bytes::from(format!("key-{index}")))
                .collect::<Vec<_>>()
        };
        let mut order = ConnectionOrder::new();
        let (_signal, wait) = order_signal();
        order.register(
            &Request::MultiGet {
                namespace: Bytes::new(),
                keys: keys(ORDER_MULTI_KEYS_MAX),
            },
            wait,
            false,
        );
        let namespace = &order.namespaces[&order_hash(b"")];
        assert_eq!(namespace.keys.len(), ORDER_MULTI_KEYS_MAX);
        assert!(namespace.wide.is_none());
        // The request and each key it registers count toward the next sweep.
        assert_eq!(order.registered, ORDER_MULTI_KEYS_MAX + 1);

        let mut order = ConnectionOrder::new();
        let (_signal, wait) = order_signal();
        order.register(
            &Request::MultiGet {
                namespace: Bytes::new(),
                keys: keys(ORDER_MULTI_KEYS_MAX + 1),
            },
            wait,
            false,
        );
        let namespace = &order.namespaces[&order_hash(b"")];
        assert!(namespace.keys.is_empty());
        assert!(namespace.wide.is_some());
        assert_eq!(order.registered, 1);
    }

    #[test]
    fn released_entries_stay_until_the_registrations_reach_the_sweep_threshold() {
        let mut order = ConnectionOrder::new();
        let register_released = |order: &mut ConnectionOrder, key: &str| {
            let (signal, wait) = order_signal();
            order.register(&order_request("incr", key), wait, false);
            drop(signal);
        };
        for index in 0..10 {
            register_released(&mut order, &format!("key-{index}"));
        }
        assert_eq!(order.registered, 10);
        assert_eq!(order.namespaces[&order_hash(b"")].keys.len(), 10);

        // The registration that reaches the threshold sweeps them; only its
        // own entry, still pending during the sweep, is left.
        order.sweep_after = 11;
        register_released(&mut order, "key-10");
        assert_eq!(order.namespaces[&order_hash(b"")].keys.len(), 1);
        assert_eq!(order.registered, 0);
    }

    #[test]
    fn a_sweep_keeps_exactly_the_registrations_still_pending() {
        let mut order = ConnectionOrder::new();
        let get = |namespace: &'static [u8], key: String| Request::Get {
            namespace: Bytes::from_static(namespace),
            key: Bytes::from(key),
        };
        let wide = |namespace: &'static [u8]| Request::MultiGet {
            namespace: Bytes::from_static(namespace),
            keys: (0..=ORDER_MULTI_KEYS_MAX)
                .map(|index| Bytes::from(format!("key-{index}")))
                .collect(),
        };
        let clear = |namespace: &'static [u8]| Request::Clear {
            namespace: Bytes::from_static(namespace),
        };

        // First, as it empties the namespaces.
        let (everything, wait) = order_signal();
        order.register(&Request::ClearAll, wait, false);
        // More live keys than half of `ORDER_SWEEP_MIN`: they set the next
        // threshold.
        let live = ORDER_SWEEP_MIN / 2 + 88;
        let (keys_signal, keys_wait) = order_signal();
        for index in 0..live {
            order.register(
                &get(b"keys", format!("key-{index}")),
                keys_wait.clone(),
                false,
            );
        }
        let (released, wait) = order_signal();
        order.register(&get(b"keys", "released".to_string()), wait, false);
        drop(released);
        let (clear_signal, wait) = order_signal();
        order.register(&clear(b"clear-only"), wait, false);
        let (wide_signal, wait) = order_signal();
        order.register(&wide(b"wide-only"), wait, false);
        let (released, wait) = order_signal();
        order.register(&clear(b"released-clear"), wait, false);
        drop(released);
        let (released, wait) = order_signal();
        order.register(&wide(b"released-wide"), wait, false);
        drop(released);
        assert_eq!(order.namespaces.len(), 5, "no sweep yet");

        order.sweep();
        let kept: std::collections::HashSet<u64> = order.namespaces.keys().copied().collect();
        let expected: std::collections::HashSet<u64> = [&b"keys"[..], b"clear-only", b"wide-only"]
            .into_iter()
            .map(order_hash)
            .collect();
        assert_eq!(kept, expected);
        let keys = &order.namespaces[&order_hash(b"keys")];
        assert_eq!(keys.keys.len(), live);
        assert!(!keys.keys.contains_key(&order_hash(b"released")));
        assert!(order.namespaces[&order_hash(b"clear-only")].clear.is_some());
        assert!(order.namespaces[&order_hash(b"wide-only")].wide.is_some());
        assert!(order.everything.is_some());
        assert_eq!(order.registered, 0);
        assert_eq!(order.sweep_after, 2 * live);

        // Once all of it is released, nothing is kept.
        drop((everything, keys_signal, clear_signal, wide_signal));
        order.sweep();
        assert!(order.namespaces.is_empty());
        assert!(order.everything.is_none());
        assert_eq!(order.sweep_after, ORDER_SWEEP_MIN);
    }

    #[test]
    fn replica_addresses_skip_the_primarys_address_and_repeats() {
        let owners = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        assert_eq!(
            replica_addresses(&owners(&["a", "b", "c"])),
            owners(&["b", "c"])
        );
        assert_eq!(replica_addresses(&owners(&["a", "a", "b"])), owners(&["b"]));
        assert_eq!(
            replica_addresses(&owners(&["a", "b", "a", "b", "c"])),
            owners(&["b", "c"])
        );
        assert!(replica_addresses(&owners(&["a", "a"])).is_empty());
        assert!(replica_addresses(&owners(&["a"])).is_empty());
        assert!(replica_addresses(&[]).is_empty());
    }

    // ── issue #824: `t` ───────────────────────────────────────────────

    fn parsed_touch(frame: &[u8], tagged: bool) -> (Request, Option<u32>) {
        let mut input = BytesMut::from(frame);
        let Ok(ParseOutcome::Ready(request, tag)) =
            parse_request(&mut input, tagged, &mut RequestScanState::default())
        else {
            panic!("did not parse: {}", String::from_utf8_lossy(frame));
        };
        assert!(input.is_empty());
        (request, tag)
    }

    fn touch_request(namespace: &[u8], key: &[u8], ttl: Option<u64>, get: bool) -> Request {
        Request::Touch {
            namespace: Bytes::copy_from_slice(namespace),
            key: Bytes::copy_from_slice(key),
            ttl,
            get,
        }
    }

    #[test]
    fn a_touch_parses_with_every_combination_of_ttl_and_get() {
        for (frame, expected) in [
            (
                &b"t 5 4\nusersname"[..],
                touch_request(b"users", b"name", None, false),
            ),
            (
                b"t 5 4 30\nusersname",
                touch_request(b"users", b"name", Some(30), false),
            ),
            (
                b"t 5 4 0\nusersname",
                touch_request(b"users", b"name", Some(0), false),
            ),
            (
                b"t 5 4 G\nusersname",
                touch_request(b"users", b"name", None, true),
            ),
            (
                b"t 5 4 30 G\nusersname",
                touch_request(b"users", b"name", Some(30), true),
            ),
            (
                b"t 0 4 30\nname",
                touch_request(b"", b"name", Some(30), false),
            ),
        ] {
            assert_eq!(parsed_touch(frame, false), (expected, None));
        }
    }

    #[test]
    fn a_touch_carries_its_tag_last_in_tagged_mode() {
        // `t 5 4 7` is a TTL when untagged and a tag alone when tagged.
        assert_eq!(
            parsed_touch(b"t 5 4 7\nusersname", false).0,
            touch_request(b"users", b"name", Some(7), false)
        );
        for (frame, expected) in [
            (
                &b"t 5 4 7\nusersname"[..],
                touch_request(b"users", b"name", None, false),
            ),
            (
                b"t 5 4 30 7\nusersname",
                touch_request(b"users", b"name", Some(30), false),
            ),
            (
                b"t 5 4 G 7\nusersname",
                touch_request(b"users", b"name", None, true),
            ),
            (
                b"t 5 4 30 G 7\nusersname",
                touch_request(b"users", b"name", Some(30), true),
            ),
        ] {
            assert_eq!(parsed_touch(frame, true), (expected, Some(7)));
        }
    }

    #[test]
    fn a_malformed_touch_is_rejected() {
        for (frame, tagged) in [
            (&b"t 5 4 G 30\nusersname"[..], false),
            (b"t 5 4 G G\nusersname", false),
            (b"t 5 4 g\nusersname", false),
            (b"t 5 4 abc\nusersname", false),
            (b"t 5 4 30 30\nusersname", false),
            (b"t 5 0 30\nusers", false),
            (b"t 4\nname", false),
            (b"t 5 4\nusersname", true),
        ] {
            let mut input = BytesMut::from(frame);
            assert!(
                parse_request(&mut input, tagged, &mut RequestScanState::default()).is_err(),
                "{}",
                String::from_utf8_lossy(frame)
            );
        }
    }

    #[test]
    fn a_touch_frame_to_the_node_is_always_namespaced_and_names_its_ttl_and_get() {
        assert_eq!(
            &frame_touch(b"", b"key", None, false)[..],
            format!("t 0 3 {TAG_PLACEHOLDER}\nkey").as_bytes()
        );
        assert_eq!(
            &frame_touch(b"ns", b"key", Some(60), true)[..],
            format!("t 2 3 60 G {TAG_PLACEHOLDER}\nnskey").as_bytes()
        );
    }

    #[test]
    fn a_get_and_touch_is_charged_for_the_value_it_can_return() {
        let plain = touch_request(b"", b"key", Some(1), false);
        let get = touch_request(b"", b"key", Some(1), true);
        assert!(request_cost(&get, 20, 2, 3) >= request_cost(&plain, 20, 2, 3) + MAX_REQUEST_SIZE);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_touch_reaches_every_owner_and_only_the_primary_is_asked_for_the_value() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let primary_addr = ring.owners(b"", b"key")[0].clone();
        let (primary, replica) = if primary_addr == nodes[0].addr {
            (&nodes[0], &nodes[1])
        } else {
            (&nodes[1], &nodes[0])
        };

        stream.write_all(b"S 3 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        // Plain: both owners get the same plain touch; the answer is `S`.
        stream.write_all(b"t 0 3 30\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        // No TTL field removes the TTL, and the field is not invented.
        stream.write_all(b"t 0 3\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        // Get-and-touch: the primary's value and TTL answer the client, and
        // the replica is sent the plain touch, not `G`.
        stream.write_all(b"t 0 3 60 G\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 60");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        stream.write_all(b"t 0 3 G\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");

        assert_eq!(
            primary.touches(),
            vec![
                (Some(30), false),
                (None, false),
                (Some(60), true),
                (None, true)
            ]
        );
        assert_eq!(
            replica.touches(),
            vec![
                (Some(30), false),
                (None, false),
                (Some(60), false),
                (None, false)
            ]
        );
    }

    fn multi_touch_request(
        namespace: &[u8],
        keys: &[&[u8]],
        ttl: Option<u64>,
        get: bool,
    ) -> Request {
        Request::MultiTouch {
            namespace: Bytes::copy_from_slice(namespace),
            keys: keys.iter().map(|key| Bytes::copy_from_slice(key)).collect(),
            ttl,
            get,
        }
    }

    #[test]
    fn a_batch_touch_parses_with_every_combination_of_ttl_and_get() {
        for (frame, expected) in [
            (
                &b"y 5 2 1 2\nusersabc"[..],
                multi_touch_request(b"users", &[b"a", b"bc"], None, false),
            ),
            (
                b"y 5 2 1 2 30\nusersabc",
                multi_touch_request(b"users", &[b"a", b"bc"], Some(30), false),
            ),
            (
                b"y 5 2 1 2 0\nusersabc",
                multi_touch_request(b"users", &[b"a", b"bc"], Some(0), false),
            ),
            (
                b"y 5 2 1 2 G\nusersabc",
                multi_touch_request(b"users", &[b"a", b"bc"], None, true),
            ),
            (
                b"y 5 2 1 2 30 G\nusersabc",
                multi_touch_request(b"users", &[b"a", b"bc"], Some(30), true),
            ),
            (
                b"y 0 1 1 30\na",
                multi_touch_request(b"", &[b"a"], Some(30), false),
            ),
        ] {
            assert_eq!(parsed_touch(frame, false), (expected, None));
        }
    }

    #[test]
    fn a_batch_touch_carries_its_tag_last_in_tagged_mode() {
        // `y 0 1 1 7` is a TTL when untagged and a tag alone when tagged.
        assert_eq!(
            parsed_touch(b"y 0 1 1 7\na", false).0,
            multi_touch_request(b"", &[b"a"], Some(7), false)
        );
        for (frame, expected) in [
            (
                &b"y 0 1 1 7\na"[..],
                multi_touch_request(b"", &[b"a"], None, false),
            ),
            (
                b"y 0 1 1 30 7\na",
                multi_touch_request(b"", &[b"a"], Some(30), false),
            ),
            (
                b"y 0 1 1 G 7\na",
                multi_touch_request(b"", &[b"a"], None, true),
            ),
            (
                b"y 0 1 1 30 G 7\na",
                multi_touch_request(b"", &[b"a"], Some(30), true),
            ),
        ] {
            assert_eq!(parsed_touch(frame, true), (expected, Some(7)));
        }
    }

    #[test]
    fn a_malformed_batch_touch_is_rejected() {
        for (frame, tagged) in [
            (&b"y 0 0\n"[..], false),
            (b"y 0 2 1 0\na", false),
            // The claimed count outruns the header.
            (b"y 0 999999999 1\na", false),
            (b"y 0 1 1 G 30\na", false),
            (b"y 0 1 1 30 40\na", false),
            (b"y 0 1 1 abc\na", false),
            (b"y 0 1 1 g\na", false),
            (b"y 0\n", false),
            (b"y 0 1 1\na", true),
        ] {
            let mut input = BytesMut::from(frame);
            assert!(
                parse_request(&mut input, tagged, &mut RequestScanState::default()).is_err(),
                "{}",
                String::from_utf8_lossy(frame)
            );
        }
    }

    #[test]
    fn a_batch_touch_frame_to_the_node_names_its_keys_ttl_and_get() {
        let keys = [Bytes::from_static(b"a"), Bytes::from_static(b"bc")];
        assert_eq!(
            &frame_multi_touch(b"", &keys, None, false)[..],
            format!("y 0 2 1 2 {TAG_PLACEHOLDER}\nabc").as_bytes()
        );
        assert_eq!(
            &frame_multi_touch(b"ns", &keys, Some(60), true)[..],
            format!("y 2 2 1 2 60 G {TAG_PLACEHOLDER}\nnsabc").as_bytes()
        );
    }

    #[test]
    fn the_multi_get_and_multi_set_frames_to_a_node_are_byte_for_byte_the_wire_form() {
        // The key-length fields are built in one `String` (no allocation
        // per key); this pins the bytes they produce, including lengths of
        // more than one digit and an empty set of optional fields.
        let long = Bytes::from(vec![b'k'; 123]);
        let keys = [
            Bytes::from_static(b"a"),
            long.clone(),
            Bytes::from_static(b"bc"),
        ];
        let mut get = format!("m 2 3 1 123 2 {TAG_PLACEHOLDER}\nns").into_bytes();
        get.extend_from_slice(b"a");
        get.extend_from_slice(&long);
        get.extend_from_slice(b"bc");
        assert_eq!(&frame_multi_get(b"ns", &keys)[..], &get[..]);

        let values = [
            Bytes::from_static(b"v"),
            Bytes::from(vec![b'x'; 1000]),
            Bytes::new(),
        ];
        for ttl in [None, Some(60)] {
            let ttl_field = ttl.map(|ttl| format!(" {ttl}")).unwrap_or_default();
            let mut set =
                format!("o 0 3 1 1 123 1000 2 0{ttl_field} {TAG_PLACEHOLDER}\n").into_bytes();
            set.extend_from_slice(b"a");
            set.extend_from_slice(b"v");
            set.extend_from_slice(&long);
            set.extend_from_slice(&[b'x'; 1000]);
            set.extend_from_slice(b"bc");
            assert_eq!(&frame_multi_set(b"", &keys, &values, ttl)[..], &set[..]);
        }
    }

    #[test]
    fn the_client_m_reply_is_byte_for_byte_the_wire_form() {
        let entries = [
            ProxyMultiEntry::Value(Bytes::from_static(b"abc")),
            ProxyMultiEntry::Miss,
            ProxyMultiEntry::WrongNode,
            ProxyMultiEntry::Value(Bytes::from(vec![b'z'; 1234])),
            ProxyMultiEntry::Value(Bytes::new()),
        ];
        let mut expected = b"M 5 3 - W 1234 0 7\n".to_vec();
        expected.extend_from_slice(b"abc");
        expected.extend_from_slice(&[b'z'; 1234]);
        assert_eq!(respond_multi(&entries, Some(7)), expected);
        expected.splice(
            ..b"M 5 3 - W 1234 0 7\n".len(),
            b"M 5 3 - W 1234 0\n".iter().copied(),
        );
        assert_eq!(respond_multi(&entries, None), expected);
    }

    #[test]
    fn a_batch_touch_with_get_is_charged_for_the_values_it_can_return() {
        let plain = multi_touch_request(b"", &[b"a", b"b"], Some(1), false);
        let get = multi_touch_request(b"", &[b"a", b"b"], Some(1), true);
        assert!(request_cost(&get, 30, 2, 3) > request_cost(&plain, 30, 2, 3));
    }

    /// Two keys, one primaried by `nodes[0]` and one by `nodes[1]` at R = 2.
    fn keys_with_each_primary(nodes: &[MockNode]) -> (String, String) {
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let mut primary_a = None;
        let mut primary_b = None;
        for index in 0..64u8 {
            let key = format!("key-{index}");
            let owner = ring.owners(b"", key.as_bytes())[0].clone();
            if owner == nodes[0].addr && primary_a.is_none() {
                primary_a = Some(key);
            } else if owner == nodes[1].addr && primary_b.is_none() {
                primary_b = Some(key);
            }
        }
        (
            primary_a.expect("no key primaried by node a"),
            primary_b.expect("no key primaried by node b"),
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_touch_reaches_every_owner_and_only_a_keys_primary_is_asked_for_its_value() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let (key_a, key_b) = keys_with_each_primary(&nodes);
        for (key, value) in [(&key_a, "1"), (&key_b, "2")] {
            stream
                .write_all(format!("S {} 1\n{key}{value}", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }
        let missing = "nope";
        let lengths = format!("{} {} {}", key_a.len(), key_b.len(), missing.len());

        // Plain: every owner of every key gets the same plain touch; the
        // answer is a roster of `S`/`N`.
        stream
            .write_all(format!("y 0 3 {lengths} 30\n{key_a}{key_b}{missing}").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 3 S S N");
        for node in &nodes {
            assert_eq!(node.touches(), vec![(Some(30), false); 3], "{}", node.addr);
        }

        // With `G` the values come from the primaries and each node is sent
        // `G` only for the key it is primary of, the plain touch for the
        // other; no TTL field removes the TTL.
        for node in &nodes {
            node.touches.lock().unwrap().clear();
        }
        stream
            .write_all(
                format!("y 0 2 {} {} 60 G\n{key_a}{key_b}", key_a.len(), key_b.len()).as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"12");
        for node in &nodes {
            let mut touches = node.touches();
            touches.sort();
            assert_eq!(
                touches,
                vec![(Some(60), false), (Some(60), true)],
                "{}",
                node.addr
            );
        }
        stream
            .write_all(format!("y 0 1 {} G\n{key_a}", key_a.len()).as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 1 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"1");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_touch_answers_a_miss_per_key_and_never_creates_one() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"s 2 1 1\nnsav").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        // The namespace is part of the key: `a` is not in the default one.
        stream.write_all(b"y 0 2 1 1 30\nab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 2 N N");
        stream.write_all(b"y 2 2 1 1 30\nnsab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 2 S N");
        stream.write_all(b"y 2 2 1 1 30 G\nnsab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 -");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        assert!(nodes.iter().all(|node| node.entry(b"", b"a").is_none()));
        assert!(nodes.iter().all(|node| node.entry(b"ns", b"b").is_none()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_tagged_batch_touch_is_answered_with_its_tag() {
        let (_nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

        stream.write_all(b"S 1 1 1\nav").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");
        stream.write_all(b"y 0 2 1 1 30 2\nab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 2 S N 2");
        stream.write_all(b"y 0 2 1 1 30 G 3\nab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 - 3");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_touch_retries_a_per_key_wrong_node_after_a_refresh() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let (key_a, key_b) = keys_with_each_primary(&nodes);
        for key in [&key_a, &key_b] {
            stream
                .write_all(format!("S {} 1\n{key}v", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }

        // Each node answers the first key of its next `y` sub-frame `W`: a
        // stale view of one slice of the roster.
        nodes[0].wrong_node_once.store(true, Ordering::SeqCst);
        nodes[1].wrong_node_once.store(true, Ordering::SeqCst);
        stream
            .write_all(
                format!("y 0 2 {} {} 30\n{key_a}{key_b}", key_a.len(), key_b.len()).as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 2 S S");

        nodes[0].wrong_node_once.store(true, Ordering::SeqCst);
        nodes[1].wrong_node_once.store(true, Ordering::SeqCst);
        stream
            .write_all(
                format!("y 0 2 {} {} 30 G\n{key_a}{key_b}", key_a.len(), key_b.len()).as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"vv");
    }

    /// A tagged `D` and `d` (tag 2) of `key`, each with its namespace.
    const DELETE_FORMS: [(&[u8], &[u8]); 2] = [(b"", b"D 3 2\nkey"), (b"ns", b"d 2 3 2\nnskey")];

    /// `primary_and_replica` for a key in `namespace`: `key`'s primary and
    /// replica in a two-node `cluster` (the primary is the same at any
    /// replication factor).
    fn primary_and_replica_in<'a>(
        nodes: &'a [MockNode],
        namespace: &[u8],
        key: &[u8],
    ) -> (&'a MockNode, &'a MockNode) {
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        if ring.owners(namespace, key)[0] == nodes[0].addr {
            (&nodes[0], &nodes[1])
        } else {
            (&nodes[1], &nodes[0])
        }
    }

    fn store_on(node: &MockNode, namespace: &[u8], key: &[u8]) {
        node.store
            .lock()
            .unwrap()
            .insert((namespace.to_vec(), key.to_vec()), b"v".to_vec());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_whose_reply_was_lost_is_re_sent_and_answers_what_the_retry_found() {
        // A delete is idempotent, so the proxy sends it again when the
        // answer never arrived. If the first attempt had already removed
        // the key, the retry finds nothing and the client is told `N`: the
        // proxy cannot tell that from a key that never existed, so it
        // reports what the attempt that answered found (an accepted
        // behaviour, as for an SDK's own retry). The key is gone either way.
        let (nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 1 1\nkv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        nodes[0]
            .close_after_delete_apply_once
            .store(true, Ordering::SeqCst);
        stream.write_all(b"D 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert!(nodes[0].entry(b"", b"k").is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_rerouted_to_its_replica_after_a_w_finds_the_key() {
        // The primary answers `W`, and the refreshed roster lists only the
        // replica, which the re-fan asks as the new primary. Sent together
        // with the primary leg, the replica's delete had already removed its
        // copy, and the client was told `N` for a key that existed although
        // no reply was lost.
        for (namespace, request) in DELETE_FORMS {
            let form = String::from_utf8_lossy(request);
            let nodes = vec![MockNode::start().await, MockNode::start().await];
            let names = ["node-a", "node-b"];
            let roster: Vec<(String, String)> = names
                .iter()
                .zip(&nodes)
                .map(|(name, node)| (name.to_string(), node.addr.clone()))
                .collect();
            let discovery = start_mock_discovery_handle(roster.clone(), 2).await;
            let proxy = start_proxy(&discovery.addr, None, 64).await;
            let (primary, replica) = primary_and_replica_in(&nodes, namespace, b"key");
            for node in &nodes {
                store_on(node, namespace, b"key");
            }
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

            *discovery.roster.lock().unwrap() = roster
                .into_iter()
                .filter(|(_, addr)| *addr == replica.addr)
                .collect();
            primary.wrong_node_once.store(true, Ordering::SeqCst);
            stream.write_all(request).await.unwrap();
            assert_eq!(
                read_line(&mut stream, &mut buf).await.unwrap(),
                "D 2",
                "{form}"
            );
            assert_eq!(primary.deletes(), 1, "{form}: only the `W`");
            assert_eq!(
                replica.deletes(),
                1,
                "{form}: the replica is asked once, as the new primary"
            );
            assert!(replica.entry(namespace, b"key").is_none(), "{form}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_reaches_no_replica_before_its_primary_answered() {
        let (nodes, proxy, replica) = two_nodes_with_replica_of("key").await;
        let primary = &nodes[1 - replica];
        for node in &nodes {
            store_on(node, b"", b"key");
        }
        *primary.get_delay.lock().unwrap() = Duration::from_millis(300);
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"D 3\nkey").await.unwrap();
        // The primary has applied the delete and is holding its reply.
        for _ in 0..100 {
            if primary.deletes() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(primary.deletes(), 1);
        assert_eq!(
            nodes[replica].deletes(),
            0,
            "the replica must not be sent the delete before the primary answered"
        );
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
        assert_eq!(nodes[replica].deletes(), 1);
        assert!(nodes[replica].entry(b"", b"key").is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_whose_primary_stays_unreachable_still_deletes_the_replica() {
        // As for a `ttl=0` touch (issue #934), the replica is not sent its
        // delete together with the primary leg: sent together, it deleted
        // its copy while the primary could not be reached, and the re-fan
        // over a refreshed ring that made it the primary would have
        // answered `N` for a key that existed. Issue #2016: but once the
        // retry of the primary leg has failed too, the replica still gets
        // its delete before the client gets the error. Left holding the
        // value, it answered a later `G` that fell back to it.
        for namespaced in [false, true] {
            let (live, proxy, key) = live_replica_dead_primary_cluster().await;
            store_on(&live, b"", key.as_bytes());
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
            let request = if namespaced {
                format!("d 0 {} 1\n{key}", key.len())
            } else {
                format!("D {} 1\n{key}", key.len())
            };
            stream.write_all(request.as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R 1");
            assert_eq!(
                live.deletes(),
                1,
                "namespaced={namespaced}: the replica is sent its delete once, after the primary leg failed"
            );
            assert!(
                live.entry(b"", key.as_bytes()).is_none(),
                "namespaced={namespaced}"
            );

            // A read that falls back to the replica no longer finds it.
            let get = format!("G {} 2\n{key}", key.len());
            stream.write_all(get.as_bytes()).await.unwrap();
            assert_eq!(
                read_line(&mut stream, &mut buf).await.unwrap(),
                "N 2",
                "namespaced={namespaced}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_reaches_the_replica_once_after_the_primary_answered() {
        // The primary's stale `W` costs one refresh-and-re-fan; the replica
        // is sent its delete exactly once, after the primary answered, and
        // the client is told the key existed.
        for (namespace, request) in DELETE_FORMS {
            let form = String::from_utf8_lossy(request);
            let (nodes, proxy) = cluster(2).await;
            let (primary, replica) = primary_and_replica_in(&nodes, namespace, b"key");
            for node in &nodes {
                store_on(node, namespace, b"key");
            }
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

            primary.wrong_node_once.store(true, Ordering::SeqCst);
            stream.write_all(request).await.unwrap();
            assert_eq!(
                read_line(&mut stream, &mut buf).await.unwrap(),
                "D 2",
                "{form}"
            );
            assert_eq!(primary.deletes(), 2, "{form}: the `W`, then the re-fan");
            assert_eq!(
                replica.deletes(),
                1,
                "{form}: one delete, sent after the primary answered"
            );
            assert!(
                nodes
                    .iter()
                    .all(|node| node.entry(namespace, b"key").is_none()),
                "{form}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_write_pipelined_behind_a_delete_is_not_deleted_on_the_replica() {
        // The delete's replica leg goes out once the primary has answered,
        // so the `S` behind it waits for that leg (as behind a `ttl=0`
        // touch, issue #1847) instead of reaching the replica first and
        // being deleted there by the late leg.
        let (nodes, proxy, replica) = two_nodes_with_replica_of("key").await;
        *nodes[1 - replica].get_delay.lock().unwrap() = Duration::from_millis(150);
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"D 3\nkeyS 3 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert!(
            replica_settles_on(&nodes[replica], b"key", Some(b"v")).await,
            "the replica must hold the acknowledged write, not the late delete"
        );
        assert_eq!(nodes[1 - replica].entry(b"", b"key"), Some(b"v".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_touch_whose_connection_drops_is_re_sent_not_failed() {
        // A touch is idempotent, so a group whose reply never arrived is
        // sent again over a fresh connection and the client gets its answer.
        let (nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 1 1\nav").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        stream.write_all(b"S 1 1\nbw").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        for node in &nodes {
            node.close_once.store(true, Ordering::SeqCst);
        }
        stream.write_all(b"y 0 2 1 1 30 G\nab").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"vw");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_touch_that_cannot_reach_its_nodes_degrades_each_key_to_w() {
        // As for `m` and `o`, an unreachable owner is a per-key `W` (the
        // client refreshes its routing and re-sends those keys), never a
        // failure of the whole frame.
        let proxy = dead_node_cluster().await;
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");

        stream.write_all(b"y 0 1 4 30\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 1 W");
        stream.write_all(b"y 0 1 4 30 G\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 1 W");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_touch_of_a_missing_key_answers_n_and_a_namespaced_touch_finds_its_own_key() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"t 0 4 30\nnope").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        stream.write_all(b"t 0 4 30 G\nnope").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");

        stream.write_all(b"s 2 3 1\nnskeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        stream.write_all(b"t 0 3 30\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        stream.write_all(b"t 2 3 30 G\nnskey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 30");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        // A touch never creates a key.
        assert!(nodes.iter().all(|node| node.entry(b"", b"nope").is_none()));
        assert!(nodes.iter().all(|node| node.entry(b"", b"key").is_none()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_tagged_touch_is_answered_with_its_tag_after_the_ttl() {
        let (_nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

        stream.write_all(b"S 3 1 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");
        stream.write_all(b"t 0 3 30 2\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 2");
        stream.write_all(b"t 0 3 30 G 3\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 30 3");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        stream.write_all(b"t 0 3 G 4\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 4");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        stream.write_all(b"t 0 4 30 5\nnope").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N 5");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_stale_ring_answer_to_a_touch_is_refreshed_once_and_the_touch_succeeds() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let primary_addr = ring.owners(b"", b"key")[0].clone();
        let primary = if primary_addr == nodes[0].addr {
            &nodes[0]
        } else {
            &nodes[1]
        };
        stream.write_all(b"S 3 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"t 0 3 30 G\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 30");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        // The `W` was answered once, then the touch went through.
        assert_eq!(primary.touches(), vec![(Some(30), true)]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_touch_whose_reply_is_lost_is_re_sent_not_failed() {
        // Unlike `i`/`k`/`x`, a touch is idempotent: the primary applied it
        // and the reply never arrived, and re-sending changes nothing, so
        // the client gets the answer instead of an `E` or an `R`.
        let (nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            1,
        );
        let primary_addr = ring.owners(b"", b"key")[0].clone();
        let primary = if primary_addr == nodes[0].addr {
            &nodes[0]
        } else {
            &nodes[1]
        };
        stream.write_all(b"S 3 1 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");

        primary
            .close_after_touch_apply_once
            .store(true, Ordering::SeqCst);
        stream.write_all(b"t 0 3 30 2\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 2");
        assert_eq!(
            primary.touches(),
            vec![(Some(30), false), (Some(30), false)],
            "one attempt whose reply was lost, one re-send"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_touch_whose_reply_is_lost_is_not_re_sent() {
        // Issue #919: a `ttl=0` touch expires the key it finds, so the
        // re-send a lost reply gets for any other touch would answer `N`
        // (and lose the value a `G` consumed). The frame goes once and the
        // client is told the outcome is unknown.
        for get in [false, true] {
            let (nodes, proxy) = cluster(1).await;
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
            let ring = RingView::new(
                vec![
                    ("node-a".to_string(), nodes[0].addr.clone()),
                    ("node-b".to_string(), nodes[1].addr.clone()),
                ],
                1,
            );
            let primary_addr = ring.owners(b"", b"key")[0].clone();
            let primary = if primary_addr == nodes[0].addr {
                &nodes[0]
            } else {
                &nodes[1]
            };
            stream.write_all(b"S 3 1 1\nkeyv").await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");

            primary
                .close_after_touch_apply_once
                .store(true, Ordering::SeqCst);
            let request: &[u8] = if get {
                b"t 0 3 0 G 2\nkey"
            } else {
                b"t 0 3 0 2\nkey"
            };
            stream.write_all(request).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
            assert_eq!(
                primary.touches(),
                vec![(Some(0), get)],
                "get={get}: the lost-reply attempt must not be re-sent"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_touch_that_never_left_is_still_retried() {
        // The control for the test above: a connection that is already dead
        // when the touch is written never carried the frame, so the one
        // re-send is safe and the answer is the same `R` as for any touch.
        let proxy = dead_node_cluster().await;
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");

        stream.write_all(b"t 0 4 0\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R");
        stream.write_all(b"y 0 1 4 0\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 1 W");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_batch_touch_whose_connection_drops_is_not_re_sent() {
        // Issue #919: the batch counterpart. Every node drops the
        // connection after reading the frame, so the keys may have been
        // expired; sending the groups again would answer them as misses.
        for request in [&b"y 0 2 1 1 0\nab"[..], &b"y 0 2 1 1 0 G\nab"[..]] {
            let (nodes, proxy) = cluster(1).await;
            let (mut stream, mut buf) = connect_and_auth(&proxy).await;
            stream.write_all(b"S 1 1\nav").await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            stream.write_all(b"S 1 1\nbw").await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

            for node in &nodes {
                node.close_once.store(true, Ordering::SeqCst);
            }
            stream.write_all(request).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
            let touches: usize = nodes.iter().map(|node| node.touches().len()).sum();
            assert_eq!(touches, 0, "no group was sent a second time");
        }
    }

    /// Issue #934: a live node and a dead address at replication 2, and a
    /// key whose primary is the dead one (so the live node is its replica).
    /// Returns (live node, proxy addr, that key).
    async fn live_replica_dead_primary_cluster() -> (MockNode, String, String) {
        let (live, proxy, key, _discovery) = live_replica_dead_primary_cluster_handle().await;
        (live, proxy, key)
    }

    /// `live_replica_dead_primary_cluster`, with the discovery handle, so a
    /// test can drop the dead node from the roster.
    async fn live_replica_dead_primary_cluster_handle()
    -> (MockNode, String, String, MockDiscoveryHandle) {
        let (mut live, proxy, dead_addr, discovery) = cluster_with_a_dead_node(1).await;
        let live = live.remove(0);
        let ring = RingView::new(discovery.roster.lock().unwrap().clone(), 2);
        let key = (0..64u8)
            .map(|index| format!("k{index}"))
            .find(|key| ring.owners(b"", key.as_bytes())[0] == dead_addr)
            .expect("some key routes to the dead node first");
        (live, proxy, key, discovery)
    }

    /// `live` mock nodes and one dead address at replication 2. Returns
    /// (live nodes, proxy addr, dead addr, discovery handle).
    async fn cluster_with_a_dead_node(
        live: usize,
    ) -> (Vec<MockNode>, String, String, MockDiscoveryHandle) {
        let mut nodes = Vec::new();
        for _ in 0..live {
            nodes.push(MockNode::start().await);
        }
        let dead_addr = DEAD_NODE_ADDR.to_string();
        let mut roster: Vec<(String, String)> = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (format!("node-live-{index}"), node.addr.clone()))
            .collect();
        roster.push(("node-dead".to_string(), dead_addr.clone()));
        let discovery = start_mock_discovery_handle(roster, 2).await;
        let proxy = start_proxy(&discovery.addr, None, 64).await;
        (nodes, proxy, dead_addr, discovery)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_touch_answered_r_leaves_the_replica_for_the_resend() {
        // Issue #934: the plain `t ... 0` used to go to the replica together
        // with the primary leg, so a primary that could not be reached
        // left the replica's copy expired before the re-fan asked it for
        // the key. Issue #2074: the re-fan's frame never left either, so
        // the client is answered `R` (nothing happened, resend), and the
        // replica must still not be touched — it was expired there, and
        // the resent `t ... 0 G` answered `N` once it reached the replica.
        for get in [false, true] {
            let (live, proxy, key, discovery) = live_replica_dead_primary_cluster_handle().await;
            store_on(&live, b"", key.as_bytes());
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
            let touch = |tag: u32| {
                if get {
                    format!("t 0 {} 0 G {tag}\n{key}", key.len())
                } else {
                    format!("t 0 {} 0 {tag}\n{key}", key.len())
                }
            };
            stream.write_all(touch(1).as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R 1");
            assert_eq!(
                live.touches(),
                Vec::<(Option<u64>, bool)>::new(),
                "get={get}: an `R` must leave the replica untouched"
            );
            assert_eq!(
                live.entry(b"", key.as_bytes()),
                Some(b"v".to_vec()),
                "get={get}"
            );

            // The dead primary leaves the roster; the resend `R` invited
            // reaches the replica, now the primary, which still has the
            // value and expires it. A single-key re-fan does not refresh
            // the ring (the background refresh would, within
            // `REFRESH_INTERVAL`), so a plain batch touch, whose retry pass
            // does, gets the proxy onto the new ring first.
            discovery
                .roster
                .lock()
                .unwrap()
                .retain(|(_, addr)| *addr == live.addr);
            let refresh = format!("y 0 1 {} 30 3\n{key}", key.len());
            stream.write_all(refresh.as_bytes()).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 1 S 3");
            live.touches.lock().unwrap().clear();
            stream.write_all(touch(2).as_bytes()).await.unwrap();
            if get {
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 0 2");
                read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
                assert_eq!(&buf.split_to(1)[..], b"v");
            } else {
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 2");
            }
            assert_eq!(live.touches(), vec![(Some(0), get)], "get={get}");
            assert!(live.entry(b"", key.as_bytes()).is_none(), "get={get}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_touch_reaches_the_replica_once_after_the_primary_answered() {
        // Issue #934: the primary's stale `W` costs one refresh-and-re-fan;
        // the replica is sent its plain touch exactly once, after the
        // primary answered — not once per fan-out — and the `G` answer is
        // the value, since no replica expired its copy ahead of time.
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let primary_addr = ring.owners(b"", b"key")[0].clone();
        let (primary, replica) = if primary_addr == nodes[0].addr {
            (&nodes[0], &nodes[1])
        } else {
            (&nodes[1], &nodes[0])
        };
        stream.write_all(b"S 3 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"t 0 3 0 G\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1 0");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");

        // The `W` answer is not logged by the mock; the re-fan's apply is.
        assert_eq!(primary.touches(), vec![(Some(0), true)]);
        assert_eq!(
            replica.touches(),
            vec![(Some(0), false)],
            "one plain touch, sent after the primary answered"
        );
        // Both copies are gone: the touch expired the key everywhere.
        stream.write_all(b"G 3\nkey").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_touch_with_an_unknown_outcome_still_expires_the_replica() {
        // Issue #2046: the primary applies the `t ... 0` and drops the
        // connection before answering. The frame is not sent again and the
        // client is told the outcome is unknown (issue #919), but the
        // replica used to keep its copy: a later `G` that fell back to it
        // returned the value, and it kept it once promoted. With
        // `refan`, the primary's first answer is a stale `W`, so the lost
        // reply is the re-fan's.
        for (get, refan) in [(false, false), (true, false), (false, true), (true, true)] {
            let (nodes, proxy, replica) = two_nodes_with_replica_of("key").await;
            let primary = &nodes[1 - replica];
            let replica = &nodes[replica];
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
            stream.write_all(b"S 3 1 1\nkeyv").await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");
            assert!(replica_settles_on(replica, b"key", Some(b"v")).await);

            if refan {
                primary.wrong_node_once.store(true, Ordering::SeqCst);
            }
            primary
                .close_after_touch_apply_once
                .store(true, Ordering::SeqCst);
            let request: &[u8] = if get {
                b"t 0 3 0 G 2\nkey"
            } else {
                b"t 0 3 0 2\nkey"
            };
            stream.write_all(request).await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
            assert_eq!(
                primary.touches(),
                vec![(Some(0), get)],
                "get={get} refan={refan}: the lost-reply attempt is not re-sent"
            );
            assert_eq!(
                replica.touches(),
                vec![(Some(0), false)],
                "get={get} refan={refan}: the replica is expired once, before the E"
            );
            assert!(
                replica.entry(b"", b"key").is_none(),
                "get={get} refan={refan}"
            );
        }
    }

    /// The replica of `key` in a two-node cluster, and the cluster's proxy.
    async fn two_nodes_with_replica_of(key: &str) -> (Vec<MockNode>, String, usize) {
        let (nodes, proxy) = cluster(2).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let primary_addr = ring.owners(b"", key.as_bytes())[0].clone();
        let replica = if primary_addr == nodes[0].addr { 1 } else { 0 };
        (nodes, proxy, replica)
    }

    async fn replica_settles_on(node: &MockNode, key: &[u8], want: Option<&[u8]>) -> bool {
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if node.entry(b"", key).as_deref() == want {
                // Give a late deferred leg the chance to undo it.
                tokio::time::sleep(Duration::from_millis(100)).await;
                return node.entry(b"", key).as_deref() == want;
            }
        }
        false
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_write_pipelined_behind_a_zero_ttl_touch_is_not_expired_on_the_replica() {
        // Issue #1847: `t k 0` sends the replica its plain touch only once
        // the primary has answered, and the `S` behind it went to the
        // replica straight away, so the late touch expired the
        // acknowledged value there.
        let (nodes, proxy, replica) = two_nodes_with_replica_of("key").await;
        *nodes[1 - replica].get_delay.lock().unwrap() = Duration::from_millis(150);
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"t 0 3 0\nkeyS 3 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert!(
            replica_settles_on(&nodes[replica], b"key", Some(b"v")).await,
            "the replica must hold the acknowledged write, not the late expiry"
        );
        assert_eq!(nodes[1 - replica].entry(b"", b"key"), Some(b"v".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_write_pipelined_behind_a_zero_ttl_batch_touch_is_not_expired_on_the_replica() {
        // Issue #1847, `y` form; a batch wider than `ORDER_MULTI_KEYS_MAX`
        // is registered for its namespace as a whole.
        for wide in [false, true] {
            let (nodes, proxy, replica) = two_nodes_with_replica_of("key").await;
            *nodes[1 - replica].get_delay.lock().unwrap() = Duration::from_millis(150);
            let (mut stream, mut buf) = connect_and_auth(&proxy).await;
            let mut keys = vec!["key".to_string()];
            if wide {
                keys.extend((0..ORDER_MULTI_KEYS_MAX + 1).map(|index| format!("w{index}")));
            }
            let lens: Vec<String> = keys.iter().map(|key| key.len().to_string()).collect();
            let request = format!(
                "y 0 {} {} 0\n{}S 3 1\nkeyv",
                keys.len(),
                lens.join(" "),
                keys.concat()
            );
            stream.write_all(request.as_bytes()).await.unwrap();
            let reply = read_line(&mut stream, &mut buf).await.unwrap();
            assert!(reply.starts_with("Y "), "wide={wide}: {reply}");
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
            assert!(
                replica_settles_on(&nodes[replica], b"key", Some(b"v")).await,
                "wide={wide}: the replica must hold the acknowledged write"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_plain_touch_that_waited_releases_its_order_once_enqueued() {
        // Issue #1865: a `t`/`y` with a TTL other than 0 that had to wait
        // (here behind an `i` on the key) held its order signal until every
        // owner had answered, so the `G` behind it reached the primary only
        // after the slow replica's touch reply. It must go out as soon as the
        // touch's frames are enqueued.
        for request in ["t 0 3 30 2\nkey", "y 0 1 3 30 2\nkey"] {
            let (nodes, proxy, replica) = two_nodes_with_replica_of("key").await;
            let primary = 1 - replica;
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
            *nodes[replica].get_delay.lock().unwrap() = Duration::from_millis(600);
            let frames = format!("i 0 3 1 1\nkey{request}G 3 3\nkey");
            stream.write_all(frames.as_bytes()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                nodes[primary].gets.load(Ordering::SeqCst),
                1,
                "{request:?}: the get must not wait for the replica's touch reply"
            );
            for _ in 0..3 {
                read_line(&mut stream, &mut buf).await.unwrap();
            }
        }
    }

    #[test]
    fn a_zero_ttl_touch_registers_in_the_connection_order_and_a_plain_one_does_not() {
        let mut order = ConnectionOrder::new();
        let expiring = order.admit(&touch_request(b"", b"k", Some(0), false));
        assert!(expiring.waits.is_empty() && !expiring.defer);
        let behind = order.admit(&order_request("get", "k"));
        assert_eq!(behind.waits.len(), 1, "a same-key request waits");
        assert!(behind.defer);
        let other = order.admit(&order_request("get", "other"));
        assert!(other.waits.is_empty(), "other keys do not");
        drop(expiring);
        let mut order = ConnectionOrder::new();
        let _plain = order.admit(&touch_request(b"", b"k", Some(30), false));
        assert!(order.admit(&order_request("get", "k")).waits.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_batch_touch_answered_w_leaves_the_replica_for_the_resend() {
        // Issue #934: the batch counterpart — the key's primary is dead, so
        // the key degrades to `W`; its replica must not have been sent the
        // plain `y ... 0` in the meantime. Issue #2074: nor once the retry
        // pass failed too, since its frame never left either: the `W`
        // invites a resend, which must still find the replica's copy.
        for get in [false, true] {
            let (live, proxy, key, discovery) = live_replica_dead_primary_cluster_handle().await;
            store_on(&live, b"", key.as_bytes());
            let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
            let touch = |tag: u32| {
                if get {
                    format!("y 0 1 {} 0 G {tag}\n{key}", key.len())
                } else {
                    format!("y 0 1 {} 0 {tag}\n{key}", key.len())
                }
            };
            stream.write_all(touch(1).as_bytes()).await.unwrap();
            let expected = if get { "M 1 W 1" } else { "Y 1 W 1" };
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), expected);
            assert_eq!(
                live.touches(),
                Vec::<(Option<u64>, bool)>::new(),
                "get={get}: a `W` must leave the replica untouched"
            );
            assert_eq!(
                live.entry(b"", key.as_bytes()),
                Some(b"v".to_vec()),
                "get={get}"
            );

            discovery
                .roster
                .lock()
                .unwrap()
                .retain(|(_, addr)| *addr == live.addr);
            stream.write_all(touch(2).as_bytes()).await.unwrap();
            if get {
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 1 1 2");
                read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
                assert_eq!(&buf.split_to(1)[..], b"v");
            } else {
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "Y 1 S 2");
            }
            assert_eq!(live.touches(), vec![(Some(0), get)], "get={get}");
            assert!(live.entry(b"", key.as_bytes()).is_none(), "get={get}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_batch_touch_answered_e_expires_the_replica_of_a_key_that_never_left() {
        // Issue #2074: one group's outcome is unknown, so the retry pass is
        // skipped and the whole frame is `E`. Another key's primary is
        // dead, so its frame never left; `E` promises no safe resend, so
        // that key's replica is expired as well (issue #2046), as the
        // client asked.
        let (nodes, proxy, dead_addr, discovery) = cluster_with_a_dead_node(2).await;
        let ring = RingView::new(discovery.roster.lock().unwrap().clone(), 2);
        let keys: Vec<String> = (0..255u8).map(|index| format!("k{index}")).collect();
        let lost_key = keys
            .iter()
            .find(|key| ring.owners(b"", key.as_bytes())[0] == nodes[0].addr)
            .expect("some key routes to node 0 first")
            .clone();
        let unsent_key = keys
            .iter()
            .find(|key| ring.owners(b"", key.as_bytes())[0] == dead_addr)
            .expect("some key routes to the dead node first")
            .clone();
        let unsent_replica = ring.owners(b"", unsent_key.as_bytes())[1].clone();
        let unsent_replica = nodes
            .iter()
            .find(|node| node.addr == unsent_replica)
            .unwrap();
        for node in &nodes {
            store_on(node, b"", lost_key.as_bytes());
            store_on(node, b"", unsent_key.as_bytes());
        }

        nodes[0]
            .close_after_touch_apply_once
            .store(true, Ordering::SeqCst);
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
        let request = format!(
            "y 0 2 {} {} 0 G 1\n{lost_key}{unsent_key}",
            lost_key.len(),
            unsent_key.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        assert!(
            unsent_replica.entry(b"", unsent_key.as_bytes()).is_none(),
            "the never-sent key's replica is expired before the E"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_batch_touch_reaches_the_replicas_once_after_the_primaries_answered() {
        // Issue #934: two keys with the same primary; the primary answers
        // the first key `W` once, so that key takes the refresh-and-retry
        // pass. The replica is then sent one plain `y` carrying both keys —
        // not the two frames (first pass, retry) it used to get — and the
        // `G` answers are the values.
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let keys: Vec<String> = (0..64u8)
            .map(|index| format!("k{index}"))
            .filter(|key| ring.owners(b"", key.as_bytes())[0] == nodes[0].addr)
            .take(2)
            .collect();
        assert_eq!(keys.len(), 2, "two keys with node-a as their primary");
        let (primary, replica) = (&nodes[0], &nodes[1]);
        for key in &keys {
            stream
                .write_all(format!("S {} 1\n{key}v", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }

        primary.wrong_node_once.store(true, Ordering::SeqCst);
        let request = format!(
            "y 0 2 {} {} 0 G\n{}{}",
            keys[0].len(),
            keys[1].len(),
            keys[0],
            keys[1]
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"vv");

        // First pass: the second key applied (the first answered `W`, not
        // logged); retry pass: the first key applied.
        assert_eq!(primary.touches(), vec![(Some(0), true), (Some(0), true)]);
        assert_eq!(
            replica.touches(),
            vec![(Some(0), false), (Some(0), false)],
            "one plain batch of both keys, sent after the primaries answered"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_batch_touch_expires_the_replicas_of_the_answered_keys_when_another_leg_is_lost()
     {
        // Issue #966: two keys with different primaries. One primary
        // applies its leg and drops the connection before answering, so
        // the frame is `E` (outcome unknown, issue #919). The other primary
        // answered and expired its copy, so its key's replica must still
        // be sent the plain touch, as the SDKs send it; the proxy used to
        // skip every deferred leg of an `E` frame.
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let key_with_primary = |node: &MockNode| {
            (0..64u8)
                .map(|index| format!("k{index}"))
                .find(|key| ring.owners(b"", key.as_bytes())[0] == node.addr)
                .expect("some key routes to the node first")
        };
        let lost_key = key_with_primary(&nodes[0]);
        let answered_key = key_with_primary(&nodes[1]);
        for key in [&lost_key, &answered_key] {
            stream
                .write_all(format!("S {} 1\n{key}v", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }

        nodes[0]
            .close_after_touch_apply_once
            .store(true, Ordering::SeqCst);
        let request = format!(
            "y 0 2 {} {} 0 G\n{lost_key}{answered_key}",
            lost_key.len(),
            answered_key.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");

        // node-a applied its primary leg and dropped the connection, then
        // was sent the plain touch for the key node-b answered.
        assert_eq!(
            nodes[0].touches(),
            vec![(Some(0), true), (Some(0), false)],
            "the answered key's replica is expired although the frame is E"
        );
        // node-b answered its primary leg. Issue #2046: the lost key's
        // outcome is unknown, but its primary leg is not sent again, so
        // its replica is expired too before the frame is answered.
        assert_eq!(
            nodes[1].touches(),
            vec![(Some(0), true), (Some(0), false)],
            "the lost key's replica is expired too"
        );
        assert!(nodes[1].entry(b"", lost_key.as_bytes()).is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_batch_touch_expires_the_fresh_first_owner_of_a_key_its_old_primary_answered()
     {
        // Issue #966: the ring changes between the two passes — the retry's
        // refresh picks up a joiner. A key the old primary answered in the
        // first pass has that joiner as its first owner on the fresh ring;
        // the deferred legs must reach every current owner but the node
        // that answered, the first owner included. Picking "the fresh
        // ring's rank 1 and below" skipped the joiner and touched the old
        // primary, which had already expired its copy, again.
        let node_a = MockNode::start().await;
        let node_b = MockNode::start().await;
        let node_c = MockNode::start().await;
        let old_roster = vec![
            ("node-a".to_string(), node_a.addr.clone()),
            ("node-b".to_string(), node_b.addr.clone()),
        ];
        let mut new_roster = old_roster.clone();
        new_roster.push(("node-c".to_string(), node_c.addr.clone()));
        let discovery = start_mock_discovery_handle(old_roster.clone(), 2).await;
        let proxy = start_proxy(&discovery.addr, None, 64).await;
        let old_ring = RingView::new(old_roster, 2);
        let new_ring = RingView::new(new_roster.clone(), 2);
        // Both keys have node-a first on the old ring. The answered key has
        // node-c then node-a on the fresh ring; the retried key keeps
        // node-a then node-b, so node-c sees nothing but the deferred leg.
        let old_primary_a: Vec<String> = (0..512u16)
            .map(|index| format!("k{index}"))
            .filter(|key| old_ring.owners(b"", key.as_bytes())[0] == node_a.addr)
            .collect();
        let answered_key = old_primary_a
            .iter()
            .find(|key| {
                new_ring.owners(b"", key.as_bytes())
                    == vec![node_c.addr.clone(), node_a.addr.clone()]
            })
            .expect("a key with node-c then node-a on the fresh ring")
            .clone();
        let retried_key = old_primary_a
            .iter()
            .find(|key| {
                new_ring.owners(b"", key.as_bytes())
                    == vec![node_a.addr.clone(), node_b.addr.clone()]
            })
            .expect("a key with node-a then node-b on the fresh ring")
            .clone();

        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        for key in [&retried_key, &answered_key] {
            stream
                .write_all(format!("S {} 1\n{key}v", key.len()).as_bytes())
                .await
                .unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        }

        // The joiner is on the roster the retry's refresh fetches; node-a
        // answers the frame's first key `W` to force that refresh.
        *discovery.roster.lock().unwrap() = new_roster;
        node_a.wrong_node_once.store(true, Ordering::SeqCst);
        let request = format!(
            "y 0 2 {} {} 0 G\n{retried_key}{answered_key}",
            retried_key.len(),
            answered_key.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "M 2 1 1");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"vv");

        assert_eq!(
            node_c.touches(),
            vec![(Some(0), false)],
            "the answered key's new first owner is sent the plain touch"
        );
        // node-a: the answered key in the first pass, the retried key in
        // the second — and no plain touch, it is the node that answered.
        assert_eq!(node_a.touches(), vec![(Some(0), true), (Some(0), true)]);
        assert_eq!(
            node_b.touches(),
            vec![(Some(0), false)],
            "the retried key's other owner is sent the plain touch"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_ttl_touch_the_node_refuses_is_r_not_an_unknown_outcome() {
        // A `W` or `E` means the frame was refused and nothing expired, so it
        // is no unknown outcome. The node's `E` is its real wire form, the
        // untagged `En` and then the close. The ring still being stale after the
        // refresh, or the node failing the retry, must reach a retry-capable
        // client as `R` (and the connection must stay usable), not as the
        // fatal `E` + close of an `i`, `k` or `x` whose outcome is unknown.
        let cases: [(&str, &[&'static str]); 3] = [
            ("W on the first send and again on the retry", &["W", "W"]),
            ("W on the first send, E on the retry", &["W", "E"]),
            ("E on the first send", &["E"]),
        ];
        for (name, refusals) in cases {
            for get in [false, true] {
                let (nodes, proxy) = cluster(1).await;
                let mut stream = TcpStream::connect(&proxy).await.unwrap();
                stream.write_all(b"A 1 R\nx").await.unwrap();
                let mut buf = BytesMut::new();
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");
                stream.write_all(b"S 3 1\nkeyv").await.unwrap();
                assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

                for node in &nodes {
                    node.refuse_touches
                        .lock()
                        .unwrap()
                        .extend(refusals.iter().copied());
                }
                let request: &[u8] = if get {
                    b"t 0 3 0 G\nkey"
                } else {
                    b"t 0 3 0\nkey"
                };
                stream.write_all(request).await.unwrap();
                assert_eq!(
                    read_line(&mut stream, &mut buf).await.unwrap(),
                    "R",
                    "{name}, get={get}"
                );
                for node in &nodes {
                    assert!(node.touches().is_empty(), "{name}: a refused touch applied");
                }

                // The connection stays open and the key was never expired.
                stream.write_all(request).await.unwrap();
                let expected = if get { "V 1 0" } else { "S" };
                assert_eq!(
                    read_line(&mut stream, &mut buf).await.unwrap(),
                    expected,
                    "{name}, get={get}: the retry"
                );
            }
        }
    }

    // Issue #1487: a node's refusal is the untagged `En\n` and a close, and
    // answers the request at the head of the reservation queue. For `i`, `k`
    // and `x`, whose outcome is unknown after any other failure, it is the
    // retryable `R`, and the node is not asked again.
    #[tokio::test(flavor = "current_thread")]
    async fn an_incr_or_cas_the_node_refuses_is_r_not_an_unknown_outcome() {
        let requests: [(&str, &[u8]); 3] = [
            ("i", b"i 0 1 5\nk"),
            ("k", b"k 0 1 3 P\nkBob"),
            ("x", b"x 0 1 0123456789abcdef0123456789abcdef\nk"),
        ];
        for (name, request) in requests {
            let (nodes, proxy) = cluster(1).await;
            let mut stream = TcpStream::connect(&proxy).await.unwrap();
            stream.write_all(b"A 1 R\nx").await.unwrap();
            let mut buf = BytesMut::new();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");
            stream.write_all(b"S 1 2\nk10").await.unwrap();
            assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

            nodes[0].refuse_once.store(true, Ordering::SeqCst);
            stream.write_all(request).await.unwrap();
            assert_eq!(
                read_line(&mut stream, &mut buf).await.unwrap(),
                "R",
                "{name}"
            );
            assert_eq!(nodes[0].incrs(), 0, "{name}");
            assert_eq!(nodes[0].cas_sets() + nodes[0].cas_deletes(), 0, "{name}");
            assert_eq!(nodes[0].entry(b"", b"k"), Some(b"10".to_vec()), "{name}");

            // The connection to the proxy is intact, and the next request
            // goes to the node on a fresh connection.
            stream.write_all(b"i 0 1 5\nk").await.unwrap();
            assert_eq!(
                read_line(&mut stream, &mut buf).await.unwrap(),
                "I 2",
                "{name}"
            );
            assert_eq!(nodes[0].auth_count.load(Ordering::SeqCst), 2, "{name}");
        }
    }

    // Issue #1487: the refusal is read as the answer to the request it
    // belongs to, and the close that follows is an ordinary close of the
    // shared connection: the next request redials and is served.
    #[tokio::test(flavor = "current_thread")]
    async fn the_next_request_after_a_refusal_redials_and_is_served() {
        let node = MockNode::start().await;
        let roster = vec![("node-a".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, None, 64).await;
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");
        stream.write_all(b"S 1 2\nk10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        node.refuse_once.store(true, Ordering::SeqCst);
        stream.write_all(b"i 0 1 5\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R");

        stream.write_all(b"G 1\nk").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"10");
    }

    #[tokio::test]
    async fn read_reply_takes_an_untagged_en_as_the_refusal_of_any_request_kind() {
        for expect in [
            Expect::Value,
            Expect::Stored,
            Expect::Deleted,
            Expect::Cleared,
            Expect::Incremented,
            Expect::CasSet,
            Expect::Touch,
            Expect::Touched,
            Expect::Multi,
            Expect::MultiAck,
            Expect::MultiTouch,
        ] {
            let mut stream = std::io::Cursor::new(b"En\n".to_vec());
            let mut buf = BytesMut::new();
            let reply = read_reply(&mut stream, &mut buf, 7, expect)
                .await
                .expect("a node's refusal is an answer");
            assert!(matches!(reply, NodeReply::Error));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_touch_that_cannot_reach_its_node_is_r_to_a_retry_capable_client() {
        // The retryable status, not the fatal `E` an `i`, `k` or `x` gets
        // when its outcome is unknown: a touch can always be sent again.
        let proxy = dead_node_cluster().await;
        let mut stream = TcpStream::connect(&proxy).await.unwrap();
        stream.write_all(b"A 1 R\nx").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "On");

        stream.write_all(b"t 0 4 30\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R");
        stream.write_all(b"t 0 4 30 G\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "R");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pipelined_touch_then_get_reach_the_node_in_the_clients_order() {
        let (nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 3 1\nkeyv").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        stream
            .write_all(b"t 0 3 30\nkeyG 3\nkeyt 0 3 G\nkey")
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "V 1");
        read_exact_into(&mut stream, &mut buf, 1).await.unwrap();
        assert_eq!(&buf.split_to(1)[..], b"v");
        let touches: usize = nodes.iter().map(|node| node.touches().len()).sum();
        assert_eq!(touches, 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incr_never_replays_once_the_primary_may_have_applied_it() {
        // Issue #272: the primary applies the delta but the reply is
        // lost (`close_after_incr_apply_once` — the connection drops
        // after the store update, before the `I` reply is written). A
        // naive retry would resend `i` and double-apply the delta; the
        // fix is to surface an error to the client instead. Proven two
        // ways: the node's `incrs` counter stops at 1 (no replayed `i`
        // frame), and the stored value is `10 + 5`, never `10 + 5 + 5`.
        let (nodes, proxy) = cluster(1).await;
        let node = &nodes[0];
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

        stream.write_all(b"S 7 2 1\ncounter10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");

        node.close_after_incr_apply_once
            .store(true, Ordering::SeqCst);
        stream.write_all(b"i 0 7 5 2\ncounter").await.unwrap();
        // Not `R`, even for a retry-capable client: `R` means "not
        // applied, re-send", and every SDK would re-send and move the
        // counter twice. The fatal `E` and a close are what the client
        // gets — "may have been applied", which it resolves by reading
        // the key. A successful `I` here would mean a replayed frame.
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        assert!(
            read_line(&mut stream, &mut buf).await.is_err(),
            "the connection is closed after the fatal E"
        );

        assert_eq!(
            node.incrs(),
            1,
            "the lost-reply attempt must not be replayed onto the primary"
        );
        assert_eq!(
            node.entry(b"", b"counter"),
            Some(b"15".to_vec()),
            "the delta must be applied exactly once"
        );

        // A fresh connection's INCR continues from the single applied
        // delta.
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
        stream.write_all(b"i 0 7 5 3\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2 3");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"20");
    }

    /// Issue #2002: the `E` for an upstream failure closed the connection
    /// without the bounded drain the client's own rejections get, so
    /// frames pipelined behind the failed request were still unread at
    /// the close, which sent a reset in place of a FIN (and could discard
    /// the `E`).
    #[tokio::test(flavor = "current_thread")]
    async fn an_upstream_failure_e_with_frames_pipelined_behind_it_gets_e_then_eof() {
        let (nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
        stream.write_all(b"S 7 2 1\ncounter10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");
        assert!(buf.is_empty());
        nodes[0]
            .close_after_incr_apply_once
            .store(true, Ordering::SeqCst);

        let mut frames = b"i 0 7 5 2\ncounter".to_vec();
        for tag in 3..=60_000 {
            frames.extend_from_slice(format!("G 1 {tag}\nk").as_bytes());
        }
        // Written while the replies are read: the proxy stops reading once
        // its writer has sent the `E`, so the whole batch may not fit in
        // the socket buffers.
        let (mut read_half, mut write_half) = stream.split();
        let write = async {
            let _ = write_half.write_all(&frames).await;
        };
        let read = async {
            let mut response = Vec::new();
            let result = timeout(UPSTREAM_IO_TIMEOUT, read_half.read_to_end(&mut response))
                .await
                .expect("the proxy must close the connection after the E");
            (result, response)
        };
        let ((), (result, response)) = tokio::join!(write, read);
        result.expect("the close after the E must be a FIN, not a reset");
        assert_eq!(response, b"E\n");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pipelined_incr_behind_a_lost_reply_is_not_replayed_on_the_redial() {
        // Issue #497: two clients' INCRs share one backend connection.
        // The node applies both, answers neither, and drops the
        // connection. The reader poisons on the first missing reply;
        // the second request was already written (and applied), so it
        // must surface as "may have been applied" — not as `not_sent`,
        // which would replay it onto the redialed connection and apply
        // the delta a third time. Proven by the node's `i` count (2,
        // not 3) and the stored value (10 + 5 + 5, never + 5 again).
        let (nodes, proxy) = cluster(1).await;
        let node = &nodes[0];
        let (mut first, mut first_buf) = connect_and_auth_tagged(&proxy).await;
        let (mut second, mut second_buf) = connect_and_auth_tagged(&proxy).await;

        first.write_all(b"S 7 2 1\ncounter10").await.unwrap();
        assert_eq!(read_line(&mut first, &mut first_buf).await.unwrap(), "S 1");

        node.close_after_incr_applies.store(2, Ordering::SeqCst);
        first.write_all(b"i 0 7 5 2\ncounter").await.unwrap();
        second.write_all(b"i 0 7 5 3\ncounter").await.unwrap();

        // Both callers get the fatal `E` and a close: "may have been
        // applied" is never softened to `R`, which would make each
        // re-send its `i` and move the counter again.
        assert_eq!(read_line(&mut first, &mut first_buf).await.unwrap(), "E");
        assert!(read_line(&mut first, &mut first_buf).await.is_err());
        assert_eq!(read_line(&mut second, &mut second_buf).await.unwrap(), "E");
        assert!(read_line(&mut second, &mut second_buf).await.is_err());

        assert_eq!(
            node.incrs(),
            2,
            "the pipelined INCR behind the lost reply must not be replayed"
        );
        assert_eq!(
            node.entry(b"", b"counter"),
            Some(b"20".to_vec()),
            "each delta must be applied exactly once"
        );

        // The pool redials on the next request: a fresh INCR works and
        // continues from the two applied deltas.
        let (mut second, mut second_buf) = connect_and_auth_tagged(&proxy).await;
        second.write_all(b"i 0 7 5 4\ncounter").await.unwrap();
        assert_eq!(
            read_line(&mut second, &mut second_buf).await.unwrap(),
            "I 2 4"
        );
        read_exact_into(&mut second, &mut second_buf, 2)
            .await
            .unwrap();
        assert_eq!(&second_buf.split_to(2)[..], b"25");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incr_on_a_non_numeric_value_answers_t() {
        let (_nodes, proxy) = cluster(1).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        stream.write_all(b"i 0 4 1\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "T");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_set_through_the_proxy_succeeds_on_absent_and_fails_on_present() {
        // R=2 over the two-node roster so *both* nodes always own the
        // key, regardless of which one the ring's hash picks as primary
        // for "k" — same reasoning as `a_write_reaches_all_replicas_before_the_ack`.
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        // Absent-conditioned set succeeds on a missing key.
        stream.write_all(b"k 0 1 5 A\nkAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        // The same condition now fails — the key exists.
        stream.write_all(b"k 0 1 3 A\nkBob").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(nodes[0].entry(b"", b"k"), Some(b"Alice".to_vec()));

        // Present-conditioned set succeeds now that the key exists.
        stream.write_all(b"k 0 1 3 P\nkBob").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(nodes[0].entry(b"", b"k"), Some(b"Bob".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_set_with_a_digest_condition_replaces_only_on_an_exact_match() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        let stale = mock_content_digest(b"someone-else");
        stream
            .write_all(format!("k 0 4 3 {stale}\nnameBob").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(nodes[0].entry(b"", b"name"), Some(b"Alice".to_vec()));

        let current = mock_content_digest(b"Alice");
        stream
            .write_all(format!("k 0 4 3 {current}\nnameBob").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert_eq!(nodes[0].entry(b"", b"name"), Some(b"Bob".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_delete_through_the_proxy_removes_only_on_a_matching_digest() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        let stale = mock_content_digest(b"someone-else");
        stream
            .write_all(format!("x 0 4 {stale}\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");
        assert_eq!(nodes[0].entry(b"", b"name"), Some(b"Alice".to_vec()));

        let current = mock_content_digest(b"Alice");
        stream
            .write_all(format!("x 0 4 {current}\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");
        assert_eq!(nodes[0].entry(b"", b"name"), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cas_results_fan_out_never_replays_the_operation_on_a_replica() {
        // Same proof as `an_incr_results_fan_out_never_replays_the_increment_on_a_replica`,
        // for `k`/`x`: a naive fan-out that resent the operation itself
        // would still land on the right value here (both owners start
        // from the same seed) — the real proof is that the replica's
        // `cas_sets`/`cas_deletes` counters stay 0.
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        let primary_addr = ring.owners(b"", b"name")[0].clone();
        let (primary, replica) = if primary_addr == nodes[0].addr {
            (&nodes[0], &nodes[1])
        } else {
            (&nodes[1], &nodes[0])
        };

        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        let alice_digest = mock_content_digest(b"Alice");
        stream
            .write_all(format!("k 0 4 3 {alice_digest}\nnameBob").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        assert_eq!(primary.cas_sets(), 1);
        assert_eq!(replica.cas_sets(), 0);
        assert_eq!(primary.entry(b"", b"name"), Some(b"Bob".to_vec()));
        assert_eq!(replica.entry(b"", b"name"), Some(b"Bob".to_vec()));

        let bob_digest = mock_content_digest(b"Bob");
        stream
            .write_all(format!("x 0 4 {bob_digest}\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");

        assert_eq!(primary.cas_deletes(), 1);
        assert_eq!(replica.cas_deletes(), 0);
        assert_eq!(primary.entry(b"", b"name"), None);
        assert_eq!(replica.entry(b"", b"name"), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_set_never_replays_once_the_primary_may_have_applied_it() {
        // Issue #293: same proof as
        // `incr_never_replays_once_the_primary_may_have_applied_it` (#272),
        // for `k`. The primary applies the CAS but the reply is lost
        // (`close_after_cas_set_apply_once` — the connection drops after
        // the store update, before the `S` reply is written). A naive
        // retry would resend `k` and could double-apply the operation
        // against a condition that has since changed; the fix surfaces
        // an error to the client instead. Proven two ways: the node's
        // `cas_sets` counter stops at 1 (no replayed `k` frame), and the
        // stored value reflects exactly one application.
        // R=1: only one of the two nodes owns "name" — determine which
        // (same reasoning as `a_cas_results_fan_out_never_replays_the_operation_on_a_replica`)
        // so the close-after-apply knob is armed on whichever one the
        // ring actually routes the CAS to.
        let (nodes, proxy) = cluster(1).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            1,
        );
        let primary_addr = ring.owners(b"", b"name")[0].clone();
        let node = if primary_addr == nodes[0].addr {
            &nodes[0]
        } else {
            &nodes[1]
        };
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

        stream.write_all(b"S 4 5 1\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");

        let alice_digest = mock_content_digest(b"Alice");
        node.close_after_cas_set_apply_once
            .store(true, Ordering::SeqCst);
        stream
            .write_all(format!("k 0 4 3 {alice_digest} 2\nnameBob").as_bytes())
            .await
            .unwrap();
        // The fatal `E` and a close, never `R`: `R` means "not applied,
        // re-send", and a re-sent `k` could apply twice. A successful `S`
        // here would mean a replayed frame.
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        assert!(read_line(&mut stream, &mut buf).await.is_err());

        assert_eq!(
            node.cas_sets(),
            1,
            "the lost-reply attempt must not be replayed onto the primary"
        );
        assert_eq!(
            node.entry(b"", b"name"),
            Some(b"Bob".to_vec()),
            "the CAS must be applied exactly once"
        );

        // A fresh connection's CAS observes the single applied write.
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
        let bob_digest = mock_content_digest(b"Bob");
        stream
            .write_all(format!("k 0 4 5 {bob_digest} 3\nnameCarol").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 3");
        assert_eq!(node.entry(b"", b"name"), Some(b"Carol".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_delete_never_replays_once_the_primary_may_have_applied_it() {
        // Same proof as `cas_set_never_replays_once_the_primary_may_have_applied_it`,
        // for `x`.
        let (nodes, proxy) = cluster(1).await;
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            1,
        );
        let primary_addr = ring.owners(b"", b"name")[0].clone();
        let node = if primary_addr == nodes[0].addr {
            &nodes[0]
        } else {
            &nodes[1]
        };
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;

        stream.write_all(b"S 4 5 1\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 1");

        let alice_digest = mock_content_digest(b"Alice");
        node.close_after_cas_delete_apply_once
            .store(true, Ordering::SeqCst);
        stream
            .write_all(format!("x 0 4 {alice_digest} 2\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "E");
        assert!(read_line(&mut stream, &mut buf).await.is_err());

        assert_eq!(
            node.cas_deletes(),
            1,
            "the lost-reply attempt must not be replayed onto the primary"
        );
        assert_eq!(
            node.entry(b"", b"name"),
            None,
            "the delete must be applied exactly once"
        );

        // A fresh connection's write/delete cycle works and sees the
        // single applied delete.
        let (mut stream, mut buf) = connect_and_auth_tagged(&proxy).await;
        stream.write_all(b"S 4 3 3\nnameBob").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S 3");
        let bob_digest = mock_content_digest(b"Bob");
        stream
            .write_all(format!("x 0 4 {bob_digest} 4\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D 4");
        assert_eq!(node.entry(b"", b"name"), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_set_retries_in_full_when_the_request_was_never_sent() {
        // Issue #293: the flip side of
        // `cas_set_never_replays_once_the_primary_may_have_applied_it`
        // above — when `pending` fails with the `request_not_sent`
        // marker (the frame provably never reached the backend's
        // socket, e.g. `enqueue`'s own dial-backoff fast-fail),
        // `finish_primary_evaluated` must still retry the whole CAS via
        // `refan_primary_evaluated`, exactly as it does for `i` (#272).
        // Driving `finish_primary_evaluated` directly with a synthetic
        // not-sent failure isolates that guard deterministically —
        // proven by the retry reaching the real node and landing the
        // write.
        let node = MockNode::start().await;
        let ring = Arc::new(RingView::new(
            vec![("node-a".to_string(), node.addr.clone())],
            1,
        ));
        let context = ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(Some(ring)).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        };

        let pending: PendingReply = PendingReply::failed(not_sent(io::Error::other(
            "simulated: never reached the wire",
        )));
        let outcome = finish_primary_evaluated(
            &context,
            &PrimaryCommand::CasSet {
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"Alice"),
                ttl: None,
            },
            (b"", b"name"),
            vec![node.addr.clone()],
            pending,
            None,
            false,
        )
        .await;

        match outcome {
            Ok(bytes) => assert_eq!(bytes, respond("S", None)),
            Err(_) => {
                panic!("a request_not_sent failure must still retry the CAS, not surface Fatal")
            }
        }
        assert_eq!(node.entry(b"", b"name"), Some(b"Alice".to_vec()));
        assert_eq!(
            node.cas_sets(),
            1,
            "exactly one `k` frame must reach the node — the retry, not a replay"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cas_delete_retries_in_full_when_the_request_was_never_sent() {
        // Same proof as `cas_set_retries_in_full_when_the_request_was_never_sent`,
        // for `x`.
        let node = MockNode::start().await;
        let ring = Arc::new(RingView::new(
            vec![("node-a".to_string(), node.addr.clone())],
            1,
        ));
        let context = ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(Some(ring)).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        };

        // Seed the node directly so the CAS delete's digest condition
        // holds once the retry reaches it.
        node.store
            .lock()
            .unwrap()
            .insert((b"".to_vec(), b"name".to_vec()), b"Alice".to_vec());
        let expected_digest = {
            use sha2::{Digest, Sha256};
            let hash = Sha256::digest(b"Alice");
            let mut digest = [0u8; 16];
            digest.copy_from_slice(&hash[..16]);
            digest
        };

        let pending: PendingReply = PendingReply::failed(not_sent(io::Error::other(
            "simulated: never reached the wire",
        )));
        let outcome = finish_primary_evaluated(
            &context,
            &PrimaryCommand::CasDelete { expected_digest },
            (b"", b"name"),
            vec![node.addr.clone()],
            pending,
            None,
            false,
        )
        .await;

        match outcome {
            Ok(bytes) => assert_eq!(bytes, respond("D", None)),
            Err(_) => panic!(
                "a request_not_sent failure must still retry the CAS delete, not surface Fatal"
            ),
        }
        assert_eq!(node.entry(b"", b"name"), None);
        assert_eq!(
            node.cas_deletes(),
            1,
            "exactly one `x` frame must reach the node — the retry, not a replay"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refan_cas_set_never_replays_once_the_primary_may_have_applied_it() {
        // Issue #322: the `k` refan used to retry its own primary leg
        // via the unconditionally-retrying `call` — safe for
        // `Set`/`Delete`, but `k` is exactly as non-idempotent here as it
        // is on its first attempt (#293). Arms
        // `close_after_cas_set_apply_once` on the node `refan_primary_evaluated`
        // itself dispatches to, proving the fix (`call_non_idempotent`)
        // stops retrying a `k` that may have reached the primary instead
        // of resending it and re-evaluating (and possibly misreporting)
        // the condition against a value the first attempt already wrote.
        let node = MockNode::start().await;
        let ring = Arc::new(RingView::new(
            vec![("node-a".to_string(), node.addr.clone())],
            1,
        ));
        let context = ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(Some(ring)).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        };

        node.close_after_cas_set_apply_once
            .store(true, Ordering::SeqCst);
        let outcome = refan_primary_evaluated(
            &context,
            &PrimaryCommand::CasSet {
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"Alice"),
                ttl: None,
            },
            (b"", b"name"),
            None,
            false,
        )
        .await;

        assert!(
            outcome.is_err(),
            "a lost reply after the refanned `k` may have applied must surface Fatal, not the answer to a replayed frame"
        );
        assert_eq!(
            node.cas_sets(),
            1,
            "the lost-reply refan attempt must not be replayed onto the primary"
        );
        assert_eq!(
            node.entry(b"", b"name"),
            Some(b"Alice".to_vec()),
            "the CAS must be applied exactly once"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refan_cas_delete_never_replays_once_the_primary_may_have_applied_it() {
        // Same proof as
        // `refan_cas_set_never_replays_once_the_primary_may_have_applied_it`,
        // for the `x` refan (issue #322).
        let node = MockNode::start().await;
        let ring = Arc::new(RingView::new(
            vec![("node-a".to_string(), node.addr.clone())],
            1,
        ));
        let context = ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(Some(ring)).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        };

        node.store
            .lock()
            .unwrap()
            .insert((b"".to_vec(), b"name".to_vec()), b"Alice".to_vec());
        let expected_digest = {
            use sha2::{Digest, Sha256};
            let hash = Sha256::digest(b"Alice");
            let mut digest = [0u8; 16];
            digest.copy_from_slice(&hash[..16]);
            digest
        };

        node.close_after_cas_delete_apply_once
            .store(true, Ordering::SeqCst);
        let outcome = refan_primary_evaluated(
            &context,
            &PrimaryCommand::CasDelete { expected_digest },
            (b"", b"name"),
            None,
            false,
        )
        .await;

        assert!(
            outcome.is_err(),
            "a lost reply after the refanned `x` may have applied must surface Fatal, not the answer to a replayed frame"
        );
        assert_eq!(
            node.cas_deletes(),
            1,
            "the lost-reply refan attempt must not be replayed onto the primary"
        );
        assert_eq!(
            node.entry(b"", b"name"),
            None,
            "the delete must be applied exactly once"
        );
    }

    // ── primary-evaluated commands (`i`, `k`, `x`): the shared skeleton ──
    //
    // These pin the behaviour `finish_*` / `refan_*` have in common, one
    // command at a time, so a change to the skeleton shows up for each.

    fn context_with_ring(ring: Option<Arc<RingView>>) -> ProxyContext {
        ProxyContext {
            secret: None,
            tls_connector: None,
            ring: watch::channel(ring).1,
            refresh_now: mpsc::channel(4).0,
            drain: watch::channel(false).1,
            backends: Arc::new(SharedBackends::new()),
            requests_total: std::sync::atomic::AtomicU64::new(0),
            upstream_failures_total: std::sync::atomic::AtomicU64::new(0),
            replica_refusals_total: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn one_node_ring(node: &MockNode) -> Arc<RingView> {
        Arc::new(RingView::new(
            vec![("node-a".to_string(), node.addr.clone())],
            1,
        ))
    }

    /// The primary and the replica of `key` in a two-node, R=2 `cluster`.
    fn primary_and_replica<'a>(nodes: &'a [MockNode], key: &[u8]) -> (&'a MockNode, &'a MockNode) {
        let ring = RingView::new(
            vec![
                ("node-a".to_string(), nodes[0].addr.clone()),
                ("node-b".to_string(), nodes[1].addr.clone()),
            ],
            2,
        );
        if ring.owners(b"", key)[0] == nodes[0].addr {
            (&nodes[0], &nodes[1])
        } else {
            (&nodes[1], &nodes[0])
        }
    }

    fn digest_of(value: &[u8]) -> [u8; 16] {
        use sha2::{Digest, Sha256};
        let hash = Sha256::digest(value);
        let mut digest = [0u8; 16];
        digest.copy_from_slice(&hash[..16]);
        digest
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_incr_answered_w_is_redone_on_the_refreshed_ring_and_fans_out_its_result() {
        let (nodes, proxy) = cluster(2).await;
        let (primary, replica) = primary_and_replica(&nodes, b"counter");
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 7 2\ncounter10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"i 0 7 5\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"15");

        // The `W` answer applied nothing; the redo applied the delta once.
        assert!(
            !primary.wrong_node_once.load(Ordering::SeqCst),
            "W was served"
        );
        assert_eq!(primary.incrs(), 1);
        assert_eq!(replica.incrs(), 0);
        assert_eq!(primary.entry(b"", b"counter"), Some(b"15".to_vec()));
        assert_eq!(replica.entry(b"", b"counter"), Some(b"15".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cas_set_answered_w_is_redone_on_the_refreshed_ring_and_fans_out_its_value() {
        let (nodes, proxy) = cluster(2).await;
        let (primary, replica) = primary_and_replica(&nodes, b"name");
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.wrong_node_once.store(true, Ordering::SeqCst);
        let current = mock_content_digest(b"Alice");
        stream
            .write_all(format!("k 0 4 3 {current}\nnameBob").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        assert!(
            !primary.wrong_node_once.load(Ordering::SeqCst),
            "W was served"
        );
        assert_eq!(primary.cas_sets(), 1);
        assert_eq!(replica.cas_sets(), 0);
        assert_eq!(primary.entry(b"", b"name"), Some(b"Bob".to_vec()));
        assert_eq!(replica.entry(b"", b"name"), Some(b"Bob".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cas_delete_answered_w_is_redone_on_the_refreshed_ring_and_fans_out_the_delete() {
        let (nodes, proxy) = cluster(2).await;
        let (primary, replica) = primary_and_replica(&nodes, b"name");
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        primary.wrong_node_once.store(true, Ordering::SeqCst);
        let current = mock_content_digest(b"Alice");
        stream
            .write_all(format!("x 0 4 {current}\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "D");

        assert!(
            !primary.wrong_node_once.load(Ordering::SeqCst),
            "W was served"
        );
        assert_eq!(primary.cas_deletes(), 1);
        assert_eq!(replica.cas_deletes(), 0);
        assert_eq!(primary.entry(b"", b"name"), None);
        assert_eq!(replica.entry(b"", b"name"), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_redo_after_w_still_reports_a_no_op_and_fans_nothing_out() {
        let (nodes, proxy) = cluster(2).await;
        let (primary, replica) = primary_and_replica(&nodes, b"name");
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;
        stream.write_all(b"S 4 5\nnameAlice").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        let sets_before = replica.set_ttls().len();

        // `i` on a value that is not a number: `T`.
        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"i 0 4 1\nname").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "T");

        // `i` on a missing key: `N`. That key has its own primary.
        let (missing_primary, _) = primary_and_replica(&nodes, b"missing");
        missing_primary
            .wrong_node_once
            .store(true, Ordering::SeqCst);
        stream.write_all(b"i 0 7 1\nmissing").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");

        // `k` whose digest condition does not hold: `N`.
        primary.wrong_node_once.store(true, Ordering::SeqCst);
        let stale = mock_content_digest(b"someone-else");
        stream
            .write_all(format!("k 0 4 3 {stale}\nnameBob").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");

        // `x` whose digest does not match: `N`.
        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream
            .write_all(format!("x 0 4 {stale}\nname").as_bytes())
            .await
            .unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "N");

        for node in &nodes {
            assert!(
                !node.wrong_node_once.load(Ordering::SeqCst),
                "every armed W was served, so each answer came from a redo"
            );
        }
        assert_eq!(primary.entry(b"", b"name"), Some(b"Alice".to_vec()));
        assert_eq!(replica.entry(b"", b"name"), Some(b"Alice".to_vec()));
        assert_eq!(
            replica.set_ttls().len(),
            sets_before,
            "a no-op result is not fanned out"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_redo_after_w_forwards_the_ttl_of_the_result() {
        let (nodes, proxy) = cluster(2).await;
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        // `i`: the TTL the primary's `I` reply carries goes to the replica.
        let (primary, replica) = primary_and_replica(&nodes, b"counter");
        stream.write_all(b"S 7 2\ncounter10").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        let sets_before = replica.set_ttls().len();
        primary.incr_reply_ttl.store(30, Ordering::SeqCst);
        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"i 0 7 5\ncounter").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "I 2 30");
        read_exact_into(&mut stream, &mut buf, 2).await.unwrap();
        assert_eq!(&buf.split_to(2)[..], b"15");
        assert!(
            !primary.wrong_node_once.load(Ordering::SeqCst),
            "W was served"
        );
        assert_eq!(replica.set_ttls()[sets_before..], [Some(30)]);

        // `k`: the TTL of the request goes to the replica.
        let (primary, replica) = primary_and_replica(&nodes, b"name");
        let sets_before = replica.set_ttls().len();
        primary.wrong_node_once.store(true, Ordering::SeqCst);
        stream.write_all(b"k 0 4 3 A 45\nnameBob").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        assert!(
            !primary.wrong_node_once.load(Ordering::SeqCst),
            "W was served"
        );
        assert_eq!(replica.set_ttls()[sets_before..], [Some(45)]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cas_set_forwards_its_ttl_to_the_replica() {
        let (nodes, proxy) = cluster(2).await;
        let (primary, replica) = primary_and_replica(&nodes, b"name");
        let (mut stream, mut buf) = connect_and_auth(&proxy).await;

        stream.write_all(b"k 0 4 3 A 30\nnameBob").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");
        stream.write_all(b"k 0 4 3 P\nnameAmy").await.unwrap();
        assert_eq!(read_line(&mut stream, &mut buf).await.unwrap(), "S");

        assert!(
            primary.set_ttls().is_empty(),
            "the primary got `k`, not `S`"
        );
        assert_eq!(replica.set_ttls(), vec![Some(30), None]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_incr_forwards_the_ttl_its_reply_carried_to_the_replica() {
        let primary = MockNode::start().await;
        let replica = MockNode::start().await;
        let context = context_with_ring(None);
        let pending: PendingReply =
            Box::pin(async { Ok(NodeReply::Incremented(Bytes::from_static(b"15"), Some(30))) });

        let outcome = finish_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 5 },
            (b"", b"counter"),
            vec![primary.addr.clone(), replica.addr.clone()],
            pending,
            None,
            false,
        )
        .await;

        assert_eq!(
            outcome.ok(),
            Some(respond_incremented(b"15", Some(30), None))
        );
        assert_eq!(replica.set_ttls(), vec![Some(30)]);
        assert_eq!(replica.entry(b"", b"counter"), Some(b"15".to_vec()));
        assert_eq!(replica.incrs(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refan_incr_never_replays_once_the_primary_may_have_applied_it() {
        // The `i` refan had no test of its own: arms
        // `close_after_incr_apply_once` on the node it dispatches to, as
        // `refan_cas_set_never_replays_...` does for `k`.
        let node = MockNode::start().await;
        let context = context_with_ring(Some(one_node_ring(&node)));
        node.store
            .lock()
            .unwrap()
            .insert((b"".to_vec(), b"counter".to_vec()), b"10".to_vec());

        node.close_after_incr_apply_once
            .store(true, Ordering::SeqCst);
        let outcome = refan_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 5 },
            (b"", b"counter"),
            None,
            false,
        )
        .await;

        assert!(
            matches!(outcome, Err(Fatal::OutcomeUnknown)),
            "a lost reply after the refanned `i` may have applied must surface OutcomeUnknown"
        );
        assert_eq!(node.incrs(), 1, "the refan attempt must not be replayed");
        assert_eq!(node.entry(b"", b"counter"), Some(b"15".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incr_retries_in_full_when_the_request_was_never_sent() {
        let node = MockNode::start().await;
        let context = context_with_ring(Some(one_node_ring(&node)));
        node.store
            .lock()
            .unwrap()
            .insert((b"".to_vec(), b"counter".to_vec()), b"10".to_vec());

        let pending: PendingReply = PendingReply::failed(not_sent(io::Error::other(
            "simulated: never reached the wire",
        )));
        let outcome = finish_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 5 },
            (b"", b"counter"),
            vec![node.addr.clone()],
            pending,
            None,
            false,
        )
        .await;

        assert_eq!(outcome.ok(), Some(respond_incremented(b"15", None, None)));
        assert_eq!(
            node.incrs(),
            1,
            "exactly one `i` frame must reach the node — the retry, not a replay"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_first_attempt_that_may_have_reached_the_wire_is_never_retried() {
        let node = MockNode::start().await;
        let context = context_with_ring(Some(one_node_ring(&node)));
        let lost = || -> PendingReply { PendingReply::failed(io::Error::other("lost reply")) };
        let owners = || vec![node.addr.clone()];

        let incr = finish_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 1 },
            (b"", b"k"),
            owners(),
            lost(),
            None,
            false,
        )
        .await;
        let cas_set = finish_primary_evaluated(
            &context,
            &PrimaryCommand::CasSet {
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"v"),
                ttl: None,
            },
            (b"", b"k"),
            owners(),
            lost(),
            None,
            false,
        )
        .await;
        let cas_delete = finish_primary_evaluated(
            &context,
            &PrimaryCommand::CasDelete {
                expected_digest: digest_of(b"v"),
            },
            (b"", b"k"),
            owners(),
            lost(),
            None,
            false,
        )
        .await;

        for (name, outcome) in [("i", incr), ("k", cas_set), ("x", cas_delete)] {
            assert!(
                matches!(outcome, Err(Fatal::OutcomeUnknown)),
                "{name}: an ambiguous failure is OutcomeUnknown, not a retry"
            );
        }
        assert_eq!(node.incrs() + node.cas_sets() + node.cas_deletes(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unexpected_primary_reply_is_transient_for_every_primary_evaluated_command() {
        let node = MockNode::start().await;
        let context = context_with_ring(Some(one_node_ring(&node)));
        let odd = || -> PendingReply { Box::pin(async { Ok(NodeReply::Error) }) };
        let owners = || vec![node.addr.clone()];

        let incr = finish_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 1 },
            (b"", b"k"),
            owners(),
            odd(),
            None,
            false,
        )
        .await;
        let cas_set = finish_primary_evaluated(
            &context,
            &PrimaryCommand::CasSet {
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"v"),
                ttl: None,
            },
            (b"", b"k"),
            owners(),
            odd(),
            None,
            false,
        )
        .await;
        let cas_delete = finish_primary_evaluated(
            &context,
            &PrimaryCommand::CasDelete {
                expected_digest: digest_of(b"v"),
            },
            (b"", b"k"),
            owners(),
            odd(),
            None,
            false,
        )
        .await;

        for (name, outcome) in [("i", incr), ("k", cas_set), ("x", cas_delete)] {
            assert!(
                matches!(outcome, Err(Fatal::Transient)),
                "{name}: an unexpected reply is Transient"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refan_without_a_ring_is_transient_for_every_primary_evaluated_command() {
        let context = context_with_ring(None);

        let incr = refan_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 1 },
            (b"", b"k"),
            None,
            false,
        )
        .await;
        let cas_set = refan_primary_evaluated(
            &context,
            &PrimaryCommand::CasSet {
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"v"),
                ttl: None,
            },
            (b"", b"k"),
            None,
            false,
        )
        .await;
        let cas_delete = refan_primary_evaluated(
            &context,
            &PrimaryCommand::CasDelete {
                expected_digest: digest_of(b"v"),
            },
            (b"", b"k"),
            None,
            false,
        )
        .await;

        for (name, outcome) in [("i", incr), ("k", cas_set), ("x", cas_delete)] {
            assert!(
                matches!(outcome, Err(Fatal::Transient)),
                "{name}: no ring is Transient"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refan_to_an_unreachable_primary_is_transient_not_outcome_unknown() {
        // Nothing reached the wire, so the caller may be told to retry:
        // `Transient` (an `R` for a retry-capable client), never the
        // "may have been applied" `OutcomeUnknown`.
        // Port 1 on loopback: nothing listens, so the dial is refused, and
        // there is no released port for a parallel test to pick up.
        let dead = "127.0.0.1:1".to_string();
        let ring = Arc::new(RingView::new(vec![("node-a".to_string(), dead)], 1));
        let context = context_with_ring(Some(ring));

        let incr = refan_primary_evaluated(
            &context,
            &PrimaryCommand::Incr { delta: 1 },
            (b"", b"k"),
            None,
            false,
        )
        .await;
        let cas_set = refan_primary_evaluated(
            &context,
            &PrimaryCommand::CasSet {
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"v"),
                ttl: None,
            },
            (b"", b"k"),
            None,
            false,
        )
        .await;
        let cas_delete = refan_primary_evaluated(
            &context,
            &PrimaryCommand::CasDelete {
                expected_digest: digest_of(b"v"),
            },
            (b"", b"k"),
            None,
            false,
        )
        .await;

        for (name, outcome) in [("i", incr), ("k", cas_set), ("x", cas_delete)] {
            assert!(
                matches!(outcome, Err(Fatal::Transient)),
                "{name}: an unsent request is Transient"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refan_answered_w_again_is_transient_for_every_primary_evaluated_command() {
        // The redo is not repeated: a second `W` is a failure the caller may
        // retry, never "may have been applied".
        let node = MockNode::start().await;
        let context = context_with_ring(Some(one_node_ring(&node)));
        let commands = [
            ("i", PrimaryCommand::Incr { delta: 1 }),
            (
                "k",
                PrimaryCommand::CasSet {
                    condition: CasCondition::Absent,
                    value: Bytes::from_static(b"v"),
                    ttl: None,
                },
            ),
            (
                "x",
                PrimaryCommand::CasDelete {
                    expected_digest: digest_of(b"v"),
                },
            ),
        ];

        for (name, command) in &commands {
            node.wrong_node_once.store(true, Ordering::SeqCst);
            let outcome =
                refan_primary_evaluated(&context, command, (b"", b"k"), None, false).await;
            assert!(
                matches!(outcome, Err(Fatal::Transient)),
                "{name}: a repeated W is Transient"
            );
            assert!(
                !node.wrong_node_once.load(Ordering::SeqCst),
                "{name}: W was served"
            );
        }
    }

    // ── issue #177: concurrent fan-out, dial backoff, failed-primary skip ──

    #[tokio::test(flavor = "current_thread")]
    async fn two_black_holed_owners_do_not_serialize_the_write_fan_out() {
        // Before issue #177's fix, `enqueue_write` dialed each owner one
        // at a time (`for addr in &owners { backends.enqueue(..).await
        // }`), so two black-holed owners in the same write cost two
        // full `UPSTREAM_IO_TIMEOUT`s back to back. Concurrent fan-out
        // bounds the whole batch to about one.
        let healthy = MockNode::start().await;
        let black_hole_a = start_black_hole_node().await;
        let black_hole_b = start_black_hole_node().await;
        let ring = RingView::new(
            vec![
                ("healthy".to_string(), healthy.addr.clone()),
                ("black-a".to_string(), black_hole_a),
                ("black-b".to_string(), black_hole_b),
            ],
            3,
        );
        let context = bare_context();
        let value = Bytes::from_static(b"value");

        let start = std::time::Instant::now();
        let pending = enqueue_write(&context, &ring, b"", b"key", Some((&value, None)))
            .await
            .pending;
        let elapsed = start.elapsed();

        assert_eq!(pending.len(), 3);
        // At least one timeout really elapsed (rules out a false pass
        // from something returning instantly)...
        assert!(elapsed >= UPSTREAM_IO_TIMEOUT, "elapsed {elapsed:?}");
        // ...but nowhere near two, which is what the sequential bug
        // would have cost with two black-holed owners.
        assert!(
            elapsed < UPSTREAM_IO_TIMEOUT + UPSTREAM_IO_TIMEOUT / 2,
            "elapsed {elapsed:?} looks serialized, not concurrent"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_second_enqueue_to_a_recently_failed_address_fails_fast() {
        // Issue #177: `enqueue` used to re-dial inline with no memory of
        // a prior failure, so a black-holed address cost every caller
        // its own full `UPSTREAM_IO_TIMEOUT`. Within `DIAL_BACKOFF` of
        // the first failure, a second attempt should fail immediately.
        let black_hole = start_black_hole_node().await;
        let context = bare_context();
        let frame = frame_get(b"", b"key");

        let start = std::time::Instant::now();
        let first = context
            .backends
            .enqueue(&context, &black_hole, frame.clone(), Expect::Value)
            .await
            .await;
        let first_elapsed = start.elapsed();
        assert!(first.is_err());
        assert!(
            first_elapsed >= UPSTREAM_IO_TIMEOUT,
            "the first dial should pay the full timeout: {first_elapsed:?}"
        );

        let start = std::time::Instant::now();
        let second = context
            .backends
            .enqueue(&context, &black_hole, frame, Expect::Value)
            .await
            .await;
        let second_elapsed = start.elapsed();
        assert!(second.is_err());
        assert!(
            second_elapsed < DIAL_BACKOFF,
            "the second attempt should fail fast from the backoff window: {second_elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_get_with_a_dead_primary_falls_over_to_the_replica_within_one_timeout() {
        // Issue #177: `retry_get_on` used to retry the primary that just
        // failed *before* trying any replica, so a black-holed primary
        // could cost up to three timeouts before a live replica ever
        // answered. It should now cost about one.
        let replica = MockNode::start().await;
        replica
            .store
            .lock()
            .unwrap()
            .insert((Vec::new(), b"key".to_vec()), b"value".to_vec());
        let dead_primary = start_black_hole_node().await;
        let context = bare_context();
        let owners = vec![dead_primary.clone(), replica.addr.clone()];

        let start = std::time::Instant::now();
        let pending = context
            .backends
            .enqueue(
                &context,
                &dead_primary,
                frame_get(b"", b"key"),
                Expect::Value,
            )
            .await;
        let result = finish_get(&context, b"", b"key", owners, pending, None).await;
        let elapsed = start.elapsed();

        match result {
            Ok(reply) => assert_eq!(reply, respond_value(b"value", None)),
            Err(_) => panic!("expected the replica's value, got a fatal error"),
        }
        assert!(
            elapsed < UPSTREAM_IO_TIMEOUT + UPSTREAM_IO_TIMEOUT / 2,
            "elapsed {elapsed:?} suggests the dead primary was retried before the replica"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_multi_get_whose_primary_stops_answering_asks_the_replica_within_one_timeout() {
        // Issue #2083: `retry_multi_get` retried every key of a failed
        // sub-batch at rank 0 first — the primary that just timed out. A
        // node that accepts and authenticates connections but answers
        // nothing else (a stopped process) then cost a second full
        // `UPSTREAM_IO_TIMEOUT` before the replica was asked, where a single
        // `G` of the same key (`finish_get`) costs one.
        let replica = MockNode::start().await;
        let silent_primary = start_silent_after_handshake_node().await;
        let ring = Arc::new(RingView::new(
            vec![
                ("node-silent".to_string(), silent_primary.clone()),
                ("node-replica".to_string(), replica.addr.clone()),
            ],
            2,
        ));
        let keys: Vec<Bytes> = (0..64u8)
            .map(|index| Bytes::from(format!("key-{index}")))
            .filter(|key| ring.owners(b"", key)[0] == silent_primary)
            .take(4)
            .collect();
        assert_eq!(keys.len(), 4, "too few keys primaried by the silent node");
        for key in &keys {
            replica
                .store
                .lock()
                .unwrap()
                .insert((Vec::new(), key.to_vec()), b"v".to_vec());
        }
        let context = context_with_ring(Some(ring));

        let start = std::time::Instant::now();
        let pending = context
            .backends
            .enqueue_each(
                &context,
                [(silent_primary.as_str(), frame_multi_get(b"", &keys))],
                Expect::Multi,
            )
            .await;
        let positions = vec![(silent_primary.clone(), (0..keys.len()).collect())];
        let reply = finish_multi_get(&context, b"", &keys, Vec::new(), positions, pending, None)
            .await
            .unwrap_or_else(|_| panic!("expected the replica's values, got a fatal error"));
        let elapsed = start.elapsed();

        let mut expected = b"M 4 1 1 1 1\n".to_vec();
        expected.extend_from_slice(b"vvvv");
        assert_eq!(reply, expected);
        assert!(
            elapsed < UPSTREAM_IO_TIMEOUT + UPSTREAM_IO_TIMEOUT / 2,
            "elapsed {elapsed:?} suggests the silent primary was retried before the replica"
        );
    }

    // ── issue #420: bounded writes to backends and clients ──────────────

    #[tokio::test(flavor = "current_thread")]
    async fn a_stalled_backend_write_is_bounded_and_frees_the_dialed_gauge() {
        // Before the fix, `write_half.write_all` in `run_backend`'s
        // writer had no timeout, unlike every other I/O site against this
        // connection. A node that completes the handshake and then just
        // never reads again would park this write forever:
        // `poisoned.notified()` is only checked between requests, not
        // while a write is in flight, so nothing would ever bring the
        // writer back around to notice the reader poisoning on its own
        // per-reply timeout. The task, its socket, and the `dialed` gauge
        // would leak permanently, and the slot would keep pointing at the
        // dead handle.
        let silent = start_silent_after_handshake_node().await;
        let context = bare_context();
        // Together comfortably larger than any plausible default OS socket
        // buffer pair on an unread loopback connection, so the write
        // reliably blocks instead of racing a platform-specific buffer
        // size. Several frames, each within what a node accepts, since
        // `enqueue` sends no larger one.
        let big_value = vec![b'x'; 1_000_000];

        // Deliberately not awaited: `run_backend`'s writer stalls trying
        // to deliver these to `silent`, and the point of this test is what
        // happens to the connection's own bookkeeping while that reply
        // never arrives — not the reply itself.
        let mut _pending = Vec::new();
        for _ in 0..8 {
            _pending.push(
                context
                    .backends
                    .enqueue(
                        &context,
                        &silent,
                        frame_set(b"", b"key", &big_value, None),
                        Expect::Stored,
                    )
                    .await,
            );
        }

        assert_eq!(
            context.backends.dialed.load(Ordering::SeqCst),
            1,
            "the dial should have succeeded before the write ever stalls"
        );

        // Without the fix this spins until the outer timeout below fires
        // and fails the test: the writer task never reaches its
        // teardown, so `dialed` never drops back to 0.
        timeout(UPSTREAM_IO_TIMEOUT * 10, async {
            while context.backends.dialed.load(Ordering::SeqCst) != 0 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the stalled writer must time out and release its dialed-gauge slot");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_request_queued_behind_a_writer_that_timed_out_fails_at_once() {
        // Issue #1191: a writer that left on a write timeout used to leave
        // its queue open until the reader had finished, so a request
        // queued behind the stalled write waited for the reader's own
        // timeout as well. The node answers the first request half an I/O
        // timeout late, so the reader starts waiting for the second
        // reply half a timeout after the writer started its blocked
        // write: the writer leaves at one timeout, the reader at one and
        // a half. The queued request must fail with the writer, not with
        // the reader.
        //
        // The reader's timeout cannot expire before the late reply plus one
        // timeout, so the request must have failed before that (with a
        // margin): checked against the instant the node sent the reply, not
        // against a fixed time after `started`, so how long the setup took
        // does not matter. The node's receive buffer is a few KiB so that the
        // writer is stopped from the first frames on and its reply cannot
        // free the writer (issue #1703, `start_node_late_first_reply_then_silent`).
        let (node, replied_at) =
            start_node_late_first_reply_then_silent(UPSTREAM_IO_TIMEOUT / 2).await;
        let context = bare_context();
        let started = tokio::time::Instant::now();
        let first = context
            .backends
            .enqueue(&context, &node, frame_get(b"", b"a"), Expect::Value)
            .await;
        // Together larger than any socket buffer pair, so the write blocks
        // (several frames, each within what a node accepts).
        let big_value = vec![b'x'; 1_000_000];
        let mut _stalled = Vec::new();
        for _ in 0..32 {
            _stalled.push(
                context
                    .backends
                    .enqueue(
                        &context,
                        &node,
                        frame_set(b"", b"key", &big_value, None),
                        Expect::Stored,
                    )
                    .await,
            );
        }
        let queued = context
            .backends
            .enqueue(&context, &node, frame_get(b"", b"b"), Expect::Value)
            .await;
        let result = queued.await;
        let failed_at = tokio::time::Instant::now();
        let elapsed = failed_at - started;
        assert!(first.await.is_ok(), "the first request is answered");
        let error = result.expect_err("a request queued behind a dead writer cannot be served");
        assert!(request_not_sent(&error), "never written, so safe to replay");
        assert!(
            elapsed >= UPSTREAM_IO_TIMEOUT,
            "it cannot fail before the write timed out: {elapsed:?}"
        );
        let replied_at = replied_at
            .lock()
            .unwrap()
            .expect("the node answered the first request before the write timed out");
        let reader_earliest = replied_at + UPSTREAM_IO_TIMEOUT;
        assert!(
            failed_at + UPSTREAM_IO_TIMEOUT / 8 <= reader_earliest,
            "it failed {:?} after the reader's timeout could first expire \
             (the reply came {:?} after `started`, it failed {elapsed:?} after): \
             with the reader's timeout, not the writer's",
            failed_at.saturating_duration_since(reader_earliest),
            replied_at - started,
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_stops_reading_does_not_block_the_writer_forever() {
        // Before the fix, `write_half.write_all` in `handle_client`'s
        // writer had no timeout either. A client that stops reading its
        // socket would park that write forever — and `handle_client`'s
        // own teardown (`drop(fifo_tx); writer.await`) would then hang
        // right along with it, so `handle_client` never returns and its
        // `max_connections` permit (acquired in `serve`) is never
        // released. With `max_connections` set to 1, one such client
        // should permanently starve every later connection without the
        // fix.
        let node = MockNode::start().await;
        // As large as a value reply is allowed to be (`read_reply` in
        // this same module rejects a `V` length over `MAX_REQUEST_SIZE`
        // as a protocol violation).
        let big_value = vec![b'x'; MAX_REQUEST_SIZE - 1024];
        node.store
            .lock()
            .unwrap()
            .insert((Vec::new(), b"key".to_vec()), big_value);
        let roster = vec![("node".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy(&discovery, None, 1).await;

        // Occupies the sole connection permit, then pipelines
        // `REQUEST_COUNT` requests for the huge value and never reads
        // any response. A *single* ~1MiB reply is not reliably enough to
        // block the writer on every platform: Linux loopback sockets
        // autotune their buffers to several MiB regardless of this
        // client's shrunk receive buffer below, so one reply can be
        // handed entirely to the kernel and "complete" without the
        // writer ever truly blocking (this is exactly what happened in
        // CI — see the "verify on Linux before pushing" lesson).
        // Pipelining enough of these (well under `CLIENT_IN_FLIGHT`)
        // queues tens of MiB of unread reply data, comfortably beyond
        // any realistic combination of sender/receiver buffer sizes on
        // any platform, so some write in the sequence must eventually
        // block for real. The shrunk receive buffer is kept too, since
        // it only helps make the block happen sooner.
        const REQUEST_COUNT: usize = 64;
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut stalled = socket.connect(proxy.parse().unwrap()).await.unwrap();
        let mut buf = BytesMut::new();
        stalled.write_all(b"A 1\nx").await.unwrap();
        assert_eq!(read_line(&mut stalled, &mut buf).await.unwrap(), "On");
        for _ in 0..REQUEST_COUNT {
            stalled.write_all(b"G 3\nkey").await.unwrap();
        }
        // Half-closing the write side afterward (a TCP FIN, not a full
        // close) lets `handle_client`'s *reader* observe EOF, once it
        // has read every pipelined request above, and reach its
        // `drop(fifo_tx); writer.await` teardown quickly instead of
        // idling for the full, real (not shrunk-under-test)
        // `IDLE_TIMEOUT` — the read direction, and so the still-unread
        // receive buffer the writer is stalled on, is untouched by this.
        stalled.shutdown().await.unwrap();

        // While the writer is stalled, the proxy is over its connection
        // budget: a fresh connection is answered `B` and closed
        // immediately — the existing, unrelated `max_connections`
        // behavior, not itself proof of the fix.
        let mut busy = TcpStream::connect(&proxy).await.unwrap();
        let mut busy_buf = BytesMut::new();
        assert_eq!(read_line(&mut busy, &mut busy_buf).await.unwrap(), "B");

        // The actual proof: once the stalled writer's bounded timeout
        // fires, `handle_client` tears the connection down and releases
        // its permit, letting a fresh connection through. Without the
        // fix this loop never succeeds and the outer timeout fails the
        // test instead of hanging the suite forever.
        let start = std::time::Instant::now();
        timeout(UPSTREAM_IO_TIMEOUT * 10, async {
            loop {
                let mut probe = TcpStream::connect(&proxy).await.unwrap();
                let mut probe_buf = BytesMut::new();
                probe.write_all(b"A 1\nx").await.unwrap();
                match read_line(&mut probe, &mut probe_buf).await.as_deref() {
                    Ok("On") => return,
                    _ => sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("the stalled client's permit must be released once its writer times out");
        // Confirms the permit was released *because* the write timeout
        // actually fired, not because the write happened to finish
        // instantly (which would make this test pass for the wrong
        // reason even without the fix).
        assert!(
            start.elapsed() >= CLIENT_WRITE_TIMEOUT,
            "elapsed {:?} is suspiciously fast for a write that was supposed to stall",
            start.elapsed()
        );
    }

    // ── Issue #520: the per-source-IP cap ──────────────────────────────

    #[tokio::test(flavor = "current_thread")]
    async fn a_source_ip_at_its_own_cap_is_answered_busy_despite_global_headroom() {
        // Regression: `max_connections` alone let a single source IP hold
        // every global permit by itself and starve every other client.
        // With the per-IP cap at 1 and the global total at 10, a second
        // connection from the same IP (everything here is localhost) must
        // get `B` even though nine global permits remain — and get it
        // back once the first connection closes.
        let node = MockNode::start().await;
        let roster = vec![("node".to_string(), node.addr.clone())];
        let discovery = start_mock_discovery(roster, 1).await;
        let proxy = start_proxy_with_limits(
            &discovery,
            ConnectionLimits {
                max_connections: 10,
                max_connections_per_ip: 1,
                ..test_limits(10)
            },
        )
        .await;

        // Fully established (a served reply proves the accept loop has
        // taken both permits) before the second dial.
        let mut first = TcpStream::connect(&proxy).await.unwrap();
        let mut first_buf = BytesMut::new();
        first.write_all(b"A 1\nx").await.unwrap();
        assert_eq!(read_line(&mut first, &mut first_buf).await.unwrap(), "On");

        let mut second = TcpStream::connect(&proxy).await.unwrap();
        let mut second_buf = BytesMut::new();
        assert_eq!(read_line(&mut second, &mut second_buf).await.unwrap(), "B");

        // The slot is released with the connection, not leaked: the very
        // next dial from this IP is served again.
        drop(first);
        timeout(UPSTREAM_IO_TIMEOUT, async {
            loop {
                let mut probe = TcpStream::connect(&proxy).await.unwrap();
                let mut probe_buf = BytesMut::new();
                probe.write_all(b"A 1\nx").await.unwrap();
                match read_line(&mut probe, &mut probe_buf).await.as_deref() {
                    Ok("On") => return,
                    _ => sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("the per-IP slot must be released once the first connection closes");
    }

    // ── Tenth-pass audit (2026-09-02): bound the TLS handshake and the
    // over-budget busy reply ────────────────────────────────────────────

    #[tokio::test(flavor = "current_thread")]
    async fn stalled_tls_handshake_releases_the_connection_permit() {
        // Before the fix, `acceptor.accept` in `serve`'s spawned
        // per-connection task had no timeout. A peer that completes the
        // TCP handshake and then never sends a ClientHello held its
        // `max_connections` permit (acquired before the handshake, same
        // as the node) forever — starving every later client. With
        // `max_connections` set to 1, one such peer should permanently
        // block every later connection without the fix.
        let (acceptor, connector) = self_signed_tls();
        let discovery =
            start_mock_discovery(vec![("node".to_string(), "127.0.0.1:1".to_string())], 1).await;
        let proxy = start_tls_proxy(&discovery, 1, acceptor).await;

        // Occupies the sole connection permit with a raw TCP connection
        // that never sends a ClientHello.
        let start = std::time::Instant::now();
        let stalled = TcpStream::connect(&proxy).await.unwrap();

        // The actual proof: once the stalled handshake's bounded timeout
        // fires, `serve` drops the task and its permit, letting a
        // well-behaved TLS client complete a handshake of its own.
        // Without the fix this loop never succeeds and the outer timeout
        // fails the test instead of hanging the suite forever.
        timeout(TLS_HANDSHAKE_TIMEOUT * 10, async {
            loop {
                let Ok(tcp) = TcpStream::connect(&proxy).await else {
                    sleep(Duration::from_millis(10)).await;
                    continue;
                };
                let server_name = ServerName::try_from("localhost").unwrap();
                if connector.clone().connect(server_name, tcp).await.is_ok() {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the stalled peer's permit must be released once the TLS handshake times out");
        // Confirms the permit was released *because* the handshake
        // timeout actually fired, not because the second dial happened
        // to win a race (which would make this test pass for the wrong
        // reason even without the fix).
        assert!(
            start.elapsed() >= TLS_HANDSHAKE_TIMEOUT,
            "elapsed {:?} is suspiciously fast for a handshake that was supposed to stall",
            start.elapsed()
        );
        drop(stalled);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn busy_reply_is_skipped_entirely_when_tls_is_configured() {
        // The node's own `reject_over_limit` never writes a plaintext
        // busy reply once TLS is configured — the peer is expecting a
        // TLS ServerHello, so a plaintext `B\n` is meaningless. The proxy
        // must mirror that: over budget, with TLS on, the connection is
        // just dropped rather than answered in plaintext.
        let (acceptor, _connector) = self_signed_tls();
        let discovery =
            start_mock_discovery(vec![("node".to_string(), "127.0.0.1:1".to_string())], 1).await;
        // A permit is held for the whole test, so every dial below is
        // over budget.
        let proxy = start_tls_proxy(&discovery, 1, acceptor).await;
        let _held = TcpStream::connect(&proxy).await.unwrap();

        let mut over_budget = TcpStream::connect(&proxy).await.unwrap();
        let mut buf = [0_u8; 8];
        // No plaintext bytes are ever sent — the connection is closed
        // (EOF) instead of carrying a `B\n` reply.
        let read = timeout(CLIENT_WRITE_TIMEOUT * 2, over_budget.read(&mut buf))
            .await
            .expect("the over-budget connection must close promptly, not hang")
            .unwrap();
        assert_eq!(
            read, 0,
            "expected EOF (no busy reply) once TLS is configured, got {} byte(s)",
            read
        );
    }

    // ── issue #409(b): `fetch_roster` dials its replicas at once ────────

    #[tokio::test(flavor = "current_thread")]
    async fn fetch_roster_does_not_wait_out_a_black_holed_first_replica() {
        // Before the fix, `fetch_roster` tried discovery replicas one at
        // a time in a `for` loop — the one multi-address fan-out left
        // sequential by the earlier #177 pass (every other fan-out in
        // this module already runs concurrently). A black-holed first
        // replica cost a full `UPSTREAM_IO_TIMEOUT` on every refresh
        // cycle, and delayed `/readyz`/`force_refresh` convergence,
        // before the next (live) replica was even dialed. Issue #2048:
        // the live replica's roster is held for the preference window
        // while the first one may still answer, and no longer.
        let black_hole = start_black_hole_node().await;
        let live =
            start_mock_discovery(vec![("node".to_string(), "127.0.0.1:1".to_string())], 1).await;

        let start = std::time::Instant::now();
        let result = fetch_roster(&[black_hole, live], &None, &None).await;
        let elapsed = start.elapsed();

        let ring = result.expect("the live replica's roster should still answer");
        assert_eq!(ring.all_addresses(), vec!["127.0.0.1:1".to_string()]);
        // Dialed concurrently, the live replica is adopted once the
        // window is over; sequential trial would have cost a full
        // `UPSTREAM_IO_TIMEOUT` first since the black hole is listed
        // *before* the live replica.
        assert!(
            elapsed < UPSTREAM_IO_TIMEOUT / 2,
            "elapsed {elapsed:?} suggests the black-holed replica was waited out"
        );
        assert!(
            elapsed >= ROSTER_PREFERENCE_WINDOW,
            "elapsed {elapsed:?}: the live replica was adopted while the first could still answer"
        );
    }

    /// A listener that forwards each connection to `target` after `delay`:
    /// a healthy discovery replica that answers slowly.
    async fn start_delayed_relay(target: String, delay: Duration) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                let target = target.clone();
                tokio::spawn(async move {
                    sleep(delay).await;
                    if let Ok(mut outbound) = TcpStream::connect(&target).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
            }
        });
        addr
    }

    /// Issue #2048: the first replica is healthy but slower than the second,
    /// and the two disagree. The proxy adopted the faster one's roster on
    /// every refresh, where the SDKs and nodes keep to the configured order.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_roster_prefers_the_first_replica_over_a_faster_later_one() {
        let first = start_mock_discovery(
            vec![
                ("node-a".to_string(), "127.0.0.1:1".to_string()),
                ("node-b".to_string(), "127.0.0.1:2".to_string()),
            ],
            2,
        )
        .await;
        let slow_first = start_delayed_relay(first, ROSTER_PREFERENCE_WINDOW / 3).await;
        let fast_second =
            start_mock_discovery(vec![("node-c".to_string(), "127.0.0.1:3".to_string())], 1).await;

        let ring = fetch_roster(&[slow_first, fast_second], &None, &None)
            .await
            .expect("the first replica answers");
        assert_eq!(
            ring.all_addresses(),
            vec!["127.0.0.1:1".to_string(), "127.0.0.1:2".to_string()],
            "the first replica's roster, not the faster second one's"
        );
        assert_eq!(ring.replication, 2);
    }

    /// Issue #2048: past the window, a later replica's roster is adopted
    /// while the first is still slow, as for a black hole.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_roster_adopts_a_later_replica_once_the_first_outlasts_the_window() {
        let first =
            start_mock_discovery(vec![("node-a".to_string(), "127.0.0.1:1".to_string())], 1).await;
        let slower_than_window = start_delayed_relay(first, ROSTER_PREFERENCE_WINDOW * 2).await;
        let second =
            start_mock_discovery(vec![("node-c".to_string(), "127.0.0.1:3".to_string())], 1).await;

        let ring = fetch_roster(&[slower_than_window, second], &None, &None)
            .await
            .expect("the second replica answers");
        assert_eq!(ring.all_addresses(), vec!["127.0.0.1:3".to_string()]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fetch_roster_falls_back_when_every_replica_but_one_fails() {
        // The fan-out still needs a correct fallback story: if the earlier
        // replicas all fail (refuse, or answer `B` for their startup
        // grace), the one that eventually succeeds must still be
        // returned rather than the fetch giving up early.
        let refused = "127.0.0.1:1".to_string(); // connection refused: fails fast
        let live =
            start_mock_discovery(vec![("node".to_string(), "127.0.0.1:2".to_string())], 1).await;

        let ring = fetch_roster(&[refused, live], &None, &None)
            .await
            .expect("the live replica's roster should still answer");
        assert_eq!(ring.all_addresses(), vec!["127.0.0.1:2".to_string()]);
    }

    /// Issue #1591: a replica with no node registered answers `N 0 R`. It
    /// used to count as a success, and listed first it was adopted on every
    /// refresh, so the proxy adopted an empty ring and answered every
    /// request `B` while the next replica held the full roster.
    #[tokio::test(flavor = "current_thread")]
    async fn an_empty_roster_from_the_first_replica_is_passed_over() {
        let empty = start_mock_discovery(Vec::new(), 2).await;
        let live =
            start_mock_discovery(vec![("node".to_string(), "127.0.0.1:2".to_string())], 2).await;

        let ring = fetch_roster(&[empty, live], &None, &None)
            .await
            .expect("the replica that has the roster answers");
        assert_eq!(ring.all_addresses(), vec!["127.0.0.1:2".to_string()]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_empty_roster_is_a_failed_fetch() {
        let empty = start_mock_discovery(Vec::new(), 2).await;
        let error = match fetch_roster(std::slice::from_ref(&empty), &None, &None).await {
            Ok(ring) => panic!("an empty roster was adopted: {} node(s)", ring.nodes.len()),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "{error}");
    }

    /// Issue #1591: when every replica answers with no node, the refresher
    /// keeps the ring it has instead of publishing an empty one (which
    /// would also have pruned every backend slot).
    #[tokio::test(flavor = "current_thread")]
    async fn an_all_empty_answer_keeps_the_current_ring() {
        let node = MockNode::start().await;
        let discovery =
            start_mock_discovery_handle(vec![("node-a".to_string(), node.addr.clone())], 1).await;
        let (_proxy, _drain, context) =
            start_proxy_with_drain(&discovery.addr, None, 64, None).await;
        assert_eq!(current_ring(&context).unwrap().nodes.len(), 1);

        discovery.roster.lock().unwrap().clear();
        let before = discovery.roster_fetches.load(Ordering::SeqCst);
        let (waiter, _done) = oneshot::channel();
        context.refresh_now.send(waiter).await.unwrap();
        timeout(UPSTREAM_IO_TIMEOUT, async {
            while discovery.roster_fetches.load(Ordering::SeqCst) == before {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the refresher fetches the roster again");
        // The fetch has been answered; give the refresher its turn.
        sleep(Duration::from_millis(200)).await;

        let ring = current_ring(&context).expect("the ring is still there");
        assert_eq!(ring.nodes.len(), 1, "an empty roster replaced the ring");
    }

    /// Issue #1856: the `L` fetch took what the node's `read_roster`
    /// refuses: an entry body not ending in '\n', extra header or entry
    /// fields, and a replication factor above the roster limit.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_roster_refuses_what_the_node_parser_refuses() {
        async fn fetch(response: &'static [u8]) -> io::Result<usize> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = BytesMut::new();
                let _ = read_line(&mut stream, &mut buf).await;
                let _ = stream.write_all(response).await;
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            });
            let result = timeout(
                Duration::from_secs(5),
                fetch_roster_from(&addr, &None, &None),
            )
            .await
            .expect("must not hang on this response");
            server.abort();
            result.map(|ring| ring.nodes.len())
        }

        assert_eq!(fetch(b"N 1 2\n1 1\nab\n").await.unwrap(), 1);
        for (case, response) in [
            ("body not newline-terminated", &b"N 1 2\n1 1\nabX"[..]),
            ("lengths short of the body", b"N 1 2\n1 1\nabx\n"),
            ("extra header field", b"N 1 2 3\n1 1\nab\n"),
            ("replication above the cap", b"N 1 70000\n1 1\nab\n"),
            ("extra entry field", b"N 1 2\n1 1 1\nab\n"),
        ] {
            let result = fetch(response).await;
            assert!(result.is_err(), "{case}: accepted");
            assert_eq!(
                result.unwrap_err().kind(),
                io::ErrorKind::InvalidData,
                "{case}"
            );
        }
    }

    /// Issue #1246: the `L` parser's entry bound is the fleet's 65,536,
    /// not 4096 — a roster above 4096 nodes used to fail every refresh on
    /// the proxy alone, while discovery, the node and the SDKs all carried
    /// it.
    #[tokio::test]
    async fn fetch_roster_accepts_a_roster_above_4096_nodes_and_refuses_one_above_65536() {
        let roster: Vec<(String, String)> = (0..5000)
            .map(|i| {
                (
                    format!("node-{i}"),
                    format!("10.0.{}.{}:8356", i / 256, i % 256),
                )
            })
            .collect();
        let discovery = start_mock_discovery(roster, 2).await;
        let ring = fetch_roster_from(&discovery, &None, &None)
            .await
            .expect("a 5000-node roster is within the fleet-wide bound");
        assert_eq!(ring.nodes.len(), 5000);
        assert_eq!(ring.replication, 2);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            // Whatever the proxy sends first (an `A`/`L` line), answer the
            // roster header with one entry too many and stop there.
            let _ = read_line(&mut stream, &mut buf).await;
            let _ = stream
                .write_all(format!("N {} 1\n", MAX_ROSTER_ENTRIES + 1).as_bytes())
                .await;
            let _ = stream.flush().await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let error = match fetch_roster_from(&addr, &None, &None).await {
            Ok(_) => panic!("a roster above 65,536 entries must be refused at the header"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    }

    #[tokio::test]
    async fn fetch_roster_accepts_a_roster_of_exactly_65536_nodes() {
        let roster: Vec<(String, String)> = (0..MAX_ROSTER_ENTRIES)
            .map(|i| {
                (
                    format!("node-{i}"),
                    format!("10.{}.{}.1:8356", i / 256, i % 256),
                )
            })
            .collect();
        let discovery = start_mock_discovery(roster, 1).await;
        let ring = fetch_roster_from(&discovery, &None, &None)
            .await
            .expect("a roster of exactly 65,536 entries is within the bound");
        assert_eq!(ring.nodes.len(), MAX_ROSTER_ENTRIES);
    }
}
