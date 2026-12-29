"""The public client. An ``addresses`` list may name either a single
nanocached-node or discovery server(s) fronting a cluster — ``connect()``
finds out from the server's own handshake response (the server type in the auth response), so
calling code is identical either way.

Cluster mode implements client-side replication client-side replication: writes fan out to
each key's top-R owners (the primary's result decides; a dead replica never
fails a write), reads ask the primary and fall over to the next owner only
when the holder is unreachable. Dead connections are redialed lazily on use
(issue #1), and an opt-in keep-alive can hold connections open across the
server's 60s idle timeout.

Namespaces (issue #105): every get/get_bytes/set/delete below implicitly
addresses the default (empty) namespace, which is byte-for-byte the
pre-namespace protocol — namespace() returns a Namespace handle for
addressing any other one, sharing this client's connections and routing
without duplicating its networking (see namespace()'s docstring).

Clear / flush (issue #106): a namespace's keys are spread over every node
by HRW, not owned by one primary, so Namespace.clear() and this client's
own clear_all() fan out to every currently-known node instead of routing
by key — see _fan_out_clear()'s docstring for the refresh-once-and-retry
contract that gives it the same all-or-nothing guarantee a keyed write's
`W` retry has.
"""

from __future__ import annotations

import asyncio
import math
import os
import random
import re
import ssl as ssl_module
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any, TypeVar, cast

from . import _connection
from ._compression import (
    _MAX_GET_MANY_AND_TOUCH_INFLATED_BYTES,
    _MAX_MULTIGET_DECOMPRESSED_BYTES,
    DecompressionError,
    compress_value,
    decompress_value,
    inflated_before_failing,
)
from ._connection import (
    CAS_ABSENT,
    CAS_PRESENT,
    WRONG_NODE,
    Admit,
    Connection,
    _NotAdmittedError,
    _RequestTimedOutError,
    _ServerRejectedError,
)
from ._digest import content_digest
from ._errors import (
    AlreadyClosedError,
    CompressionIncompatibleError,
    ConnectFailedError,
    ConnectionLostError,
    DiscoveryBusyError,
    NanocachedError,
    PartialConnectionLostError,
    PartialServerTooOldError,
    PartialSetConnectionLostError,
    PartialWrongNodeError,
    ServerTooOldError,
    WrongNodeError,
)
from ._hashring import HashRing
from ._identify import (
    ClusterTarget,
    DiscoveredNode,
    HandshakeProtocolError,
    NodeTarget,
    connect_and_identify,
    connect_and_identify_proxy,
    split_host_port,
)
from ._write_order import BatchLeg, TrackedWriteCall, WriteCall, WriteOrder

_T = TypeVar("_T")
# set_many()'s key type. Mapping is invariant in its keys, so a plain
# Mapping[str | bytes, ...] would reject dict[str, str]; a bound TypeVar
# accepts str keys, bytes keys, or a mix.
_Key = TypeVar("_Key", bound=str | bytes)

# Errors safe for a by-design swallow site (client-side replication /
# fire-and-forget replica writes / read repair, node-list
# refresh) to absorb: this SDK's own error hierarchy, plus OS-level I/O
# errors (ConnectionError is itself an OSError subclass, kept in the tuple
# for readability at each call site). Programming errors — TypeError,
# AttributeError, and the like — are deliberately not in this tuple, so
# they propagate instead of vanishing identically to a dead replica or a
# stuck refresh; see _connection.py and _identify.py for what this SDK's
# own code actually raises.
_SWALLOWABLE_ERRORS = (NanocachedError, ConnectionError, OSError)


def _handshake_failure_as_connect_failed(address: str, error: BaseException) -> BaseException:
    """For a failure to open a connection that a request is waiting for (a
    redial, a refresh-time dial, a reconnect to another proxy): a protocol
    error raised while the handshake was still running (an address that
    answers ``A`` with something that is not a handshake reply, such as a
    web server's HTTP 400) becomes a ``ConnectFailedError``, as for a dead
    address or one that is no longer a node. No request frame exists at that
    point, and a node-list refresh cures an address that discovery has since
    dropped, which ``_with_wrong_node_retry`` only attempts for a
    ``ConnectionError``. Every other error is returned as it was. Not for
    ``connect()``'s own dial round, which raises what the handshake raised,
    nor for an error from an established connection (there a request was
    written). A discovery server at the address that answers ``L`` with ``B``
    is no longer a node either, and becomes a ``ConnectFailedError`` too."""
    if isinstance(error, DiscoveryBusyError):
        return ConnectFailedError(f"nanocached: {address} no longer identifies as a cache node")
    if not isinstance(error, HandshakeProtocolError):
        return error
    failure = ConnectFailedError(f"nanocached: {address} did not complete the handshake: {error}")
    failure.__cause__ = error
    return failure


class _MultiSetTracker:
    """What one set_many call learns across its two _multi_set_pass
    passes. ``acknowledged`` records, per key index, every owner (by
    name) that answered `S` for it, so the retry pass sends a key only
    to the owners that have not acknowledged it yet. ``primary_unreachable``
    holds the indices whose primary leg's latest outcome was a
    connection failure rather than a `W`; ``primary_acknowledged`` the
    indices whose primary stored them; ``primary_lost`` those whose
    primary may have stored them although no answer said so.
    Single-threaded (asyncio), so no locking."""

    __slots__ = (
        "acknowledged",
        "cancelled",
        "last_primary_failure",
        "passes_done",
        "primary_acknowledged",
        "primary_lost",
        "primary_unreachable",
        "replica_refused",
        "sent",
    )

    def __init__(self) -> None:
        self.acknowledged: dict[int, set[str]] = {}
        self.primary_unreachable: set[int] = set()
        self.primary_acknowledged: set[int] = set()
        self.primary_lost: dict[int, BaseException] = {}
        self.last_primary_failure: BaseException | None = None
        # Issue #2308: every owner each key was sent to (detached legs
        # included), and the keys an awaited replica leg answered `W`,
        # followed up once both passes are over. A detached leg's follow-up
        # waits for passes_done, so it claims after the retry pass has
        # recorded the owners it sent to and never duplicates them.
        self.sent: dict[int, set[str]] = {}
        self.replica_refused: list[int] = []
        self.passes_done = asyncio.Event()
        # Issue #2343: a cancelled call follows nothing up, detached legs
        # included, as a cancelled single-key write does not.
        self.cancelled = False

    def followed_up(self, refused: list[int]) -> list[int]:
        """Issue #2343: of the keys a replica refused, those to follow up:
        only a key whose primary stored it, and none once the call was
        cancelled. A key whose primary failed both passes was not written,
        and following it up could land after the caller's own retry."""
        if self.cancelled:
            return []
        return [idx for idx in refused if idx in self.primary_acknowledged]

    def written(self, keys: list[bytes]) -> set[bytes]:
        return {keys[idx] for idx in self.primary_acknowledged | self.primary_lost.keys()}


# Per key of a batched write, the owners it was sent to (issue #2308). A
# module-level alias: inside NanocachedClient ``set`` names the method.
_SentByKey = dict[int, set[str]]

_ReplicaOp = Callable[[Connection, Admit], Awaitable[object]]


class _ReplicaFanout:
    """One key's replica fan-out (issue #2308): what a follow-up needs to
    send the write to the owners a refreshed node list adds. ``sent`` is
    every owner the call has sent the write to, shared by all its legs
    (detached ones included): a follow-up claims an added owner by adding
    it, so two replicas that both answered ``W`` do not both send to it.
    ``refused`` is set by an awaited leg that answered ``W``; the caller
    follows up once the primary has answered (_finish_replica_writes). A
    detached leg that answered ``W`` waits for ``settled`` and follows up
    only if ``primary_ok``: a failed primary is retried over the refreshed
    list, which reaches the added owners itself. ``primary_ok`` given here
    settles at once (the primary had answered before the fan-out began);
    otherwise the caller must call settle() on every path, cancellation
    included, or a detached leg would wait for ever.
    Single-threaded (asyncio), so no locking."""

    __slots__ = ("call", "key", "namespace", "op", "primary_ok", "refused", "sent", "settled")

    def __init__(
        self,
        namespace: bytes,
        key: bytes,
        op: _ReplicaOp,
        sent: list[str],
        call: WriteCall,
        primary_ok: bool | None = None,
    ) -> None:
        self.call = call
        self.namespace = namespace
        self.key = key
        self.op = op
        self.sent: set[str] = set(sent)
        self.refused = False
        self.primary_ok = False
        self.settled = asyncio.Event()
        if primary_ok is not None:
            self.settle(primary_ok)

    def settle(self, primary_ok: bool) -> None:
        self.primary_ok = primary_ok
        self.settled.set()


@dataclass
class _TouchedDecompressionBudget:
    inflated: int = 0
    returned: int = 0


class _MultiTouchState:
    """What one touch_many/get_many_and_touch call learns across its two
    _multi_touch_pass passes. ``results`` maps a key index to its
    primary's answer (a bool for a plain touch; the value, or None for a
    miss, for a get). ``wrong_node`` holds the indices whose primary leg's
    latest outcome was a `W` rather than a connection failure;
    ``last_cause`` the most recent primary-leg connection failure and
    ``rejected`` whether any primary leg was answered ``En`` (a node that
    predates ``y``). ``answered_by`` names the node behind each result.
    ``lost`` maps the indices a ``ttl_seconds == 0``
    call must not resend (issue #901) to the node their primary leg went
    to: that leg failed after the frame was written, so the node may have
    expired them already;
    ``lost_cause`` is that failure, kept apart from ``last_cause`` so a
    later not-sent failure in the retry pass cannot replace it.
    Single-threaded (asyncio), so no locking."""

    __slots__ = (
        "answered_by",
        "cancelled",
        "last_cause",
        "lost",
        "lost_cause",
        "lost_reply",
        "passes_done",
        "rejected",
        "replica_refused",
        "results",
        "sent",
        "wrong_node",
    )

    def __init__(self) -> None:
        self.results: dict[int, object] = {}
        # Key index to the node whose primary answer is in ``results`` —
        # what the ``ttl_seconds == 0`` replica fan-out skips (issue #934).
        self.answered_by: dict[int, str] = {}
        self.wrong_node: set[int] = set()
        self.last_cause: BaseException | None = None
        self.lost_cause: BaseException | None = None
        self.lost_reply: dict[int, BaseException] = {}
        self.rejected = False
        # Issue #2308, as on _MultiSetTracker.
        self.sent: dict[int, set[str]] = {}
        self.replica_refused: list[int] = []
        self.passes_done = asyncio.Event()
        self.lost: dict[int, str] = {}
        # Issue #2343, as on _MultiSetTracker.
        self.cancelled = False

    def followed_up(self, refused: list[int]) -> list[int]:
        """Issue #2343, as on _MultiSetTracker: only a key whose primary
        answered it (touched or missing; not `W`, not `En`, not a
        failure that left the frame unsent), and none once the call was
        cancelled. A ``ttl_seconds == 0`` key whose primary lost its reply
        after the frame was written (``lost``) counts as answered: the
        other owners are expired for it all the same (issue #2055), and an
        added owner must not keep the value either."""
        if self.cancelled:
            return []
        return [idx for idx in refused if idx in self.answered_by or idx in self.lost]

    def written(self, keys: list[bytes]) -> set[bytes]:
        return {keys[idx] for idx in self.answered_by.keys() | self.lost.keys()}


@dataclass(frozen=True)
class ClientStats:
    """Snapshot of counters for failures this client swallows by design
    (client-side replication / fire-and-forget replica writes / read repair)
    instead of raising them to a caller — observability
    for silently degrading replication or a stuck node-list refresh, which
    would otherwise be invisible. See ``NanocachedClient.stats()``.

    ``replica_write_failures``: replica-leg write failures swallowed
    during a cluster write, whether the leg ran synchronously or as a
    ``fire_and_forget_replicas`` background write (client-side replication,
    Fire-and-forget replica writes).

    ``read_repair_failures``: read-repair write-backs of the repaired value
    to the primary that failed and were swallowed (read repair). A failed
    probe of an owner, or of the primary or replica just before the
    write-back, is not counted.

    ``refresh_failures``: node-list refreshes that produced no usable node
    list (counted once per refresh, however many discovery addresses it
    tried; an empty roster counts). A failed dial of a newly listed node is
    not a refresh failure. Discovery outages degrade only topology updates,
    never already-established cache traffic.

    ``transient_retries``: every retryable-error status (``R``, issue
    #125) received on any connection this client owns — counted whether
    the retry that followed it eventually succeeded or, after 3 attempts
    running, raised ``RetryableError``. ``R`` means the request itself
    failed transiently (e.g. nanocached-proxy's upstream node was briefly
    unreachable); the connection stays open and is retried transparently,
    so this counter is the only visibility into how often that's
    happening.
    """

    replica_write_failures: int
    read_repair_failures: int
    refresh_failures: int
    transient_retries: int


# Value compression: values shorter than this (bytes) are never
# compressed — the per-value overhead of attempting it outweighs the
# savings. Only meaningful when compress=True.
_DEFAULT_COMPRESSION_THRESHOLD = 256

# How long the node list may go without a re-fetch from discovery before
# get/set/delete refreshes it first (checked lazily on use).
_NODE_LIST_STALE_AFTER = 30.0

# The shortest time between two forced node-list refreshes (a refresh an
# operation forces by failing against the current list). While a dead node
# is still listed by discovery every operation routed to it fails and
# forces one, and each refresh opens a discovery connection: a sequential
# caller opened one per failed operation (thousands per second). A forced
# caller that finds a refresh completed less than this long ago reuses its
# result. Mutable only so tests can shrink or grow it.
_FORCED_REFRESH_MIN_INTERVAL = 0.2

# How many of a roster's nodes a dial round (_open_cluster's bootstrap,
# _refresh_node_list) has in flight at once. Discovery may list up to
# 65536 nodes; dialing them all at once opens that many sockets in one go,
# past most processes' file-descriptor limit. Bounded rather than
# serialized (issue #190): 64 keeps a typical roster fully parallel while
# capping the burst. (The Java SDK bounds its bootstrap dialers too, at 16
# threads.) Mutable only so tests can shrink it, mirroring
# _KEEPALIVE_INTERVAL.
_MAX_CONCURRENT_DIALS = 64

# Default for NanocachedClient.connect's reconnect_cooldown: how long,
# after a reconnect dial to an address fails, that address is treated as
# still down — a call routed to it during this window fails immediately
# with the original dial error instead of paying another full
# CONNECT_DEADLINE (5s, _identify.py) redialing an address that just
# proved unreachable. Keep well under _NODE_LIST_STALE_AFTER so a node
# that genuinely recovers isn't shut out for long.
_DEFAULT_RECONNECT_COOLDOWN = 1.0

# Longest read_hedge_after connect() accepts: 365 days, as in the Java and
# .NET SDKs.
_MAX_READ_HEDGE_AFTER = 365 * 24 * 60 * 60


def _resolve_reconnect_cooldown(reconnect_cooldown: float | None, disable: bool) -> float:
    """The cooldown connect() runs with, in seconds: 0 when it is switched
    off, otherwise the configured value, where 0 means the default (the same
    reading as Go, Rust, Java and .NET). A negative or non-finite value, or a
    non-zero value together with the switch, is a caller mistake."""
    if reconnect_cooldown is not None and not (
        math.isfinite(reconnect_cooldown) and reconnect_cooldown >= 0
    ):
        raise ValueError("nanocached: reconnect_cooldown must be a non-negative number of seconds")
    if disable:
        if reconnect_cooldown not in (None, 0):
            raise ValueError(
                "nanocached: disable_reconnect_cooldown contradicts a non-zero reconnect_cooldown; "
                "unset one of them"
            )
        return 0.0
    return reconnect_cooldown or _DEFAULT_RECONNECT_COOLDOWN


# TTL (whole seconds — the protocol's TTL unit throughout, see
# _encode_set in _connection.py) a read-repair write uses
# (read repair). The original TTL isn't recoverable from a GET
# response, and repairing with TTL 0 (no expiry) would permanently
# resurrect data that was legitimately expiring; 60s bounds the overshoot
# instead — an immortal key just gets re-repaired on a later miss.
# Cross-SDK policy decision, applied identically across all SDKs.
_READ_REPAIR_TTL = 60

# How long a read-repair write-back waits after the replica hit before it
# re-probes the primary (must still miss) and that replica (must still
# hold the same bytes): the elapsed time of the primary read that missed
# (the whole retried read), clamped to these bounds. A delete sends its
# replica legs only after the primary has answered, so for about one round
# trip the primary misses while the replica still has the key; without the
# recheck a repair landing in that window wrote the deleted value back to
# the primary. The floor covers a writer farther from the primary than
# this reader; the ceiling keeps the held background slot short. Same
# bounds in every SDK. Mutable only so tests can change them.
_READ_REPAIR_RECHECK_MIN = 0.005
_READ_REPAIR_RECHECK_MAX = 0.05


def _read_repair_recheck_wait(primary_read_seconds: float) -> float:
    """The read-repair recheck wait: ``primary_read_seconds`` clamped to
    _READ_REPAIR_RECHECK_MIN.._READ_REPAIR_RECHECK_MAX."""
    return min(max(primary_read_seconds, _READ_REPAIR_RECHECK_MIN), _READ_REPAIR_RECHECK_MAX)


# Reserved for keep-alive pings: 0x00 followed by the ASCII bytes of
# "nanocached-keepalive" (21 bytes total) — not just a single NUL, which
# is itself a valid application key. A keep-alive G refreshes the server's
# LRU recency of whatever key it names (see _start_keepalive), so an app
# that happened to use key "\x00" would have had its recency silently
# reset every tick; this longer, namespaced sequence is reserved by the
# SDKs so a real application key can never collide with it.
_KEEPALIVE_KEY = b"\x00nanocached-keepalive"
# Half the server's 60s idle timeout; internal (issue #27), mutable only
# so tests can shorten it.
_KEEPALIVE_INTERVAL = 30.0

# Fire-and-forget replica writes, amended by read repair (issue #47 audit item
# 5): bounds how many replica writes a single client may have running in
# the background at once, combined across fire_and_forget_replicas writes
# (_write()) *and* read-repair write-backs (_try_read_repair()) — one
# shared pool, not one cap per category — mirroring Go's
# backgroundReplicaSem and Rust's background_replica_permits. Once the
# cap is reached, further fire_and_forget_replicas legs fall back to
# running synchronously, the same as with the option off; a read-repair
# write-back past the cap is simply skipped, since it has no synchronous
# fallback. Mutable only so tests can shrink it, mirroring
# _KEEPALIVE_INTERVAL.
_MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES = 32
_MAX_WAITING_FOLLOW_UPS = 32

# Hedged reads (issue #64): an owner that has stopped answering is tried
# last. A hedge "fires" when the timer elapses with no answer; every leg
# still unanswered at that moment is a *late* leg for its node. A node
# with this many late legs outstanding is treated as not answering, and
# reads that have another owner try that owner first, so the silent node
# stops collecting a new leg per read. A leg is counted only once it is
# late — unanswered when the hedge interval elapsed — not while merely in
# flight, so a burst of concurrent reads to a node that answers within the
# interval never demotes it. One whose round trip is longer than the
# interval is demoted by concurrency alone, which only changes the order
# its replicas are tried in. Mutable only so tests can shrink it,
# mirroring _KEEPALIVE_INTERVAL.
_HEDGE_SUSPECT_LATE_LEGS = 32

# Hedged reads' losing legs (issue #64), analogous to
# _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES above (issue #192): a losing leg
# is normally left running detached in self._hedged_reads, drained by
# close() — with no bound, a client issuing many concurrent hedged reads
# against slow owners could accumulate an unbounded number of them.
# This is the backstop for when trying a silent owner last is not enough
# (every owner of the key is slow): past this many legs left running
# after their read returned (self._detached_hedge_legs — not the legs of
# reads still in flight, whose number is the read concurrency and says
# nothing about accumulation), a read's remaining legs are awaited
# synchronously right there instead of being detached — the same "fall
# back to synchronous" shape as fire_and_forget_replicas past its own
# cap. It must sit well above _HEDGE_SUSPECT_LATE_LEGS times the
# replication factor, or it would fire before a slow node has been
# demoted. Mutable only so tests can shrink it, mirroring
# _KEEPALIVE_INTERVAL.
_MAX_INFLIGHT_HEDGE_LOSER_LEGS = 256

# The longest a request header can ever legally be: marker + space + up to
# 10-digit key length + space + up to 10-digit value length + space + up
# to 10-digit TTL + up to 10-digit tag + LF (see _encode_get/_encode_set/
# _encode_delete in _connection.py). Rounded well up so _MAX_REQUEST_BYTES
# below can be computed without pushing key+value right up against the
# server's own limit and letting the header alone tip a request over it.
# 256, matching Rust's MAX_REQUEST_BYTES (client.rs) and Go's
# maxRequestBytes (client.go) headroom — standardised across the SDKs
# (issue #47 audit) so the same key+value fits or fails identically
# regardless of which client sends it.
_MAX_REQUEST_HEADER_BYTES = 256

# Mirrors nanocached-node's own MAX_REQUEST_SIZE (src/server.rs, 1 MiB) —
# the cap on a whole request frame (header + key + value) — minus headroom
# for the header itself. A G/D key, or an S key+value, beyond this would
# serialize into a frame the server's request_is_too_large check rejects
# outright with no reply at all — like an invalid ttl_seconds below, that
# closes the shared, pipelined connection and takes every other in-flight
# request on it down too.
_MAX_REQUEST_BYTES = 1024 * 1024 - _MAX_REQUEST_HEADER_BYTES

# Batched get/set (issues #128/#150/#151): the SDK transparently splits a
# larger batch into more than one m/o sub-frame per owner so no reply
# header risks outgrowing this connection's read buffer. Python's own
# ceiling here is generous — asyncio.StreamReader's default internal
# limit is 64 KiB, 16x Go's 4 KiB maxHeaderLineLength that its own 400
# derives from — so 400 is chosen to match every other SDK's chunking
# behavior (identical test expectations, identical operational
# characteristics), not because Python needs a smaller number of its
# own.
_MAX_BATCH_KEYS = 400

# Issue #222: _MAX_BATCH_KEYS alone bounds a sub-frame's *count* but not
# its *bytes* — 400 keys with individually-valid-but-large values (each
# already under _MAX_REQUEST_BYTES on its own) can still sum to an ``o``
# frame well past the server's 1 MiB MAX_REQUEST_SIZE (src/server.rs),
# which it rejects outright with no reply, poisoning the whole shared,
# pipelined connection exactly like an oversized single-key frame does.
# _batch_chunk_bounds() below tracks cumulative namespace+key(+value)
# bytes per sub-frame alongside the existing key-count cap so neither
# bound alone can be exceeded.
#
# This per-entry allowance covers the header fields an m/o frame spends
# on that one entry — <key-length> for m, <key-length> and
# <value-length> for o — each up to 10 digits plus its separating
# space, rounded generously up to cover both marker kinds without
# tracking them separately (mirrors _MAX_REQUEST_HEADER_BYTES' own
# reasoning, just per entry instead of for the whole header).
_MAX_MULTI_ENTRY_HEADER_BYTES = 32

# The node (and the proxy, client side) refuse an ``o``/``y`` frame whose
# namespace length times its key count exceeds 64 MiB with ``En`` and a
# close, which takes every other request on the shared connection down.
# _batch_chunk_bounds() caps the keys per such sub-frame at
# floor(this / namespace length), which only bites for a namespace over
# 167,772 bytes (``m`` is not subject to the limit).
_MAX_MULTI_NAMESPACE_KEY_BYTES = 64 * 1024 * 1024


def _batch_chunk_bounds(
    namespace: bytes,
    key_lens: Sequence[int],
    value_lens: Sequence[int] | None,
    namespace_capped: bool = False,
) -> list[tuple[int, int]]:
    """Splits a batch of ``len(key_lens)`` entries into sub-frame
    ``(start, end)`` bounds honoring both _MAX_BATCH_KEYS and
    _MAX_REQUEST_BYTES (issue #222): a chunk's cumulative
    namespace+key(+value)+per-entry-header bytes never exceeds
    _MAX_REQUEST_BYTES, even though _MAX_BATCH_KEYS individually valid
    entries could otherwise sum well past it. ``value_lens`` is None for
    a multi_get (m) batch — only key bytes count — or the per-entry
    value lengths for a multi_set (o) batch. A single entry always fits
    alone (each was already validated against _MAX_REQUEST_BYTES by
    _check_key/_check_key_and_value before this ever runs), so a chunk
    is only ever split *before* the entry that would overflow it, never
    leaving an empty chunk behind. ``namespace_capped`` (``o`` and ``y``
    frames) also keeps namespace length times key count within
    _MAX_MULTI_NAMESPACE_KEY_BYTES, a namespace being at most 1 MiB so at
    least 64 keys always fit."""
    max_keys = _MAX_BATCH_KEYS
    if namespace_capped and namespace:
        max_keys = max(1, min(max_keys, _MAX_MULTI_NAMESPACE_KEY_BYTES // len(namespace)))
    bounds: list[tuple[int, int]] = []
    start = 0
    count = 0
    total = len(namespace)
    for i, key_len in enumerate(key_lens):
        entry_bytes = key_len + _MAX_MULTI_ENTRY_HEADER_BYTES
        if value_lens is not None:
            entry_bytes += value_lens[i]
        if count > 0 and (count >= max_keys or total + entry_bytes > _MAX_REQUEST_BYTES):
            bounds.append((start, i))
            start = i
            count = 0
            total = len(namespace)
        total += entry_bytes
        count += 1
    bounds.append((start, len(key_lens)))
    return bounds


def _warn(message: str) -> None:
    print(message, file=sys.stderr)


def _dedupe_discovered_nodes(nodes: Sequence[DiscoveredNode]) -> list[DiscoveredNode]:
    """Drops repeated node names from discovery's raw list, first
    occurrence winning — the same stance HashRing.__init__ takes (issue
    #360, mirroring src/hash_ring.rs's HashRing::new from #328), carried
    into the connection layer (issue #461, mirroring Go's
    dedupeDiscoveredNodes from #389). Without this, _open_cluster and
    _refresh_node_list dial every listed occurrence of a duplicated name
    and then write each dial's outcome into self._members keyed by that
    name — the last write wins, silently leaking any live connection an
    earlier occurrence already installed (never closed, invisible to the
    no-longer-listed close sweep, and never counted in stats())."""
    seen: set[str] = set()
    deduped: list[DiscoveredNode] = []
    for node in nodes:
        if node.name in seen:
            continue
        seen.add(node.name)
        deduped.append(node)
    return deduped


async def _dial_roster(
    nodes: Sequence[DiscoveredNode],
    dial: Callable[[DiscoveredNode], Awaitable[tuple[DiscoveredNode, Any]]],
) -> list[tuple[DiscoveredNode, Any]]:
    """Runs ``dial(node)`` for every node, at most _MAX_CONCURRENT_DIALS at
    a time (in ``nodes`` order), and returns the outcomes in ``nodes``
    order — the bounded form of ``asyncio.gather(*(dial(n) for n in
    nodes))`` that _open_cluster and _refresh_node_list used (issue #190).
    A roster may list up to 65536 nodes, which the unbounded form dialed
    all at once.

    ``dial`` reports every expected failure as a value (a swallowable
    error is an outcome, not an exception). If it nevertheless raises —
    a genuine programming error, or this task being cancelled — the round
    is abandoned: the remaining dials are cancelled and every socket the
    round already opened is closed, rather than left for the garbage
    collector (a bare ``gather`` raised with its sibling dials' sockets
    still open)."""
    outcomes: list[tuple[DiscoveredNode, Any] | None] = [None] * len(nodes)
    pending = iter(enumerate(nodes))

    async def worker() -> None:
        for index, node in pending:
            outcomes[index] = await dial(node)

    workers = [
        asyncio.ensure_future(worker()) for _ in range(min(_MAX_CONCURRENT_DIALS, len(nodes)))
    ]
    try:
        await asyncio.gather(*workers)
    except BaseException:
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        for outcome in outcomes:
            if outcome is not None and isinstance(outcome[1], NodeTarget):
                outcome[1].writer.close()
        raise
    return [outcome for outcome in outcomes if outcome is not None]


def _to_bytes(value: str | bytes, role: str = "key") -> bytes:
    """Converts a key, value or namespace argument to the bytes sent on the
    wire. ``str`` is UTF-8 encoded; ``bytes``, ``bytearray`` and
    ``memoryview`` are copied to ``bytes``. Anything else is a ``TypeError``
    naming ``role`` — in particular ``bytes(42)`` is 42 NUL bytes and
    ``bytes(0)`` is ``b""``, so an ``int`` must never reach ``bytes()``
    (``set("k", 42)`` would store 42 NULs, and ``set("big", 10**8)`` would
    allocate 100 MB before the size check ran)."""
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise TypeError(f"nanocached: {role} must be str or bytes, got {type(value).__name__}")


def _check_key(key_bytes: bytes, namespace: bytes = b"") -> None:
    """An empty key (``key_length == 0``) hits ``ParseError::EmptyKey`` in
    src/command.rs, which — like a frame that's too large — the server
    rejects with no reply, closing the shared, pipelined connection and
    taking every other in-flight request on it down with it. Raised here,
    synchronously, before anything is written, for every command that
    carries a key.

    A namespace has no length limit of its own (issue #105 spec) — it is
    only ever bounded by the same MAX_REQUEST_BYTES the whole frame
    already has to fit under, so its bytes are folded into this check
    too rather than validated separately."""
    if len(key_bytes) == 0:
        raise ValueError("nanocached: key must not be empty")
    total = len(namespace) + len(key_bytes)
    if total > _MAX_REQUEST_BYTES:
        raise ValueError(
            f"nanocached: namespace and key together exceed MAX_REQUEST_BYTES "
            f"({_MAX_REQUEST_BYTES} bytes), got {total} bytes"
        )


def _check_key_and_value(key_bytes: bytes, value_bytes: bytes, namespace: bytes = b"") -> None:
    """Same server-side rejection and poisoned-connection consequence as
    _check_key, just measured across namespace+key+value together instead
    of namespace+key alone — see _MAX_REQUEST_BYTES."""
    _check_key(key_bytes, namespace)
    total = len(namespace) + len(key_bytes) + len(value_bytes)
    if total > _MAX_REQUEST_BYTES:
        raise ValueError(
            f"nanocached: namespace, key and value together exceed MAX_REQUEST_BYTES "
            f"({_MAX_REQUEST_BYTES} bytes), got {total} bytes"
        )


def _check_namespace(namespace: bytes) -> None:
    """A clear frame (issue #106) carries no key, just the namespace
    itself — same server-side rejection and poisoned-connection
    consequence as _check_key if it alone pushed the frame over
    MAX_REQUEST_BYTES, so it gets the same eager, synchronous check."""
    if len(namespace) > _MAX_REQUEST_BYTES:
        raise ValueError(
            f"nanocached: namespace exceeds MAX_REQUEST_BYTES "
            f"({_MAX_REQUEST_BYTES} bytes), got {len(namespace)} bytes"
        )


# Counters (issue #129): the server treats <delta> as an i64 — validated
# here, synchronously and before any I/O, the same way ttl_seconds and
# an empty key already are; a delta outside this range would otherwise
# either be rejected server-side with no reply (poisoning the shared,
# pipelined connection, same consequence as an empty key or an oversized
# frame) or silently truncated on the wire.
_MIN_I64 = -(2**63)
_MAX_I64 = 2**63 - 1


def _check_delta(delta: int) -> None:
    if not isinstance(delta, int) or isinstance(delta, bool):
        raise ValueError(f"nanocached: delta must be an integer, got {delta!r}")
    if not (_MIN_I64 <= delta <= _MAX_I64):
        raise ValueError(
            f"nanocached: delta must fit in a signed 64-bit integer "
            f"({_MIN_I64}..{_MAX_I64}), got {delta}"
        )


# ttl_seconds (used by set/set_many/cas_set): Python ints are unbounded,
# but the server parses the wire TTL field as a usize and then narrows it
# with u64::try_from (src/command.rs's parse_length + every TTL call
# site) — on the 64-bit hosts this server actually runs on that ceiling
# is u64::MAX. A ttl_seconds above it (or previously, any negative one)
# would otherwise either overflow parse_length's checked_mul/checked_add
# server-side (rejected with no reply, poisoning the shared, pipelined
# connection — same consequence as an empty key, an oversized frame, or
# an out-of-range delta) or, if it happened to fit usize but not u64 on a
# 32-bit build, fail the try_from the same way. Validated here,
# synchronously and before any I/O, the same way delta already is.
_MAX_TTL_SECONDS = 2**64 - 1


def _check_ttl_seconds(ttl_seconds: int) -> None:
    if not isinstance(ttl_seconds, int) or isinstance(ttl_seconds, bool):
        raise ValueError(f"nanocached: ttl_seconds must be an integer, got {ttl_seconds!r}")
    if not (0 <= ttl_seconds <= _MAX_TTL_SECONDS):
        raise ValueError(
            f"nanocached: ttl_seconds must fit in an unsigned 64-bit integer "
            f"(0..{_MAX_TTL_SECONDS}), got {ttl_seconds}"
        )


def _check_touch_ttl(ttl_seconds: int | None) -> None:
    """touch/get_and_touch (issue #825): ``None`` is a real value there (it
    removes the TTL), so only a given TTL is validated, as set()'s is."""
    if ttl_seconds is not None:
        _check_ttl_seconds(ttl_seconds)


def _caused_by(error: BaseException, kind: type[BaseException]) -> bool:
    """Whether ``error`` is, or was caused by, a ``kind``: a sent request
    that fails because the connection was poisoned arrives wrapped, with
    the original as ``__cause__``."""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        if isinstance(current, kind):
            return True
        seen.add(id(current))
        current = current.__cause__
    return False


def _rejected_by_server(error: BaseException) -> bool:
    """Whether ``error`` is, or was caused by, the node's ``En`` (issue
    #825)."""
    return _caused_by(error, _ServerRejectedError)


@contextmanager
def _reaching(call: WriteCall, node: str) -> Iterator[None]:
    try:
        yield
    except BaseException as error:
        if _may_have_written(error):
            call.reached(node)
        raise


def _may_have_written(error: BaseException) -> bool:
    return isinstance(error, ConnectionLostError) and not _rejected_by_server(error)


def _lost_reply_behind(
    failure: BaseException | None,
    lost_replies: Mapping[int, BaseException],
    unresolved: Iterable[int],
) -> BaseException | None:
    if not isinstance(failure, (ConnectionError, OSError)) or isinstance(
        failure, ConnectionLostError
    ):
        return failure
    return next((lost_replies[idx] for idx in unresolved if idx in lost_replies), failure)


def _failed_as_written(error: BaseException) -> bool:
    return not isinstance(error, _SWALLOWABLE_ERRORS) or _may_have_written(error)


def _resend_after_redial(error: BaseException) -> bool:
    """Whether a read that failed with ``error`` is resent once on a new
    connection to the same owner (issue #2185, as Go's, Rust's, Java's and
    .NET's redial-and-resend wrappers do): a lost connection (a peer FIN
    or reset, a desynced stream, a pipelined neighbour's failure) is, but
    not a node's ``En`` (the same frame is refused the same way) nor a
    request timeout (the peer accepted the frame and did not answer; a
    resend would most likely wait out another full timeout)."""
    return (
        isinstance(error, (ConnectionError, OSError))
        and not _rejected_by_server(error)
        and not _caused_by(error, _RequestTimedOutError)
    )


# Compare-and-set (issue #141): a token must be exactly the 32-character
# lowercase hex shape content_digest() produces and k/x's digest <cond>
# form requires — anything else would be sent as raw bytes the server
# can't parse as a digest, triggering the same no-reply,
# poisoned-connection rejection an empty key or an oversized frame does
# (_check_key). Checked eagerly, before any I/O, mirroring _check_delta.
_TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")


def _check_token(token: str) -> bytes:
    if not isinstance(token, str) or not _TOKEN_RE.fullmatch(token):
        raise ValueError(
            f"nanocached: token must be a 32-character lowercase hex digest, got {token!r}"
        )
    return token.encode("ascii")


def _build_ssl_context(
    tls: bool, ca: str | os.PathLike[str] | None
) -> ssl_module.SSLContext | None:
    """``ca`` is meaningful only when ``tls`` is true — connect() has
    already rejected a ``ca`` without ``tls`` by the time this runs (issue
    #488). An unreadable/unparseable CA file is a connect-time error
    (raised synchronously, before any socket is opened)."""
    if not tls:
        return None
    if ca is not None:
        return ssl_module.create_default_context(cafile=ca)
    return ssl_module.create_default_context()


# Tracks, per connect() target ("host:port", not per client instance — see
# NanocachedClient._target_key), how many live sockets are still open for
# it. Purely a programming-error guard: catches "connect() called again for
# the same target before the previous one was ever released" without
# affecting behavior — connecting again still works, this only warns.
# Mirrors the TypeScript SDK's module-level `openTargets` map
# (sdk/typescript/src/client.ts); guarded by a lock since, unlike a single
# JS event loop, nothing prevents this module from being used from more
# than one thread.
_open_targets: dict[str, int] = {}
_open_targets_lock = threading.Lock()


def _increment_open_target(key: str) -> None:
    with _open_targets_lock:
        _open_targets[key] = _open_targets.get(key, 0) + 1


def _decrement_open_target(key: str) -> None:
    with _open_targets_lock:
        remaining = _open_targets.get(key, 1) - 1
        if remaining <= 0:
            _open_targets.pop(key, None)
        else:
            _open_targets[key] = remaining


def _has_open_target(key: str) -> bool:
    with _open_targets_lock:
        return _open_targets.get(key, 0) > 0


class _Member:
    """One cluster member: its last-known address (for lazy redials) and
    its current connection — ``None`` for a member that was listed by
    discovery but unreachable when this client bootstrapped (issue #67):
    it stays routable, so a request for one of its keys fails over the
    same way it would after a mid-life node death, and the next request
    after the reconnect cooldown redials it."""

    def __init__(self, address: str, connection: Connection | None) -> None:
        self.address = address
        self.connection = connection


async def _drain_tasks(tasks: set[asyncio.Task[Any]]) -> None:
    """close()'s drain of a set of detached tasks — see the comment at its
    call site for why each task is removed here, by this loop, before it
    is awaited (issue #65)."""
    while tasks:
        task = next(iter(tasks))
        tasks.discard(task)
        await asyncio.wait({task})
        _retrieve_outcome(task)


def _retrieve_outcome(task: asyncio.Task[Any]) -> None:
    """Done-callback for a detached task nobody will await: retrieves its
    exception so it never surfaces as an "exception was never retrieved"
    warning."""
    if not task.cancelled():
        task.exception()


class NanocachedClient:
    def __init__(self) -> None:  # use `await NanocachedClient.connect(...)`
        self._closed = False
        # Set by close() (issue #2342): a detached replica follow-up still
        # waiting for its primary's answer stops waiting and sends nothing.
        self._closing = asyncio.Event()
        self._single: Connection | None = None
        self._single_address: str | None = None
        self._members: dict[str, _Member] = {}
        self._retiring: list[Connection] = []
        self._ring: HashRing | None = None
        self._replication = 1
        self._addresses: list[tuple[str, int]] = []
        self._preferred_address = 0
        self._auth_secret: bytes | None = None
        self._ssl_context: ssl_module.SSLContext | None = None
        self._compress: bool = False
        self._compression_threshold: int = _DEFAULT_COMPRESSION_THRESHOLD
        self._fire_and_forget_replicas: bool = False
        # Shared by both fire_and_forget_replicas writes (_write()) and
        # read-repair write-backs (_try_read_repair()): both are gated on
        # len(self._background_replica_writes) < _MAX_INFLIGHT_BACKGROUND_
        # REPLICA_WRITES before a task is ever created, so the two
        # categories draw from ONE combined pool of at most
        # _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES in flight — mirroring
        # Go's backgroundReplicaSem and Rust's background_replica_permits,
        # which are likewise a single semaphore shared across both paths
        # (issue #47 audit item 5). A previous, separate
        # asyncio.Semaphore(32) just for read-repair let the two
        # categories admit up to twice the intended cap combined.
        # Any: replica writes and touch/set_many legs (whose results are
        # ignored) share this pool, and Task is invariant in its result.
        self._background_replica_writes: set[asyncio.Task[Any]] = set()
        self._write_order = WriteOrder(self._background_replica_writes, _failed_as_written)
        self._read_repair: bool = False
        # Hedged reads (issue #64): None = off. See _read_hedged().
        self._read_hedge_after: float | None = None
        # Hedge legs still in flight after a read has already returned
        # (the losers); finished detached, drained by close() exactly like
        # _background_replica_writes.
        self._hedged_reads: set[asyncio.Task[object]] = set()
        # How many of those were left running by a read that has already
        # returned (or that its caller abandoned), i.e. the legs
        # _MAX_INFLIGHT_HEDGE_LOSER_LEGS bounds; the rest of _hedged_reads
        # belong to reads still in flight.
        self._detached_hedge_legs = 0
        # Late hedge legs outstanding per node name (see
        # _HEDGE_SUSPECT_LATE_LEGS); an entry exists only while it is > 0.
        self._late_hedge_legs: dict[str, int] = {}
        # SDK proxy mode (issue #122): set once, at connect(), when
        # via_proxy is true — never flips back. Gates the reconnect
        # fallback in _open_node_connection (retry the same proxy, then
        # re-fetch Q and pick another) and is otherwise inert: a proxy
        # connection is this client's ordinary single-connection mode
        # (self._single/self._single_address), so every other code path
        # (self._ring is None) already treats it exactly like a lone
        # node target.
        self._via_proxy: bool = False
        self._target_key: str | None = None
        self._last_fetch = time.monotonic()
        self._refresh_task: asyncio.Task[None] | None = None
        # When _refresh_task began (monotonic): a forced refresh only joins
        # one that started after the failure it reacts to (_maybe_refresh).
        self._refresh_started: float = 0.0
        # When the last refresh finished (monotonic), for
        # _FORCED_REFRESH_MIN_INTERVAL.
        self._refresh_finished: float = float("-inf")
        self._redials: dict[str, asyncio.Task[Connection]] = {}
        self._reconnect_cooldown: float = _DEFAULT_RECONNECT_COOLDOWN
        # Per-address reconnect cooldown (see _redial) — keyed by address
        # (not slot, which cluster mode can reassign across a refresh),
        # each entry is (monotonic deadline, the error that dial raised).
        self._redial_cooldowns: dict[str, tuple[float, BaseException]] = {}
        self._keepalive_task: asyncio.Task[None] | None = None
        # Backing counters for stats()/ClientStats — see its docstring.
        self._replica_write_failures = 0
        self._read_repair_failures = 0
        self._refresh_failures = 0
        self._transient_retries = 0

    # ── Connecting ──────────────────────────────────────────────────────

    @classmethod
    async def connect(
        cls,
        addresses: Sequence[tuple[str, int]],
        *,
        auth_secret: str | None = None,
        tls: bool = False,
        ca: str | os.PathLike[str] | None = None,
        compress: bool = False,
        compression_threshold: int = _DEFAULT_COMPRESSION_THRESHOLD,
        fire_and_forget_replicas: bool = False,
        read_repair: bool = False,
        reconnect_cooldown: float | None = None,
        disable_reconnect_cooldown: bool = False,
        read_hedge_after: float | None = None,
        via_proxy: bool = False,
    ) -> NanocachedClient:
        if not addresses:
            raise ValueError("nanocached: connect() needs a non-empty addresses list")
        resolved_reconnect_cooldown = _resolve_reconnect_cooldown(
            reconnect_cooldown, disable_reconnect_cooldown
        )
        if read_hedge_after is not None and not 0 < read_hedge_after <= _MAX_READ_HEDGE_AFTER:
            raise ValueError(
                "nanocached: read_hedge_after must be a positive number of seconds, "
                f"at most {_MAX_READ_HEDGE_AFTER}"
            )
        # Issue #488: an option that can have no effect in this
        # configuration is a misconfiguration, not something to ignore
        # quietly.
        if via_proxy and read_hedge_after is not None:
            raise ValueError(
                "nanocached: read_hedge_after has no effect with via_proxy "
                "(a proxy connection has no replicas to hedge to); unset one of them"
            )
        if ca is not None and not tls:
            raise ValueError("nanocached: ca is only used when tls is True; enable tls or unset ca")

        client = cls()
        client._addresses = list(addresses)
        # An empty secret is no secret, as in the Rust, Go, Java and .NET
        # SDKs: sent as is it would be `A 0`, which every server answers `En`.
        client._auth_secret = auth_secret.encode("utf-8") if auth_secret else None
        client._ssl_context = _build_ssl_context(tls, ca)
        client._compress = compress
        client._compression_threshold = compression_threshold
        client._fire_and_forget_replicas = fire_and_forget_replicas
        client._read_repair = read_repair
        client._reconnect_cooldown = resolved_reconnect_cooldown
        client._read_hedge_after = read_hedge_after

        # SDK proxy mode (issue #122): a separate connect path — fetch the
        # proxy roster (`Q`) from a discovery seed instead of the node
        # roster (`L`), and land on a single proxy connection instead of a
        # ring. Kept as its own loop (mirroring the ring-mode one just
        # below) rather than interleaved with it, since the two share only
        # the outermost "walk the addresses" shape and diverge in what
        # they fetch, how a `NodeTarget` answer is treated (a config error
        # here, a legitimate single-node pin there), and what a successful
        # answer installs.
        if via_proxy:
            return await cls._connect_via_proxy(client)

        # Walk the addresses until one yields a working target; an address
        # that is unreachable, warming up (`B`, discovery HA), or knows no live
        # nodes is skipped — the next replica may do better.
        last_error: Exception | None = None
        for index, (address_host, address_port) in enumerate(client._addresses):
            key = f"{address_host}:{address_port}"
            # Only meaningful for a single explicit target: with a
            # multi-address config, another client instance legitimately
            # holding connections to the same address makes this heuristic
            # false-positive (issue #12).
            if len(client._addresses) == 1 and _has_open_target(key):
                _warn(
                    f"nanocached: connect() called for {key} while a previous connection to it "
                    f"is still open — was close() forgotten?"
                )

            try:
                identified = await connect_and_identify(
                    address_host, address_port, client._auth_secret, client._ssl_context
                )
            except (NanocachedError, OSError) as error:
                last_error = error
                continue

            if isinstance(identified, NodeTarget):
                if len(client._addresses) > 1:
                    _warn(
                        f"nanocached: {key} is a cache node, so this client is pinned to that "
                        f"single server — the {len(client._addresses) - 1} remaining address(es) "
                        f"will not be used. Point addresses at discovery servers for cluster "
                        f"routing and failover."
                    )
                client._target_key = key
                client._preferred_address = index
                client._single = client._new_connection(
                    identified.reader, identified.writer, identified.tagged
                )
                client._single_address = key
                client._start_keepalive()
                return client

            if not identified.nodes:
                last_error = NanocachedError(
                    f"nanocached: no live nodes registered with the discovery server at {key}"
                )
                continue

            client._target_key = key
            client._preferred_address = index
            try:
                await client._open_cluster(identified)
            except BaseException:
                await client._teardown()
                raise
            client._start_keepalive()
            return client

        raise (
            last_error
            if last_error is not None
            else NanocachedError("nanocached: could not connect to any address")
        )

    @classmethod
    async def _connect_via_proxy(cls, client: NanocachedClient) -> NanocachedClient:
        """SDK proxy mode (issue #122): ``client`` already has every
        connect()-time option applied — this only walks the discovery
        seeds for a proxy roster (``Q``) instead of a node roster
        (``L``), and lands on one proxy instead of a ring. Reuses
        connect()'s own seed-iteration and `B` handling (an address
        that's unreachable, warming up, or has an empty roster is
        skipped, the next seed may do better); once a seed answers with a
        *non-empty* roster this commits to it exactly the way
        connect()'s ring-mode path commits to the first discovery
        server that lists any nodes — if every proxy in that roster then
        turns out unreachable, connect() fails outright rather than
        trying yet another discovery seed for a fresh roster."""
        last_error: Exception | None = None
        for index, (address_host, address_port) in enumerate(client._addresses):
            key = f"{address_host}:{address_port}"
            if len(client._addresses) == 1 and _has_open_target(key):
                _warn(
                    f"nanocached: connect() called for {key} while a previous connection to it "
                    f"is still open — was close() forgotten?"
                )

            try:
                identified = await connect_and_identify_proxy(
                    address_host, address_port, client._auth_secret, client._ssl_context
                )
            except (NanocachedError, OSError) as error:
                last_error = error
                continue

            if isinstance(identified, NodeTarget):
                # via_proxy is only meaningful against discovery
                # addresses (issue #122 spec) — the identify handshake
                # already tells node and discovery apart, so a node
                # answer here is a configuration error, not a liveness
                # one, and fails fast instead of silently falling back
                # to the next address the way an unreachable one does.
                identified.writer.close()
                raise NanocachedError(
                    f"nanocached: via_proxy requires a discovery server address, but {key} "
                    f"identifies as a cache node"
                )

            if not identified:
                last_error = NanocachedError(
                    f"nanocached: no proxies registered with discovery server at {key}"
                )
                continue

            client._target_key = key
            client._preferred_address = index
            try:
                await client._connect_to_proxy(identified)
            except BaseException:
                await client._teardown()
                raise
            client._start_keepalive()
            return client

        raise (
            last_error
            if last_error is not None
            else NanocachedError("nanocached: could not connect to any address")
        )

    def _new_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, tagged: bool
    ) -> Connection:
        """Wraps a freshly identified node socket, incrementing this
        client's target key in _open_targets (the forgotten-close warning
        above) and decrementing it again via on_close whenever the
        connection eventually closes — whether via close(), redial
        replacement, or refresh reconciliation. ``tagged`` is the identify
        exchange's own echoed response tags negotiation result, threaded straight
        through to Connection."""
        assert self._target_key is not None
        key = self._target_key
        _increment_open_target(key)
        return Connection(
            reader,
            writer,
            on_close=lambda: _decrement_open_target(key),
            tagged=tagged,
            on_transient_retry=self._record_transient_retry,
        )

    async def _open_cluster(self, identified: ClusterTarget) -> None:
        """Dials every node discovery listed, concurrently. A node that
        can't be reached (issue #67: typically one that just died and
        discovery hasn't evicted yet — its liveness window is seconds
        long, and every key is still served by another owner when R > 1)
        is installed without a connection and with its reconnect cooldown
        armed, exactly the state a member is in after dying mid-life, so
        requests for its keys fail over per request instead of the whole
        connect() failing. Only a cluster with *no* reachable node fails
        connect(), with the last dial error."""

        nodes = _dedupe_discovered_nodes(identified.nodes)

        async def dial(
            node: DiscoveredNode,
        ) -> tuple[DiscoveredNode, NodeTarget | ClusterTarget | BaseException]:
            try:
                # Inside the try: a malformed roster entry (no port, port
                # above 65535) is a NanocachedError, so it is one
                # unreachable node like in _refresh_node_list — not an
                # exception out of the whole round that would abort
                # connect() with every sibling dial's socket left open.
                node_host, node_port = split_host_port(node.address)
                target = await connect_and_identify(
                    node_host, node_port, self._auth_secret, self._ssl_context
                )
            except (NanocachedError, OSError) as error:
                return node, error
            return node, target

        outcomes = await _dial_roster(nodes, dial)

        reachable = 0
        last_error: Exception | None = None
        for node, outcome in outcomes:
            if not isinstance(outcome, (Exception, NodeTarget)):
                # A listed address that answers as a discovery server or a
                # proxy (an IP another kind of process has since reused) is
                # one more unreachable member, like after a redial: a dead
                # member with its cooldown armed, so one such address does
                # not keep every new client from starting while running
                # clients carry on. A ClusterTarget owns no socket to close.
                # The cooldown error is a ConnectFailedError (never sent),
                # which is what makes an operation routed here refresh and
                # reroute; connect() itself, when nothing else is reachable,
                # still raises the non-node message.
                self._members[node.name] = _Member(node.address, None)
                self._redial_cooldowns[node.address] = (
                    time.monotonic() + self._reconnect_cooldown,
                    ConnectFailedError(
                        f"nanocached: {node.address} does not identify as a cache node"
                    ),
                )
                last_error = NanocachedError(
                    f"nanocached: discovery server returned a non-node address: {node.address}"
                )
                continue
            if isinstance(outcome, Exception):
                self._members[node.name] = _Member(node.address, None)
                # What connect() raises (last_error) stays what the handshake
                # raised; the entry is what an operation routed to the
                # address will see.
                self._redial_cooldowns[node.address] = (
                    time.monotonic() + self._reconnect_cooldown,
                    _handshake_failure_as_connect_failed(node.address, outcome),
                )
                last_error = outcome
                continue
            self._members[node.name] = _Member(
                node.address, self._new_connection(outcome.reader, outcome.writer, outcome.tagged)
            )
            reachable += 1

        if reachable == 0:
            assert last_error is not None
            raise last_error

        self._ring = HashRing([node.name for node in nodes])
        self._replication = identified.replication

    async def _connect_to_proxy(self, proxies: list[DiscoveredNode]) -> None:
        """SDK proxy mode (issue #122) initial connect: installs the
        winner of _dial_one_proxy_randomly as this client's single
        connection — from here on it behaves exactly like a lone
        explicit node target (the classmethod connect()'s own NodeTarget
        branch), never a ring: a proxy looks exactly like one node that
        owns every key (issue #122 spec)."""
        self._via_proxy = True
        self._single = await self._dial_one_proxy_randomly(proxies)

    async def _dial_one_proxy_randomly(self, proxies: list[DiscoveredNode]) -> Connection:
        """Shuffles ``proxies`` and dials each in turn until one answers
        as a live cache node: "connect to ONE proxy chosen AT RANDOM —
        spreads a fleet over proxies — ...on connect failure, fail over
        through the remaining proxies in random order" (issue #122
        spec). Shared by the initial proxy-mode connect
        (_connect_to_proxy) and the reconnect-time roster refetch
        (_reconnect_via_new_proxy) so there is exactly one place this
        logic lives, per the spec's "reuse the existing reconnect/
        refresh plumbing... do not build a second reconnect machine".
        Always updates self._single_address to whichever proxy actually
        answered — including on a reconnect that lands on a *different*
        proxy than the one that just died — since that is what the next
        redial (_single_connection) will target."""
        order = list(proxies)
        random.shuffle(order)
        last_error: Exception | None = None
        for proxy in order:
            if self._closed:
                raise AlreadyClosedError()
            proxy_host, proxy_port = split_host_port(proxy.address)
            try:
                target = await connect_and_identify(
                    proxy_host, proxy_port, self._auth_secret, self._ssl_context
                )
            except (NanocachedError, OSError) as error:
                last_error = error
                continue
            if not isinstance(target, NodeTarget):
                # A proxy always identifies as a node (issue #122 spec);
                # anything else means it stopped being a proxy between Q
                # and this dial (retired, address reused) — treated as
                # just another unreachable candidate rather than aborting
                # the whole roster the way _open_cluster's stricter
                # "discovery returned a non-node address" check does,
                # since via_proxy's whole point is resilience across a
                # fleet of proxies.
                last_error = NanocachedError(
                    f"nanocached: proxy {proxy.address} no longer identifies as a cache node"
                )
                continue
            if self._closed:
                target.writer.close()
                raise AlreadyClosedError()
            self._single_address = proxy.address
            # In via_proxy mode this is the only address this client ever
            # dials, so _redial_cooldowns should hold at most one entry
            # at a time — without this, every proxy this client is ever
            # swapped away from (issue #363) leaks its cooldown entry
            # forever in a churning proxy fleet, the same leak
            # _refresh_node_list already prunes for departed cluster
            # members (#96); via_proxy mode never runs that refresh
            # (_maybe_refresh no-ops while self._ring is None), so this
            # is the one place a newly pinned proxy address is known.
            for cooled_address in list(self._redial_cooldowns):
                if cooled_address != proxy.address:
                    del self._redial_cooldowns[cooled_address]
            return self._new_connection(target.reader, target.writer, target.tagged)
        if self._closed:
            raise AlreadyClosedError()
        raise (
            last_error
            if last_error is not None
            else NanocachedError("nanocached: no proxies registered with discovery")
        )

    async def _reconnect_via_new_proxy(self) -> Connection:
        """SDK proxy mode (issue #122) reconnect fallback, invoked by
        _open_node_connection when a redial to the currently pinned
        proxy itself fails ("first retry the same proxy... if that
        fails, re-fetch Q from discovery and pick another", issue #122
        spec — the "retry the same proxy" half is just the ordinary
        _redial attempt against self._single_address that got us here).
        Re-fetches the roster and dials one at random via
        _dial_one_proxy_randomly, reusing exactly the same fan-out and
        random-order failover as the initial connect. The proxy whose
        redial just failed is left out of the candidates unless it is the
        only one listed, as in the Go SDK: dialing it again would cost
        another refusal, or up to the connect deadline when its address
        is black-holed."""
        proxies = await self._fetch_proxy_list()
        if proxies is None:
            # No discovery address answered: nothing was sent, and a retry
            # once discovery (or the proxy) is back can succeed, so this is
            # a connection failure, as in the Go, Java, Rust and TypeScript
            # SDKs, not a claim that the roster is empty.
            raise ConnectFailedError(
                f"nanocached: proxy {self._single_address} is unreachable and no "
                "discovery server answered (proxy mode reconnect)"
            )
        if not proxies:
            raise NanocachedError(
                "nanocached: no proxies registered with discovery (proxy mode reconnect)"
            )
        others = [proxy for proxy in proxies if proxy.address != self._single_address]
        return await self._dial_one_proxy_randomly(others or proxies)

    async def _fetch_proxy_list(self) -> list[DiscoveredNode] | None:
        """Walks every configured discovery address (discovery HA),
        exactly like _fetch_node_list, returning the first non-empty proxy
        roster. A node-identifying address is skipped (closed) rather than
        erroring, and every failure is swallowed here: like
        _fetch_node_list, this reconnect-time fetch never raises for a
        failed address. Once close() has started it dials no further
        address and raises AlreadyClosedError. It
        returns ``[]`` when some discovery server answered but none listed
        a proxy, and ``None`` when no discovery server answered at all;
        the caller (_reconnect_via_new_proxy) raises "no proxies
        registered" for the first and a connection failure for the
        second. Each failed address is counted in
        stats().refresh_failures — once per fetch that produced no usable
        roster (every address failed, or none listed a proxy), the same
        counter _refresh_node_list uses, since both are "the node/proxy
        list this client routes with just went stale" (per the spec:
        reuse the SDK's existing counters rather than adding a
        proxy-only one)."""
        answered = False
        for index, (address_host, address_port) in self._addresses_from_last_answered():
            if self._closed:
                raise AlreadyClosedError()
            try:
                identified = await connect_and_identify_proxy(
                    address_host, address_port, self._auth_secret, self._ssl_context
                )
            except _SWALLOWABLE_ERRORS:
                continue
            if isinstance(identified, NodeTarget):
                identified.writer.close()
                continue
            if not identified:
                answered = True
                continue
            self._preferred_address = index
            return identified
        if self._closed:
            raise AlreadyClosedError()
        self._refresh_failures += 1
        return [] if answered else None

    # ── Public API ───────────────────────────────────────────────────

    @property
    def replication(self) -> int:
        """How many nodes hold each key (client-side replication) — 1 against a single node."""
        return self._replication if self._ring is not None else 1

    def stats(self) -> ClientStats:
        """Observability for failures this client swallows by design
        (client-side replication / fire-and-forget replica writes / read
        repair) — lets operators detect silently degrading
        replication or a stuck node-list refresh. A snapshot, not a live
        view; each count is monotonic for the lifetime of this client."""
        return ClientStats(
            replica_write_failures=self._replica_write_failures,
            read_repair_failures=self._read_repair_failures,
            refresh_failures=self._refresh_failures,
            transient_retries=self._transient_retries,
        )

    def _record_transient_retry(self) -> None:
        """Connection's on_transient_retry hook (issue #125): every
        connection this client creates (_new_connection) reports its own
        `R` responses here, regardless of which routing mode created it
        (single node, cluster member, proxy, hedge leg) — one shared
        counter, mirroring how replica_write_failures/read_repair_failures
        are already shared across their own call sites."""
        self._transient_retries += 1

    @property
    def closed(self) -> bool:
        return self._closed

    async def get_bytes(self, key: str | bytes) -> bytes | None:
        """The raw companion to get(): no UTF-8 decoding, so it never
        raises on a value that isn't valid UTF-8. Transparently
        decompresses when ``compress`` is enabled (value compression).
        With ``read_repair``, a clean miss probes the remaining owners
        before being accepted as final (read repair)."""
        return await self._get_bytes(b"", key)

    async def _get_bytes(self, namespace: bytes, key: str | bytes) -> bytes | None:
        """The namespace-carrying implementation behind get_bytes() and
        Namespace.get_bytes() (issue #105) — see namespace()'s docstring:
        the handle never duplicates this client's networking, it just
        calls in here with its own namespace instead of b""."""
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        await self._before_operation()
        started = time.monotonic()
        value, primary = await self._get_from_owners(namespace, key_bytes)
        if value is None and self._read_repair and self._ring is not None:
            value = await self._try_read_repair(
                namespace, key_bytes, primary, time.monotonic() - started
            )
        if value is None or not self._compress:
            return value
        return decompress_value(value)

    async def get_with_token(self, key: str | bytes) -> tuple[bytes, str] | None:
        """Like get_bytes(), but also returns a CAS token (issue #141):
        content_digest() of the *exact wire bytes* the server holds for
        this key — for a compress-enabled client, that's the
        marker-byte-prefixed compressed bytes (_compression.py), NOT the
        decompressed value this method's own return also carries,
        because the server never decompresses and so can never match a
        digest computed over bytes it never saw. Pass the token straight
        to replace()/delete_if_matches() to condition on this exact read.
        Returns ``None`` on a miss, matching get_bytes()'s own
        convention. See README.md's "Compare-and-set" section and
        docs/protocol.html "k / x"."""
        return await self._get_with_token(b"", key)

    async def _get_with_token(self, namespace: bytes, key: str | bytes) -> tuple[bytes, str] | None:
        """The namespace-carrying implementation behind get_with_token()
        and Namespace.get_with_token() (issue #141) — see _get_bytes(),
        whose raw-read-then-decompress shape this mirrors exactly (read
        repair included), except the digest is taken from the raw value
        *before* decompress_value() ever runs, per get_with_token()'s own
        docstring."""
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        await self._before_operation()
        started = time.monotonic()
        raw, primary = await self._get_from_owners(namespace, key_bytes)
        if raw is None and self._read_repair and self._ring is not None:
            raw = await self._try_read_repair(
                namespace, key_bytes, primary, time.monotonic() - started
            )
        if raw is None:
            return None
        token = content_digest(raw)
        return (decompress_value(raw) if self._compress else raw), token

    async def _try_read_repair(
        self,
        namespace: bytes,
        key: bytes,
        asked_first: str | None,
        primary_read_seconds: float = 0.0,
    ) -> bytes | None:
        """read repair: probes the remaining owners of ``key`` —
        every owner but ``asked_first``, the node the read that missed
        took for the primary (same as the Rust, Go, Java and
        .NET SDKs) — in rank order, for a value the normal read path
        already reported missing. The first owner that has it wins: its value is
        returned, and — unless that owner is the primary (a refresh during
        the read promoted it), and detached from the caller, which already has its
        value — that same value repairs the true primary in the
        background, with TTL _READ_REPAIR_TTL (the original TTL can't be
        recovered from a GET, and TTL 0 would permanently resurrect
        already-expired data), but only if, after waiting
        ``primary_read_seconds`` (the primary read that missed) clamped to
        _READ_REPAIR_RECHECK_MIN.._READ_REPAIR_RECHECK_MAX, the client is
        still open, the primary still misses and that owner still holds the
        same bytes. The write-back shares its admission check
        and its tracking set (_background_replica_writes) with
        fire_and_forget_replicas writes in _write() — one combined pool of
        at most _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES in flight, exactly
        as Go's backgroundReplicaSem and Rust's background_replica_permits
        are shared across both paths (issue #47 audit item 5) — so
        close() drains it too instead of leaving it dangling. Past the cap,
        or once close() has started (self._closed), the repair for this
        miss is simply skipped: it's opportunistic (a later miss repairs
        the key instead), and unlike a replica write there's no
        synchronous fallback available here. Every failure along the way
        is swallowed; only a failed repair *write-back* is counted in
        stats().read_repair_failures — a failed owner probe is silent,
        matching the counter's write-back semantics in the other five SDKs
        (issue #43). Nothing here may turn an already-accepted miss into
        an error — except a genuine programming error (anything outside
        _SWALLOWABLE_ERRORS), which still propagates."""
        names = self._owner_names(namespace, key)

        def probe(connection: Connection) -> Awaitable[bytes | None]:
            return connection.get(key, namespace)

        for name in names:
            if name == asked_first:
                continue
            try:
                value = await self._read_from_owner(name, probe)
            except _SWALLOWABLE_ERRORS:
                continue
            if value is None:
                continue

            if name != names[0]:
                primary = names[0]

                wait = _read_repair_recheck_wait(primary_read_seconds)

                async def repair(
                    primary: str = primary,
                    replica: str = name,
                    value: bytes = value,
                    wait: float = wait,
                ) -> None:
                    # Recheck before writing (see _READ_REPAIR_RECHECK_MIN):
                    # a delete racing this read removes the replica's copy
                    # about one round trip after the primary's, and a write
                    # racing it fills the primary. Either way nothing is
                    # written. A failed re-probe, or close() during the
                    # wait, skips the repair silently, as a failed owner
                    # probe does.
                    await asyncio.sleep(wait)
                    if self._closed:
                        return
                    try:
                        if await self._read_from_owner(primary, probe) is not None:
                            return
                        if await self._read_from_owner(replica, probe) != value:
                            return
                    except _SWALLOWABLE_ERRORS:
                        return
                    try:
                        connection = await self._member_connection(primary)
                        await connection.cas_set(
                            key, value, CAS_ABSENT, _READ_REPAIR_TTL, namespace, False
                        )
                    except _SWALLOWABLE_ERRORS as error:
                        # Swallowed by design — see the docstring.
                        self._read_repair_failures += 1
                        if isinstance(error, WrongNodeError):
                            await self._maybe_refresh(force=True)

                # Recheck self._closed here, immediately before
                # registering the task: close() sets it before draining
                # _background_replica_writes, so a get_bytes() call still
                # in flight when close() runs must not add a new entry
                # that drain has already (or is about to have) taken its
                # snapshot of — see close()'s own comment.
                if (
                    not self._closed
                    and len(self._background_replica_writes)
                    < _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES
                ):
                    task = asyncio.ensure_future(repair())
                    self._background_replica_writes.add(task)
                    task.add_done_callback(self._background_replica_writes.discard)
            return value
        return None

    async def get(self, key: str | bytes) -> str | None:
        """Strict UTF-8 decode of the stored value (bytes.decode()) — a
        value that is not valid UTF-8 raises UnicodeDecodeError rather than
        silently replacing it. Use get_bytes() for the raw bytes."""
        return await self._get(b"", key)

    async def _get(self, namespace: bytes, key: str | bytes) -> str | None:
        """The namespace-carrying implementation behind get() and
        Namespace.get() (issue #105) — see _get_bytes()."""
        value = await self._get_bytes(namespace, key)
        return value.decode() if value is not None else None

    async def set(self, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0) -> None:
        """``ttl_seconds`` is whole seconds; 0 (the default) means no
        expiry. Negative values are rejected eagerly, before any I/O.
        Transparently compresses values at or above
        ``compression_threshold`` when ``compress`` is enabled
        (value compression)."""
        await self._set(b"", key, value, ttl_seconds=ttl_seconds)

    async def _set(
        self, namespace: bytes, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0
    ) -> None:
        """The namespace-carrying implementation behind set() and
        Namespace.set() (issue #105) — see _get_bytes()."""
        _check_ttl_seconds(ttl_seconds)
        key_bytes, value_bytes = _to_bytes(key), _to_bytes(value, "value")
        # Validate the *original* value's size before compressing, matching
        # Rust's and Go's Set — an oversized value must be rejected outright,
        # not silently forwarded just because DEFLATE happens to shrink it
        # under the cap (issue #47 audit; Rust/Go's own bound is on the
        # pre-compression value for the same reason). Not re-checked after
        # compression: compress_value adds the one marker byte and never
        # grows a value by more than that, which the
        # _MAX_REQUEST_HEADER_BYTES allowance already covers — a re-check
        # would refuse a value exactly at the cap that Go sends.
        _check_key_and_value(key_bytes, value_bytes, namespace)
        if self._compress:
            value_bytes = compress_value(value_bytes, self._compression_threshold)
        await self._before_operation()
        with self._write_call(namespace, [key_bytes]) as call:
            await self._with_wrong_node_retry(
                lambda: self._write(
                    namespace,
                    key_bytes,
                    lambda connection, admit: connection.set(
                        key_bytes, value_bytes, ttl_seconds, namespace, admit
                    ),
                    call,
                ),
                call=call,
            )

    async def delete(self, key: str | bytes) -> bool:
        """Returns whether the key existed before this call.

        In a cluster the primary is sent the delete alone and the other
        owners only once it has answered, as for a ``0``-TTL touch (issue
        #934): a primary that is unreachable or answers wrong-node has
        deleted no replica's copy when the call is rerouted, so the reroute
        still finds the key. Those replica deletes run after the primary's
        answer, outside the pipelined-order guarantee, like the retry
        paths. A primary still unreachable after the retry raises, but
        only once the other owners have been sent the delete."""
        return await self._delete(b"", key)

    async def _delete(self, namespace: bytes, key: str | bytes) -> bool:
        """The namespace-carrying implementation behind delete() and
        Namespace.delete() (issue #105) — see _get_bytes()."""
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        await self._before_operation()

        def op(connection: Connection, admit: Admit) -> Awaitable[bool]:
            return connection.delete(key_bytes, namespace, admit)

        with self._write_call(namespace, [key_bytes]) as call:
            try:
                return await self._with_wrong_node_retry(
                    lambda: self._write(namespace, key_bytes, op, call, primary_first=True),
                    call=call,
                )
            except (ConnectionError, OSError):
                # The primary stayed unreachable through the retry (dead, but
                # still listed until discovery's liveness timeout), so no
                # replica was sent the delete, and a read falling back to one
                # would return the deleted value. A delete is safe to apply at
                # any time, so the other owners are sent it before the error
                # is raised; the caller still gets the error, since whether
                # the key existed is the primary's answer. The legs run
                # concurrently and are awaited even with
                # fire_and_forget_replicas, so a read after the error sees them.
                # A `W` answer is not caught here and keeps its own path.
                await self._send_to_other_owners_after_lost_primary(namespace, key_bytes, op, call)
                raise

    async def _send_to_other_owners_after_lost_primary(
        self,
        namespace: bytes,
        key: bytes,
        op: _ReplicaOp,
        call: WriteCall,
    ) -> None:
        """The other owners' legs of a primary-first write (a delete, or a
        ``0``-TTL touch) whose primary leg finally failed with a connection
        error: sent to every owner on the ring in force now but the node
        the last attempt was sent to, skipped by name (a refresh may have
        dropped it, and the new primary is then an owner that must be sent
        it too), concurrently, and awaited even with fire_and_forget_replicas,
        so a read after the caller's error sees them. A failed leg counts
        in stats().replica_write_failures. Nothing to do against a single
        node or a proxy."""
        if self._ring is None or self._closed:
            return
        call.settle(True)
        owners = self._owner_names(namespace, key)
        others = [name for name in owners if name != call.primary]
        fan = _ReplicaFanout(namespace, key, op, owners, call, True)
        if call.primary is not None:
            fan.sent.add(call.primary)
        tasks = self._dispatch_replica_writes(others, op, fan, synchronous=True)
        self._warn_unexpected(await self._replica_outcomes(tasks))
        await self._finish_replica_writes(fan, True)

    # ── Touch (issue #825) ─────────────────────────────────────────────

    async def touch(self, key: str | bytes, ttl_seconds: int | None) -> bool:
        """Replaces the TTL of an existing entry in place, without
        rewriting its value (issue #825). Returns whether the key existed:
        ``False`` for a missing or expired key, which a touch never
        creates. ``ttl_seconds`` is counted from the moment the node
        receives the request and has **no default**: ``None`` removes the
        TTL (the entry never expires), and ``0`` expires the entry at once
        — the opposite of set(), where 0 means no expiry. Negative values
        are rejected before any I/O.

        Unlike incr/CAS a touch is idempotent, so a request whose reply was
        lost is retried like get/set/delete are, never raised as
        ConnectionLostError — with one exception (issue #901): a ``0`` TTL
        expires the entry, so a resend after the node already applied it
        would answer ``False`` for a key that existed. That call is
        retried only when its request was never sent, and a reply lost
        after the send raises ConnectionLostError, as incr does. In a
        cluster it goes to every owner, like a set, and the primary's
        answer is returned; a ``0`` TTL goes to the primary first and to
        the other owners only once it has answered (issue #934), so a
        primary that is unreachable or answers wrong-node has touched no
        replica when the call is rerouted. Those replica touches run after
        the primary's answer, outside the pipelined-order guarantee, like
        the retry paths. A ``0`` TTL whose primary reply was lost after the
        send raises ConnectionLostError, but only once the other owners
        have been sent the touch. A primary still unreachable after the
        retry was never sent it, so no other owner is touched either and
        the error is a not-sent one: a resend once discovery has dropped
        the primary still finds the key. Raises ServerTooOldError against
        a node that predates the command."""
        return await self._touch(b"", key, ttl_seconds)

    async def _touch(self, namespace: bytes, key: str | bytes, ttl_seconds: int | None) -> bool:
        """The namespace-carrying implementation behind touch() and
        Namespace.touch() — see _get_bytes()."""
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        _check_touch_ttl(ttl_seconds)
        await self._before_touch(ttl_seconds)

        def replica_op(connection: Connection, admit: Admit) -> Awaitable[bool]:
            return connection.touch(key_bytes, ttl_seconds, namespace, admit)

        def op(connection: Connection, admit: Admit) -> Awaitable[bool]:
            return connection.touch(key_bytes, ttl_seconds, namespace, admit, ttl_seconds == 0)

        with self._write_call(namespace, [key_bytes], writes=ttl_seconds == 0) as call:
            try:
                return await self._with_wrong_node_retry(
                    lambda: self._write(
                        namespace,
                        key_bytes,
                        op,
                        call,
                        replica_op=replica_op,
                        primary_first=ttl_seconds == 0,
                    ),
                    replay_safe=ttl_seconds != 0,
                )
            except (NanocachedError, ConnectionError, OSError) as error:
                if _rejected_by_server(error):
                    raise ServerTooOldError() from error
                await self._expire_other_owners_after_lost_primary(
                    namespace, key_bytes, ttl_seconds, error, call
                )
                raise

    async def get_and_touch_bytes(self, key: str | bytes, ttl_seconds: int | None) -> bytes | None:
        """The raw companion to get_and_touch(): no UTF-8 decoding.
        Transparently decompresses when ``compress`` is enabled."""
        return await self._get_and_touch_bytes(b"", key, ttl_seconds)

    async def get_and_touch(self, key: str | bytes, ttl_seconds: int | None) -> str | None:
        """Reads a value and replaces its TTL in one step (issue #825):
        ``None`` on a miss, which creates nothing. See touch() for
        ``ttl_seconds`` (no default; ``None`` removes the TTL, ``0``
        expires the entry at once). Strict UTF-8 decode like get().

        A write-ish read: it goes to the key's primary like a write (one
        refresh and retry on a wrong-node answer or a connection failure,
        no hedging, no fallback to a replica on a miss) and the other
        owners are sent the plain touch, so a replica is never the only
        owner touched. It counts as a read on the primary, which makes the
        entry the most recently used.

        With ``ttl_seconds == 0`` a reply lost after the request was sent
        raises ConnectionLostError instead of being resent (issue #901):
        the node may have expired the entry and consumed its value, and a
        resend would report a miss. With a ``0`` TTL the other owners are
        touched only after the primary has answered (issue #934), so the
        reroute of a primary that failed or answered wrong-node still
        finds the value; see touch()."""
        return await self._get_and_touch(b"", key, ttl_seconds)

    async def _get_and_touch(
        self, namespace: bytes, key: str | bytes, ttl_seconds: int | None
    ) -> str | None:
        value = await self._get_and_touch_bytes(namespace, key, ttl_seconds)
        return value.decode() if value is not None else None

    async def _get_and_touch_bytes(
        self, namespace: bytes, key: str | bytes, ttl_seconds: int | None
    ) -> bytes | None:
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        _check_touch_ttl(ttl_seconds)
        await self._before_touch(ttl_seconds)
        with self._write_call(namespace, [key_bytes], writes=ttl_seconds == 0) as call:
            try:
                value = await self._with_wrong_node_retry(
                    lambda: self._write(
                        namespace,
                        key_bytes,
                        lambda connection, admit: connection.get_and_touch(
                            key_bytes, ttl_seconds, namespace, admit, ttl_seconds == 0
                        ),
                        replica_op=lambda connection, admit: connection.touch(
                            key_bytes, ttl_seconds, namespace, admit
                        ),
                        primary_first=ttl_seconds == 0,
                        call=call,
                    ),
                    replay_safe=ttl_seconds != 0,
                )
            except (NanocachedError, ConnectionError, OSError) as error:
                if _rejected_by_server(error):
                    raise ServerTooOldError() from error
                await self._expire_other_owners_after_lost_primary(
                    namespace, key_bytes, ttl_seconds, error, call
                )
                raise
        if value is None or not self._compress:
            return value
        return decompress_value(value)

    async def _expire_other_owners_after_lost_primary(
        self,
        namespace: bytes,
        key: bytes,
        ttl_seconds: int | None,
        error: BaseException,
        call: WriteCall,
    ) -> None:
        """A ``0``-TTL touch sends the other owners theirs only once the
        primary has answered (issue #934). When the primary's reply is
        lost after the send instead (ConnectionLostError, which is not
        resent), the primary may have expired the key, and no other owner
        would ever be sent the touch: a read falling back to a replica
        would return the value the caller expired, and the replica would
        be promoted with it. They are sent the plain ``t ... 0`` before
        the error is raised (issue #2055), as a delete does.

        A primary leg that was never sent (the primary is dead but still
        listed, so the retry's dial failed too) leaves them alone (issue
        #2135): nothing was expired, the caller gets a not-sent error that
        invites a resend, and that resend, once discovery has dropped the
        primary, must still find the value on the replica. A ``W``
        (WrongNodeError) or an ``En`` leaves them alone too."""
        if ttl_seconds != 0 or not isinstance(error, ConnectionLostError):
            return

        def op(connection: Connection, admit: Admit) -> Awaitable[bool]:
            return connection.touch(key, 0, namespace, admit)

        await self._send_to_other_owners_after_lost_primary(namespace, key, op, call)

    # ── Batched get and set (issues #128/#150/#151) ────────────────────
    #
    # get_many/get_many_bytes/set_many exist because a caller with N keys
    # otherwise pays N round trips — one m/o sub-frame per involved node
    # replaces that with one, transparently chunked into more than one
    # sub-frame when a batch exceeds _MAX_BATCH_KEYS or would sum past
    # _MAX_REQUEST_BYTES (issue #222; see _batch_chunk_bounds). A batch
    # never fails as a whole: every key's outcome (hit/miss/stored/
    # wrong-node) is independent (docs/protocol.html "m / o — batched
    # get and set").
    # Both str and bytes keys are accepted, matching every other method
    # on this client — the returned dict is keyed by whichever original
    # object the caller passed (a bytearray or memoryview by a bytes copy
    # of it, issue #1888), indexed by position rather than by
    # encoded bytes, so a batch may freely mix the two. A key given more
    # than once (the same str twice, or "a" and b"a", which encode
    # identically) is read once and the result is keyed under every
    # spelling the caller used ("a" and b"a" both find it): a
    # batched read is a set query, which is what the other five SDKs
    # do, and sending every copy to the node would also retain one
    # reply per copy — 20,000 copies of one key naming a large value is
    # 50 frames and hundreds of MB of replies for 60 KB of request.

    def _dedupe_batch_keys(
        self, keys: Sequence[str | bytes], namespace: bytes
    ) -> tuple[list[tuple[str | bytes, ...]], list[bytes]]:
        # Each entry of the first list holds every distinct spelling the
        # caller used for that key (one, or two for "a" and b"a"), so the
        # result is keyed under each of them: a lookup by either the str
        # or the bytes form the caller passed finds the value.
        originals: list[tuple[str | bytes, ...]] = []
        key_bytes_list: list[bytes] = []
        seen: dict[bytes, int] = {}
        for key in keys:
            key_bytes = _to_bytes(key)
            _check_key(key_bytes, namespace)
            # Issue #1888: _to_bytes accepts a bytearray or memoryview
            # key, as every single-key call does, but neither a bytearray
            # nor a writable memoryview can be a dict key, and keying by
            # the caller's object failed only after the round trip —
            # after touch_many/get_many_and_touch had already applied the
            # TTL. Such a key is spelled by its immutable bytes copy
            # instead; that copy compares and hashes equal to a read-only
            # memoryview of the same bytes, so a lookup by one still finds
            # the value.
            original: str | bytes = key if isinstance(key, (str, bytes)) else key_bytes
            idx = seen.get(key_bytes)
            if idx is not None:
                if original not in originals[idx]:
                    originals[idx] += (original,)
                continue
            seen[key_bytes] = len(originals)
            originals.append((original,))
            key_bytes_list.append(key_bytes)
        return originals, key_bytes_list

    def _maybe_decompress(self, value: bytes) -> bytes:
        return decompress_value(value) if self._compress else value

    def _decompress_for_batch(self, value: bytes, budget: list[int]) -> bytes:
        """Decompresses one hit value for a get_many batch and charges its
        size against the response's cumulative budget (pass-7 audit).
        decompress_value already caps a single value; this bounds the whole
        response so a batch of highly-compressible values can't amplify that
        per-value cap into gigabytes of allocation. ``budget`` is a
        one-element list used as a shared mutable counter across the two
        cluster passes and every concurrent owner group (decompression here
        is synchronous, so the asyncio event loop never interleaves it).
        The budget only applies when compression is actually enabled — with
        it off, _maybe_decompress() is a no-op and the per-response read
        size already bounds this path on its own, so charging it here would
        just be an undocumented total-batch cap on uncompressed batches."""
        out = self._maybe_decompress(value)
        if self._compress:
            # Charge the current entry before checking so the entry that
            # actually crosses the cap is caught (and excluded) rather than
            # slipping through — this matters most when it is the last hit
            # in the response, where a check-before-charge order would
            # never trip at all.
            budget[0] += len(out)
            if budget[0] > _MAX_MULTIGET_DECOMPRESSED_BYTES:
                raise DecompressionError(
                    "cumulative decompressed size of this get_many response exceeds the "
                    "maximum — possible decompression bomb across the batch"
                )
        return out

    def _decompress_touched_or_leave_out(
        self, value: bytes, budget: _TouchedDecompressionBudget
    ) -> bytes | None:
        if not self._compress:
            return value
        if budget.inflated >= _MAX_GET_MANY_AND_TOUCH_INFLATED_BYTES:
            return None
        try:
            out = decompress_value(value)
        except DecompressionError as failure:
            budget.inflated += inflated_before_failing(failure)
            return None
        budget.inflated += len(out)
        if budget.returned + len(out) > _MAX_MULTIGET_DECOMPRESSED_BYTES:
            return None
        budget.returned += len(out)
        return out

    async def get_many_bytes(self, keys: Sequence[str | bytes]) -> dict[str | bytes, bytes]:
        """The raw companion to get_many(): no UTF-8 decoding. See
        get_many()'s docstring for the batch contract."""
        return await self._get_many_bytes(b"", keys)

    async def get_many(self, keys: Sequence[str | bytes]) -> dict[str | bytes, str]:
        """Batched get (issues #128/#150/#151): one round trip per
        involved node instead of one per key. ``keys`` must be
        non-empty. A miss is simply absent from the returned dict, the
        same "a miss is not an error" contract get() itself has.

        A batch never fails as a whole, and it survives an unreachable
        owner the way a single get() does: a key whose owner cannot be
        reached at the connection level (a dead node, a certificate this
        client cannot verify) is read from its next owner in rank order
        (see _multi_get_pass()), so with replication the batch still
        resolves. If some keys are still wrong-node after one bounded
        refresh-and-retry (the same policy get()'s own
        _with_wrong_node_retry applies, generalized to a per-key roster
        instead of an all-or-nothing retry), this raises
        PartialWrongNodeError — a WrongNodeError subclass — whose
        ``partial_values`` holds every key that DID resolve, rather than
        discarding a mostly-successful batch over a handful of stale
        placements. If some keys' every owner was unreachable, this
        raises PartialConnectionLostError (its ``partial_values`` the
        keys that did resolve, its ``__cause__`` the last connection
        error), or the bare connection error when nothing resolved — a
        connection loss is never reported as a wrong-node answer. In
        single-node/proxy mode a ``W`` propagates immediately, with no
        refresh-and-retry (there is no ring to refresh against), but as
        the same PartialWrongNodeError carrying the keys that did resolve.

        Larger batches are transparently split into more than one ``m``
        sub-frame per owner, bounded by both _MAX_BATCH_KEYS and
        _MAX_REQUEST_BYTES (issue #222) — callers never need to think
        about this, except for one failure mode: in single-node/proxy
        mode (no ring to retry against), a connection failure on one of
        those sub-frames after an earlier one already succeeded raises
        PartialConnectionLostError instead of a bare connection error,
        so a mostly-successful batch's hits aren't silently discarded
        behind one late chunk's connection loss (issue #411) — its
        ``partial_values`` holds every key the earlier chunk(s) DID
        resolve, and its ``__cause__`` is the original connection
        error. A failure on the very first sub-frame has nothing yet to
        attach, so it still raises that original exception unwrapped.
        Hedged reads and read repair do not apply to batches: hedging's
        miss sentinel and read repair both assume a single value, not a
        partial-hit roster (Go's and TypeScript's ports made the same
        call)."""
        return await self._get_many(b"", keys)

    async def _get_many_bytes(
        self, namespace: bytes, keys: Sequence[str | bytes]
    ) -> dict[str | bytes, bytes]:
        """The namespace-carrying implementation behind get_many_bytes()
        and Namespace.get_many_bytes() — see _get_bytes()."""
        if not keys:
            raise ValueError("nanocached: get_many/get_many_bytes requires at least one key")
        originals, key_bytes_list = self._dedupe_batch_keys(keys, namespace)
        await self._before_operation()

        # Cumulative decompressed bytes across this whole response — see
        # _decompress_for_batch. A shared one-element list so the bound
        # spans both cluster passes, not one pass.
        budget = [0]

        if self._ring is None:
            entries, error, failed_at = await self._multi_get_chunked(
                self._single_connection, namespace, key_bytes_list
            )
            values: dict[str | bytes, bytes] = {}
            for original, entry in zip(originals, entries, strict=False):
                if isinstance(entry, bytes):
                    value = self._decompress_for_batch(entry, budget)
                    for spelling in original:
                        values[spelling] = value
            if error is not None:
                # issue #411: single-node/proxy mode never retries a
                # chunk failure (no ring to refresh against — see
                # _with_wrong_node_retry's own docstring), so a
                # connection failure on chunk N>1 would otherwise
                # silently discard every hit an earlier, already-
                # succeeded chunk found. failed_at > 0 means at least
                # one prior chunk completed; failed_at == 0 means the
                # very first chunk failed outright, with nothing yet to
                # attach, so the original exception still propagates
                # unwrapped exactly as before this fix.
                if failed_at > 0:
                    raise PartialConnectionLostError(
                        values,
                        f"nanocached: get_many/get_many_bytes lost its connection after "
                        f"{failed_at} of {len(key_bytes_list)} keys had already resolved: {error}",
                    ) from error
                raise error
            if any(entry is WRONG_NODE for entry in entries):
                # As in a cluster, the keys that did resolve are attached:
                # there is no ring to refresh against here, but the values
                # are already in hand and dropping them helps nobody.
                raise PartialWrongNodeError(values)
            return values

        values = {}
        wrong_node, unreachable, last_error = await self._multi_get_pass(
            namespace, originals, key_bytes_list, values, None, False, budget
        )
        if wrong_node or unreachable:
            # One bounded refresh-and-retry, as before, over everything
            # still unresolved: a `W` is stale routing the refresh fixes;
            # a key whose every owner was unreachable gets one more walk
            # of its (possibly re-ranked) owners, which is what the old
            # same-primary retry amounted to for it.
            await self._maybe_refresh(force=True)
            wrong_node, unreachable, error = await self._multi_get_pass(
                namespace,
                originals,
                key_bytes_list,
                values,
                wrong_node + unreachable,
                True,
                budget,
            )
            last_error = error or last_error
        if wrong_node:
            raise PartialWrongNodeError(values)
        if unreachable:
            # Nothing answered `W` for these keys: every owner of each
            # was unreachable, on both passes. That is a connection
            # loss, reported the way the single-node path reports a
            # mid-batch one — with whatever did resolve attached — or
            # as the bare connection error when nothing resolved,
            # exactly as _read() raises for a single key.
            assert last_error is not None
            if values:
                raise PartialConnectionLostError(
                    values,
                    f"nanocached: get_many/get_many_bytes could not reach any owner of "
                    f"{len(unreachable)} of {len(key_bytes_list)} keys: {last_error}",
                ) from last_error
            raise last_error
        return values

    async def _get_many(
        self, namespace: bytes, keys: Sequence[str | bytes]
    ) -> dict[str | bytes, str]:
        """The namespace-carrying implementation behind get_many() and
        Namespace.get_many() — see _get()."""
        return await self._decode_batch(self._get_many_bytes(namespace, keys))

    async def _decode_batch(
        self, fetch: Awaitable[dict[str | bytes, bytes]], *, lenient: bool = False
    ) -> dict[str | bytes, str]:
        """Awaits a batched read's raw result and decodes its values, the
        way get_many() and get_many_and_touch() both do. ``lenient``
        leaves a value that is not valid UTF-8 out of the success path's
        result too, instead of raising — get_many_and_touch() with
        ``ttl_seconds == 0`` (issue #1945), whose hits are already
        consumed, so an error would lose every one of them."""
        try:
            raw = await fetch
        except (
            PartialWrongNodeError,
            PartialConnectionLostError,
            PartialServerTooOldError,
        ) as error:
            # Defensive decode (issue #412, revised by issue #488): a
            # stored value need not be valid UTF-8 even when this is
            # get_many() rather than get_many_bytes() (nothing on the
            # write side enforces that) — a plain .decode() raising
            # UnicodeDecodeError here would replace the exception this
            # except block exists to enrich and re-raise with an
            # unrelated decode error, masking the wrong-node/partial-
            # failure information callers need. Decoding is strict, the
            # same as the success path's, but a value that fails it is
            # left out of partial_values rather than handed back with
            # replacement characters — a cache must never return a value
            # it did not store. The exact bytes are still available via
            # get_many_bytes() to any caller who needs them.
            decoded: dict[str | bytes, str] = {}
            for key, value in error.partial_values.items():
                try:
                    decoded[key] = value.decode()
                except UnicodeDecodeError:
                    continue
            error.partial_values = decoded
            raise
        if lenient:
            out: dict[str | bytes, str] = {}
            for key, value in raw.items():
                try:
                    out[key] = value.decode()
                except UnicodeDecodeError:
                    continue
            return out
        return {key: value.decode() for key, value in raw.items()}

    async def _multi_get_chunked(
        self,
        connection_getter: Callable[[], Awaitable[Connection]],
        namespace: bytes,
        keys: list[bytes],
        *,
        resend: bool = False,
    ) -> tuple[list[bytes | object | None], BaseException | None, int]:
        """Issues one or more ``m`` sub-frames for ``keys`` — already
        grouped to one owner (or the single/proxy target) by the caller
        — splitting into chunks bounded by both _MAX_BATCH_KEYS and
        _MAX_REQUEST_BYTES (issue #222; see _batch_chunk_bounds) so
        neither a chunk's key count nor its cumulative wire bytes can
        make the reply header (or the request itself) grow unbounded.
        ``connection_getter`` is a zero-arg async callable returning the
        Connection to use, called fresh per chunk, so a mid-batch
        reconnect is handled the same way a single-key get/set is.
        Always returns len(keys) entries: a chunk that fails outright (a
        connection-level failure, not a per-key ``W``) leaves the
        remaining keys' entries at the zero value (None — a clean miss)
        and that chunk's error is returned alongside — the caller treats
        that gap as "still needs a retry", exactly like a per-key
        WrongNode.

        The third element, ``failed_at`` (issue #411), is the index at
        which the failing chunk *began* — 0 when the very first chunk
        failed outright (nothing earlier to have succeeded), or
        len(keys) when every chunk succeeded (error is None then). A
        caller that wants to tell "some earlier chunk already succeeded,
        so entries[:failed_at] is real partial data worth keeping" apart
        from "the first chunk itself failed, so there's nothing to
        attach" checks ``failed_at > 0``.

        With ``resend`` (a cluster owner, issue #2185) a chunk that fails
        with a lost connection is resent once on a new connection to the
        same owner first, as _read_from_owner does for one key and Go's
        multiGetChunked does per chunk."""
        entries: list[bytes | object | None] = [None] * len(keys)
        bounds = _batch_chunk_bounds(namespace, [len(key) for key in keys], None)
        for start, end in bounds:
            chunk = keys[start:end]

            def multi_get(
                connection: Connection, chunk: list[bytes] = chunk
            ) -> Awaitable[Sequence[bytes | object | None]]:
                return connection.multi_get(chunk, namespace)

            try:
                if resend:
                    chunk_entries = await self._reconnecting(connection_getter, multi_get)
                else:
                    chunk_entries = await multi_get(await connection_getter())
            except _SWALLOWABLE_ERRORS as error:
                return entries, error, start
            entries[start:end] = chunk_entries
        return entries, None, len(keys)

    async def _multi_get_pass(
        self,
        namespace: bytes,
        originals: list[tuple[str | bytes, ...]],
        key_bytes_list: list[bytes],
        values: dict[str | bytes, bytes],
        retry_indices: list[int] | None,
        after_refresh: bool,
        budget: list[int],
    ) -> tuple[list[int], list[int], BaseException | None]:
        """Runs one pass of get_many_bytes' cluster routing, with the
        same owner fallback a single get() has. The given indices (every
        key on the initial pass, or just the keys a previous pass left
        unresolved) are grouped by their primary owner and one (possibly
        chunked) ``m`` exchange is dispatched per owner concurrently.
        Hits are spliced into ``values``. A key whose owner answered a
        per-key ``W`` is done for this pass: that is stale routing, and
        the caller's refresh is the answer, exactly as _read() raises
        WrongNodeError rather than trying the next owner. In the pass
        after the refresh (``after_refresh``) it moves on to its next
        owner instead, as in _read(), and ends the pass on a ``W`` only
        once no owner answered. A key whose owner group failed at the connection level — a dead or
        unreachable node, a certificate the client cannot verify, a
        possibly idle-closed connection; indistinguishable, the stance
        _read() takes — is sent to its *next* owner in rank order (once
        _multi_get_chunked's one resend to the same owner has failed too), the
        same walk _read() does for one key, until an owner answers or
        the key has run out of owners. The owners that failed are
        remembered by name, not by rank: a refresh during the pass can
        change a key's owners. On a chunked group only the keys
        from the failing chunk onward move on (issue #411 / #485; the
        hits earlier chunks returned are kept).

        Returns the indices that ended the pass on a ``W``, the indices
        whose every owner was unreachable, and the last connection-level
        error seen (None when there was none). Keys with no owners at
        all (an empty ring view) count as ``W``: a refresh may populate
        it."""
        pending = list(retry_indices) if retry_indices is not None else list(range(len(originals)))
        failed: dict[int, set[str]] = {}
        refused: set[int] = set()
        wrong_node: list[int] = []
        unreachable: list[int] = []
        last_error: BaseException | None = None

        async def run_group(
            owner: str, group_indices: list[int]
        ) -> tuple[str, list[int], list[bytes | object | None], BaseException | None, int]:
            group_keys = [key_bytes_list[idx] for idx in group_indices]
            entries, error, failed_at = await self._multi_get_chunked(
                lambda: self._member_connection(owner), namespace, group_keys, resend=True
            )
            return owner, group_indices, entries, error, failed_at

        while pending:
            groups: dict[str, list[int]] = {}
            for idx in pending:
                owners = self._owner_names(namespace, key_bytes_list[idx])
                tried = failed.get(idx, ())
                owner = next((name for name in owners if name not in tried), None)
                if not owners or (owner is None and idx in refused):
                    wrong_node.append(idx)
                elif owner is None:
                    unreachable.append(idx)
                else:
                    groups.setdefault(owner, []).append(idx)
            pending = []
            results = await asyncio.gather(
                *(run_group(owner, idxs) for owner, idxs in groups.items())
            )
            for owner, group_indices, entries, error, failed_at in results:
                resolved = len(group_indices) if error is None else failed_at
                for idx, entry in zip(group_indices[:resolved], entries[:resolved], strict=False):
                    if entry is WRONG_NODE and after_refresh:
                        refused.add(idx)
                        failed.setdefault(idx, set()).add(owner)
                        pending.append(idx)
                    elif entry is WRONG_NODE:
                        wrong_node.append(idx)
                    elif isinstance(entry, bytes):
                        value = self._decompress_for_batch(entry, budget)
                        for spelling in originals[idx]:
                            values[spelling] = value
                if error is not None:
                    last_error = error
                    if isinstance(error, AlreadyClosedError):
                        refused.difference_update(group_indices[resolved:])
                    for idx in group_indices[resolved:]:
                        failed.setdefault(idx, set()).add(owner)
                        pending.append(idx)
        return wrong_node, unreachable, last_error

    async def set_many(self, values: Mapping[_Key, str | bytes], *, ttl_seconds: int = 0) -> None:
        """Batched set (issues #128/#150/#151): one round trip per
        involved node instead of one per key. ``ttl_seconds`` is shared
        by the whole batch, not per key (one real caller of a batched
        set — Django's set_many, cache-manager's mset — already passes
        one TTL per call); 0 (the default) means no expiry. ``values``
        must be non-empty. Transparently compresses values at or above
        ``compression_threshold`` when ``compress`` is enabled, exactly
        like set().

        Within one batch, the same node can be a key's primary and
        another key's replica at once — it receives exactly one ``o``
        sub-frame either way, and only its answer for the keys it is
        primary for decides that key's outcome; a replica-held key's
        failure or ``W`` is logged-and-swallowed into
        stats().replica_write_failures, exactly like set()'s own replica
        legs. A batch never fails as a whole: if some keys' primaries
        are still wrong-node after one bounded refresh-and-retry, this
        raises a plain WrongNodeError — every other key in the batch was
        still stored (there is nothing partial worth attaching, unlike
        get_many/get_many_bytes, since a write has no value to return).
        In single-node/proxy mode a ``W`` propagates immediately, exactly
        as set()'s own single-mode behavior does.

        Larger batches are transparently split into more than one ``o``
        sub-frame per node, bounded by both _MAX_BATCH_KEYS and
        _MAX_REQUEST_BYTES (issue #222) — with one exception to the
        "nothing partial worth attaching" rule above: in single-node/
        proxy mode, a connection failure on one of those sub-frames
        after an earlier one already stored its keys raises
        PartialSetConnectionLostError instead of a bare connection
        error (issue #411) — unlike a wrong-node retry exhausting, there
        genuinely is something to report here, which keys were already
        confirmed stored. Its ``partial_keys`` holds those keys, and its
        ``__cause__`` is the original connection error. A failure on the
        very first sub-frame has nothing yet to attach, so it still
        raises that original exception unwrapped. In cluster mode the
        same exception reports a key whose primary could not be reached
        at the connection level on both passes (no `W` was ever
        received): ``partial_keys`` holds the keys whose primary did
        store them, and WrongNodeError is reserved for a primary that
        actually answered `W`."""
        await self._set_many(b"", values, ttl_seconds=ttl_seconds)

    async def _set_many(
        self, namespace: bytes, values: Mapping[_Key, str | bytes], *, ttl_seconds: int = 0
    ) -> None:
        """The namespace-carrying implementation behind set_many() and
        Namespace.set_many() — see _set()."""
        if not values:
            raise ValueError("nanocached: set_many requires at least one key")
        _check_ttl_seconds(ttl_seconds)

        originals: list[str | bytes] = []
        key_bytes_list: list[bytes] = []
        value_bytes_list: list[bytes] = []
        seen: dict[bytes, str | bytes] = {}
        for original, value in values.items():
            key_bytes, value_bytes = _to_bytes(original), _to_bytes(value, "value")
            # See _set()'s own comment: validated before compressing only.
            _check_key_and_value(key_bytes, value_bytes, namespace)
            if self._compress:
                value_bytes = compress_value(value_bytes, self._compression_threshold)
            if key_bytes in seen:
                raise ValueError(
                    f"nanocached: duplicate key after encoding: {original!r} and "
                    f"{seen[key_bytes]!r} both encode to {key_bytes!r}"
                )
            seen[key_bytes] = original
            originals.append(original)
            key_bytes_list.append(key_bytes)
            value_bytes_list.append(value_bytes)
        await self._before_operation()

        if self._ring is None:
            entries, error, failed_at, _sent_end = await self._multi_set_chunked(
                self._single_connection, namespace, key_bytes_list, value_bytes_list, ttl_seconds
            )
            if error is not None:
                # issue #411: single-node/proxy mode never retries a
                # chunk failure (see the matching comment in
                # _get_many_bytes above) — without this, a connection
                # failure on chunk N>1 would silently discard which keys
                # an earlier, already-succeeded chunk actually stored.
                # failed_at == 0 means the very first chunk failed
                # outright, with nothing stored yet to attach, so the
                # original exception still propagates unwrapped exactly
                # as before this fix.
                if failed_at > 0:
                    stored = {
                        original
                        for original, entry in zip(originals, entries, strict=False)
                        if entry is True
                    }
                    raise PartialSetConnectionLostError(
                        stored,
                        f"nanocached: set_many lost its connection after {failed_at} of "
                        f"{len(key_bytes_list)} keys had already been stored: {error}",
                    ) from error
                raise error
            if any(entry is WRONG_NODE for entry in entries):
                raise WrongNodeError()
            return

        # Which owners acknowledged which key, shared across both passes
        # so the retry sends only the legs that failed: before this, a
        # key whose primary leg failed was re-sent to every owner
        # including the replica that had already stored it — duplicate
        # traffic, and a chance to re-apply an older value over a newer
        # concurrent write. get_many keeps its completed chunks the same
        # way.
        tracker = _MultiSetTracker()
        with self._write_call(namespace, key_bytes_list) as call:
            try:
                await self._set_many_passes(
                    namespace,
                    key_bytes_list,
                    value_bytes_list,
                    ttl_seconds,
                    originals,
                    tracker,
                    call,
                )
            except asyncio.CancelledError:
                tracker.cancelled = True
                tracker.passes_done.set()
                raise
            except BaseException as error:
                if isinstance(error, _SWALLOWABLE_ERRORS):
                    call.settle_keys(tracker.written, key_bytes_list)
                else:
                    call.settle(True)
                tracker.passes_done.set()
                await self._follow_up_set_many(
                    namespace, key_bytes_list, value_bytes_list, ttl_seconds, tracker, call
                )
                raise
            call.settle_keys(tracker.written, key_bytes_list)
            tracker.passes_done.set()
            await self._follow_up_set_many(
                namespace, key_bytes_list, value_bytes_list, ttl_seconds, tracker, call
            )

    async def _follow_up_set_many(
        self,
        namespace: bytes,
        key_bytes_list: list[bytes],
        value_bytes_list: list[bytes],
        ttl_seconds: int,
        tracker: _MultiSetTracker,
        call: WriteCall,
    ) -> None:
        """Issue #2308: once both passes are over, the keys an awaited
        replica leg refused go to the owners the refreshed list adds,
        before set_many returns or raises."""
        refused = tracker.followed_up(tracker.replica_refused)
        if refused:
            await self._send_set_keys_to_added_owners(
                namespace,
                refused,
                key_bytes_list,
                value_bytes_list,
                ttl_seconds,
                tracker.sent,
                call,
            )

    async def _set_many_passes(
        self,
        namespace: bytes,
        key_bytes_list: list[bytes],
        value_bytes_list: list[bytes],
        ttl_seconds: int,
        originals: list[str | bytes],
        tracker: _MultiSetTracker,
        call: WriteCall,
    ) -> None:
        """The two passes of a cluster set_many and the error for what is
        still unresolved after them."""
        retry = await self._multi_set_pass(
            namespace, key_bytes_list, value_bytes_list, ttl_seconds, None, tracker, call
        )
        if not retry:
            return
        await self._maybe_refresh(force=True)
        retry = await self._multi_set_pass(
            namespace, key_bytes_list, value_bytes_list, ttl_seconds, retry, tracker, call
        )
        if not retry:
            return
        # A key is still unresolved after the retry pass. Only a real `W`
        # from its primary is a wrong-node outcome; a primary that could
        # not be reached at the connection level on both passes (the
        # leg's connection closed or timed out, no `W` ever received) is
        # a connection failure and is reported as one, with the keys
        # whose primary did acknowledge attached — a caller that reacts
        # to WrongNodeError by refreshing and retrying must not do that
        # for a dead node, and one that logs the message must not be
        # told the node answered.
        if any(idx not in tracker.primary_unreachable for idx in retry):
            raise WrongNodeError()
        cause = _lost_reply_behind(tracker.last_primary_failure, tracker.primary_lost, retry)
        if cause is None:
            cause = ConnectionError("nanocached: no owner is reachable for these keys")
        stored = {originals[idx] for idx in tracker.primary_acknowledged}
        raise PartialSetConnectionLostError(
            stored,
            f"nanocached: set_many could not reach the primary of {len(retry)} of "
            f"{len(key_bytes_list)} keys: {cause}",
        ) from cause

    async def _send_chunk(
        self,
        connection_getter: Callable[[], Awaitable[Connection]],
        keys: list[bytes],
        start: int,
        end: int,
        leg: BatchLeg | None,
        admit: Admit,
        send: Callable[[Connection, list[int], Admit], Awaitable[Sequence[object]]],
    ) -> list[object]:
        while True:
            entries: list[object] = [True] * (end - start)
            positions = [
                pos for pos in range(start, end) if leg is None or not leg.overtaken(keys[pos])
            ]
            if not positions:
                return entries
            if leg is not None:
                admit = leg.admits([keys[pos] for pos in positions])
            try:
                answers = await send(await connection_getter(), positions, admit)
            except _NotAdmittedError:
                if leg is None:
                    raise
                continue
            for pos, answer in zip(positions, answers, strict=True):
                entries[pos - start] = answer
            return entries

    async def _multi_set_chunked(
        self,
        connection_getter: Callable[[], Awaitable[Connection]],
        namespace: bytes,
        keys: list[bytes],
        values: list[bytes],
        ttl_seconds: int,
        admit: Admit = None,
        on_chunk: Callable[[int, Sequence[object]], None] | None = None,
        leg: BatchLeg | None = None,
    ) -> tuple[list[object], BaseException | None, int, int]:
        """_multi_get_chunked's write-side twin: one or more ``o``
        sub-frames against ``connection_getter`` for keys/values (already
        grouped to one owner, or the single/proxy target), split into
        chunks bounded by both _MAX_BATCH_KEYS and _MAX_REQUEST_BYTES
        (issue #222; see _batch_chunk_bounds) — 400 individually valid
        key/value pairs can otherwise sum to an ``o`` frame past the
        server's 1 MiB frame cap. Always returns len(keys) entries; a
        chunk that fails outright leaves the remaining keys' entries at
        the zero value (False) and that chunk's error is returned
        alongside. ``failed_at`` (issue #411) is the same "where did the
        failing chunk begin" index _multi_get_chunked's own docstring
        describes — entries[idx] is True/WRONG_NODE for every idx <
        failed_at (a chunk that actually completed), and the untouched
        default False for every idx >= failed_at, so a caller can tell
        an entry a completed chunk genuinely reported apart from one
        never attempted, without needing failed_at at all. The fourth
        element, ``sent_end``, is _multi_touch_chunked's."""
        entries: list[object] = [False] * len(keys)
        bounds = _batch_chunk_bounds(
            namespace, [len(key) for key in keys], [len(value) for value in values], True
        )

        def send(
            connection: Connection, positions: list[int], admit: Admit
        ) -> Awaitable[Sequence[object]]:
            return connection.multi_set(
                [keys[pos] for pos in positions],
                [values[pos] for pos in positions],
                ttl_seconds,
                namespace,
                admit,
            )

        for start, end in bounds:
            try:
                chunk_entries = await self._send_chunk(
                    connection_getter, keys, start, end, leg, admit, send
                )
            except _SWALLOWABLE_ERRORS as error:
                return (
                    entries,
                    error,
                    start,
                    end if isinstance(error, ConnectionLostError) else start,
                )
            entries[start:end] = chunk_entries
            if on_chunk is not None:
                on_chunk(start, chunk_entries)
        return entries, None, len(keys), len(keys)

    async def _multi_set_pass(
        self,
        namespace: bytes,
        key_bytes_list: list[bytes],
        value_bytes_list: list[bytes],
        ttl_seconds: int,
        retry_indices: list[int] | None,
        tracker: _MultiSetTracker,
        call: WriteCall,
    ) -> list[int]:
        """Runs one pass of set_many's cluster routing: for every key
        still needing resolution (every key, when retry_indices is None,
        or just what a previous pass left unresolved), build one
        sub-batch per **owner name across every rank** — not just
        primaries, unlike _multi_get_pass — because within one batch the
        same node can be primary for one key and a replica for another
        (see set_many()'s own docstring); each owner therefore gets
        exactly one ``o`` sub-frame covering every key it holds in any
        role. Only a leg's *primary* keys can end up in the returned
        retry list; a leg's replica-held keys that fail are counted in
        stats().replica_write_failures instead, mirroring
        _dispatch_replica_writes' stance for a single-key set(), and the
        ones it answered ``W`` are followed up (issue #2308): by _set_many
        after both passes for an awaited leg, by the leg itself for a
        detached one. A leg
        that is a pure replica for every key it holds is eligible for
        fire_and_forget_replicas, exactly like a single-key replica
        write.

        ``tracker.acknowledged`` (key index -> owner names that stored
        it) is read and extended here: an owner that already acknowledged
        a key in an earlier pass is not sent it again, so a retry carries
        only the legs that failed. A key every current owner of which has
        already acknowledged needs nothing more and is not retried. The
        tracker also learns whether an unresolved primary answered `W` or
        could not be reached at all, which decides what _set_many raises
        once the retry pass is exhausted."""
        indices = retry_indices if retry_indices is not None else list(range(len(key_bytes_list)))
        acknowledged = tracker.acknowledged

        owners: dict[str, tuple[list[int], list[bool]]] = {}
        retry: list[int] = []
        for idx in indices:
            names = self._owner_names(namespace, key_bytes_list[idx])
            if not names:
                retry.append(idx)
                continue
            tracker.sent.setdefault(idx, set()).update(names)
            done = acknowledged.get(idx, ())
            for rank, name in enumerate(names):
                if name in done:
                    # If the refresh between the passes promoted this
                    # owner to the key's primary (the old primary left
                    # the roster), the key is stored on its primary now
                    # and is reported so: the earlier pass recorded the
                    # acknowledgement as a replica's.
                    if rank == 0:
                        tracker.primary_acknowledged.add(idx)
                    continue
                owner_indices, owner_is_primary = owners.setdefault(name, ([], []))
                owner_indices.append(idx)
                owner_is_primary.append(rank == 0)

        async def run_leg(
            name: str, leg_indices: list[int], is_primary: list[bool], detached: bool
        ) -> list[int]:
            group_keys = [key_bytes_list[idx] for idx in leg_indices]
            group_values = [value_bytes_list[idx] for idx in leg_indices]
            # issue #411: a leg's own o-frame can itself be chunked
            # (issue #222) — on a connection failure, _multi_set_chunked
            # already leaves entries[idx] as True/WRONG_NODE for every
            # idx < failed_at (a sub-chunk that genuinely completed) and
            # only the untouched False default beyond it, so a single
            # failing sub-chunk no longer re-blames keys THIS SAME leg
            # already got a real answer for — retrying an
            # already-primary-stored key, or double-counting an
            # already-resolved replica leg into replica_write_failures
            # (the same class of overcounting bug fixed in the other
            # SDKs' leg-runners). `error` itself carries no further
            # per-key information beyond what `entries` already exposes,
            # so it's intentionally not consulted below.
            accepted: set[int] = set()

            def on_chunk(start: int, chunk_entries: Sequence[object]) -> None:
                for pos, entry in enumerate(chunk_entries, start):
                    if entry is True:
                        accepted.add(leg_indices[pos])
                        if is_primary[pos]:
                            tracker.primary_acknowledged.add(leg_indices[pos])

            try:
                entries, error, _failed_at, sent_end = await self._multi_set_chunked(
                    lambda: self._member_connection(name),
                    namespace,
                    group_keys,
                    group_values,
                    ttl_seconds,
                    on_chunk=on_chunk,
                    leg=call.batch_leg_to(name),
                )
                departed = await self._left_the_list(name, error)
            except asyncio.CancelledError:
                self._replica_write_failures += sum(
                    not primary and idx in tracker.primary_acknowledged and idx not in accepted
                    for idx, primary in zip(leg_indices, is_primary, strict=True)
                )
                raise
            leg_retry: list[int] = []
            refused: list[int] = []
            lost_reply = error if error is not None and _may_have_written(error) else None
            for pos, (idx, primary, entry) in enumerate(
                zip(leg_indices, is_primary, entries, strict=False)
            ):
                if entry is True:
                    acknowledged.setdefault(idx, set()).add(name)
                    if primary:
                        tracker.primary_acknowledged.add(idx)
                    continue
                # WRONG_NODE (a real per-key answer) or the untouched
                # False default (this key's sub-chunk was never reached
                # because an earlier one in this same leg failed, or the
                # leg's connection failed outright) — both need the same
                # "not actually stored" handling; the tracker remembers
                # which it was for the primary.
                if not primary:
                    self._replica_write_failures += 1
                    # Issue #2332: a leg that failed on a member the list
                    # has since dropped is followed up like a refusal.
                    if entry is WRONG_NODE or departed:
                        refused.append(idx)
                else:
                    if entry is WRONG_NODE:
                        tracker.primary_unreachable.discard(idx)
                    else:
                        tracker.primary_unreachable.add(idx)
                        tracker.last_primary_failure = error
                        if lost_reply is not None and pos < sent_end:
                            tracker.primary_lost[idx] = lost_reply
                    leg_retry.append(idx)
            # Issue #2308: an awaited leg leaves its refused keys for
            # _set_many to follow up after both passes (a key whose primary
            # is retried must not reach the added owner from both); a
            # detached leg follows up itself.
            if detached:
                # After the passes, so the claim sees what the retry pass
                # sent and does not send it again.
                if await self._settled_unless_closed(tracker.passes_done):
                    await self._send_set_keys_to_added_owners(
                        namespace,
                        tracker.followed_up(refused),
                        key_bytes_list,
                        value_bytes_list,
                        ttl_seconds,
                        tracker.sent,
                        call,
                        asyncio.current_task(),
                    )
            else:
                tracker.replica_refused.extend(refused)
            return leg_retry

        synchronous_legs = []
        for name, (leg_indices, is_primary) in owners.items():
            pure_replica = not any(is_primary)
            if (
                pure_replica
                and self._fire_and_forget_replicas
                and not self._closed
                and len(self._background_replica_writes) < _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES
            ):
                task = asyncio.ensure_future(run_leg(name, leg_indices, is_primary, True))
                assert isinstance(call, TrackedWriteCall)
                call.detach(task)
                continue
            synchronous_legs.append(run_leg(name, leg_indices, is_primary, False))

        for leg_retry in await asyncio.gather(*synchronous_legs):
            retry.extend(leg_retry)
        return retry

    # ── Batched touch (issue #871) ─────────────────────────────────────
    #
    # touch_many/get_many_and_touch are touch()/get_and_touch() for N keys
    # in one ``y`` sub-frame per involved node (docs/protocol.html "y —
    # batched touch"), chunked like get_many/set_many. A touch is
    # idempotent and not primary-only, so every owner of a key is sent it,
    # as for set_many, and only the primary's answer decides the key's
    # outcome. ``G`` belongs to the whole frame, so a node that is primary
    # for some keys of a get_many_and_touch batch and a replica for others
    # gets two frames: the G form for the first, the plain form for the
    # second (set_many's "exactly one sub-frame per node" does not hold).
    # Keys are deduplicated like get_many's.

    async def touch_many(
        self, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, bool]:
        """Batched touch (issue #871): replaces the TTL of every existing
        key in ``keys`` in place, one round trip per involved node instead
        of one per key. ``keys`` must be non-empty. Returns a dict keyed by
        the original key objects (a bytearray or memoryview key by a bytes
        copy of it): ``True`` for a key that existed,
        ``False`` for a missing or expired one, which a touch never
        creates. ``ttl_seconds`` is one TTL for the whole batch and means
        what it means for touch(): no default, ``None`` removes the TTL,
        ``0`` expires the keys at once.

        Like touch() it is idempotent, so a request whose reply was lost
        is retried — except with ``ttl_seconds == 0``, where a primary
        whose connection fails after the frame was written is not resent
        (issue #901) and the call raises that connection error. In a
        cluster every other key has been touched: only the keys of the
        frame that was being written count as lost, and the frames of a
        chunked batch not yet sent still go out in the refresh-and-retry
        pass. Against a single node or a proxy there is no such pass: the
        call raises at the first chunk that fails, the chunks after it are
        never sent, and the error does not name the keys that were not
        reached. In a cluster it goes to every owner of a key, the
        primary's answer being the key's. A replica's failure or ``W`` is
        counted in stats().replica_write_failures and never fails the
        batch; a replica's ``W`` sends those keys to the owners the
        refreshed node list adds before the call returns. Larger batches
        are transparently split into more than one ``y`` sub-frame per
        node (issue #222). If some keys' primaries
        are still wrong-node after one bounded refresh-and-retry this
        raises a plain WrongNodeError, and a key whose primary could not
        be reached on both passes raises that connection error — every
        other key was still touched, and since a touch is idempotent the
        whole batch may simply be sent again, so nothing partial is
        attached. With ``ttl_seconds == 0`` the keys whose primary reply
        was lost after the send are still sent to their other owners
        before the error is raised; a key whose primary was never sent the
        touch is sent to no other owner. Raises ServerTooOldError
        against a node that predates the command."""
        return await self._touch_many(b"", keys, ttl_seconds)

    async def _touch_many(
        self, namespace: bytes, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, bool]:
        """The namespace-carrying implementation behind touch_many() and
        Namespace.touch_many() — see _get_bytes()."""
        return await self._multi_touch(namespace, keys, ttl_seconds, False, "touch_many")  # type: ignore[return-value]

    async def get_many_and_touch_bytes(
        self, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, bytes]:
        """The raw companion to get_many_and_touch(): no UTF-8 decoding.
        Transparently decompresses when ``compress`` is enabled. A hit
        that fails to decompress (with ``compress``, a value with no or an
        unknown marker byte, or one past the cumulative decompressed
        budget of a response) raises DecompressionError, as for
        get_many_bytes() — except with ``ttl_seconds == 0``, which has
        already consumed every hit: it is left out and the other values
        are returned, or carried by the partial error (issue #1945). The
        values returned decompress to at most 256 MiB in total; one that
        does not fit is left out and a later one that fits is returned,
        until the call has decompressed 512 MiB, left-out values
        included, after which the remaining values are left out."""
        return await self._get_many_and_touch_bytes(b"", keys, ttl_seconds)

    async def get_many_and_touch(
        self, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, str]:
        """Batched get_and_touch() (issue #871): reads the values of
        ``keys`` and replaces their TTL in one step, one round trip per
        involved node. ``keys`` must be non-empty. A miss is absent from
        the returned dict, creates nothing and is not an error. See
        touch_many() for ``ttl_seconds`` (one TTL for the whole batch; no
        default; ``None`` removes it, ``0`` expires the keys at once).
        Strict UTF-8 decode like get(), and a value that fails to
        decompress raises DecompressionError like get_many() — except
        with ``ttl_seconds == 0``: by then every hit has already expired
        on all its owners, so such a value is left out instead, as the
        partial errors leave it out of ``partial_values``, and the rest
        are returned (issue #1945).

        A write-ish read, as get_and_touch() is: each key goes to its
        primary in the ``G`` form, with no hedging and no fallback to a
        replica on a miss, and its other owners are sent the plain touch,
        so a replica is never the only owner touched. It counts as a read
        on the primary, which makes the entries the most recently used. A
        value the node had no room for in its reply (16 MiB per frame) is
        left out and left untouched, so it reads as a miss here.

        Failures follow get_many(): keys still wrong-node after one
        bounded refresh-and-retry raise PartialWrongNodeError, and keys
        whose primary was unreachable on both passes raise
        PartialConnectionLostError (the bare connection error when
        nothing resolved), each carrying ``partial_values``, the keys that
        did resolve. Unlike get_many() a key is not tried on its next
        owner when its primary is down — a replica's answer would leave
        the primary untouched. With ``ttl_seconds == 0`` a primary whose
        connection fails after the frame was written is not resent (issue
        #901): it may have expired and consumed its values already, so
        those keys raise PartialConnectionLostError at once instead of
        reading as misses. Against a single node or a proxy the call raises
        at the first chunk that fails and the chunks after it are never
        sent (see touch_many()). Raises ServerTooOldError against a node that
        predates the command — when other primaries, or earlier chunks of
        the batch, had already answered, the PartialServerTooOldError
        subclass carrying their hits in ``partial_values`` (with
        ``ttl_seconds == 0`` those values are consumed and would otherwise
        be lost)."""
        return await self._decode_batch(
            self._get_many_and_touch_bytes(b"", keys, ttl_seconds), lenient=ttl_seconds == 0
        )

    async def _get_many_and_touch_bytes(
        self, namespace: bytes, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, bytes]:
        """The namespace-carrying implementation behind
        get_many_and_touch_bytes() and Namespace.get_many_and_touch_bytes()
        — see _get_bytes()."""
        return await self._multi_touch(  # type: ignore[return-value]
            namespace, keys, ttl_seconds, True, "get_many_and_touch/get_many_and_touch_bytes"
        )

    async def _multi_touch(
        self,
        namespace: bytes,
        keys: Sequence[str | bytes],
        ttl_seconds: int | None,
        get: bool,
        method: str,
    ) -> dict[str | bytes, object]:
        """The shared body of touch_many() (``get`` False: a dict of bool
        per key) and get_many_and_touch_bytes() (``get`` True: the hits)."""
        if not keys:
            raise ValueError(f"nanocached: {method} requires at least one key")
        _check_touch_ttl(ttl_seconds)
        originals, key_bytes_list = self._dedupe_batch_keys(keys, namespace)
        await self._before_touch(ttl_seconds)

        # See get_many_bytes(): one decompression budget for the response.
        budget = [0]
        # With ttl_seconds 0 every hit has already expired on all its
        # owners, so a hit that fails to decompress is left out rather
        # than failing the call: the error would lose every other value
        # it consumed, and any partial error being built (issue #1945).
        consumed = ttl_seconds == 0
        touched_budget = _TouchedDecompressionBudget()

        def collect(
            results: dict[int, object], leave_out_undecodable: bool = consumed
        ) -> dict[str | bytes, object]:
            out: dict[str | bytes, object] = {}
            for idx in sorted(results):
                entry = results[idx]
                if not get:
                    value = entry
                elif entry is None:
                    continue
                elif leave_out_undecodable:
                    value = self._decompress_touched_or_leave_out(
                        entry,  # type: ignore[arg-type]
                        touched_budget,
                    )
                    if value is None:
                        continue
                else:
                    value = self._decompress_for_batch(entry, budget)  # type: ignore[arg-type]
                for spelling in originals[idx]:
                    out[spelling] = value
            return out

        if self._ring is None:
            entries, error, failed_at, _sent_end = await self._multi_touch_chunked(
                self._single_connection, namespace, key_bytes_list, ttl_seconds, get
            )
            resolved = len(key_bytes_list) if error is None else failed_at

            def collect_answered(
                leave_out_undecodable: bool = consumed,
            ) -> dict[str | bytes, object]:
                return collect(
                    {
                        idx: entry
                        for idx, entry in enumerate(entries[:resolved])
                        if entry is not WRONG_NODE
                    },
                    leave_out_undecodable,
                )

            if error is not None:
                rejected = _rejected_by_server(error)
                if get and failed_at > 0:
                    # As for get_many() (issue #411): single-node/proxy
                    # mode never retries a chunk failure, so the hits an
                    # earlier chunk already returned are attached.
                    if rejected:
                        raise PartialServerTooOldError(
                            collect_answered(leave_out_undecodable=True)
                        ) from error
                    raise PartialConnectionLostError(
                        collect_answered(),
                        f"nanocached: get_many_and_touch lost its connection after "
                        f"{failed_at} of {len(key_bytes_list)} keys had already resolved: {error}",
                    ) from error
                if rejected:
                    raise ServerTooOldError("y") from error
                raise error
            if any(entry is WRONG_NODE for entry in entries[:resolved]):
                if get:
                    # As in a cluster: the hits the node returned are
                    # attached. With ttl_seconds == 0 they were consumed
                    # by the touch, so dropping them would lose them.
                    raise PartialWrongNodeError(collect_answered())
                raise WrongNodeError()
            return collect(dict(enumerate(entries)))

        state = _MultiTouchState()
        with self._write_call(namespace, key_bytes_list, writes=ttl_seconds == 0) as call:
            # A detached leg's follow-up waits for passes_done (issue #2308):
            # set on every way out, cancellation included, so none waits for
            # ever.
            try:
                retry = await self._multi_touch_pass(
                    namespace, key_bytes_list, ttl_seconds, get, None, state, call
                )
                if retry and state.rejected:
                    # An `En` is a final answer from that node: a refresh and a
                    # second pass would only ask it again, so fail now.
                    call.settle_keys(state.written, key_bytes_list)
                    state.passes_done.set()
                    if ttl_seconds == 0:
                        await self._multi_touch_replica_fan_out(
                            namespace, key_bytes_list, state, call
                        )
                    await self._send_touch_keys_to_added_owners(
                        namespace,
                        state.followed_up(state.replica_refused),
                        key_bytes_list,
                        ttl_seconds,
                        state.sent,
                        call,
                    )
                    raise self._too_old("y", get, collect, state)
                if retry:
                    # One bounded refresh-and-retry over everything a primary left
                    # unresolved: a `W` is stale routing the refresh fixes, a
                    # primary that could not be reached gets a fresh view of who
                    # the owners are. A touch is idempotent, so the keys go to
                    # every owner of the fresh ring again.
                    await self._maybe_refresh(force=True)
                    retry = await self._multi_touch_pass(
                        namespace, key_bytes_list, ttl_seconds, get, retry, state, call
                    )
                call.settle_keys(state.written, key_bytes_list)
                state.passes_done.set()
                if ttl_seconds == 0:
                    # Issue #934: the passes sent the primaries alone; the other
                    # owners get one plain frame for what a primary answered.
                    await self._multi_touch_replica_fan_out(namespace, key_bytes_list, state, call)
                # Issue #2308: what an awaited replica leg refused, after the passes.
                await self._send_touch_keys_to_added_owners(
                    namespace,
                    state.followed_up(state.replica_refused),
                    key_bytes_list,
                    ttl_seconds,
                    state.sent,
                    call,
                )
                if not retry and not state.lost:
                    return collect(state.results)
                if state.rejected:
                    raise self._too_old("y", get, collect, state)
                if not state.lost and any(idx in state.wrong_node for idx in retry):
                    if get:
                        raise PartialWrongNodeError(collect(state.results))
                    raise WrongNodeError()
                # No primary answered `W` for these keys: each one's primary was
                # unreachable on both passes, or (``ttl_seconds == 0``) lost its
                # connection after the frame was written and was not resent. That
                # is a connection loss and is reported as one, as get_many() does.
                # A lost key's own failure is reported, never a later not-sent one
                # (a dial that failed in the retry pass): only it says the request
                # may have been applied, which is what the caller must know before
                # retrying a ``ttl_seconds == 0`` touch.
                cause = (
                    state.lost_cause
                    if state.lost
                    else _lost_reply_behind(state.last_cause, state.lost_reply, retry)
                )
                if cause is None:
                    cause = ConnectionError("nanocached: no owner is reachable for these keys")
                if get and state.results:
                    raise PartialConnectionLostError(
                        collect(state.results),
                        f"nanocached: get_many_and_touch could not reach the primary of "
                        f"{len(retry) + len(state.lost)} of {len(key_bytes_list)} keys: {cause}",
                    ) from cause
                raise cause
            except asyncio.CancelledError:
                state.cancelled = True
                if ttl_seconds == 0 and not state.passes_done.is_set():
                    self._replica_write_failures += sum(
                        len(self._owner_names(namespace, key_bytes_list[idx])) - 1
                        for idx in state.answered_by.keys() | state.lost.keys()
                    )
                raise
            except _SWALLOWABLE_ERRORS:
                call.settle_keys(state.written, key_bytes_list)
                raise
            finally:
                state.passes_done.set()

    @staticmethod
    def _too_old(
        command: str,
        get: bool,
        collect: Callable[[dict[int, object]], dict[str | bytes, object]],
        state: _MultiTouchState,
    ) -> ServerTooOldError:
        """The error for a primary that answered ``En`` to ``y``: with
        ``get``, the hits other primaries already returned ride along (they
        may have been consumed by a ``ttl_seconds == 0`` call), as
        _multi_touch() does for a wrong-node or unreachable primary."""
        error: ServerTooOldError = (
            PartialServerTooOldError(collect(state.results))
            if get and state.results
            else ServerTooOldError(command)
        )
        error.__cause__ = state.last_cause
        return error

    async def _multi_touch_chunked(
        self,
        connection_getter: Callable[[], Awaitable[Connection]],
        namespace: bytes,
        keys: list[bytes],
        ttl_seconds: int | None,
        get: bool,
        admit: Admit = None,
        on_chunk: Callable[[int, Sequence[object]], None] | None = None,
        leg: BatchLeg | None = None,
        unrepeatable: bool = False,
    ) -> tuple[list[object], BaseException | None, int, int]:
        """_multi_get_chunked's twin for ``y``: one or more sub-frames
        against ``connection_getter`` for ``keys`` (already grouped to one
        owner, or the single/proxy target), split by _batch_chunk_bounds.
        ``get`` selects the ``G`` form. Always returns len(keys) entries —
        a bool per key for a plain touch, bytes/None for a get — where only
        those below ``failed_at`` (the index the failing chunk began at;
        len(keys) when none failed) are real answers: the rest were never
        reached, which no entry value can say, since a miss is a real
        answer too.

        The fourth element, ``sent_end``, is where the written frames end
        (len(keys) when none failed; issue #1600): when the failing chunk's
        frame was written (a ConnectionLostError; a failed dial or a write
        that raised is not one) it is that chunk's end, otherwise the chunk
        never left and it equals ``failed_at``. The positions from
        ``failed_at`` up to ``sent_end`` are the failed chunk's; the ones
        from ``sent_end`` on were never sent."""
        entries: list[object] = [None] * len(keys)
        bounds = _batch_chunk_bounds(namespace, [len(key) for key in keys], None, True)

        def send(
            connection: Connection, positions: list[int], admit: Admit
        ) -> Awaitable[Sequence[object]]:
            touch = connection.multi_get_and_touch if get else connection.multi_touch
            return touch(
                [keys[pos] for pos in positions], ttl_seconds, namespace, admit, unrepeatable
            )

        for start, end in bounds:
            try:
                chunk_entries = await self._send_chunk(
                    connection_getter, keys, start, end, leg, admit, send
                )
            except _SWALLOWABLE_ERRORS as error:
                return (
                    entries,
                    error,
                    start,
                    end if isinstance(error, ConnectionLostError) else start,
                )
            entries[start:end] = chunk_entries
            if on_chunk is not None:
                on_chunk(start, chunk_entries)
        return entries, None, len(keys), len(keys)

    async def _multi_touch_pass(
        self,
        namespace: bytes,
        key_bytes_list: list[bytes],
        ttl_seconds: int | None,
        get: bool,
        retry_indices: list[int] | None,
        state: _MultiTouchState,
        call: WriteCall,
    ) -> list[int]:
        """Runs one pass of the cluster routing of touch_many and
        get_many_and_touch: every key still needing resolution (every key
        when retry_indices is None, or just what the previous pass left
        unresolved) is sent to **every owner**, in one leg per (owner,
        form): with ``get`` a key's primary gets it in the ``G`` form and
        every other owner in the plain one, without it every owner gets
        the plain form, so a node holding some keys as primary and others
        as replica gets one frame in the second case and two in the first.
        Only the primary's answer is recorded in ``state.results``; a
        replica's failure or ``W`` is counted in
        stats().replica_write_failures, and a ``W`` followed up (issue
        #2308), as in _multi_set_pass(). A leg
        that holds no key as primary is eligible for
        fire_and_forget_replicas, exactly like a single-key replica write.

        With ``ttl_seconds == 0`` (issue #934) only the primary legs are
        sent: the plain ``y ... 0`` expires what it reaches, so a replica
        touched alongside a primary that then fails or answers ``W`` would
        have lost the copy the retry asks it for. The other owners are
        sent once, after both passes, by _multi_touch_replica_fan_out().

        Returns the indices whose primary answered `W` or could not be
        reached (a key with no owners at all counts as `W`: a refresh may
        populate the ring). ``state`` learns which of the two it was, and
        whether a primary was a node that predates ``y``."""
        indices = retry_indices if retry_indices is not None else list(range(len(key_bytes_list)))

        legs: dict[tuple[str, bool], tuple[list[int], list[bool]]] = {}
        retry: list[int] = []
        for idx in indices:
            names = self._owner_names(namespace, key_bytes_list[idx])
            if not names:
                state.wrong_node.add(idx)
                retry.append(idx)
                continue
            for rank, name in enumerate(names):
                if ttl_seconds == 0 and rank > 0:
                    break
                state.sent.setdefault(idx, set()).add(name)
                leg_indices, leg_primary = legs.setdefault((name, get and rank == 0), ([], []))
                leg_indices.append(idx)
                leg_primary.append(rank == 0)

        async def run_leg(
            name: str,
            get_form: bool,
            leg_indices: list[int],
            is_primary: list[bool],
            detached: bool,
        ) -> list[int]:
            group_keys = [key_bytes_list[idx] for idx in leg_indices]
            accepted: set[int] = set()

            def on_chunk(start: int, chunk_entries: Sequence[object]) -> None:
                for pos, entry in enumerate(chunk_entries, start):
                    if entry is not WRONG_NODE:
                        accepted.add(leg_indices[pos])
                        if is_primary[pos]:
                            state.answered_by[leg_indices[pos]] = name

            try:
                entries, error, failed_at, sent_end = await self._multi_touch_chunked(
                    lambda: self._member_connection(name),
                    namespace,
                    group_keys,
                    ttl_seconds,
                    get_form,
                    on_chunk=on_chunk,
                    leg=call.batch_leg_to(name),
                    unrepeatable=ttl_seconds == 0 and any(is_primary),
                )
                departed = await self._left_the_list(name, error)
            except asyncio.CancelledError:
                self._replica_write_failures += sum(
                    not primary and idx in state.answered_by and idx not in accepted
                    for idx, primary in zip(leg_indices, is_primary, strict=True)
                )
                raise
            resolved = len(leg_indices) if error is None else failed_at
            # A touch that expires (``ttl_seconds == 0``) is not safe to
            # resend once its frame was written (issue #901): the node may
            # have applied it, and a resend would report the keys as
            # missing — and, with ``get``, lose the values it consumed.
            lost_is_final = False
            lost_reply = error if error is not None and _may_have_written(error) else None
            if error is not None and any(is_primary):
                state.last_cause = error
                if _rejected_by_server(error):
                    state.rejected = True
                else:
                    lost_is_final = ttl_seconds == 0 and isinstance(error, ConnectionLostError)
                    if lost_is_final:
                        state.lost_cause = error
            leg_retry: list[int] = []
            refused: list[int] = []
            for pos, (idx, primary) in enumerate(zip(leg_indices, is_primary, strict=True)):
                answered = pos < resolved and entries[pos] is not WRONG_NODE
                if not primary:
                    if not answered:
                        self._replica_write_failures += 1
                    if (pos < resolved and entries[pos] is WRONG_NODE) or (
                        pos >= resolved and departed
                    ):
                        refused.append(idx)
                    continue
                if answered:
                    state.results[idx] = entries[pos]
                    state.answered_by[idx] = name
                else:
                    if pos < resolved:
                        state.wrong_node.add(idx)
                    else:
                        state.wrong_node.discard(idx)
                        if lost_reply is not None and pos < sent_end:
                            state.lost_reply[idx] = lost_reply
                        # Only the chunk whose frame was written may have
                        # been applied (issue #1600): the chunks after it
                        # never left, so they are retried like any other
                        # unresolved key.
                        if lost_is_final and pos < sent_end:
                            state.lost[idx] = name
                            continue
                    leg_retry.append(idx)
            # Issue #2308, as in _multi_set_pass(): awaited legs leave their
            # refusals for _touch_many, detached ones follow up themselves.
            if detached:
                if await self._settled_unless_closed(state.passes_done):
                    await self._send_touch_keys_to_added_owners(
                        namespace,
                        state.followed_up(refused),
                        key_bytes_list,
                        ttl_seconds,
                        state.sent,
                        call,
                        asyncio.current_task(),
                    )
            else:
                state.replica_refused.extend(refused)
            return leg_retry

        synchronous_legs = []
        for (name, get_form), (leg_indices, is_primary) in legs.items():
            if (
                not any(is_primary)
                and self._fire_and_forget_replicas
                and not self._closed
                and len(self._background_replica_writes) < _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES
            ):
                task = asyncio.ensure_future(run_leg(name, get_form, leg_indices, is_primary, True))
                assert isinstance(call, TrackedWriteCall)
                call.detach(task)
                continue
            synchronous_legs.append(run_leg(name, get_form, leg_indices, is_primary, False))

        for leg_retry in await asyncio.gather(*synchronous_legs):
            retry.extend(leg_retry)
        return retry

    async def _multi_touch_replica_fan_out(
        self,
        namespace: bytes,
        key_bytes_list: list[bytes],
        state: _MultiTouchState,
        call: WriteCall,
    ) -> None:
        """The second half of a ``ttl_seconds == 0`` batch touch (issue
        #934): one plain ``y ... 0`` per other owner, on the ring in force
        now, for every key a primary answered (``S``/``V`` or a miss: a
        missing primary may still have a replica copy, and the caller's
        intent is to expire it everywhere). A key still ``W`` or rejected
        gets no replica leg. Failures are swallowed into
        stats().replica_write_failures, and a leg is eligible for
        fire_and_forget_replicas, as in _multi_touch_pass(). These legs run
        after the primary's answer, outside the pipelined-order guarantee,
        the same class as the retry paths.

        A key whose primary reply was lost after the frame was written
        (``state.lost``) is sent to every current owner but the node that
        lost the reply too (issue #2055): that node may have expired it,
        and otherwise no other owner would be, so a read falling back to a
        replica would return the value the caller expired. Those legs are awaited
        even with fire_and_forget_replicas, so the caller's error comes
        only once they have been answered, as for a delete. A key whose
        primary leg never left (unreachable on both passes) gets no leg
        (issue #2135): nothing was expired, and the resend the not-sent
        error invites must still find the value."""
        # (owner, awaited) -> key indices.
        legs: dict[tuple[str, bool], list[int]] = {}
        for idx in sorted(state.answered_by):
            answered_by = state.answered_by[idx]
            for name in self._owner_names(namespace, key_bytes_list[idx]):
                if name != answered_by:
                    legs.setdefault((name, False), []).append(idx)
                    state.sent.setdefault(idx, set()).add(name)
        for idx in sorted(state.lost):
            # Skipped by name, not by rank (issue #2164): the forced
            # refresh before the second pass may have dropped that node
            # from the ring, and the new primary is then an owner whose
            # copy nothing else expires.
            lost_on = state.lost[idx]
            for name in self._owner_names(namespace, key_bytes_list[idx]):
                if name != lost_on:
                    legs.setdefault((name, True), []).append(idx)
                    state.sent.setdefault(idx, set()).add(name)
        if not legs:
            return

        async def run_leg(name: str, leg_indices: list[int], detached: bool) -> None:
            accepted = 0

            def on_chunk(_start: int, chunk_entries: Sequence[object]) -> None:
                nonlocal accepted
                accepted += sum(entry is not WRONG_NODE for entry in chunk_entries)

            try:
                entries, error, failed_at, _sent_end = await self._multi_touch_chunked(
                    lambda: self._member_connection(name),
                    namespace,
                    [key_bytes_list[idx] for idx in leg_indices],
                    0,
                    False,
                    on_chunk=on_chunk,
                    leg=call.batch_leg_to(name),
                )
                departed = await self._left_the_list(name, error)
            except asyncio.CancelledError:
                self._replica_write_failures += len(leg_indices) - accepted
                raise
            resolved = len(leg_indices) if error is None else failed_at
            refused: list[int] = []
            for pos, idx in enumerate(leg_indices):
                if pos >= resolved or entries[pos] is WRONG_NODE:
                    self._replica_write_failures += 1
                if (pos < resolved and entries[pos] is WRONG_NODE) or (
                    pos >= resolved and departed
                ):
                    refused.append(idx)
            # Issues #2308 and #2332, as in _multi_touch_pass().
            if detached:
                await self._send_touch_keys_to_added_owners(
                    namespace,
                    state.followed_up(refused),
                    key_bytes_list,
                    0,
                    state.sent,
                    call,
                    asyncio.current_task(),
                )
            else:
                state.replica_refused.extend(refused)

        synchronous_legs = []
        for (name, awaited), leg_indices in legs.items():
            if (
                not awaited
                and self._fire_and_forget_replicas
                and not self._closed
                and len(self._background_replica_writes) < _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES
            ):
                task = asyncio.ensure_future(run_leg(name, leg_indices, True))
                assert isinstance(call, TrackedWriteCall)
                call.detach(task)
                continue
            synchronous_legs.append(run_leg(name, leg_indices, False))
        for outcome in await asyncio.gather(*synchronous_legs, return_exceptions=True):
            if isinstance(outcome, BaseException):
                _warn(f"nanocached: a replica write raised an unexpected error: {outcome!r}")

    async def incr(self, key: str | bytes, delta: int = 1) -> int | None:
        """Atomically adds ``delta`` (may be negative) to the integer
        counter stored at ``key`` and returns the new value — or
        ``None`` if the key does not exist, matching get()'s own miss
        convention (issue #129). Raises ``NotNumericError`` if the
        stored value isn't an integer INCR can operate on, or applying
        ``delta`` would overflow a signed 64-bit integer.

        INCR is exactly as volatile as set(): LRU eviction and TTL
        expiry reclaim an incremented value like any other entry, so
        this suits rate limiting and approximate counters, never durable
        counts (billing, inventory). See decr() for subtraction, and
        README.md's "Counters" section for the cluster-replication
        caveat: only the primary owner ever runs the increment, so a
        replica can never drift onto a different counter value than the
        one the primary actually holds.

        At-least-once on a lost connection (issue #225): unlike get/set/
        delete, incr is never transparently retried once its request has
        actually reached the wire — if the primary applies the increment
        but the connection dies before its reply arrives, resending it
        would double-apply the delta, so this raises ConnectionLostError
        instead (a ConnectionError subclass) and leaves the counter at
        whatever the primary actually reached. A connection that died
        *before* the request was ever sent (e.g. an idle FIN) still
        redials and retries transparently, exactly as get/set/delete do
        — only a write that may have already landed is left for the
        caller to decide whether to retry.

        Raises ``CompressionIncompatibleError`` immediately, before any
        I/O, if this client was constructed with ``compress=True``
        (issue #321): the protocol has no marker byte on an increment's
        wire result, so there is no way to make compress and incr/decr
        coexist safely. Disable compress, or use a separate client for
        counters."""
        return await self._incr(b"", key, delta)

    async def decr(self, key: str | bytes, delta: int = 1) -> int | None:
        """``incr(key, -delta)`` (issue #129) — decr never sends a
        separate wire op; see incr(), including its at-least-once caveat
        on a lost connection (issue #225) and its CompressionIncompatibleError
        on a compress-enabled client (issue #321)."""
        return await self.incr(key, -delta)

    async def _incr(self, namespace: bytes, key: str | bytes, delta: int) -> int | None:
        """The namespace-carrying implementation behind incr()/decr() and
        Namespace.incr()/Namespace.decr() (issue #129) — see
        _get_bytes()."""
        if self._compress:
            raise CompressionIncompatibleError()
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        _check_delta(delta)
        await self._before_operation_on_fresh_list()
        with self._write_call(namespace, [key_bytes]) as call:
            value = await self._with_wrong_node_retry(
                lambda: self._incr_write(namespace, key_bytes, delta, call), replay_safe=False
            )
            call.settle(value is not None)
            return value

    async def _incr_write(
        self, namespace: bytes, key: bytes, delta: int, call: WriteCall
    ) -> int | None:
        """Sends ``i`` to the primary owner only, then — only once that
        succeeds with a real value — forwards its literal result to the
        remaining owners as an ordinary set() (issue #129): replaying the
        increment on a replica instead would let it drift from the
        primary (e.g. an earlier replica-leg write dropped after a
        transient failure, or the replica separately evicting and
        resetting the key), exactly the reasoning the node's own
        migration/decommission-handoff logic uses server-side. A miss or
        NotNumericError from the primary is returned/raised directly
        without ever touching a replica — nothing was written. Wrapped by
        _incr() in the same _with_wrong_node_retry every other write
        uses, so an unreachable or `W`-answering primary gets one retry
        against freshly refreshed owners — but that retry re-enters this
        method from scratch, so it only ever redoes the primary leg
        (nothing has been sent to any replica yet at that point)."""
        if self._ring is None:
            connection = await self._single_connection()
            outcome = await connection.incr(key, delta, namespace)
            return None if outcome is None else int(outcome[0])

        names = self._owner_names(namespace, key)
        if not names:
            raise ConnectFailedError("nanocached: no owner is reachable for this key")
        primary, replicas = names[0], names[1:]

        connection = await self._member_connection(primary)
        with _reaching(call, primary):
            outcome = await connection.incr(key, delta, namespace)
        if outcome is None:
            return None
        call.reached(primary)
        call.settle(True)
        value_bytes, ttl_seconds = outcome
        if replicas:
            await self._replicate_incr_result(
                replicas, namespace, key, value_bytes, ttl_seconds or 0, call, primary=primary
            )
        return int(value_bytes)

    async def _replicate_incr_result(
        self,
        names: list[str],
        namespace: bytes,
        key: bytes,
        value: bytes,
        ttl_seconds: int,
        call: WriteCall,
        *,
        primary: str,
    ) -> None:
        """Fans the primary incr's literal new value out to ``names``
        (the remaining owners) as an ordinary set() — see
        _incr_write()'s docstring for why the increment itself is never
        replayed on a replica. Reuses _dispatch_replica_writes, the exact
        same machinery _write()'s own replica legs use: honors
        fire_and_forget_replicas, the shared
        _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES cap and
        _background_replica_writes pool, and counts a swallowed leg in
        stats().replica_write_failures. Unlike _write(), there is no
        primary leg here that could still fail alongside a replica bug —
        the increment already succeeded — so a genuine programming error
        escaping a synchronous leg is only ever warned about, never
        raised; the caller's already-successful incr() must not be
        reported as failed because of it."""

        def op(connection: Connection, admit: Admit) -> Awaitable[object]:
            return connection.set(key, value, ttl_seconds, namespace, admit)

        fan = _ReplicaFanout(namespace, key, op, [primary, *names], call, True)
        tasks = self._dispatch_replica_writes(names, op, fan)
        self._warn_unexpected(await self._replica_outcomes(tasks))
        await self._finish_replica_writes(fan, True)

    # ── Compare-and-set (issue #141) ──────────────────────────────────
    #
    # k/x are conditioned writes: only the key's primary owner ever
    # evaluates <cond> (docs/protocol.html "k / x"), exactly incr()'s own
    # replication rule above — on success, the SDK forwards the primary's
    # literal result to the remaining owners as an ordinary set()/delete(),
    # never by replaying k/x itself (a replica evaluating the same
    # condition against its own possibly-different copy could reach a
    # different outcome). A condition mismatch is a plain ``False``
    # return, never an exception — the same idiom delete() already uses
    # for "nothing here to act on". Not a distributed lock: LRU eviction
    # reclaims a key exactly as it would after a plain set(), CAS or not
    # — see README.md's "Compare-and-set" section.

    async def put_if_absent(
        self, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0
    ) -> bool:
        """Stores ``value`` only if ``key`` is currently absent (including
        lazily expired) — the ``A``-conditioned ``k``, aka
        ``add``/``putIfAbsent``. Returns ``True`` if stored, ``False`` if
        the key already existed. ``ttl_seconds`` means exactly what it
        means for set() (0 = no expiry). See replace()'s docstring for
        the at-least-once caveat on a lost connection (issue #225), which
        applies here too."""
        return await self._cas_set(b"", key, value, CAS_ABSENT, ttl_seconds)

    async def replace_if_present(
        self, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0
    ) -> bool:
        """Stores ``value`` only if ``key`` currently holds any (unexpired)
        value, whatever it is — the ``P``-conditioned ``k``, the
        two-argument ``replace(key, value)``. Returns ``True`` if
        replaced, ``False`` if the key was absent. See replace()'s
        docstring for the at-least-once caveat on a lost connection
        (issue #225), which applies here too."""
        return await self._cas_set(b"", key, value, CAS_PRESENT, ttl_seconds)

    async def replace(
        self, key: str | bytes, token: str, new_value: str | bytes, *, ttl_seconds: int = 0
    ) -> bool:
        """Stores ``new_value`` only if ``key``'s current stored bytes
        match ``token`` exactly — the digest-conditioned ``k``, the
        three-argument ``replace(key, old, new)``. ``token`` is the
        32-character hex digest content_digest() produces, normally
        obtained from a prior get_with_token() call on this same key —
        that read-then-write-back path is always correct. Reconstructing
        a token from a value the caller already holds instead (skipping
        the read) is only correct if that reconstruction reproduces
        byte-identical wire content to what the server actually stores —
        exactly as sensitive to encoding as memcached's own value-based
        CAS, and not guaranteed at all once client-side compression
        differs between the writer and whoever built the token. Returns
        ``True`` if replaced, ``False`` on any mismatch (key absent, or
        its current value doesn't match ``token``).

        At-least-once on a lost connection (issue #225): like incr(),
        this is never transparently retried once its request has
        actually reached the wire — if the primary applies the CAS but
        the connection dies before its reply arrives, resending it could
        misreport an already-successful CAS as a mismatch (the digest no
        longer matches its own new value), so this raises
        ConnectionLostError instead (a ConnectionError subclass). A
        connection that died before the request was ever sent still
        redials and retries transparently, exactly as get/set/delete
        do."""
        return await self._cas_set(b"", key, new_value, _check_token(token), ttl_seconds)

    async def delete_if_matches(self, key: str | bytes, token: str) -> bool:
        """Removes ``key`` only if its current stored bytes match
        ``token`` exactly — the digest-conditioned ``x``, the
        two-argument ``remove(key, old)``. Returns ``True`` if deleted,
        ``False`` on any mismatch (key absent, or its current value
        doesn't match ``token``) — see replace()'s docstring for where
        ``token`` comes from, and for the at-least-once caveat on a lost
        connection (issue #225), which applies here too."""
        return await self._cas_delete(b"", key, token)

    async def _cas_set(
        self, namespace: bytes, key: str | bytes, value: str | bytes, cond: bytes, ttl_seconds: int
    ) -> bool:
        """The namespace-carrying implementation behind
        put_if_absent()/replace_if_present()/replace() and their
        Namespace counterparts (issue #141) — see _get_bytes(). Validates
        and compresses exactly like _set() (the new value written by a
        successful ``k`` must go through this client's own compression
        pipeline, or a later plain get() would fail to decompress it)."""
        _check_ttl_seconds(ttl_seconds)
        key_bytes, value_bytes = _to_bytes(key), _to_bytes(value, "value")
        _check_key_and_value(key_bytes, value_bytes, namespace)
        if self._compress:
            value_bytes = compress_value(value_bytes, self._compression_threshold)
        await self._before_operation_on_fresh_list()
        with self._write_call(namespace, [key_bytes]) as call:
            stored = await self._with_wrong_node_retry(
                lambda: self._cas_set_write(
                    namespace, key_bytes, value_bytes, cond, ttl_seconds, call
                ),
                replay_safe=False,
            )
            call.settle(stored)
            return stored

    async def _cas_set_write(
        self,
        namespace: bytes,
        key: bytes,
        value: bytes,
        cond: bytes,
        ttl_seconds: int,
        call: WriteCall,
    ) -> bool:
        """Sends ``k`` to the primary owner only, then — only on success —
        forwards its literal new value to the remaining owners as an
        ordinary set() (issue #141): mirrors _incr_write()'s docstring
        for why the write is never replayed on a replica. A mismatch
        (``False``) from the primary is returned directly without ever
        touching a replica — nothing was written. Wrapped by _cas_set()
        in the same _with_wrong_node_retry every other write uses."""
        if self._ring is None:
            connection = await self._single_connection()
            return await connection.cas_set(key, value, cond, ttl_seconds, namespace)

        names = self._owner_names(namespace, key)
        if not names:
            raise ConnectFailedError("nanocached: no owner is reachable for this key")
        primary, replicas = names[0], names[1:]

        connection = await self._member_connection(primary)
        with _reaching(call, primary):
            stored = await connection.cas_set(key, value, cond, ttl_seconds, namespace)
        if not stored:
            return False
        call.reached(primary)
        call.settle(True)
        if replicas:
            await self._replicate_cas_set_result(
                replicas, namespace, key, value, ttl_seconds, call, primary=primary
            )
        return True

    async def _replicate_cas_set_result(
        self,
        names: list[str],
        namespace: bytes,
        key: bytes,
        value: bytes,
        ttl_seconds: int,
        call: WriteCall,
        *,
        primary: str,
    ) -> None:
        """See _replicate_incr_result() — identical fan-out machinery,
        just forwarding ``k``'s literal result instead of ``i``'s."""

        def op(connection: Connection, admit: Admit) -> Awaitable[object]:
            return connection.set(key, value, ttl_seconds, namespace, admit)

        fan = _ReplicaFanout(namespace, key, op, [primary, *names], call, True)
        tasks = self._dispatch_replica_writes(names, op, fan)
        self._warn_unexpected(await self._replica_outcomes(tasks))
        await self._finish_replica_writes(fan, True)

    async def _cas_delete(self, namespace: bytes, key: str | bytes, token: str) -> bool:
        """The namespace-carrying implementation behind
        delete_if_matches() and Namespace.delete_if_matches() (issue
        #141) — see _get_bytes()."""
        key_bytes = _to_bytes(key)
        _check_key(key_bytes, namespace)
        cond = _check_token(token)
        await self._before_operation_on_fresh_list()
        with self._write_call(namespace, [key_bytes]) as call:
            deleted = await self._with_wrong_node_retry(
                lambda: self._cas_delete_write(namespace, key_bytes, cond, call), replay_safe=False
            )
            call.settle(deleted)
            return deleted

    async def _cas_delete_write(
        self, namespace: bytes, key: bytes, cond: bytes, call: WriteCall
    ) -> bool:
        """Sends ``x`` to the primary owner only, then — only on success —
        forwards a plain delete() to the remaining owners (issue #141) —
        see _cas_set_write()."""
        if self._ring is None:
            connection = await self._single_connection()
            return await connection.cas_delete(key, cond, namespace)

        names = self._owner_names(namespace, key)
        if not names:
            raise ConnectFailedError("nanocached: no owner is reachable for this key")
        primary, replicas = names[0], names[1:]

        connection = await self._member_connection(primary)
        with _reaching(call, primary):
            deleted = await connection.cas_delete(key, cond, namespace)
        if not deleted:
            return False
        call.reached(primary)
        call.settle(True)
        if replicas:
            await self._replicate_cas_delete_result(replicas, namespace, key, call, primary=primary)
        return True

    async def _replicate_cas_delete_result(
        self, names: list[str], namespace: bytes, key: bytes, call: WriteCall, *, primary: str
    ) -> None:
        """See _replicate_incr_result() — identical fan-out machinery,
        forwarding an ordinary delete() instead of a set()."""

        def op(connection: Connection, admit: Admit) -> Awaitable[object]:
            return connection.delete(key, namespace, admit)

        fan = _ReplicaFanout(namespace, key, op, [primary, *names], call, True)
        tasks = self._dispatch_replica_writes(names, op, fan)
        self._warn_unexpected(await self._replica_outcomes(tasks))
        await self._finish_replica_writes(fan, True)

    async def clear_all(self) -> None:
        """Drops every namespace on every node, the default namespace
        included (issue #106) — the whole-store flush counterpart to
        Namespace.clear(), which drops just one. Raises
        AlreadyClosedError after close(), like get/set/delete. See
        _fan_out_clear() for the fan-out and failure semantics."""
        await self._before_operation_on_fresh_list()
        call = self._write_order.begin_clear(None)
        try:
            await self._fan_out_clear(call, lambda connection, admit: connection.clear_all(admit))
        finally:
            call.end()

    async def _clear(self, namespace: bytes) -> None:
        """The namespace-carrying implementation behind Namespace.clear()
        (issue #106) — namespace() never duplicates this client's
        networking, it just calls in here with its own namespace (see
        namespace()'s docstring). An empty namespace clears the default
        namespace (`c 0\\n`) rather than being rejected, per the issue
        #106 spec."""
        _check_namespace(namespace)
        await self._before_operation_on_fresh_list()
        call = self._write_order.begin_clear(namespace)
        try:
            await self._fan_out_clear(
                call, lambda connection, admit: connection.clear(namespace, admit)
            )
        finally:
            call.end()

    async def _fan_out_clear(self, call: WriteCall, op: _ReplicaOp) -> None:
        """Shared by clear_all() and _clear() (issue #106): a clear isn't
        key-addressed like get/set/delete — a namespace's keys are spread
        over every node by HRW, so ``op`` (already bound to either
        Connection.clear(namespace) or Connection.clear_all()) is sent to
        every currently-known node concurrently, mirroring _write()'s
        replica fan-out. It only succeeds once every node has acked `C`;
        a node that fails (connection error, timeout, or any other
        non-`C` answer — Connection.clear()/clear_all() already turn
        those into a raised error) triggers exactly one node-list refresh
        (the same forced-refresh path a `W`/dead primary uses,
        _maybe_refresh(force=True)) and one retry against every node of
        the *refreshed* list — mirroring _with_wrong_node_retry's
        "refresh once, retry once" contract, just fanned out across every
        node instead of a single owner. A node still failing after that
        retry is named in the raised error; the whole operation is
        idempotent (dropping an already-empty namespace is a no-op on the
        server), so a caller can simply retry it. In standalone (single
        node, no discovery) mode there is nothing to refresh from, so a
        failure there — like _with_wrong_node_retry's own single-mode
        case — just propagates immediately instead of retrying."""
        failures = await self._clear_round(call, op)
        if not failures:
            return

        if self._ring is None:
            _, error = failures[0]
            raise error

        await self._maybe_refresh(force=True)
        failures = await self._clear_round(call, op)
        if not failures:
            return

        names = ", ".join(name for name, _ in failures)
        raise NanocachedError(f"nanocached: clear failed on: {names}")

    async def _clear_round(
        self, call: WriteCall, op: _ReplicaOp
    ) -> list[tuple[str, BaseException]]:
        """One fan-out pass for _fan_out_clear(): every node gets ``op``
        concurrently, with each failure captured here instead of raised
        immediately — a connection-level exception on one node must not
        cancel the others still in flight, the same reasoning
        asyncio.gather(..., return_exceptions=True) applies to a write's
        replica legs. Standalone (self._ring is None) mode degenerates to
        the one connection there is."""
        if self._ring is None:
            try:
                await op(await self._single_connection(), None)
            except _SWALLOWABLE_ERRORS as error:
                return [(self._single_address or "?", error)]
            return []

        async def attempt(name: str) -> tuple[str, BaseException | None]:
            try:
                await op(await self._member_connection(name), call.leg_to(name))
            except _SWALLOWABLE_ERRORS as error:
                return name, error
            return name, None

        outcomes = await asyncio.gather(*(attempt(name) for name in self._members))
        return [(name, error) for name, error in outcomes if error is not None]

    def namespace(self, ns: str | bytes) -> Namespace:
        """A lightweight handle scoped to ``ns`` (issue #105): its
        get/get_bytes/set/delete are this client's own, just with every
        key implicitly scoped to ``ns`` — same routing (HRW over
        (namespace, key)), replication fan-out, hedged reads, ``W``
        refresh-and-retry, response tags, and compression as calling this
        client directly. Its clear() (issue #106) fans out across every
        node instead — see _fan_out_clear(). ``ns`` accepts the same
        key-ish types as a key (a ``str`` is UTF-8 encoded); no length
        limit beyond the request-size rules already applied to key+value
        (_check_key).

        ``namespace("")`` returns a handle equivalent to this client
        itself — it hashes and encodes identically to the un-namespaced
        form (the SDK-wide rule that the default namespace always speaks
        the legacy G/S/D frames, never g/s/d), so it is not rejected.

        The handle is cheap (it holds no state of its own beyond the
        namespace bytes and a reference to this client) and shares this
        client's connections; it does not become invalid until this
        client does, at which point its operations raise the same
        AlreadyClosedError get/set/delete already would."""
        return Namespace(self, _to_bytes(ns, "namespace"))

    async def close(self) -> None:
        """Idempotent; later get/set/delete raise AlreadyClosedError. A
        second close() is usually a sign the caller lost track of this
        instance's lifecycle, so — unlike the first — it warns.

        Returns only after every in-flight background replica write has
        finished and the connections are torn down (fire-and-forget replica writes as
        amended by issue #47 item 3 — the drain contract every SDK now
        shares); a coroutine since then, the same shape aiohttp's
        ``ClientSession.close`` has. This SDK also cancels any in-flight
        node-list refresh and waits for any redial (issue #1) to finish
        before returning — a guarantee the other SDKs' close() does not
        make. Cancelled while it waits (``asyncio.wait_for``), it closes the
        connections at once: the writes still in flight fail and are counted
        in ``stats().replica_write_failures``."""
        if self._closed:
            _warn("nanocached: close() called again on an already-closed client")
            return
        self._closed = True
        self._closing.set()
        try:
            await self._drain()
        finally:
            await self._teardown()

    async def _drain(self) -> None:
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()

        # A redial (issue #1) can still be running
        # in the background — it is its own task, which a cancelled
        # caller does not cancel, per the doc comment on _redial —
        # after that caller has already moved on (e.g. a timed-out
        # asyncio.wait_for). Drained here the same way
        # _background_replica_writes already is: awaited (not cancelled),
        # so a redial that's about to succeed still gets to adopt its
        # connection — which _teardown() below then actually closes,
        # rather than leaking it past close() — and so its exception, if
        # any, is retrieved here instead of surfacing later as an
        # "exception was never retrieved" warning with nothing left to
        # report it to.
        #
        # The keepalive and refresh tasks are gathered here too (issue
        # #189): unlike the redials they ARE cancelled, but that
        # cancel() only schedules the cancellation — nothing before this
        # ever awaited the task itself, so without this it stayed
        # pending past close() and the loop teardown that usually follows
        # could log "Task was destroyed but it is pending". gather()'s
        # return_exceptions=True absorbs the resulting CancelledError the
        # same way it absorbs a redial/refresh failure above.
        pending: list[asyncio.Task[Any]] = [*self._redials.values()]
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            pending.append(self._refresh_task)
        if self._keepalive_task is not None:
            pending.append(self._keepalive_task)
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        # Looped, not a single gather: every registration site rechecks
        # self._closed immediately before adding to this set (issue #47
        # audit item 4), so nothing should slip in after it's set above —
        # but draining in a loop, like Go's Close() re-checking its
        # WaitGroup, means anything that did would still be awaited here
        # instead of leaking past close() and surfacing later as an
        # "exception was never retrieved" warning with nothing left to
        # report it to.
        #
        # Each task is removed from the set here, by this loop, before it
        # is awaited — never left to the add_done_callback(discard) hook
        # (issue #65). That hook runs via call_soon, i.e. only when the
        # event loop gets control back; but awaiting an already-finished
        # task (or, on Python 3.12+, a gather() of only finished tasks)
        # completes synchronously without ever yielding to the loop. So
        # a "while set: await gather(set)" whose every member had
        # finished, with their discard hooks still queued, re-checked a
        # never-shrinking set forever — a synchronous spin that froze the
        # whole event loop (every other coroutine in the process, the
        # request-timeout timers, the read loops), not just close().
        await _drain_tasks(self._background_replica_writes)
        await _drain_tasks(self._write_order.waiting)
        await _drain_tasks(self._hedged_reads)

    async def __aenter__(self) -> NanocachedClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def _teardown(self) -> None:
        connections = []
        if self._single is not None:
            self._single.close()
            connections.append(self._single)
        for member in self._members.values():
            if member.connection is not None:
                member.connection.close()
                connections.append(member.connection)
        for retiring in self._retiring:
            retiring.close()
            connections.append(retiring)
        self._retiring = []
        # Reap each connection's read-loop task (issue #412), the same
        # way close() already reaps _keepalive_task/_refresh_task/
        # _redials/_background_replica_writes/_hedged_reads just above —
        # close() alone only closes the writer, which doesn't guarantee
        # the read loop notices and finishes before this coroutine
        # returns.
        if connections:
            await asyncio.gather(*(c.wait_closed() for c in connections), return_exceptions=True)

    # ── Routing and replication ─────────────────────────────────────────

    async def _before_operation(self) -> None:
        if self._closed:
            raise AlreadyClosedError()
        if self._refresh_is_due() and (self._refresh_task is None or self._refresh_task.done()):
            self._start_refresh()

    def _write_call(
        self, namespace: bytes, keys: Sequence[bytes], *, writes: bool = True
    ) -> WriteCall:
        if self._fire_and_forget_replicas:
            return self._write_order.begin(namespace, keys, writes)
        return WriteCall()

    async def _before_touch(self, ttl_seconds: int | None) -> None:
        if ttl_seconds == 0:
            await self._before_operation_on_fresh_list()
        else:
            await self._before_operation()

    async def _before_operation_on_fresh_list(self) -> None:
        if self._closed:
            raise AlreadyClosedError()
        await self._maybe_refresh()

    def _refresh_is_due(self) -> bool:
        return (
            self._ring is not None and time.monotonic() - self._last_fetch >= _NODE_LIST_STALE_AFTER
        )

    def _start_refresh(self) -> asyncio.Task[None]:
        task = asyncio.ensure_future(self._run_refresh())
        self._refresh_task = task
        self._refresh_started = time.monotonic()
        return task

    async def _with_wrong_node_retry(
        self,
        operation: Callable[[], Awaitable[_T]],
        *,
        replay_safe: bool = True,
        call: WriteCall | None = None,
    ) -> _T:
        """Connection-level failures (and `W`) retry once, after a forced
        node-list refresh: the usual cause is a node death that discovery
        has since noticed, so the refresh re-ranks the key onto
        survivors. The retry window for a dead primary is therefore
        bounded by discovery's liveness timeout. Single-node/proxy mode (no
        ring to refresh from) never retries at all.

        ``replay_safe`` (issue #225): True (the default — get/set/delete/
        clear/get_many/set_many all use it) means ``operation`` may be
        safely resent no matter why it failed, because those ops are
        idempotent (or, for clear, already a no-op repeated). incr/CAS/
        delete_if_matches pass False: a ConnectionLostError means
        ``operation``'s own request had already been fully written to
        the wire when the connection died, so the server may have
        already applied it — resending would double an increment or
        misreport an already-successful CAS as a mismatch — so it
        escapes here unretried instead. A plain (non-Lost) ConnectionError
        or WrongNodeError means the request never reached the server at
        all either way, so it retries regardless of ``replay_safe``.

        An ``En`` answer (issues #902, #2183) is final for every request
        kind, as in the Go and Rust SDKs: it arrives as a connection loss
        carrying the rejection as its cause, and the node refuses the
        request itself (a command it does not know, one too large or
        malformed), so a refresh and a second attempt would only get the
        same ``En`` on a new connection. A touch or get_and_touch against
        a node that predates them therefore fails at once. The requests
        pipelined behind the rejected one fail as never sent, not as
        rejected, and keep this retry."""
        try:
            return await operation()
        except (WrongNodeError, ConnectionError, OSError) as error:
            if not replay_safe and isinstance(error, ConnectionLostError):
                raise
            if _rejected_by_server(error):
                raise
            if self._ring is None:
                raise
            if call is not None and _may_have_written(error):
                call.may_have_written = True
            await self._maybe_refresh(force=True)
            try:
                return await operation()
            except (ConnectionError, OSError) as resend_error:
                if not isinstance(error, ConnectionLostError) or isinstance(
                    resend_error, ConnectionLostError
                ):
                    raise
            raise error

    def _owner_names(self, namespace: bytes, key: bytes) -> list[str]:
        """HRW routing over (namespace, key) (issue #105) — an empty
        namespace hashes byte-identically to the pre-namespace form (see
        _hashring.key_hash), so an un-namespaced call site's routing is
        unchanged."""
        assert self._ring is not None
        return self._ring.owners(key, self._replication, namespace=namespace)

    async def _get_from_owners(
        self, namespace: bytes, key: bytes
    ) -> tuple[bytes | None, str | None]:
        """_read() of a plain get, retried once on a refreshed node list."""
        after_refresh = False

        async def attempt() -> tuple[bytes | None, str | None]:
            nonlocal after_refresh
            is_retry, after_refresh = after_refresh, True
            return await self._read(
                namespace, key, lambda connection: connection.get(key, namespace), is_retry
            )

        return await self._with_wrong_node_retry(attempt)

    async def _read(
        self,
        namespace: bytes,
        key: bytes,
        op: Callable[[Connection], Awaitable[_T]],
        after_refresh: bool,
    ) -> tuple[_T, str | None]:
        """The read's result and the node it took for the key's primary
        (None against a single node or a proxy).

        A WrongNodeError ends the walk over the owners, so that the caller
        refreshes the node list. ``after_refresh`` (the retry on the
        refreshed list) moves on to the next owner instead: a node restarted
        on the address of the owner the list still names answers ``W`` while
        a replica holds the key."""
        if self._ring is None:
            return await op(await self._single_connection()), None

        names = self._owner_names(namespace, key)
        if self._read_hedge_after is not None and len(names) > 1:
            # The winning leg's own result, or None for a miss — which
            # every op hedged here also returns for one.
            return cast(_T, await self._read_hedged(key, op, names, after_refresh)), names[0]

        # Owners in rank order; fall through only on failure — a replica
        # hedges against a dead holder, not a miss. Each owner gets one
        # redial-and-resend first (_read_from_owner).
        last_error: Exception | None = None
        for name in names:
            try:
                return await self._read_from_owner(name, op), names[0]
            except (NanocachedError, ConnectionError, OSError) as error:
                if isinstance(error, WrongNodeError) and not after_refresh:
                    raise
                if not isinstance(last_error, WrongNodeError) or isinstance(
                    error, AlreadyClosedError
                ):
                    last_error = error
        raise (
            last_error
            if last_error is not None
            else ConnectFailedError("nanocached: no owner is reachable for this key")
        )

    async def _read_from_owner(self, name: str, op: Callable[[Connection], Awaitable[_T]]) -> _T:
        """Runs the read ``op`` on owner ``name``'s connection, resent once
        on a new connection to the same owner when it fails with a lost
        connection (see _resend_after_redial), as Go's applyReconnecting
        and the Rust, Java and .NET wrappers do (issue #2185): a
        connection the node closed while idle, or one reset under a live
        node, is only discovered by the read on it, and the owner should
        still answer before the read moves on to the next one. A failure
        to get a connection at all (a dead owner, its redial cooldown) is
        raised at once, not dialed twice. Only for reads: a resent read
        has no effect beyond its answer."""
        return await self._reconnecting(lambda: self._member_connection(name), op)

    async def _reconnecting(
        self,
        connection_getter: Callable[[], Awaitable[Connection]],
        op: Callable[[Connection], Awaitable[_T]],
    ) -> _T:
        """_read_from_owner's body, for a caller that already holds the
        connection getter (a get_many chunk)."""
        connection = await connection_getter()
        try:
            return await op(connection)
        except (ConnectionError, OSError) as error:
            if not _resend_after_redial(error):
                raise
        return await op(await connection_getter())

    async def _read_hedged(
        self,
        key: bytes,
        op: Callable[[Connection], Awaitable[object]],
        names: list[str],
        after_refresh: bool,
    ) -> object:
        """Hedged reads (issue #64): one slow — not dead — owner otherwise
        bounds every read that touches it at its full RTT, since the
        sequential path in _read() only moves on to the next owner when
        the current one *fails*. Here the read starts at the primary, and
        if no answer has arrived within ``read_hedge_after`` the same read
        is also sent to the next owner (and so on, one more owner per
        interval); the first answer decides:

        - a hit from any owner is final;
        - a miss is final only from the primary — a replica's miss is
          provisional (it may simply lack a copy) and the primary is still
          waited for, so hedging never turns a hit into a miss; it is
          accepted only once every owner has answered or failed, and
          never on a closed client: a leg that close() ended says nothing
          about its owner, so the read then raises AlreadyClosedError,
          as _read() does;
        - a failure (connection-level or a NanocachedError other than
          WrongNodeError) just hedges onward immediately: the next owner,
          if any, starts right away, even while other legs are still in
          flight. A leg whose connection is lost is first resent once to
          its own owner (_read_from_owner), so that is one failure;
        - WrongNodeError propagates as in _read(), and with
          ``after_refresh`` hedges onward like a failure.

        An owner with _HEDGE_SUSPECT_LATE_LEGS late legs outstanding (see
        _demote_silent_owners) is tried last, while the primary stays the
        owner whose miss is final.

        The losing legs are never cancelled — cancelling mid-write poisons
        a connection (see Connection._request) — but left to finish
        detached in ``_hedged_reads``, their outcome retrieved, and
        drained by close()."""
        hedge_after = self._read_hedge_after
        assert hedge_after is not None
        # A miss is final only from the key's primary, which is tracked by
        # name: `names` below may put a silent owner last.
        primary_name = names[0]
        names = self._demote_silent_owners(names)
        legs: dict[asyncio.Task[object], int] = {}
        late_counted: set[asyncio.Task[object]] = set()

        def start(index: int) -> asyncio.Task[object]:
            # Recheck self._closed immediately before registering, exactly
            # as the fire_and_forget_replicas path does (issue #47 item 4),
            # so a read racing close() can't add a leg that close()'s drain
            # has already passed (issue #91): close() sets self._closed
            # before draining _hedged_reads, and this check-and-add is one
            # synchronous critical section (asyncio is single-threaded), so
            # once self._closed is set no further leg is ever added and the
            # drain sees a set that only shrinks. A read that lost this race
            # fails the same way _before_operation would have.
            if self._closed:
                raise AlreadyClosedError()

            async def leg() -> object:
                return await self._read_from_owner(names[index], op)

            task = asyncio.ensure_future(leg())
            task.add_done_callback(_retrieve_outcome)
            legs[task] = index
            self._hedged_reads.add(task)
            return task

        def detach(tasks: set[asyncio.Task[object]]) -> None:
            # Left in _hedged_reads for close() to drain; removed from it
            # on completion so the set doesn't grow with finished legs.
            # Each leg still running is counted in _detached_hedge_legs
            # until it finishes: that count, not the size of
            # _hedged_reads, is what _MAX_INFLIGHT_HEDGE_LOSER_LEGS bounds.
            for task in tasks:
                task.add_done_callback(self._hedged_reads.discard)
                if not task.done():
                    self._count_detached_leg(task)

        async def resolve_losers(tasks: set[asyncio.Task[object]]) -> None:
            # issue #192: this read has already decided its answer, with
            # `tasks` left running. Normally they're detach()ed — left in
            # the background for close() to eventually drain, same as
            # always. But past _MAX_INFLIGHT_HEDGE_LOSER_LEGS legs already
            # left running that way (self._detached_hedge_legs — the legs
            # of reads still in flight are not accumulation and do not
            # count, so a burst of concurrent reads cannot by itself force
            # every read to wait for its slow loser), further ones are
            # awaited right here instead — the same "fall back to
            # synchronous" shape _dispatch_replica_writes uses past its
            # own cap — so a client issuing many concurrent hedged reads
            # against a slow owner can't accumulate unbounded background
            # legs. Outcomes are ignored either way: a loser's result was
            # never going to be used.
            if not tasks:
                return
            if self._detached_hedge_legs < _MAX_INFLIGHT_HEDGE_LOSER_LEGS:
                detach(tasks)
                return
            for task in tasks:
                self._hedged_reads.discard(task)
            try:
                await asyncio.wait(tasks)
            except asyncio.CancelledError:
                # issue #364, follow-up to #324's fix (PR #352): if this
                # wait itself is what gets cancelled (the caller gave up
                # while we were synchronously joining an over-cap batch),
                # the discard above already ran, so the outer loop's own
                # `except asyncio.CancelledError: detach(pending)` finds
                # these tasks no longer in self._hedged_reads —
                # add_done_callback there just arms a callback on a task
                # that's already absent from the set, a no-op. Re-add them
                # here first so that outer detach() has something to work
                # on, same as an ordinary loser that never hit the cap.
                self._hedged_reads.update(tasks)
                raise

        pending: set[asyncio.Task[object]] = {start(0)}
        next_index = 1
        last_error: Exception | None = None
        replica_missed = False

        try:
            while pending:
                # The hedge interval is waited out while there is another
                # owner to start, and once more for a leg not yet counted
                # as late — the last owner started has no owner after it,
                # but its silence counts like any other's. With every
                # owner started and every leg counted, wait for an answer.
                uncounted = any(task not in late_counted for task in pending)
                timeout = hedge_after if next_index < len(names) or uncounted else None
                done, pending = await asyncio.wait(
                    pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
                )
                if not done:
                    # Hedge interval elapsed with no answer: every leg
                    # still pending is late; then one more owner, if any.
                    for task in pending:
                        if task not in late_counted:
                            late_counted.add(task)
                            self._count_late_leg(names[legs[task]], task)
                    if next_index < len(names):
                        pending.add(start(next_index))
                        next_index += 1
                    continue
                # issue #229: asyncio.wait(FIRST_COMPLETED) can return more
                # than one finished task in `done` (e.g. the primary and a
                # hedge leg failing in the same event-loop tick). Discard all
                # of them from self._hedged_reads up front, before deciding
                # the outcome below — a decisive outcome returns/raises from
                # inside the loop, which would otherwise skip the discard for
                # any task after the one that decided it, leaking it in
                # _hedged_reads until close() and counting it against
                # _MAX_INFLIGHT_HEDGE_LOSER_LEGS.
                for task in done:
                    self._hedged_reads.discard(task)
                # issue #387: a `done` batch can carry more than one
                # DECISIVE outcome at once (e.g. the primary's miss and a
                # replica's hit landing in the same event-loop tick), and
                # set iteration order is arbitrary — deciding on the first
                # task visited used to return None for a key a replica had
                # just answered whenever the primary happened to be
                # visited first, violating the "hedging never turns a hit
                # into a miss" contract above. Evaluate the whole batch
                # first, then decide by the documented priority: a hit
                # from any owner is final; then WrongNodeError propagates
                # (unless after_refresh, when it is a failed leg);
                # only then is the primary's miss accepted as the answer.
                hit_value: object = None
                wrong_node: WrongNodeError | None = None
                primary_missed = False
                failed = 0
                for task in done:
                    index = legs[task]
                    try:
                        value = task.result()
                    except (NanocachedError, ConnectionError, OSError) as error:
                        if isinstance(error, WrongNodeError) and not after_refresh:
                            wrong_node = error
                            continue
                        if not isinstance(last_error, WrongNodeError) or isinstance(
                            error, AlreadyClosedError
                        ):
                            last_error = error
                        failed += 1
                    else:
                        if value is not None:
                            hit_value = value
                        elif names[index] == primary_name:
                            primary_missed = True
                        else:
                            replica_missed = True
                if hit_value is not None:
                    await resolve_losers(pending)
                    return hit_value
                if wrong_node is not None:
                    await resolve_losers(pending)
                    raise wrong_node
                if primary_missed:
                    await resolve_losers(pending)
                    return None
                # A failed leg hedges onward at once: each one is replaced
                # by the next owner right away, even while other legs (a
                # silent primary) are still in flight, rather than waiting
                # out another interval.
                for _ in range(failed):
                    if next_index >= len(names):
                        break
                    pending.add(start(next_index))
                    next_index += 1
                if not pending and next_index < len(names):
                    # Everything so far missed provisionally: the next
                    # owner gets its turn right away.
                    pending.add(start(next_index))
                    next_index += 1
        except asyncio.CancelledError:
            # issue #324: mirrors _write()'s own CancelledError handling
            # (issue #189) — the caller gave up on this call (typically
            # asyncio.wait_for(client.get(...), timeout)) while one or more
            # legs `start()` registered in self._hedged_reads above were
            # still running. Every leg only ever leaves that set via
            # detach() or resolve_losers() below, both reached by the loop
            # body above; cancelling out of the loop — whether at the
            # asyncio.wait() call or at one of the resolve_losers() awaits
            # — used to skip both, so `pending`'s legs stayed registered
            # forever even after they finished running on their own. Past
            # _MAX_INFLIGHT_HEDGE_LOSER_LEGS such leaks, resolve_losers()
            # always takes its over-cap branch and hedging is permanently
            # defeated. detach() here hands each still-running leg in
            # `pending` the same done_callback a normal loser gets under
            # the cap, so it still gets discarded once it finishes, without
            # awaiting it here — cancellation propagates immediately, same
            # as _write()'s primary leg.
            detach(pending)
            raise

        if self._closed:
            raise AlreadyClosedError() from last_error
        if replica_missed:
            return None
        raise (
            last_error
            if last_error is not None
            else ConnectFailedError("nanocached: no owner is reachable for this key")
        )

    def _demote_silent_owners(self, names: list[str]) -> list[str]:
        """``names`` with the owners that have stopped answering (see
        _HEDGE_SUSPECT_LATE_LEGS) moved to the end, order otherwise kept.
        Unchanged when none, or all, of the owners are in that state:
        with no healthy owner to prefer there is nothing to reorder."""
        late = self._late_hedge_legs
        if not late:
            return names
        silent = [n for n in names if late.get(n, 0) >= _HEDGE_SUSPECT_LATE_LEGS]
        if not silent or len(silent) == len(names):
            return names
        return [n for n in names if n not in silent] + silent

    def _count_late_leg(self, name: str, task: asyncio.Task[object]) -> None:
        """Counts ``task`` as a late leg of ``name`` until it finishes,
        however it finishes (a done callback runs exactly once, so no exit
        path of the read can leak the count)."""
        late = self._late_hedge_legs
        late[name] = late.get(name, 0) + 1

        def release(_task: asyncio.Task[object]) -> None:
            remaining = late.get(name, 0) - 1
            if remaining > 0:
                late[name] = remaining
            else:
                late.pop(name, None)

        task.add_done_callback(release)

    def _count_detached_leg(self, task: asyncio.Task[object]) -> None:
        """Counts ``task``, a hedge leg left running by a read that has
        returned, in ``_detached_hedge_legs`` until it finishes (a done
        callback runs exactly once, however it finishes)."""
        self._detached_hedge_legs += 1

        def release(_task: asyncio.Task[object]) -> None:
            self._detached_hedge_legs -= 1

        task.add_done_callback(release)

    def _dispatch_replica_writes(
        self,
        names: list[str],
        op: _ReplicaOp,
        fan: _ReplicaFanout,
        *,
        synchronous: bool = False,
    ) -> list[asyncio.Task[None]]:
        """Admits each name in ``names`` as a replica leg running ``op`` —
        the fan-out machinery shared by _write()'s own replica legs and
        incr()'s result-forwarding replicate step (NanocachedClient.incr,
        issue #129): a leg that fits under fire_and_forget_replicas' own
        _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES cap (and close() hasn't
        started) runs detached in self._background_replica_writes; every
        other leg's task is returned here for the caller to await
        synchronously. Every leg swallows _SWALLOWABLE_ERRORS internally
        and counts it in stats().replica_write_failures (client-side
        replication) — only a genuine programming error can still surface
        in a returned task's result. ``synchronous`` returns every leg to be
        awaited, even with fire_and_forget_replicas.

        A leg that answers ``W`` (issue #2308), or fails with a connection
        error on a member the list no longer names (issue #2332), is
        followed up through ``fan``: a detached leg runs
        _send_to_added_owners itself, an awaited one sets ``fan.refused``
        for the caller's _finish_replica_writes."""

        async def follow_up(detached: bool) -> None:
            if detached:
                if await self._settled_unless_closed(fan.settled) and fan.primary_ok:
                    await self._send_to_added_owners(fan, asyncio.current_task())
            else:
                fan.refused = True

        async def replica_write(name: str, detached: bool) -> None:
            try:
                await op(await self._member_connection(name), fan.call.leg_to(name))
            except _NotAdmittedError:
                return
            except WrongNodeError:
                self._replica_write_failures += 1
                await follow_up(detached)
            except _SWALLOWABLE_ERRORS as error:
                # Swallowed by design (client-side replication): a dead or disagreeing
                # replica leaves the key under-replicated until the next
                # node-list refresh, never fails the write. Counted in
                # stats().replica_write_failures, whether this leg ran
                # synchronously or as a fire_and_forget_replicas
                # background write — both paths share this function. A
                # genuine programming error still escapes this except
                # clause (see the callers' own handling of a returned
                # task's outcome). A connection error on a member the list
                # has since dropped is followed up like a `W` (issue #2332).
                self._replica_write_failures += 1
                if await self._left_the_list(name, error):
                    await follow_up(detached)

        replica_tasks: list[asyncio.Task[None]] = []
        for name in names:
            # Fire-and-forget replica writes: with fire_and_forget_replicas, up to
            # _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES legs — shared with
            # read-repair write-backs, see _background_replica_writes'
            # own comment in __init__ (issue #47 audit item 5) — run in
            # the background instead of being returned for the caller to
            # await. Past that cap, or once close() has started
            # (self._closed, rechecked here immediately before
            # registering the task — close() sets it before draining, so
            # a write still in flight when close() runs must not add an
            # entry that drain has already, or is about to have, taken
            # its snapshot of), further legs fall back to the synchronous
            # path exactly as with the option off.
            if (
                self._fire_and_forget_replicas
                and not synchronous
                and not self._closed
                and len(self._background_replica_writes) < _MAX_INFLIGHT_BACKGROUND_REPLICA_WRITES
            ):
                task = asyncio.ensure_future(replica_write(name, True))
                assert isinstance(fan.call, TrackedWriteCall)
                fan.call.detach(task)
                continue
            replica_tasks.append(asyncio.ensure_future(replica_write(name, False)))
        return replica_tasks

    def _leave_to_background(self, replica_tasks: list[asyncio.Task[None]]) -> None:
        for replica_task in replica_tasks:
            self._background_replica_writes.add(replica_task)
            replica_task.add_done_callback(self._background_replica_writes.discard)

    async def _replica_outcomes(
        self, replica_tasks: list[asyncio.Task[None]]
    ) -> list[BaseException | None]:
        if not replica_tasks:
            return []
        try:
            await asyncio.wait(replica_tasks)
        except asyncio.CancelledError:
            self._leave_to_background(replica_tasks)
            raise
        return await asyncio.gather(*replica_tasks, return_exceptions=True)

    async def _finish_replica_writes(self, fan: _ReplicaFanout, primary_ok: bool) -> None:
        """Issue #2308's follow-up to an awaited replica leg that answered
        ``W``, run once the primary's outcome is known and awaited, so the
        caller's next write to the key is not overtaken by it. Not run when
        the primary failed: the retry over the refreshed list reaches the
        added owners itself, and following up as well would send them the
        write twice, the second copy possibly over a newer concurrent
        write."""
        if fan.refused and primary_ok:
            await self._send_to_added_owners(fan, None)

    async def _send_to_added_owners(
        self, fan: _ReplicaFanout, leg_task: asyncio.Task[Any] | None
    ) -> None:
        """A replica answered ``W`` (issue #2308): it does not own the key
        by its own view of the membership, so the list the write was routed
        by is out of date and an owner the current list names may never
        have been sent it. Forces one refresh (single-flight and spaced
        like every forced refresh) and sends ``fan.op`` to every owner of
        the refreshed list not in ``fan.sent``, claiming them there first.
        One round: a leg that fails, ``W`` included, only counts in
        stats().replica_write_failures. Sends nothing once a later call has
        written the key (issue #2516): with fire_and_forget_replicas an
        added owner may already have acknowledged that write, which this
        older one would overwrite. The follow-up of a detached leg
        (``leg_task``) waits for a later call that has not been answered
        yet (one a call awaits does not, and counts as failed), and is
        checked again as its frame is written (Connection._send): a write
        that starts after that goes out behind it on the same connection."""
        try:
            await self._maybe_refresh(force=True)
        except _SWALLOWABLE_ERRORS:
            return
        if self._ring is None:
            return

        async def leg(name: str) -> None:
            async def send(only: list[int], admit: Admit) -> list[int]:
                try:
                    await fan.op(await self._member_connection(name), admit)
                except _NotAdmittedError:
                    return only
                except _SWALLOWABLE_ERRORS:
                    self._replica_write_failures += 1
                return []

            await self._follow_up(fan.call, leg_task, name, [fan.key], send)

        owners = self._owner_names(fan.namespace, fan.key)
        added = [name for name in owners if name not in fan.sent]
        fan.sent.update(added)
        self._warn_unexpected(
            await asyncio.gather(*(leg(name) for name in added), return_exceptions=True)
        )

    async def _follow_up(
        self,
        call: WriteCall,
        leg_task: asyncio.Task[Any] | None,
        name: str,
        keys: list[bytes],
        send: Callable[[list[int], Admit], Awaitable[list[int]]],
    ) -> None:
        remaining = list(range(len(keys)))
        if not isinstance(call, TrackedWriteCall):
            await send(remaining, None)
            return
        loop = asyncio.get_running_loop()
        give_up_at = loop.time() + _connection._REQUEST_TIMEOUT
        while remaining:
            ready, remaining, wait = call.sort_follow_up(keys, remaining)
            if ready:
                remaining += await send(ready, call.admits(name, [keys[idx] for idx in ready]))
            elif leg_task is None or not self._write_order.park(leg_task, _MAX_WAITING_FOLLOW_UPS):
                self._replica_write_failures += len(remaining)
                return
            elif wait is not None and not await self._settled_unless_closed(
                wait, give_up_at - loop.time()
            ):
                if not self._closed:
                    self._replica_write_failures += len(remaining)
                return

    async def _settled_unless_closed(
        self, settled: asyncio.Event, within: float | None = None
    ) -> bool:
        """Issue #2342: what a detached replica follow-up waits on before it
        sends (its primary's answer, a batch's passes, or, for at most
        ``within`` seconds, a later call of its key), cut short by
        close(). close() drains the detached legs before it closes any
        connection, and closing them is what would fail a primary that has
        not answered, so a leg left waiting would hold close() for the
        primary's whole request timeout. Returns whether to go on: only if
        ``settled`` was set and close() has not started — a closing client
        does not refresh, so the follow-up would send nothing anyway."""
        if not settled.is_set() and not self._closed:
            waits = [
                asyncio.ensure_future(settled.wait()),
                asyncio.ensure_future(self._closing.wait()),
            ]
            try:
                await asyncio.wait(waits, timeout=within, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for wait in waits:
                    wait.cancel()
                await asyncio.gather(*waits, return_exceptions=True)
        return settled.is_set() and not self._closed

    async def _left_the_list(self, name: str, error: BaseException | None) -> bool:
        """Issue #2332: whether a replica leg to ``name`` that failed with
        ``error`` is followed up like one answered ``W``. A refresh that
        drops a member fails the replica legs in flight on its connection;
        the member had left, so it would have answered ``W``. Only
        a connection error counts (not a node's ``En``), and only once the
        list no longer names the member: a leg to a member still listed
        (a dead node discovery has not dropped yet) is left short, as
        before. A refresh in flight on a stale list is waited for: the
        call may have been routed by a list of any age."""
        if not isinstance(error, (ConnectionError, OSError)) or _rejected_by_server(error):
            return False
        task = self._refresh_task
        if self._refresh_is_due() and task is not None and not task.done():
            await asyncio.wait({task})
        return name not in self._members

    @staticmethod
    def _warn_unexpected(outcomes: Sequence[object]) -> None:
        """A follow-up leg handles every expected failure itself; anything
        else escaping one is a bug, warned about like a replica leg's and
        never raised: the primary has already answered, and raising would
        report a completed write as failed."""
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                _warn(f"nanocached: a replica write raised an unexpected error: {outcome!r}")

    def _claim_added_owners(
        self,
        namespace: bytes,
        refused: list[int],
        key_bytes_list: list[bytes],
        sent: _SentByKey,
    ) -> dict[str, list[int]]:
        """For a batch's refused keys (issue #2308): each key's owners on
        the ring in force that are not in its ``sent`` set, claimed there,
        grouped by owner."""
        by_owner: dict[str, list[int]] = {}
        for idx in refused:
            claimed = sent.setdefault(idx, set())
            for name in self._owner_names(namespace, key_bytes_list[idx]):
                if name not in claimed:
                    claimed.add(name)
                    by_owner.setdefault(name, []).append(idx)
        return by_owner

    async def _send_set_keys_to_added_owners(
        self,
        namespace: bytes,
        refused: list[int],
        key_bytes_list: list[bytes],
        value_bytes_list: list[bytes],
        ttl_seconds: int,
        sent: _SentByKey,
        call: WriteCall,
        leg_task: asyncio.Task[Any] | None = None,
    ) -> None:
        """_send_to_added_owners for the keys of a set_many a replica
        refused: one forced refresh for all of them, then each added owner
        gets its keys in ``o`` frames (chunked as usual), since a displaced
        replica refuses its whole share of a batch, not a key or two. A key
        the owner does not store counts in stats().replica_write_failures.
        A key a later call has written since is left out, as in
        _send_to_added_owners."""
        if not refused:
            return
        try:
            await self._maybe_refresh(force=True)
        except _SWALLOWABLE_ERRORS:
            return
        if self._ring is None:
            return

        async def leg(name: str, indices: list[int]) -> None:
            async def send(positions: list[int], admit: Admit) -> list[int]:
                entries, error, failed_at, _sent_end = await self._multi_set_chunked(
                    lambda: self._member_connection(name),
                    namespace,
                    [key_bytes_list[indices[pos]] for pos in positions],
                    [value_bytes_list[indices[pos]] for pos in positions],
                    ttl_seconds,
                    admit,
                )
                done = failed_at if isinstance(error, _NotAdmittedError) else len(positions)
                self._replica_write_failures += sum(entry is not True for entry in entries[:done])
                return positions[done:]

            await self._follow_up(
                call, leg_task, name, [key_bytes_list[idx] for idx in indices], send
            )

        by_owner = self._claim_added_owners(namespace, refused, key_bytes_list, sent)
        self._warn_unexpected(
            await asyncio.gather(
                *(leg(name, indices) for name, indices in by_owner.items()),
                return_exceptions=True,
            )
        )

    async def _send_touch_keys_to_added_owners(
        self,
        namespace: bytes,
        refused: list[int],
        key_bytes_list: list[bytes],
        ttl_seconds: int | None,
        sent: _SentByKey,
        call: WriteCall,
        leg_task: asyncio.Task[Any] | None = None,
    ) -> None:
        """_send_set_keys_to_added_owners for a batched touch: the refused
        keys go to the added owners in ``y`` frames. A key the owner does
        not answer counts in stats().replica_write_failures; a ``W`` it
        records goes nowhere (one round)."""
        if not refused:
            return
        try:
            await self._maybe_refresh(force=True)
        except _SWALLOWABLE_ERRORS:
            return
        if self._ring is None:
            return

        async def leg(name: str, indices: list[int]) -> None:
            async def send(positions: list[int], admit: Admit) -> list[int]:
                entries, error, failed_at, _sent_end = await self._multi_touch_chunked(
                    lambda: self._member_connection(name),
                    namespace,
                    [key_bytes_list[indices[pos]] for pos in positions],
                    ttl_seconds,
                    False,
                    admit,
                )
                done = failed_at if isinstance(error, _NotAdmittedError) else len(positions)
                self._replica_write_failures += sum(
                    pos >= failed_at or entries[pos] is WRONG_NODE for pos in range(done)
                )
                return positions[done:]

            await self._follow_up(
                call, leg_task, name, [key_bytes_list[idx] for idx in indices], send
            )

        by_owner = self._claim_added_owners(namespace, refused, key_bytes_list, sent)
        self._warn_unexpected(
            await asyncio.gather(
                *(leg(name, indices) for name, indices in by_owner.items()),
                return_exceptions=True,
            )
        )

    async def _write(
        self,
        namespace: bytes,
        key: bytes,
        op: Callable[[Connection, Admit], Awaitable[_T]],
        call: WriteCall,
        replica_op: _ReplicaOp | None = None,
        primary_first: bool = False,
    ) -> _T:
        """``replica_op`` (issue #825) is what the non-primary owners are
        sent when it differs from the primary's ``op`` — a get-and-touch
        asks only the primary for the value.

        ``primary_first`` (issue #934) is for a ``ttl_seconds == 0`` touch:
        the primary is sent alone, and the other owners only once it has
        answered. The plain ``t ... 0`` expires the copy it reaches, so
        sent concurrently with a primary leg that then fails before the
        frame left, or answers ``W`` from a stale ring, it would already
        have destroyed the surviving replica's copy by the time the retry
        over the refreshed ring asks that replica, now the primary, for
        the value. A primary that fails or answers ``W`` raises (or, for
        ``W``, returns the wrong-node result) with no replica touched, and
        the retry then runs this same shape again. The replica legs thus
        run after the primary's answer and outside the pipelined-order
        guarantee, the same class as the retry paths."""
        if self._ring is None:
            return await op(await self._single_connection(), None)

        names = self._owner_names(namespace, key)
        if not names:
            raise ConnectFailedError("nanocached: no owner is reachable for this key")
        primary, replicas = names[0], names[1:]
        call.primary = primary

        if primary_first:
            result = await op(await self._member_connection(primary), call.leg_to(primary))
            call.settle(True)
            # The ring in force now, not the one the primary was picked
            # from: a refresh may have landed while its answer was awaited.
            others = [name for name in self._owner_names(namespace, key) if name != primary]
            fan = _ReplicaFanout(namespace, key, replica_op or op, [primary, *others], call, True)
            tasks = self._dispatch_replica_writes(others, replica_op or op, fan)
            self._warn_unexpected(await self._replica_outcomes(tasks))
            await self._finish_replica_writes(fan, True)
            return result

        fan = _ReplicaFanout(namespace, key, replica_op or op, names, call)
        replica_tasks = self._dispatch_replica_writes(replicas, replica_op or op, fan)

        primary_error: BaseException | None = None
        try:
            result = await op(await self._member_connection(primary), call.leg_to(primary))
        except asyncio.CancelledError:
            # The caller gave up on this call (asyncio.wait_for, task
            # cancellation): propagate right away instead of first
            # waiting on every synchronous replica leg below — those
            # finish on their own, and swallow their own failures. But
            # leaving replica_tasks as pure orphans here would break
            # close()'s drain contract (issue #189): they are already-
            # running asyncio Tasks that nothing else references, so a
            # leg that would have succeeded can instead get its
            # connection yanked out from under it by _teardown() once
            # close() runs. Hand them to the same background-replica-
            # write pool close() already drains via
            # _drain_tasks(self._background_replica_writes) — exactly as
            # if fire-and-forget dispatch had picked them up in the
            # first place (_dispatch_replica_writes above) — so close()
            # still waits for them instead of poisoning a write that was
            # already on its way to succeeding.
            self._leave_to_background(replica_tasks)
            fan.settle(False)
            raise
        except BaseException as error:  # decided below, not swallowed
            # result stays unbound: primary_error is raised below.
            primary_error = error
        if primary_error is None:
            call.settle(True)
        fan.settle(primary_error is None)

        replica_bug: BaseException | None = None
        if replica_tasks:
            # replica_write() already fully handles every expected
            # failure internally (caught by _SWALLOWABLE_ERRORS, counted
            # in stats().replica_write_failures, never re-raised), so the
            # only thing that can still escape a task here is a genuine
            # programming error. It must not be silently dropped — but
            # must never override an already-successful primary write
            # (the write happened, so raising here would misreport a
            # completed write as failed): return_exceptions=True keeps
            # that from happening; the bug is only ever surfaced this way
            # — instead of just via a warning — when the primary itself
            # also failed, same as before. Mirrors the TypeScript SDK's
            # writeToOwners: `replicaBug ? replicaBug.reason :
            # primary.error` (see its own comment for the full
            # reasoning). Only the first such bug is surfaced this way,
            # same as TypeScript; any further ones are still warned.
            for outcome in await self._replica_outcomes(replica_tasks):
                if not isinstance(outcome, BaseException):
                    continue
                if primary_error is not None and replica_bug is None:
                    replica_bug = outcome
                else:
                    _warn(f"nanocached: a replica write raised an unexpected error: {outcome!r}")

        await self._finish_replica_writes(fan, primary_error is None)
        if primary_error is not None:
            raise replica_bug if replica_bug is not None else primary_error
        return result

    # ── Lazy redial (issue #1)────────────────────────────────────────

    async def _single_connection(self) -> Connection:
        assert self._single is not None and self._single_address is not None
        if not self._single.closed:
            return self._single
        return await self._redial("", self._single_address)

    async def _member_connection(self, name: str) -> Connection:
        member = self._members.get(name)
        if member is None:
            # Connection-classified (issue #8): the usual cause is a
            # refresh racing this operation, which the retry layer heals.
            raise ConnectFailedError(f"nanocached: {name} has no open connection")
        if member.connection is not None and not member.connection.closed:
            return member.connection
        return await self._redial(name, member.address)

    async def _redial(self, slot: str, address: str) -> Connection:
        """Concurrent requests finding the same dead connection share one
        dial instead of each opening a socket. The shared task itself
        adopts the fresh connection into client state (issue #10): with
        adoption in the awaiting caller, a cancelled caller (e.g.
        asyncio.wait_for around a client call) would abandon the
        dial task's connection unreferenced — a leaked
        socket. For the same reason, the in-flight entry is cleared by
        the dial task's own done-callback rather than by whichever
        awaiter happens to unwind first: if the originating awaiter is
        cancelled while the dial keeps running, the entry
        must stay put until that dial actually finishes, or a later
        caller would start a redundant second dial to the same address.

        A closed client never dials (issue #1612): a request whose
        connection close() poisoned lands here when the retry layer
        reruns it, and must fail as closed at once rather than spend a
        connect deadline dialing a node whose connection would then be
        discarded."""
        if self._closed:
            raise AlreadyClosedError()
        in_flight = self._redials.get(slot)
        if in_flight is not None:
            return await self._redial_outcome(in_flight)

        # Per-address reconnect cooldown: an address whose dial just
        # failed stays "down" for self._reconnect_cooldown seconds, so a
        # burst of calls routed to it — or one call every keep-alive tick
        # — fails immediately with the same error the dial itself
        # produced, instead of each paying another full CONNECT_DEADLINE
        # (5s, _identify.py) in turn.
        cooldown = self._redial_cooldowns.get(address)
        if cooldown is not None:
            until, error = cooldown
            if time.monotonic() < until:
                # Reset the traceback before re-raising: re-raising the
                # *stored* exception instance splices a fresh traceback
                # segment onto it on every cooldown hit, so a burst of
                # calls to a down address (or one per keep-alive tick)
                # would grow it without bound for the life of the
                # cooldown (#96). with_traceback(None) returns the same
                # instance, so the caller still sees its original type
                # and message.
                raise error.with_traceback(None)

        task = asyncio.ensure_future(self._open_and_adopt(slot, address))
        self._redials[slot] = task

        def _on_redial_done(t: asyncio.Task[Connection]) -> None:
            if self._redials.get(slot) is t:
                self._redials.pop(slot, None)
            if t.cancelled():
                return
            error = t.exception()
            if error is not None:
                self._redial_cooldowns[address] = (
                    time.monotonic() + self._reconnect_cooldown,
                    error,
                )
            else:
                self._redial_cooldowns.pop(address, None)

        task.add_done_callback(_on_redial_done)
        return await self._redial_outcome(task)

    async def _redial_outcome(self, redial: asyncio.Task[Connection]) -> Connection:
        await asyncio.wait({redial})
        if redial.cancelled() and self._closed:
            raise AlreadyClosedError()
        return redial.result()

    async def _open_and_adopt(self, slot: str, address: str) -> Connection:
        connection = await self._open_node_connection(address)

        if slot == "":
            if self._single is not None and self._single.closed:
                self._single = connection
                return connection
            if (
                self._single is not connection
                and self._single is not None
                and not self._single.closed
            ):
                connection.close()
                return self._single
            return connection

        current = self._members.get(slot)
        if current is None:
            connection.close()
            raise ConnectFailedError(f"nanocached: {slot} left the cluster while reconnecting")
        if current.connection is None or current.connection.closed:
            current.connection = connection
            return connection
        if current.connection is not connection:
            connection.close()
        return current.connection

    async def _open_node_connection(self, address: str) -> Connection:
        if self._closed:
            raise AlreadyClosedError()
        node_host, node_port = split_host_port(address)
        try:
            identified = await connect_and_identify(
                node_host, node_port, self._auth_secret, self._ssl_context
            )
        except (NanocachedError, OSError) as error:
            # SDK proxy mode (issue #122) reconnect: this is only ever
            # reached via _redial("", self._single_address) — "first
            # retry the same proxy (it may have restarted)" — so a dial
            # failure here specifically means *that* retry just failed;
            # fall back to re-fetching the roster and picking another,
            # instead of endlessly retrying a proxy that may be gone for
            # good. The `address == self._single_address` guard is belt
            # and braces: in via_proxy mode this method is never called
            # any other way (there are no cluster members to redial), but
            # matching only the pinned address keeps that assumption from
            # silently mattering here.
            if self._via_proxy and address == self._single_address:
                try:
                    return await self._reconnect_via_new_proxy()
                except HandshakeProtocolError as proxy_error:
                    raise _handshake_failure_as_connect_failed(
                        address, proxy_error
                    ) from proxy_error
            converted = _handshake_failure_as_connect_failed(address, error)
            if converted is error:
                raise
            raise converted from error
        if not isinstance(identified, NodeTarget):
            raise ConnectFailedError(f"nanocached: {address} no longer identifies as a cache node")
        if self._closed:
            identified.writer.close()
            raise AlreadyClosedError()
        return self._new_connection(identified.reader, identified.writer, identified.tagged)

    # ── Node-list refresh ────────────────────────────────────────────

    async def _maybe_refresh(self, force: bool = False) -> None:
        # A closed client never refreshes (issue #1673): a request that
        # close() poisoned reaches here from the retry layer, and a refresh
        # would spend a discovery dial (up to the connect deadline against
        # one that never answers) before the request could fail as closed.
        # The retry that follows fails at the redial's own closed check.
        if self._closed:
            return
        if self._ring is None:
            return
        if not force and not self._refresh_is_due():
            return

        # What the caller saw when it decided to refresh. A forced
        # refresh exists because an operation just failed against the
        # current node list, so a fetch that began before that failure
        # (say, the 30 s stale check's, already past its discovery read
        # when the node died) would install the very list that failed and
        # send the retry back to it. Such a refresh is waited out and a
        # fresh one runs after it — never concurrently, since both write
        # the member table. Forced callers that arrive while the fresh one
        # runs share it. (issue #1200)
        #
        # Forced refreshes are also at least _FORCED_REFRESH_MIN_INTERVAL
        # apart (issue #1529). A forced caller that finds the last refresh
        # finished within that interval reuses its result: the retry that
        # follows still runs, it just does not open another discovery
        # connection to learn the same list. One that had to wait out an
        # older in-flight refresh may not reuse it (that one began before
        # its failure), so it waits for the interval to pass and then runs
        # a fresh refresh, which the callers arriving meanwhile share.
        observed = time.monotonic()
        waited_out_older_refresh = False
        while True:
            if self._closed:
                return
            task = self._refresh_task
            if task is None or task.done():
                if force:
                    remaining = (
                        self._refresh_finished + _FORCED_REFRESH_MIN_INTERVAL - time.monotonic()
                    )
                    if remaining > 0:
                        if not waited_out_older_refresh:
                            return
                        await asyncio.sleep(remaining)
                        continue
                task = self._start_refresh()
            elif force and self._refresh_started < observed:
                # wait() neither raises the old refresh's error (its own
                # callers get it) nor cancels it if we are cancelled.
                await asyncio.wait({task})
                waited_out_older_refresh = True
                continue
            await asyncio.wait({task})
            if not task.cancelled():
                task.result()
            return

    async def _run_refresh(self) -> None:
        """_refresh_node_list(), recording when it ended. The end time is
        set here, in the refresh task's last step, not from a done callback:
        a callback runs one loop iteration after the task completed, and a
        forced caller scheduled in between would see ``task.done()`` with
        the previous end time, find the interval already passed and start
        another refresh right behind this one (issue #1607). A cancelled
        refresh records nothing."""
        cancelled = False
        try:
            await self._refresh_node_list()
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            if not cancelled:
                self._refresh_finished = time.monotonic()

    async def _refresh_node_list(self) -> None:
        cluster = await self._fetch_node_list()
        if cluster is None:
            self._last_fetch = time.monotonic()
            # No address produced a usable node list (unreachable, not a
            # discovery server, or an empty roster): one failed refresh,
            # however many addresses were tried, as in the Go and Rust SDKs.
            self._refresh_failures += 1
            return

        nodes = _dedupe_discovered_nodes(cluster.nodes)
        by_name = {node.name: node for node in nodes}

        new_nodes = []
        for node in nodes:
            existing = self._members.get(node.name)
            if existing is not None:
                existing.address = node.address
                continue
            new_nodes.append(node)

        async def dial(
            node: DiscoveredNode,
        ) -> tuple[DiscoveredNode, NodeTarget | ClusterTarget | BaseException]:
            try:
                node_host, node_port = split_host_port(node.address)
                target = await connect_and_identify(
                    node_host, node_port, self._auth_secret, self._ssl_context
                )
            except _SWALLOWABLE_ERRORS as error:
                # Same rationale as _fetch_node_list: never fail the
                # caller over a refresh-time connect failure. A genuine
                # programming error (anything outside _SWALLOWABLE_ERRORS)
                # still propagates and fails this refresh.
                return node, _handshake_failure_as_connect_failed(node.address, error)
            return node, target

        # Dialed concurrently, like _open_cluster (issue #190) — a
        # sequential loop here meant several nodes joining at once, with
        # one of them slow or unreachable, stalled every operation
        # waiting on _before_operation()'s refresh for up to
        # N * dial timeout. A failed/slow dial of one node must not delay
        # installing the others, mirrored from _open_cluster's own
        # per-node outcome handling below.
        outcomes = await _dial_roster(new_nodes, dial)

        if self._closed:
            # close() ran while we were dialing (issue #10): installing
            # any of these sockets now would leak them, so every one that
            # did connect is closed instead, none of them installed.
            for _, outcome in outcomes:
                if isinstance(outcome, NodeTarget):
                    outcome.writer.close()
            return

        # Departed members are dropped here, in the same await-free section
        # that installs the new ones and swaps the ring, not before the
        # dials above: removing them first left the old ring routing keys
        # to members that were no longer there for as long as the dials
        # took (up to the connect timeout), failing those requests with
        # "no connection". Until this point the old members and the old
        # ring stay consistent with each other and keep serving.
        self._retiring = [retiring for retiring in self._retiring if not retiring.closed]
        for name in list(self._members):
            if name not in by_name:
                stale = self._members[name].connection
                if stale is not None:
                    stale.close_after_unrepeatable_replies()
                    if not stale.closed:
                        self._retiring.append(stale)
                del self._members[name]

        for node, outcome in outcomes:
            # Refresh is opportunistic/best-effort and must never fail the
            # caller's operation (client-side replication's
            # eventual-consistency model), so a node that can't be dialed
            # here is not a refresh failure (the node list itself was
            # fetched) and is still installed — without a connection and with its reconnect
            # cooldown armed, exactly like _open_cluster (issue #67): the
            # ring must hold every listed node, or this client routes the
            # keys near it differently from every peer that did reach it
            # (R=1 keys sent to a non-owner, R>=2 writes skipping the
            # listed owner). Its next use redials it once the cooldown has
            # passed.
            if not isinstance(outcome, NodeTarget):
                error = (
                    outcome
                    if isinstance(outcome, Exception)
                    # A ConnectionError, like a dead address's: only those
                    # make an operation routed here refresh and reroute
                    # (_with_wrong_node_retry).
                    else ConnectFailedError(
                        f"nanocached: {node.address} does not identify as a cache node"
                    )
                )
                self._members[node.name] = _Member(node.address, None)
                self._redial_cooldowns[node.address] = (
                    time.monotonic() + self._reconnect_cooldown,
                    error,
                )
                continue
            self._members[node.name] = _Member(
                node.address, self._new_connection(outcome.reader, outcome.writer, outcome.tagged)
            )

        if self._closed:
            await self._teardown()
            return

        # Drop reconnect-cooldown entries for addresses whose owning node
        # has left the cluster: in a churny deployment (a fresh IP:port on
        # every restart) they would otherwise accumulate one dead entry
        # per departed address forever (#96).
        live_addresses = {node.address for node in cluster.nodes}
        for cooled_address in list(self._redial_cooldowns):
            if cooled_address not in live_addresses:
                del self._redial_cooldowns[cooled_address]

        self._ring = HashRing(list(self._members))
        self._replication = cluster.replication
        self._last_fetch = time.monotonic()

    def _addresses_from_last_answered(self) -> list[tuple[int, tuple[str, int]]]:
        indexed = list(enumerate(self._addresses))
        return indexed[self._preferred_address :] + indexed[: self._preferred_address]

    async def _fetch_node_list(self) -> ClusterTarget | None:
        """Walks every address (discovery HA); None means keep the last-known
        list. Failures here are silent by design — refresh is
        opportunistic/best-effort and must never fail the caller's
        operation (client-side replication's eventual-consistency model), so behavior is
        unchanged either way, it just happens without a warning. A None
        result is counted once in stats().refresh_failures by
        _refresh_node_list, however many addresses failed."""
        for index, (address_host, address_port) in self._addresses_from_last_answered():
            try:
                identified = await connect_and_identify(
                    address_host, address_port, self._auth_secret, self._ssl_context
                )
            except _SWALLOWABLE_ERRORS:
                # A genuine programming error still propagates.
                continue
            if isinstance(identified, NodeTarget):
                identified.writer.close()
                continue
            if not identified.nodes:
                continue
            self._preferred_address = index
            return identified
        return None

    # ── keep-alive ─────────────────────────────────────────────────

    def _start_keepalive(self) -> None:
        # Always on, with an internal interval (issue #27): half the
        # server's 60s idle timeout. Each tick pings every connection idle
        # for at least half an interval (issue #1894), so a healthy
        # connection goes at most 1.5 intervals (45s) without traffic —
        # 15s short of the server's cutoff, far more than this loop's
        # sleep() drift. Module-level only so tests can shorten it.
        interval = _KEEPALIVE_INTERVAL

        async def ping(connection: Connection) -> None:
            try:
                # Any parseable reply proves liveness — `N`, or `W` from a
                # non-owner — and resets the idle timer. G refreshes the
                # server's LRU recency of whatever key it names, which is
                # exactly why _KEEPALIVE_KEY has to be a sequence reserved
                # by the SDKs: a real application key would have had its
                # recency silently reset every tick.
                await connection.get(_KEEPALIVE_KEY)
            except _SWALLOWABLE_ERRORS:
                # issue #192: narrowed from a bare `except Exception` — a
                # keepalive ping is best-effort and a dead/flaky
                # connection is expected, but this loop shouldn't also
                # hide a bug elsewhere in get()'s own code by swallowing
                # every exception it could ever raise.
                pass

        async def ping_loop() -> None:
            # One task per connection, not awaited by the loop: pings run
            # concurrently (as in the Go SDK, issue #192), and a half-open
            # node whose ping blocks until the 30s request timeout no
            # longer holds the others back — with the pings run in turn
            # (or just joined each round) the healthy nodes' next ping
            # slid out to about 60s idle, the server's idle limit.
            pings: dict[Connection, asyncio.Task[None]] = {}
            try:
                while not self._closed:
                    await asyncio.sleep(interval)
                    for connection, task in list(pings.items()):
                        if task.done():
                            del pings[connection]
                            # A non-network error from a ping still ends
                            # this loop with that exception (issue #192).
                            task.result()
                    connections = (
                        [self._single]
                        if self._single is not None
                        else [
                            member.connection
                            for member in self._members.values()
                            if member.connection is not None
                        ]
                    )
                    for connection in connections:
                        if connection is None or connection.closed:
                            continue  # dead connections stay lazy, redialed on use
                        if connection in pings:
                            continue  # its last ping is still waiting on a hung node
                        # Issue #1894: skip only a connection used within
                        # the last half interval. Skipping every one idle
                        # for less than a full interval left a connection
                        # used just after a tick unpinged until almost two
                        # intervals — the server's 60s idle limit — so the
                        # sleep() drift alone let the server close it.
                        if connection.idle_seconds() < interval / 2:
                            continue  # real traffic already reset the server's timer
                        pings[connection] = asyncio.ensure_future(ping(connection))
            finally:
                for task in pings.values():
                    task.cancel()
                await asyncio.gather(*pings.values(), return_exceptions=True)

        self._keepalive_task = asyncio.ensure_future(ping_loop())


class Namespace:
    """A lightweight, namespace-scoped view of a NanocachedClient (issue
    #105, SDK parity issue #25) — returned by NanocachedClient.namespace(),
    see its docstring for the full contract. Holds nothing but the owning
    client and the namespace's already-encoded bytes; every operation just
    forwards to that client's own (namespace, key)-taking internals
    (_get_bytes/_get/_set/_delete), so this never duplicates the client's
    networking, routing, replication, or retry logic — it only ever
    supplies a namespace those already know how to carry."""

    def __init__(self, client: NanocachedClient, namespace: bytes) -> None:
        self._client = client
        self._namespace = namespace

    @property
    def namespace(self) -> bytes:
        """The raw bytes this handle scopes every key to — the same bytes
        that go on the wire and into HRW routing. Useful for the
        framework adapters built on top of this handle (#107/#108)."""
        return self._namespace

    async def get_bytes(self, key: str | bytes) -> bytes | None:
        """Same as NanocachedClient.get_bytes(), scoped to this namespace."""
        return await self._client._get_bytes(self._namespace, key)

    async def get_with_token(self, key: str | bytes) -> tuple[bytes, str] | None:
        """Same as NanocachedClient.get_with_token(), scoped to this
        namespace (issue #141)."""
        return await self._client._get_with_token(self._namespace, key)

    async def get(self, key: str | bytes) -> str | None:
        """Same as NanocachedClient.get(), scoped to this namespace."""
        return await self._client._get(self._namespace, key)

    async def set(self, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0) -> None:
        """Same as NanocachedClient.set(), scoped to this namespace."""
        await self._client._set(self._namespace, key, value, ttl_seconds=ttl_seconds)

    async def delete(self, key: str | bytes) -> bool:
        """Same as NanocachedClient.delete(), scoped to this namespace."""
        return await self._client._delete(self._namespace, key)

    async def get_many_bytes(self, keys: Sequence[str | bytes]) -> dict[str | bytes, bytes]:
        """Same as NanocachedClient.get_many_bytes(), scoped to this
        namespace (issues #128/#150/#151)."""
        return await self._client._get_many_bytes(self._namespace, keys)

    async def get_many(self, keys: Sequence[str | bytes]) -> dict[str | bytes, str]:
        """Same as NanocachedClient.get_many(), scoped to this namespace
        (issues #128/#150/#151)."""
        return await self._client._get_many(self._namespace, keys)

    async def set_many(self, values: Mapping[_Key, str | bytes], *, ttl_seconds: int = 0) -> None:
        """Same as NanocachedClient.set_many(), scoped to this namespace
        (issues #128/#150/#151)."""
        await self._client._set_many(self._namespace, values, ttl_seconds=ttl_seconds)

    async def touch_many(
        self, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, bool]:
        """Same as NanocachedClient.touch_many(), scoped to this namespace
        (issue #871)."""
        return await self._client._touch_many(self._namespace, keys, ttl_seconds)

    async def get_many_and_touch_bytes(
        self, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, bytes]:
        """Same as NanocachedClient.get_many_and_touch_bytes(), scoped to
        this namespace (issue #871)."""
        return await self._client._get_many_and_touch_bytes(self._namespace, keys, ttl_seconds)

    async def get_many_and_touch(
        self, keys: Sequence[str | bytes], ttl_seconds: int | None
    ) -> dict[str | bytes, str]:
        """Same as NanocachedClient.get_many_and_touch(), scoped to this
        namespace (issue #871)."""
        return await self._client._decode_batch(
            self._client._get_many_and_touch_bytes(self._namespace, keys, ttl_seconds),
            lenient=ttl_seconds == 0,
        )

    async def incr(self, key: str | bytes, delta: int = 1) -> int | None:
        """Same as NanocachedClient.incr(), scoped to this namespace
        (issue #129) — including its CompressionIncompatibleError on a
        compress-enabled client (issue #321)."""
        return await self._client._incr(self._namespace, key, delta)

    async def decr(self, key: str | bytes, delta: int = 1) -> int | None:
        """Same as NanocachedClient.decr(), scoped to this namespace
        (issue #129) — including its CompressionIncompatibleError on a
        compress-enabled client (issue #321)."""
        return await self._client._incr(self._namespace, key, -delta)

    async def put_if_absent(
        self, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0
    ) -> bool:
        """Same as NanocachedClient.put_if_absent(), scoped to this
        namespace (issue #141)."""
        return await self._client._cas_set(self._namespace, key, value, CAS_ABSENT, ttl_seconds)

    async def replace_if_present(
        self, key: str | bytes, value: str | bytes, *, ttl_seconds: int = 0
    ) -> bool:
        """Same as NanocachedClient.replace_if_present(), scoped to this
        namespace (issue #141)."""
        return await self._client._cas_set(self._namespace, key, value, CAS_PRESENT, ttl_seconds)

    async def replace(
        self, key: str | bytes, token: str, new_value: str | bytes, *, ttl_seconds: int = 0
    ) -> bool:
        """Same as NanocachedClient.replace(), scoped to this namespace
        (issue #141)."""
        return await self._client._cas_set(
            self._namespace, key, new_value, _check_token(token), ttl_seconds
        )

    async def delete_if_matches(self, key: str | bytes, token: str) -> bool:
        """Same as NanocachedClient.delete_if_matches(), scoped to this
        namespace (issue #141)."""
        return await self._client._cas_delete(self._namespace, key, token)

    async def touch(self, key: str | bytes, ttl_seconds: int | None) -> bool:
        """Same as NanocachedClient.touch(), scoped to this namespace
        (issue #825)."""
        return await self._client._touch(self._namespace, key, ttl_seconds)

    async def get_and_touch_bytes(self, key: str | bytes, ttl_seconds: int | None) -> bytes | None:
        """Same as NanocachedClient.get_and_touch_bytes(), scoped to this
        namespace (issue #825)."""
        return await self._client._get_and_touch_bytes(self._namespace, key, ttl_seconds)

    async def get_and_touch(self, key: str | bytes, ttl_seconds: int | None) -> str | None:
        """Same as NanocachedClient.get_and_touch(), scoped to this
        namespace (issue #825)."""
        return await self._client._get_and_touch(self._namespace, key, ttl_seconds)

    async def clear(self) -> None:
        """Drops every entry in this namespace, on every node (issue
        #106) — namespace(""), the handle equivalent to the client
        itself, clears the default namespace rather than being rejected.
        See NanocachedClient.clear_all() for the whole-store flush
        counterpart, and _fan_out_clear() for the fan-out and failure
        semantics both share."""
        await self._client._clear(self._namespace)
