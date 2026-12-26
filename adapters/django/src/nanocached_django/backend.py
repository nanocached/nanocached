"""``django.core.cache.backends.base.BaseCache`` on top of the nanocached
Python SDK (issue #108, following the Spring adapter's #107 pattern) —
one ``NanocachedCache`` instance is one namespace (``OPTIONS.NAMESPACE``,
default ``"django"``), so ``clear()`` is that namespace's ``CLEAR`` and
never the whole store, and two aliases with different namespaces never
collide even when they share a node (issue #105/#106; see
``nanocached.Namespace``).

The sync/async bridge: Django's cache SPI is sync, the SDK is
asyncio-only. Backend instances with the same connection options share
one dedicated daemon-thread event loop and client (a ``_Bridge``; Django
builds a fresh instance per thread or ASGI request context, so a bridge
per instance would leak a thread and its sockets per request), started
lazily on first use and driven from any calling thread via
``asyncio.run_coroutine_threadsafe`` — never ``asyncio.run()`` per call,
which would reconnect the SDK client (and redo its handshake) on every
single cache operation instead of reusing one persistent connection.
Django's own ``aget``/``aset``/... come for free from ``BaseCache``'s
``sync_to_async(..., thread_sensitive=True)`` wrappers around the sync
methods below, so this module implements no native async path itself —
doing so would just be a second bridge fighting the first.

Lifecycle note: Django connects ``close_caches()`` to the
``request_finished`` signal unconditionally (``django/core/cache/
__init__.py``), which calls ``.close()`` on every cache alias a thread has
already touched — after every single request. Honoring that literally
would tear down and re-open this backend's loop thread and SDK connection
(TCP + auth, plus a discovery refresh in cluster mode) once per request,
defeating the persistent connections the whole client design is built
around. So, like django-redis, ``close()`` is a no-op by default; opt in
to per-request teardown with ``OPTIONS: {"CLOSE_ON_REQUEST": True}`` if
short-lived processes matter more than connection reuse (such an instance
keeps a private bridge, so closing it can't disturb other threads), and
use ``shutdown()`` for the explicit, unconditional teardown (tests; it
applies to every instance sharing the bridge). Shared bridges are also
shut down at interpreter exit.
"""

from __future__ import annotations

import asyncio
import atexit
import concurrent.futures
import enum
import math
import os
import pickle
import re
import threading
import weakref
from collections.abc import Callable, Coroutine, Iterable, Mapping
from typing import Any, Final, Literal, TypeVar

from django.core.cache.backends.base import DEFAULT_TIMEOUT, BaseCache
from django.core.exceptions import ImproperlyConfigured
from nanocached import (
    CompressionIncompatibleError,
    Namespace,
    NanocachedClient,
    PartialConnectionLostError,
    PartialSetConnectionLostError,
    PartialWrongNodeError,
)

_T = TypeVar("_T")

# OPTIONS.NAMESPACE default — every key this backend touches lives under
# this namespace unless the CACHES entry overrides it (issue #105).
_DEFAULT_NAMESPACE = "django"

# issue #231: every other adapter exposes at least tls/ca/compress, but
# this one only ever read NAMESPACE/SECRET/CLOSE_ON_REQUEST, leaving a
# Django deployment stuck on plaintext with no way to opt into TLS,
# compression, fire-and-forget replication, read repair, hedged reads or
# a non-default reconnect cooldown. Maps each upper-case OPTIONS key onto
# the NanocachedClient.connect() keyword it forwards to — see that
# method's signature (sdk/python/src/nanocached/_client.py) for what each
# one does and its type/default. Deliberately does *not* include
# ``via_proxy``: that flag changes which roster connect() fetches
# (proxies vs. nodes) rather than tuning an established connection, and
# LOCATION already tells this backend which addresses it was given, so
# there's no Django-level concept it would attach to.
_CONNECT_OPTION_KWARGS: dict[str, str] = {
    "TLS": "tls",
    "CA": "ca",
    "COMPRESS": "compress",
    "COMPRESSION_THRESHOLD": "compression_threshold",
    "FIRE_AND_FORGET_REPLICAS": "fire_and_forget_replicas",
    "READ_REPAIR": "read_repair",
    "READ_HEDGE_AFTER": "read_hedge_after",
    "RECONNECT_COOLDOWN": "reconnect_cooldown",
    "DISABLE_RECONNECT_COOLDOWN": "disable_reconnect_cooldown",
}

# Every OPTIONS key this backend reads, plus the ones Django's own
# ``BaseCache`` reads (``MAX_ENTRIES``/``CULL_FREQUENCY``, either case; they
# mean nothing to nanocached but are valid in any CACHES entry). A key outside
# this set is a mistake, and it must not be ignored quietly: ``"Tls": True``
# would otherwise leave TLS off and send the secret in the clear.
_KNOWN_OPTION_KEYS: frozenset[str] = frozenset(
    {
        "NAMESPACE",
        "SECRET",
        "CLOSE_ON_REQUEST",
        "MAX_ENTRIES",
        "max_entries",
        "CULL_FREQUENCY",
        "cull_frequency",
    }
    | set(_CONNECT_OPTION_KWARGS)
)

# issue #185: how many times _run() re-tries _ensure_started() when a
# concurrent shutdown()/close() raced it out from under a snapshot of
# (loop, namespace handle) — see _run()'s own docstring. One retry covers
# every realistic interleaving (shutdown() only runs on explicit request);
# a small bound just avoids ever looping forever if something pathological
# keeps shutting the backend down between every attempt.
_RUN_RECONNECT_ATTEMPTS = 3

_MAX_CONCURRENT_DELETES = 400


# get_backend_timeout()'s sentinel for "don't cache this": Django's
# timeout=0 (or a negative timeout) means "expire immediately", but
# nanocached's wire TTL uses the *opposite* polarity — 0 there means "no
# expiry" (see NanocachedClient.set's docstring) — so there is no wire TTL
# that means "expire immediately" and this case can't be forwarded as a
# TTL at all. Distinguished from a real ttl_seconds int (which is always
# >= 1 once this sentinel doesn't apply) with `is`, the same way Django's
# own DEFAULT_TIMEOUT sentinel is compared.
class _Sentinel(enum.Enum):
    # A one-member enum rather than a bare object(), so a type checker can
    # narrow ``wire_ttl is _DO_NOT_CACHE`` (PEP 484's sentinel pattern).
    DO_NOT_CACHE = enum.auto()


_DO_NOT_CACHE: Final = _Sentinel.DO_NOT_CACHE

# The largest TTL the wire carries (the SDK validates ``0 <= ttl <= 2**64 -
# 1``). A longer Django timeout is not an error: BaseCache/LocMemCache just
# add it to time.time() and never expire the entry (``float("inf")``
# included), and 2**64 seconds is ~5.8e11 years, so get_backend_timeout()
# sends those as "no expiry" rather than failing in math.ceil()/the SDK.
_MAX_WIRE_TTL = 2**64 - 1

_ADDRESS_SPLIT_RE = re.compile(r"[;,]")

# Issue #129: INCR needs a real counter on the wire, and a pickled int
# isn't one — the server can't add to an opaque pickle stream. So a
# plain ``int`` value (``bool`` excluded: Django, like Python, treats
# booleans as their own type, not a number a counter makes sense for) is
# stored as INCR's own canonical decimal-ASCII grammar instead of
# pickled; everything else keeps the existing pickle round trip.
#
# The two encodings never collide: pickle protocol 2+ (Python 3's
# ``HIGHEST_PROTOCOL`` always is) begins every stream with the PROTO
# opcode, ``0x80`` — a byte that can never appear in an ASCII decimal
# integer — so ``get()`` can tell which decoder to use just by looking
# at the stored bytes, with no extra marker byte needed. This also means
# a value written by an un-upgraded peer, or from before this change,
# still decodes correctly: its pickled ints just keep unpickling.
_DECIMAL_INT_RE = re.compile(rb"^-?(0|[1-9]\d*)$")

# The wire counter is a signed 64-bit integer. A Python ``int`` outside
# that range cannot be incremented anyway, and ``str()`` on a very large
# one trips CPython's int-to-decimal conversion limit (4300 digits by
# default) with a ``ValueError`` before anything is sent — so only ints
# the counter could actually hold take the decimal fast path; the rest
# are pickled like any other value, which has no size limit of its own.
_MIN_I64 = -(2**63)
_MAX_I64 = 2**63 - 1


def _is_counter_value(value: object) -> bool:
    # Exactly ``int`` — not a subclass (issue #392): ``IntEnum``/
    # ``IntFlag`` (including Django's own ``models.IntegerChoices``)
    # would round-trip through the decimal fast path as a plain ``int``,
    # silently losing enum identity (``.label``, ``isinstance`` checks).
    # Such values take the pickle path instead, which preserves their
    # type; ``incr()``/``decr()`` keep requiring plain-int counters,
    # matching django.core.cache's own semantics. ``bool`` is excluded
    # for free — it's an ``int`` subclass too.
    return type(value) is int and _MIN_I64 <= value <= _MAX_I64


def _encode_value(value: object) -> bytes:
    if _is_counter_value(value):
        return str(value).encode("ascii")
    return pickle.dumps(value, pickle.HIGHEST_PROTOCOL)


def _decode_value(raw: bytes) -> object:
    if _DECIMAL_INT_RE.match(raw):
        return int(raw)
    return pickle.loads(raw)


async def _delete_all(handle: Namespace, cache_keys: list[str]) -> None:
    """``delete_many``'s fan-out (issue #233): the keys' ``delete()``
    calls dispatched concurrently on ``handle``'s own event loop, at most
    ``_MAX_CONCURRENT_DELETES`` at a time, in the one coroutine ``_run``
    awaits. The loop is shared by every thread's cache calls, so one task
    per key of a large batch would hold all of them up (issue #2526).
    When every delete of a chunk fails with a connection error, the rest
    are not sent: each further chunk could wait out another timeout.

    Issue #332: ``return_exceptions=True`` so one leg raising doesn't stop
    ``gather`` from waiting on the rest — plain ``gather`` re-raises the
    first exception as soon as it's seen, before the other already-running
    deletes are ever awaited, so their outcomes (including further
    exceptions) are never observed here. That leaves this coroutine
    returning while sibling deletes may still be in flight against the
    node — an ambiguous state for a fan-out that's supposed to mean "all of
    these are gone". Waiting for every leg first, then re-raising, matches
    ``set_many``'s convention on this same class (see its comment): a
    partial failure isn't collected per-key (``BaseCache.delete_many`` has
    no per-key return value to collect it into, unlike ``set_many``), it
    raises — just only after every leg has actually finished."""
    first_failure: BaseException | None = None
    for start in range(0, len(cache_keys), _MAX_CONCURRENT_DELETES):
        chunk = cache_keys[start : start + _MAX_CONCURRENT_DELETES]
        results = await asyncio.gather(
            *(handle.delete(cache_key) for cache_key in chunk), return_exceptions=True
        )
        if first_failure is None:
            first_failure = next((r for r in results if isinstance(r, BaseException)), None)
        if all(isinstance(result, ConnectionError) for result in results):
            break
    if first_failure is not None:
        raise first_failure


async def _get_many_bytes_resolved(
    handle: Namespace, cache_keys: list[str | bytes]
) -> dict[str | bytes, bytes]:
    """``get_many_bytes``, but retrying a mid-batch partial failure's
    still-unresolved remainder once instead of discarding an otherwise-
    successful batch (issue #439, mirroring cache-manager's
    ``mgetResolved`` and jcache's ``getManyBytesResolvingWrongNode``
    — see ``adapters/cache-manager/src/store.ts`` and
    ``adapters/jcache/.../NanocachedCache.java``).

    ``PartialWrongNodeError`` (a ring reconfiguration left some keys
    still wrong-node after the SDK's own one bounded refresh-and-retry)
    and ``PartialConnectionLostError`` (a later chunk's connection
    failure after an earlier one already resolved, single-node/proxy
    mode only) both carry ``partial_values`` for what DID resolve —
    without this, either would propagate straight out of ``get_many``
    and throw away every value the batch DID manage to fetch. This
    retries exactly the keys still missing from ``partial_values`` once
    and merges the result; a second failure of either kind propagates
    unchanged rather than being silently swallowed into a false miss.

    A *plain* ``WrongNodeError`` (single-node/proxy mode's immediate
    ``W``, with nothing yet resolved) is deliberately not caught here:
    there is no ring to retry against in that mode, so a retry couldn't
    behave any differently — it propagates exactly as before."""
    try:
        return await handle.get_many_bytes(cache_keys)
    except (PartialWrongNodeError, PartialConnectionLostError) as error:
        resolved = error.partial_values
        remaining = [key for key in cache_keys if key not in resolved]
        if not remaining:
            return resolved
        retried = await handle.get_many_bytes(remaining)  # a second failure propagates as-is
        merged = dict(resolved)
        merged.update(retried)
        return merged


async def _set_many_resolved(
    handle: Namespace, payload: Mapping[str | bytes, str | bytes], ttl_seconds: int
) -> None:
    """``set_many``, but retrying a mid-batch partial failure's
    remainder once instead of failing an otherwise-successful batch
    outright (issue #439, mirroring cache-manager's ``msetResolved`` and
    jcache's ``setManyBytesResolvingWrongNode``).

    A plain ``WrongNodeError`` (a ring reconfiguration left some keys'
    primaries still wrong-node after the SDK's own one bounded
    refresh-and-retry) propagates unchanged (issue #1954): every other
    key already landed and the error doesn't say which ones failed, so
    resending the whole batch would re-store already-landed keys with
    this call's values, overwriting any newer write another process made
    in between (the SDK dropped the same resend from its own retry pass
    for this reason, #661). ``PartialSetConnectionLostError``
    (a later chunk's connection failure after an earlier one already
    stored its keys, single-node/proxy mode only) DOES carry
    ``partial_keys`` for what's already confirmed stored, so this
    resends only the remainder; a second failure propagates unchanged
    rather than being silently swallowed."""
    try:
        await handle.set_many(payload, ttl_seconds=ttl_seconds)
    except PartialSetConnectionLostError as error:
        stored = error.partial_keys
        remaining = {key: value for key, value in payload.items() if key not in stored}
        if not remaining:
            return
        await handle.set_many(
            remaining, ttl_seconds=ttl_seconds
        )  # a second failure propagates as-is


def _split_host_port(address: str) -> tuple[str, int]:
    """Parses one ``"host:port"`` LOCATION entry. Deliberately not reusing
    the SDK's own internal splitter (``nanocached._identify.
    split_host_port``, used for discovery-returned addresses) — that
    module is private to the SDK; this is config parsing, not wire
    framing, so a small local copy is simpler than depending on it."""
    host, separator, port = address.rpartition(":")
    if not separator or not port.isascii() or not port.isdigit():
        raise ImproperlyConfigured(
            f'nanocached_django: invalid LOCATION address {address!r}, expected "host:port"'
        )
    # An IPv6 literal is written in brackets to keep its colons apart from
    # the port ("[::1]:8357"); the SDK wants the bare address, and would
    # otherwise try to resolve "[::1]" as a host name.
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return host, int(port)


# None/"": an unset LOCATION, rejected below like an empty list.
_Location = str | list[str] | tuple[str, ...] | None


def _parse_addresses(location: _Location) -> list[tuple[str, int]]:
    """LOCATION accepts what the issue spec's example shows: a list of
    ``"host:port"`` strings (cluster / discovery addresses), or a single
    ``"host:port"`` string — optionally ``;``/``,``-separated for more
    than one address in that single-string form, mirroring Django's own
    ``RedisCache`` LOCATION convention."""
    if isinstance(location, (list, tuple)):
        entries = list(location)
    elif location:
        entries = [entry for entry in _ADDRESS_SPLIT_RE.split(location) if entry]
    else:
        entries = []
    if not entries:
        raise ImproperlyConfigured(
            'nanocached_django: CACHES LOCATION must name at least one "host:port" address'
        )
    return [_split_host_port(entry.strip()) for entry in entries]


class _Bridge:
    """One event-loop thread plus one ``NanocachedClient`` (and so one set
    of node sockets and keepalive tasks), shared by every
    ``NanocachedCache`` built with the same connection options.

    Django's ``CacheHandler`` keeps backend instances in an asgiref
    ``Local``, so every short-lived thread (``runserver``, thread-per-
    request WSGI) or ASGI request context constructs a fresh
    ``NanocachedCache``. When each instance owned its own bridge, every
    such instance left a loop thread, N sockets and keepalive tasks behind
    (``close()`` is a no-op by default, and the keepalive pings stop the
    server's 60 s idle timeout from ever reclaiming the connections) until
    the node connection limit was hit. Instances now look their bridge up
    in ``_bridges`` instead, so the process holds one per distinct
    connection configuration, whatever number of threads touched the
    cache. The lifecycle logic below is what ``NanocachedCache`` itself
    used to carry (issues #185, #393, #414), unchanged.

    ``NAMESPACE`` is deliberately not part of the key: a namespace is just
    a cheap handle over the shared client, kept per namespace in
    ``handles``."""

    def __init__(
        self,
        addresses: list[tuple[str, int]],
        secret: str | None,
        connect_kwargs: dict[str, Any],
    ) -> None:
        self.addresses = addresses
        self.secret = secret
        self.connect_kwargs = connect_kwargs
        # All None until ensure_started() first runs (lazily, on the
        # first cache operation, not at construction: NanocachedCache's
        # __init__ runs synchronously wherever Django constructs it, e.g.
        # while importing settings, and must not block on network I/O or
        # spin up a thread nothing has asked for yet).
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: threading.Thread | None = None
        self.client: NanocachedClient | None = None
        self.handles: dict[str, Namespace] = {}
        # The PID that started (and whose thread drives) self.loop — see
        # ensure_started's fork check (issue #393).
        self.pid: int | None = None
        # Guards start/close against concurrent callers on different
        # Django worker threads racing to lazily start (or to close) the
        # same bridge — the loop and client themselves are otherwise only
        # ever touched from the loop's single background thread.
        self.lock = threading.Lock()
        self.unfinished: set[concurrent.futures.Future[Any]] = set()
        self.start_attempt: concurrent.futures.Future[None] | None = None
        self.start_attempt_lock = threading.Lock()

    def ensure_started(self) -> None:
        """Returns once the bridge is connected, or raises the connect
        failure. Callers that arrive while another thread is connecting
        wait for that attempt and share its outcome; the first caller
        after a failure tries again (issue #2526)."""
        if self.client is not None and self.pid == os.getpid():
            return
        own_attempt: concurrent.futures.Future[None] = concurrent.futures.Future()
        failure: Exception | None = None
        try:
            with self.start_attempt_lock:
                running_attempt = self.start_attempt
                if running_attempt is None:
                    self.start_attempt = own_attempt
            if running_attempt is None:
                self.start()
            else:
                running_attempt.result()
        except Exception as error:
            failure = error
            raise
        finally:
            with self.start_attempt_lock:
                if self.start_attempt is own_attempt:
                    self.start_attempt = None
            if failure is None:
                own_attempt.set_result(None)
            else:
                own_attempt.set_exception(failure)

    def start(self) -> None:
        with self.lock:
            if self.loop is not None:
                if self.pid == os.getpid():
                    return
                # issue #393: this process is a fork() child (preforking
                # WSGI servers with preload — Gunicorn preload_app, uWSGI
                # without lazy-apps — where a warm-up cache touch in the
                # master started the loop before workers forked). Only the
                # forking thread survives fork(), so the thread driving
                # this loop does not exist here: every
                # run_coroutine_threadsafe(...).result() against it would
                # block forever. Drop the inherited bridge state and start
                # a fresh loop/thread/client for this process; the
                # parent's objects (and its now-shared sockets) are the
                # parent's to close — touching them from the child could
                # corrupt the parent's live connections mid-frame.
                self.loop = None
                self.thread = None
                self.client = None
                self.handles = {}
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                started.set()
                loop.run_forever()

            thread = threading.Thread(target=run_loop, name="nanocached-django-loop", daemon=True)
            thread.start()
            started.wait()
            # Assigned before the connect below (not after) so a second
            # caller blocked on self.lock still sees a loop/thread to
            # submit its own coroutine to once this connect completes;
            # self.client is what actually gates a request going out
            # before the connection exists (it stays None until connect()
            # finishes).
            self.loop = loop
            self.thread = thread
            self.pid = os.getpid()
            self.unfinished = set()
            try:
                asyncio.run_coroutine_threadsafe(self.connect(), loop).result()
            except BaseException:
                # A failed connect must not leave a half-started loop
                # thread behind for the next call to trip over.
                loop.call_soon_threadsafe(loop.stop)
                thread.join()
                loop.close()
                self.loop = None
                self.thread = None
                self.client = None
                self.handles = {}
                raise

    async def connect(self) -> None:
        self.client = await NanocachedClient.connect(
            self.addresses,
            auth_secret=self.secret,
            **self.connect_kwargs,
        )
        self.handles = {}

    def snapshot(
        self, namespace: str
    ) -> tuple[asyncio.AbstractEventLoop, Namespace] | tuple[None, None]:
        """``(loop, namespace handle)``, read together under ``lock`` —
        ``(None, None)`` if a shutdown has the bridge torn down (see
        ``NanocachedCache._run``, issue #185)."""
        with self.lock:
            loop, client = self.loop, self.client
            if loop is None or client is None:
                return None, None
            handle = self.handles.get(namespace)
            if handle is None:
                handle = self.handles[namespace] = client.namespace(namespace)
            return loop, handle

    def submit(
        self, namespace: str, make_coro: Callable[[Namespace], Coroutine[Any, Any, _T]]
    ) -> concurrent.futures.Future[_T] | None:
        """Schedules ``make_coro(handle)`` on the loop, atomically with
        the ``snapshot`` read: ``None`` if a shutdown has the bridge torn
        down. Submitting under ``lock`` is what keeps the submission from
        landing on a loop ``shutdown`` is tearing down. Read outside the
        lock and submitted afterwards, a shutdown in between could stop
        the loop before the submission (its callback then sat in the
        stopped loop's ready queue, ``loop.close()`` discarded it, and the
        caller's ``.result()`` blocked forever) or close it first (a bare
        "Event loop is closed" ``RuntimeError``). Under the lock, the
        submission's callback is queued before ``shutdown`` queues
        ``client.close()`` and ``loop.stop``, so the loop always runs it.
        ``run_coroutine_threadsafe`` only queues a callback, and
        ``make_coro`` only builds a coroutine object, so the lock is held
        for no I/O."""
        with self.lock:
            loop, client = self.loop, self.client
            if loop is None or client is None:
                return None
            handle = self.handles.get(namespace)
            if handle is None:
                handle = self.handles[namespace] = client.namespace(namespace)
            future = asyncio.run_coroutine_threadsafe(make_coro(handle), loop)
            self.unfinished.add(future)
            future.add_done_callback(self.unfinished.discard)
            return future

    def shutdown(self) -> None:
        """Closes the client, waits for every submitted operation to
        finish, then stops the loop. The wait is short: on a closed client
        an operation fails as soon as it resumes, and stopping the loop
        before it does (while it sleeps between retries, say) would leave
        its caller blocked forever (issue #2526)."""
        with self.lock:
            if self.loop is not None and self.pid != os.getpid():
                # issue #1482: a fork() child that inherited a started
                # bridge. The thread driving self.loop did not survive
                # the fork, so awaiting client.close() on it would block
                # forever (a worker that never touched the cache reaching
                # close() under CLOSE_ON_REQUEST, or a worker-exit hook
                # calling shutdown()). The loop, thread and client are
                # the parent's to close — touching their shared sockets
                # from here could corrupt the parent's live connections
                # mid-frame — so only this process's references are
                # dropped, exactly as ensure_started's fork branch does.
                self.loop = None
                self.thread = None
                self.client = None
                self.handles = {}
                return
            loop, thread, client = self.loop, self.thread, self.client
            unfinished = self.unfinished
            self.loop = None
            self.thread = None
            self.client = None
            self.handles = {}
        if loop is None:
            return
        try:
            if client is not None:
                asyncio.run_coroutine_threadsafe(client.close(), loop).result()
        finally:
            concurrent.futures.wait(unfinished)
            loop.call_soon_threadsafe(loop.stop)
            assert thread is not None  # set and cleared together with loop
            thread.join()
            loop.close()


# Bridges shared per connection configuration (see _Bridge). Strong
# references on purpose: a bridge is exactly what must outlive the
# short-lived instances (and threads) that use it. Bounded by the number
# of distinct CACHES configurations, not by thread or request count.
_BridgeKey = tuple[tuple[tuple[str, int], ...], str | None, str]
_bridges: dict[_BridgeKey, _Bridge] = {}
_bridges_lock = threading.Lock()
# The private bridges of CLOSE_ON_REQUEST instances (issue #1482). Weak, so
# a discarded instance's bridge is not kept alive by this registry; it only
# exists so the at-fork hook below can reset those bridges' locks too.
_private_bridges: weakref.WeakSet[_Bridge] = weakref.WeakSet()


def _get_bridge(
    addresses: list[tuple[str, int]],
    secret: str | None,
    connect_kwargs: dict[str, Any],
    *,
    shared: bool,
) -> _Bridge:
    if not shared:
        private = _Bridge(addresses, secret, connect_kwargs)
        with _bridges_lock:
            _private_bridges.add(private)
        return private
    key = (tuple(addresses), secret, repr(sorted(connect_kwargs.items())))
    with _bridges_lock:
        bridge = _bridges.get(key)
        if bridge is None:
            bridge = _bridges[key] = _Bridge(addresses, secret, connect_kwargs)
    return bridge


# issue #414: os.register_at_fork's after_in_child hook resets every
# bridge's lock (and the registry's) in the forked child. A plain
# threading.Lock is *not* automatically reinitialized by CPython after
# fork the way the interpreter's own import lock is — if some other
# thread happened to hold this lock at fork time (a threaded warm-up
# cache touch racing gunicorn ``preload_app``'s fork, or uWSGI without
# ``lazy-apps``), the child inherits it already locked with no thread
# that could ever release it, so every subsequent ``with bridge.lock`` in
# ensure_started()/snapshot()/shutdown() blocks forever in that child —
# before it even reaches the issue #393 fork-PID check that would
# otherwise rebuild the loop/thread/client. Swapping in a fresh, unlocked
# Lock() clears that regardless of whether the inherited lock happened to
# be held.
#
# Registered once per process (not once per instance — register_at_fork
# has no matching unregister, so a repeated call would pile up one more
# no-op hook per instance ever constructed) the first time any
# NanocachedCache is built.
_fork_hook_registration_lock = threading.Lock()
_fork_hook_registered = False


def _reset_lifecycle_locks_in_child() -> None:
    global _bridges_lock
    _bridges_lock = threading.Lock()
    for bridge in [*_bridges.values(), *_private_bridges]:
        bridge.lock = threading.Lock()
        bridge.start_attempt_lock = threading.Lock()
        bridge.start_attempt = None


def _shutdown_bridges_at_exit() -> None:
    # Best-effort: closes the sockets politely instead of leaving the
    # server to notice the drop. Skips bridges inherited from a parent
    # (fork child: not this process's loop, and the parent owns the
    # sockets — issue #393) and never lets one failure keep the rest, or
    # interpreter exit, from proceeding.
    for bridge in list(_bridges.values()):
        if bridge.pid != os.getpid():
            continue
        try:
            bridge.shutdown()
        except Exception:
            pass


def _ensure_fork_hook_registered() -> None:
    global _fork_hook_registered
    if _fork_hook_registered:
        return
    with _fork_hook_registration_lock:
        if _fork_hook_registered:
            return
        # os.register_at_fork only exists on POSIX (no fork() on
        # Windows) — guarded rather than imported unconditionally so
        # this module still loads there.
        if hasattr(os, "register_at_fork"):
            os.register_at_fork(after_in_child=_reset_lifecycle_locks_in_child)
        atexit.register(_shutdown_bridges_at_exit)
        _fork_hook_registered = True


class NanocachedCache(BaseCache):
    """Usage: ``"BACKEND": "nanocached_django.NanocachedCache"`` with
    ``LOCATION`` and ``OPTIONS`` as described in the module README's Setup
    section. ``KEY_PREFIX``/``VERSION``/``TIMEOUT`` are handled by
    ``BaseCache`` itself (``make_key``/``get_backend_timeout``'s base
    default) exactly as for any other Django cache backend."""

    def __init__(self, server: _Location, params: dict[str, Any]) -> None:
        super().__init__(params)
        self._addresses = _parse_addresses(server)
        options = params.get("OPTIONS", {})
        unknown = sorted(str(key) for key in options if key not in _KNOWN_OPTION_KEYS)
        if unknown:
            valid = sorted(_KNOWN_OPTION_KEYS - {"max_entries", "cull_frequency"})
            raise ImproperlyConfigured(
                f"nanocached: unknown OPTIONS key(s) {', '.join(unknown)}; "
                f"valid keys are {', '.join(valid)}"
            )
        self._namespace = options.get("NAMESPACE", _DEFAULT_NAMESPACE)
        self._secret = options.get("SECRET")
        # See the module docs' lifecycle note: Django close()es every
        # touched alias after every request, so real teardown there is
        # opt-in, django-redis-style.
        self._close_on_request = bool(options.get("CLOSE_ON_REQUEST", False))
        # issue #231: only the OPTIONS keys actually present are forwarded
        # to connect() — a key this CACHES entry never mentions must leave
        # the SDK's own default in force, not silently pass e.g.
        # ``compress=False`` where connect() already defaults to that.
        self._connect_kwargs = {
            kwarg: options[option_key]
            for option_key, kwarg in _CONNECT_OPTION_KWARGS.items()
            if option_key in options
        }

        # The loop thread and client are shared with every other instance
        # built from the same connection options (see _Bridge) — except
        # under CLOSE_ON_REQUEST, whose whole point is that close() tears
        # the connection down: on a shared bridge that would pull it out
        # from under other threads' in-flight calls, so such an instance
        # keeps a private one (the pre-sharing behavior of that option).
        self._bridge = _get_bridge(
            self._addresses,
            self._secret,
            self._connect_kwargs,
            shared=not self._close_on_request,
        )
        _ensure_fork_hook_registered()

    # The bridge's state, under the names this class (and its tests) have
    # always used for it.
    @property
    def _loop(self) -> asyncio.AbstractEventLoop | None:
        return self._bridge.loop

    @property
    def _loop_thread(self) -> threading.Thread | None:
        return self._bridge.thread

    @property
    def _client(self) -> NanocachedClient | None:
        return self._bridge.client

    @property
    def _loop_pid(self) -> int | None:
        return self._bridge.pid

    @property
    def _lifecycle_lock(self) -> threading.Lock:
        return self._bridge.lock

    @property
    def _namespace_handle(self) -> Namespace | None:
        return self._bridge.snapshot(self._namespace)[1]

    # ── the sync/async bridge ───────────────────────────────────────

    def _ensure_started(self) -> None:
        self._bridge.ensure_started()

    def _run(self, make_coro: Callable[[Namespace], Coroutine[Any, Any, _T]]) -> _T:
        """Runs ``make_coro(handle)`` — a one-argument callable that
        builds the coroutine to await from the namespace handle, e.g.
        ``lambda handle: handle.get_bytes(key)`` — on the bridge's loop
        thread and blocks the calling thread for its result.
        Taking a *callable* rather than an already-built coroutine
        matters: building the coroutine touches the namespace handle,
        which is only set once ``_ensure_started()`` below has
        connected, so that has to happen first — a coroutine built by
        the caller before calling this method would run against a
        still-``None`` handle. ``run_coroutine_threadsafe`` is the
        primitive for driving an asyncio object from a different thread
        than the one running its loop, which is what every sync SPI
        method here needs.

        issue #185: the loop and the namespace handle are
        snapshotted *together*, under the bridge's lock, instead of
        being read as two separate unguarded attribute accesses (one of
        them buried inside the caller's ``make_coro``). A concurrent
        ``shutdown()`` (or ``close()`` with ``CLOSE_ON_REQUEST``) clears
        both under that same lock, so without this the two
        reads could straddle a shutdown and hand a coroutine either a
        ``None`` loop or a ``None`` handle — surfacing as a raw
        ``AttributeError`` instead of a clean outcome. Snapshotting
        under the lock also means a caller that arrives while
        ``_ensure_started()``'s own connect is still in flight (held
        under the same lock) waits for it to finish rather than racing
        a still-``None`` handle. The submission to the loop happens under
        that same lock (``_Bridge.submit``), so a shutdown can never stop
        or close the loop between the snapshot and the submission — see
        ``submit`` for the hang that gap caused.

        If the snapshot lands mid-shutdown (``loop``/``handle`` still
        ``None`` right after ``_ensure_started()`` returns), retrying
        ``_ensure_started()`` reconnects exactly as it would on first
        use — bounded by ``_RUN_RECONNECT_ATTEMPTS`` so a pathological
        caller that keeps shutting the backend down between every
        attempt fails loudly instead of spinning forever."""
        for _ in range(_RUN_RECONNECT_ATTEMPTS):
            self._ensure_started()
            future = self._bridge.submit(self._namespace, make_coro)
            if future is not None:
                return future.result()
        raise RuntimeError(
            "nanocached_django: backend was shut down concurrently with "
            "this operation and could not reconnect; retry the operation"
        )

    def close(self, **kwargs: Any) -> None:
        """Called by Django after every request (``request_finished`` →
        ``close_caches``): a no-op unless ``CLOSE_ON_REQUEST`` was set —
        see the module docs' lifecycle note. Use :meth:`shutdown` to
        always tear down."""
        if self._close_on_request:
            self.shutdown()

    def shutdown(self) -> None:
        """Unconditionally stops the loop thread and closes the client
        (safe to call twice, or before any use); the next cache operation
        lazily reconnects.

        The loop thread and client are shared by every instance with the
        same connection options (see ``_Bridge``), so this tears them
        down for all of those instances, not just this one; each
        reconnects lazily on its next operation.

        issue #185: the loop-stop/thread-join/loop-close teardown runs in
        a ``finally`` so it always happens even if ``client.close()``
        raises (e.g. the connection was already dead) — before this fix,
        such a raise skipped the teardown entirely and leaked the loop
        thread (and whatever socket it still held open)."""
        self._bridge.shutdown()

    # ── timeout translation ─────────────────────────────────────────

    # BaseCache types this as float | None; here it also yields the
    # _DO_NOT_CACHE sentinel (see above), which that signature has no room for.
    def get_backend_timeout(  # type: ignore[override]
        self, timeout: float | None = DEFAULT_TIMEOUT
    ) -> int | Literal[_Sentinel.DO_NOT_CACHE]:
        """Django's timeout conventions, translated to nanocached's wire
        TTL (whole seconds, 0 = no expiry — see ``_DO_NOT_CACHE`` above
        for why 0/negative can't just be forwarded as a TTL):

        - ``DEFAULT_TIMEOUT`` (the sentinel meaning "no timeout was
          passed") uses this backend's own ``default_timeout``.
        - ``None`` means never expires, in both Django's convention and
          nanocached's wire TTL 0 — the one case where the two polarities
          happen to agree.
        - 0 or negative means "don't cache" (``_DO_NOT_CACHE``): the
          caller's set() turns into a delete, matching the "delete/no-op"
          the issue spec calls for instead of resurrecting the entry with
          the wrong TTL.
        - Any other positive value rounds UP to whole seconds
          (``math.ceil``) — the wire has no sub-second resolution, and
          rounding down could turn a short-but-nonzero timeout into
          wire TTL 0, which means eternal instead of "expires very soon".
        - A value beyond the wire's range (``float("inf")``, ``10**30``)
          means never expires, like ``None``: ``LocMemCache`` accepts
          these and never expires the entry, while ``math.ceil`` and the
          SDK's range check would raise ``OverflowError``/``ValueError``.
        """
        if timeout is DEFAULT_TIMEOUT:
            timeout = self.default_timeout
        if timeout is None:
            return 0
        if timeout <= 0:
            return _DO_NOT_CACHE
        if timeout > _MAX_WIRE_TTL:
            return 0
        return max(1, math.ceil(timeout))

    # ── BaseCache SPI ────────────────────────────────────────────────

    def add(
        self,
        key: Any,
        value: Any,
        timeout: float | None = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> bool:
        """Atomic add via the SDK's ``put_if_absent`` (issue #141's k/A
        compare-and-set, wired up here in #414): the key's primary owner
        alone evaluates "is this absent" and performs the write, so two
        racing ``add()`` calls can never both observe absent and both
        write — the loser's ``put_if_absent`` simply comes back ``False``,
        matching ``BaseCache.add()``'s "return False, don't overwrite"
        contract exactly. (This docstring used to claim "the wire has no
        compare-and-set" — true before #141/PR #146 added ``k``/``x``,
        stale by the time of #414.)"""
        cache_key = self.make_and_validate_key(key, version=version)
        wire_ttl = self.get_backend_timeout(timeout)
        if wire_ttl is _DO_NOT_CACHE:
            # Nothing to store either way (see get_backend_timeout), so
            # there's no write for put_if_absent to condition — just
            # report whether the key really was absent, the same
            # "logically added, immediately expired" contract other
            # backends give a zero/negative timeout (e.g. LocMemCache).
            existing = self._run(lambda handle: handle.get_bytes(cache_key))
            return existing is None
        encoded = _encode_value(value)
        return self._run(
            lambda handle: handle.put_if_absent(cache_key, encoded, ttl_seconds=wire_ttl)
        )

    def get(self, key: Any, default: Any | None = None, version: int | None = None) -> Any:
        cache_key = self.make_and_validate_key(key, version=version)
        raw = self._run(lambda handle: handle.get_bytes(cache_key))
        if raw is None:
            return default
        return _decode_value(raw)

    def set(
        self,
        key: Any,
        value: Any,
        timeout: float | None = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> None:
        cache_key = self.make_and_validate_key(key, version=version)
        wire_ttl = self.get_backend_timeout(timeout)
        if wire_ttl is _DO_NOT_CACHE:
            self._run(lambda handle: handle.delete(cache_key))
            return
        encoded = _encode_value(value)
        self._run(lambda handle: handle.set(cache_key, encoded, ttl_seconds=wire_ttl))

    def touch(
        self, key: Any, timeout: float | None = DEFAULT_TIMEOUT, version: int | None = None
    ) -> bool:
        """The wire's own touch (issue #826): replaces the entry's TTL in
        place, without reading or rewriting the value, so a write that
        lands at the same time is never overwritten. Returns False when
        the key is missing or expired — a touch never creates one.
        Django's ``timeout=None`` removes the TTL (the entry never
        expires); 0 or negative is "don't cache" (``_DO_NOT_CACHE``), so
        the entry is deleted, as set() does, and the result is whether it
        existed. Needs a server that knows the ``t`` command; against an
        older one the SDK raises ``ServerTooOldError``."""
        cache_key = self.make_and_validate_key(key, version=version)
        wire_ttl = self.get_backend_timeout(timeout)
        if wire_ttl is _DO_NOT_CACHE:
            return self._run(lambda handle: handle.delete(cache_key))
        # get_backend_timeout speaks set()'s wire (0 = no expiry); a
        # touch's own TTL has no such 0 — None removes the TTL there.
        touch_ttl = None if wire_ttl == 0 else wire_ttl
        return self._run(lambda handle: handle.touch(cache_key, touch_ttl))

    def delete(self, key: Any, version: int | None = None) -> bool:
        cache_key = self.make_and_validate_key(key, version=version)
        return self._run(lambda handle: handle.delete(cache_key))

    def has_key(self, key: Any, version: int | None = None) -> bool:
        cache_key = self.make_and_validate_key(key, version=version)
        return self._run(lambda handle: handle.get_bytes(cache_key)) is not None

    def get_many(self, keys: Iterable[Any], version: int | None = None) -> dict[Any, Any]:
        # One wire round trip per involved node (issue #152), via the
        # SDK's get_many_bytes — vs. a get() per key. cache_keys maps
        # the namespaced wire key back to the caller's original key,
        # since get_many_bytes echoes back whatever keys it was given.
        # Issue #439: a mid-batch partial failure (PartialWrongNodeError/
        # PartialConnectionLostError) is retried once for its remainder
        # by _get_many_bytes_resolved instead of propagating raw and
        # discarding an otherwise-successful batch — see that helper's
        # docstring, and the parity note in adapters/cache-manager's
        # mgetResolved / adapters/jcache's getManyBytesResolvingWrongNode.
        cache_keys: dict[str | bytes, Any] = {
            self.make_and_validate_key(key, version=version): key for key in keys
        }
        if not cache_keys:
            return {}
        raw = self._run(lambda handle: _get_many_bytes_resolved(handle, list(cache_keys)))
        # Issue #332: decoded per key, not as one dict comprehension —
        # _decode_value's pickle.loads can raise on a single corrupt or
        # cross-version-incompatible entry (UnpicklingError, EOFError,
        # AttributeError, ImportError, ...; the exact exception depends on
        # *how* the bytes are malformed, so this deliberately isn't narrowed
        # to just UnpicklingError), and letting that abort the whole
        # comprehension would fail every other key in the batch along with
        # it. Django's own backends degrade per-key on a decode failure
        # instead, so a bad entry is simply left out of the result here —
        # matching what get() already does for a *missing* key, just for a
        # value that turned out to be unreadable instead of absent.
        decoded: dict[Any, Any] = {}
        for cache_key, value in raw.items():
            try:
                decoded[cache_keys[cache_key]] = _decode_value(value)
            except Exception:
                continue
        return decoded

    def set_many(
        self,
        data: dict[Any, Any],
        timeout: float | None = DEFAULT_TIMEOUT,
        version: int | None = None,
    ) -> list[Any]:
        # One wire round trip per involved node (issue #152), via the
        # SDK's set_many — vs. a set() per key. Always returns [] (the
        # "no failed keys" convention BaseCache's own default set_many
        # uses) since a failure here raises instead of being collected
        # per-key. wire_ttl is resolved once for the whole call, matching
        # set_many's own single-timeout signature.
        # Issue #439: a mid-batch PartialSetConnectionLostError is retried
        # once for its still-unstored remainder by _set_many_resolved
        # instead of propagating raw and failing an otherwise-successful
        # batch outright; a plain WrongNodeError propagates (issue #1954).
        # See that helper's docstring, and the parity note in
        # adapters/cache-manager's msetResolved.
        if not data:
            return []
        wire_ttl = self.get_backend_timeout(timeout)
        if wire_ttl is _DO_NOT_CACHE:
            self.delete_many(data.keys(), version=version)
            return []
        payload: dict[str | bytes, str | bytes] = {
            self.make_and_validate_key(key, version=version): _encode_value(value)
            for key, value in data.items()
        }
        self._run(lambda handle: _set_many_resolved(handle, payload, wire_ttl))
        return []

    def delete_many(self, keys: Iterable[Any], version: int | None = None) -> None:
        # Issue #233: fanned out concurrently (asyncio.gather) in one
        # _run round trip, rather than one delete() per key run fully
        # sequentially — each delete() previously blocked the calling
        # thread on its own separate run_coroutine_threadsafe().result()
        # before the next key's delete even started, even though the
        # wire has no bulk delete op for get_many/set_many's own
        # single-round-trip treatment to reuse (issue #152).
        cache_keys = [self.make_and_validate_key(key, version=version) for key in keys]
        if not cache_keys:
            return
        self._run(lambda handle: _delete_all(handle, cache_keys))

    def clear(self) -> None:
        """This namespace's CLEAR (issue #106) — never the whole store,
        so other aliases/namespaces sharing a node or cluster are
        untouched. One ``c`` frame per node, fanned out by the SDK."""
        self._run(lambda handle: handle.clear())

    def incr(self, key: Any, delta: int = 1, version: int | None = None) -> int:
        """The SDK's own INCR (issue #129) — atomic on the node that owns
        the key, unlike ``add()``/``touch()`` above. Matches
        ``BaseCache.incr``'s own contract exactly: raises ``ValueError``
        if the key doesn't exist (never creates one), and returns the new
        value on success. If the key exists but holds a value this
        backend never wrote as a counter (e.g. a pickled non-int, or a
        counter that overflowed a signed 64-bit integer),
        ``nanocached.NotNumericError`` propagates as-is rather than being
        papered over as a ``ValueError`` — it names the actual condition
        BaseCache's own contract has no vocabulary for.

        As volatile as ``set()``: LRU eviction or this alias's TIMEOUT
        reclaim a counter the same as any other entry, so this is a fit
        for rate limiting or approximate counts, not for a count that
        must survive (billing, inventory).

        issue #414: ``OPTIONS.COMPRESS`` and ``incr``/``decr`` cannot
        coexist on the SDK client this backend holds (issue #321's
        ``CompressionIncompatibleError`` — the wire has no marker byte on
        an increment's result, so a compress-enabled client can't tell a
        counter reply from anything else on a later ``get()``). That
        exception is an SDK-internal type, outside what
        ``BaseCache.incr()`` callers are expected to catch, so it's
        translated to ``ValueError`` at this boundary instead — the same
        exception type this method already raises for a missing key,
        which is as close as Django's cache contract comes to "this
        combination of settings doesn't support incr()"."""
        cache_key = self.make_and_validate_key(key, version=version)
        try:
            new_value = self._run(lambda handle: handle.incr(cache_key, delta))
        except CompressionIncompatibleError as exc:
            raise ValueError(
                "nanocached_django: incr()/decr() cannot be used on a cache "
                "alias configured with OPTIONS.COMPRESS"
            ) from exc
        if new_value is None:
            raise ValueError(f"Key '{key}' not found")
        return new_value

    def decr(self, key: Any, delta: int = 1, version: int | None = None) -> int:
        """``incr(key, -delta, version)`` — decr never sends a separate
        wire op; see incr()."""
        return self.incr(key, -delta, version=version)
