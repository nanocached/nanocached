"""In-process stand-ins for nanocached-node and nanocached-discovery,
speaking just enough of the wire protocol (``A``, ``G``/``S``/``D`` and
their namespaced ``g``/``s``/``d`` counterparts — issue #105 —
``c``/``F`` to clear a namespace or flush everything — issue #106 —
``i`` to atomically increment/decrement a counter — issue #129 —
``k``/``x`` for compare-and-set — issue #141 — ``L`` and, for SDK proxy
mode (issue #122), ``Q``) for the client tests to exercise
NanocachedClient end-to-end over real TCP sockets without the Rust
binaries. Mirrors the TypeScript SDK's mocks.

SDK proxy mode (issue #122): a mock "proxy" needs no dedicated class — a
proxy looks exactly like a single node that owns every key, and that is
literally what MockNode already is. MockDiscovery just gains a second
roster (``proxies``, served by ``Q``) alongside its existing node roster
(``nodes``, served by ``L``)."""

from __future__ import annotations

import asyncio
import hashlib
import socket


def _digest(value: bytes) -> str:
    """Compare-and-set (issue #141): the same digest algorithm
    docs/protocol.html "k / x" and nanocached._digest.content_digest()
    specify — reimplemented independently here (rather than imported)
    so a k/x test genuinely exercises wire-level agreement between the
    client's encoder and this mock's decoder, not just shared code."""
    return hashlib.sha256(value).digest()[:16].hex()


class MockNode:
    def __init__(
        self,
        required_secret: bytes | None = None,
        support_tags: bool = False,
        close_on_extended_auth: bool = False,
        close_on_retryable_auth: bool = False,
    ) -> None:
        self.store: dict[bytes, bytes] = {}
        # Namespaces (issue #105): entries under a non-empty namespace live
        # here instead, keyed by (namespace, key) — separate from `store`
        # so a namespaced key never collides with a same-named default-
        # namespace one, proving isolation the way the real server's
        # namespace-scoped storage does. A `g`/`s`/`d` with namespace-
        # length 0 (the default namespace) still goes to `store` above —
        # see _store_key/_get_entry/_set_entry/_delete_entry — so existing
        # tests that poke `node.store[...]` directly keep working
        # unchanged.
        self.ns_store: dict[tuple[bytes, bytes], bytes] = {}
        # Counters (issue #129): the TTL (whole seconds, 0 = none) each
        # stored entry currently has — set/refreshed on every `S`/`s`,
        # dropped on `D`/`d` and `c`/`F`. `incr`/`decr` never change a
        # key's TTL, but the `I` response must still echo the entry's
        # *remaining* TTL, so this is tracked here the same way the real
        # server tracks it, separately from `store`/`ns_store` which only
        # holds the raw bytes. Keyed identically to those two (namespace
        # b"" lands in the "default" bucket, matching _get_entry/
        # _set_entry/_delete_entry below).
        self.entry_ttl: dict[tuple[bytes, bytes], int] = {}
        self.required_secret = required_secret
        # Echoed response tags: acknowledge `A ... T` with `OnT\n` and echo tags on
        # that connection's replies. Off by default so the bulk of the
        # suite keeps exercising the legacy untagged path.
        self.support_tags = support_tags
        # Behave like a legacy pre-tag server: an extended `A ... T` is a
        # parse error — close the connection without replying.
        self.close_on_extended_auth = close_on_extended_auth
        # Retryable-error status `R` (issue #125): behave like a server
        # that understands `T` but predates the `R` capability token — it
        # accepts `A <len> T` normally but closes on the further-extended
        # `A <len> T R` without replying, exercising the middle fallback
        # stage (T R -> T) as opposed to close_on_extended_auth's oldest-
        # server stage (T -> plain).
        self.close_on_retryable_auth = close_on_retryable_auth
        # A node that completes the handshake and then never reads: the
        # peer's receive window closes once its buffers fill, so a
        # client's large writes stay unsent in its own transport. Pair
        # with start(recv_buffer=...) so the kernel absorbs little.
        self.stop_reading_after_handshake = False
        self._stopped = asyncio.Event()
        # A node that closes the connection on every `o` it receives
        # (not just the next one, as fail_multi_set_after does).
        self.fail_all_multi_sets = False
        self.connection_count = 0
        # Retryable-error status `R` (issue #125): the exact `A` header
        # line received on the most recent connection (without the
        # trailing `\n`), and the full history across every connection
        # this node has accepted — lets a test assert the probe form
        # (`A <len> T R`) as well as the fallback sequence across
        # multiple dials to the same mock.
        self.last_auth_header: bytes | None = None
        self.auth_headers: list[bytes] = []
        self.get_count = 0
        # Namespaces (issue #105): counts every `g`/`s`/`d` frame received,
        # regardless of outcome — lets a test prove the default (empty)
        # namespace never leaves this connection as anything but the
        # legacy `G`/`S`/`D` it must stay byte-for-byte compatible with.
        self.namespaced_command_count = 0
        # Clear / flush (issue #106): counts every `c`/`F` frame received,
        # regardless of outcome — mirrors get_count/namespaced_command_count
        # above, so a test can assert a clear's fan-out actually reached
        # every mock node.
        self.clear_count = 0
        self.flush_count = 0
        # Counters (issue #129): counts every `i` frame this node
        # receives, regardless of outcome — the key proof, alongside
        # get_count/namespaced_command_count/clear_count above, that a
        # replica leg of a cluster incr() really did receive a `set`
        # (bumping the store, never this counter) and never an `i` of
        # its own.
        self.incr_count = 0
        # Touch (issue #825): every `t` received as (namespace, key, ttl,
        # get) — ttl is None when the field was omitted (remove the TTL).
        self.touches: list[tuple[bytes, bytes, int | None, bool]] = []
        # Behave like a node that predates `t`: answer it `En\n` and close,
        # exactly as the real node does for any command it does not know.
        self.legacy_without_touch = False
        self._drop_next_touch_reply = False
        self._touch_wrong_kind_reply = False
        # See hold_touch_replies(): None means "answer at once".
        self._touch_gate: asyncio.Event | None = None
        # See answer_next_touch_with_raw(): None means "answer normally".
        self._touch_raw_reply: bytes | None = None
        # See answer_next_with_wrong_tag(): command bytes whose next
        # applied request is answered with a mis-tagged success reply.
        self._wrong_tag_after_apply: set[bytes] = set()
        # Batched touch (issue #871): every `y` received as (namespace,
        # keys, ttl, get), one entry per frame — what proves a frame's
        # grouping, which the per-key `touches` above cannot.
        self.multi_touch_frames: list[tuple[bytes, list[bytes], int | None, bool]] = []
        # Behave like a node that knows `t` but predates `y`: answer it
        # `En\n` and close (legacy_without_touch above implies this).
        self.legacy_without_multi_touch = False
        # See fail_multi_touch_after(): None means "don't fail any".
        self._multi_touch_fail_after: int | None = None
        self._multi_touch_en_after: int | None = None
        # See answer_multi_touch_bad_count_once().
        self._multi_touch_reply_count_override: int | None = None
        # Compare-and-set (issue #141): counts every `k`/`x` frame this
        # node receives, regardless of outcome — the key proof, alongside
        # incr_count above, that a replica leg of a cluster
        # put_if_absent()/replace()/delete_if_matches() call really did
        # receive a plain `set`/`delete` (bumping the store, never these
        # counters) and never a `k`/`x` of its own.
        self.cas_set_count = 0
        self.cas_delete_count = 0
        # Batched get/set (issues #128/#150/#151): counts every `m`/`o`
        # frame this node receives, regardless of outcome — the key
        # proof, alongside incr_count/cas_set_count above, that a batch
        # split across owners really did land exactly one sub-frame per
        # involved node (including a node that is primary for one key
        # and replica for another — it must receive exactly one `o`,
        # never two).
        self.multi_get_count = 0
        self.multi_set_count = 0
        # Issue #2308: every S/s frame this node has read, answered or not.
        self.set_count = 0
        # Issue #222: the exact wire size (header line + namespace + key
        # (+ value) bytes) of every m/o frame received, in send order —
        # lets a test assert a byte-bound-driven split actually keeps
        # every sub-frame under the server's 1 MiB cap, not just that
        # more than one frame went out.
        self.multi_get_frame_sizes: list[int] = []
        self.multi_set_frame_sizes: list[int] = []
        # Keys per `o` frame received, in order.
        self.multi_set_key_counts: list[int] = []
        # issue #411: closes the connection instead of replying to the
        # `m`/`o` request that arrives after this many have already been
        # answered normally — simulates a connection drop on a chunked
        # get_many/set_many's chunk N>1, with earlier chunks having
        # already succeeded over the same connection. None means "don't
        # fail any" — see fail_multi_get_after()/fail_multi_set_after().
        self._multi_get_fail_after: int | None = None
        self._multi_set_fail_after: int | None = None
        self._fail_clear_replies = 0
        self._wrong_node_replies = 0
        self._wrong_node_on_set_replies = 0
        # Batched get/set (issues #128/#150/#151): unlike
        # answer_wrong_node_once() (whole-frame), M/O need a *per-key* W
        # inside an otherwise-normal roster — see
        # answer_wrong_node_for_keys().
        self._multi_wrong_node_keys: set[bytes] = set()
        self._multi_wrong_node_times = 0
        # Entry-count desync (issue #181): when set, the next `m`/`o`
        # reply's roster is forced to this many entries regardless of how
        # many keys were actually in the request — simulating a corrupt
        # or desynced wire reply, independent of _multi_wrong_node_*
        # above (which keeps the count correct and only changes per-key
        # outcomes).
        self._multi_get_reply_count_override: int | None = None
        self._multi_set_reply_count_override: int | None = None
        self._wrong_tag_replies = 0
        self._swallowed_gets = 0
        self._dropped_gets = 0
        self._malformed_value_replies = 0
        self._plus_prefixed_length_replies = 0
        self._raw_get_reply: bytes | None = None
        self._unterminated_value_replies = 0
        self.unterminated_value_bytes_sent = 0
        self._stored_to_get_replies = 0
        self._malformed_status_replies = 0
        self._missing_tag_replies = 0
        self._invalid_tag_value_replies = 0
        # Retryable-error status `R` (issue #125): answers the next N data
        # requests (G/S/D/g/s/d/c/F) with `R` (tagged correctly) instead
        # of their normal reply — see answer_retryable().
        self._retryable_replies = 0
        # issue #225: apply the next i/k request's effect, then close the
        # connection without ever sending its reply — see
        # apply_and_drop_next_incr()/apply_and_drop_next_cas_set().
        self._drop_next_incr_reply = False
        self._drop_next_cas_set_reply = False
        # Every `D`/`d` received as (namespace, key), and see
        # hold_delete_replies(): None means "answer at once".
        self.deletes: list[tuple[bytes, bytes]] = []
        self._delete_gate: asyncio.Event | None = None
        # Malformed incr value body (audit follow-up to issue #129): when
        # set, the next `I` reply's <value> body is replaced with this
        # exact bytes instead of the genuinely-computed counter value —
        # see answer_malformed_incr_value_once().
        self._malformed_incr_value: bytes | None = None
        self._get_delay = 0.0
        self._gets_delay = 0.0
        self._set_delay = 0.0
        # Node-list refresh dialing new nodes (issue #190): holds the
        # handshake's own `On`/`OnT`/`En` reply, so a test can prove a
        # slow-to-accept node no longer stalls a refresh's dial of every
        # other new node behind it.
        self._auth_delay = 0.0
        self._silent = False
        self.batches_until_silent: int | None = None
        self.last_set_ttl = 0
        self._server: asyncio.Server | None = None
        self._sockets: set[asyncio.StreamWriter] = set()
        self.port = 0

    @property
    def address(self) -> str:
        return f"127.0.0.1:{self.port}"

    def answer_wrong_node_once(self) -> None:
        self._wrong_node_replies += 1

    def answer_wrong_node_on_set_once(self) -> None:
        self._wrong_node_on_set_replies += 1

    def answer_wrong_tag_once(self) -> None:
        """Queue a one-off reply for the next G request on a tagged
        connection that echoes the WRONG tag (the request's tag + 1) —
        the desync a pre-tag stream misalignment would produce."""
        self._wrong_tag_replies += 1

    def swallow_get_once(self) -> None:
        """Swallow the next G request entirely (no reply) — the
        off-by-one stream desync where every later response answers the
        previous request."""
        self._swallowed_gets += 1

    def drop_next_get(self) -> None:
        """Close the connection instead of answering the next G — a
        connection lost in flight under a live node, whose next connection
        answers normally."""
        self._dropped_gets += 1

    def answer_malformed_value_once(self) -> None:
        self._malformed_value_replies += 1

    def answer_plus_prefixed_length_once(self) -> None:
        """Reply `V +5\\nhello` to the next G — a length field bare
        int() would silently accept (a leading '+') but the wire's
        digits-only grammar (issue #462) rejects, unlike
        answer_malformed_value_once's `x`, which even bare int() already
        rejected. Proves the strict-grammar check runs, not just the
        pre-existing non-numeric/negative guard."""
        self._plus_prefixed_length_replies += 1

    def answer_raw_to_get_once(self, reply: bytes) -> None:
        """Reply to the next G with `reply`, verbatim — for a header the
        node never emits, such as `VX1\\nx` with no space after the
        marker."""
        self._raw_get_reply = reply

    def answer_unterminated_value_once(self) -> None:
        """Reply `V` to the next G, then stream chunks of non-newline
        bytes (until the socket is closed, or a large safety cap is hit)
        instead of ever completing the header — simulating a malicious or
        corrupted server withholding the terminating LF forever."""
        self._unterminated_value_replies += 1

    def answer_stored_to_get_once(self) -> None:
        """Reply `S` to the next G — a well-formed frame of the wrong kind,
        as a desynced (off-by-one) stream would produce."""
        self._stored_to_get_replies += 1

    def answer_malformed_status_once(self) -> None:
        """Reply with a tagged-shaped fixed response (e.g. `S1\\n`) to the
        next G on an untagged connection — the byte after the marker is
        never LF, as a server that tagged a response on an untagged
        connection (or some other desync) would produce."""
        self._malformed_status_replies += 1

    def answer_missing_tag_once(self) -> None:
        """Reply to the next G on a *tagged* connection with the untagged
        fixed form (`N\\n`, no trailing tag field) — a server that forgot
        to tag its reply, or some other desync, would produce this."""
        self._missing_tag_replies += 1

    def answer_invalid_tag_value_once(self) -> None:
        """Reply to the next G on a *tagged* connection with a `V` whose
        tag field is non-numeric (`V 1 abc\\n1`) — exercises
        Connection._parse_tag's invalid-value path (issue #47 audit
        item 5), as opposed to answer_missing_tag_once's missing-field
        desync above."""
        self._invalid_tag_value_replies += 1

    def apply_and_drop_next_incr(self) -> None:
        """Fully reads and applies the next `i` request — the stored
        counter is bumped exactly as it would be for a normal reply — but
        then closes the connection instead of ever sending the `I`
        response (issue #225): simulates the primary completing the
        increment while the reply is lost in transit, so a test can
        prove the client raises ConnectionLostError instead of blindly
        redialing and resending it (which would double-apply the
        delta)."""
        self._drop_next_incr_reply = True

    def answer_malformed_incr_value_once(self, body: bytes) -> None:
        """Applies the next `i` request's delta normally (the stored
        counter is bumped exactly as it would be for a normal reply),
        but sends ``body`` in place of the genuinely-computed counter
        value as the `I` reply's <value> — simulating a desynced/
        corrupted reply, or a buggy proxy in front of the server,
        whose body isn't INCR's own decimal-ASCII-i64 grammar."""
        self._malformed_incr_value = body

    def apply_and_drop_next_touch(self) -> None:
        """Applies the next `t` request, then closes the connection without
        replying (issue #825) — the reply lost after the node executed it.
        A touch is idempotent, so the client may resend it, unlike an
        incr (see apply_and_drop_next_incr)."""
        self._drop_next_touch_reply = True

    def hold_delete_replies(self) -> asyncio.Event:
        """Holds every later `D`/`d` (recorded in ``deletes`` on arrival,
        nothing applied or answered) until the returned event is set."""
        self._delete_gate = asyncio.Event()
        return self._delete_gate

    def answer_next_touch_with_wrong_kind(self) -> None:
        """Applies the next `t` request, then answers it with a `D` — a
        well-formed reply of the wrong kind, the misaligned stream of
        issue #921."""
        self._touch_wrong_kind_reply = True

    def hold_touch_replies(self) -> asyncio.Event:
        """Holds every `t` and `y` reply (the request is recorded in
        ``touches`` / ``multi_touch_frames`` on arrival, nothing is applied
        or answered) until the returned event is set — for asserting what
        other nodes have been sent while this one has not answered yet
        (issue #934)."""
        self._touch_gate = asyncio.Event()
        return self._touch_gate

    def answer_next_touch_with_raw(self, raw: bytes) -> None:
        """Answers the next `t` or `y` request with exactly ``raw`` (say
        ``b"E\\n"`` or ``b"E 7\\n"``, what nanocached-proxy sends when a
        touch's outcome is unknown, issue #939) and closes the connection,
        applying nothing."""
        self._touch_raw_reply = raw

    def answer_next_with_wrong_tag(self, command: bytes) -> None:
        """Applies the next ``command`` request (`t` or `i`) and answers it
        with its normal success reply, but echoing the request's tag + 5 —
        a reply that cannot be matched to the request it follows (issue
        #935). Only on a tagged connection."""
        self._wrong_tag_after_apply.add(command)

    def fail_multi_touch_after(self, successes: int) -> None:
        """Answers the next ``successes`` `y` requests normally, then closes
        the connection instead of replying to the one right after (issue
        #871) — a connection drop on chunk N>1 of a chunked batch touch."""
        self._multi_touch_fail_after = successes

    def answer_en_to_multi_touch_after(self, successes: int) -> None:
        self._multi_touch_en_after = successes

    def answer_multi_touch_bad_count_once(self, count: int) -> None:
        """The next `y` reply reports exactly ``count`` roster entries no
        matter how many keys the request had (issue #871, as issue #181 for
        `m`/`o`)."""
        self._multi_touch_reply_count_override = count

    def apply_and_drop_next_cas_set(self) -> None:
        """Same as apply_and_drop_next_incr() but for the next matching
        `k` request (issue #225): the value is stored exactly as a normal
        `S` reply would leave it, then the connection is closed instead
        of ever answering — for replace()/put_if_absent()/
        replace_if_present()."""
        self._drop_next_cas_set_reply = True

    def answer_retryable(self, times: int = 1) -> None:
        """Answers the next ``times`` data requests (G/S/D/g/s/d/c/F,
        whichever arrives next, in any mix) with `R` (issue #125) instead
        of their normal reply — `R <tag>` on a tagged connection, plain
        `R` otherwise. Simulates nanocached-proxy answering a transiently
        failed request without closing the connection."""
        self._retryable_replies += times

    def answer_wrong_node_for_keys(self, keys: set[bytes], times: int = 1) -> None:
        """The next ``times`` m/o requests answer `W` for any key in
        ``keys`` inside their roster, and normally for every other key
        in the same batch (issues #128/#150/#151) — unlike
        answer_wrong_node_once(), which is whole-frame, M/O need a
        per-key W. ``times`` counts down per m/o request received, not
        per key."""
        self._multi_wrong_node_keys = set(keys)
        self._multi_wrong_node_times = times

    def answer_multi_get_bad_count_once(self, count: int) -> None:
        """The next `m` reply reports exactly ``count`` roster entries no
        matter how many keys the request actually had (issue #181) —
        proves Connection.multi_get() rejects a short/long reply as a
        desync instead of silently misaligning every later key via the
        slice assignment onto ``entries``."""
        self._multi_get_reply_count_override = count

    def answer_multi_set_bad_count_once(self, count: int) -> None:
        """Same as answer_multi_get_bad_count_once() but for the next `o`
        reply (issue #181)."""
        self._multi_set_reply_count_override = count

    def fail_multi_get_after(self, successes: int) -> None:
        """Answers the next ``successes`` `m` requests normally, then
        closes the connection instead of replying to the one right after
        (issue #411) — simulates a connection drop on chunk N>1 of a
        chunked get_many, with earlier chunk(s) having already succeeded
        over the same connection. ``successes=0`` fails the very next
        `m` outright."""
        self._multi_get_fail_after = successes

    def fail_multi_set_after(self, successes: int) -> None:
        """Same as fail_multi_get_after() but for `o` requests (issue
        #411) — simulates a connection drop on chunk N>1 of a chunked
        set_many."""
        self._multi_set_fail_after = successes

    def fail_next_clear_once(self) -> None:
        """Closes the connection instead of acking the next `c`/`F` this
        node receives (issue #106) — simulates a node that's unreachable
        when a clear's fan-out reaches it, so a test can exercise the
        client's refresh-once-and-retry path. Call it more than once
        (e.g. twice) to also fail the retry, for the persistent-failure
        path."""
        self._fail_clear_replies += 1

    def delay_next_get(self, seconds: float) -> None:
        """Hold the next G's response, so a test can abandon the request
        mid-flight (asyncio.wait_for) and probe cancellation safety."""
        self._get_delay = seconds

    def delay_gets(self, seconds: float) -> None:
        """Hold every future G's response — a slow-but-alive node, for
        hedged-read tests (issue #64)."""
        self._gets_delay = seconds

    def delay_sets(self, seconds: float) -> None:
        """Hold every future S's response — for tests proving a caller
        isn't blocked on a slow replica leg (fire-and-forget replica writes)."""
        self._set_delay = seconds

    def delay_next_auth(self, seconds: float) -> None:
        """Hold the next connection's `A` handshake reply — simulates a
        newly-joined node that is slow to accept/authenticate, so a test
        can prove a node-list refresh dials new nodes concurrently
        (issue #190) instead of letting one slow dial stall every other
        new node behind it."""
        self._auth_delay = seconds

    def go_silent_after_handshake(self) -> None:
        """Makes this node a half-open server from this point on: it
        still accepts and completes the ``A`` handshake, and still reads
        every request frame off the wire (so the TCP stream stays
        well-formed), but never writes a reply — regression coverage for
        the request timeout (issue #42), mirroring the Go suite's hook
        of the same name."""
        self._silent = True

    async def start(
        self, port: int = 0, recv_buffer: int | None = None, host: str = "127.0.0.1"
    ) -> MockNode:
        """``port`` pins the listener — for a node that comes back on the
        address discovery already advertised (issue #67 tests).
        ``recv_buffer`` sets SO_RCVBUF on the listener before it listens,
        which accepted connections inherit — for a node that stops
        reading, so the kernel absorbs only a few KB of what a client
        writes. ``host`` is the address to listen on (``"::1"`` for a node
        reached over IPv6)."""
        if recv_buffer is None:
            self._server = await asyncio.start_server(self._serve, host, port)
        else:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, recv_buffer)
            sock.bind(("127.0.0.1", port))
            sock.listen(128)
            sock.setblocking(False)
            self._server = await asyncio.start_server(self._serve, sock=sock)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    def drop_connections(self) -> None:
        """Server-side FIN on every open connection, like the idle timeout."""
        for writer in list(self._sockets):
            writer.close()

    async def close(self) -> None:
        self._stopped.set()
        self.drop_connections()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    # Namespaces (issue #105): a namespace-length of 0 (default namespace)
    # is routed to `store` — the same entries `G`/`S`/`D` see — exactly
    # like the real server's "g 0 ... == G ..." rule; a non-empty
    # namespace is routed to `ns_store`, keyed by (namespace, key), so it
    # never collides with a same-named default-namespace entry.
    def _get_entry(self, namespace: bytes, key: bytes) -> bytes | None:
        return self.store.get(key) if not namespace else self.ns_store.get((namespace, key))

    def _set_entry(self, namespace: bytes, key: bytes, value: bytes) -> None:
        if namespace:
            self.ns_store[(namespace, key)] = value
        else:
            self.store[key] = value

    def _delete_entry(self, namespace: bytes, key: bytes) -> bool:
        if namespace:
            return self.ns_store.pop((namespace, key), None) is not None
        return self.store.pop(key, None) is not None

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connection_count += 1
        self._sockets.add(writer)
        # Echoed response tags: set when this connection's `A ... T` was acknowledged
        # — its requests then carry a trailing tag the replies must echo.
        tagged = False
        try:
            while True:
                try:
                    header = await reader.readuntil(b"\n")
                except (asyncio.IncompleteReadError, ConnectionError):
                    return
                parts = header[:-1].split(b" ")
                if parts[0] in (b"g", b"s", b"d"):
                    self.namespaced_command_count += 1
                # On a tagged connection every request's last header field
                # is its tag, echoed back as each reply's own last field.
                tag_suffix = b" " + parts[-1] if tagged else b""

                if parts[0] == b"A":
                    # Retryable-error status `R` (issue #125): recorded
                    # before any close-on-legacy-mode branch below, so a
                    # test can assert the exact probe form even against a
                    # mock that then slams the door on it.
                    self.last_auth_header = header[:-1]
                    self.auth_headers.append(header[:-1])

                    if len(parts) > 2 and self.close_on_extended_auth:
                        writer.close()
                        return
                    if len(parts) > 3 and self.close_on_retryable_auth:
                        writer.close()
                        return

                    secret = await reader.readexactly(int(parts[1]))
                    accepted = (
                        len(secret) > 0
                        if self.required_secret is None
                        else secret == self.required_secret
                    )
                    tagged = accepted and self.support_tags and len(parts) > 2 and parts[2] == b"T"
                    if self._auth_delay > 0:
                        delay, self._auth_delay = self._auth_delay, 0.0
                        await asyncio.sleep(delay)
                    writer.write(b"OnT\n" if tagged else (b"On\n" if accepted else b"En\n"))
                    await writer.drain()
                    if not accepted:
                        return
                    if self.stop_reading_after_handshake:
                        await self._stopped.wait()
                        return

                elif parts[0] in (b"G", b"g"):
                    # Namespaces (issue #105): `g` gains one leading
                    # <namespace-length> header field, with namespace
                    # bytes leading the body — everything else about the
                    # request/response is identical to `G`, tag included.
                    if parts[0] == b"g":
                        namespace = await reader.readexactly(int(parts[1]))
                        key = await reader.readexactly(int(parts[2]))
                    else:
                        namespace = b""
                        key = await reader.readexactly(int(parts[1]))
                    self.get_count += 1
                    if self._silent:
                        continue
                    if self._dropped_gets > 0:
                        self._dropped_gets -= 1
                        writer.close()
                        return
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._get_delay > 0:
                        delay, self._get_delay = self._get_delay, 0.0
                        await asyncio.sleep(delay)
                    if self._gets_delay > 0:
                        await asyncio.sleep(self._gets_delay)
                    if self._swallowed_gets > 0:
                        self._swallowed_gets -= 1
                        continue
                    if self._wrong_tag_replies > 0 and tagged:
                        self._wrong_tag_replies -= 1
                        writer.write(b"N %d\n" % (int(parts[-1]) + 1))
                        await writer.drain()
                        continue
                    if self._stored_to_get_replies > 0:
                        self._stored_to_get_replies -= 1
                        writer.write(b"S" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._malformed_status_replies > 0:
                        self._malformed_status_replies -= 1
                        writer.write(b"S1\n")
                        await writer.drain()
                        continue
                    if self._malformed_value_replies > 0:
                        self._malformed_value_replies -= 1
                        writer.write(b"V x\n")
                        await writer.drain()
                        continue
                    if self._raw_get_reply is not None:
                        writer.write(self._raw_get_reply)
                        self._raw_get_reply = None
                        await writer.drain()
                        continue
                    if self._plus_prefixed_length_replies > 0:
                        self._plus_prefixed_length_replies -= 1
                        writer.write(b"V +5\nhello")
                        await writer.drain()
                        continue
                    if self._unterminated_value_replies > 0:
                        self._unterminated_value_replies -= 1
                        writer.write(b"V")
                        try:
                            while self.unterminated_value_bytes_sent <= 512 * 1024:
                                filler = b"9" * 1024
                                writer.write(filler)
                                await writer.drain()
                                self.unterminated_value_bytes_sent += len(filler)
                        except (ConnectionError, OSError):
                            pass
                        return
                    if self._missing_tag_replies > 0 and tagged:
                        self._missing_tag_replies -= 1
                        writer.write(b"N\n")
                        await writer.drain()
                        continue
                    if self._invalid_tag_value_replies > 0 and tagged:
                        self._invalid_tag_value_replies -= 1
                        writer.write(b"V 1 abc\n1")
                        await writer.drain()
                        continue
                    if self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                    else:
                        value = self._get_entry(namespace, key)
                        if value is not None:
                            writer.write(b"V %d%b\n%b" % (len(value), tag_suffix, value))
                        else:
                            writer.write(b"N" + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] in (b"S", b"s"):
                    # Namespaces (issue #105): `s`'s header is `s
                    # <ns-len> <key-len> <val-len> [<ttl>] [<tag>]` —
                    # otherwise identical to `S`.
                    if parts[0] == b"s":
                        namespace = await reader.readexactly(int(parts[1]))
                        key = await reader.readexactly(int(parts[2]))
                        value = await reader.readexactly(int(parts[3]))
                        # parts[4], when present (and not the tag itself),
                        # is the TTL — one field later than S's own,
                        # because of the leading ns-len field above.
                        base_field_count = 5 if tagged else 4
                        self.last_set_ttl = int(parts[4]) if len(parts) > base_field_count else 0
                    else:
                        namespace = b""
                        key = await reader.readexactly(int(parts[1]))
                        value = await reader.readexactly(int(parts[2]))
                        # parts[3], when present (and not the tag itself),
                        # is the TTL (omitted on the wire means "no
                        # expiry", i.e. 0 — see _encode_set's doc comment
                        # in _connection.py). On a tagged connection the
                        # tag sits after it as the last field.
                        base_field_count = 4 if tagged else 3
                        self.last_set_ttl = int(parts[3]) if len(parts) > base_field_count else 0
                    # Counters (issue #129): captured as a local right
                    # after parsing, not read back off self.last_set_ttl
                    # below — an intervening await (self._set_delay) could
                    # otherwise race a concurrent connection's own S/s and
                    # record the wrong TTL for this entry.
                    ttl_for_entry = self.last_set_ttl
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    self.set_count += 1
                    if self._set_delay > 0:
                        await asyncio.sleep(self._set_delay)
                    if self._wrong_node_on_set_replies > 0:
                        self._wrong_node_on_set_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                    elif self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                    else:
                        self._set_entry(namespace, key, value)
                        self.entry_ttl[(namespace, key)] = ttl_for_entry
                        writer.write(b"S" + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] in (b"D", b"d"):
                    if parts[0] == b"d":
                        namespace = await reader.readexactly(int(parts[1]))
                        key = await reader.readexactly(int(parts[2]))
                    else:
                        namespace = b""
                        key = await reader.readexactly(int(parts[1]))
                    self.deletes.append((namespace, key))
                    if self._delete_gate is not None:
                        await self._delete_gate.wait()
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                    else:
                        deleted = self._delete_entry(namespace, key)
                        self.entry_ttl.pop((namespace, key), None)
                        writer.write((b"D" if deleted else b"N") + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] in (b"c", b"F"):
                    # Clear / flush (issue #106): `c` always carries a
                    # namespace-length header field, even 0 for the
                    # default namespace — unlike g/s/d it has no legacy
                    # uppercase form to fall back to. `F` carries no key
                    # or namespace at all, just the optional tag.
                    if parts[0] == b"c":
                        namespace = await reader.readexactly(int(parts[1]))
                        self.clear_count += 1
                    else:
                        self.flush_count += 1
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._fail_clear_replies > 0:
                        self._fail_clear_replies -= 1
                        writer.close()
                        return
                    if parts[0] == b"c":
                        if namespace:
                            for ns, ns_key in list(self.ns_store):
                                if ns == namespace:
                                    del self.ns_store[(ns, ns_key)]
                            for ns, ns_key in list(self.entry_ttl):
                                if ns == namespace:
                                    del self.entry_ttl[(ns, ns_key)]
                        else:
                            self.store.clear()
                            for ns, ns_key in list(self.entry_ttl):
                                if not ns:
                                    del self.entry_ttl[(ns, ns_key)]
                    else:
                        self.store.clear()
                        self.ns_store.clear()
                        self.entry_ttl.clear()
                    writer.write(b"C" + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] == b"i":
                    # Counters (issue #129): `i <ns-len> <key-len>
                    # <delta> [<tag>]` — always namespaced (namespace-
                    # length 0 for the default namespace), no legacy
                    # uppercase form, mirroring `c` above.
                    namespace = await reader.readexactly(int(parts[1]))
                    key = await reader.readexactly(int(parts[2]))
                    delta = int(parts[3])
                    self.incr_count += 1
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    current = self._get_entry(namespace, key)
                    if current is None:
                        writer.write(b"N" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    try:
                        new_value = int(current) + delta
                    except ValueError:
                        writer.write(b"T" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if not (-(2**63) <= new_value <= 2**63 - 1):
                        writer.write(b"T" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    new_bytes = str(new_value).encode()
                    self._set_entry(namespace, key, new_bytes)
                    ttl = self.entry_ttl.get((namespace, key), 0)
                    if self._drop_next_incr_reply:
                        # issue #225: the increment above already landed
                        # in self.store/self.ns_store — only the reply is
                        # withheld, closing the connection exactly as a
                        # crashed/dropped connection would.
                        self._drop_next_incr_reply = False
                        writer.close()
                        return
                    ttl_field = b" %d" % ttl if ttl else b""
                    if tagged and b"i" in self._wrong_tag_after_apply:
                        self._wrong_tag_after_apply.discard(b"i")
                        tag_suffix = b" %d" % (int(parts[-1]) + 5)
                    reply_bytes = new_bytes
                    if self._malformed_incr_value is not None:
                        reply_bytes = self._malformed_incr_value
                        self._malformed_incr_value = None
                    writer.write(
                        b"I %d%b%b\n%b" % (len(reply_bytes), ttl_field, tag_suffix, reply_bytes)
                    )
                    await writer.drain()

                elif parts[0] == b"t":
                    # Touch (issue #825): `t <ns-len> <key-len> [<ttl>]
                    # [G] [<tag>]` — always namespaced, like `i`. No ttl
                    # field removes the TTL; 0 expires the entry at once.
                    namespace = await reader.readexactly(int(parts[1]))
                    key = await reader.readexactly(int(parts[2]))
                    tail = list(parts[3:])
                    if tagged:
                        tail = tail[:-1]
                    get = bool(tail) and tail[-1] == b"G"
                    if get:
                        tail = tail[:-1]
                    touch_ttl = int(tail[0]) if tail else None
                    self.touches.append((namespace, key, touch_ttl, get))
                    if self._touch_gate is not None:
                        await self._touch_gate.wait()
                    if self.legacy_without_touch:
                        writer.write(b"En\n")
                        await writer.drain()
                        return
                    if self._touch_raw_reply is not None:
                        raw, self._touch_raw_reply = self._touch_raw_reply, None
                        writer.write(raw)
                        await writer.drain()
                        writer.close()
                        return
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    current = self._get_entry(namespace, key)
                    if current is None:
                        writer.write(b"N" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if touch_ttl == 0:
                        self._delete_entry(namespace, key)
                        self.entry_ttl.pop((namespace, key), None)
                    else:
                        self.entry_ttl[(namespace, key)] = touch_ttl or 0
                    if self._drop_next_touch_reply:
                        self._drop_next_touch_reply = False
                        writer.close()
                        return
                    if self._touch_wrong_kind_reply:
                        self._touch_wrong_kind_reply = False
                        writer.write(b"D" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if tagged and b"t" in self._wrong_tag_after_apply:
                        self._wrong_tag_after_apply.discard(b"t")
                        tag_suffix = b" %d" % (int(parts[-1]) + 5)
                    if get:
                        ttl_field = b" %d" % touch_ttl if touch_ttl is not None else b""
                        writer.write(
                            b"V %d%b%b\n%b" % (len(current), ttl_field, tag_suffix, current)
                        )
                    else:
                        writer.write(b"S" + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] == b"k":
                    # Compare-and-set (issue #141): `k <ns-len> <key-len>
                    # <val-len> <cond> [<ttl-seconds>] [<tag>]` — like `i`
                    # above, always namespaced, no legacy uppercase form.
                    # <cond> is a bare token: `A`/`P`, or a 32-character
                    # lowercase hex digest.
                    namespace = await reader.readexactly(int(parts[1]))
                    key = await reader.readexactly(int(parts[2]))
                    value = await reader.readexactly(int(parts[3]))
                    cond = parts[4]
                    base_field_count = 6 if tagged else 5
                    ttl_for_entry = int(parts[5]) if len(parts) > base_field_count else 0
                    self.cas_set_count += 1
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._set_delay > 0:
                        await asyncio.sleep(self._set_delay)
                    if self._wrong_node_on_set_replies > 0:
                        self._wrong_node_on_set_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    current = self._get_entry(namespace, key)
                    if cond == b"A":
                        matches = current is None
                    elif cond == b"P":
                        matches = current is not None
                    else:
                        matches = current is not None and _digest(current) == cond.decode()
                    if matches:
                        self._set_entry(namespace, key, value)
                        self.entry_ttl[(namespace, key)] = ttl_for_entry
                        if self._drop_next_cas_set_reply:
                            # issue #225: the store above already landed
                            # — only the reply is withheld, closing the
                            # connection exactly as a crashed/dropped
                            # connection would.
                            self._drop_next_cas_set_reply = False
                            writer.close()
                            return
                        writer.write(b"S" + tag_suffix + b"\n")
                    else:
                        writer.write(b"N" + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] == b"x":
                    # Compare-and-set (issue #141): `x <ns-len> <key-len>
                    # <cond> [<tag>]` — <cond> here is always a digest,
                    # never `A`/`P` (an absent- or present-only
                    # conditioned delete is already the plain `D`/`d`).
                    namespace = await reader.readexactly(int(parts[1]))
                    key = await reader.readexactly(int(parts[2]))
                    cond = parts[3]
                    self.cas_delete_count += 1
                    if self._silent:
                        continue
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    if self._wrong_node_replies > 0:
                        self._wrong_node_replies -= 1
                        writer.write(b"W" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    current = self._get_entry(namespace, key)
                    if current is not None and _digest(current) == cond.decode():
                        self._delete_entry(namespace, key)
                        self.entry_ttl.pop((namespace, key), None)
                        writer.write(b"D" + tag_suffix + b"\n")
                    else:
                        writer.write(b"N" + tag_suffix + b"\n")
                    await writer.drain()

                elif parts[0] == b"m":
                    # Batched get (issues #128/#150/#151): `m <ns-len>
                    # <n> <key-len-1>...<key-len-n> [<tag>]\n<ns><key-1>
                    # ...<key-n>` — always namespaced, no legacy
                    # uppercase form, mirroring `i`/`k`/`x` above.
                    namespace = await reader.readexactly(int(parts[1]))
                    count = int(parts[2])
                    key_lengths = [int(x) for x in parts[3 : 3 + count]]
                    keys = [await reader.readexactly(length) for length in key_lengths]
                    self.multi_get_count += 1
                    self.multi_get_frame_sizes.append(
                        len(header) + len(namespace) + sum(key_lengths)
                    )
                    if self._silent:
                        continue
                    if self._multi_get_fail_after is not None:
                        if self._multi_get_fail_after > 0:
                            self._multi_get_fail_after -= 1
                        else:
                            self._multi_get_fail_after = None
                            writer.close()
                            return
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    consume_wrong = self._multi_wrong_node_times > 0
                    if consume_wrong:
                        self._multi_wrong_node_times -= 1
                    results: list[tuple[bytes, bytes | None]] = []
                    for key in keys:
                        if consume_wrong and key in self._multi_wrong_node_keys:
                            results.append((b"W", None))
                            continue
                        value = self._get_entry(namespace, key)
                        if value is None:
                            results.append((b"-", None))
                        else:
                            results.append((b"%d" % len(value), value))
                    # Entry-count desync (issue #181): force the reply to
                    # a caller-chosen entry count, trimming or padding
                    # with clean-miss tokens regardless of what was
                    # actually requested/found above.
                    if self._multi_get_reply_count_override is not None:
                        override = self._multi_get_reply_count_override
                        self._multi_get_reply_count_override = None
                        if override <= len(results):
                            results = results[:override]
                        else:
                            results = results + [(b"-", None)] * (override - len(results))
                    roster_tokens = [token for token, _ in results]
                    body = b"".join(value for _, value in results if value is not None)
                    header = (
                        b" ".join([b"M", b"%d" % len(roster_tokens), *roster_tokens])
                        + tag_suffix
                        + b"\n"
                    )
                    writer.write(header + body)
                    await writer.drain()

                elif parts[0] == b"y":
                    # Batched touch (issue #871): `y <ns-len> <n>
                    # <key-len-1>...<key-len-n> [<ttl>] [G] [<tag>]\n<ns>
                    # <key-1>...<key-n>` — one TTL for the whole batch; no
                    # ttl field removes the TTL, 0 expires the keys at
                    # once. Plain: `Y <n> S|N|W...`; with `G`: `M`'s reply
                    # for the keys touched.
                    namespace = await reader.readexactly(int(parts[1]))
                    count = int(parts[2])
                    key_lengths = [int(x) for x in parts[3 : 3 + count]]
                    keys = [await reader.readexactly(length) for length in key_lengths]
                    tail = list(parts[3 + count :])
                    if tagged:
                        tail = tail[:-1]
                    get = bool(tail) and tail[-1] == b"G"
                    if get:
                        tail = tail[:-1]
                    touch_ttl = int(tail[0]) if tail else None
                    self.multi_touch_frames.append((namespace, keys, touch_ttl, get))
                    if self._touch_gate is not None:
                        await self._touch_gate.wait()
                    en_after, self._multi_touch_en_after = self._multi_touch_en_after, None
                    if en_after:
                        self._multi_touch_en_after = en_after - 1
                    if (
                        en_after == 0
                        or self.legacy_without_touch
                        or self.legacy_without_multi_touch
                    ):
                        writer.write(b"En\n")
                        await writer.drain()
                        return
                    if self._touch_raw_reply is not None:
                        raw, self._touch_raw_reply = self._touch_raw_reply, None
                        writer.write(raw)
                        await writer.drain()
                        writer.close()
                        return
                    if self.batches_until_silent is not None:
                        if self.batches_until_silent == 0:
                            continue
                        self.batches_until_silent -= 1
                    if self._silent:
                        continue
                    if self._multi_touch_fail_after is not None:
                        if self._multi_touch_fail_after > 0:
                            self._multi_touch_fail_after -= 1
                        else:
                            self._multi_touch_fail_after = None
                            writer.close()
                            return
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    consume_wrong = self._multi_wrong_node_times > 0
                    if consume_wrong:
                        self._multi_wrong_node_times -= 1
                    results = []
                    for key in keys:
                        if consume_wrong and key in self._multi_wrong_node_keys:
                            results.append((b"W", None))
                            continue
                        current = self._get_entry(namespace, key)
                        if current is None:
                            results.append((b"-" if get else b"N", None))
                            continue
                        if touch_ttl == 0:
                            self._delete_entry(namespace, key)
                            self.entry_ttl.pop((namespace, key), None)
                        else:
                            self.entry_ttl[(namespace, key)] = touch_ttl or 0
                        if get:
                            results.append((b"%d" % len(current), current))
                        else:
                            results.append((b"S", None))
                    if self._drop_next_touch_reply:
                        self._drop_next_touch_reply = False
                        writer.close()
                        return
                    if self._multi_touch_reply_count_override is not None:
                        override = self._multi_touch_reply_count_override
                        self._multi_touch_reply_count_override = None
                        pad = (b"-" if get else b"N", None)
                        results = results[:override] + [pad] * max(0, override - len(results))
                    tokens = [token for token, _ in results]
                    marker = b"M" if get else b"Y"
                    header = b" ".join([marker, b"%d" % len(tokens), *tokens]) + tag_suffix + b"\n"
                    body = b"".join(value for _, value in results if value is not None)
                    writer.write(header + body)
                    await writer.drain()

                elif parts[0] == b"o":
                    # Batched set (issues #128/#150/#151): `o <ns-len>
                    # <n> <key-len-1> <value-len-1>...<key-len-n>
                    # <value-len-n> [<ttl>] [<tag>]\n<ns><k1><v1>...
                    # <kn><vn>` — one shared TTL for the whole batch.
                    namespace = await reader.readexactly(int(parts[1]))
                    count = int(parts[2])
                    length_fields = parts[3 : 3 + 2 * count]
                    key_lengths = [int(x) for x in length_fields[0::2]]
                    value_lengths = [int(x) for x in length_fields[1::2]]
                    base_field_count = (3 + 2 * count) + (1 if tagged else 0)
                    ttl = int(parts[3 + 2 * count]) if len(parts) > base_field_count else 0
                    self.last_set_ttl = ttl
                    keys = []
                    values = []
                    for key_len, value_len in zip(key_lengths, value_lengths, strict=True):
                        keys.append(await reader.readexactly(key_len))
                        values.append(await reader.readexactly(value_len))
                    self.multi_set_count += 1
                    self.multi_set_frame_sizes.append(
                        len(header) + len(namespace) + sum(key_lengths) + sum(value_lengths)
                    )
                    self.multi_set_key_counts.append(count)
                    if self.batches_until_silent is not None:
                        if self.batches_until_silent == 0:
                            continue
                        self.batches_until_silent -= 1
                    if self._silent:
                        continue
                    if self.fail_all_multi_sets:
                        writer.close()
                        return
                    if self._multi_set_fail_after is not None:
                        if self._multi_set_fail_after > 0:
                            self._multi_set_fail_after -= 1
                        else:
                            self._multi_set_fail_after = None
                            writer.close()
                            return
                    if self._retryable_replies > 0:
                        self._retryable_replies -= 1
                        writer.write(b"R" + tag_suffix + b"\n")
                        await writer.drain()
                        continue
                    consume_wrong = self._multi_wrong_node_times > 0
                    if consume_wrong:
                        self._multi_wrong_node_times -= 1
                    roster_tokens = []
                    for key, value in zip(keys, values, strict=True):
                        if consume_wrong and key in self._multi_wrong_node_keys:
                            roster_tokens.append(b"W")
                            continue
                        self._set_entry(namespace, key, value)
                        self.entry_ttl[(namespace, key)] = ttl
                        roster_tokens.append(b"S")
                    # Entry-count desync (issue #181): see the `m` handler
                    # above for why/how.
                    if self._multi_set_reply_count_override is not None:
                        override = self._multi_set_reply_count_override
                        self._multi_set_reply_count_override = None
                        if override <= len(roster_tokens):
                            roster_tokens = roster_tokens[:override]
                        else:
                            roster_tokens = roster_tokens + [b"S"] * (override - len(roster_tokens))
                    header = (
                        b" ".join([b"O", b"%d" % len(roster_tokens), *roster_tokens])
                        + tag_suffix
                        + b"\n"
                    )
                    writer.write(header)
                    await writer.drain()

                else:
                    return
        finally:
            self._sockets.discard(writer)
            writer.close()


class MockDiscovery:
    def __init__(
        self,
        nodes: list[tuple[str, str]],
        replication: int = 1,
        proxies: list[tuple[str, str]] | None = None,
    ) -> None:
        self.nodes = nodes
        self.replication = replication
        # SDK proxy mode (issue #122): the roster `Q` serves, kept
        # separate from `nodes` — a client in via_proxy mode must never
        # be routed to (or even ask for) the node roster. `set_proxies`
        # lets a test update it mid-run (a proxy dying/restarting).
        self.proxies = list(proxies) if proxies else []
        self.warming_up = False
        self._list_delay = 0.0
        self._unterminated_list_replies = 0
        self.unterminated_list_bytes_sent = 0
        # Counts every `L`/`Q` this discovery receives, regardless of
        # outcome (even a `B` refusal) — lets a test assert the node
        # roster was never asked for in via_proxy mode, or vice versa.
        self.list_count = 0
        self.list_proxies_count = 0
        self._server: asyncio.Server | None = None
        self.port = 0

    def set_proxies(self, proxies: list[tuple[str, str]]) -> None:
        """Updates the roster `Q` serves from here on — for reconnect
        tests that kill one proxy and need discovery to then hand back
        only the survivor(s)."""
        self.proxies = list(proxies)

    def delay_lists(self, seconds: float) -> None:
        """Hold every future L's reply: a discovery slow to answer."""
        self._list_delay = seconds

    def answer_unterminated_list_once(self) -> None:
        """Reply `N` to the next L, then stream chunks of non-newline
        bytes (until the socket is closed, or a large safety cap is hit)
        instead of ever completing the header — mirrors MockNode's
        answer_unterminated_value_once on the cache-node path."""
        self._unterminated_list_replies += 1

    async def start(self) -> MockDiscovery:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                try:
                    header = await reader.readuntil(b"\n")
                except (asyncio.IncompleteReadError, ConnectionError):
                    return
                parts = header[:-1].split(b" ")

                if parts[0] == b"A":
                    await reader.readexactly(int(parts[1]))
                    # Echoed response tags: echo the tag capability — clients send the
                    # extended A before knowing which kind of server
                    # answered. Discovery's `L` exchange never uses tags
                    # itself, so nothing else here depends on this.
                    writer.write(b"OdT\n" if len(parts) > 2 and parts[2] == b"T" else b"Od\n")
                    await writer.drain()
                elif parts[0] == b"L":
                    self.list_count += 1
                    if self._list_delay > 0:
                        await asyncio.sleep(self._list_delay)
                    if self.warming_up:
                        writer.write(b"B\n")
                        await writer.drain()
                        return
                    if self._unterminated_list_replies > 0:
                        self._unterminated_list_replies -= 1
                        writer.write(b"N")
                        try:
                            while self.unterminated_list_bytes_sent <= 512 * 1024:
                                filler = b"9" * 1024
                                writer.write(filler)
                                await writer.drain()
                                self.unterminated_list_bytes_sent += len(filler)
                        except (ConnectionError, OSError):
                            pass
                        return
                    frame = b"N %d %d\n" % (len(self.nodes), self.replication)
                    for name, address in self.nodes:
                        name_b, addr_b = name.encode(), address.encode()
                        frame += b"%d %d\n%b%b\n" % (len(name_b), len(addr_b), name_b, addr_b)
                    writer.write(frame)
                    await writer.drain()
                elif parts[0] == b"Q":
                    # SDK proxy mode (issue #122): `L`'s entry shape with
                    # no replication field — same startup-grace `B`
                    # refusal, served from the separate `proxies` roster.
                    self.list_proxies_count += 1
                    if self.warming_up:
                        writer.write(b"B\n")
                        await writer.drain()
                        return
                    frame = b"N %d\n" % len(self.proxies)
                    for name, address in self.proxies:
                        name_b, addr_b = name.encode(), address.encode()
                        frame += b"%d %d\n%b%b\n" % (len(name_b), len(addr_b), name_b, addr_b)
                    writer.write(frame)
                    await writer.drain()
                else:
                    return
        finally:
            writer.close()


async def unused_port() -> int:
    server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    server.close()
    await server.wait_closed()
    return port
