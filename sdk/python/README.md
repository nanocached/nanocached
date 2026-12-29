# nanocached (Python)

asyncio client SDK for [nanocached](https://github.com/nanocached/nanocached),
a tiny distributed cache. Talks to either a single `nanocached-node` or a
`nanocached-discovery`-fronted cluster — the SDK figures out which from the
server's own handshake, so the calling code is identical either way.

Requires Python 3.11+. No runtime dependencies.

## Install

```sh
pip install nanocached
```

## Quick start

```python
import asyncio
from nanocached import NanocachedClient

async def main():
    # Point at a single node, or at a discovery server fronting a
    # cluster — same call either way. `addresses` always takes a list;
    # a one-element list is the single-target case.
    client = await NanocachedClient.connect([("127.0.0.1", 8357)])

    await client.set("greeting", "hello", ttl_seconds=60)
    value = await client.get("greeting")   # str | None
    print(value)                           # hello
    existed = await client.delete("greeting")  # bool

    await client.close()

asyncio.run(main())
```

Or use it as an async context manager, which closes the client for you:

```python
async with await NanocachedClient.connect([("127.0.0.1", 8357)]) as client:
    await client.set("greeting", "hello")
    print(await client.get("greeting"))
```

Keys may be `str` (encoded as UTF-8) or `bytes`; values may likewise be
`str` or `bytes` on the way in. `get(key)` strictly decodes the stored
value as UTF-8 and returns `str | None` — a value that isn't valid UTF-8
raises `UnicodeDecodeError` rather than silently mangling it. Use
`get_bytes(key) -> bytes | None` for the raw bytes.

## Discovery replicas

When the cluster runs more than one discovery server, pass them all in
`addresses`; the initial connect tries them in order, and a node-list
refresh starts from the one that answered last, so an unresponsive address
does not cost its connect timeout at every refresh. An address that is
warming up after a restart (answers `B`) is skipped like an unreachable one;
if every address is warming up, `connect()` raises `DiscoveryBusyError` —
retry shortly.

```python
client = await NanocachedClient.connect([("10.0.0.1", 8357), ("10.0.0.2", 8357)])
```

The node list is refreshed when it is more than 30 seconds old, and when an
operation fails against it (a wrong-node answer, or a node that cannot be
reached) before that operation is retried once. Forced refreshes are at
least 200 ms apart per client: while discovery still lists a node that has
died, operations routed to it keep failing, and one that fails within 200 ms
of the last refresh reuses that refresh's list rather than opening another
discovery connection. The retry still runs, and a refresh that was already
under way when the operation failed is not taken as an answer to it: the
caller waits for the interval to pass and a fresh refresh runs. The refresh
of a list more than 30 seconds old runs in the background: the operation
that finds it starts it and goes on with the list it has, so a discovery
server that does not answer delays no operation. Two kinds of operation wait
for it: `clear`/`clear_all`, because a node missing from an old list would
be left uncleared, and the ones that cannot be sent twice (`incr`/`decr`,
the compare-and-set calls and a touch with TTL 0), because a list that has
changed could leave their outcome unknown.

## Proxy mode

`addresses` must still point at discovery server(s); `via_proxy=True` fetches
the *proxy* roster from them instead of the node roster, and connects to one
`nanocached-proxy` at random rather than opening a connection per node —
useful for a client fleet that would otherwise open far more connections
than the cluster needs:

```python
client = await NanocachedClient.connect(
    [("10.0.0.1", 8357), ("10.0.0.2", 8357)],
    via_proxy=True,
)
```

A proxy looks like a single node that owns every key, so once connected this
client is in its ordinary single-connection mode: no ring, no client-side
replication, and no hedged reads — there are no replicas to hedge to, so
`connect()` rejects a `read_hedge_after` set together with `via_proxy`
(an option that can never take effect is a misconfiguration,
not something to ignore). Namespaces,
clear/clear_all, tags, keep-alive and compression all work unchanged.
Pointing `via_proxy` at an address that turns out to be a cache node (not a
discovery server) fails `connect()` outright with a clear error; an empty
proxy roster does the same. On reconnect, the SDK first retries the same
proxy (it may just have restarted) and, only if that fails too, re-fetches
the roster from discovery and picks another at random — the same
`reconnect_cooldown` governs both.

## Replication

The cluster's replication factor R rides along with the node list, so the
SDK needs no configuration: `set`/`delete` fan out to all R owners of a
key (the primary's result decides; a dead replica never fails a write),
and `get` asks the primary, falling over to the next owner only when the
holder is unreachable (a read whose connection is lost in flight is first
resent once to the same owner on a new connection), or still answers `W`
after the node-list refresh its `W` forced (a node restarted on its old
address does, until discovery promotes it, while the replica holds the
key). `client.replication` exposes the factor in use.
A `delete` goes to the primary first and to the other owners only once the
primary has answered, so a reroute after a failed or wrong-node primary still
finds the key and returns `True`. If the primary is still unreachable after
the retry (dead but still listed by discovery), the other owners are sent the
delete anyway before the connection error is raised, so a read that falls
back to a replica does not return the deleted value.
An expiring touch (`touch`, `get_and_touch`, `touch_many` or
`get_many_and_touch` with `ttl_seconds=0`) is ordered the same way. When the
primary's reply is lost after the request was sent, the primary may have
expired the key, so the other owners are sent the touch before
`ConnectionLostError` is raised. When the primary is still unreachable after
the retry, the touch never left: no other owner is touched and the error is a
not-sent one, so a retry once discovery has dropped the primary still finds
the value.

A replica that answers `W` does not own the key by its own view of the
membership, so the node list the write was routed by is out of date and an
owner the current list names may never have been sent the write. The write
still succeeds on the primary's answer, and the refusal counts in
`stats().replica_write_failures`, but before the call returns the SDK forces a
refresh and sends the same write to every owner of the refreshed list it has
not sent it to yet. This covers every replica write: `set`, `delete`, `touch`,
the replicated result of `incr`/`decr` and of the CAS methods, and each key of
`set_many` and `touch_many`/`get_many_and_touch` (sent per added owner in
batched frames, once the batch's passes are over). With
`fire_and_forget_replicas` the follow-up runs in the detached leg, after the
call has returned; it still waits for the primary's answer (for a batch, for
the passes) before it sends anything. A replica leg that fails because a
node-list refresh dropped its node is followed up the same way: the refresh
fails the requests in flight on that node's connection that can be sent
again, and the node, having left, would have answered `W`. The connection
itself is closed at once unless a request that cannot be sent twice
(`incr`/`decr`, a compare-and-set call, a touch with TTL 0) still waits on
it: then it stays open, for no new request, until the last of those has its
reply (the leaving node's `W` sends the call to the new owner) or the
request timeout ends it. A leg to a node the list still
names (a dead node discovery has not dropped yet) is not. It is one round: if
the refreshed list names no owner
beyond those already sent to, nothing more is sent; two replicas that both
refused do not both send to the same owner; when the primary failed too,
nothing is sent, since the retry over the refreshed list reaches those owners
itself; and a follow-up that fails only counts in
`stats().replica_write_failures`.

## Namespaces

A namespace is a flat, opaque byte string that scopes a key: the same key
name in two namespaces (or in a namespace versus the default, un-namespaced
keyspace) is two independent entries. `client.namespace(ns)` returns a
lightweight handle with the same `get`/`get_bytes`/`set`/`delete` as the
client itself, just scoped to `ns`:

```python
users = client.namespace("users")
await users.set("alice", "admin")
await client.set("alice", "not the same entry")  # default namespace

print(await users.get("alice"))   # admin
print(await client.get("alice"))  # not the same entry
```

`ns` may be `str` (UTF-8 encoded) or `bytes`, with no length limit beyond
the same request-size rule keys and values already follow; it is never
interpreted — no delimiter, no escaping, no hierarchy. The handle is cheap,
shares the client's connections, and forwards to the same routing,
replication, hedged reads, response tags and compression the client itself
uses — a namespaced key's owners are computed from `(namespace, key)`
together, so two namespaces spread even identical key names across the
cluster rather than piling them on the same nodes. `client.namespace("")`
returns a handle equivalent to the client itself: the un-namespaced form is
the default namespace, and the SDK always speaks the wire protocol's legacy
frames for it, so an unchanged client talking to an older, pre-namespace
server keeps working. The handle becomes invalid, raising the same
`AlreadyClosedError` the client itself would, once the client it came from
is closed.

A namespace's keys are spread across every node by rendezvous hashing, so
clearing one isn't addressed to a single owner the way get/set/delete are.
`await users.clear()` drops every entry in that namespace; `namespace("")`
clears the default namespace rather than being rejected. `await
client.clear_all()` drops every namespace at once, the default one
included:

```python
await users.clear()       # only "users" is gone
await client.clear_all()  # every namespace, default included
```

Both fan a request out to every node the client currently knows about and
only succeed once each one has acknowledged it; a node that fails is given
one retry against a freshly refreshed node list before the call raises,
naming the node that still failed. Both are idempotent, so a caller can
simply retry a raised error, and both raise `AlreadyClosedError` after
`close()` like every other operation.

## Counters (incr/decr)

`incr`/`decr` atomically add (or subtract) an integer delta to a key and
return the new value:

```python
await client.set("visits", "0")
await client.incr("visits")        # 1
await client.incr("visits", 5)     # 6
await client.decr("visits", 2)     # 4 — decr(key, n) is just incr(key, -n);
                                    # it never sends a separate wire op
print(await client.incr("missing"))         # None — same miss convention as get()
```

`Namespace` has the same pair, scoped like its other operations. A miss
returns `None`, matching `get()`; a key whose stored value isn't an
integer INCR can operate on (or where applying the delta would overflow a
signed 64-bit integer) raises `NotNumericError`.

**Incompatible with `compress`.** A client constructed with
`compress=True` raises `CompressionIncompatibleError` from `incr`/`decr`
immediately, before any I/O: the wire result of an increment carries no
compression marker byte, so there is no way to forward it to replicas or
read it back safely (see "Value compression" below) — disable `compress`,
or use a separate client for counters.

A counter is exactly as volatile as any other entry: LRU eviction and TTL
expiry reclaim it like a plain `set`, so this is a fit for rate limiting
and approximate counters, not durable counts (billing, inventory).

In a cluster, only the primary owner actually runs the increment; its
result is then forwarded to the remaining owners as an ordinary `set`
rather than replaying the increment on them, so a replica can never drift
onto a value the primary doesn't itself hold (e.g. from an earlier
dropped replica write, or the replica separately evicting the key).

**At-least-once on a lost connection.** Unlike `get`/`set`/`delete`,
`incr`/`decr` are never transparently retried once their request has
actually reached the wire: if the primary applies the increment but the
connection dies before its reply comes back, resending it would
double-apply the delta. In that specific case the call raises
`ConnectionLostError` (a `ConnectionError` subclass) instead of silently
retrying, and the counter is left at whatever the primary actually
reached — it's up to the caller to decide whether to retry. A connection
that died *before* the request was ever sent (e.g. the server's idle
timeout closing it between calls) still redials and retries
transparently, exactly like `get`/`set`/`delete` — only a request that
may have already landed on the server is treated differently.

## Touch (touch / get_and_touch)

`touch` replaces an entry's TTL in place, without rewriting its value, and
returns whether the key existed. `get_and_touch` reads the value and
replaces the TTL in one step (`get_and_touch_bytes` is the raw companion):

```python
await client.set("session", "abc", ttl_seconds=60)
await client.touch("session", 300)             # True — now expires in 300 s
await client.touch("session", None)            # True — never expires
await client.get_and_touch("session", 300)     # "abc", expires in 300 s again
await client.touch("session", 0)               # True — expires at once
print(await client.touch("missing", 30))       # False — a touch never creates a key
```

`ttl_seconds` has **no default**: `None` removes the TTL and `0` expires the
entry at once, which is the opposite of `set()`, where `0` means no expiry.
A miss is `False` for `touch` and `None` for `get_and_touch`. `Namespace`
has both.

A touch never changes the value, so it cannot overwrite a write that lands
at the same time. Unlike `incr` and the compare-and-set family it is
idempotent: it goes to every owner of the key like a `set`, and a request
whose reply was lost is retried like `get`/`set`/`delete`, never raised as
`ConnectionLostError`. `get_and_touch` is a read that writes, so it goes to
the primary like a write (one refresh and retry on a wrong-node answer or a
connection failure; no hedging, and no fallback to a replica on a miss) and
the other owners are sent the plain touch.

Against a node older than the release that added the command, both raise
`ServerTooOldError`: such a node answers `En` and closes the connection (a node before 0.4.8 closes it without a reply).
Upgrade every node before using them.

### Many keys at once (touch_many / get_many_and_touch)

`touch_many` and `get_many_and_touch` (`get_many_and_touch_bytes` is the raw
companion) are the same two operations for a list of keys, in one round trip
per involved node instead of one per key:

```python
await client.set_many({"a": "1", "b": "2"}, ttl_seconds=60)
await client.touch_many(["a", "b", "missing"], 300)
# {"a": True, "b": True, "missing": False} — a touch never creates a key
await client.get_many_and_touch(["a", "b", "missing"], 300)
# {"a": "1", "b": "2"} — a miss is absent, as in get_many()
```

The TTL is one value for the whole batch and means what it means for
`touch`: no default, `None` removes it, `0` expires the keys at once. A key
given twice is touched once (the result holds it under each spelling used,
`"a"` and `b"a"` both), and a batch of more than 400 keys is split into
several frames, as for `get_many`. The same holds for `set_many`: besides the
400-key and 1 MiB limits, a frame's namespace length times its key count may
not exceed 64 MiB (the node refuses such a `set_many` or `touch_many` frame
and closes the connection), so a namespace over 167,772 bytes gets fewer keys
per frame (at least 64).
`Namespace` has all three.

Like `touch` it goes to every owner of each key and the primary's answer
decides. `get_many_and_touch` asks only a key's primary for the value, so a
node that is the primary of some keys in the batch and a replica of others
receives two frames, one with `G` and one without. A replica's failure is
counted in `stats().replica_write_failures` (once per key) and never fails
the batch. A value that did not fit in the node's reply (16 MiB per frame)
is left untouched and reads as a miss.

Keys whose primary still answers a wrong-node after one refresh and retry
raise `WrongNodeError` from `touch_many` and `PartialWrongNodeError`, with
the keys that did resolve in `partial_values`, from `get_many_and_touch`. A
primary that cannot be reached on both passes raises its connection error
(`PartialConnectionLostError` with `partial_values` for
`get_many_and_touch`, when some keys did resolve). With `ttl_seconds=0` a frame
whose connection was lost after it was written is not resent (the node may
have expired the keys already). In a cluster only that frame's keys count as
lost; the frames of the same batch that had not been sent yet still go out in
the refresh-and-retry pass. Against a single address or through a proxy there
is no such pass: the call raises at the first chunk that fails, the chunks
after it are never sent, and `touch_many` attaches nothing to the error
(`get_many_and_touch` attaches the hits of the chunks before it in
`partial_values`, when there were any). The error does not name the keys that
were not reached, so send the whole batch again. A touch is idempotent, so a
failed `touch_many` can simply be sent again. Both raise `ServerTooOldError`
against a node that has `t` but not `y`; when other primaries, or earlier
chunks of the batch, had already answered, `get_many_and_touch` raises its
subclass `PartialServerTooOldError` with their hits in `partial_values` (with
`ttl_seconds=0` those values are consumed, so they are not read again).

## Batched get and set

`get_many`/`get_many_bytes` and `set_many` (the `m`/`o` frames) fetch or
store several keys in one round trip per owner instead of one round
trip per key:

```python
await client.set_many({"a": "1", "b": "2"}, ttl_seconds=60)  # one shared TTL for the whole batch
values = await client.get_many(["a", "b", "missing"])
# values == {"a": "1", "b": "2"} — "missing" is simply absent
```

A missing key is simply absent from the returned dict, the same "a miss
is not an error" shape `get`/`get_bytes` use — and so is a key the node
could not fit: the values in one batch reply total at most 16 MiB, and a
hit past that budget is answered as a miss, so a batch of many large
keys can come back with fewer keys than exist (read such a key again on
its own rather than taking it for evicted). Keys may be `str` or
`bytes`, freely mixed within one call — the result dict is keyed by
whichever original object was passed in, not by its encoded bytes (a
`bytearray` or `memoryview` key, which a dict cannot always hold, by a
`bytes` copy of it). A
key repeated in a `get_many` (the same key twice, or `"a"` and `b"a"`,
which encode identically) is read once, as in the other SDKs, and the
result holds it under every spelling passed in (both `"a"` and `b"a"`
find the value); `set_many` still rejects two values
for one encoded key with `ValueError`, since which should win is
ambiguous. Both are also namespace-scoped:
`client.namespace(ns).get_many(...)`/`.set_many(...)`, same as
`get`/`set`.

**A batch never fails as a whole.** Each key's outcome is independent,
and a batched read survives an unreachable owner the way a single `get`
does: a key whose owner cannot be reached at the connection level (a
dead node, a certificate this client cannot verify) is read from its
next owner in rank order, so with replication the batch still resolves.
A chunk whose connection is lost in flight is first resent once to the
same owner on a new connection, as for a single `get`.
If some keys are still routed to the wrong node after one bounded
refresh-and-retry (the same policy `get`/`set` apply per key, not per
call), `get_many`/`get_many_bytes` raise `PartialWrongNodeError` — a
`WrongNodeError` subclass — whose `.partial_values` holds every key
that DID resolve, rather than discarding a mostly-successful batch. If
some keys' every owner was unreachable, they raise
`PartialConnectionLostError` (`.partial_values` the keys that did
resolve, `__cause__` the last connection error), or the bare connection
error when nothing resolved — a connection loss is never reported as a
wrong-node answer. `set_many` raises a plain `WrongNodeError` while
every other key in the batch was still stored; a key whose primary
could not be reached at all (no `W` was ever received) raises
`PartialSetConnectionLostError` instead, `.partial_keys` the keys whose
primary did store them. In single-node/proxy mode a `W` propagates
immediately, exactly like `get`/`set`'s own single-mode behavior — there
is no ring to refresh against. For the batched reads (`get_many`,
`get_many_and_touch`) the same single-node/proxy `W` raises
`PartialWrongNodeError` with the keys that did resolve, without a retry.

Within one `set_many` batch, the same node can be one key's primary and
another key's replica at once; it receives exactly one `o` sub-frame
either way, and only its answer for the keys it is primary for decides
those keys' outcome — a replica-held key's failure is counted in
`stats().replica_write_failures` and never fails the batch, and a replica's
`W` is followed up per key as for a plain `set` (see
[Replication](#replication)).

Very large batches are transparently split into more than one `m`/`o`
sub-frame per owner — callers never need to think about this. Hedged
reads and read repair do not apply to batches. When a batch
ends in `PartialWrongNodeError`/`PartialConnectionLostError`,
`get_many`'s `partial_values` are decoded as strictly as a successful
read's; a stored value that isn't valid UTF-8 is left out of them rather
than returned with replacement characters — use
`get_many_bytes` for the exact bytes.

## Compare-and-set

`put_if_absent`, `replace_if_present`, `replace`, and `delete_if_matches`
condition a write or delete on the key's *current* stored bytes, atomic on
the node that owns the key:

```python
# add()/putIfAbsent(): succeeds only if the key is absent.
await client.put_if_absent("lock:job-1", "worker-a")   # True — stored
await client.put_if_absent("lock:job-1", "worker-b")   # False — already held

# replace(key, value): succeeds only if the key currently holds *any* value.
await client.replace_if_present("lock:job-1", "worker-a-retry")  # True

# replace(key, old, new): succeeds only if the key's current bytes match
# a token from a prior read exactly.
value, token = await client.get_with_token("lock:job-1")
await client.set("lock:job-1", "someone-else")           # changed out from under us
await client.replace("lock:job-1", token, "worker-a")     # False — stale token

# remove(key, old): a digest-conditioned delete.
value, token = await client.get_with_token("lock:job-1")
await client.delete_if_matches("lock:job-1", token)        # True
```

`token` is not the value itself — it's `content_digest()`'s 32-character
hex digest of the value's exact stored bytes, normally obtained from
`get_with_token()` (the `get`/`get_bytes` companion that returns a token
alongside the value). Reconstructing a token from a value you already
hold, instead of one from a real prior read, is only correct if your
reconstruction is byte-identical to what the server actually stores —
exactly as sensitive to encoding as memcached's own value-based CAS, and
not guaranteed at all if `compress` differs between whoever wrote the
value and whoever built the token. The read-then-write-back path shown
above is always correct.

Every one of these returns a plain `bool` — a condition mismatch is
`False`, not an exception, the same idiom `delete()` already uses for
"nothing here to act on". Available on `Namespace` too.

**Not a distributed lock.** LRU eviction reclaims a key exactly as it
would after a plain `set`, CAS or not: a "lock" built from
`put_if_absent` plus a TTL can be silently double-acquired if the key is
evicted under memory pressure between the two callers' attempts.
`put_if_absent`/`replace`/`delete_if_matches` are atomic against
concurrent requests on the node that currently owns the key, the same
guarantee `incr`/`decr` make and no stronger.

In a cluster, only the primary owner evaluates the condition; its result
is then forwarded to the remaining owners as an ordinary `set`/`delete`
rather than replaying the conditioned op on them — the same rule
`incr`/`decr` follow, and for the same reason: a replica evaluating the
same condition against its own possibly-different copy could reach a
different outcome than the primary just did. See
[`docs/protocol.html#cas`](../../docs/protocol.html#cas) for the wire
format and the digest algorithm.

**At-least-once on a lost connection.** Like `incr`/`decr`, none of
these four are transparently retried once their request has actually
reached the wire: if the primary applies the CAS but the connection dies
before its reply comes back, resending it could misreport an
already-successful CAS as a mismatch. In that specific case the call
raises `ConnectionLostError` (a `ConnectionError` subclass) instead of
silently retrying — see incr/decr's own caveat above, which applies here
identically.

**What "never sent" means.** A non-idempotent request is
replayed after a redial only when this SDK can prove no complete frame
reached the server. Every nanocached SDK applies the same rule — the
connection was already closed before the frame was written, or the
write itself failed while the connection was still the SDK's own (a
failed write leaves at most a truncated frame, which the server never
executes) — but this runtime buffers writes in user space and flushes
them in the background, so a failed write does not bound what was
delivered: here only the closed-before-write case counts, and every
failure after the frame was handed to the socket is ambiguous and is
never replayed.

## Fire-and-forget replica writes

Off by default. `set`/`delete` normally wait for every replica leg to
finish, same as the primary. Enabling `fire_and_forget_replicas` returns
as soon as the primary acks, letting replica legs finish in the
background:

```python
client = await NanocachedClient.connect(
    [("cache.internal", 8357)],
    fire_and_forget_replicas=True,
)
```

Unlike `compress`, this is a pure latency/durability trade for this
client's own writes — it carries no wire format, and different clients
may use different settings freely. At most 32 replica writes across the
whole client run in the background at once; past that cap, further
replica legs run synchronously exactly as with the option off (a
graceful degrade, not a queue or a drop). `close()` gives any
still-in-flight background replica writes a chance to finish before
tearing down their connections.

Cancelling a single-key write (`asyncio.wait_for`) does not stop its replica
legs: they finish in the background. A leg a replica then refuses is counted
in `stats().replica_write_failures` but not sent on to the owners a refreshed
list adds, since it could overwrite a later write there. Cancelling a batched
write does stop them; each key its primary had answered and a replica had not
counts in `stats().replica_write_failures`.

A background leg never overwrites a later write of this client: a key that a
write, delete, expiring touch or clear begun after the leg's call was
answered has already been sent to that replica for is left out of the leg,
which does not count as a replica write failure. The same holds for a leg a
replica refused, which is sent on to the owners a refreshed node list adds.
The exception is an increment or compare-and-set on a node a refresh has just
made the key's primary: until that node answers, a leg still pending for it
can be sent behind the operation and overwrite its result.
A call never waits for the background leg of another. Writes that run at the
same time are not ordered.

## Read repair

Off by default. A clean miss (the key's first-reached owner reports it
missing) is normally accepted as-is. Enabling `read_repair` probes the
remaining owners before accepting that, and repairs the primary in the
background if one still has the value:

```python
client = await NanocachedClient.connect(
    [("cache.internal", 8357)],
    read_repair=True,
)
```

Closes the narrow window after a primary restart where a replica still
holds a key its (fresh) primary doesn't, at the cost of extra reads only
on the misses that hit that window. The repair write carries a fixed 60-second TTL — the wire protocol's `G` response never returns the original one to preserve, and no TTL at all would immortalize already-expired keys — and, like a
fire-and-forget replica write, is capped (the two share one in-flight
budget) and drained by `close()`. Past the cap the repair for that miss
is simply skipped: it only fires on an already-rare clean miss, and
losing one costs nothing beyond staying in the window for one more read.

The repair never replaces a value: it is a put-if-absent, so a `set` that
reaches the primary before it is kept. If that newer value expires or is
evicted before the repair arrives, the older one is still written, for the
60-second repair TTL. Only the key's primary accepts a put-if-absent: a node
that no longer is the primary refuses the repair, and the client then
refreshes its node list so that a later miss repairs the new primary.

A delete reaches the other owners only after the primary has answered, so
for about one round trip the primary misses while a replica still has the
key. A read landing there still returns the value being deleted, but the
repair does not write it back: it first waits as long as the primary read
that missed took (at least 5 ms, at most 50 ms), stops if the client was
closed meanwhile, then re-probes the primary (it must still miss) and that
replica (it must still hold the same bytes), and writes only if both hold. This narrows the window without
closing it: a delete whose replica legs take longer than that wait to land
can still have its value written back to the primary for up to the
60-second repair TTL.

## Hedged reads

Off by default. A read goes to the key's primary owner and moves on to
the next owner only when the primary *fails* — so one slow-but-alive
node (a saturated host, a bad link) makes every read that touches it
wait out its full round trip, and with `R` copies on `N` nodes that is
roughly `R/N` of all reads. Setting `read_hedge_after` (seconds, more than 0 and at most 365 days; anything else is a `ValueError`) sends
the same read to the next owner as well once the primary has been
silent for that long, and takes the first answer:

```python
client = await NanocachedClient.connect(
    [("cache.internal", 8357)],
    read_hedge_after=0.01,  # hedge after 10 ms
)
```

A hit from any owner is final. A miss is only final from the primary: a
replica's miss is provisional (it may simply lack the copy), so the
primary's answer is still waited for and hedging never turns a hit into
a miss — a genuine miss on a slow primary still pays its round trip. Pick
a value a few times the healthy p99 so a fast cluster hedges rarely: each
hedge costs one extra read on another owner. Needs `R >= 2`; with a
single copy there is nobody to hedge to. Writes are unaffected — every
copy must be written, so a slow owner bounds writes to it regardless
(`fire_and_forget_replicas` moves only the replica legs off the caller's
path). The losing leg of a hedge is left to finish and is drained by
`close()`. Rejected by `connect()` together with `via_proxy` (see Proxy
mode) — a proxy connection has no replicas of its own to hedge to either.

An owner that stops answering is tried last. Once an owner has 32 hedge
legs that were still unanswered when the hedge interval elapsed, reads
for keys it shares with another owner go to that other owner first, and
the silent one is asked only if the first does not answer, or to settle a
miss (the primary's answer is still waited for, as above). So while an
owner is slow, its replicas answer more of the reads, and a read no
longer pays the hedge interval or adds one more leg to the slow owner.
A leg counts only once it is unanswered after the hedge interval, so a
burst of concurrent reads to an owner that answers within the interval
does not count; an owner whose round trip is longer than the interval
under load is tried last by concurrency alone, which only changes the
order its replicas are asked in. When every owner of a key is in that
state the order is unchanged. Separately, a read whose answer came from
one owner normally leaves its other legs running; past 256 legs left
running that way a read waits for its own remaining legs instead, which
bounds what a client can accumulate against a cluster that is slow
throughout. Legs of reads still in flight do not count towards that
limit.

## Reconnect and keep-alive

`nanocached-node` closes connections idle for 60 seconds; the SDK keeps
its connections warm automatically: every 30 seconds it pings any
connection that real traffic has left idle for 15 seconds or more, so a
healthy connection never goes much past 45 seconds without traffic and an
idle timeout never severs a
healthy client. A request that finds its connection already closed (a node
restart, a network blip) redials it before sending. In cluster mode a
read whose connection is lost in flight is resent once to the same owner on
a new connection before it moves on to the next owner (a node's `En` and a
request timeout are not resent), and a request whose connection is lost is
also retried once, after a node-list refresh (an idempotent request always; `incr`/`decr` and the compare-and-set
calls only when the SDK can prove nothing was sent — see "What never sent
means" below). In single-node and `via_proxy` mode there is no node list to
refresh from, so a request that loses its connection while it is in flight is
not retried: it raises `ConnectionLostError` (or `ConnectFailedError` when
the redial fails), and the next call redials.

A request that timed out (no reply within the 30-second request deadline)
also raises `ConnectionLostError`, but the node or proxy was reachable and
simply did not answer, so a second attempt would most likely wait out
another deadline. In single-node and `via_proxy` mode it is therefore not
retried, idempotent or not. In cluster mode an idempotent call that fails
because the key's primary timed out (for a read, every owner) is still
retried once after the node-list refresh, because discovery may have dropped
that node by then. If it has not, the call waits out the deadline again: a
`set` whose primary has stopped answering can take two. `incr`/`decr` and
the compare-and-set calls are not retried after a timeout.

`connect()` itself tolerates a node that discovery still lists but that
can't be reached — typically one that just died and hasn't been evicted
yet (a window of seconds): the node is kept in the ring without a
connection, requests for its keys fail over per request exactly as they
would after a mid-life death, and it is redialed after the cooldown.
Only a cluster with no reachable node at all fails `connect()`.

An address whose redial just failed is treated as still down for
`reconnect_cooldown` seconds (default `1.0`, a `connect()` keyword
argument; `0` also means the default): requests routed to it during that
window fail immediately with the original dial error instead of each
paying another full 5-second connect timeout. Keep it short — a node that
genuinely recovers is shut out for at most this long. A negative or
non-finite value is rejected with `ValueError`;
`disable_reconnect_cooldown=True` switches the cooldown off (every request
that finds a dead connection then pays its own full dial attempt).

## Errors and stats

Every failure this SDK raises on its own behalf is a `NanocachedError`
subclass — catch that one class when you don't care which:

- `AuthenticationError` — the `auth_secret` handshake failed. Never
  transient; retrying with the same configuration cannot succeed.
- `ConnectFailedError` — a dial failed before anything was sent: the
  port refused the connection, the host did not resolve, the server
  reset or closed the connection during the handshake, the TLS handshake
  failed, the server answered `B` because it is at its connection limit,
  or the 5 s connect deadline passed. A `ConnectionError` subclass with
  the OS error, when there was one, as `__cause__`. Raised by `connect()`
  when no address could be reached and by any operation whose redial of
  a dead node fails. Nothing was sent, so retrying is always safe —
  unlike `ConnectionLostError` below.
- `WrongNodeError` — normally handled internally (a stale routing table
  is refreshed and the call retried once); it only escapes in
  single-node mode, where there is no discovery to refresh from.
- `DiscoveryBusyError` — a discovery server is warming up after a
  restart. Try another address, or retry shortly.
- `NotNumericError` — `incr`/`decr` found a stored value that isn't an
  integer INCR can operate on, or applying the delta would overflow a
  signed 64-bit integer (see Counters (incr/decr)).
- `CompressionIncompatibleError` — `incr`/`decr` was called on a client
  constructed with `compress=True`; raised immediately, before any I/O
  (see Counters (incr/decr)).
- `RetryableError` — a request was answered the retryable-error status
  `R` three times running. `R` means the request itself failed
  transiently — today, `nanocached-proxy` sends it when its upstream
  node was briefly unreachable and survived its own one refresh-and-
  retry — while the connection stayed perfectly healthy throughout. This
  SDK already retries transparently on `R`: up to 2 retries (3 attempts
  total, sleeping 50ms then 100ms between attempts) on the SAME
  connection, with no reconnect and no node-list refresh — `R` is never
  treated as a connection error, a `W`, or an `E`. `RetryableError` only
  surfaces once that budget is exhausted; the connection remains open
  and usable, so retrying the call itself (most likely against the same
  connection) is safe and often immediately successful.

`client.stats()` returns a `ClientStats` snapshot of counters for
failures this client swallows or retries by design, so they stay
observable instead of silently invisible:

```python
stats = client.stats()
stats.replica_write_failures  # swallowed dead/disagreeing replica legs (client-side replication)
stats.read_repair_failures    # swallowed read-repair write-back failures
stats.refresh_failures        # node-list refreshes that produced no usable list (once per
                               # refresh, an empty roster included; a failed dial of a new node is not one)
stats.transient_retries       # every `R` received, whether the retry that followed succeeded
                               # or, after 3 attempts running, raised RetryableError
```

## Authentication and TLS

```python
client = await NanocachedClient.connect(
    [("cache.internal", 8357)],
    auth_secret="change-me",   # NANOCACHED_AUTH_SECRET on the server
    tls=True,                  # verifies against the platform trust store
)
```

For a self-signed or private-CA server, pass `ca` — a PEM file of trusted
root certificate(s), which replaces the default trust store:

```python
client = await NanocachedClient.connect(
    [("cache.internal", 8357)],
    tls=True,
    ca="cluster-ca.pem",
)
```

`ca` is only meaningful when `tls=True`; a `ca` set with `tls=False` is
rejected by `connect()` — it is almost always a forgotten
`tls=True`. An unreadable or unparseable CA file is a connect-time error
too.

Python 3.13 and later verify certificates strictly by default, which
includes refusing a CA-signed server certificate that has no Authority Key
Identifier (`CERTIFICATE_VERIFY_FAILED ... Missing Authority Key
Identifier`). Give leaves signed by a private CA `subjectKeyIdentifier=hash`
and `authorityKeyIdentifier=keyid` (`openssl x509 -req` adds neither); a
self-signed leaf is not affected.

## Value compression

Off by default. When enabled, values at or above `compression_threshold`
bytes are transparently DEFLATE-compressed on `set` and decompressed on
`get`/`get_bytes`:

```python
client = await NanocachedClient.connect(
    [("cache.internal", 8357)],
    compress=True,
    compression_threshold=256,  # default; bytes, below which values are stored as-is
)
```

**Every client that reads or writes a given set of keys must agree on
`compress`.** This is a per-keyspace format decision, not a per-client
preference — enabling it prefixes every value this client writes with a
one-byte marker, so a client with `compress=False` reading one of those
values gets the marker byte back as if it were part of the value (wrong,
silently), and a client with `compress=True` reading a value written
before compression was enabled anywhere risks misreading that value's
first byte as the marker (a `DecompressionError`, or — if that byte
happens to be the "uncompressed" marker by chance — a silently wrong
read). There is no dual-mode migration path: only turn this on for a
fresh keyspace, or only after every client touching an existing one has
upgraded and enabled it together. Incompressible data (already-compressed
media, random bytes) is passed through unchanged rather than bloated.

**Incompatible with `incr`/`decr`.** A `compress=True` client
raises `CompressionIncompatibleError` from both immediately rather than
produce a value the protocol can't safely round-trip — see "Counters
(incr/decr)" above.

## Notes

- Requests are pipelined per connection, matching
  the TypeScript SDK: concurrent callers on the same connection each pay
  only their own network latency, not everyone else's ahead of them.
- This SDK speaks the current wire protocol (rendezvous hashing,
  replication-aware `L`/`W`); it requires an up-to-date server. Against a server that predates response tags it falls back to an untagged connection, where replies are matched to requests by order alone — see [docs/protocol.html#untagged-desync](../../docs/protocol.html#untagged-desync) for what that cannot promise.
- `client.closed` is a read-only property, `True` once `close()` has run. The other SDKs spell it `isClosed`/`is_closed`; Python's own `io` and `asyncio` objects use `closed`, so this SDK does too.
- Only what `nanocached` exports (`__all__`) is public. Every module is private, including `nanocached._client`, `_connection` and `_hashring`; in particular `HashRing` and `DiscoveredNode` are not part of the API. The package ships a `py.typed` marker, so type checkers use its annotations.
- `close()` is a coroutine (like aiohttp's `ClientSession.close`): it
  returns only after any in-flight background replica writes finish and
  every connection is torn down. It also cancels an in-flight
  node-list refresh and waits for a redial to finish before returning — a guarantee
  the other SDKs' `close()` does not make — a deliberate Python-only
  guarantee, kept because asyncio makes it cheap here and
  it would slow `close()` down elsewhere. It is idempotent, but calling it again
  on an already-closed client prints a warning to stderr — usually a sign the client's
  lifecycle was mismanaged. Cancelled while it waits, it closes every
  connection at once, and the writes still in flight fail. Likewise, calling `connect()` again for the
  same single address while a previous connection to it is still open
  prints a warning ("was close() forgotten?"); this check is skipped for
  multi-address configs, where concurrent clients sharing an address list
  are legitimate. The check is per address within the process, not per
  client instance, so several clients to one single address trip it even
  when each is closed in turn; share one client, or use a multi-address
  config, if that is your shape.
- Caller mistakes (a negative `ttl_seconds`, an empty address list)
  raise host-language builtins (`ValueError`), not `NanocachedError` —
  the SDK's error family covers failures the server or network produced,
  a convention shared across the SDKs. Authentication
  failure is `AuthenticationError`, a `NanocachedError` subclass.

## Testing

```sh
cd sdk/python
python3 -m venv .venv && .venv/bin/python -m pip install --group dev  # pip >= 25.1
.venv/bin/ruff format --check .   # `ruff format .` applies it
.venv/bin/ruff check .
.venv/bin/mypy                    # strict on src/, non-strict on tests/
PYTHONPATH=src:tests .venv/bin/python -m unittest discover -s tests -v
```

The `dev` dependency group in `pyproject.toml` pins ruff and mypy;
`uv venv && uv pip install --group dev` does the same. The SDK itself has
no dependencies, and the tests run against in-process mock servers
(`tests/mock_servers.py`), so no server binary is needed.

## License

MIT
