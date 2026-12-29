# nanocached (Java)

Java client SDK for [nanocached](https://github.com/nanocached/nanocached),
a tiny distributed cache. Talks to either a single `nanocached-node` or a
`nanocached-discovery`-fronted cluster — the SDK figures out which from
the server's own handshake, so the calling code is identical either way.

Requires Java 17+. No runtime dependencies. Group/artifact:
`org.nanocached:nanocached`.

## Quick start

```java
import org.nanocached.NanocachedClient;
import org.nanocached.NanocachedClient.Address;

import java.util.List;
import java.util.Optional;

// Point at a single node, or at a discovery server fronting a
// cluster — same call either way.
NanocachedClient.Options options = NanocachedClient.builder()
        .addresses(List.of(new Address("127.0.0.1", 8357)));

try (NanocachedClient client = NanocachedClient.connect(options)) {
    client.set("greeting", "hello", 60);          // TTL in seconds, 0 = no expiry
    Optional<String> value = client.get("greeting");   // empty when missing
    boolean existed = client.delete("greeting");
}
```

Keys and values are `byte[]`, with `String` convenience overloads
(encoded as UTF-8; a `String` that is not well-formed UTF-16 — one with
a lone surrogate — throws `IllegalArgumentException` rather than being
encoded with `?` in its place, which would make it the same key as the
one with a literal `?`). `get`/`get(byte[])` decode the value as strict UTF-8
and return `Optional<String>` (a value that isn't valid UTF-8 throws
`java.io.UncheckedIOException`); `getBytes`/`getBytes(byte[])` return the
raw `Optional<byte[]>` without decoding. The client is thread-safe;
each connection it holds costs one reader thread, and every connection
in the process shares one request-timeout thread;
requests are pipelined per connection — concurrent
callers on the same connection each pay only their own network latency,
not everyone else's ahead of them.

## Addresses and discovery replicas

`addresses` is a list of `Address(host, port)` pairs. A one-element list is
the single-target case; when the cluster runs more than one discovery
server, list them all — the initial connect tries them in order, and a
node-list refresh starts from the one that answered last, so an unresponsive
address does not cost its connect timeout at every refresh. An address that
is warming up after a restart (answers `B`) is skipped like an unreachable
one; if every address is warming up, `connect()` throws
`NanocachedException.DiscoveryBusy` — retry shortly.

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(
                new Address("10.0.0.1", 8357),
                new Address("10.0.0.2", 8357))));
```

## Replication

The cluster's replication factor R rides along with the node list, so the
SDK needs no configuration: `set`/`delete` fan out to all R owners of a key
(the primary's result decides; a dead replica never fails a write), and
`get` asks the primary, falling over to the next owner only when the holder
is unreachable, or still answers `W` after the node-list refresh its `W`
forced (a node restarted on its old address does, until discovery promotes
it, while the replica holds the key). `client.replication()` exposes the
factor in use. A write
whose primary just died recovers automatically once discovery drops the node
(bounded by its liveness timeout): the failed attempt forces a node-list
refresh and one retry. A refresh forced this way waits at least 200 ms after
the previous refresh finished: while discovery still lists a node that has
died, every operation routed to it fails, and without that floor each
failure would open its own discovery connection. A caller that fails inside
the window reuses the refresh that just finished, and callers that failed
while an older refresh was in flight (one that read discovery's list before
their failure) wait it out and share one follow-up refresh that starts when
the window has passed. The periodic 30-second refresh is not throttled. The
refresh of a list more than 30 seconds old runs in the background: the
operation that finds it starts it and goes on with the list it has, so a
discovery server that does not answer delays no operation. Two kinds of
operation wait for it: `clear`/`clearAll`, because a node missing from an
old list would be left uncleared, and the ones that cannot be sent twice
(`incr`/`decr`, the compare-and-set calls and a touch with TTL 0), because a
list that has changed could leave their outcome unknown.

A replica that answers `W` does not own the key by its own view of the
membership, so the node list the write was routed by is out of date and an
owner the current list names may never have been sent the write. The write
still succeeds on the primary's answer, and the refusal counts in
`stats().replicaWriteFailures()`, but before the call returns the SDK forces a
refresh and sends the same write to every owner of the refreshed list it has
not sent it to yet. This covers every replica write: `set`, `delete`, `touch`,
the replicated result of `incr`/`decr` and of the CAS methods, and each key of
`setMany` and `touchMany`/`getManyAndTouch` (sent per added owner in batched
frames, once the batch's passes are over). With `fireAndForgetReplicas` the
follow-up runs in the background leg, after the call has returned; it still
waits for the primary's answer (for a batch, for the passes) before it sends
anything. A replica leg that fails because a node-list refresh dropped its
node is followed up the same way: the refresh fails the requests in flight on
that node's connection that can be sent again, and the node, having left,
would have answered `W`. The connection itself is closed at once unless a
request that cannot be sent twice (`incr`/`decr`, a compare-and-set call, a
touch with TTL 0) still waits on it: then it stays open, for no new request,
until the last of those has its reply (the leaving node's `W` sends the call
to the new owner) or the request timeout ends it. A leg to a node the list still names (a dead node discovery has
not dropped yet) is not. It is one round: if the refreshed list names no owner
beyond those
already sent to, nothing more is sent; two replicas that both refused do not
both send to the same owner; when the primary failed too, nothing is sent,
since the retry over the refreshed list reaches those owners itself; and a
follow-up that fails only counts in `stats().replicaWriteFailures()`.

## Namespaces

`client.namespace(ns)` returns a lightweight, namespace-scoped handle
with the same `get`/`getBytes`/`set`/`delete` surface as the client
itself — the same key name in two namespaces (or the default,
un-namespaced keyspace) is three independent entries, since the
namespace enters routing (HRW over `(namespace, key)`) alongside the
key. `ns` accepts a `String` (UTF-8 encoded) or raw `byte[]` — a
namespace is an opaque, binary-safe byte string with no delimiter, no
escaping, and no hierarchy, just like a key.

```java
NanocachedClient.Namespace tenant = client.namespace("tenant-a");
tenant.set("greeting", "hello", 60);
Optional<String> value = tenant.get("greeting");   // "hello" — isolated from client.get("greeting")
```

A handle is cheap (holds only the namespace bytes and shares the
client's connections), forwards every call to the client's own
networking rather than duplicating it, and is invalid once `close()`
has run (the same `AlreadyClosed` a direct call raises).
`client.namespace("")` returns a handle equivalent to the client itself
— same routing, same wire frames — rather than being rejected.
`namespace.namespace()` returns the handle's namespace bytes, useful
when passing a handle around generically.

Talking to a namespace uses the `g`/`s`/`d` wire commands, additive to
the pre-namespace protocol; a pre-namespace server (0.3.0 or earlier) closes
the connection without a reply, so every node in the cluster must be upgraded
before namespaces are used. The un-namespaced API is unchanged and
remains the default — every existing key keeps its placement across the
upgrade.

`tenant.clear()` drops every entry in that one namespace — one sub-map
removal on each node, with the entries freed off the node's cache
thread, not a key-by-key scan — and
`client.clearAll()` drops every namespace, the default one included.
Neither is key-addressed, so in a cluster the client sends the command
to *every* node rather than ranking owners for a key; success requires
every node to ack, and a node that failed gets one node-list refresh and
one retry (the same recovery a stale-routing `W` gets) before the call
raises, naming any node still failing. Both are idempotent, so a caller
that sees either throw can simply call it again. `tenant.clear()` on a
handle from `client.namespace("")` clears just the default namespace
(`c 0`), not every namespace — use `clearAll()` for that.

```java
tenant.clear();      // just "tenant-a"
client.clearAll();   // every namespace, including the default one
```

## Counters (`incr`/`decr`)

`client.incr(key, delta)` atomically adds `delta` (a signed `long` — a
negative delta decrements) to the numeric value stored at `key`,
returning the new value; `client.decr(key, amount)` is the same op with
the amount negated — there is no separate decrement opcode on the wire.
Both default to `1` when called with no delta/amount. A missing key
returns `OptionalLong.empty()` (this INCR never auto-vivifies a counter
the way some other systems' does); a key whose stored value isn't a
plain decimal integer, or whose result would overflow a 64-bit counter,
throws `NanocachedException.NotNumeric`. Both exist on
`client.namespace(ns)` handles too, scoped exactly like `get`/`set`.

**Incompatible with value compression.** A client built with
`compress(true)` throws `NanocachedException.CompressionIncompatible` from
`incr`/`decr` immediately, before any I/O — see
[Value compression](#value-compression) for why.

```java
client.set("hits", "0");
client.incr("hits");         // 1
client.incr("hits", 9);      // 10
client.decr("hits", 4);      // 6
```

**A counter is exactly as volatile as `set`** — LRU eviction and TTL
expiry reclaim it like any other entry. Good for rate limiting and
approximate counters; not for durable counts (billing, inventory, or
anything you can't afford to silently lose to eviction).

**Not idempotent — at-least-once, not exactly-once, on a lost reply.**
Unlike `get`/`set`/`delete`, `incr`/`decr` is never blindly resent after
a connection failure: if the connection dies after the primary already
applied the delta but before its reply arrived, the SDK throws
`NanocachedException.ConnectionLost` rather than risk applying the
delta twice. See [Reconnect and keep-alive](#reconnect-and-keep-alive)
for the full rule.

In a cluster, only the primary owner runs the increment; the replicas
receive the primary's literal resulting value (and TTL) as an ordinary
`set` rather than replaying the increment themselves, so a replica that
missed an earlier write or independently evicted the key still converges
to the exact same bytes as the primary instead of drifting from it.

## Batched get and set

`getMany`/`getManyBytes` and `setMany`/`setManyBytes` (the `m`/`o`
frames) fetch or store several keys in one round trip per owner
instead of one round trip per key:

```java
client.setMany(Map.of("a", "1", "b", "2")); // shared ttlSeconds for the whole batch
Map<String, String> values = client.getMany(List.of("a", "b", "missing"));
// {"a": "1", "b": "2"} — "missing" is simply absent
```

A missing key is simply absent from the returned `Map`, the same "a
miss is not an error" shape `get`/`getBytes` use — and so is a key the
node could not fit: the values in one batch reply total at most 16 MiB,
and a hit past that budget is answered as a miss, so a batch of many
large keys can come back with fewer keys than exist (read such a key
again on its own rather than taking it for evicted). Both are also
namespace-scoped: `client.namespace(ns).getMany(...)`/`.setMany(...)`,
same as `get`/`set`. A node rejects an `o` or `y` frame whose namespace
length times key count exceeds 64 MiB, so a batch under a very long namespace
(over 167,772 bytes) is split into smaller frames than the usual 400 keys.

For keys that aren't UTF-8 text, the `byte[]`-keyed overloads are
*positional* rather than map-shaped, since a `byte[]` can't key a
`Map` by content: `getManyBytes(byte[][] keys)` returns a `byte[][]`
where `result[i]` is `keys[i]`'s value or `null` on a miss, and
`setManyBytes(byte[][] keys, byte[][] values, long ttlSeconds)` stores
`values[i]` under `keys[i]`:

```java
byte[][] keys = {opaqueKey1, opaqueKey2};
byte[][] values = client.getManyBytes(keys); // values[1] == null → miss
client.setManyBytes(keys, new byte[][] {v1, v2}, 60);
```

**A batch never fails as a whole.** Each key's outcome is independent,
and a batched read survives an unreachable owner the way a single `get`
does: a key whose owner cannot be reached at the connection level (a
dead node, a certificate this client cannot verify) is read from its
next owner in rank order, so with replication the batch still resolves.
If some keys are still routed to the wrong node after one bounded
refresh-and-retry (the same policy `get`/`set` apply per key, not per
call), `getMany`/`getManyBytes` throw
`NanocachedException.PartialWrongNode` — a `WrongNode` subclass whose
`partialValues` field holds every key that DID resolve, so existing
`catch (NanocachedException.WrongNode)` handling keeps working
unchanged while a caller that wants the partial results can read them
off the exception (`getMany`'s own decoded counterpart is
`NanocachedException.PartialWrongNodeStrings`; the positional
`getManyBytes(byte[][])` throws `PartialWrongNodeRaw`, whose
`partialValues` is the positional array and whose `unresolvedIndices`
tells an unresolved slot apart from a plain miss):

```java
try {
    return client.getMany(keys);
} catch (NanocachedException.PartialWrongNodeStrings partial) {
    return partial.partialValues;
}
```

If some keys' every owner was unreachable, `getMany`/`getManyBytes`
throw `NanocachedException.PartialConnectionLost` (`partialValues`
the keys that did resolve, the cause the last connection failure; the
decoded counterpart is `PartialConnectionLostStrings`, the positional
one `PartialConnectionLostRaw` with `unresolvedIndices`), or the bare
connection failure when nothing resolved — a connection loss is never
reported as a wrong-node answer. `setMany`/`setManyBytes` have nothing
to return on success, so they just throw a plain
`NanocachedException.WrongNode` on the wrong-node condition — every
other key in the batch was still stored; a key whose primary could not
be reached at all (no `W` was ever received) throws
`NanocachedException.PartialConnectionLostSet` instead, with the keys
whose primary did acknowledge in `succeededKeys`. These partial
exceptions are thrown whatever ended the batch after some keys had been
answered, and `getCause()` says which: a lost connection, an
`AuthenticationFailed` when the reconnect was rejected, an
`AlreadyClosed` when the client was closed meanwhile, or a
`RetryableError` from a proxy. A hit that cannot be decompressed is
left out of them, and of `PartialWrongNode`, rather than replacing the
error; a `getMany` that fails for nothing else throws
`DecompressionFailed`. In single-node/proxy mode a `W` propagates
immediately, exactly like `get`/`set`'s own single-mode behavior — there
is no ring to refresh against.

A key that appears more than once in a `getMany`/`getManyBytes` list is
fetched once (the result is a map anyway); in the positional
`getManyBytes(byte[][])` every position of a repeated key refers to the
same `byte[]`. Without this a long list of one repeated key would
cost one `m` frame per 400 copies and hold every frame's reply until the
call returned. When a `setMany`/`setManyBytes` retry pass runs after a
refresh, a key is re-sent only to the owners that have not acknowledged
it yet.

Within one `setMany`/`setManyBytes` batch, the same node can be one
key's primary and another key's replica at once; it receives exactly
one `o` sub-frame either way, and only its answer for the keys it is
primary for decides those keys' outcome — a replica-held key's
failure is counted in `stats().replicaWriteFailures()` and never fails the
batch, and a replica's `W` is followed up per key as for a plain `set` (see
[Replication](#replication)).

Very large batches are transparently split into more than one `m`/`o`
sub-frame per owner — callers never need to think about this. Hedged reads and read repair do not apply to batches.

## Compare-and-set

`putIfAbsent`/`replaceIfPresent`/`replace`/`deleteIfMatches` are
content-based compare-and-set: each returns a plain `boolean` — `true`
means the condition held and the write/delete happened, `false` means it
didn't and nothing changed. A mismatch is a normal outcome, not an
exception, exactly like `delete` returning `false` for a miss.

```java
client.putIfAbsent("lock:job-1", "worker-a");       // true: acquired
client.putIfAbsent("lock:job-1", "worker-b");       // false: already held

client.replaceIfPresent("config", "v2");            // only if some value exists

NanocachedClient.CasEntry current = client.getWithToken("counter").orElseThrow();
client.replace("counter", current.token(), "42");   // only if unchanged since the read
client.deleteIfMatches("counter", current.token()); // only if unchanged since the read
```

`replace`/`deleteIfMatches` take a **token**, not a literal expected
value — a 32-character digest of the key's exact stored bytes, obtained
from `getWithToken` (or computed directly from a value already in hand via
the static `NanocachedClient.contentDigest(byte[])`, as the JCache adapter
does for its `getAndPut` family, which never needs to GET first). Reconstructing a token from a
value the caller already holds, rather than one taken from a real prior
read, is only correct if that reconstruction is byte-identical to what
the server actually stores — the same hazard memcached's own value-based
CAS has; `getWithToken` is always correct since it hashes the exact bytes
just read. All four exist on `client.namespace(ns)` handles too, scoped
exactly like `get`/`set`.

**Not a distributed lock.** LRU eviction reclaims a CAS-written key
exactly as it would after a plain `set` — a key used as a lock
(`putIfAbsent` to acquire, a TTL to eventually release) can be silently
double-acquired if it's evicted under memory pressure between one
caller's acquire and its release. `putIfAbsent`/`replace`/etc. are atomic
against concurrent requests on the node that owns the key, the same
guarantee `incr` makes and no stronger.

In a cluster, only the primary owner evaluates the condition; a success's
literal result is forwarded to the replicas as an ordinary `set`/`delete`,
never by replaying the conditioned op — the same rule `incr` follows and
for the same reason. See [`docs/protocol.html#cas`](../../docs/protocol.html#cas)
for the wire-level details.

**Not idempotent — at-least-once, not exactly-once, on a lost reply**,
the same caveat `incr`/`decr` carries and for the same reason: a blind
resend after the primary already applied the store/delete would
re-evaluate the condition against the value it just wrote, almost always
reporting an already-succeeded call as a mismatch (`false`) instead of
the `true` it actually was. So none of `putIfAbsent`/`replaceIfPresent`/
`replace`/`deleteIfMatches` is retried after a connection failure that
happens once the request may have reached the server — they throw
`NanocachedException.ConnectionLost` instead. See
[Reconnect and keep-alive](#reconnect-and-keep-alive) for the full rule.

## Touch and getAndTouch

`touch` replaces an entry's TTL in place, without rewriting its value, and
returns whether the key existed. `getAndTouch` (and `getAndTouchBytes`)
reads the value and replaces the TTL in one step:

```java
client.set("session", "abc", 60);
client.touch("session", 300);                              // true — now expires in 300 s
client.touch("session", NanocachedClient.REMOVE_TTL);      // true — never expires
client.getAndTouch("session", 300);                        // Optional.of("abc")
client.touch("session", 0);                                // true — expires at once
client.touch("missing", 30);                               // false — a touch never creates a key
```

`ttlSeconds` has no default and is not `set`'s: `REMOVE_TTL` removes the TTL
and `0` expires the entry at once, which is the opposite of `set`, where
`0` means no expiry. Any other negative value throws
`IllegalArgumentException` before any network call. A miss is `false` for
`touch` and `Optional.empty()` for `getAndTouch`. `client.namespace(ns)`
handles have all three.

A touch never changes the value, so it cannot overwrite a write that lands
at the same time. Unlike `incr` and the compare-and-set family it is
idempotent: it goes to every owner of the key like a `set`, and a request
whose reply was lost is retried like `get`/`set`/`delete`, never thrown as
`ConnectionLost`. `getAndTouch` is a read that writes, so it goes to the
primary like a write (one refresh and retry on a wrong-node answer or a
connection failure; no hedging, and no fallback to a replica on a miss) and
the other owners are sent the plain touch.

Against a node older than the release that added the command, both throw
`NanocachedException.ServerTooOld`: such a node answers `En` and closes the
connection (a node before 0.4.8 closes it without a reply). Upgrade every node before using them.

### Many keys at once (touchMany / getManyAndTouch)

`touchMany` and `getManyAndTouch` (`getManyAndTouchBytes` is the raw
companion) are the same two operations for a list of keys, in one round trip
per involved node instead of one per key:

```java
client.setMany(Map.of("a", "1", "b", "2"), 60);
client.touchMany(List.of("a", "b", "missing"), 300);
// {a=true, b=true, missing=false} — a touch never creates a key
client.getManyAndTouch(List.of("a", "b", "missing"), 300);
// {a=1, b=2} — a miss is absent, as in getMany
```

The TTL is one value for the whole batch and means what it means for `touch`:
`REMOVE_TTL` removes it, `0` expires the keys at once. A key given twice is
touched once, and a batch of more than 400 keys is split into several
frames, as for `getMany`. The `byte[][]` forms (`touchMany(byte[][], long)`
returns a `boolean[]`, `getManyAndTouchBytes(byte[][], long)` a `byte[][]`
with `null` for a miss) are positional, like `getManyBytes(byte[][])`.
`client.namespace(ns)` handles have all of them.

Like `touch` it goes to every owner of each key and the primary's answer
decides. `getManyAndTouch` asks only a key's primary for the value, so a node
that is the primary of some keys in the batch and a replica of others
receives two frames, one with `G` and one without. A replica's failure is
counted in `stats().replicaWriteFailures()` (once per key) and never fails
the batch; a replica's `W` is followed up per key as for a plain `set` (see
[Replication](#replication)). A value that did not fit in the node's reply (16 MiB per frame) is
left untouched and reads as a miss.

Failures follow `getMany`: `getManyAndTouch` throws
`PartialWrongNodeStrings` (keys whose primary still answers a wrong-node
after one refresh and retry) or `PartialConnectionLostStrings` (a primary
that cannot be reached on both passes), each carrying the keys that did
resolve; the raw and positional forms throw the matching `PartialWrongNode`,
`PartialConnectionLost` and `...Raw` classes. A primary being down never
reads as a wrong-node. `touchMany` carries no partial result: it throws a
plain `WrongNode` or the connection failure, and since a touch is idempotent
the whole batch can simply be sent again. Against a node that has `t` but not
`y` both throw `ServerTooOld` (`command()` is `"y"`); in a cluster, when other
primaries had already answered, `getManyAndTouch` throws its subclass
`PartialServerTooOldStrings` (or `PartialServerTooOld` / `PartialServerTooOldRaw`
for the raw and positional forms) with their hits attached. With `ttlSeconds`
`0` those values are consumed, so they are not read again.

## Fire-and-forget replica writes

Off by default. `set`/`delete` normally wait for every replica leg to
finish, same as the primary. Enabling `fireAndForgetReplicas` returns
as soon as the primary acks, letting replica legs finish in the
background:

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("cache.internal", 8357)))
        .fireAndForgetReplicas(true));
```

Unlike `compress`, this is a pure latency/durability trade for this
client's own writes — it carries no wire format, and different clients
may use different settings freely. At most 32 replica writes across the
whole client run in the background at once; past that cap, further
replica legs run synchronously exactly as with the option off (a
graceful degrade, not a queue or a drop). `close()` waits for any
still-in-flight background replica writes before tearing down
connections.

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
missing) is normally accepted as-is. Enabling `readRepair` probes the
remaining owners before accepting that, and repairs the primary in the
background if one still has the value:

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("cache.internal", 8357)))
        .readRepair(true));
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

A delete reaches the primary first and the other owners only after the
primary has answered, so for about one round trip a replica still holds
a key its primary has just deleted. A read in that window returns the
replica's value, as any read racing a delete may. To keep it from writing
the deleted value back, the background repair first waits about one round
trip (the missed primary read's own time, between 5 and 50 ms), then
reads the primary again, which must still miss, and the replica that hit,
which must still return the same bytes. Only then does it write; any
other outcome skips the repair. This narrows the window but does not
close it: a delete whose replica leg arrives after that recheck can still
be undone, and the deleted value is then served from the primary until
the repair's 60-second TTL runs out.

## Hedged reads

Off by default. A read goes to the key's primary owner and moves on to
the next owner only when the primary *fails* — so one slow-but-alive
node (a saturated host, a bad link) makes every read that touches it
wait out its full round trip, and with `R` copies on `N` nodes that is
roughly `R/N` of all reads. Setting `readHedgeAfter` sends the same read
to the next owner as well once the primary has been silent for that
long, and takes the first answer:

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("cache.internal", 8357)))
        .readHedgeAfter(Duration.ofMillis(10)));
```

A hit from any owner is final. A miss is only final from the primary: a
replica's miss is provisional (it may simply lack the copy), so the
primary's answer is still waited for and hedging never turns a hit into
a miss — a genuine miss on a slow primary still pays its round trip. Pick
a value a few times the healthy p99 so a fast cluster hedges rarely: each
hedge costs one extra read on another owner. Needs `replication() >= 2`;
with a single copy there is nobody to hedge to. Writes are unaffected —
every copy must be written, so a slow owner bounds writes to it
regardless (`fireAndForgetReplicas` moves only the replica legs off the
caller's path). The losing leg of a hedge is left to finish and is
drained by `close()`.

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
throughout. A read whose thread is interrupted also leaves its legs
running, and they count the same way. Legs of reads still in flight do
not count towards that limit. Hedge legs run on a pool of their own (daemon threads named
`nanocached-hedge-leg`, idle ones retiring after a minute), so legs held
by an owner that has stopped answering do not take the threads replica
writes run on.

## Reconnect and keep-alive

`nanocached-node` closes connections idle for 60 seconds; the SDK keeps
its connections warm automatically: every 30 seconds it pings any
connection that real traffic has left idle for 15 seconds or more, so a
healthy connection never goes much past 45 seconds without traffic and an
idle timeout never severs a
healthy client, and a request that does find its connection dead (a node
restart, a network blip) redials and retries once transparently — but
**only when the dead connection had genuinely never sent the request**
(e.g. it had already gone idle-timed-out before this call began). A
request that timed out (no reply within the 30-second request deadline)
is not redialed and resent, for idempotent requests too: the node was
reachable and simply did not answer, so a second attempt would most
likely wait out another deadline — a `set` whose replica has stopped
reading costs one deadline, not two. For
`get`/`set`/`delete`/`clear`, which are idempotent, that is the only case
that matters. `incr`/`decr`/`putIfAbsent`/`replaceIfPresent`/`replace`/
`deleteIfMatches` are **not** idempotent: if the connection instead dies
*after* the request reached the server — the primary applied it but the
reply was lost — the SDK does not resend it (that would double-apply an
INCR, or report an already-succeeded CAS/delete-if-matches as a
mismatch); it throws `NanocachedException.ConnectionLost` instead,
leaving the caller unable to tell "definitely not applied" from
"applied, but the ack was lost" — at-least-once, not exactly-once,
and not something this SDK smooths over.

In a cluster, an idempotent call that fails because the key's primary
timed out (for a read, every owner) is still retried once after a
node-list refresh, because discovery may have dropped that node by then.
If it has not, the call waits out the deadline again: a `set` whose
primary has stopped answering can take two. The calls that are not
idempotent are not retried after a timeout.

**What "never sent" means.** A non-idempotent request is
replayed after a redial only when this SDK can prove no complete frame
reached the server: the connection was already closed before the frame
was written, or the write call itself failed while the connection was
still the SDK's own — a failed write leaves at most a truncated frame on
the wire, and the server never executes an incomplete request. Anything
after the frame was handed over in full (no reply, a request timeout, a
desynced reply, a close by another request's failure or by the timeout
watchdog while the write was in progress) is ambiguous and is never
replayed. Every SDK applies this same rule; the Node and asyncio SDKs,
whose runtimes buffer writes in user space and flush them in the
background, can only ever prove the first case. A connection that could
not be established at all (a dial that failed, for instance because the
key's primary just died, or whose address now answers the handshake with
something that is not a handshake reply, such as a web server's error
page) is the clearest case of it: nothing was sent, so
these requests, like `get`/`set`/`delete`, refresh the node list once and
retry against the fresh ranking, routing around the dead primary once
discovery has dropped it.

`connect()` itself tolerates a node that discovery still lists but that
can't be reached — typically one that just died and hasn't been evicted
yet (a window of seconds): the node is kept in the ring without a
connection, requests for its keys fail over per request exactly as they
would after a mid-life death, and it is redialed after the cooldown.
Only a cluster with no reachable node at all fails `connect()`.

An address whose redial just failed is treated as still down for
`reconnectCooldown` (default `Duration.ofMillis(1000)`): requests routed
to it during that window fail immediately with the original dial error
instead of each paying another full 5-second connect timeout. Keep it
short — a node that genuinely recovers is shut out for at most this long.

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("cache.internal", 8357)))
        .reconnectCooldown(java.time.Duration.ofMillis(1000))); // default
```

## SDK proxy mode (`viaProxy`)

Off by default. `addresses` must name discovery server(s); enabling
`viaProxy` connects through exactly one `nanocached-proxy` instead of
joining the cluster ring:

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("discovery.internal", 8357)))
        .viaProxy(true));
```

The client fetches the proxy roster from discovery and picks one proxy
at random — spreading a client fleet across the whole proxy tier instead
of piling everyone onto the first one — failing over to another proxy at
random if the chosen one is unreachable. `connect()` fails fast, naming
the address, if it turns out to be a cache node instead of a discovery
server: proxy mode has nothing to fetch a roster from in that case. An
empty roster (no proxy currently registered) is the SDK's normal connect
error too.

A proxy answers exactly like a single node that owns every key (full
`get`/`set`/`delete`, namespaces, `clear`/`clearAll`, tags, keep-alive,
and compression all work unchanged) — so from here on this client is in
its existing single-connection mode. Two things follow from having only
one connection and no ring view:

- **No client-side replication.** There is nothing to fan a write out to
  or read a fallback from — the proxy (and whatever's behind it) owns
  that.
- **`readHedgeAfter` is rejected.** Hedging needs a second owner to send
  the same read to; a single connection has none, so `connect()` refuses
  a `readHedgeAfter` set together with `viaProxy` rather than
  carrying an option that can never take effect.

On a lost connection, the client first retries the same proxy (it may
simply have restarted); only if that also fails does it re-fetch the
roster and pick another at random — reusing the same reconnect cooldown
and counters as any other single-mode redial, not a second reconnect
path. `close()` is unchanged.

## Authentication and TLS

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("cache.internal", 8357)))
        .authSecret("change-me")   // NANOCACHED_AUTH_SECRET on the server
        .tls(true)                 // verifies against the platform trust store
        .ca("/etc/nanocached/ca.pem")); // optional: trust this PEM CA instead
```

`tls` is a plain boolean, default `false`. `ca` names a PEM file of
trusted root certificate(s) — it's meaningful only when `tls` is `true`
(set without it, `connect()` rejects the options), and an
unreadable or unparseable CA file is a connect-time error. `ca` accepts a `java.nio.file.Path`, or a `String`
path / `java.io.File` via convenience overloads.

## Value compression

Off by default. When enabled, values at or above `compressionThreshold`
bytes are transparently DEFLATE-compressed on `set` and decompressed on
`get`/`getBytes`:

```java
NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
        .addresses(List.of(new Address("cache.internal", 8357)))
        .compress(true)
        .compressionThreshold(256)); // default; bytes, below which values are stored as-is
```

**Every client that reads or writes a given set of keys must agree on
`compress`.** This is a per-keyspace format decision, not a per-client
preference — enabling it prefixes every value this client writes with a
one-byte marker, so a client with `compress(false)` reading one of those
values gets the marker byte back as if it were part of the value (wrong,
silently), and a client with `compress(true)` reading a value written
before compression was enabled anywhere risks misreading that value's
first byte as the marker (a `NanocachedException.DecompressionFailed`, or
— if that byte happens to be the "uncompressed" marker by chance — a
silently wrong read). There is no dual-mode migration path: only turn
this on for a fresh keyspace, or only after every client touching an
existing one has upgraded and enabled it together. Incompressible data
(already-compressed media, random bytes) is passed through unchanged
rather than bloated.

Decompression is bounded three ways: one value may expand to at most
64 MiB, one `getMany`/`getManyBytes` response to at most 256 MiB across
the batch, and one client to at most four values' worth (4 × (64 MiB +
1 byte)) of DEFLATE output in flight at a time across every concurrent
read. Each decompression of a compressed value reserves the per-value cap
(plus the one byte used to detect an over-cap value) from that last
budget while it runs (its output size is not known in advance), so at
most four run at once per client and further ones wait; the budget is
released as soon as the value is returned — what a caller then holds is
the caller's. Before this bound, N concurrent reads of a 61 KB value
that inflates to 60 MiB held N × 60 MiB at once.

**Incompatible with `incr`/`decr`.** There is no marker byte for INCR's
plain-decimal-ASCII result, so a client with `compress(true)` refuses to
call `incr`/`decr` at all — see [Counters](#counters-incrdecr).

## close()

`close()` is idempotent; a second call still succeeds but prints a
warning to stderr (`nanocached: close() called again on an
already-closed client`) since it usually means the caller lost track of
this client's lifecycle. Likewise, calling `connect()` again for the
same single address while a previous connection to it is still open
warns to stderr — `was close() forgotten?`. That check is skipped for
multi-address configs, where concurrent clients sharing an address list
are legitimate. It is per address within the process, not per
client instance, so several clients to one single address trip it even
when each is closed in turn; share one client, or use a multi-address
config, if that is your shape.

## Errors

Every exception this SDK throws extends `NanocachedException` —
including `AuthenticationFailed` for a rejected secret — so one catch
clause covers "an expected nanocached failure". Caller mistakes (an
invalid TTL, an empty address list) throw `IllegalArgumentException`
instead: they indicate a bug in the calling code, not a nanocached
failure, a convention shared across the SDKs.

A `nanocached-proxy` may answer an individual request with a transient
failure (its upstream node was briefly unreachable and survived its own
one refresh-and-retry) instead of the fatal error-and-close a genuine
failure gets. The SDK retries that request transparently on the SAME
connection — up to 2 retries (3 attempts total), waiting 50ms then
100ms — before it ever surfaces to your code. If the third attempt is
still transient, `get`/`set`/`delete` throw
`NanocachedException.RetryableError`; the connection itself is
untouched — it is not closed or redialed, and stays usable for whatever
you call next. This never affects a `nanocached-node` or discovery
connection directly, but the SDK negotiates the capability on every
connection it dials regardless of what's on the other end.

`client.stats().transientRetries()` counts every retryable response
this client has received, including the final one on a request that
went on to throw `RetryableError` — next to the other by-design-swallow
counters (`replicaWriteFailures`, `readRepairFailures`,
`refreshFailures`, `backgroundWriteBugs`) that `stats()` already
exposes.

## Build

```sh
./gradlew spotlessApply   # format sources and build scripts (palantir-java-format)
./gradlew check           # spotlessCheck + javac -Xlint:all -Werror + Javadoc (doclint) + tests
./gradlew test            # unit tests against in-process mock servers
./gradlew jar
```

Gradle itself needs JDK 21+ (the build scripts' Eclipse Groovy formatter
runs in the Gradle JVM); the code compiles for Java 17 via a toolchain,
which Gradle downloads if it isn't installed.

This SDK speaks the current wire protocol (rendezvous hashing,
replication-aware `L`/`W`); it requires an up-to-date server. Against a server that predates response tags it falls back to an untagged connection, where replies are matched to requests by order alone — see [docs/protocol.html#untagged-desync](../../docs/protocol.html#untagged-desync) for what that cannot promise.

## License

MIT
