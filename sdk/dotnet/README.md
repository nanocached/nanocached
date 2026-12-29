# Nanocached (.NET)

Async .NET client SDK for [nanocached](https://github.com/nanocached/nanocached),
a tiny distributed cache. Talks to either a single `nanocached-node` or a
`nanocached-discovery`-fronted cluster — the SDK figures out which from
the server's own handshake, so the calling code is identical either way.

Targets .NET 10+. No dependencies. NuGet package ID: `Nanocached`.
Version 0.6.0 is the last release that supports .NET 8 and .NET 9; both
reached end of support on 2026-11-10.

## Quick start

```csharp
using Nanocached;

// Point at a single node, or at a discovery server fronting a
// cluster — same call either way.
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options { Addresses = { ("127.0.0.1", 8357) } });

await client.SetAsync("greeting", "hello", ttlSeconds: 60);
string? value = await client.GetAsync("greeting");   // null when missing, strict UTF-8 decode
bool existed = await client.DeleteAsync("greeting");
```

`GetAsync` decodes the value as UTF-8 with a strict decoder — a value
that isn't valid UTF-8 throws `DecoderFallbackException` instead of
silently replacing bad bytes. The `string` overloads encode keys,
namespaces and values just as strictly: a string that is not
well-formed UTF-16 (one with a lone surrogate) throws
`ArgumentException` rather than being encoded with U+FFFD in its place,
which would make it the same key as the one with a literal U+FFFD. Use
`GetBytesAsync` for the raw bytes:

```csharp
byte[]? raw = await client.GetBytesAsync("greeting");
```

Keys and values accept `string` (UTF-8 encoded) everywhere, with `byte[]`
overloads of `GetAsync`/`GetBytesAsync`/`SetAsync`/`DeleteAsync` for raw
bytes. The client is thread-safe; requests are pipelined per connection
— concurrent callers on the same connection each pay
only their own network latency, not everyone else's ahead of them.

## Addresses and discovery replicas

`Options.Addresses` is a list of `(string Host, int Port)` targets, tried in
order — a single-element list is the common case. When the cluster runs more
than one discovery server, list them all; the initial connect tries them in
order, and a node-list refresh starts from the one that answered last, so an
unresponsive address does not cost its connect timeout at every refresh. An
address that is warming up after a restart (answers `B`) is skipped like an
unreachable one; if every address is warming up, `ConnectAsync()` throws
`DiscoveryBusyException` — retry shortly.

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("10.0.0.1", 8357), ("10.0.0.2", 8357) },
    });
```

## SDK proxy mode

Off by default. Set `ViaProxy` to route through one `nanocached-proxy`
from the fleet instead of connecting directly to the cluster:

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("discovery.internal", 8357) }, // discovery, not a proxy directly
        ViaProxy = true,
    });
```

`Addresses` must name discovery server(s) — `ConnectAsync` fetches the
current proxy roster from discovery and connects to one proxy, chosen at
random (spreading a fleet of clients across the proxy fleet); pointing
`ViaProxy` at a plain node address fails fast with a clear error instead
of silently pinning to it. A proxy looks exactly like a single node that
owns every key (full `Get`/`Set`/`Delete`, never routing-stale), so once
connected the client is in its ordinary single-connection mode: **no
ring, no per-node connections, and no hedged reads** — there is nobody
else to hedge to, so `ConnectAsync` rejects a `ReadHedgeAfter` set
together with `ViaProxy` (an option that can never take
effect is a misconfiguration, not something to ignore). Namespaces, `ClearAsync`/`ClearAllAsync`, response
tags, keep-alive, and compression all work unchanged over the one
connection.

On reconnect, the client first retries the same proxy (it may simply
have restarted); only if that also fails does it re-fetch the roster
from discovery and fail over to another proxy chosen at random — reusing
the same lazy reconnect-on-use plumbing every other mode uses, not a
second mechanism.

## Namespaces

A namespace is a flat, opaque byte string that scopes a key: the same key
name in two namespaces is two independent entries — useful for sharing one
cluster across tenants or subsystems without key-prefixing conventions.
`client.Namespace(...)` returns a lightweight `NanocachedNamespace` handle
exposing the same operations as the client:

```csharp
NanocachedNamespace users = client.Namespace("users");

await users.SetAsync("42", "alice", ttlSeconds: 60);
string? name = await users.GetAsync("42");   // "alice"
bool existed = await users.DeleteAsync("42");

// A different namespace, or the client itself, never sees "42" above —
// same key name, independent entries.
await client.SetAsync("42", "not alice");
```

The handle is cheap (it shares the client's connections and dials
nothing of its own) and forwards every call to the client, so it gets
identical routing, replication fan-out, hedged reads, `W`
refresh-and-retry, response tags, and compression — nothing about
namespaces duplicates the client's networking. It becomes invalid once
the owning client is closed, raising the same `AlreadyClosedException`
the client's own methods do.

`client.Namespace("")` (the empty namespace) is equivalent to the client
itself: it sends the legacy `G`/`S`/`D` frames, byte-for-byte, and hashes
exactly as an un-namespaced key always has — so existing code that never
touches namespaces is completely unaffected, and an unnamespaced
deployment reached through `Namespace("")` is wire-indistinguishable
from calling the client directly. `Namespace(byte[])` accepts a raw,
binary-safe namespace too — there's no delimiter, no escaping, and no
hierarchy, so a namespace may contain any bytes.

Namespaces also enter cluster routing: a key's owners are computed from
`(namespace, key)` together, not the key alone, so the same key name in
different namespaces can land on different owners — this is what keeps a
common key (e.g. a per-tenant `config`) from piling every namespace's
copy onto the same few nodes. Namespaced frames need a server that
understands them; talking `g`/`s`/`d` to a pre-namespace node (0.3.0 or earlier) gets a
closed connection with no reply, so upgrade every node before using namespaces.

`ClearAsync()` drops every entry in a namespace in one call — one
sub-map removal on each node, with the entries freed off the node's
cache thread, not a scan-and-delete — including on the
empty (default) namespace's own handle. `ClearAllAsync()`, on the client
itself, drops every namespace, the default one included:

```csharp
await users.ClearAsync();     // only "users" is gone
await client.ClearAllAsync(); // every namespace, including the default one
```

Neither is key-addressed, so in a cluster both fan out to every node in
the client's current node list concurrently (a namespace's keys are
spread across all of them). Success requires every node to ack; on any
failure the node list is refreshed once and the clear retried against
the refreshed list, exactly like a stale-routing retry elsewhere in this
SDK — a node still failing after that raises a `ConnectionLostException`
naming it, never a silent partial clear. Both raise
`AlreadyClosedException` after `Close()`, like every other operation.

## Incr / Decr

`IncrAsync`/`DecrAsync` atomically increment or decrement a counter stored
as a decimal integer:

```csharp
await client.SetAsync("hits", "0");
long? hits = await client.IncrAsync("hits", 1);   // 1
hits = await client.DecrAsync("hits", 1);          // 0, back to 0
```

`DecrAsync` is `IncrAsync` with the delta negated — there is no separate
decrement opcode on the wire. Both return `null` when the key is missing
or expired (the same convention `GetAsync` uses for a miss — INCR never
creates a counter from nothing) and throw `NotNumericException` when the
stored value isn't an integer, or applying the delta would overflow a
64-bit signed integer.

**As volatile as `Set`** — LRU eviction and TTL expiry reclaim an
incremented value like any other entry. Good for rate limiting or
approximate counters, not for durable counts (billing, inventory).

In a cluster, only the primary owner ever runs the increment; replicas
receive the resulting value via an ordinary `Set` instead of replaying
the delta, so a replica can never drift from the primary (e.g. after an
earlier dropped replica write). `NanocachedNamespace` exposes the same
`IncrAsync`/`DecrAsync` pair, scoped to its namespace.

**Not idempotent** — see [Reconnect and keep-alive](#reconnect-and-keep-alive)
for what that means for a request that loses its connection mid-flight.

**Incompatible with `Compress`** — a client constructed with `Compress =
true` throws `CompressionIncompatibleException` immediately, before any
I/O, from every `IncrAsync`/`DecrAsync` call (including
`NanocachedNamespace`'s). An incremented value can't safely round-trip
through compression, so disable `Compress` or use a separate client for
counters (see [Value compression](#value-compression)).

## Batched get and set

`GetManyAsync`/`GetManyBytesAsync` and `SetManyAsync`/`SetManyBytesAsync`
(the `m`/`o` frames) fetch or store several keys in one round trip per
owner instead of one round trip per key:

```csharp
await client.SetManyAsync(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }); // shared ttlSeconds for the whole batch
Dictionary<string, string> values = await client.GetManyAsync(new[] { "a", "b", "missing" });
// {"a": "1", "b": "2"} — "missing" is simply absent
```

A missing key is simply absent from the returned `Dictionary`, the same
"a miss is not an error" shape `GetAsync`/`GetBytesAsync` use — and so
is a key the node could not fit: the values in one batch reply total at
most 16 MiB, and a hit past that budget is answered as a miss, so a
batch of many large keys can come back with fewer keys than exist (read
such a key again on its own rather than taking it for evicted). Both are
also namespace-scoped: `client.Namespace(ns).GetManyAsync(...)`/
`.SetManyAsync(...)`, same as `GetAsync`/`SetAsync`. Batch keys are
always `string` — unlike single-key `GetAsync`/`SetAsync`,
`GetManyAsync`/`SetManyAsync` don't accept `byte[]` keys, since a
`byte[]` can't safely key a `Dictionary` (reference, not content,
identity).

**A batch never fails as a whole.** Each key's outcome is independent,
and a batched read survives an unreachable owner the way a single
`GetAsync` does: a key whose owner cannot be reached at the connection
level (a dead node, a certificate this client cannot verify) is read
from its next owner in rank order, so with replication the batch still
resolves. If some keys are still routed to the wrong node after one
bounded refresh-and-retry (the same policy `GetAsync`/`SetAsync` apply
per key, not per call), `GetManyAsync`/`GetManyBytesAsync` throw
`PartialWrongNodeException<T>` — a `WrongNodeException` subclass whose
`PartialValues` property holds every key that DID resolve, so existing
`catch (WrongNodeException)` handling keeps working unchanged while a
caller that wants the partial results can read them off the exception:

```csharp
try
{
    return await client.GetManyAsync(keys);
}
catch (PartialWrongNodeException<Dictionary<string, string>> partial)
{
    return partial.PartialValues;
}
```

If some keys' every owner was unreachable, `GetManyAsync`/
`GetManyBytesAsync` throw `PartialConnectionLostException<T>`
(`PartialValues` the keys that did resolve, `InnerException` the last
connection error), or the bare connection error when nothing resolved —
a connection loss is never reported as a wrong-node answer. In the string
variants a resolved value that is not valid UTF-8 is left out of
`PartialValues` instead of replacing the exception with a
`DecoderFallbackException`; the `...BytesAsync` variants still return its
exact bytes.
`SetManyAsync`/`SetManyBytesAsync` have nothing to return on success, so
they just throw a plain `WrongNodeException` on the wrong-node condition
— every other key in the batch was still stored; a key whose primary
could not be reached at all (no `W` was ever received) throws
`PartialConnectionLostException<HashSet<string>>` instead, with the keys
whose primary did acknowledge in `PartialValues`. In single-node/proxy
mode a `W` propagates immediately, exactly like `GetAsync`/`SetAsync`'s
own single-mode behavior — there is no ring to refresh against.

A key that appears more than once in a `GetManyAsync`/`GetManyBytesAsync`
list is fetched once (the result is a dictionary anyway). Without this a
long list of one repeated key would cost one `m` frame per 400 copies
and hold every frame's reply until the call returned. When a
`SetManyAsync`/`SetManyBytesAsync` retry pass runs after a refresh, a key
is re-sent only to the owners that have not acknowledged it yet.

Within one `SetManyAsync`/`SetManyBytesAsync` batch, the same node can
be one key's primary and another key's replica at once; it receives
exactly one `o` sub-frame either way, and only its answer for the keys
it is primary for decides those keys' outcome — a replica-held key's
failure is counted in `Stats().ReplicaWriteFailures` and never fails the
batch, and a replica's `W` is followed up per key as for a plain `SetAsync`
(see [Replication](#replication)).

Very large batches are transparently split into more than one `m`/`o`
sub-frame per owner — callers never need to think about this. A frame holds at most 400 keys, and for `o` and `y` also at most 64 MiB of namespace length times key count (the node's limit), so a very long namespace shrinks the chunk to as few as 64 keys. Hedged reads and read repair do not apply to batches.

## Compare-and-set

`PutIfAbsentAsync`, `ReplaceIfPresentAsync`, `ReplaceAsync`, and
`DeleteIfMatchesAsync` are content-based compare-and-set: each stores or
removes a key only if a condition holds against its *current* stored
bytes, and each returns a plain `bool` — `true` when the operation ran,
`false` on a condition mismatch. A mismatch is a normal outcome, never an
exception (the same idiom `DeleteAsync` uses for "nothing here to act
on").

```csharp
// add / putIfAbsent: succeeds only if the key is absent.
bool stored = await client.PutIfAbsentAsync("lock:job-42", "worker-1", ttlSeconds: 30);

// replace(key, value): succeeds only if the key currently holds any value.
bool replaced = await client.ReplaceIfPresentAsync("session:abc", "new-token");

// replace(key, old, new): succeeds only if the stored value's digest
// matches exactly — obtain the digest ("token") from a real prior read.
var current = await client.GetWithTokenAsync("counter-config");
if (current is { } value)
{
    bool updated = await client.ReplaceAsync("counter-config", value.Token, "new-config");
}

// remove(key, old): succeeds only if the stored value's digest matches.
bool removed = await client.DeleteIfMatchesAsync("counter-config", current!.Value.Token);
```

`ReplaceAsync`/`DeleteIfMatchesAsync`'s expected value is a **digest
("token"), not a literal value** — a 32-character lowercase hex string,
obtained from `GetWithTokenAsync`/`GetBytesWithTokenAsync` (the
compare-and-set counterparts of `GetAsync`/`GetBytesAsync`, also
returning `null` on a miss) or computed directly from a value you already
hold via the static `NanocachedClient.ContentDigest(byte[])`. The latter
shortcut is only correct if your own serialization reproduces the stored
bytes byte-for-byte — true within one client using one
serializer/compressor consistently, not guaranteed across languages or a
`Compress` mismatch (the same caveat memcached's own value-based CAS
has); reading the token from a real prior `GetWithTokenAsync` is always
correct.

**Not a distributed lock** — LRU eviction reclaims a key exactly as it
would after a plain `Set`, CAS or not: a key used as a lock (`add` to
acquire, a TTL to eventually release) can be evicted under memory
pressure, letting a second caller's `PutIfAbsentAsync` succeed while the
first caller still believes it holds the lock.

In a cluster, only the primary owner ever evaluates the condition;
replicas receive the literal resulting value (or removal) via an
ordinary `Set`/`Delete` instead of replaying the condition themselves, so
a replica can never reach a different outcome than the primary just did
— the same rule `IncrAsync`/`DecrAsync` follow. `NanocachedNamespace`
exposes the same methods, scoped to its namespace. See
[docs/protocol.html#cas](../../docs/protocol.html#cas) for the wire
format.

**Not idempotent** — same caveat as `IncrAsync`/`DecrAsync`; see
[Reconnect and keep-alive](#reconnect-and-keep-alive) for what that means
for a request that loses its connection mid-flight.

## Touch and GetAndTouch

`TouchAsync` replaces an entry's TTL in place, without rewriting its value,
and returns whether the key existed. `GetAndTouchAsync` (and
`GetAndTouchBytesAsync`) reads the value and replaces the TTL in one step:

```csharp
await client.SetAsync("session", "abc", ttlSeconds: 60);
await client.TouchAsync("session", 300);              // true — now expires in 300 s
await client.TouchAsync("session", null);             // true — never expires
await client.GetAndTouchAsync("session", 300);        // "abc"
await client.TouchAsync("session", 0);                // true — expires at once
await client.TouchAsync("missing", 30);               // false — a touch never creates a key
```

`ttlSeconds` is a required `long?` with no default, and it is not
`SetAsync`'s: `null` removes the TTL and `0` expires the entry at once,
which is the opposite of `SetAsync`, where `0` means no expiry. A negative
value throws `ArgumentOutOfRangeException` before any network call. A miss
is `false` for `TouchAsync` and `null` for `GetAndTouchAsync`.
`client.Namespace(ns)` handles have all three.

A touch never changes the value, so it cannot overwrite a write that lands
at the same time. Unlike `IncrAsync` and the compare-and-set family it is
idempotent: it goes to every owner of the key like a `SetAsync`, and a
request whose reply was lost is retried like `GetAsync`/`SetAsync`/
`DeleteAsync`, never thrown as `ConnectionLostException`. `GetAndTouchAsync`
is a read that writes, so it goes to the primary like a write (one refresh
and retry on a wrong-node answer or a connection failure; no hedging, and
no fallback to a replica on a miss) and the other owners are sent the plain
touch.

Against a node older than the release that added the command, both throw
`ServerTooOldException`: such a node answers `En` and closes the
connection (a node before 0.4.8 closes it without a reply). Upgrade every node before using them.

### Many keys at once (TouchManyAsync / GetManyAndTouchAsync)

`TouchManyAsync` and `GetManyAndTouchAsync` (`GetManyAndTouchBytesAsync` is
the raw companion) are the same two operations for a list of keys, in one
round trip per involved node instead of one per key:

```csharp
await client.SetManyAsync(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }, ttlSeconds: 60);
await client.TouchManyAsync(new[] { "a", "b", "missing" }, 300);
// { a: true, b: true, missing: false } — a touch never creates a key
await client.GetManyAndTouchAsync(new[] { "a", "b", "missing" }, 300);
// { a: "1", b: "2" } — a miss is absent, as in GetManyAsync
```

The TTL is one value for the whole batch and means what it means for
`TouchAsync`: `null` removes it, `0` expires the keys at once. A key given
twice is touched once, and a batch of more than 400 keys is split into
several frames, as for `GetManyAsync`. `client.Namespace(ns)` handles have
all three.

Like `TouchAsync` it goes to every owner of each key and the primary's answer
decides. `GetManyAndTouchAsync` asks only a key's primary for the value, so a
node that is the primary of some keys in the batch and a replica of others
receives two frames, one with `G` and one without. A replica's failure is
counted in `Stats().ReplicaWriteFailures` (once per key) and never fails the
batch; a replica's `W` is followed up per key as for a plain `SetAsync` (see
[Replication](#replication)). A value that did not fit in the node's reply (16 MiB per frame) is
left untouched and reads as a miss.

Failures follow `GetManyAsync`: `GetManyAndTouchAsync` throws
`PartialWrongNodeException<T>` (keys whose primary still answers a wrong-node
after one refresh and retry) or `PartialConnectionLostException<T>` (a
primary that cannot be reached on both passes), each carrying the keys that
did resolve in `PartialValues`. A primary being down never reads as a
wrong-node. `TouchManyAsync` carries no partial result: it throws a plain
`WrongNodeException` or the connection failure, and since a touch is
idempotent the whole batch can simply be sent again. Against a node that has
`t` but not `y` both throw `ServerTooOldException` (`Command` is `"y"`); in a
cluster, when other primaries had already answered, `GetManyAndTouchAsync`
throws its subclass `PartialServerTooOldException<T>` with their hits in
`PartialValues`. With a TTL of 0 those values are consumed, so they are not
read again. Catch `ServerTooOldException` as before; a test that asserts the
exact type needs `ThrowsAnyAsync`.

## Replication

The cluster's replication factor R rides along with the node list, so the
SDK needs no configuration: `SetAsync`/`DeleteAsync` fan out to all R owners
of a key (the primary's result decides; a dead replica never fails a write),
and `GetAsync`/`GetBytesAsync` ask the primary, falling over to the next
owner only when the holder is unreachable, or still answers `W` after the
node-list refresh its `W` forced (a node restarted on its old address does,
until discovery promotes it, while the replica holds the key).
`client.Replication` exposes the factor in use. A write whose primary just died recovers automatically once
discovery drops the node (bounded by its liveness timeout): the failed
attempt forces a node-list refresh and one retry. A refresh forced this way
starts at least 200 ms after the previous refresh finished: while discovery
still lists a node that has died, every operation routed to it fails, and
without that floor each failure would open its own discovery connection. A
caller that fails inside the window reuses the refresh that just finished
(its retry still runs), and callers that were waiting on a refresh that
began before their failure share one follow-up refresh that starts when the
window has passed. The 30-second staleness refresh is not delayed. The
refresh of a list more than 30 seconds old runs in the background: the
operation that finds it starts it and goes on with the list it has, so a
discovery server that does not answer delays no operation. Two kinds of
operation wait for it: `ClearAsync`/`ClearAllAsync`, because a node missing
from an old list would be left uncleared, and the ones that cannot be sent
twice (`IncrAsync`/`DecrAsync`, the compare-and-set calls and a touch with
TTL 0), because a list that has changed could leave their outcome unknown.

A `DeleteAsync` is sent to the other owners only once the primary has
answered, so a primary that was unreachable or answered `W` is retried
with no copy removed yet. If the primary is still unreachable after the
retry (it died and discovery still lists it), the other owners are sent
the delete anyway before the call throws `ConnectionLostException`: a
read that falls back to them then misses instead of returning the deleted
value.

A touch with a TTL of 0 (`TouchAsync`, `GetAndTouchAsync`,
`TouchManyAsync`, `GetManyAndTouchAsync`) follows the same order, with a
narrower rule: only when the connection was lost after the request was
sent (which is not resent, since the primary may have expired the key)
are the other owners sent the touch, and it is waited for even with
`FireAndForgetReplicas`, before the call throws `ConnectionLostException`.
A primary still unreachable after the retry was never sent the touch, so
no other owner is touched either: once discovery drops the dead primary,
sending the touch again still finds the value. In a batch this is decided
per key.

A replica that answers `W` does not own the key by its own view of the
membership, so the node list the write was routed by is out of date and an
owner the current list names may never have been sent the write. The write
still succeeds on the primary's answer, and the refusal counts in
`Stats().ReplicaWriteFailures`, but before the call returns the SDK forces a
refresh and sends the same write to every owner of the refreshed list it has
not sent it to yet. This covers every replica write: `SetAsync`,
`DeleteAsync`, `TouchAsync`, the replicated result of `IncrAsync`/`DecrAsync`
and of the CAS methods, and each key of `SetManyAsync` and
`TouchManyAsync`/`GetManyAndTouchAsync` (sent per added owner in batched
frames, once the batch's passes are over). With `FireAndForgetReplicas` the
follow-up runs in the background leg, after the call has returned; it still
waits for the primary's answer (for a batch, for the passes) before it sends
anything. A replica leg that fails because a node-list refresh dropped its
node is followed up the same way: the refresh fails the requests in flight on
that node's connection that can be sent again, and the node, having left,
would have answered `W`. The connection itself is closed at once unless a
request that cannot be sent twice (`IncrAsync`/`DecrAsync`, a compare-and-set
call, a touch with TTL 0) still waits on it: then it stays open, for no new
request, until the last of those has its reply (the leaving node's `W` sends
the call to the new owner) or the request timeout ends it. A leg to a node the list still names (a dead node discovery has
not dropped yet) is not. It is one round: if the refreshed list names no owner
beyond those
already sent to, nothing more is sent; two replicas that both refused do not
both send to the same owner; when the primary failed too, nothing is sent,
since the retry over the refreshed list reaches those owners itself; and a
follow-up that fails only counts in `Stats().ReplicaWriteFailures`.

## Fire-and-forget replica writes

Off by default. `SetAsync`/`DeleteAsync` normally wait for every replica
leg to finish, same as the primary. Enabling `FireAndForgetReplicas`
returns as soon as the primary acks, letting replica legs finish in the
background:

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        FireAndForgetReplicas = true,
    });
```

Unlike `Compress`, this is a pure latency/durability trade for this
client's own writes — it carries no wire format, and different clients
may use different settings freely. At most 32 replica writes across the
whole client run in the background at once; past that cap, further
replica legs run synchronously exactly as with the option off (a
graceful degrade, not a queue or a drop). `Close()` waits for any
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
missing) is normally accepted as-is. Enabling `ReadRepair` probes the
remaining owners before accepting that, and repairs the primary in the
background if one still has the value:

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        ReadRepair = true,
    });
```

Closes the narrow window after a primary restart where a replica still
holds a key its (fresh) primary doesn't, at the cost of extra reads only
on the misses that hit that window. The repair write carries a fixed 60-second TTL — the wire protocol's `G` response never returns the original one to preserve, and no TTL at all would immortalize already-expired keys — and, like a
fire-and-forget replica write, is capped (the two share one in-flight
budget) and drained by `Close()`. Past the cap the repair for that miss
is simply skipped: it only fires on an already-rare clean miss, and
losing one costs nothing beyond staying in the window for one more read.

The repair never replaces a value: it is a put-if-absent, so a `SetAsync` that
reaches the primary before it is kept. If that newer value expires or is
evicted before the repair arrives, the older one is still written, for the
60-second repair TTL. Only the key's primary accepts a put-if-absent: a node
that no longer is the primary refuses the repair, and the client then
refreshes its node list so that a later miss repairs the new primary.

A delete reaches the key's primary first and its other owners about one
round trip later, so a read that runs alongside a delete can find the
primary already missing while a replica still holds the key. That read
returns the deleted value. The repair is not written at once: the
background task waits for the round trip of the primary read that missed
(at least 5 ms, at most 50 ms), re-reads the primary, which must still
miss, and then the replica, which must still return the same bytes; only
then does it write. By then a racing delete has normally reached the
replica, so its value is not written back. A delete whose replica leg
takes longer than that wait can still be undone on the primary for the
60-second repair TTL: the check narrows the window, it does not close it.

## Hedged reads

Off by default. A read goes to the key's primary owner and moves on to
the next owner only when the primary *fails* — so one slow-but-alive
node (a saturated host, a bad link) makes every read that touches it
wait out its full round trip, and with `R` copies on `N` nodes that is
roughly `R/N` of all reads. Setting `ReadHedgeAfter` sends the same read
to the next owner as well once the primary has been silent for that
long, and takes the first answer:

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        ReadHedgeAfter = TimeSpan.FromMilliseconds(10), // hedge after 10 ms
    });
```

A hit from any owner is final. A miss is only final from the primary: a
replica's miss is provisional (it may simply lack the copy), so the
primary's answer is still waited for and hedging never turns a hit into
a miss — a genuine miss on a slow primary still pays its round trip. Pick
a value a few times the healthy p99 so a fast cluster hedges rarely: each
hedge costs one extra read on another owner. Needs `R >= 2`; with a
single copy there is nobody to hedge to. Writes are unaffected — every
copy must be written, so a slow owner bounds writes to it regardless
(`FireAndForgetReplicas` moves only the replica legs off the caller's
path). The losing leg of a hedge is left to finish and is drained by
`Close()`. `ConnectAsync` rejects a value that is not positive or is longer than a
year (the Java SDK's bound too). Rejected by `ConnectAsync` together with [SDK proxy
mode](#sdk-proxy-mode) (`ViaProxy`): a proxy connection has no ring and
nobody else to hedge to.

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
healthy client, and a request that does find its connection dead (a node
restart, a network blip) redials and retries once transparently — for
`GetAsync`/`SetAsync`/`DeleteAsync`/`ClearAsync`/`ClearAllAsync`, which
are idempotent, so replaying one after a redial is always safe. A
request that timed out (no reply within the 30-second request deadline)
is not redialed and resent, for idempotent requests too: the node was
reachable and simply did not answer, so a second attempt would most
likely wait out another deadline — a `SetAsync` whose replica has
stopped reading costs one deadline, not two.
In a cluster, an idempotent call that fails because the key's primary
timed out (for a read, every owner) is still retried once after a
node-list refresh, because discovery may have dropped that node by then.
If it has not, the call waits out the deadline again: a `SetAsync` whose
primary has stopped answering can take two. The calls that are not
idempotent (below) are not retried after a timeout.
`ConnectionLostException.TimedOut` tells such a failure apart.

**`IncrAsync`/`DecrAsync`, `PutIfAbsentAsync`/`ReplaceIfPresentAsync`/
`ReplaceAsync`, and `DeleteIfMatchesAsync` are NOT idempotent**: replaying a
fully-sent Incr would double-apply it, and replaying a
fully-sent CAS/conditional-delete could report an already-succeeded
operation as a mismatch. For these, the redial-and-retry only ever
resends the request when the connection is known to have died *before*
the request frame could be written at all (the idle-FIN case above —
nothing reached the server). If the frame was fully written and only the
reply was lost, the primary may already have applied the operation, and
these methods throw `ConnectionLostException` instead of guessing —
read the key back to find out which happened.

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
background, can only ever prove the first case. A request that finds its
node already gone from the member table (a node-list refresh dropped it
and is still dialing the nodes that replaced it) was never sent either, so
it is sent again after a refresh. A refresh that began before the failure may
still list the old nodes, so the request waits it out, then waits for the rest
of the 200 ms interval since it ended, runs one more refresh and is routed
again on the list that one installs.

`ConnectAsync` itself tolerates a node that discovery still lists but
that can't be reached — typically one that just died and hasn't been
evicted yet (a window of seconds): the node is kept in the ring without a
connection, requests for its keys fail over per request exactly as they
would after a mid-life death, and it is redialed after the cooldown. A
listed node that rejects the secret, or whose address now belongs to
something other than a cache node, is treated the same way, so a secret
that is wrong on only some nodes does not show up at connect time. Only
a cluster with no reachable node at all fails `ConnectAsync`, with the
last node's error (`AuthenticationFailedException` for a rejected secret);
a malformed address in the node list always does.

An address whose redial just failed is treated as still down for
`ReconnectCooldown` (default 1 second): requests routed to it during that
window fail immediately with the original dial error instead of each
paying another full connect timeout. Keep it short — a node that
genuinely recovers is shut out for at most this long. `TimeSpan.Zero`
means "use the default", not "disable it" — set `DisableReconnectCooldown`
instead to make every request pay its own full dial attempt.

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        ReconnectCooldown = TimeSpan.FromMilliseconds(1000), // default
        // DisableReconnectCooldown = true, // opt out of the cooldown entirely
    });
```

## Authentication and TLS

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        AuthSecret = "change-me",   // NANOCACHED_AUTH_SECRET on the server
        Tls = true,                 // system trust store
    });
```

An empty `AuthSecret` is the same as leaving it `null` — matching the
other SDKs — not a literal zero-length secret.

For a private CA, point `Ca` at a PEM file of trusted root certificate(s)
— it replaces the default trust store and is only consulted when `Tls`
is true (a set `Ca` with `Tls` false is rejected by `ConnectAsync`; an
unreadable or unparseable CA file when `Tls` is true is a
connect-time error too). The root is enough: a server certificate
issued through an intermediate CA is verified with the intermediates the
server sends in the handshake, as the Java and Rust SDKs do:

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        Tls = true,
        Ca = "/etc/nanocached/ca.pem",
    });
```

## Value compression

Off by default. When enabled, values at or above `CompressionThreshold`
bytes are transparently DEFLATE-compressed on `Set`/`SetAsync` and
decompressed on `Get`/`GetAsync`/`GetBytesAsync`:

```csharp
using NanocachedClient client = await NanocachedClient.ConnectAsync(
    new NanocachedClient.Options
    {
        Addresses = { ("cache.internal", 8357) },
        Compress = true,
        CompressionThreshold = 256, // default; bytes, below which values are stored as-is
    });
```

**Every client that reads or writes a given set of keys must agree on
`Compress`.** This is a per-keyspace format decision, not a per-client
preference — enabling it prefixes every value this client writes with a
one-byte marker, so a client with `Compress = false` reading one of
those values gets the marker byte back as if it were part of the value
(wrong, silently), and a client with `Compress = true` reading a value
written before compression was enabled anywhere risks misreading that
value's first byte as the marker (a `DecompressionException`, or — if
that byte happens to be the "uncompressed" marker by chance, or the
decoder doesn't reject the garbage that follows it — a silently wrong
read; raw DEFLATE has no checksum). There is no dual-mode migration
path: only turn this on for a fresh keyspace, or only after every
client touching an existing one has upgraded and enabled it together.
Incompressible data (already-compressed media, random bytes) is passed
through unchanged rather than bloated.

A compressed value whose DEFLATE stream ends early (a truncated or
corrupt write) fails the read with a `DecompressionException`, as in
the other SDKs. .NET's `DeflateStream` only reports that with
`System.IO.Compression.UseStrictValidation` on, so the SDK sets that
switch for the process the first time it compresses or decompresses,
unless the application has set it either way itself. .NET reads the
switch once, on the first use of `DeflateStream` in the process: an
application that uses `DeflateStream`, `GZipStream` or `ZLibStream`
before its first nanocached read or write should set the switch in its
own runtime configuration (`<RuntimeHostConfigurationOption
Include="System.IO.Compression.UseStrictValidation" Value="true" />` in
the project file) to get the same detection. With the switch on, those
streams also throw on truncated input elsewhere in the application
instead of returning a prefix.

Decompression is bounded three ways: one value may expand to at most
64 MiB, one `GetManyAsync`/`GetManyBytesAsync` response to at most
256 MiB across the batch, and one client to at most four values' worth
(4 × (64 MiB + 1 byte)) of DEFLATE output in flight at a time across
every concurrent read. Each decompression of a compressed value reserves
the 64 MiB per-value cap (plus the one byte used to detect an over-cap
value) from that last budget while it runs (its output size is not known
in advance), so at most four run at once per client and further ones wait;
the budget is released as soon as the value is returned — what a caller
then holds is the caller's. Before this bound, N concurrent reads of a
61 KB value that inflates to 60 MiB held N × 60 MiB at once.

**Incompatible with `IncrAsync`/`DecrAsync`** — see [Incr / Decr](#incr--decr).
A client with `Compress = true` raises immediately rather than produce a
counter value the protocol can't safely round-trip.

## Cancellation

Every async method of the client and of a namespace handle, and
`ConnectAsync`, takes an optional trailing `CancellationToken`. Requests are
pipelined on one connection and answered in order, so a request that is
already written cannot be taken back, and no token ever reaches the stream (a
half-written frame would desynchronize the pipeline). Cancelling therefore
**abandons the wait**: the task ends with `OperationCanceledException`, the
connection stays usable, and the operation may still run to completion on the
cluster, its result discarded.

- A token that is already cancelled when the call is made **sends nothing**.
- After a cancellation the outcome of a write, and above all of `IncrAsync`,
  `DecrAsync` and the compare-and-set calls, is unknown to the caller, exactly
  as after `ConnectionLostException`; read the key to learn what happened.
- A cancelled call that had not reached the wire yet (it was waiting for a
  ring refresh or a redial) keeps going and **may land after calls the
  caller made later**: `SetAsync(k, v1, token)` cancelled while it waited,
  then `SetAsync(k, v2)` completed, can still leave `v1` in the cache. A
  caller that must not have that writes the later value only once it has
  read the key, or uses `ReplaceAsync` with the token of the value it read.
- **Your `byte[]` arguments stay yours.** The abandoned operation may read its
  arguments after the call has thrown, so when the token can be cancelled the
  `byte[]` overloads that write or change a key's expiry (`SetAsync`,
  `DeleteAsync`, `IncrAsync`/`DecrAsync`, `TouchAsync`, `GetAndTouchAsync`,
  `PutIfAbsentAsync`, `ReplaceIfPresentAsync`, `ReplaceAsync`,
  `DeleteIfMatchesAsync`, and the values of `SetManyBytesAsync`) copy the key
  and value at the call, and you may reuse or overwrite your buffers (an
  `ArrayPool` rental, a request buffer) once the awaited call has completed,
  failed or been cancelled. A token that can never be cancelled (`default`) copies nothing.
  The `string` overloads encode the text at the call and never held your
  memory. Reads (`GetAsync`, `GetBytesAsync` and the like) are not copied: an
  abandoned read only fetches a value nobody awaits.
- A client that finishes connecting after `ConnectAsync` was cancelled is
  closed, not leaked.
- `DisposeAsync()` is `Close()` run on the thread pool, for `await using`:
  waiting for background replica writes and hedged reads does not block your
  thread.

## close()

`client.Close()` (or `Dispose()`/`using`) is idempotent; calling it a
second time is harmless but writes a warning to stderr, since it usually
means the caller lost track of the client's lifecycle. Likewise,
`ConnectAsync()` warns to stderr if it's called again for the same
single configured address while a previous connection to it is still
open — a sign `close()` was forgotten. Neither warning fires for
multi-address configs, since legitimate concurrent clients would make
that a false positive. The connect check is per address within the
process, not per client instance, so several clients to one single
address trip it even when each is closed in turn; share one client, or
use a multi-address config, if that is your shape.

## Errors

Every exception this SDK throws extends `NanocachedException` —
including `AuthenticationFailedException` for a rejected secret,
`NotNumericException` for an `IncrAsync`/`DecrAsync` whose stored value
isn't an integer, and `CompressionIncompatibleException` for
`IncrAsync`/`DecrAsync` called on a `Compress`-enabled client — so one
catch clause covers "an expected nanocached failure". A dial that fails
— the port refused the connection, the host did not resolve, the server
reset or closed the connection during the handshake, the 5 s connect
deadline, or a node that answers `B` because it is at its connection
limit — throws `ConnectionLostException`, with the
`SocketException`/`IOException` that caused it as `InnerException`; from
`ConnectAsync` when no address could be reached, and from any operation
whose redial of a dead node fails. A TLS certificate the client rejects
is the one dial failure `ConnectAsync` leaves as the original
`AuthenticationException`: it is a configuration error, not a server
that is away. Caller mistakes (an invalid TTL, an
empty address list) throw `ArgumentException` instead: they indicate a
bug in the calling code, not a nanocached failure, a convention shared
across the SDKs.

### Retryable errors and `TransientRetries`

`nanocached-proxy` may answer a request `R` instead of its usual reply
when the request specifically failed transiently (e.g. its upstream node
was briefly unreachable) — the connection itself is fine. This SDK
handles `R` transparently: it retries the same request on the same
connection up to twice more (three attempts total, 50ms then 100ms
apart) before the caller ever sees anything. Only if the third attempt
still answers `R` does the call fail, with `RetryableException` — the
connection is never closed or redialed for this (`R` is not a connection
error) and stays usable for the next operation.

Every `R` a connection receives — whether retried away transparently or
not — is counted in `client.Stats().TransientRetries`, alongside the
other swallowed-failure counters (`ReplicaWriteFailures`,
`ReadRepairFailures`, `RefreshFailures`, and `BackgroundWriteBugs`, which
counts an unexpected exception escaping a background replica write or a
read-repair task and must never increase). Nodes and discovery servers
accept the capability but never send `R` today; only
`nanocached-proxy` does, so this mainly matters in [SDK proxy
mode](#sdk-proxy-mode) — but the SDK handles it on every connection
regardless.

## Build

```sh
dotnet format src/Nanocached && dotnet format tests/Nanocached.Tests   # format, fix style and analyzer findings
dotnet format src/Nanocached --verify-no-changes && dotnet format tests/Nanocached.Tests --verify-no-changes   # check only, as CI does
dotnet build tests/Nanocached.Tests   # compiler, analyzers and code style; warnings fail the build
dotnet test tests/Nanocached.Tests    # unit tests against in-process mock servers
dotnet pack src/Nanocached
```

The repository's `global.json` asks for a .NET 10 SDK (10.0.404 or newer)
and rolls forward to a newer major one when no .NET 10 SDK is installed;
running the tests needs the .NET 10 runtime. Code-style and
naming rules live in the repository's `.editorconfig`; analyzer settings in
[`Directory.Build.props`](Directory.Build.props).

This SDK speaks the current wire protocol (rendezvous hashing,
replication-aware `L`/`W`); it requires an up-to-date server. Against a server that predates response tags it falls back to an untagged connection, where replies are matched to requests by order alone — see [docs/protocol.html#untagged-desync](../../docs/protocol.html#untagged-desync) for what that cannot promise. The hash
pipeline is pinned to cross-language test vectors that the server and
the TypeScript/Python/Java/Rust SDKs also assert.

## License

MIT
