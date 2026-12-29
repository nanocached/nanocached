# nanocached

TypeScript/Node.js SDK for [nanocached](https://github.com/nanocached/nanocached),
a tiny distributed cache. Talks to either a single `nanocached-node` or a
`nanocached-discovery`-fronted cluster — the SDK figures out which from
the server's own handshake response, so the calling code is identical
either way.

Requires Node.js 22+. No runtime dependencies.

## Install

```sh
npm install nanocached
# or: pnpm add nanocached
```

## Quick start

```ts
import { NanocachedClient } from "nanocached";

// Point at a single node, or at a discovery server fronting a cluster —
// same options either way. `addresses` is always a list; a one-element
// list is the single-target case.
const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: 8357 }] });

await client.set("greeting", "hello", 60); // ttlSeconds; omit or pass 0 for no expiry

const value = await client.get("greeting"); // string | null, strict UTF-8
console.log(value); // "hello"

const bytes = await client.getBytes("greeting"); // Buffer | null, raw bytes

const existed = await client.delete("greeting"); // boolean

await client.close();
```

Keys and values may be `string` (encoded as UTF-8) or `Uint8Array`.
`get()` decodes the value as UTF-8 and rejects (a native `TypeError`) if it
isn't valid UTF-8 — never a silent replacement character. Use `getBytes()`
to read a value's raw bytes instead, e.g. for values this client didn't
itself write as a UTF-8 string.

## Namespaces

A *namespace* scopes a key: the same key name in two namespaces is two
independent entries, and the un-namespaced API above always addresses the
*default* namespace (the empty one). `client.namespace(ns)` returns a
lightweight handle scoped to `ns`, exposing the same operations with
identical semantics — routing, replication fan-out, hedged reads, `W`
refresh-and-retry, response tags, compression, error types:

```ts
const users = client.namespace("users");

await users.set("alice", "hello");
await client.set("alice", "goodbye"); // a different entry — the default namespace

console.log(await users.get("alice")); // "hello"
console.log(await client.get("alice")); // "goodbye"
```

`ns` accepts the same key-ish types as a key: a `string` is UTF-8 encoded, a
`Uint8Array` is used as-is. Namespaces are opaque bytes — no delimiter, no
escaping, no hierarchy — so any bytes are valid, including ones that would
look like a path separator. `namespace("")` is not an error; it returns a
handle that behaves exactly like `client` itself, since it addresses the
very same default namespace. A handle is cheap to create, shares the
client's connections, and — like every client method — throws
`AlreadyClosedError` once the client is closed. `handle.namespace` exposes
the raw namespace bytes back.

On a cluster, namespace participates in routing: `(namespace, key)` hashes
together, so the same key name in different namespaces can land on
different owners — this is consensus-critical, and every SDK and the
server pin the same test vectors for it. A pre-namespace `nanocached-node`
(0.3.0 or earlier) closes the connection on a namespaced request without a reply, so every
node in a cluster must be upgraded before clients start using namespaces.

`handle.clear()` drops every entry in that namespace, and
`client.clearAll()` drops every namespace at once, the default one
included:

```ts
await users.clear(); // just "users" is gone
await client.clearAll(); // every namespace, including the default one, is gone
```

Neither is key-addressed, so — unlike `get`/`set`/`delete` — a clear can't
be routed to a single owner: it's sent to *every* node in the cluster
concurrently. It only resolves once every node has acknowledged; if any
node failed, the node list is refreshed once and the clear is retried
against the refreshed list, exactly like a `W`/dead-primary retry. A node
that still fails after that raises the usual `NanocachedError`, naming it
— a clear never silently succeeds on only part of the cluster, and since
it's idempotent, the caller can just retry it. In standalone (single-node)
mode it's simply sent to that one node.

## Authentication

If the server was started with `NANOCACHED_AUTH_SECRET`, pass the same
secret:

```ts
const client = await NanocachedClient.connect({
  addresses: [{ host: "cache.internal", port: 8357 }],
  authSecret: process.env.NANOCACHED_AUTH_SECRET,
});
```

## TLS

If the server was started with `--tls-cert`/`--tls-key`:

```ts
// Certificate issued by a publicly trusted CA:
const client = await NanocachedClient.connect({ addresses, tls: true });

// Self-signed / private CA — trust exactly that certificate instead:
const client = await NanocachedClient.connect({
  addresses,
  tls: true,
  ca: "cluster-ca.pem", // path to a PEM file, read once inside connect()
});
```

`ca` is only meaningful when `tls: true`; a `ca` set with `tls` unset or
`false` is rejected by `connect()` — it is almost always a
forgotten `tls: true`. An unreadable or unparseable CA file is a
connect-time error too.

## Value compression

Off by default. When enabled, values at or above `compressionThreshold`
bytes are transparently DEFLATE-compressed on `set` and decompressed on
`get`/`getBytes`:

```ts
const client = await NanocachedClient.connect({
  addresses,
  compress: true,
  compressionThreshold: 256, // default; bytes, below which values are stored as-is
});
```

**Every client that reads or writes a given set of keys must agree on
`compress`.** This is a per-keyspace format decision, not a per-client
preference — enabling it prefixes every value this client writes with a
one-byte marker, so a client with `compress` off reading one of those
values gets the marker byte back as if it were part of the value (wrong,
silently), and a client with `compress` on reading a value written before
compression was enabled anywhere risks misreading that value's first byte
as the marker (a `DecompressionError`, or — if that byte happens to be
the "uncompressed" marker by chance — a silently wrong read). There is no
dual-mode migration path: only turn this on for a fresh keyspace, or only
after every client touching an existing one has upgraded and enabled it
together. Incompressible data (already-compressed media, random bytes) is
passed through unchanged rather than bloated. The request size limit applies
to the key and value as passed in, before compression: a pair exactly at the
limit is accepted, and the marker byte does not count against it.

**Incompatible with `incr`/`decr`**: a `compress`-enabled
client rejects `incr`/`decr` outright with `CompressionIncompatibleError`
— see [`incr`/`decr`](#incr--decr) above.

## Cluster behavior

When `connect()` reaches a discovery server, the SDK fetches the node list,
opens one pipelined connection per node, and ranks each key's owners with
the same rendezvous hashing every other nanocached client and node uses —
so all parties agree on which nodes hold a key.

### Replication

The cluster's replication factor R (how many nodes hold each key — set by
`nanocached-discovery --replication-factor`, default 2) rides along with
the node list, so the SDK needs no configuration:

- `set` fans out to all R owners in parallel; `delete` goes to the
  primary first and to the other owners once it has answered, so a primary
  that fails or answers `W` is rerouted before any replica lost its copy.
  If the primary is still unreachable after the retry (dead but still
  listed by discovery), the other owners are sent the delete anyway before
  the connection error is thrown, so a read that falls back to a replica
  does not return the deleted value.
  The primary's result is the operation's result; a dead replica never
  fails a write.
- `get` asks the primary and falls over to the next owner only when the
  holder is unreachable, or still answers `W` after the node-list refresh
  its `W` forced (a node restarted on its old address does, until discovery
  promotes it, while the replica holds the key) — a node death costs no cached data, not even a
  latency blip on keys whose primary survived.
- `client.replication` exposes the factor in use (1 against a single
  node).

The node list is re-fetched lazily when it is more than 30 seconds old. If a
node answers that it no longer owns a key (its view of the cluster changed),
the SDK refreshes the node list and retries that operation once. A refresh
forced this way waits at least 200 ms after the previous refresh finished:
while discovery still lists a node that has died, every operation routed to
it fails, and without that floor each failure would open its own discovery
connection. A caller that fails inside the window reuses the refresh that
just finished, and callers waiting on a refresh that started before their
failure share one follow-up refresh that starts when the window has passed.
A discovery outage degrades only topology updates: existing connections keep
serving traffic on the last-known node list. The refresh of a list more than
30 seconds old runs in the background: the operation that finds it starts it
and goes on with the list it has, so a discovery server that does not answer
delays no operation. Two kinds of operation wait for it: `clear`/`clearAll`,
because a node missing from an old list would be left uncleared, and the
ones that cannot be sent twice (`incr`/`decr`, the compare-and-set calls and
a touch with TTL 0), because a list that has changed could leave their
outcome unknown.

A replica that answers `W` does not own the key by its own view of the
membership, so the node list the write was routed by is out of date and an
owner the current list names may never have been sent the write. The write
still succeeds on the primary's answer, and the refusal counts in
`stats().replicaWriteFailures`, but before the call returns the SDK forces a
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
follow-up that fails only counts in `stats().replicaWriteFailures`.

### Fire-and-forget replica writes

Off by default. `set`/`delete` normally wait for every replica leg to
finish, same as the primary. Enabling `fireAndForgetReplicas` returns as
soon as the primary acks, letting replica legs finish in the background:

```ts
const client = await NanocachedClient.connect({
  addresses: [{ host: "cache.internal", port: 8357 }],
  fireAndForgetReplicas: true,
});
```

Unlike `compress`, this is a pure latency/durability trade for this
client's own writes — it carries no wire format, and different clients
may use different settings freely. At most 32 replica writes across the
whole client run in the background at once; past that cap, further
replica legs run synchronously exactly as with the option off (a
graceful degrade, not a queue or a drop). `close()` gives any
still-in-flight background replica writes a chance to finish before
tearing down their connections.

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

### Read repair

Off by default. A clean miss (the key's first-reached owner reports it
missing) is normally accepted as-is. Enabling `readRepair` probes the
remaining owners before accepting that, and repairs the primary in the
background if one still has the value:

```ts
const client = await NanocachedClient.connect({
  addresses: [{ host: "cache.internal", port: 8357 }],
  readRepair: true,
});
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

### Hedged reads

Off by default. A read goes to the key's primary owner and moves on to
the next owner only when the primary *fails* — so one slow-but-alive
node (a saturated host, a bad link) makes every read that touches it
wait out its full round trip, and with R copies on N nodes that is
roughly R/N of all reads. Setting `readHedgeAfterMs` sends the same read
to the next owner as well once the primary has been silent for that
long, and takes the first answer:

```ts
const client = await NanocachedClient.connect({
  addresses: [{ host: "cache.internal", port: 8357 }],
  readHedgeAfterMs: 10, // hedge after 10 ms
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
(`fireAndForgetReplicas` moves only the replica legs off the caller's
path). The losing leg of a hedge is left to finish and is drained by
`close()`.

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

### Discovery replicas

When the cluster runs more than one discovery server, list them all in
`addresses`:

```ts
const client = await NanocachedClient.connect({
  addresses: [
    { host: "10.0.0.1", port: 8357 },
    { host: "10.0.0.2", port: 8357 },
  ],
});
```

The initial connect tries the addresses in order, and a node-list refresh
starts from the one that answered last, so losing any one discovery replica
costs nothing. An address that is still warming up after a restart (it
answers `B` while re-learning cluster membership) is skipped like an
unreachable one; if *every* address is warming up, `connect()` rejects with
`DiscoveryBusyError` — retry shortly.

Addresses should point at discovery servers. If an address turns out to be
a cache node, the client pins itself to that one server (a single node
cannot provide cluster routing — the hash ring needs the name/address
pairs only discovery serves), and any remaining addresses go unused; when
several addresses were given, the client warns about this. Direct node
targets are meant for development or deliberate single-node deployments.

## SDK proxy mode (`viaProxy`)

Instead of routing directly to the cluster, a client can connect through
one `nanocached-proxy` — useful when the cluster's internal topology
shouldn't be exposed to every client (a fan-in/fan-out point, or a network
boundary discovery servers cross but individual nodes don't):

```ts
const client = await NanocachedClient.connect({
  addresses: [{ host: "cache.internal", port: 8357 }], // discovery addresses
  viaProxy: true,
});
```

`addresses` must still point at discovery servers — `viaProxy` fetches the
registered proxy roster from discovery (rather than the node list) and
connects to one proxy chosen at random, spreading a fleet of clients across
the available proxies; if the chosen proxy is unreachable, the client fails
over through the rest of the roster in random order. When every proxy in
the first non-empty roster is unreachable, `connect()` fails with the last
dial error; it does not ask the next discovery address, which serves the
same registry. If the first address
reached turns out to be a cache node instead of a discovery server,
`connect()` fails fast with a clear error, since proxy mode has no
direct-node fallback.

A proxy looks exactly like a single node that owns every key, so once
connected the client is in the same single-connection mode a direct node
address puts it in: no ring view, no per-node connections, and **no hedged
reads** — `connect()` rejects a `readHedgeAfterMs` set together with
`viaProxy`, since a proxy connection has no replicas to hedge
to and an option that can never take effect is a misconfiguration. Namespaces, `clear`/`clearAll`,
tags, keep-alive, and compression all work unchanged over that one
connection.

On a connection loss, the client first retries the same proxy (it may have
simply restarted); if that fails, it re-fetches the proxy roster and picks
another at random, the same reconnect/refresh machinery cluster mode uses
for the node list.
A retry that the proxy answers by rejecting the client's secret counts as
failed too. Once the other registered proxies have been tried, and while
the address stays in its
[reconnect cooldown](#idle-connections-reconnect-and-keep-alive) after such
a rejection, operations fail with the stored `AuthenticationError` and the
roster is not fetched again, so a client whose secret every proxy rejects
sends each of them one handshake per cooldown.

## Idle connections, reconnect, and keep-alive

`nanocached-node` closes connections idle for 60 seconds; the SDK keeps
its connections warm automatically: every 30 seconds it pings any
connection that real traffic has left idle for 15 seconds or more, so a
healthy connection never goes much past 45 seconds without traffic and an
idle timeout never severs a
healthy client. A request that finds its connection already closed (a node
restart, a network blip) redials it before sending. In cluster mode a read
(`get`, a hedge leg, a `getMany` chunk, a read-repair probe or recheck)
whose connection to an owner is lost while it is in flight is resent once to
that owner on a new connection before it moves on to the next owner; one that
timed out, or that the node refused with `En`, is not. In cluster mode and in
proxy mode a request whose connection is lost is also retried once, after a
node-list (cluster) or proxy-roster (proxy) refresh (an idempotent request
always; `incr`/`decr` and the compare-and-set calls only when the SDK can
prove nothing was sent — see "What never sent means" below). In single-node
mode there is nothing to refresh from, so a request that loses its connection
while it is in flight is not retried: it rejects with `ConnectionLostError`,
and the next call redials. Against a server that predates response tags it falls back to an untagged connection, where replies are matched to requests by order alone — see [docs/protocol.html#untagged-desync](../../docs/protocol.html#untagged-desync) for what that cannot promise.

A request that timed out (no reply within the 30-second request deadline)
also rejects with `ConnectionLostError`, but the node or proxy was reachable
and simply did not answer, so a second attempt would most likely wait out
another deadline. In single-node and in proxy mode it is therefore not
retried, idempotent or not. In cluster mode an idempotent call that fails
because the key's primary timed out (for a read, every owner) is still
retried once after the node-list refresh, because discovery may have dropped
that node by then. If it has not, the call waits out the deadline again: a
`set` whose primary has stopped answering can take two. `incr`/`decr` and
the compare-and-set calls are not retried after a timeout.

An address whose redial just failed is treated as still down for
`reconnectCooldownMs` (default 1000; `0` also means the default): requests
routed to it during that window fail immediately with the original dial error instead of each
paying another full 5-second connect timeout. Keep it short — a node that
genuinely recovers is shut out for at most this long. A negative or
non-finite value is rejected; `disableReconnectCooldown: true` switches the
cooldown off (every request that finds a dead connection then pays its own
full dial attempt).

`connect()` itself tolerates a node that discovery still lists but that
can't be reached — typically one that just died and hasn't been evicted
yet (a window of seconds): the node is kept in the ring without a
connection, requests for its keys fail over per request exactly as they
would after a mid-life death, and it is redialed after the cooldown. Only
a cluster with no reachable node at all fails `connect()`.

## Retryable-error status (`R`)

A node or proxy may answer any data operation (`get`/`set`/`delete`/
`clear`/`clearAll`) with a retryable-error status instead of the usual
reply: the request itself failed transiently — e.g. a `nanocached-proxy`'s
upstream node was briefly unreachable and stayed that way through the
proxy's own refresh-and-retry — but the connection is fine. Today only
`nanocached-proxy` emits this; the SDK handles it the same way on every
connection regardless.

The SDK retries such a request transparently, on the same connection: up
to 2 retries (3 attempts total), sleeping 50ms before the first retry and
100ms before the second. If the third attempt is still answered this way,
the operation rejects with `RetryableError` — but the connection itself is
never torn down or redialed over this, unlike every other error the SDK
raises; it stays open and immediately usable for the next operation.
Hedged reads (`readHedgeAfterMs`) need no special handling: a hedge leg
that hits this follows the same bounded retry on its own connection.

Every retry (whether it eventually succeeds or exhausts into
`RetryableError`) is counted in `client.stats().transientRetries` — see
[`client.stats()`](#api) below.

## `incr` / `decr`

Atomically add to (or subtract from) a key's stored counter:

```ts
await client.set("hits", "0");
await client.incr("hits"); // 1
await client.incr("hits", 5); // 6
await client.decr("hits", 2); // 4
```

`decr(key, delta)` is exactly `incr(key, -delta)` — there is no separate
wire operation for decrement, the server only ever sees `i`. Both default
`delta` to 1, and both work on a namespace handle too
(`client.namespace(ns).incr(...)`). A missing or expired key resolves
`null`, same as `get`'s own miss convention; a key whose stored value
isn't an integer `incr` can operate on (or where applying `delta` would
overflow) rejects with `NotNumericError`.

**Incompatible with value compression**: a client constructed
with `compress: true` rejects `incr`/`decr` immediately, before any I/O,
with `CompressionIncompatibleError`. The wire protocol has no marker byte
on incr/decr's ASCII result, so a compress-enabled client can neither incr
a key a compress-enabled `set` wrote (server-side `NotNumericError`) nor
have a later `get` decompress an incremented key's unmarked result — see
"Value compression" below. Disable `compress` or use a separate client for
counters.

**As volatile as `set`**: LRU eviction and TTL expiry reclaim an
incremented value exactly like any other entry. Good for rate limiting and
approximate counters; not for a durable count (billing, inventory) — use a
real datastore for that.

`delta` must be a safe integer (`Number.isInteger` and within
`±(2^53 - 1)`) — unlike the wire protocol's own signed 64-bit range, a JS
`number` can't exactly represent every value out that far, so this SDK
validates `delta` up front and rejects an unsafe one with a `RangeError`.
The *returned* counter value is checked the same way: if applying `delta`
pushes the counter past `Number.MAX_SAFE_INTEGER`, `incr`/`decr` reject
with `CounterOutOfRangeError` instead of silently handing back a rounded
`number` — the increment itself still happened (nothing is undone), only
the value returned from that particular call is refused.

In a cluster, only the primary owner ever runs the increment — replicas
receive its literal result as an ordinary `set` instead, using the exact
digit bytes the primary answered with (never a value re-derived from the
possibly-rounded `number`), so a replica can never drift from the primary
either by re-deriving the increment on its own or by a rounding mismatch,
even once a counter passes `Number.MAX_SAFE_INTEGER`.

**At-least-once, not exactly-once, on a connection loss.** Unlike
`get`/`set`/`delete`, `incr`/`decr` are not automatically retried after
every connection failure: if the primary node dies (or the connection is
already dead) *before* the request is ever sent, this SDK safely retries
against a freshly refreshed node list, same as `get`/`set`/`delete`. But
if the primary actually receives and applies the increment and only its
reply is lost, replaying it would double-apply the delta — so instead the
call throws `ConnectionLostError` and is **not** retried. The increment
may still have happened even though the call failed; a caller that must
know whether it did should `get()` the counter afterwards.

## Touch (`touch` / `getAndTouch`)

`touch` replaces an entry's TTL in place, without rewriting its value, and
resolves whether the key existed. `getAndTouch` reads the value and replaces
the TTL in one step (`getAndTouchBytes` is the raw companion):

```ts
await client.set("session", "abc", 60);
await client.touch("session", 300);            // true — now expires in 300 s
await client.touch("session", null);           // true — never expires
await client.getAndTouch("session", 300);      // "abc", expires in 300 s again
await client.touch("session", 0);              // true — expires at once
console.log(await client.touch("missing", 30)); // false — a touch never creates a key
```

`ttlSeconds` has **no default**: `null` removes the TTL and `0` expires the
entry at once, which is the opposite of `set()`, where `0` means no expiry.
Omitting it, or passing a negative or fractional number, throws a
`RangeError` before any I/O. A miss is `false` for `touch` and `null` for
`getAndTouch`. `NanocachedNamespace` has all three.

A touch never changes the value, so it cannot overwrite a write that lands
at the same time. Unlike `incr` and the compare-and-set family it is
idempotent: it goes to every owner of the key like a `set`, and a request
whose reply was lost is retried like `get`/`set`/`delete`, never thrown as
`ConnectionLostError`. `getAndTouch` is a read that writes, so it goes to
the primary like a write (one refresh and retry on a wrong-node answer or a
connection failure; no hedging, and no fallback to a replica on a miss) and
the other owners are sent the plain touch.

With `ttlSeconds` `0` the other owners are sent theirs only after the primary
has answered, not alongside it: a plain touch that expired a replica's copy
before a rerouted primary read it would turn a hit into a miss. A primary that
fails or answers wrong-node gets the call rerouted with no replica touched,
and these replica legs run outside the pipelined-order guarantee, like the
retry paths. `touchMany` and `getManyAndTouch` do the same: primary frames
first, then one plain frame per replica for the keys a primary answered. If
the primary's connection fails after the request was sent, the primary may
have expired the key, so the other owners are sent the touch anyway before
the connection error is thrown, and a read that falls back to a replica does
not return the value the caller expired. If the primary could not be reached
at all, even after the retry (it died and discovery still lists it), nothing
was sent: no other owner is touched, and the error has `requestWasSent`
`false`, so the call can be sent again once discovery has dropped the dead
node, and still finds the value.

Against a node older than the release that added the command, both throw
`ServerTooOldError`: such a node answers `En` and closes the connection (a node before 0.4.8 closes it without a reply).
Upgrade every node before using them.

### Many keys at once (`touchMany` / `getManyAndTouch`)

`touchMany` and `getManyAndTouch` (`getManyAndTouchBytes` is the raw
companion) are the same two operations for a list of keys, in one round trip
per involved node instead of one per key:

```ts
await client.setMany({ a: "1", b: "2" }, 60);
await client.touchMany(["a", "b", "missing"], 300);
// Map { a => true, b => true, missing => false } — a touch never creates a key
await client.getManyAndTouch(["a", "b", "missing"], 300);
// Map { a => "1", b => "2" } — a miss is absent, as in getMany()
```

The TTL is one value for the whole batch and means what it means for
`touch`: no default, `null` removes it, `0` expires the keys at once. A key
given twice is touched once, and a batch of more than 400 keys is split into
several frames, as for `getMany`. With a namespace longer than 167,772 bytes
the frames hold fewer keys, because the node refuses a `y` or `o` frame whose
namespace length times key count passes 64 MiB; `setMany` is split the same way. `NanocachedNamespace` has all three.

Like `touch` it goes to every owner of each key and the primary's answer
decides. `getManyAndTouch` asks only a key's primary for the value, so a node
that is the primary of some keys in the batch and a replica of others
receives two frames, one with `G` and one without. A replica's failure is
counted in `stats().replicaWriteFailures` (once per key) and never fails the
batch; a replica's `W` is followed up per key as for a plain `set` (see
[Replication](#replication)). A value that did not fit in the node's reply (16 MiB per frame) is
left untouched and reads as a miss.

Keys whose primary still answers a wrong-node after one refresh and retry
throw `WrongNodeError` from `touchMany` and `PartialWrongNodeError`, with
the keys that did resolve in `.partialValues`, from `getManyAndTouch`. A
primary that cannot be reached on both passes throws its connection error
(`PartialConnectionLostError` with `.partialValues` for `getManyAndTouch`,
when some keys did resolve). A touch is idempotent, so a failed `touchMany`
can simply be sent again. Both throw `ServerTooOldError` (its `command` is
`"y"`) against a node that has `t` but not `y`; when other primaries, or
earlier frames of the batch, had already answered, `getManyAndTouch` throws
its subclass `PartialServerTooOldError` with their hits in `.partialValues`
(with `ttlSeconds` `0` those values are consumed, so they are not read
again). Against a single node or a proxy, any other failure of a later frame
of a `getManyAndTouch` throws `PartialConnectionLostError` with the earlier
frames' hits in `.partialValues` and the failure as its `cause`, a
`RetryableError` included.

## Batched get and set

`getMany`/`getManyBytes` and `setMany`/`setManyBytes` (the `m`/`o`
frames) fetch or store several keys in one round trip per owner instead
of one round trip per key:

```ts
await client.setMany({ a: "1", b: "2" }); // shared ttlSeconds for the whole batch
const values = await client.getMany(["a", "b", "missing"]);
// values instanceof Map — {"a" => "1", "b" => "2"}; "missing" is simply absent
```

A missing key is simply absent from the returned `Map`, the same "a
miss is not an error" shape `get`/`getBytes` use — and so is a key the
node could not fit: the values in one batch reply total at most 16 MiB,
and a hit past that budget is answered as a miss, so a batch of many
large keys can come back with fewer keys than exist (read such a key
again on its own rather than taking it for evicted). Both are also
namespace-scoped: `client.namespace(ns).getMany(...)`/`.setMany(...)`,
same as `get`/`set`. Batch keys are always `string` — unlike single-key
`get`/`set`, `getMany`/`setMany` don't accept `Uint8Array` keys, since a
`Uint8Array` can't safely key a `Map` (reference, not content,
identity). A `setMany` batch is a plain object, so a key named
`__proto__` has to be added on a prototype-less one
(`Object.create(null)`) — an object literal drops that key before the
SDK sees it. A key repeated in a `getMany` is read once (the result is a
`Map`), so a list of many copies of one key costs one key's worth of
request and reply.

**A batch never fails as a whole.** Each key's outcome is independent,
and a batched read survives an unreachable owner the way a single `get`
does: a key whose owner cannot be reached at the connection level (a
dead node, a certificate this client cannot verify) is read from its
next owner in rank order, so with replication the batch still resolves.
If some keys are still routed to the wrong node after one bounded
refresh-and-retry (the same policy `get`/`set` apply per key, not per
call), `getMany`/`getManyBytes` throw `PartialWrongNodeError` — a
`WrongNodeError` subclass whose `.partialValues` property holds every
key that DID resolve, so existing `catch (WrongNodeError)` handling
keeps working unchanged while a caller that wants the partial results
can read them off the error:

```ts
try {
  return await client.getMany(keys);
} catch (error) {
  if (error instanceof PartialWrongNodeError) return error.partialValues;
  throw error;
}
```

If some keys' every owner was unreachable, `getMany`/`getManyBytes`
throw `PartialConnectionLostError` (`.partialValues` the keys that did
resolve, the message naming the last connection error), or the bare
connection error when nothing resolved — a connection loss is never
reported as a wrong-node answer. `setMany`/`setManyBytes` have nothing
to return on success, so they just throw a plain `WrongNodeError` on
the wrong-node condition — every other key in the batch was still
stored; a key whose primary could not be reached at all (no `W` was
ever received) throws `PartialConnectionLostError` instead,
`.partialValues` the keys whose primary did store them. A batch split
into several frames throws `PartialConnectionLostError` whatever ended it
once an earlier frame was answered: a lost connection, an
`AuthenticationError` when the reconnect was rejected, an
`AlreadyClosedError` when the client was closed meanwhile, or a
`RetryableError` from a proxy. `error.cause` says which, except for a
cluster's `setMany`. In single-node/proxy mode a `W` propagates
immediately, exactly like `get`/`set`'s own single-mode behavior — there
is no ring to refresh against.

Within one `setMany`/`setManyBytes` batch, the same node can be one
key's primary and another key's replica at once; it receives exactly
one `o` sub-frame either way, and only its answer for the keys it is
primary for decides those keys' outcome — a replica-held key's failure
is counted in `stats().replicaWriteFailures` and never fails the batch,
and a replica's `W` is followed up per key as for a plain `set` (see
[Replication](#replication)).

Very large batches are transparently split into more than one `m`/`o`
sub-frame per owner — callers never need to think about this. Hedged reads and read repair do not apply to batches.

## Compare-and-set

Conditional writes and deletes — `add`, `replace`, and a value-checked
`remove`:

```ts
await client.putIfAbsent("lock", "held", 30); // true: stored, key was absent
await client.putIfAbsent("lock", "held", 30); // false: already there, untouched

await client.replaceIfPresent("config", "v2"); // true only if a value already exists

const current = await client.getWithToken("config"); // { value, token } | null
if (current !== null) {
  await client.replace("config", current.token, "v3"); // true only if unchanged since the read
  await client.deleteIfMatches("config", current.token); // true only if unchanged since the read
}
```

`replace`'s (three-argument) and `deleteIfMatches`'s expected value is a
**token, not a literal** — a content digest (`contentDigest`) of the
key's exact stored bytes, obtained from `getWithToken` (or computed
directly from a value already in hand via the exported `contentDigest`
function). A condition mismatch is a normal `false`, never an exception —
the same idiom `delete()` already uses for "nothing to act on". All four
operations, plus `getWithToken`, are also available on a namespace handle
(`client.namespace(ns).putIfAbsent(...)`, etc.), with the same signatures
and semantics as above.

A token taken from a real `getWithToken` read is always correct. A token
*reconstructed* by re-serializing/re-compressing a value the caller
already holds — rather than one taken from an actual read — is only
correct if that reconstruction produces byte-identical output to what the
server actually stores: exactly as sensitive to encoding as memcached's
own value-based CAS, and not guaranteed across languages or compression
settings the way the read-then-write-back path always is.

**Not a distributed lock.** LRU eviction reclaims a key exactly as it
would after a plain `set`, CAS or not — a key used as a lock (`add` to
acquire, a TTL to eventually release) that gets evicted under memory
pressure lets a second caller's `putIfAbsent` succeed while the first
still believes it holds the lock. `putIfAbsent`/`replace`/
`deleteIfMatches` are atomic against concurrent requests on the node that
currently owns the key — the same guarantee `incr`/`decr` make, and no
stronger.

In a cluster, only the primary owner ever evaluates the condition —
replicas receive the literal result (the new value, or the deletion) as
an ordinary `set`/`delete` instead, so a replica can never reach a
different outcome by re-evaluating the same condition against its own
possibly-different copy. See docs/protocol.html#cas for the wire-level
spec.

**At-least-once, not exactly-once, on a connection loss.** Same caveat as
`incr`/`decr`: `putIfAbsent`/`replaceIfPresent`/`replace`/
`deleteIfMatches` only retry after a connection failure when the request
is provably known to have never reached the primary. If the primary
actually applied the write (or delete) and only its reply was lost, the
call throws `ConnectionLostError` instead of being replayed — replaying
it would evaluate the condition against the already-changed value and
could misreport a real success as `false`.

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

## API

- `NanocachedClient.connect(options)` —
  `options: { addresses, viaProxy?, authSecret?, tls?, ca?, compress?, compressionThreshold?, fireAndForgetReplicas?, readRepair?, readHedgeAfterMs?, reconnectCooldownMs?, disableReconnectCooldown? }`
  (`addresses` is a required, non-empty `NanocachedAddress[]`, each
  `{ host, port }`; see [SDK proxy mode](#sdk-proxy-mode-viaproxy) for
  `viaProxy`)
- `client.get(key)` — resolves `string | null`, strictly decoded as UTF-8
  (rejects with a `TypeError` if the value isn't valid UTF-8)
- `client.getBytes(key)` — resolves `Buffer | null`, the raw bytes
- `client.set(key, value, ttlSeconds = 0)` — `ttlSeconds` must be a
  non-negative integer; 0 (the default) means no expiry. A `Uint8Array` or
  `Buffer` value is not copied: it is read when the request is written,
  which can be after the call returns while the connection is busy, so
  leave it unchanged until the promise settles (a string is encoded when
  `set` is called). A replica write that outlives the call
  (`fireAndForgetReplicas`) and the read-repair write-back work from their
  own copies of a `Uint8Array` key and value, so both are yours again as
  soon as the promise settles
- `client.delete(key)` — resolves `boolean` (whether the key existed)
- `client.incr(key, delta = 1)` / `client.decr(key, delta = 1)` — resolves
  `number | null` (`null` on a miss); throws `NotNumericError` if the
  stored value isn't an integer `incr` can operate on, or
  `CounterOutOfRangeError` if the new counter exceeds
  `Number.MAX_SAFE_INTEGER`; see [`incr`/`decr`](#incr--decr) above
- `client.touch(key, ttlSeconds)` — resolves `boolean` (whether the key
  existed); `ttlSeconds` is required: `null` removes the TTL, `0` expires
  the entry at once. `client.getAndTouch(key, ttlSeconds)` — resolves
  `string | null`; `client.getAndTouchBytes(key, ttlSeconds)` — resolves
  `Buffer | null`; both throw `ServerTooOldError` against a node that
  predates the command; see [Touch](#touch-touch--getandtouch) above
- `client.touchMany(keys, ttlSeconds)` — resolves `Map<string, boolean>`
  (whether each key existed); `client.getManyAndTouch(keys, ttlSeconds)` —
  resolves `Map<string, string>`, missing keys absent;
  `client.getManyAndTouchBytes(keys, ttlSeconds)` — resolves `Map<string,
  Buffer>`; `ttlSeconds` is required, as for `touch`; see [Many keys at
  once](#many-keys-at-once-touchmany--getmanyandtouch) above
- `client.getMany(keys)` — resolves `Map<string, string>`, missing keys
  simply absent; `client.getManyBytes(keys)` — resolves `Map<string,
  Buffer>`; see [Batched get and set](#batched-get-and-set) above
- `client.setMany(values, ttlSeconds = 0)` — `values: Record<string,
  string>`; `client.setManyBytes(values, ttlSeconds = 0)` — `values:
  Record<string, Uint8Array>`; see [Batched get and set](#batched-get-and-set)
- `client.getWithToken(key)` — resolves `{ value: Buffer; token: string } |
  null`; see [Compare-and-set](#compare-and-set) above
- `client.putIfAbsent(key, value, ttlSeconds = 0)` — resolves `boolean`
  (`add`); see [Compare-and-set](#compare-and-set)
- `client.replaceIfPresent(key, value, ttlSeconds = 0)` — resolves
  `boolean` (two-argument `replace`); see [Compare-and-set](#compare-and-set)
- `client.replace(key, token, newValue, ttlSeconds = 0)` — resolves
  `boolean` (three-argument, token-conditioned `replace`); see
  [Compare-and-set](#compare-and-set)
- `client.deleteIfMatches(key, token)` — resolves `boolean`
  (token-conditioned `remove`); see [Compare-and-set](#compare-and-set)
- `contentDigest(value)` — pure function, resolves the 32-character
  lowercase hex content digest of `value`'s exact bytes; see
  [Compare-and-set](#compare-and-set)
- `client.namespace(ns)` — returns a `NanocachedNamespace` handle scoped to
  `ns` (a `string` or `Uint8Array`), exposing `get`/`getBytes`/
  `getWithToken`/`set`/`delete`/`getMany`/`getManyBytes`/`setMany`/
  `setManyBytes`/`clear`/`incr`/`decr`/`putIfAbsent`/`replaceIfPresent`/
  `replace`/`deleteIfMatches`/`touch`/`getAndTouch`/`getAndTouchBytes` with the same signatures and semantics as
  above; `handle.namespace` exposes the raw namespace bytes
- `handle.clear()` — resolves (`Promise<void>`) once every node in the
  cluster (or the single node in standalone mode) has cleared that
  namespace; see [Namespaces](#namespaces)
- `client.clearAll()` — resolves (`Promise<void>`) once every namespace,
  the default one included, has been flushed on every node
- `client.close()` — resolves (`Promise<void>`) after any in-flight
  background replica writes finish and all connections are closed; later
  calls reject with `AlreadyClosedError`; a second `close()` warns but
  stays idempotent. Awaiting it is optional — un-awaited, teardown still
  happens once the drain settles. An idle client does not keep the Node
  process alive (its sockets are `unref`'d while no request is pending,
  and `ref`'d again while one is), so a script that ends without calling
  `close()` exits once its last request has been answered, as with the
  other SDKs; `close()` is still how to release the connections promptly
  in a long-running process. `connect()` warns (`was close()
  forgotten?`) when called again for a single address whose previous
  connection is still open; the check is skipped for multi-address
  configs, where concurrent clients sharing an address list are
  legitimate. The check is per address within the process,
  not per client instance, so several clients to one single address trip
  it even when each is closed in turn; share one client, or use a
  multi-address config, if that is your shape
- `client.nodeUrls` — addresses currently connected to (introspection); read-only
- `client.isClosed()` — `true` once `close()` has run
- Option mistakes caught by `connect()` before anything is dialed (an empty `addresses`, `readHedgeAfterMs` not in (0, 365 days], `ca` without `tls`, a negative `reconnectCooldownMs`, ...) throw a builtin `RangeError`, like an invalid `ttlSeconds`; they are not a `NanocachedError`
- `client.stats()` — a snapshot `ClientStats` of counters for failures and
  events this client swallows or retries by design instead of raising
  them to a caller: `replicaWriteFailures`, `readRepairFailures`,
  `refreshFailures`, and `transientRetries` (every `R` received — see
  [Retryable-error status](#retryable-error-status-r) above); each count
  is monotonic for the lifetime of this client

Every error the SDK itself raises — `AlreadyClosedError`,
`WrongNodeError` (and its `PartialWrongNodeError` subclass, thrown by
`getMany`/`getManyBytes` when a batch is still partially wrong-node
after one refresh — see [Batched get and set](#batched-get-and-set)),
`ConnectionLostError`, `RetryableError`,
`NotNumericError`, `CounterOutOfRangeError`, `CompressionIncompatibleError`,
`ServerTooOldError`, `DecompressionError`, `DiscoveryBusyError`, and protocol/auth failures —
extends the exported `NanocachedError` base class, so `error instanceof
NanocachedError` distinguishes an expected nanocached failure from
everything else. A dial that fails — `ECONNREFUSED`, `ENOTFOUND`, a reset
during the handshake or while a discovery server answers its node or
proxy list, a TLS handshake that does not complete,
the 5 s connect deadline, or a node that answers `B` because it is at
its connection limit — throws `ConnectionLostError` with
`requestWasSent` `false` and, where there is one, the Node system error
as `cause`; so does a socket that dies under an established connection.
One dial failure is reported differently by `connect()`: an address that
accepts the connection and closes it without a reset before the
handshake reply (or, for a discovery server, before its list) has
arrived, or that answers the handshake with something that is no
handshake reply (a web server's `400 Bad Request`). When `connect()`
fails on such an address it rejects with a plain `NanocachedError` that
is not a `ConnectionLostError` and has no `requestWasSent`, so code that
retries `connect()` on `ConnectionLostError` has to match this error
separately. Once the client is connected, an operation whose redial
meets such an address throws the `ConnectionLostError` above.
When a write was sent, its connection was lost and the resend cannot
connect, the call throws the first attempt's error, with `requestWasSent`
`true`: the server may have applied it.
Only caller mistakes caught by argument validation stay outside the
family (e.g. an invalid `ttlSeconds` throws a builtin `RangeError`):
those indicate a bug in the calling code, not a nanocached failure, a
convention shared across the SDKs.

## Build

```sh
pnpm install
pnpm format         # oxfmt, in place (Markdown is left alone)
pnpm format:check   # what CI runs; fails on any unformatted file
pnpm lint           # oxlint, including type-aware rules (oxlint-tsgolint)
pnpm typecheck      # tsc --noEmit, strict
pnpm test           # node --test against in-process mock servers
pnpm build
```

## License

MIT
