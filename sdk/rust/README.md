# nanocached (Rust)

Async (tokio) client SDK for [nanocached](https://github.com/nanocached/nanocached),
a tiny distributed cache. Talks to either a single `nanocached-node` or a
`nanocached-discovery`-fronted cluster — the SDK figures out which from
the server's own handshake, so the calling code is identical either way.

## Quick start

```rust
use nanocached::{NanocachedClient, Options};

// Point at a single node, or at a discovery server fronting a
// cluster — same call either way.
let client = NanocachedClient::connect(Options::new().addresses([("127.0.0.1", 8357)])).await?;

client.set("greeting", "hello", 60).await?;             // TTL in seconds, 0 = no expiry
let value: Option<String> = client.get("greeting").await?;
let bytes: Option<Vec<u8>> = client.get_bytes("greeting").await?; // raw bytes, no UTF-8 check
let existed: bool = client.delete("greeting").await?;

client.close().await;
```

Keys and values are anything `AsRef<[u8]>`. `get` decodes the stored
value as UTF-8 with a strict decoder — a value that isn't valid UTF-8
returns `Error::InvalidUtf8` rather than lossily replacing the invalid
bytes; use `get_bytes` when a value might not be text. The client is a
cheaply cloneable handle — clones share one set of connections. Requests
are pipelined per connection — concurrent callers on
the same connection each pay only their own network latency, not
everyone else's ahead of them.

## Addresses and discovery replicas

`Options::addresses` takes every connect target as one list, tried in
order for the initial connect. A node-list refresh starts from the address
that answered last and moves on to the others only when that one does not
answer, so an unresponsive address costs its connect timeout once, not at
every refresh. A
single-node deployment is a one-element list:

```rust
let client = NanocachedClient::connect(Options::new().addresses([("127.0.0.1", 8357)])).await?;
```

When the cluster runs more than one discovery server, list them all —
this is what makes discovery itself redundant:

```rust
let client = NanocachedClient::connect(
    Options::new().addresses([("10.0.0.1", 8357), ("10.0.0.2", 8357)]),
).await?;
```

An address that is warming up after a restart (answers `B`) is skipped
like an unreachable one; if every address is warming up, `connect()`
returns `Error::DiscoveryBusy` — retry shortly. An empty addresses list
is rejected eagerly with `Error::InvalidArgument`.

## SDK proxy mode

`Options::via_proxy(true)` connects through a `nanocached-proxy` tier
instead of joining the cluster directly — useful once a fleet of client
processes is large enough that one connection per node per process would
overrun a node's own connection limit. `addresses` must still name
discovery server(s); `connect()` fetches the *proxy* roster from
discovery (not the node roster) and lands on one proxy, chosen at
random so a fleet of clients spreads across the proxy tier:

```rust
let client = NanocachedClient::connect(
    Options::new()
        .addresses([("10.0.0.1", 8357)])
        .via_proxy(true),
).await?;
```

A proxy looks, on the wire, exactly like a single node that owns every
key, so from here on the client runs in its existing single-connection
mode: no ring view, no per-node connections, and **`connect()` rejects a
`read_hedge_after` set together with `via_proxy`** — there
are no replicas on this one connection to hedge a read to, and an option
that can never take effect is a misconfiguration. Namespaces, `clear`/`clear_all`, compression, and
keep-alive all work unchanged. If the proxy connection is lost, the same
proxy is redialed first (it may simply have restarted); only if that
also fails does the client re-fetch the roster from discovery and swap
onto another, randomly chosen, reachable proxy. A failed redial starts the
reconnect cooldown (`Options::reconnect_cooldown`, 1 s by default). Until it
ends, requests fail at once with the same error and discovery is not asked
again, so a proxy-tier outage costs one roster fetch per cooldown period.
Pointing `via_proxy` at
an address that turns out to be a cache node, not a discovery server,
fails `connect()` fast with `Error::InvalidArgument`; an empty (or
wholly unreachable) proxy roster is a normal connect error.

## Replication

The cluster's replication factor R rides along with the node list, so
the SDK needs no configuration: `set`/`delete` fan out to all R owners
of a key (the primary's result decides; a dead replica never fails a
write), and `get`/`get_bytes` ask the primary, falling over to the next
owner only when the holder is unreachable, or still answers `W` after
the node-list refresh its `W` forced (a node restarted on its old address
does, until discovery promotes it, while the replica holds the key).
`client.replication()` exposes the factor in use. A write whose primary just died recovers
automatically once discovery drops the node (bounded by its liveness
timeout): the failed attempt forces a node-list refresh and one retry. A
refresh forced this way starts at least 200 ms after the previous refresh
finished: while discovery still lists a node that has died, every
operation routed to it fails, and without that floor each failure would
open its own discovery connection. A caller that fails inside the window
reuses the refresh that just finished (its retry still runs), and callers
that were waiting on a refresh that began before their failure share one
follow-up refresh that starts when the window has passed. The 30-second
staleness refresh is not delayed, and runs in the background: the operation
that finds the list older than that starts it and goes on with the list it
has, so a discovery server that does not answer delays no operation. Only
`clear` and `clear_all` wait for it, because a node missing from an old list
would be left uncleared, and so do the operations that cannot be sent twice
(`incr`/`decr`, the compare-and-set methods and a touch with TTL 0), because a
list that has changed could leave their outcome unknown.

A replica that answers `W` does not own the key by its own view of the
membership, so the node list the write was routed by is out of date and an
owner the current list names may never have been sent the write. The write
still succeeds on the primary's answer, and the refusal counts in
`stats().replica_write_failures`, but before the call returns the SDK forces
a refresh and sends the same write to every owner of the refreshed list it
has not sent it to yet. This covers every replica write: `set`, `delete`,
`touch`, the replicated result of `incr`/`decr` and of the CAS methods, and
each key of `set_many` and `touch_many`. With fire-and-forget replica writes
the follow-up runs in the detached leg, after the call has returned; it still
waits for the primary's answer (for a batch, for the call to return) before
it sends anything. A batch follows up only the keys whose primary answered,
and a batch call that is cancelled (its future dropped) follows nothing up,
its detached legs included. A replica leg that fails because a node-list refresh dropped its
node is followed up the same way: the refresh fails the requests in flight on
that node's connection that can be sent again, and the node, having left,
would have answered `W`. The connection itself is closed at once unless a
request that cannot be sent twice (`incr`/`decr`, a compare-and-set call, a
touch with TTL 0) still waits on it: then it stays open, for no new request,
until the last of those has its reply (the leaving node's `W` sends the call
to the new owner) or the request timeout ends it. A leg to a node the list still names (a dead node discovery has
not dropped yet) is not. It is one round: if the refreshed list names no owner
beyond those already sent
to, nothing more is sent, and a follow-up that fails only counts in
`stats().replica_write_failures`.

A `delete` is sent to the other owners only once the primary has
answered, so a primary that was unreachable or answered `W` is retried
with no copy removed yet. If the primary is still unreachable after the
retry (it died and discovery still lists it), the other owners are sent
the delete anyway before the call returns `Error::ConnectionLost`: a read
that falls back to them then misses instead of returning the deleted
value.

An expiring touch (`touch`, `get_and_touch`, `touch_many` or
`get_many_and_touch` with `Some(0)`) follows the same order and the same
rule, with one difference: the other owners are sent the plain touch
before the error is returned only when the primary's reply was lost after
the request was sent (which is not resent, and the primary may have
expired the key), so a read that falls back to them misses instead of
returning the expired value. A primary still unreachable after the retry
was never sent the touch, so no other owner is touched either: the
`Error::ConnectionLost` invites a resend, and once discovery has dropped
the primary that resend still finds the value. A batch applies this per
key.

## Counters (`incr`/`decr`)

`incr` atomically adds a signed delta to an integer counter stored at a
key, and returns its new value:

```rust
client.set("hits", "10", 0).await?;
assert_eq!(client.incr("hits", 1).await?, Some(11));
assert_eq!(client.decr("hits", 5).await?, Some(6));
```

`decr` is `incr` with the delta negated — there is no separate wire
opcode, so `client.decr(key, 5).await` is exactly `client.incr(key,
-5).await`. Both return `None` when the key is missing or expired,
matching `get`/`get_bytes`'s own miss convention, and
`Err(Error::NotNumeric)` when the key exists but its stored value isn't a
plain signed-decimal integer (or the delta would overflow `i64`). Both
are also available on a `Namespace` handle, scoped exactly like its
`get`/`set`/`delete`.

**Incompatible with value compression.** A client built with
`compress(true)` gets `Err(Error::CompressionIncompatible)` from
`incr`/`decr` immediately, before any I/O — see Value compression below
for why the two can't mix.

**`incr` is exactly as volatile as `set`**: LRU eviction and TTL expiry
reclaim an incremented value like any other entry. It's a good fit for
rate limiting or approximate counters, not a substitute for a durable
counter (billing, inventory) — nothing here makes a counter survive
eviction that a plain `set` value wouldn't.

In a cluster, only the key's primary owner ever runs the increment;
replicas instead receive its literal new value as an ordinary `set`, so a
replica that missed an earlier write (or evicted the key on its own)
converges to the primary's exact value instead of drifting from replaying
the increment independently.

**At-least-once, not exactly-once, under connection loss.** `incr`/`decr`
are not idempotent — replaying one would double-apply `delta` — so unlike
`get`/`set`/`delete`, this SDK never silently retries an increment whose
request had already been fully written to the socket when the connection
was lost: the server may have already applied it before the reply went
missing, and that surfaces as a plain `Err(Error::ConnectionLost)` rather
than a redial-and-retry. Only a connection already dead *before* the call
even reached it (the idle-FIN case, e.g. the server's 60s idle timeout) is
retried, since nothing could have been applied yet. On
`Err(Error::ConnectionLost)`, whether the counter actually changed is
unknown — check with a subsequent `get` if that matters.

**What "never sent" means.** A non-idempotent request is
replayed after a redial only when this SDK can prove no complete frame
reached the server: the connection was already closed before the frame
was written, or the write (including its flush) itself failed while the
connection was still the SDK's own — a failed write leaves at most a
truncated frame on the wire, and the server never executes an incomplete
request. Anything after the frame was handed over in full (no reply, a
request timeout, a desynced reply, a close by another request's failure or by the timeout
watchdog while the write was in progress) is ambiguous and is never
replayed. Every SDK applies this same rule; the Node and asyncio SDKs,
whose runtimes buffer writes in user space and flush them in the
background, can only ever prove the first case.

## Batched get and set

`get_many`/`get_many_bytes` and `set_many`/`set_many_bytes` (the `m`/`o`
frames) fetch or store several keys in one round trip per owner instead
of one round trip per key:

```rust
use std::collections::HashMap;

client.set_many(&HashMap::from([("a".to_string(), "1".to_string())]), 0).await?; // shared ttl_seconds for the whole batch
let values = client.get_many(&["a", "b", "missing"]).await?;
// {"a": "1"} — "missing" is simply absent
```

A missing key is simply absent from the returned `HashMap`, the same "a
miss is not an error" shape `get`/`get_bytes` use — and so is a key the
node could not fit: the values in one batch reply total at most 16 MiB,
and a hit past that budget is answered as a miss, so a batch of many
large keys can come back with fewer keys than exist (read such a key
again on its own rather than taking it for evicted). Both are also
namespace-scoped: `client.namespace(ns).get_many(...)`/`.set_many(...)`,
same as `get`/`set`. Batch keys are always `String`-shaped (`&[impl
AsRef<str>]` for reads, `&HashMap<String, _>` for writes) — unlike
single-key `get`/`set`, which accept any `impl AsRef<[u8]>`.

**A batch never fails as a whole.** Each key's outcome is independent,
and a batched read survives an unreachable owner the way a single `get`
does: a key whose owner cannot be reached at the connection level (a
dead node, a certificate this client cannot verify) is read from its
next owner in rank order, so with replication the batch still resolves.
If some keys are still routed to the wrong node after one bounded
refresh-and-retry (the same policy `get`/`set` apply per key, not per
call), `get_many`/`get_many_bytes` return
`Err(Error::PartialWrongNode(map))`/`Err(Error::PartialWrongNodeText(map))`
— the `map` holds every key that DID resolve, so a caller that wants the
partial results can match on it directly:

```rust
match client.get_many(&keys).await {
    Ok(values) => values,
    Err(Error::PartialWrongNodeText(partial)) => partial,
    Err(error) => return Err(error),
}
```

If some keys' every owner was unreachable, `get_many`/`get_many_bytes`
return `Err(Error::PartialConnectionLost(map, cause))`/
`Err(Error::PartialConnectionLostText(map, cause))` — the `map` the
keys that did resolve, `cause` the last connection error — or the bare
connection error when nothing resolved; a connection loss is never
reported as a wrong-node answer. In the `...Text` forms a resolved value
that is not valid UTF-8 is left out of the `map` instead of replacing the
error with `Error::InvalidUtf8` (`get_many_bytes` returns its bytes). `set_many`/`set_many_bytes` have
nothing to attach on a persisting wrong-node, so they just return a
plain `Err(Error::WrongNode)` — every other key in the batch was still
stored; a key whose primary could not be reached at all (no `W` was
ever received) returns `Err(Error::PartialConnectionLostKeys(stored,
cause))` instead, `stored` the keys whose primary did acknowledge. In
single-node/proxy mode a `W` propagates immediately, exactly like
`get`/`set`'s own single-mode behavior — there is no ring to refresh
against.

A key that appears more than once in a `get_many`/`get_many_bytes` list
is fetched once (the result is a map anyway). Without this a long list
of one repeated key would cost one `m` frame per 400 copies and hold
every frame's reply until the call returned. When a
`set_many`/`set_many_bytes` retry pass runs after a refresh, a key is
re-sent only to the owners that have not acknowledged it yet.

Within one `set_many`/`set_many_bytes` batch, the same node can be one
key's primary and another key's replica at once; it receives exactly
one `o` sub-frame either way, and only its answer for the keys it is
primary for decides those keys' outcome — a replica-held key's failure
is counted in `stats().replica_write_failures` and never fails the batch,
and a replica's `W` is followed up per key as for a plain `set` (see
[Replication](#replication)).

Very large batches are transparently split into more than one `m`/`o`
sub-frame per owner — callers never need to think about this. Hedged reads and read repair do not apply to batches. In
single-node/proxy mode, if the connection is lost partway through a
multi-sub-frame batch — after at least one sub-frame already
succeeded, and the SDK's own built-in reconnect-and-retry for the
failing one also fails — the results already resolved aren't
discarded: `get_many`/`get_many_bytes` return
`Err(Error::PartialConnectionLostText(partial, cause))`/`Err(Error::PartialConnectionLost(partial, cause))`,
and `set_many`/`set_many_bytes` return
`Err(Error::PartialConnectionLostKeys(succeeded_keys, cause))` — each
carrying the underlying connection error as `cause`.

## Compare-and-set

`put_if_absent`, `replace_if_present`, `replace`, and `delete_if_matches`
condition a write or delete on the key's current state instead of just
overwriting it unconditionally:

```rust
assert!(client.put_if_absent("name", "Alice", 0).await?); // stored — was absent
assert!(!client.put_if_absent("name", "Bob", 0).await?);  // mismatch — already exists

let (value, token) = client.get_with_token("name").await?.unwrap();
assert!(client.replace("name", token, "Bob", 0).await?); // stored — digest matched
assert!(client.delete_if_matches("name", nanocached::content_digest(b"Bob")).await?);
```

`replace`/`delete_if_matches`'s expected value is a **digest**, not the
literal value: `get_with_token` returns one alongside the value it read
(a `CasToken`, wrapping a 16-byte SHA-256-derived digest of the value's
exact stored bytes), and a bare `[u8; 16]` from `nanocached::content_digest`
works too via `impl Into<CasToken>`. The `get_with_token`-then-`replace`
path is always correct; reconstructing a digest from a value you already
hold (rather than one just read back) is only correct if your
re-serialization is byte-identical to what the server actually stores —
the same caveat memcached's own value-based CAS has. All four are also
available on a `Namespace` handle, scoped exactly like its
`get`/`set`/`delete`. Every mismatch is a plain `false`, never an error —
the same idiom `delete` already uses for "nothing here to act on".

**This is not a distributed lock.** LRU eviction reclaims a key exactly
as it would after a plain `set`, CAS or not — a key used as a lock
(`put_if_absent` to acquire, a TTL to eventually release) that gets
evicted under memory pressure lets a second caller's `put_if_absent`
succeed while the first still believes it holds the lock, and CAS alone
cannot detect that silent double-acquisition.

In a cluster, only the key's primary owner ever evaluates the condition;
on success, replicas receive the literal result as an ordinary `set`/
`delete`, mirroring `incr`'s own replication rule above. See
`docs/protocol.html#cas` for the full wire spec.

**At-least-once, not exactly-once, under connection loss.** CAS is not
idempotent — replaying a request that already succeeded could report a
now-stale condition as a mismatch — so, exactly like `incr`/`decr` above,
this SDK never silently retries a `put_if_absent`/`replace_if_present`/
`replace`/`delete_if_matches` request whose bytes had already been fully
written to the socket when the connection was lost (the rule is the
same in every SDK — see "What \"never sent\" means" under `incr`/`decr`
above). That surfaces as a
plain `Err(Error::ConnectionLost)` instead of a redial-and-retry, and
whether the write actually happened is unknown — check with a subsequent
`get`/`get_with_token` if that matters. Only a connection already dead
before the call reached it is retried, since nothing could have been
applied yet.

## Touch and get_and_touch

`touch` replaces an entry's TTL in place, without rewriting its value, and
returns whether the key existed. `get_and_touch` (and `get_and_touch_bytes`)
reads the value and replaces the TTL in one step:

```rust
client.set("session", "abc", 60).await?;
assert!(client.touch("session", Some(300)).await?);   // now expires in 300 s
assert!(client.touch("session", None).await?);        // never expires
assert_eq!(client.get_and_touch("session", Some(300)).await?, Some("abc".to_string()));
assert!(client.touch("session", Some(0)).await?);     // expires at once
assert!(!client.touch("missing", Some(30)).await?);   // a touch never creates a key
```

`ttl_seconds` is a required `Option<u64>` with no default, and it is not
`set`'s: `None` removes the TTL and `Some(0)` expires the entry at once,
which is the opposite of `set`, where `0` means no expiry. A miss is
`false` for `touch` and `None` for `get_and_touch`. `client.namespace(ns)`
handles have all three.

A touch never changes the value, so it cannot overwrite a write that lands
at the same time. Unlike `incr` and the compare-and-set family it is
idempotent: it goes to every owner of the key like a `set`, and a request
whose reply was lost is retried like `get`/`set`/`delete`, never returned
as `Error::ConnectionLost`. `get_and_touch` is a read that writes, so it
goes to the primary like a write (one refresh and retry on a wrong-node
answer or a connection failure; no hedging, and no fallback to a replica
on a miss) and the other owners are sent the plain touch.

Against a node older than the release that added the command, both return
`Error::ServerTooOld { command: "t" }`: such a node answers `En` and closes
the connection (a node before 0.4.8 closes it without a reply). Upgrade every node before using them.

### Many keys at once (touch_many / get_many_and_touch)

`touch_many` and `get_many_and_touch` (`get_many_and_touch_bytes` is the raw
companion) are the same two operations for a list of keys, in one round trip
per involved node instead of one per key:

```rust
client.set_many(&HashMap::from([("a".into(), "1".into()), ("b".into(), "2".into())]), 60).await?;
client.touch_many(&["a", "b", "missing"], Some(300)).await?;
// {"a": true, "b": true, "missing": false} — a touch never creates a key
client.get_many_and_touch(&["a", "b", "missing"], Some(300)).await?;
// {"a": "1", "b": "2"} — a miss is absent, as in get_many
```

The TTL is one value for the whole batch and means what it means for
`touch`: `None` removes it, `Some(0)` expires the keys at once. A key given
twice is touched once, and a batch of more than 400 keys is split into
several frames, as for `get_many`. `client.namespace(ns)` handles have all
three.

Like `touch` it goes to every owner of each key and the primary's answer
decides. `get_many_and_touch` asks only a key's primary for the value, so a
node that is the primary of some keys in the batch and a replica of others
receives two frames, one with `G` and one without. A replica's failure is
counted in `stats().replica_write_failures` (once per key) and never fails
the batch; a replica's `W` is followed up per key as for a plain `set` (see
[Replication](#replication)). A value that did not fit in the node's reply (16 MiB per frame)
is left untouched and reads as a miss.

Failures follow `get_many`: `get_many_and_touch` returns
`Error::PartialWrongNodeText` (keys whose primary still answers a wrong-node
after one refresh and retry) or `Error::PartialConnectionLostText` (a primary
that cannot be reached on both passes), each carrying the keys that did
resolve (`get_many_and_touch_bytes` returns `PartialWrongNode` /
`PartialConnectionLost`). A primary being down never reads as a wrong-node.
`touch_many` carries no partial result: it returns a plain `Error::WrongNode`
or the connection error, and since a touch is idempotent the whole batch can
simply be sent again. Against a node that has `t` but not `y` both return
`Error::ServerTooOld { command: "y" }`; in a cluster, when other primaries
had already answered, `get_many_and_touch` returns
`Error::PartialServerTooOldText` instead (`get_many_and_touch_bytes`:
`PartialServerTooOld`) with their hits attached. With `Some(0)` those values
are consumed, so they are not read again. Code that matches `ServerTooOld` to
spot an old node must match these too.

## Namespaces

A namespace is a flat, opaque byte string that scopes a key: the same
key name in two namespaces (or with no namespace at all) is a wholly
independent entry. `client.namespace(ns)` returns a lightweight handle
with the same `get`/`get_bytes`/`set`/`delete`/`clear` methods as the
client itself, just scoped to `ns`:

```rust
let users = client.namespace("users");
users.set("alice", "online", 0).await?;
client.set("alice", "offline", 0).await?; // a different entry — no namespace

assert_eq!(users.get("alice").await?, Some("online".to_string()));
assert_eq!(client.get("alice").await?, Some("offline".to_string()));

users.clear().await?; // drops every entry in "users" — "alice" (offline) survives
assert_eq!(users.get("alice").await?, None);
assert_eq!(client.get("alice").await?, Some("offline".to_string()));
```

The handle is cheap — it shares the client's connections and routing,
and opens no sockets of its own — and forwards to the same internal
methods `get`/`set`/`delete` themselves use, so it gets identical
semantics: routing, replication fan-out, hedged reads, `W`
refresh-and-retry, response tags, and compression all key off `(ns,
key)` together. `client.namespace("")` returns a handle equivalent to
the client itself (the empty namespace is the default one every
namespace-less call already uses); `ns.name()` returns the namespace
back. A handle outlives neither the client's connections nor its own
lifetime — using one after `close()` raises the same `AlreadyClosed`
error the client's own methods do.

On the wire, a non-empty namespace switches `get`/`set`/`delete` from
the `G`/`S`/`D` frames to their lowercase `g`/`s`/`d` counterparts,
which carry the namespace's length and bytes alongside the key's; the
default (empty) namespace always sends the exact legacy `G`/`S`/`D`
bytes, so code that never touches namespaces is unaffected and keeps
working against an older server. A namespace's length is bounded by the
request-size limit this crate already applies to key+value, and — like a
key — it may contain any bytes; there is no delimiter, no escaping, no
hierarchy. The node also refuses an `o` or `y` frame whose namespace
length times key count exceeds 64 MiB, so `set_many` and `touch_many` on
a long namespace send fewer than 400 keys per sub-frame (a 170,000-byte
namespace, say, gets at most 394). Namespaced frames need a
namespace-aware server; talking to an older one, don't use them.

### Clearing a namespace, or everything

`namespace.clear()` drops every entry in that one namespace —
`namespace("").clear()` clears the default namespace, and is not
rejected. `client.clear_all()` flushes the whole store instead: every
namespace, the default one included:

```rust
client.namespace("users").clear().await?; // just "users"
client.clear_all().await?;                // everything, every namespace
```

Neither is key-addressed (a namespace's keys are spread over every node
by rendezvous hashing), so in a cluster both fan out to every node the
client currently knows about and succeed only once every one of them
has acked — never a partial clear. If any node fails, the node list is
refreshed once (the same path a `W` reply already triggers) and the
whole fan-out is retried against the refreshed list; a node still
failing after that fails the call with an error naming it. Both are
idempotent, so a caller can simply retry on error. On the wire these are
the `c`/`F` commands, a single sub-map removal on each node with the
entries freed off its cache thread, rather than a scan-and-delete, so
neither stalls other requests to that node.

## Fire-and-forget replica writes

Off by default. `set`/`delete` normally wait for every replica leg to
finish, same as the primary. Enabling `fire_and_forget_replicas` returns
as soon as the primary acks, letting replica legs finish in the
background:

```rust
let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .fire_and_forget_replicas(true);
```

Unlike `compress`, this is a pure latency/durability trade for this
client's own writes — it carries no wire format, and different clients
may use different settings freely. At most 32 replica writes across the
whole client run in the background at once; past that cap, further
replica legs run synchronously exactly as with the option off (a
graceful degrade, not a queue or a drop). `close()` is async and
returns only after any still-in-flight background replica writes have
finished and the connections are torn down. Dropping its future (a
`tokio::time::timeout` around it) closes the connections at once, and the
writes still in flight fail.

Dropping a write's future abandons the replica legs it was awaiting. Each key
its primary had answered and a replica had not counts in
`stats().replica_write_failures`: that replica may keep the older value until
the next write or the TTL.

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

```rust
let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .read_repair(true);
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
roughly `R/N` of all reads. Setting `read_hedge_after` (a `Duration`)
sends the same read to the next owner as well once the primary has been
silent for that long, and takes the first answer:

```rust
let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .read_hedge_after(Duration::from_millis(10)); // hedge after 10 ms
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
path). The losing leg of a hedge is never cancelled — dropping a
request mid-write could leave the connection desynced — so it is left
to finish and drained by `close()`, the same way a fire-and-forget
replica write is.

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
throughout. A read the caller cancels (a `tokio::time::timeout` around
`get`, say) also leaves its legs running, and they count the same way.
Legs of reads still in flight do not count towards that limit.

## Transient retries and `Error::Retryable`

`nanocached-proxy` can answer an individual request with a transient
"try again shortly" status instead of failing it outright — its upstream
node was briefly unreachable and its own one refresh-and-retry didn't
land in time, but the proxy connection itself is perfectly healthy.
Nodes and discovery servers never send this on their own, but every
connection this SDK opens (per-node, proxy, discovery, hedge leg,
reconnect) understands it regardless, since a node or proxy address can
change roles over a cluster's lifetime.

When that happens, this SDK retries the same request on the exact same
connection — no redial, nothing torn down — up to twice more (three
attempts total, 50ms before the first retry and 100ms before the
second). If the third attempt still comes back transient, `get`/`set`/
`delete`/`clear`/`clear_all` return `Error::Retryable` instead of
succeeding — the connection stays open and usable for whatever the
caller does next; only that one operation failed. This is entirely
transparent to hedged reads: a hedge leg that lands on a proxy answering
transiently just retries on its own connection like any other read, and
its eventual `Error::Retryable` (if the retry budget runs out) is
treated like any other leg failure — hedging onward to the next owner
immediately, or propagating if none are left.

`client.stats().transient_retries` counts every one of these transient
replies this client has ever received, across every connection it has
opened over its lifetime — including the ones that were later replaced
by a redial, and including the last, exhausting reply that produced an
`Error::Retryable`. It never resets, and complements the other
`stats()` counters (`replica_write_failures`, `read_repair_failures`,
`refresh_failures`) as an observability signal: a client whose
`transient_retries` is climbing is talking to a proxy tier under strain,
even though most of those requests still ultimately succeed.

## Reconnect and keep-alive

`nanocached-node` closes connections idle for 60 seconds; the SDK keeps
its connections warm automatically: every 30 seconds it pings any
connection that real traffic has left idle for 15 seconds or more, so a
healthy connection never goes much past 45 seconds without traffic and an
idle timeout never severs a
healthy client, and a request that does find its connection dead (a node
restart, a network blip) redials and retries once transparently (an
idempotent request always; `incr`/`decr` and the compare-and-set methods only
when the SDK can prove nothing was sent). There is nothing to configure. A request
that timed out (no reply within the request deadline) is not redialed
and resent: the node was reachable and simply did not answer, so a
second attempt would most likely wait out another deadline — a `set`
whose replica has stopped reading costs one deadline, not two.
In a cluster, an idempotent call that fails because the key's primary
timed out (for a read, every owner) is still retried once after a
node-list refresh, because discovery may have dropped that node by then.
If it has not, the call waits out the deadline again: a `set` whose
primary has stopped answering can take two. `incr`/`decr` and the
compare-and-set methods are not retried after a timeout.

Every dial (connect, redial, refresh) is bounded by a 5-second
connect deadline covering the TCP connect and handshake, so a node
whose address has become a blackhole (a dead cloud instance) fails
over instead of hanging. A redial, a refresh and the request deadline of a
connection do not depend on the call that started them: they are shared by
every caller that needs them and run to their end when that call is dropped
(a `tokio::time::timeout` shorter than the deadline, a lost `select!`), so
the next calls find the outcome instead of starting over. `close()` ends
them.

An address whose redial just failed is treated as still down for
`Options::reconnect_cooldown` (default 1 second): requests routed to it
during that window fail immediately with the original dial error instead
of each paying another full 5-second connect timeout.

```rust
let options = Options::new()
    .addresses([("127.0.0.1", 8357)])
    .reconnect_cooldown(std::time::Duration::from_millis(500));
```

Keep it well under the 30-second node-list refresh interval so a node
that genuinely recovers isn't shut out for long. `Duration::ZERO` means
"use the default" (matching the Go SDK's zero-value `Config`, which
can't tell "not specified" apart from "explicitly zero"); call
`.disable_reconnect_cooldown()` to disable it entirely instead (every
request that finds a dead connection pays a full dial attempt, shared only
with the requests waiting at the same time) —
the Go SDK's equivalent is a negative `Config.ReconnectCooldown`.

The per-request timeout (30 s, not configurable)
is progress-based, as in the Go SDK: when a request's
timer fires it is only given up if the connection received no response
at all within the last window — a server that is still answering, just
slowly, never has a queued request timed out on it; a server that has
gone silent still fails every pending request within one window and
the connection is redialed.

`connect()` itself tolerates a node that discovery still lists but that
can't be reached — typically one that just died and hasn't been evicted
yet (a window of seconds): the node is kept in the ring without a
connection, requests for its keys fail over per request exactly as they
would after a mid-life death, and it is redialed after the cooldown.
Only a cluster with no reachable node at all fails `connect()`.

`close()` also releases a caller whose request is still being written
to a peer that has stopped reading (its receive window is full): that
caller, and every one queued behind it for the connection, fails with
the connection-closed error at once rather than at the request
deadline.

## Authentication and TLS

```rust
// NANOCACHED_AUTH_SECRET on the server:
let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .auth_secret("change-me");
```

TLS is behind the `tls` feature, enabled by default:

```toml
nanocached = "0.6"                                     # tls included
nanocached = { version = "0.6", default-features = false } # plaintext only, smaller build
```

`tls` is a plain bool; `ca` names a PEM file of trusted root
certificate(s) and is only meaningful when `tls(true)` (set without it,
`connect()` rejects the options). Without `ca`, `tls(true)` verifies against
the platform's
trust store; with it, `ca`'s certificate(s) replace that store entirely.
An unreadable or unparseable CA file is a `connect()`-time error, as is
`tls(true)` when the crate was built with `default-features = false`.

TLS uses rustls with the aws-lc-rs crypto provider, whichever rustls
providers the rest of the application enables. To use another one, install it
with rustls's `CryptoProvider::install_default()` before `connect()`: a client
keeps the provider it connected with. If none is installed by then, the client
uses aws-lc-rs even when rustls's `custom-provider` feature is on.

```rust
let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .tls(true);                              // platform trust store

let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .tls(true)
    .ca("/etc/nanocached/ca.pem");            // a private CA instead
```

## Value compression

Off by default. When enabled, values at or above `compression_threshold`
bytes are transparently DEFLATE-compressed on `set` and decompressed on
`get`/`get_bytes`. Behind the `compression` feature,
enabled by default alongside `tls`:

```rust
let options = Options::new()
    .addresses([("cache.internal", 8357)])
    .compress(true)
    .compression_threshold(256); // default; bytes, below which values are stored as-is
```

Without the `compression` feature, `compress(true)` is a `connect()`-time
error instead of a compile error — same shape as `tls(true)` without the
`tls` feature.

**Every client that reads or writes a given set of keys must agree on
`compress`.** This is a per-keyspace format decision, not a per-client
preference — enabling it prefixes every value this client writes with a
one-byte marker, so a client with `compress(false)` reading one of those
values gets the marker byte back as if it were part of the value (wrong,
silently), and a client with `compress(true)` reading a value written
before compression was enabled anywhere risks misreading that value's
first byte as the marker (an `Error::Decompression`, or — if that byte
happens to be the "uncompressed" marker by chance, or the decoder doesn't
reject the garbage that follows it — a silently wrong read; raw DEFLATE
has no checksum). There is no dual-mode migration path: only turn this on
for a fresh keyspace, or only after every client touching an existing one
has upgraded and enabled it together. Incompressible data
(already-compressed media, random bytes) is passed through unchanged
rather than bloated. A compressed value whose DEFLATE stream is cut short
(or has no body at all) is an `Error::Decompression`, never a silent prefix
of the original.

**Incompatible with counters.** `compress(true)` also rules out
`incr`/`decr` on this client (see Counters above): an INCR result carries
no marker byte, so there is no way to tell a compressed value from a
plain integer on the wire.

## Which errors are worth retrying

The SDK already redials and retries once on its own where that is safe, and
retries a transient `R` a bounded number of times. What reaches you is what is
left; this is how to read it.

| `Error` | Retry the call? |
|---|---|
| `ConnectionLost` | `get`/`set`/`delete`/`clear`/`touch` and the batched forms: yes, they are idempotent. `incr`/`decr`, `put_if_absent`, `replace_if_present`, `replace`, `delete_if_matches`: **the outcome is unknown** (the request may have been applied before the reply was lost), so read the key first, or accept a possible double apply. A request that timed out is `ConnectionLost` too; the node was reachable and did not answer in time. So is a reply the SDK could not parse: the connection is closed and the reply counts as lost. |
| `Retryable` | Yes, later. The connection is fine and stays open; the SDK has already retried this request a few times. |
| `DiscoveryBusy` | Yes, shortly, or with another discovery address. |
| `WrongNode` | The SDK refreshed the node list and retried once already; it escapes when that failed too, or in single-node mode. A retry helps only once membership has settled. |
| `PartialConnectionLost*`, `PartialWrongNode*`, `PartialServerTooOld*` | They carry what succeeded. Retry only the keys that are not in it (for the batch calls that are idempotent), after the cause is retryable by the rules above. |
| `AlreadyClosed`, `Authentication`, `InvalidArgument`, `InvalidUtf8`, `NotNumeric`, `Decompression`, `CompressionIncompatible`, `ServerTooOld`, `Protocol` | No. They come from the call, the configuration, the stored data or the server version; the same call fails the same way. |

## Notes

- Requires Rust 1.88 or newer (`rust-version` in `Cargo.toml`; checked in
  CI). See [CHANGELOG.md](CHANGELOG.md) for release notes.
- This SDK speaks the current wire protocol (rendezvous hashing,
  replication-aware `L`/`W`); it requires an up-to-date server. Against a server that predates response tags it falls back to an untagged connection, where replies are matched to requests by order alone — see [docs/protocol.html#untagged-desync](../../docs/protocol.html#untagged-desync) for what that cannot promise.
- `connect()` warns to stderr (`was close() forgotten?`) when called again
  for a single address whose previous connection is still open; the check
  is skipped for multi-address configs, where concurrent clients sharing
  an address list are legitimate. The check is per address
  within the process, not per client instance, so several clients to one
  single address trip it even when each is closed in turn; share one
  client, or use a multi-address config, if that is your shape.
- It shares no code with the server (the repository's independence
  rule); the hash pipeline is pinned to cross-language test vectors that
  the server, TypeScript, Python, and Java implementations also assert.
- Every failure is a variant of the one `Error` enum. Caller mistakes
  are `Error::InvalidArgument` — this SDK's `Result`-based idiom for
  what the other SDKs raise as host-language builtins;
  authentication failure surfaces as `Error::Authentication`. `Error::Retryable`
  is the one variant that's never a sign of a real problem with the
  connection — see "Transient retries and `Error::Retryable`" above.

## License

MIT
