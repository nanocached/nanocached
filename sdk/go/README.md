# nanocached (Go)

Go client SDK for [nanocached](https://github.com/nanocached/nanocached),
a tiny distributed cache. Talks to either a single `nanocached-node` or a
`nanocached-discovery`-fronted cluster — the SDK figures out which from
the server's own handshake, so the calling code is identical either way.

Requires Go 1.26+. No dependencies outside the standard library.
Version 0.6.0 is the last release that declares a Go 1.22 floor; Go
supports only the two most recent release lines, and 1.22 left that
window in February 2025.

## Install

```sh
go get github.com/nanocached/nanocached/sdk/go
```

## Quick start

```go
import nanocached "github.com/nanocached/nanocached/sdk/go"

// Point at a single node, or at a discovery server fronting a
// cluster — same call either way.
client, err := nanocached.Connect(nanocached.Config{
    Addresses: []nanocached.Address{{Host: "127.0.0.1", Port: 8357}},
})
if err != nil { ... }
defer client.Close()

err = client.Set("greeting", "hello", 60) // ttlSeconds; 0 = no expiry
value, ok, err := client.Get("greeting")  // ok=false when missing
existed, err := client.Delete("greeting")
```

Keys are `string`. Values are `string` via `Get`/`Set`, or raw `[]byte`
via `GetBytes`/`SetBytes` for binary data — `Get` decodes with a plain
`string(bytes)` conversion, which in Go is always lossless, so unlike
some other nanocached SDKs there is no decode-failure case to handle.
The client is safe for concurrent use; requests are pipelined per
connection — concurrent callers on the same
connection each pay only their own network latency, not everyone
else's ahead of them.

## Discovery replicas

When the cluster runs more than one discovery server, list them all in
`Addresses`; the initial connect tries them in order, and a node-list
refresh starts from the one that answered last, so an unresponsive address
does not cost its connect timeout at every refresh. An address that is
warming up after a restart (answers `B`) is skipped like an unreachable one;
if every address is warming up, `Connect` returns `ErrDiscoveryBusy` (match
with `errors.Is`) — retry shortly.

## Replication

The cluster's replication factor R rides along with the node list, so the
SDK needs no configuration: `Set`/`SetBytes`/`Delete` fan out to all R
owners of a key (the primary's result decides; a dead replica never fails a
write), and `Get`/`GetBytes` ask the primary, falling over to the next owner
only when the holder is unreachable, or still answers `W` after the
node-list refresh its `W` forced (a node restarted on its old address does,
until discovery promotes it, while the replica holds the key).
`client.Replication()` exposes the factor in use. A write whose primary just died recovers automatically once
discovery drops the node (bounded by its liveness timeout): the failed
attempt forces a node-list refresh and one retry. A refresh forced this way
waits at least 200 ms after the previous refresh finished: while discovery
still lists a node that has died, every operation routed to it fails, and
without that floor each failure would open its own discovery connection. A
caller that fails inside the window reuses the refresh that just finished,
and callers queued behind a refresh that started before their failure share
one follow-up refresh that starts when the window has passed. The refresh of
a list more than 30 seconds old runs in the background: the operation that
finds it starts it and goes on with the list it has, so a discovery server
that does not answer delays no operation. Two kinds of operation wait for
it: `Clear`/`ClearAll`, because a node missing from an old list would be
left uncleared, and the ones that cannot be sent twice (`Incr`/`Decr`, the
compare-and-set calls and a touch with TTL 0), because a list that has
changed could leave their outcome unknown.

A replica that answers `W` does not own the key by its own view of the
membership, so the node list the write was routed by is out of date and an
owner the current list names may never have been sent the write. The write
still succeeds on the primary's answer, and the refusal counts in
`Stats().ReplicaWriteFailures`, but before the call returns the SDK forces a
refresh and sends the same write to every owner of the refreshed list it has
not sent it to yet. This covers every replica write: `Set`, `Delete`,
`Touch`, the replicated result of `Incr`/`Decr` and of the CAS methods, and
each key of `SetMany` and `TouchMany`/`GetManyAndTouch` (sent per added
owner in batched frames). With `FireAndForgetReplicas` the follow-up runs in
the detached leg, after the call has returned; it still waits for the
primary's answer (for a batch, for the passes) before it sends anything. A
replica leg that fails because a node-list refresh dropped its node is
followed up the same way: the refresh fails the requests in flight on that
node's connection that can be sent again, and the node, having left, would
have answered `W`. The connection itself is closed at once unless a request
that cannot be sent twice (`Incr`/`Decr`, a compare-and-set call, a touch
with TTL 0) still waits on it: then it stays open, for no new request, until
the last of those has its reply (the leaving node's `W` sends the call to
the new owner) or the request timeout ends it. A leg to a node the list still names (a dead node discovery has not
dropped yet) is not. It
is one round: if the
refreshed list names no owner beyond those already sent to, nothing more is
sent, two replicas that both refused do not both send to the same owner, and
a follow-up that fails only counts in `Stats().ReplicaWriteFailures`.

## Fire-and-forget replica writes

Off by default. `Set`/`SetBytes`/`Delete` normally wait for every
replica leg to finish, same as the primary. Enabling
`FireAndForgetReplicas` returns as soon as the primary acks, letting
replica legs finish in the background:

```go
client, err := nanocached.Connect(nanocached.Config{
    Addresses:             []nanocached.Address{{Host: "cache.internal", Port: 8357}},
    FireAndForgetReplicas: true,
})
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

A background leg works from its own copy of the value, so a `[]byte`
passed to `SetBytes`, `SetManyBytes`, `PutIfAbsent`, `ReplaceIfPresent` or
`Replace` is the caller's again as soon as the call returns. The
copy costs one allocation per call, and only when a leg actually runs in
the background and `Compress` is off (a compressed value is already a new
buffer).

## Read repair

Off by default. A clean miss (the key's first-reached owner reports it
missing) is normally accepted as-is. Enabling `ReadRepair` probes the
remaining owners before accepting that, and repairs the primary in the
background if one still has the value:

```go
client, err := nanocached.Connect(nanocached.Config{
    Addresses:  []nanocached.Address{{Host: "cache.internal", Port: 8357}},
    ReadRepair: true,
})
```

Closes the narrow window after a primary restart where a replica still
holds a key its (fresh) primary doesn't, at the cost of extra reads only
on the misses that hit that window. The repair write carries a fixed 60-second TTL — the wire protocol's `G` response never returns the original one to preserve, and no TTL at all would immortalize already-expired keys — and, like a
fire-and-forget replica write, is capped (the two share one in-flight
budget) and drained by `Close()`. Past the cap the repair for that miss
is simply skipped: it only fires on an already-rare clean miss, and
losing one costs nothing beyond staying in the window for one more read.

The repair never replaces a value: it is a put-if-absent, so a `Set` that
reaches the primary before it is kept. If that newer value expires or is
evicted before the repair arrives, the older one is still written, for the
60-second repair TTL. Only the key's primary accepts a put-if-absent: a node
that no longer is the primary refuses the repair, and the client then
refreshes its node list so that a later miss repairs the new primary.

A delete reaches the replicas only after the primary has answered, so for
about one round trip the primary misses a just-deleted key while a replica
still holds it. A repair written then would put the deleted value back on
the primary for 60 seconds. The background repair therefore waits about
one round trip (the time the primary read took, held between 5 and 50 ms),
then reads the key again from the primary (it must still miss) and from the
replica (it must still return the same bytes), and writes only if both
hold: two more reads and a short wait per repair, none of them on the
caller's read. This narrows the window without closing it. The read itself
can still return a value that is being deleted, as any read racing a
delete can, and a delete that lands between the recheck and the repair
write is still written back to the primary for up to 60 seconds. A
`Close()` that starts during the wait skips the repair; `Close()` still
waits for it to finish, at most 50 ms longer.

## Hedged reads

Off by default. A read goes to the key's primary owner and moves on to
the next owner only when the primary *fails* — so one slow-but-alive
node (a saturated host, a bad link) makes every read that touches it
wait out its full round trip, and with `R` copies on `N` nodes that is
roughly `R/N` of all reads. Setting `ReadHedgeAfter` sends the same read
to the next owner as well once the primary has been silent for that
long, and takes the first answer:

```go
client, err := nanocached.Connect(nanocached.Config{
    Addresses:      []nanocached.Address{{Host: "cache.internal", Port: 8357}},
    ReadHedgeAfter: 10 * time.Millisecond,
})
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
`Close()`. Zero (the default) disables hedging; a negative value, or one
over 365 days, is rejected by `Connect`.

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

## Proxy mode

Off by default. `ViaProxy` connects through a `nanocached-proxy` fronting
the cluster instead of joining the ring directly:

```go
client, err := nanocached.Connect(nanocached.Config{
    Addresses: []nanocached.Address{{Host: "discovery.internal", Port: 8357}},
    ViaProxy:  true,
})
```

`Addresses` must name discovery server(s) — `Connect` fetches the
registered proxy roster instead of the node roster, and connects to one
proxy chosen at random, spreading a fleet of clients across the proxy
fleet rather than piling onto whichever proxy happens to be listed first;
a proxy that can't be reached fails over to another, still at random.
Pointing `ViaProxy` at a plain node address (not discovery) fails
`Connect` with a clear error.

A proxy answers the identify handshake exactly like a single node that
owns every key, so from there the client runs in its ordinary
single-connection mode: no ring, no per-node connections, and — since a
single connection has no replicas to hedge to — **`Connect` rejects a
configured `ReadHedgeAfter` together with `ViaProxy`** (an
option that can never take effect is a misconfiguration, not something
to ignore). Every other option —
`Compress`, `FireAndForgetReplicas`, `ReadRepair`, namespaces,
`Clear`/`ClearAll`, keep-alive — works unchanged over the one connection.

Losing the proxy connection first retries the same proxy (it may simply
have restarted); only if that also fails does the client re-fetch the
roster from discovery and fail over to another one at random, reusing the
same lazy-reconnect-on-use path as the node/cluster modes.

## Namespaces

`Client.Namespace(ns)` returns a lightweight handle scoping
`Get`/`GetBytes`/`Set`/`SetBytes`/`Delete`/`Clear` to `ns`: the same key
name in two different namespaces — or in a namespace versus the default,
unnamespaced keyspace — names two independent cache entries.

```go
users := client.Namespace("users")
err = users.Set("42", "alice", 0)
value, ok, err := users.Get("42")       // "alice", scoped to "users"
_, ok, err = client.Get("42")           // unrelated: the default namespace
```

A `Namespace` does no networking of its own: it shares the client's
connections and every method simply forwards to the client's own
internal `(namespace, key)` methods, so routing (rendezvous hashing over
`(namespace, key)` — see below), replication fan-out, hedged reads, `W`
refresh-and-retry, response tags, and value compression all apply exactly
as they do to the client's own namespace-less methods. It's cheap to
create, safe for concurrent use, and becomes invalid — every method
returns `ErrClosed` — once the client is closed; it has no `Close` of its
own. `client.Namespace("")` returns a handle equivalent to the client
itself: legacy, byte-for-byte `G`/`S`/`D` frames and the same key
placement as before namespaces existed, so it's never rejected. A
namespace is a flat, opaque byte string — no delimiter, no escaping, no
hierarchy, and any bytes are allowed — and `Namespace.Name()` returns it
back.

Namespaces enter routing too: a key's owners are computed from
`(namespace, key)` rather than `key` alone, so the same key name in
different namespaces can land on different nodes. The default namespace
hashes exactly as it did before namespaces existed, so an unnamespaced
key's placement never moves across a rolling upgrade. Namespaced frames
need a server that understands them (an old server answers `E` and closes
the connection), so upgrade every node before using namespaces.

### Clearing a namespace, or everything

`Namespace.Clear()` drops every entry in that namespace; `Client.ClearAll()`
drops every namespace, the default one included:

```go
err = users.Clear()      // only the "users" namespace
err = client.ClearAll()  // everything, every namespace
```

Neither is key-addressed, so unlike `Get`/`Set`/`Delete` there's no single
owner to route to: the request fans out to every node in the cluster
concurrently, and each node drops its own share of the namespace. Success
requires every node to acknowledge; if any node fails, the client
refreshes its node list once and retries the whole fan-out against the
refreshed list, raising an error naming the still-failing node(s) only if
that retry also fails. Both operations are idempotent, so a caller can
simply retry on error. `client.Namespace("").Clear()` clears the default
namespace and is never rejected.

## Incr and Decr

`Incr`/`Decr` atomically add a signed delta to a key's stored counter
value and return the result:

```go
err = client.Set("hits", "0", 0)
value, ok, err := client.Incr("hits", 1)   // 1, true, nil
value, ok, err = client.Decr("hits", 1)    // 0, true, nil — negates delta, same wire op
value, ok, err = client.Incr("missing", 1) // 0, false, nil — no such key
```

`ok` is `false` on a missing or expired key, the same shape `Get`/`GetBytes`
use. A stored value that isn't a signed decimal integer — or a delta that
would overflow one — returns `ErrNotNumeric` (`errors.Is`-matchable). `Decr`
is a thin wrapper that negates `delta` and calls `Incr`; there is no
separate decrement opcode on the wire. Both are also namespace-scoped:
`client.Namespace(ns).Incr(...)`/`.Decr(...)`, same as `Get`/`Set`/`Delete`.

**`Incr`/`Decr` are exactly as volatile as `Set`**: LRU eviction and TTL
expiry reclaim an incremented value like any other cache entry. Good for
rate limiting or approximate counters, wrong for anything that needs a
durable count — billing, inventory — since the counter can simply vanish
under memory pressure or its own TTL.

In a cluster, only the key's primary owner actually runs the increment;
the primary's literal resulting value (and TTL) is then fanned out to the
remaining owners as an ordinary `Set`, exactly like a normal write's
replica legs, rather than each replica replaying the increment itself —
replaying could let a replica drift from the primary (e.g. after a
dropped earlier replica write), while forwarding the literal result keeps
every replica byte-identical to it.

**`Incr`/`Decr` are at-least-once, not exactly-once**.
Unlike `Get`/`Set`/`Delete`, INCR is not idempotent, so it is never
silently resent once the request may have already reached the primary: a
connection failure at that point is returned as `ErrConnectionLost`
instead of being retried, since retrying could apply `delta` twice. The
transparent redial-and-retry described above only ever replays a request
that provably never reached the server in the first place (e.g. the
connection went idle and the server closed it before this call reused
it) — so a caller that sees `ErrConnectionLost` from `Incr`/`Decr` cannot
tell whether the increment took effect, and must decide for itself
whether to retry (risking a double-apply) or treat the result as unknown.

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
background, can only ever prove the first case.

**Incompatible with `Compress`**: a client constructed with
`Compress: true` returns `ErrCompressIncompatible` from `Incr`/`Decr`
immediately, before any I/O, rather than produce a value the protocol
can't safely round-trip — see "Value compression" below.

## Touch and GetAndTouch

`Touch` replaces an entry's TTL in place, without rewriting its value, and
reports whether the key existed. `GetAndTouch` (and `GetAndTouchBytes`)
reads the value and replaces the TTL in one step:

```go
err = client.Set("session", "abc", 60)
existed, err := client.Touch("session", 300)                    // true — now expires in 300 s
existed, err = client.Touch("session", nanocached.RemoveTTL)    // true — never expires
value, ok, err := client.GetAndTouch("session", 300)            // "abc", true, nil
existed, err = client.Touch("session", 0)                       // true — expires at once
existed, err = client.Touch("missing", 30)                      // false, nil — a touch never creates a key
```

`ttlSeconds` has no default and is not `Set`'s: `RemoveTTL` removes the TTL
and `0` expires the entry at once, which is the opposite of `Set`, where
`0` means no expiry. Any other negative value is rejected before any
network call (`ErrInvalidArgument`). A miss is `existed == false` for
`Touch` and `ok == false` for `GetAndTouch`. `Namespace` has all three.

A touch never changes the value, so it cannot overwrite a write that lands
at the same time. Unlike `Incr` and the compare-and-set family it is
idempotent: it goes to every owner of the key like a `Set`, and a request
whose reply was lost is retried like `Get`/`Set`/`Delete`, never returned as
`ErrConnectionLost`. `GetAndTouch` is a read that writes, so it goes to the
primary like a write (one refresh and retry on a wrong-node answer or a
connection failure; no hedging, and no fallback to a replica on a miss) and
the other owners are sent the plain touch.

Against a node older than the release that added the command, both return
`ErrServerTooOld` (`errors.Is`-matchable): such a node answers `En` and
closes the connection (a node before 0.4.8 closes it without a reply). Upgrade every node before using them.

### Many keys at once (TouchMany / GetManyAndTouch)

`TouchMany` and `GetManyAndTouch` (`GetManyAndTouchBytes` is the raw
companion) are the same two operations for a list of keys, in one round trip
per involved node instead of one per key:

```go
_, err = client.SetMany(map[string]string{"a": "1", "b": "2"}, 60)
existed, err := client.TouchMany([]string{"a", "b", "missing"}, 300)
// map[a:true b:true missing:false] — a touch never creates a key
values, err := client.GetManyAndTouch([]string{"a", "b", "missing"}, 300)
// map[a:1 b:2] — a miss is absent, as in GetMany
```

The TTL is one value for the whole batch and means what it means for `Touch`:
`RemoveTTL` removes it, `0` expires the keys at once. A key given twice is
touched once, and a batch of more than 400 keys is split into several frames,
as for `GetMany`. With a namespace longer than 167,772 bytes the frames hold
fewer keys, because the node refuses a `y` or `o` frame whose namespace length
times key count passes 64 MiB; `SetMany` is split the same way. `Namespace` has
all three.

Like `Touch` it goes to every owner of each key and the primary's answer
decides. `GetManyAndTouch` asks only a key's primary for the value, so a node
that is the primary of some keys in the batch and a replica of others
receives two frames, one with `G` and one without. A replica's failure is
counted in `Stats().ReplicaWriteFailures` (once per key) and never fails the
batch; a replica's `W` is followed up per key as for a plain `Set` (see
[Replication](#replication)). A value that did not fit in the node's reply (16 MiB per frame) is
left untouched and reads as a miss.

As with `GetMany`, the returned map always holds the keys that resolved,
whether or not `err` is nil. Keys whose primary still answers a wrong-node
after one refresh and retry return `ErrWrongNode`; a primary that cannot be
reached on both passes returns its connection error (`ErrConnectionLost`),
never `ErrWrongNode`. With a TTL of `0` a frame whose connection was lost after
it was written is not resent (the node may have expired the keys already). In
a cluster only that frame's keys come back with `ErrConnectionLost`; the
frames of the same batch that had not been sent yet still go out in the
refresh-and-retry pass. Against a single address or through a proxy there is
no such pass: the call returns at the first chunk that fails, the chunks after
it are never sent, and the map holds only the keys of the chunks before it.
The error is a plain `ErrConnectionLost` that does not name the keys that are
missing, so treat every key absent from the map as not touched (or, for the
chunk whose frame was written, possibly expired) and send those again. A touch
is idempotent, so a failed `TouchMany` can simply be sent again. Against a node that has `t` but not `y` both return
`ErrServerTooOldBatch`, which also matches `ErrServerTooOld`.

## Batched get and set

`GetMany`/`GetManyBytes` and `SetMany`/`SetManyBytes` (the `m`/`o`
frames) fetch or store several keys in one round trip per owner instead
of one round trip per key:

```go
stored, err := client.SetMany(map[string]string{"a": "1", "b": "2"}, 0) // shared ttlSeconds for the whole batch
// stored == map[string]bool{"a": true, "b": true} on full success
values, err := client.GetMany([]string{"a", "b", "missing"})
// values == map[string]string{"a": "1", "b": "2"} — "missing" is simply absent
```

A missing key is simply absent from the returned map, the same "a miss
is not an error" shape `Get`/`GetBytes` use — and so is a key the node
could not fit: the values in one batch reply total at most 16 MiB, and a
hit past that budget is answered as a miss, so a batch of many large
keys can come back with fewer keys than exist (read such a key again on
its own rather than taking it for evicted). Both are also
namespace-scoped: `client.Namespace(ns).GetMany(...)`/`.SetMany(...)`,
same as `Get`/`Set`.

**A batch never fails as a whole.** Each key's outcome is independent,
and a batched read survives an unreachable owner the way a single `Get`
does: a key whose owner cannot be reached at the connection level (a
dead node, a certificate this client cannot verify) is read from its
next owner in rank order, so with replication the batch still resolves.
If some keys are still routed to the wrong node after one bounded
refresh-and-retry (the same policy `Get`/`Set` apply per key, not
per call), `GetManyBytes` returns the partial map together with
`ErrWrongNode` rather than discarding a mostly-successful batch, and
`SetManyBytes` returns the map of every key actually confirmed stored
together with `ErrWrongNode` — every other key in the batch was still
stored; a key whose primary could not be reached at all (no `W` was
ever received) comes back with `ErrConnectionLost` (wrapped, naming how
many keys) instead, the map still naming every key whose primary did
acknowledge. If some keys' every owner was unreachable, `GetManyBytes`
returns the keys that did resolve together with the last connection
error (`ErrConnectionLost`) — a connection loss is never reported as
`ErrWrongNode`. This also covers a connection failure partway through a
chunked batch (see below): the returned map always reflects exactly
what was actually persisted in that call, so a non-nil error never
means "assume nothing was written". In single-node/proxy mode a `W`
propagates immediately, exactly like `Get`/`Set`'s own single-mode
behavior — there is no ring to refresh against.

Within one `SetMany`/`SetManyBytes` batch, the same node can be one
key's primary and another key's replica at once; it receives exactly
one `o` sub-frame either way, and only its answer for the keys it is
primary for decides those keys' outcome — a replica-held key's failure
is counted in `Stats().ReplicaWriteFailures` and never fails the batch,
and a replica's `W` is followed up per key as for a plain `Set` (see
[Replication](#replication)).

Very large batches are transparently split into more than one `m`/`o`
sub-frame per owner — callers never need to think about this. Hedged reads and read repair do not apply to batches.

## Compare-and-set

`PutIfAbsent`/`ReplaceIfPresent`/`Replace` (the `k` frame) and
`DeleteIfMatches` (the `x` frame) condition a write on the key's current
content instead of writing unconditionally:

```go
// add: store only if the key doesn't already exist.
stored, err := client.PutIfAbsent("lock:job-1", []byte("worker-a"), 30)

// two-argument replace: store only if the key currently holds any value.
stored, err = client.ReplaceIfPresent("session:42", []byte("refreshed"), 300)

// three-argument replace: store only if the key's content matches a
// prior read exactly.
value, token, ok, err := client.GetWithToken("counter-config")
stored, err = client.Replace("counter-config", token, []byte("new-config"), 0)

// two-argument remove: delete only if the key's content matches.
deleted, err := client.DeleteIfMatches("counter-config", token)
```

`Replace`/`DeleteIfMatches` are conditioned on a `CasToken`, not a literal
value — a small wrapper around a content digest (the first 16 bytes of
the key's SHA-256, lowercase hex on the wire), obtained from
`GetWithToken` (or `Namespace.GetWithToken`), the `CasToken`-returning
sibling of `GetBytes`. Every one of these four calls returns a plain
`(bool, error)`: a condition mismatch — the key already existed, didn't
exist, or its content digest didn't match — is `false, nil`, never an
error, the same idiom `Delete`'s `existed` return already uses; a non-nil
error means a genuine failure (connection lost, wrong-node retries
exhausted, invalid arguments), not a mismatch.

`ContentDigest(value []byte) [16]byte` and `TokenFromDigest` let a caller
that already holds a value (not from a real `GetWithToken`) build a token
by hand — but that reconstruction is only correct if it reproduces the
exact bytes the server stores (compression's marker byte included, if
`Compress` is enabled), the same caveat memcached's own value-based CAS
has. The read-then-write-back path (`GetWithToken` -> `Replace`) has no
such caveat: the digest always came from the server's own bytes. All four
methods are also namespace-scoped: `client.Namespace(ns).PutIfAbsent(...)`
etc., same as `Get`/`Set`/`Delete`/`Incr`.

**This is not a distributed lock.** LRU eviction reclaims a key exactly as
it would after a plain `Set`, CAS or not: a key used as a lock
(`PutIfAbsent` to acquire, a TTL to eventually release) that gets evicted
under memory pressure leaves a second caller's `PutIfAbsent` free to
succeed while the first caller still believes it holds the lock — a
silent double-acquisition CAS cannot detect.

In a cluster, only the key's primary owner evaluates the condition; on
success, the primary's literal result is fanned out to the remaining
owners as an ordinary `Set`/`Delete`, exactly like `Incr`/`Decr` — never
by replaying `k`/`x` on a replica, which could otherwise evaluate the
same condition against its own possibly-different copy and reach a
different outcome.

**These four calls are at-least-once, not exactly-once**,
the same caveat `Incr`/`Decr` carry. `k`/`x` are not idempotent —
replaying a `k`/`x` that already succeeded would re-evaluate the
condition against the value/absence it itself just wrote and report a
mismatch even though the original call did succeed — so once a request
may have reached the primary, a connection failure comes back as
`ErrConnectionLost` rather than being silently retried. The transparent
redial-and-retry (see "Reconnect and keep-alive" below) only ever replays
a request that provably never reached the server at all. A caller that
sees `ErrConnectionLost` from any of these four cannot tell whether the
operation was applied, and must decide for itself whether to retry.

See [`docs/protocol.html#cas`](../../docs/protocol.html#cas) for the wire
protocol.

## Reconnect and keep-alive

`nanocached-node` closes connections idle for 60 seconds; the SDK keeps
its connections warm automatically: every 30 seconds it pings any
connection that real traffic has left idle for 15 seconds or more, so a
healthy connection never goes much past 45 seconds without traffic and an
idle timeout never severs a
healthy client, and a request that does find its connection dead (a node
restart, a network blip) redials and retries once transparently, *when
that is safe*: for `Get`/`Set`/`Delete`/`Clear`/`ClearAll`/the batched
get-set calls, which are all idempotent, it always is. `Incr`/`Decr` and
the compare-and-set calls are not idempotent, so they get a narrower
guarantee — see "Incr and Decr" and "Compare-and-set" above for the
at-least-once caveat that applies to them instead. A request that timed
out (no reply within the request deadline) is not redialed and resent,
for idempotent requests too: the node was reachable and simply did not
answer, so a second attempt would most likely wait out another deadline
— a `Set` whose replica has stopped reading costs one deadline, not two.
In a cluster, a call that fails because the key's primary timed out (for
a read, every owner) is still retried once after a node-list refresh,
because discovery may have dropped that node by then. If it has not, the
call waits out the deadline again: a `Set` whose primary has stopped
answering can take two. `Incr`/`Decr` and the compare-and-set calls get
this retry only when the SDK can prove nothing was sent.

An address whose redial just failed is treated as still down for
`Config.ReconnectCooldown` (default 1 second):
requests routed to it during that window fail immediately with the
original dial error instead of each paying another full 5-second connect
timeout. Keep it short — a node that genuinely recovers is shut out for
at most this long. A zero `Config.ReconnectCooldown` means the default;
set it negative to disable the cooldown entirely (every request that
finds a dead connection pays its own full dial attempt). This mirrors
the Rust SDK, where `Options::reconnect_cooldown(Duration::ZERO)` also
means "use the default" and `Options::disable_reconnect_cooldown()` is
the equivalent of a negative value here.

A listed address that now answers as something other than a cache node (a
discovery server or a proxy that took over the address), or that answers
the handshake with something that is not a handshake reply (a web server's
HTTP error, say), is treated like a dead one: the redial fails with
`ErrConnectionLost`, before anything was sent, so the operation refreshes
the node list and is retried on the right owner instead of failing until
the next scheduled refresh. Only the first `Connect` reports the
handshake's own `ErrProtocol`.

`Connect` itself tolerates a node that discovery still lists but that
can't be reached — typically one that just died and hasn't been evicted
yet (a window of seconds): the node is kept in the ring without a
connection, requests for its keys fail over per request exactly as they
would after a mid-life death, and it is redialed after the cooldown.
Only a cluster with no reachable node at all fails `Connect`.

## Transient retries

Some servers (today, only `nanocached-proxy`) can answer a single
request `R` instead of a value: the request itself failed transiently
(e.g. the proxy's upstream node was briefly unreachable and survived its
own one refresh-and-retry), but the connection is fine and the same
request is worth trying again right away. The SDK handles this
automatically and transparently — callers never see `R` as such:

- Every connection this SDK opens probes for the capability during
  connect, so this needs no configuration.
- An `R` reply is retried on the *same* connection, up to 2 retries (3
  attempts total), sleeping 50ms before the first retry and 100ms before
  the second. If the third attempt still answers `R`, `Get`/`Set`/
  `Delete`/etc. return `ErrRetryable` (an `errors.Is`-matchable
  sentinel, like the SDK's other error kinds) — the connection itself is
  untouched and stays open and usable for the caller's next operation.
- `Stats().TransientRetries` counts every `R` this client has received,
  whether or not the retry that followed it went on to succeed —
  observability for a proxy backend that's flaking, even when every
  individual call still came back with a value.

```go
value, ok, err := client.Get("k")
if errors.Is(err, nanocached.ErrRetryable) {
    // The request itself kept failing transiently after 3 attempts;
    // the connection is still fine, try again (or give up) as fits
    // the caller.
}
```

An older server that predates this capability, or `R` entirely,
never sends it — this SDK talks to those exactly as before.

## Authentication and TLS

```go
client, err := nanocached.Connect(nanocached.Config{
    Addresses:  []nanocached.Address{{Host: "cache.internal", Port: 8357}},
    AuthSecret: "change-me", // NANOCACHED_AUTH_SECRET on the server
    TLS:        true,        // system/platform trust store by default
    CA:         "",          // path to a PEM file of trusted root cert(s);
                              // only meaningful when TLS is true, replacing
                              // the default trust store
})
```

A set `CA` with `TLS` `false` fails `Connect` — a CA is
only ever read over TLS, so that combination is almost always a
forgotten `TLS: true`. An unreadable or unparseable CA file when `TLS`
is `true` fails `Connect` too.

## Values and TTL

```go
err = client.Set("k", "hello", 0)              // string value, no expiry
err = client.SetBytes("k", []byte{0xff}, 300)  // raw bytes, 300s TTL
value, ok, err := client.Get("k")              // string
raw, ok, err := client.GetBytes("k")           // []byte
```

`ttlSeconds` is a whole number of seconds; `0` means no expiry. A
negative `ttlSeconds` is rejected before any network call.

## Value compression

Decompression is bounded three ways: one value may expand to at most
64 MiB, one `GetMany` response to 256 MiB in total, and across every
concurrent read of this client at most four values' worth (4 × (64 MiB +
1 byte)) may be being decompressed at any one time (each decompression
reserves the per-value cap, plus the one byte used to detect an over-cap
value, from that budget while it runs and releases it when the read
returns, so at most four run at once; further reads wait their turn
rather than multiplying the per-value cap by their number). What a caller holds after a read has
returned is the caller's.

Off by default. When enabled, values at or above `CompressionThreshold`
bytes are transparently DEFLATE-compressed on `Set`/`SetBytes` and
decompressed on `Get`/`GetBytes`:

```go
client, err := nanocached.Connect(nanocached.Config{
    Addresses:            []nanocached.Address{{Host: "cache.internal", Port: 8357}},
    Compress:             true,
    CompressionThreshold: 256, // default; bytes, below which values are stored as-is
})
```

**Every client that reads or writes a given set of keys must agree on
`Compress`.** This is a per-keyspace format decision, not a per-client
preference — enabling it prefixes every value this client writes with a
one-byte marker, so a client with `Compress: false` reading one of those
values gets the marker byte back as if it were part of the value
(wrong, silently), and a client with `Compress: true` reading a value
written before compression was enabled anywhere risks misreading that
value's first byte as the marker (an `ErrDecompression`, or — if that
byte happens to be the "uncompressed" marker by chance, or the decoder
doesn't reject the garbage that follows it — a silently wrong read; raw
DEFLATE has no checksum). There is no dual-mode migration path: only
turn this on for a fresh keyspace, or only after every client touching
an existing one has upgraded and enabled it together. Incompressible
data (already-compressed media, random bytes) is passed through
unchanged rather than bloated.

**Incompatible with `Incr`/`Decr`**: the protocol has no way
to tell a compressed value from a plain counter, so `Compress: true`
makes `Incr`/`Decr` return `ErrCompressIncompatible` rather than corrupt
a counter or a compressed value — see "Incr and Decr" above.

## Which errors are worth retrying

The SDK already redials and retries once on its own where that is safe, and
retries a transient `R` a bounded number of times. What reaches you is what is
left; this is how to read it.

| Error (`errors.Is`) | Retry the call? |
|---|---|
| `ErrConnectionLost` | `Get`/`Set`/`Delete`/`Clear`/`Touch` and the batched forms: yes, they are idempotent. `Incr`/`Decr`, `PutIfAbsent`, `ReplaceIfPresent`, `Replace`, `DeleteIfMatches`: **the outcome is unknown** (the request may have been applied before the reply was lost), so read the key first, or accept a possible double apply. A request that timed out is `ErrConnectionLost` too; the node was reachable and did not answer in time. |
| `ErrRetryable` | Yes, later. The connection is fine and stays open; the SDK has already retried this request a few times. |
| `ErrDiscoveryBusy` | Yes, shortly, or with another discovery address. |
| `ErrWrongNode` | The SDK refreshed the node list and retried once already; it escapes when that failed too, or in single-node mode. A retry helps only once membership has settled. |
| `ErrClosed`, `ErrAuthenticationFailed`, `ErrInvalidArgument`, `ErrNotNumeric`, `ErrDecompression`, `ErrCompressIncompatible`, `ErrServerTooOld` (and `ErrServerTooOldBatch`), `ErrProtocol` | No. They come from the call, the configuration, the stored data or the server version; the same call fails the same way. |

Several batch calls (see their sections) return the entries that did succeed
together with the error; retry only the keys that are missing from them.

## Notes

- This SDK speaks the current wire protocol (rendezvous hashing,
  replication-aware `L`/`W`); it requires an up-to-date server. Against a server that predates response tags it falls back to an untagged connection, where replies are matched to requests by order alone — see [docs/protocol.html#untagged-desync](../../docs/protocol.html#untagged-desync) for what that cannot promise. The hash
  pipeline is pinned to cross-language test vectors that the server and
  the TypeScript/Python/Java/Rust/.NET SDKs also assert.
- Errors: `ErrClosed`, `ErrWrongNode`, `ErrDiscoveryBusy`,
  `ErrConnectionLost`, `ErrAuthenticationFailed`, `ErrDecompression`,
  `ErrProtocol`, `ErrInvalidArgument`, `ErrServerTooOld` (and
  `ErrServerTooOldBatch`, which also matches it),
  `ErrNotNumeric` (see "Incr and Decr" above), `ErrCompressIncompatible`
  (see "Incr and Decr" above), and `ErrRetryable` (see "Transient
  retries" above) are sentinels for `errors.Is`. A caller mistake caught
  before anything is sent, such as an invalid TTL, matches
  `ErrInvalidArgument`; it indicates a bug in the calling code, not a
  nanocached failure.
- `Close()` is idempotent; calling it a second time warns to stderr
  instead of erroring. `Connect()` also warns to stderr if it's called
  for a single address that a previous, still-open connection from this
  process already points at — a common sign that `Close()` was
  forgotten. That check is skipped for multi-address configs, where
  concurrent clients sharing an address list are legitimate.
  It is per address within the process, not per client instance, so
  several clients to one single address trip it even when each is closed
  in turn; share one client, or use a multi-address config, if that is
  your shape.

## Build

```sh
gofmt -l .        # lists files that need formatting; CI requires none
go vet ./...
go install -C tools honnef.co/go/tools/cmd/staticcheck   # the version tools/go.mod pins
staticcheck ./...
go test ./...
```

## License

MIT
