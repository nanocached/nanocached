# Changelog

All notable changes to the Python SDK are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow the
`sdk/python/vX.Y.Z` tags. From 0.4.4 on, every minor or major release ships
the server, the six SDKs and the seven framework adapters at one version,
whether or not a component changed; a patch release may ship only some of
them, an SDK always together with its language's adapters (there is no
`sdk/python/v0.4.3` tag: 0.4.3 was a server-only release).

## [Unreleased]

## [0.8.0] - 2027-01-01

### Changed

- The 30-second staleness refresh of the node list runs in the background: the operation that finds the list stale starts it and goes on with the list it has, instead of waiting for discovery. After a long idle period the first operations are therefore routed by the old list; a node that no longer owns the key answers `W`, which refreshes and retries as before. `clear` and `clear_all` still wait for the refresh, as do the operations that cannot be sent twice (`incr`/`decr`, the compare-and-set calls and a touch with TTL 0). (#2518)
- A replica leg of a write that a node answered `W` (it no longer owns the key by its own view of the membership) was only counted in `replica_write_failures`, so an owner the current node list names could be left without the write until the next one. Before the call returns, the client now forces a node-list refresh and sends the same write to every owner of the refreshed list it has not sent it to yet: `set`, `delete`, `touch`, the replicated result of `incr`/`decr` and of the CAS methods, and each key of `set_many` and `touch_many`/`get_many_and_touch`, per added owner in batched frames once the passes are over (with `fire_and_forget_replicas`, in the detached leg, which still waits for the primary's answer, or for the batch's passes, before it sends anything). The owners already sent to are shared by every leg of the call, so two refusing replicas do not both send to the same owner, and when the primary failed too no follow-up is sent: the call is retried over the refreshed list, which reaches those owners itself. One round; a follow-up that fails is counted in `replica_write_failures` and never fails the call. No API change. (#2308)

### Fixed

- `incr`/`decr`, the compare-and-set calls (`put_if_absent`, `replace_if_present`, `replace`, `delete_if_matches`) and a touch with TTL 0 failed with `ConnectionLostError` (outcome unknown) during a graceful scale-in or rolling restart: a node-list refresh closed the connection of a node that had left the list at once, also while such a request was waiting on it for the `W` the leaving node was about to answer, and a request of this kind is not sent twice. The refresh now fails only the requests in flight that can be sent again (they are routed by the new list, as before) and keeps the connection open until the last request that cannot has its reply, so its `W` is read and the call runs on the new owner. Any other answer from the node that left still ends the call with `ConnectionLostError`, as before: the new list's owners would not hold what that node applied. No new request is sent on that connection, `close()` still closes it at once, and a node that never answers ends the call with the request timeout (30 seconds without a reply on the connection) instead of at the refresh. While such a request keeps the connection open, a request whose frame is still being written to a node that has stopped reading, and the ones queued behind it, wait until the request timeout ends the connection. (#2711)
- A single-key write (`set`, `delete`, `incr`, `touch`, `put_if_absent`) failed with `DiscoveryBusyError` on every call when the key's primary had left the cluster and its address was now used by a discovery server that answers `L` with `B` (warming up, or a replication factor that disagrees with the cluster's). No refresh was forced, so this lasted until the next staleness refresh although discovery already listed the new owner. The address now counts as no longer a cache node, as it already did for any other discovery server: the write refreshes the node list and is routed again, and a write that still meets the address raises `ConnectFailedError`. `connect()` still raises `DiscoveryBusyError` when such an address is the only node listed. (#2712)
- With `fire_and_forget_replicas`, a background replica leg could reach the replica after a later write to the same key and undo it, even when the caller waited for the first call before starting the second. It happened to a leg of `set_many`, `touch_many` or `get_many_and_touch` split into several frames, whose later frames wait for the answer to the first, and to any leg resent after a retryable answer or held up by a reconnect. The replica then kept the older value, TTL or deletion until the key's next write or its TTL, and `stats()` showed nothing. A leg now leaves out every key that a later write, delete, expiring touch or clear has already been sent to that replica for. A call never waits for another's background leg. (#2600)
- In cluster mode, `set`, `delete`, `touch` and `get_and_touch` raised `ConnectFailedError`, which means nothing was sent, when the node had received the request, the connection was then lost and the resend could not connect. They now raise the first attempt's `ConnectionLostError`. (#2564)
- In cluster mode, `set_many`, `touch_many` and `get_many_and_touch` reported a `ConnectFailedError`, which means nothing was sent, when a key's primary had received the batch, the connection was then lost and the resend could not connect: `touch_many` and `get_many_and_touch` raised it, and `set_many` gave it as the `__cause__` of its `PartialSetConnectionLostError`. They now report the `ConnectionLostError` of the attempt that was lost, when a key whose primary had received it is still unresolved. (#2672)
- `set_many`, when it could not reach a key's primary, could give a replica's failure as the reason in the message and `__cause__` (a `ConnectFailedError`, which means nothing was sent, for keys the primary had received). It now gives the primary's. (#2532)
- A `close()` cancelled while it waited for background work (`asyncio.wait_for(client.close(), t)`) left every connection open, and a second `close()` returned at once without closing them. It could also swallow the cancellation and return normally only once the work had ended. It now closes the connections and raises the cancellation at once; the writes still in flight fail and count in `replica_write_failures`. (#2517)
- Cancelling a write after its primary had answered also cancelled its replica legs, and nothing was counted, so the replica kept the old or deleted value. The legs of a single-key write now finish in the background. A cancelled `set_many`, `touch_many` or `get_many_and_touch` counts each key its primary answered and a replica had not in `replica_write_failures`. (#2517)
- Over TLS, the socket of a closed connection to a node that had stopped responding stayed open for up to 30 seconds, after `close()`, a request timeout or a failed connect. It is now closed at once. TLS connections therefore end without a close_notify, which the server logs as `closed without TLS close_notify` at INFO. (#2517)
- With `fire_and_forget_replicas`, the background follow-up of a replica leg answered `W` could overwrite a newer write. It checked only which owners its own call had been sent to, so when a refresh made a new node the key's primary and the caller's next write had already been acknowledged by that node, the follow-up then sent it the older value (or the older delete, expiring touch or counter), which reads returned until the next write or the TTL. A follow-up now leaves out every key a later call has written, deleted, expired or cleared, and waits, in the background, for a later call that has not been answered yet. A call never waits for the follow-up of another. (#2516)
- `get_many` could report a key as missing although its primary held it: when a node-list refresh dropped the owner a leg had failed on, the position of that owner was applied to the new owner list and the new primary was skipped. The owners already tried are now remembered by name. (#2516)
- `touch` and `get_and_touch` with `ttl_seconds=0`, and `delete`, whose primary's reply was lost because a refresh dropped that node, sent the write to every current owner except the new primary, which kept serving the expired or deleted value. The node that lost the reply is now skipped by name. Read repair skips the node that answered the miss by name too, so it no longer passes over a node that became the primary during the read. (#2516)
- With several discovery addresses, one that accepts connections and does not answer (or drops packets) stalled every operation for 5 seconds at each staleness refresh. The refresh no longer holds operations, and it (like a forced refresh, and the failover to another proxy in proxy mode) starts from the address that answered last. (#2518)
- `close()` cancels a node-list refresh still in flight instead of waiting for it, which could take 5 seconds per discovery address that does not answer. (#2518)
- A batched `set_many`/`touch_many` follows up a key a replica refused (or whose replica the refresh dropped) only when that key's primary answered it, and follows up nothing once the call is cancelled, detached legs included. Before, a cancelled call's fire-and-forget legs still sent the refused keys to the added owners, and a key whose primary failed both passes, or answered `En` to a touch, was followed up as well. (#2343)

- A replica leg in flight to a node that had just left the cluster could fail with a connection error instead of that node's `W`: the node-list refresh that drops a departed member closes its connection, failing the requests waiting on it. Such a failure was only counted in `replica_write_failures`, so the owner that took the departed node's place never got the write (a delete issued about 0.1 s after a decommissioning node left reached only the other owner, and the deleted key was served again from the copy the node had handed off). A replica leg that fails with a connection error on a member the current list no longer names is now followed up like one answered `W`, for every write the `W` follow-up covers. A leg whose member is still listed (a dead node discovery has not dropped yet) is not. (#2332)
- With `fire_and_forget_replicas`, `close()` could take the primary's whole request timeout (30 s by default) when a replica leg of a call still in flight had answered `W` (or failed on a node the list had dropped) before the primary answered: the detached leg waited for the primary's answer to decide whether to follow up, and `close()` drains the detached legs before it closes the connections that would fail that primary. A detached follow-up still waiting for its primary (or for a batch's passes) now stops when `close()` starts and sends nothing. (#2342)
- With `read_repair`, a background repair could replace a newer value with the replica's old one: a `set` the primary acknowledged after the repair had rechecked it was overwritten, and the primary served the old value for up to 60 seconds. The repair is now sent as a put-if-absent, so a primary that holds the key again keeps its value; that is not counted as a failed repair. A node that is no longer the key's primary refuses the repair, which counts as a failed repair and refreshes the node list. (#2601)
- `get_many_and_touch`/`get_many_and_touch_bytes` against a single address or a proxy, with more than 400 keys, discarded the hits of the earlier chunks when a later one was answered `En`: it raised a plain `ServerTooOldError`. With `ttl_seconds=0` those values had already expired on the server and were lost. It now raises `PartialServerTooOldError` with the hits in `partial_values`, as in a cluster; on a `compress` client a hit that cannot be decompressed is left out of them. A first chunk answered `En` still raises the plain `ServerTooOldError`, as `touch_many` always does. (#2642)
- A `close()` cancelled while a reconnect was in flight (`asyncio.wait_for(client.close(), t)`) made every operation waiting for that reconnect raise `asyncio.CancelledError`, although nobody had cancelled it. Such an operation now raises `AlreadyClosedError`. The reconnect is still abandoned at once. (#2614)
- With `read_hedge_after`, a `get` (or `get_bytes`, `get_with_token`) whose read of the primary `close()` ended (it was waiting for the primary's reconnect, or a cancelled `close()` cut its connection) returned `None` if a replica had already answered a miss, although the primary held the key. It now raises `AlreadyClosedError`, as the same read does without hedging. A hit that still arrives from another owner is returned as before. (#2666)
- With `via_proxy`, `close()` called while a request was failing over to another proxy waited until that reconnect had dialed every remaining proxy of the roster, and before that every remaining discovery address: with addresses that accept connections and do not answer, 5 seconds each. The request then raised the last dial's `ConnectFailedError`. The reconnect now stops after the dial in flight, so `close()` waits for that one only, and the request raises `AlreadyClosedError`. (#2677)
- `get_many_and_touch`/`get_many_and_touch_bytes` with `ttl_seconds=0` on a client with `compress` lost values that would have fitted: once one value took the response past its 256 MiB of decompressed values, every later value was left out too, although the touch had already expired it on the server. Now only a value that does not fit in what is left of the 256 MiB is left out, and the later ones that fit are returned. To keep the work bounded, the call stops decompressing once it has decompressed 512 MiB, counting the values it left out and what a failed decompression produced; the values after that point are still left out. A value whose stream is corrupt part-way counts what it produced plus the step in which the error occurred, at most twice what it produced plus 64 KiB. Before, a value that failed to decompress counted towards neither limit and the call went on decompressing every value. The values a `PartialServerTooOldError` from a single address or a proxy carries are chosen the same way, whatever the TTL. A call with another TTL that fails for nothing else still raises `DecompressionError`, and `get_many` is unchanged. (#2687)
- In a cluster, `get`, `get_many`, `get_with_token` and their `_bytes` and `Namespace` forms failed with `WrongNodeError` for several seconds after a node had been killed and started again on the same address, for every key whose primary it was, although a replica held the value: the new process answers `W` until discovery promotes it, the refreshed node list still named the old one, and the retry asked only that address again. When an owner answers `W` again after the refresh, the read now goes on to the next owner, and fails with `WrongNodeError` only when no owner gives an answer. (#2709)

## [0.7.0] - 2026-12-01

### Changed

- `stats().refresh_failures` now counts one failure per node-list refresh that did not produce a usable list, as in the Go and Rust SDKs, instead of one per failed discovery address: a refresh that a later address answered is no longer counted, a refresh whose addresses all failed counts once however many there were, and an empty roster (or an address that is not a discovery server) now counts. The same holds for the proxy-mode roster fetch. A failed dial of a newly listed node is no longer counted (it used to be, one each), as in Go and Rust. (#1736)
- `read_hedge_after` above 365 days (31,536,000 seconds) is now a `ValueError`, as in the Java and .NET SDKs. (#2188)
- **Breaking:** the `nanocached.client` module is now `nanocached._client`. Only the names `nanocached` exports are public; `Connection`, `NodeTarget`, `ClusterTarget`, `compress_value` and the other module-level names that `nanocached.client` happened to expose are no longer reachable under a public path.
- **Breaking:** `HashRing` and `DiscoveredNode` are no longer exported from `nanocached`. No public method took or returned either; `nanocached._hashring` still holds the ring for the repository's own tests.
- The package ships a `py.typed` marker, so type checkers use the SDK's annotations.
- An operation that finds no reachable owner, or whose target connection is gone, now raises `ConnectFailedError` (nothing was sent, a retry is always safe) instead of a bare `ConnectionError` that was not a `NanocachedError`. It is still a `ConnectionError`, so existing `except ConnectionError` blocks keep working.
- **Breaking:** `reconnect_cooldown=0` no longer switches the reconnect cooldown off; like omitting it, it now means the default (1.0 s), which is how the Go, Rust, Java and .NET SDKs read `0`. A negative or non-finite value now raises `ValueError`. To switch the cooldown off, use the new `disable_reconnect_cooldown=True` (combining it with a non-zero `reconnect_cooldown` raises `ValueError`).

### Fixed

- A `B` (busy) response did not check the byte after the marker: `BX` was read as `B\n`. A byte other than the LF there is now a protocol error that poisons the connection, as in the Go, Java, .NET and Rust SDKs. (#2178)
- With `via_proxy`, a reconnect that found the pinned proxy gone and could reach no discovery server raised a plain `NanocachedError` saying no proxies are registered with discovery. It was not a `ConnectionError`, so `except ConnectionError` did not catch it, and the message was wrong. It now raises `ConnectFailedError` (nothing was sent), as the Go, Java, Rust and TypeScript SDKs report a lost connection. A discovery server that answers with an empty proxy roster still gives the "no proxies registered" error. (#2195)
- With `via_proxy`, the failover after the pinned proxy's redial failed picked at random from the whole refetched roster, so it could dial the proxy that had just failed again: one more refusal, or up to the connect deadline for a black-holed address, before trying another. That proxy is now left out of the candidates unless it is the only one listed, as in the Go SDK. (#2200)
- In a cluster, a single-key request the node answered `En` (it refuses the request itself: a command it does not know, one too large or malformed) was resent once after a forced node-list refresh, on a new connection, where it got the same `En`. Only a touch treated the rejection as final. It is now final for every request kind, as in the Go and Rust SDKs: the call raises at once. The requests pipelined behind the rejected one still fail as never sent and are retried. (#2183)
- In a cluster, a `touch_many()` or `get_many_and_touch()` (and the `Namespace` forms) with `ttl_seconds=0` whose primary lost a chunk's reply sent the lost keys' expiring touch to the current ring's owners after rank 0, not to every owner but the node that lost the reply. When the forced refresh before the retry pass dropped that node from the roster (another key still unresolved), the old replica became rank 0 and was skipped: it kept, and served as the keys' new primary, the values the caller had expired. The lost keys now skip that node by name, as in the TypeScript, Java, .NET and Rust SDKs. (#2164)
- In a cluster, a read whose connection was lost in flight (a `get`, a hedged-read leg, a read-repair probe or recheck, a `get_many` chunk) moved straight on to the next owner: with only the connection to a live primary lost, the read returned the replica's answer, and a replica's miss was returned as a miss. It is now resent once on a new connection to the same owner first, as in the Go, Rust, Java and .NET SDKs. A failure to connect to the owner at all, a node's `En` and a request timeout are not resent. Single-node and `via_proxy` mode are unchanged. (#2185)
- A node or proxy address from discovery with a bracketed IPv6 host (`[::1]:8356`) could not be dialed: the brackets were passed to the resolver, which failed. They are now stripped; the bare form older discovery servers write (`::1:8356`) still works. (#2150)
- In a cluster, a `touch()`, `get_and_touch()`, `touch_many()` or `get_many_and_touch()` (and the `Namespace` forms) with `ttl_seconds=0` whose primary's reply was lost after the send (which is not resent) raised `ConnectionLostError` without sending the touch to any other owner: the primary may have expired the key, but a read falling back to a replica returned the value the caller had expired, and the replica kept it once discovery promoted it. The other owners are now sent the plain expiring touch concurrently, awaited (even with `fire_and_forget_replicas`; failures counted in `replica_write_failures`) before the error is raised, as `delete` does. The caller still gets the error. A primary leg that never left (the primary dead but still listed by discovery, so the retry's dial failed too) touches no other owner and raises the not-sent error, so the retry it invites, once discovery has dropped the primary, still finds the value; a batch applies this per key. A `W` or `En` answer leaves the other owners alone. (#2055, #2135)
- A `V`, `I`, `M`, `O` or `Y` response header did not check the byte after the marker: on an untagged connection `VX5\nhello` was read as a 5-byte hit. A byte other than the mandatory space there is now a protocol error that poisons the connection, as in the Go, Java and Rust SDKs. (#2106)
- With `read_hedge_after` and three or more owners, a hedge leg that failed at once (its node gone) while the primary was still silent did not start the next owner: that waited for the next hedge interval, so with replication 3, a 0.3 s interval and the second owner's node down, a hit from the third owner took 0.61 s. A failed leg now starts the next owner right away, as documented. A replica's provisional miss is unchanged: the next owner starts at once only when no other leg is in flight. (#2114)
- In a cluster, a `touch()`, `get_and_touch()`, `touch_many()` or `get_many_and_touch()` (and the `Namespace` forms) with `ttl_seconds=0` whose primary leg finally failed with a connection error (its reply was lost after the send, which is not resent, or the primary was dead but still listed by discovery, so the retry failed too) raised without sending the touch to any other owner: a read falling back to a replica returned the value the caller had expired, and the replica kept it once discovery promoted it. The other owners are now sent the plain expiring touch concurrently, awaited (even with `fire_and_forget_replicas`; failures counted in `replica_write_failures`) before the error is raised, as `delete` does. The caller still gets the error; a `W` or `En` answer leaves the other owners alone. (#2055)
- A cluster `delete` whose primary stayed unreachable through the retry (dead, but still listed by discovery) raised without sending the delete to any other owner, so a read falling back to a replica returned the deleted value, and the replica kept it once discovery promoted it. The other owners are now sent the delete concurrently, and those deletes are awaited (even with `fire_and_forget_replicas`) before the connection error is raised. The caller still gets the error. (#2011)
- `get_many_and_touch()` and `get_many_and_touch_bytes()` (and the `Namespace` forms) with `ttl_seconds=0` failed the whole call when one hit could not be decoded: with `compress=True` a value with no or an unknown marker byte, or one past the cumulative decompressed budget of a response, raised `DecompressionError`, and the text form raised `UnicodeDecodeError` for one value that was not valid UTF-8. By then the touch had expired every hit on all its owners, so the caller lost every value the call had consumed, and any partial error with them. With `ttl_seconds=0` such a value is now left out and the rest are returned (or carried by the partial error's `partial_values`), as the partial errors already leave it out. Any other TTL keeps `get_many()`'s strict behavior. (#1945)
- `set_many()` (and `Namespace.set_many()`) was annotated as taking `Mapping[str | bytes, str | bytes]`. `Mapping` is invariant in its key type, so a type checker rejected the usual call with a `dict[str, str]` (or `dict[bytes, bytes]`). The keys are now typed with a type variable bound to `str | bytes`, so a dict with `str` keys, `bytes` keys or both is accepted. Runtime behavior is unchanged.
- In a cluster `delete` sent the other owners their delete at the same time as the primary. When the primary failed or answered `W`, the retry reached a replica that had already deleted its copy and returned `False` for a key that existed. The other owners are now sent the delete only after the primary has answered, as for an expiring touch (#934).
- With `read_repair`, a read racing a cluster `delete` could see the primary miss and a replica still hit (the replica legs go out only after the primary answers), and wrote the deleted value back to the primary for the 60 s repair TTL. The write-back now waits as long as the primary read that missed took (at least 5 ms, at most 50 ms), stops if the client was closed meanwhile, re-probes the primary (must still miss) and that replica (must still hold the same bytes), and writes only if both hold. This narrows the window but does not close it. (#2010)
- `connect(auth_secret="")` sent the empty secret as `A 0`, which every server answers `En` as malformed, so the client could not connect even to a server without a secret and raised `AuthenticationError`. An empty secret now means no secret, as in the Rust, Go, Java and .NET SDKs.
- Keep-alive skipped every connection idle for less than its 30 s interval, so a connection used just after a tick was pinged at almost 60 s idle, the node's idle timeout, and the keep-alive loop's `sleep()` drift (about 2 ms a tick) was enough to let the node close a healthy connection: a set 5 ms after a ping was next pinged at 59.9997 s idle. The result was a redial on next use, or `ConnectionLostError` for an `incr` racing the close. A tick now pings every connection idle for at least half the interval, so a healthy connection goes at most about 45 s without traffic. (#1894)
- A discovery response listing a node or proxy with a zero-length name or address is now rejected as a protocol error by `connect()` and by a refresh, as the discovery server's own parser does. An empty name was stored under the single-mode slot `""`, so in cluster mode every request to that member opened a connection that was never adopted and stayed open after `close()`. (#1889)
- `get_many`, `get_many_bytes`, `touch_many`, `get_many_and_touch` and `get_many_and_touch_bytes` accept a `bytearray` or `memoryview` key, as the single-key calls do, but then failed with `TypeError: cannot use 'bytearray' as a dict key` (`ValueError: cannot hash writable memoryview object` for a writable `memoryview`) after the reply had arrived, so a `touch_many` or `get_many_and_touch` had already applied its TTL, and with `ttl_seconds=0` consumed the values, when it raised. Such a key is now returned under a `bytes` copy of it, which a read-only `memoryview` of the same bytes also finds. (#1888)
- A node's `En` was attributed to every request pipelined behind it on the connection, although the node answers only the oldest and never runs the rest. A `touch` or `get_and_touch` behind it raised `ServerTooOldError` and was not retried, a `touch_many` leg was marked rejected, and an `incr` or CAS the node never ran raised `ConnectionLostError` and was not replayed. Only the oldest request now gets the rejection; the others fail as a connection loss before sending and are retried, as in the Go and .NET SDKs. (#1874)
- A node address listed by discovery that answers as a discovery server or a proxy no longer fails the initial `connect()` with `discovery server returned a non-node address`. It is installed as a dead member with its reconnect cooldown armed (the same never-sent `ConnectFailedError` a redial of such an address raises), like a listed address that fails to dial, so one reused IP no longer keeps every new client from starting while running clients carry on. `connect()` fails only when no listed node is reachable. (#1803)
- A node-list refresh dropped the nodes that had left the cluster before it dialed the new ones, and swapped the ring only afterwards. For as long as the dials took (up to the connect timeout) the old ring still routed keys to the removed members, and those requests failed with a "no connection" `ConnectionLostError` (a `get` of such a key answered as a miss). The members and the ring are now replaced together once the dials are done, as in the Go and Rust SDKs. (#1734)
- `set_many`, `touch_many` and `get_many_and_touch` on a namespace longer than 167,772 bytes could send a frame whose namespace length times key count exceeded the node's 64 MiB limit for `o`/`y` frames (170,000 bytes x 400 keys raised `ConnectionLostError: unexpected response from server: b'E'` and closed the shared connection). Such batches are now split so the product stays within the limit. (#1727)
- `get_many`, `get_many_bytes`, `get_many_and_touch` and `touch_many` collapsed a key given as both `"a"` and `b"a"` and returned the result under the first spelling only, so `result.get(b"a")` was `None` although the key existed. The result now holds the key under every spelling the caller passed (the key is still read or touched once). (#1721)
- Hedged reads (`read_hedge_after`) stalled once an owner had stopped answering: after 32 hedge legs were left running against it, the next read waited for the request timeout (30 s) for one of them instead of returning the replica's answer, and against an owner that was only slow the limit made hedging ineffective at moderate read rates (about 400 reads per second and up against an owner answering in a few hundred milliseconds). An owner that has 32 hedge legs unanswered after the hedge interval is now tried last, so reads go to its replica first; a miss still waits for the primary. The limit on hedge legs in flight, which waits for a read's remaining legs, is raised from 32 to 256 and now only applies when every owner of a key is slow. (#1390)
- The limit of 256 on the hedge legs a client leaves running was compared against every hedge leg in flight, including the legs of reads that had not yet been answered, so it measured read concurrency rather than accumulation: 400 concurrent `get` calls against a slow primary all waited for it (1.2 s instead of the replica's 0.1 s), and any workload with more than 256 reads in flight made every read with a slow loser wait for it. The limit now counts only the legs left running after their read returned. (#1449)
- The last owner a hedged read started was never counted as late, because the hedge timer was armed only while another owner remained to start. With replication 2 a node was therefore demoted only for the keys it is primary for. The timer is now waited out once more for the final leg. (#1450)
- A node-list refresh left a newly listed node out of the client's ring when dialing it failed (or when its address answered as something other than a node), unlike `connect()` and the other SDKs. Until a later refresh dialed it successfully, this client sent the keys that node owns to a different node than every peer did: with replication 1 a `get` or `set` for such a key got a wrong-node answer and, after the forced refresh, a `WrongNodeError`, and with replication 2 or more a write skipped the listed owner while clients that did reach it read its stale copy. The node is now installed without a connection and with its reconnect cooldown armed, and is dialed on its next use once the cooldown has passed. (#1480)
- The README and the `touch_many` docstring said the frames of a chunked `ttl_seconds=0` `touch_many` / `get_many_and_touch` that had not been sent "still go out" after a frame was lost, which holds only in a cluster. Against a single node or a proxy the call raises at the first chunk that fails and the chunks after it are never sent; both now say so. Documentation only. (#1677)
- A forced node-list refresh opened a new discovery connection for every operation that failed against the current list: while discovery still listed a dead node (its 15 s liveness window), each operation routed to it forced a refresh that installed the same list, so a sequential caller opened about 500 connections per second (8,160 in one measured run, until the node was evicted), enough to exhaust ephemeral ports on macOS. Forced refreshes are now at least 200 ms apart; an operation that fails within that interval reuses the list the last refresh produced, and still retries. A refresh that began before the failure is still never taken as the answer to it: that caller waits out the interval and then shares a fresh refresh with the callers that arrive meanwhile. (#1529)
- A listed node whose address answered as discovery or a proxy rather than a cache node was kept with a plain `NanocachedError`, which an operation routed to it raised without refreshing the node list: a `set` or `incr` whose primary was that node kept failing until the 30 s staleness refresh, even after discovery had dropped the address. It is now a `ConnectFailedError` (a `ConnectionError`), like a dead address, so the operation refreshes and is retried on the right owner. A redial that finds a member's address answering as a non-node raises the same error. (#1539)
- Cancelling a request while its frame was still being written (for example `asyncio.wait_for(client.set(key, big_value), t)` timing out against a node that had stopped reading) made the event loop log `Future exception was never retrieved ... cancelled mid-write` at ERROR: the connection rejects every pending request when it is torn down, including the cancelled caller's own, which nobody awaited any more. The cancelled caller's request is now cancelled first. Only the log line was affected. (#1540)
- With `compress=True`, a key and value exactly at the size limit (1,048,320 bytes with the namespace) were refused with `ValueError` by a second size check after compression, because the compression marker byte pushed them one byte over; Go sends the same write. The limit applies to the size before compression only, and `set`, `put_if_absent`, `replace_if_present`, `replace` and `set_many` no longer re-check afterwards. The marker byte is the most compression can add, and the 256-byte allowance for the request header covers it. (#1548)
- A cluster request retried after `close()` redialed the node before checking that the client was closed, so against a node that never completed the handshake it waited out the whole connect deadline (5 s) and then failed with `ConnectFailedError` instead of `AlreadyClosedError`. The redial and the dial now check the closed flag first and raise `AlreadyClosedError` at once. (#1612)
- A cluster request in flight when `close()` ran waited for a discovery dial before failing as closed: the retry wrapper forces a node-list refresh when the request's connection is lost, and the refresh had no closed check, so against a discovery that accepts the connection and never completes the handshake the request raised `AlreadyClosedError` 5 s after `close()` (the connect deadline). A closed client no longer starts a refresh, so the request fails as closed at once. (#1673)
- The 200 ms minimum interval between forced node-list refreshes could be skipped by a forced caller that was scheduled right after a refresh finished: the refresh's end time was recorded by a done callback, one event-loop iteration after the task completed, so that caller saw the finished task with the previous end time and started another refresh at once. The end time is now recorded by the refresh task itself, before it completes. (#1607)
- `touch_many` and `get_many_and_touch` with `ttl_seconds=0` treated a connection lost after one chunk's frame was written as the loss of every chunk after it as well, although those were never sent: 1,200 keys on one primary (three `y` frames) whose connection dropped on the second left the third chunk's keys unexpired, contradicting the documented "every other key having been touched", and `get_many_and_touch` lost their hits (the node received two frames, not three). Only the chunk whose frame was written is lost now; the chunks after it go out in the refresh-and-retry pass, and `get_many_and_touch`'s error names just the lost chunk's keys (with the other hits attached), as in the Rust SDK. (#1600)
- An address that answered the handshake with something that is not a handshake reply (an HTTP server's `400 Bad Request` on a port discovery still listed) raised a plain `NanocachedError`, which the retry wrapper does not act on, and stored it in the reconnect cooldown: a `set`, `incr`, `touch` or `touch_many` whose primary was that address kept failing, with no node-list refresh, until the 30 s staleness refresh. A handshake failure on a redial, on a refresh-time dial, on the reconnect to another proxy, and in the cooldown entry `connect()` arms for such an address is now a `ConnectFailedError` (nothing was sent), like a dead address, so the operation refreshes and reroutes; `connect()` itself still raises the handshake's `NanocachedError`. (#1670)

## [0.6.2] - 2026-11-03

### Fixed

- A key, value or namespace that was not `str` or bytes-like went through `bytes(value)`, so an `int` became that many NUL bytes: `set("k", 42)` stored 42 NULs, `set("visits", 0)` stored an empty value (and the next `incr("visits")` raised `NotNumericError`), `set(7, "x")` stored `b"x"` under a seven-byte NUL key, and `set("big", 100_000_000)` allocated 100 MB before the request-size `ValueError`. `str` is still UTF-8 encoded and `bytes`, `bytearray` and `memoryview` are still copied; anything else now raises `TypeError` naming the argument (key, value or namespace) before anything is allocated or sent, as the TypeScript SDK does. (#1345)

## [0.6.1] - 2026-11-02

### Fixed

- A forced node-list refresh (after a connection failure or a `W` reply) joined a refresh that was already in flight, even one that had read discovery's list before the failure, so the retry could go back to the node that had just failed. A forced refresh now waits out a refresh that started earlier and then runs a fresh one (forced callers arriving meanwhile share it); the periodic stale check still joins an in-flight refresh. (#1200)

## [0.6.0] - 2026-11-01

### Fixed

- `get_many_and_touch` and `get_many` against a single node or the proxy
  now raise `PartialWrongNodeError` with the keys that did resolve in
  `partial_values` when the node answers `W` for some of the keys, as they
  already did in a cluster and as the other SDKs do. They raised a plain
  `WrongNodeError` and dropped the values, which for `get_many_and_touch`
  with `ttl_seconds=0` meant the hits were gone from the node as well.
  `touch_many` still raises a plain `WrongNodeError`.
- A compressed value whose DEFLATE stream ends early (a truncated or corrupt
  write) was returned as the prefix that could be inflated, with no error.
  `get` and the batched reads now raise `DecompressionError` for it, as the
  Java, Go, TypeScript and Rust SDKs do.
- A `ttl_seconds=0` `touch_many` or `get_many_and_touch` whose primary leg for
  some keys lost its connection after the frame was written (the keys are
  lost: not safe to resend) and whose retry pass then failed to dial another
  key's primary reported the dial failure, a `ConnectFailedError` the class
  docs call safe to retry, instead of the connection loss that says the
  request may have been applied. The lost keys' own failure is now the one
  reported, as in the TypeScript SDK.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Fixed

- A `ttl=0` `touch`, `get_and_touch`, `touch_many` or `get_many_and_touch`
  in a cluster no longer sends the replicas their `t`/`y` before the
  primary has answered. The frame expires the copy it reaches, so when the
  primary could not be reached or answered `W` from a stale ring, the
  retry over the refreshed ring asked the surviving replica, now the
  primary, for a value its copy no longer held: `get_and_touch` and
  `get_many_and_touch` returned a miss for a key that existed (the value
  was consumed and never returned) and `touch` returned `False`. The
  primaries are now sent alone, and one plain frame per replica follows for
  the keys a primary answered (a miss included, since the replica may still
  hold a copy); a key whose primary failed or answered `W` has no replica
  touched before it is rerouted. These replica touches therefore run after
  the primary's answer, outside the pipelined-order guarantee, the same
  class as the retry paths. Positive and removed TTLs keep the concurrent
  fan-out.
- `touch`, `get_and_touch`, `touch_many` and `get_many_and_touch` report
  `ServerTooOldError` only for the node's `En` answer. Any other `E`
  (nanocached-proxy answers a bare `E` when a `ttl=0` touch's outcome is
  unknown, or when a request failed transiently) raised "server too old,
  upgrade every node"; it is now the `ConnectionLostError` a sent request
  fails with, so a `ttl=0` touch is not sent again.
- A reply whose echoed tag does not answer the request it follows is now a
  `ConnectionLostError` for that request, like every other failure after
  the frame was written. It was a plain `ConnectionError`, so a `ttl=0`
  touch, `incr` and the compare-and-set family were sent again: the second
  `touch` reported a key that existed as missing and `incr` was applied
  twice.
- A `ttl=0` touch (`touch`, `get_and_touch`, `touch_many`,
  `get_many_and_touch`) is no longer sent again after a reply that cannot be
  matched to it, a reply of the wrong kind or a roster of the wrong length.
  The frame was written, so the node had already expired the keys, and the
  second one reported them as missing and a `get_and_touch` lost the value.
  They now raise `ConnectionLostError`, as the docstring of that class
  already said a misaligned reply does.
- In a cluster, `get_many_and_touch` no longer discards the hits other
  primaries returned when one primary answers `En` to `y`. It raises
  `PartialServerTooOldError`, a `ServerTooOldError` subclass, with them in
  `partial_values`; with `ttl_seconds=0` they were consumed on the nodes and
  could not be read again. `touch_many` still raises the plain error.

### Added

- `touch(key, ttl_seconds)` replaces an entry's TTL in place and returns
  whether the key existed; `get_and_touch(key, ttl_seconds)` and
  `get_and_touch_bytes` read the value and replace the TTL in one step.
  Both are on `Namespace` too. `ttl_seconds` has no default: `None` removes
  the TTL and `0` expires the entry at once (the opposite of `set()`, where
  `0` means no expiry). They are idempotent, so unlike `incr` and the
  compare-and-set family a lost reply is retried; they go to every owner
  (`get_and_touch` asks only the primary for the value). Against a node that
  predates the command they raise the new `ServerTooOldError`. Needs a
  server release that includes the `t` command.
- `touch_many(keys, ttl_seconds)` and `get_many_and_touch(keys, ttl_seconds)`
  (with `get_many_and_touch_bytes`, and all three on `Namespace`) are
  `touch`/`get_and_touch` for a list of keys, in one round trip per involved
  node. `touch_many` returns a dict of key to whether it existed;
  `get_many_and_touch` returns the hits, as `get_many` does. One TTL for the
  whole batch, with the meaning and no default of `touch`. Every owner is
  sent the batch; only a key's primary is asked for the value, so a node
  that is primary for some keys and a replica for others receives two
  frames. Failures follow `set_many`/`get_many`: `WrongNodeError` from
  `touch_many` and `PartialWrongNodeError`/`PartialConnectionLostError` from
  `get_many_and_touch`. Needs a server release that includes the `y`
  command; against a node that has `t` but not `y` they raise
  `ServerTooOldError`, which now has a `command` attribute (`"t"` or `"y"`).

## [0.4.8] - 2026-10-21

### Fixed

- `set_many`/`set_many_bytes` report a key as stored when the owner that
  acknowledged it as a replica became its primary between the two
  passes (the old primary answered `W` and left the roster): the key
  sits on its primary, but the earlier acknowledgement was recorded as
  a replica's and the key was missing from
  `PartialSetConnectionLostError`'s stored keys.
- A dial that fails raises `ConnectFailedError` (a `NanocachedError` and
  a `ConnectionError`, with the OS error as `__cause__`) instead of the
  raw `ConnectionRefusedError`, `socket.gaierror` or
  `ConnectionResetError` — or, for the connect deadline, a builtin
  `ConnectionError` — so `except NanocachedError` catches a refused or
  unresolvable address the way it does in the Go, Java and Rust SDKs.
  Applies to `connect()` and to the redial any operation makes after
  its node died. A node at its connection limit, which answers `B` and
  closes, is now reported as busy by that same error instead of as
  "connection closed during the auth handshake".

- `set_many` in cluster mode raises `PartialSetConnectionLostError`
  (with the keys whose primary did store them in `partial_keys`, and the
  connection failure as `__cause__`) when a key's primary could not be
  reached at all on both passes, instead of `WrongNodeError`, which is
  now reserved for a primary that actually answered `W`. A caller that
  reacted to `WrongNodeError` by refreshing and retrying did so for a
  dead node, and the message claimed the node had answered (#722).
- A write whose bytes the node has not taken (a node that stopped
  reading) no longer outlives the 30 s request deadline, and `close()`
  no longer leaves such callers pending with their socket open: the
  connection's transport is aborted when it is torn down with unsent
  bytes, so callers blocked in the write fail at once. `close()` with
  `fire_and_forget_replicas=True` therefore returns within the request
  deadline when a replica has stopped reading, instead of never.
- `set_many` in cluster mode retries only the legs that failed. A key
  whose primary leg failed used to be re-sent to every owner after the
  refresh, including the replica that had already acknowledged it.
- `get_many`/`get_many_bytes` collapse a repeated key (the same key
  twice, or `"a"` and `b"a"`, which encode identically) and read it
  once, keyed by its first occurrence, as the other SDKs do, instead of
  raising `ValueError`. A list of many copies of one key no longer
  sends one `m` per 400 copies and retains one reply per chunk.
  `set_many` still rejects two values for one encoded key.
- A namespace is hashed once per batch rather than once per key:
  `get_many`/`set_many` under a 900 KB namespace took 27 s for 400 keys
  and blocked the event loop for the whole call.

## [0.4.7] - 2026-10-19

### Fixed

- `get_many`/`get_many_bytes` in cluster mode now read a key from its next
  owner when its primary cannot be reached at the connection level, the
  same walk a single `get` already did. Before, the batch sent every key
  to its primary only, retried the same primary once after a refresh, and
  then raised `PartialWrongNodeError` for keys that nothing had answered
  `W` for — seen in the field as a client that could not verify one
  node's rotated TLS certificate failing a bulk read although the other
  owner held every key. Keys whose every owner is unreachable now raise
  `PartialConnectionLostError` (or the bare connection error when nothing
  resolved) instead of a wrong-node error.

## [0.4.6] - 2026-10-17

### Fixed

- A connection the node resets mid-session (a node killed, or its listener
  torn down under a scale-in) now waits for its socket to finish closing
  once the read loop has failed it, which retrieves the
  `ConnectionResetError` asyncio had recorded on the protocol's close
  waiter. Before, `_poison()` only closed the writer and the client
  replaced the connection on its next redial without ever waiting on it,
  so the error sat unretrieved and asyncio logged `Future exception was
  never retrieved` (an ERROR through the `asyncio` logger) whenever the
  garbage collector happened to finalize the waiter before the protocol
  — the established-connection twin of the dial-time case fixed in 0.4.5
  (#588). Only a connection the peer already took down is waited for; a
  `close()` of a healthy connection never waits on a TLS shutdown
  handshake. No socket was leaked; the error the caller sees is
  unchanged (#599).
- A dial that fails during the `A` handshake — typically a node exiting
  mid-handshake and resetting the connection — now waits for its socket
  to finish closing, which retrieves the connection error asyncio had
  recorded on the protocol's close waiter. Before, that error sat
  unretrieved and asyncio logged `Future exception was never retrieved`
  (an ERROR through the `asyncio` logger) whenever the garbage collector
  happened to finalize the waiter before the protocol — seen as a
  spurious ERROR at interpreter exit after a node scale-in. No socket was
  leaked; the error the caller sees is unchanged.

## [0.4.5] - 2026-10-15

### Fixed

- A malformed roster address (no `:port`, port above 65535) now counts as
  one unreachable node during `connect()`, as it already did during
  node-list refresh, instead of failing the whole bootstrap. A dial round
  that is abandoned for any other reason (an unexpected exception, a
  cancellation) now closes the sockets its sibling dials had opened rather
  than leaving them to the garbage collector.
- `connect()` and node-list refresh no longer dial a whole roster at once.
  A discovery server can list up to 65536 nodes, which opened that many
  sockets together; at most 64 dials are now in flight at a time. Outcomes
  (which nodes are installed, which count as unreachable) are unchanged,
  and refresh still dials new nodes eagerly.
- Keep-alive pings no longer run one after another. A half-open node, whose
  ping blocks until the 30 s request timeout, used to keep every node after
  it from being pinged until those had sat idle for about 60 s, the
  server's idle limit. Each connection now has its own ping task (as in the
  Go SDK), and a connection whose last ping is still outstanding is not
  pinged again.
- Routing a key no longer sorts every node: `HashRing.owners()` keeps only
  the best `replicas` candidates, like the Go, Rust, Java and .NET SDKs,
  and skips building a tuple for any node scoring below the worst one
  kept. A lookup takes about 39 us at 100 nodes (was 61 us) and 367 us at
  1000 nodes (was 686 us); the rest is the 64-bit scoring itself, which
  stays pure Python. The owner order, ties included, is unchanged.

## [0.4.4] - 2026-09-09

No changes. Version aligned with the rest of the project: from 0.4.4 on,
every release ships the server, the six SDKs and the seven framework
adapters at one version, whether or not a component changed.

## [0.4.2] - 2026-09-07

### Changed

- **Breaking:** `NanocachedClient.connect()` now raises `ValueError` for two option
  combinations that were previously accepted and silently ignored:
  `read_hedge_after` together with `via_proxy=True` (a proxy connection has
  no replicas to hedge to) and `ca` without `tls=True` (the CA file was
  never read, so the client connected in plaintext) (issue #488).
- `get_many()`: the `partial_values` carried by `PartialWrongNodeError` and
  `PartialConnectionLostError` is now decoded strictly, like a successful
  `get_many()`. A value that is not valid UTF-8 is left out of
  `partial_values` instead of being returned with replacement characters;
  `get_many_bytes()` still carries the exact bytes (issue #488).

### Fixed

- In cluster mode, `get_many()` no longer resends an owner's whole group
  when a later chunk fails at the connection level. The chunks that already
  answered are kept and only the unresolved tail goes to the retry pass,
  as in the TypeScript and Rust SDKs (issue #485).

## [0.4.1] - 2026-09-05

### Fixed

- Documentation only (issue #478): the README no longer says the read-repair
  write-back is uncapped and not drained on `close()`. It shares the
  in-flight budget with fire-and-forget replica writes and `close()` drains
  it. No behavior change.

## [0.4.0] - 2026-09-05

### Added

- Namespaces (issue #105): `client.namespace(ns)` returns a lightweight
  `Namespace` handle (exported from `nanocached`) scoped to `ns`, which
  accepts `str` or `bytes`. The same key under two namespaces, or under no
  namespace, is an independent entry. The handle has the same operations as
  the client (`get`, `get_bytes`, `get_with_token`, `set`, `delete`,
  `get_many`, `get_many_bytes`, `set_many`, `incr`, `decr`, `put_if_absent`,
  `replace_if_present`, `replace`, `delete_if_matches`) with the same
  routing, replication, hedged-read, `W` refresh-and-retry and compression
  behavior, and shares the client's connections. `namespace("")` is
  equivalent to the client itself. Once the client is closed, the handle's
  operations raise `AlreadyClosedError`. A non-empty namespace is part of
  the rendezvous-hash input (a length-prefixed form); the default namespace
  hashes exactly as before, so existing keys do not move. `HashRing.owners()`
  and `HashRing.route()` gained a keyword-only `namespace=b""` argument, so
  existing calls are unchanged. Namespaced frames need a namespace-aware
  server.
- Clearing (issue #106): `Namespace.clear()` drops every entry in that
  namespace (`namespace("").clear()` clears the default namespace), and
  `NanocachedClient.clear_all()` flushes every namespace. Both fan out to
  every known node and succeed only once all nodes acknowledge. If a node
  fails, the node list is refreshed once and the whole fan-out is retried;
  a node still failing then raises `NanocachedError` naming it (in
  single-node mode the error propagates immediately). Both are idempotent,
  so retrying is safe. They raise `AlreadyClosedError` after `close()`.
- Proxy mode (issue #122): `connect(..., via_proxy=True)` connects through
  a `nanocached-proxy` tier. `addresses` must still name discovery servers;
  the client fetches the proxy roster (the new `Q` command) and connects to
  one proxy chosen at random, so a fleet of clients spreads across the
  tier. If the connection is lost, the same proxy is redialed first, then
  the roster is re-fetched and another random proxy is tried. Pointing
  `via_proxy` at an address that identifies as a cache node raises
  `NanocachedError`. Reconnect cooldowns for proxies the client has left
  are purged (issue #363). Off by default.
- Retryable-error status `R` (issue #125): the handshake now also
  advertises that this client understands a transient-failure reply, and a
  request answered `R` is retried on the same connection up to twice more
  (3 attempts in total, 50 ms then 100 ms apart). If the third attempt is
  still answered `R`, the call raises the new `RetryableError`; the
  connection is never closed or redialed and stays usable. Every `R`
  received is counted in the new `ClientStats.transient_retries` counter.
  Falls back automatically against servers that do not know the capability.
  Only `nanocached-proxy` sends `R` today.
- `incr(key, delta=1)` / `decr(key, delta=1)` (issue #129): atomically add a
  signed 64-bit `delta` to an integer counter and return the new value, or
  `None` for a missing or expired key. Raises the new `NotNumericError` when
  the stored value is not an integer or the result would overflow. In
  cluster mode only the primary runs the increment; the resulting value is
  then forwarded to the replicas as an ordinary `set`, so replicas never
  drift. A counter is as volatile as any other entry (eviction and TTL
  expiry apply), so it suits rate limiting and approximate counts, not
  durable ones. `incr`/`decr` on a client built with `compress=True` raise
  the new `CompressionIncompatibleError` before any I/O, because an
  increment's result carries no compression marker (issue #321).
- Compare-and-set (issue #141): `put_if_absent(key, value)`,
  `replace_if_present(key, value)`, `replace(key, token, new_value)` and
  `delete_if_matches(key, token)`, each returning a `bool`; the three
  writers take `ttl_seconds`. `get_with_token(key)` returns
  `(value_bytes, token)` or `None`, and `content_digest(value)` computes a
  token from known bytes. A token is a digest of the stored bytes, not the
  value itself, so reconstructing one without a prior read is only correct
  if it reproduces the stored wire bytes exactly. Only the primary applies
  the operation; its result is forwarded to the replicas. Eviction can
  break the mutual exclusion these give.
- Batched operations (issues #128, #150, #151): `get_many(keys)`,
  `get_many_bytes(keys)` and `set_many(values, ttl_seconds=0)` send one
  round trip per involved node instead of one per key. The result is a
  `dict` keyed by the objects the caller passed; a miss is simply absent.
  `set_many` applies one shared TTL to the whole batch. Large batches are
  transparently split into several sub-frames, bounded by key count (400)
  and by bytes (issue #222). Two keys that encode to the same bytes raise
  `ValueError` up front. Hedged reads and read repair do not apply to batches.
  If some keys are still wrong-node after one bounded refresh-and-retry,
  `get_many` raises the new `PartialWrongNodeError` (a `WrongNodeError`
  subclass, so existing `except WrongNodeError` keeps working) whose
  `partial_values` holds the keys that did resolve; `set_many` raises a
  plain `WrongNodeError` (every other key was still stored). In
  single-node and proxy mode, a connection failure on a later chunk after
  an earlier one succeeded raises `PartialConnectionLostError`
  (`partial_values`) or `PartialSetConnectionLostError` (`partial_keys`),
  with the original error as `__cause__` (issue #411).
- `ConnectionLostError` (a `NanocachedError` and `ConnectionError`):
  raised when a request's frame had already been written to the socket
  before the connection failed, so the server may have applied it.

### Changed

- Requests that are not idempotent (`incr`/`decr`, the compare-and-set
  operations) are never replayed after a lost reply: if the frame may have
  reached the server, `ConnectionLostError` is raised instead of resending,
  which would double the increment or misreport a succeeded
  compare-and-set. A connection that was already dead before the frame was
  written still redials and retries transparently. `get`, `set`, `delete`,
  `clear` and the batch operations keep retrying as before. The request is
  treated as sent as soon as `write()` hands it to the socket buffer, before
  `drain()` completes, so a timeout during backpressure is not mistaken for
  "not sent" (issues #225, #412).
- `ClientStats` has a fourth field, `transient_retries`.

### Fixed

- `set()`, `set_many()` and the compare-and-set writers reject a
  `ttl_seconds` above 2**64 - 1 with `ValueError` before any I/O. Such a
  value made the server drop the frame without replying, which closed the
  shared connection and failed every other in-flight request on it.
- A malformed `I` (increment) reply body is now reported as
  `NanocachedError` and poisons the connection, instead of escaping as a
  bare `ValueError`. Every integer field read off the wire (lengths,
  counts, TTLs, tags, discovery counts, ports) is now parsed digits-only;
  a leading `+`, whitespace or an underscore poisons the connection
  (issue #462).
- Batch replies whose entry count differs from the request raise a desync
  `ConnectionError` instead of silently shifting later values onto the
  wrong keys (issue #181). The cumulative size of one multi-get reply is
  bounded at 64 MiB (issue #207), and, with `compress=True`, the cumulative
  decompressed size of one `get_many()` response at 256 MiB. The decompression
  budget is charged before it is checked, so the entry that crosses the cap
  is the one rejected, and it is not applied to clients without compression
  (issue #410).
- Hedged reads: a replica hit now beats the primary's miss when both land in
  the same event-loop tick, and a `WrongNodeError` leg no longer shadows a
  simultaneous hit, so hedging cannot turn a hit into a miss (issue #387).
  Losing legs that finish in the same tick as the winner are no longer
  leaked (issue #229); legs are no longer leaked when the caller cancels the
  read, for example with `asyncio.wait_for` (issue #324), including when
  the cancellation lands while joining an over-cap batch of losing legs
  (issue #364); a leg registered
  while `close()` is running is no longer missed by its drain (issue #91);
  and the number of detached losing legs is capped at 32, with further legs
  awaited inline (issue #192).
- `close()`: also awaits the keep-alive task and the connections' read
  tasks, so closing right before the event loop shuts down no longer logs
  "Task was destroyed but it is pending!". Replica legs left running by a
  cancelled `set()` are now handed to the drained background pool instead
  of being orphaned (issues #189, #412).
- Newly discovered nodes are dialed concurrently during a node-list refresh,
  so several nodes joining at once, one of them slow or unreachable, no
  longer stalls every call for up to N dial timeouts (issue #190).
- Reconnect-cooldown entries for addresses that have left the cluster are
  purged on refresh, and re-raising a stored cooldown error no longer grows
  its traceback on every hit (issue #96).
- `HashRing` keeps only the first occurrence of a duplicated node name, and
  the initial connect no longer dials or installs a duplicated name twice,
  which had inflated that node's share of the ring (issues #360, #461).
- `connect()`: a discovery roster entry that is not a cache node no longer
  raises an `AttributeError` that masked the intended error and leaked
  sockets.

## [0.3.0] - 2026-08-22

Aligned release of the server and all six SDKs. Server-side, this release
fixes the cluster data-loss and availability bugs found in the v0.2.0
end-to-end run (issues #61-#63, #66) and changes the discovery heartbeat
acknowledgment so nodes learn of evictions: upgrade nodes before discovery
servers.

### Added

- Hedged reads: `connect(..., read_hedge_after=seconds)` sends a read to the
  next owner as well once the primary has been silent for that long (and,
  if needed, to the owner after it once another interval passes), taking
  the first answer. A hit from any owner is final; a replica's miss is
  only provisional and the primary's answer still decides, so hedging never
  turns a hit into a miss. A `WrongNodeError` propagates as before. Off by
  default; needs a replication factor of at least 2; a value that is not a
  positive number raises `ValueError`. The losing leg is never cancelled: it
  finishes detached and is drained by `close()`, like a fire-and-forget
  replica write (issue #64).

### Changed

- The message of `DiscoveryBusyError` no longer claims the replica is only
  "warming up after a restart": `B` is also what a replica answers when its
  replication factor disagrees with the cluster's (issue #68).

### Fixed

- `connect()` no longer fails just because one of the nodes discovery lists
  cannot be reached yet, typically one that died and has not yet left
  discovery's liveness window. All listed nodes are dialed concurrently; an
  unreachable one is installed without a connection and with its reconnect
  cooldown armed, so requests for its keys fail over per request. Only a
  cluster with no reachable node still fails `connect()`, with the last dial
  error. A discovery entry that is not a cache node is still a hard error,
  and every socket a bootstrap round opened is now closed before it fails
  (issue #67).
- `close()` no longer spins forever, freezing the whole event loop, when
  every background replica write had already finished but its removal
  callback had not yet run. This was easy to hit with
  `fire_and_forget_replicas=True` (issue #65).

## [0.2.0] - 2026-08-22

First aligned release of the server and all six SDKs at one version. 0.1.x
were pipeline-validation releases; as a pre-1.0 line, breaking changes ship
without a deprecation cycle and are listed below.

### Added

- `ClientStats` (exported) and `client.stats()`: monotonic counters for
  failures the client swallows by design, `replica_write_failures`,
  `read_repair_failures` and `refresh_failures`, so a silently degrading
  replication or a stuck node-list refresh is observable.
- `connect(..., reconnect_cooldown=1.0)`: how many seconds a node whose dial
  failed stays "down" before the next redial attempt, so a dead node is not
  redialed on every request. Applies per address.
- `AuthenticationError` (a `NanocachedError`): raised when the server
  rejects the handshake secret, either because none was configured or
  because it is wrong. It is never transient, so it can be told apart from a
  genuine protocol error. Handshake failures were previously a plain
  `NanocachedError`.
- Echoed response tags: the handshake negotiates a tag that every request
  carries and the server echoes, and the client verifies the echo before
  handing a response out, so a misaligned pipeline can no longer deliver
  one request's response to another caller. The connection is closed on a
  mismatch. Falls back transparently to the untagged form against an older
  server.
- Progress-based request timeout: a connection that makes no progress for
  30 seconds while requests are outstanding is closed and redialed, so a
  half-open server can no longer hang `get`/`set`/`delete` forever. A
  request queued behind others is not timed out while the server is still
  answering (issue #42).

### Changed

- **Breaking: `NanocachedClient.close()` is now a coroutine and must be
  awaited.** It returns only after every in-flight background replica write
  has finished, so a process that closes and exits no longer drops replica
  writes still being sent. It also waits for an in-flight node-list refresh
  or redial, which the other SDKs' `close()` does not (issue #47).
- **Breaking: `HashRing.route()` on an empty ring raises `ValueError`**
  instead of a bare `IndexError`.
- Read repair no longer re-probes the primary on a clean miss; it probes
  only the remaining owners. The repair write-back now carries a fixed
  60-second TTL instead of none, so it cannot resurrect already-expired data
  permanently, and it shares the in-flight budget with fire-and-forget
  replica writes. Past that cap, the repair for that miss is skipped.
  Only a failed write-back is counted in `read_repair_failures` (issue #43).
- Errors swallowed by design (replica writes, read repair, refresh) are now
  limited to `NanocachedError`, `ConnectionError` and `OSError`; a
  programming error inside a replica leg is no longer hidden. If the primary
  write itself fails, a replica leg's unexpected error is raised in its
  place, and further ones are warned.
- Discovery responses are validated strictly: non-numeric or truncated
  headers and entries, undecodable entries and an out-of-range port raise
  `NanocachedError` instead of a raw `ValueError`, `EOFError` or
  `UnicodeDecodeError`, and a node-list response larger than 16 MiB is
  rejected.

### Fixed

- `get`, `set`, `delete` and the other keyed operations reject an empty key,
  or a request over the server's size limit, with `ValueError` before
  anything is written. The server drops such a frame without replying, which
  closed the shared connection and failed every other request pipelined on
  it.
- A reply line longer than the stream's buffer limit no longer kills the
  read loop silently and leaves every pending request hanging; the
  connection is poisoned and the request fails (issue #8). A response with
  an unexpected byte after its marker poisons the connection instead of
  desyncing it.
- A redial that is still running when its awaiting caller is cancelled is no
  longer started a second time by the next caller.
- `nanocached.__version__` now matches the package version; the 0.1.1
  release reported `"1.0.0"`.
- The keep-alive ping uses a dedicated key (`"\x00nanocached-keepalive"`)
  instead of a single NUL, so it no longer touches the LRU recency of an
  application key that happens to be `"\x00"`.

## [0.1.1] - 2026-08-20

- First tag-driven release of the aligned SDK line (see the repository
  release history for earlier changes).

[Unreleased]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.8.0...HEAD
[0.8.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.7.0...sdk/python/v0.8.0
[0.7.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.6.2...sdk/python/v0.7.0
[0.6.2]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.6.1...sdk/python/v0.6.2
[0.6.1]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.6.0...sdk/python/v0.6.1
[0.6.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.5.1...sdk/python/v0.6.0
[0.5.1]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.5.0...sdk/python/v0.5.1
[0.5.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.8...sdk/python/v0.5.0
[0.4.8]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.7...sdk/python/v0.4.8
[0.4.7]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.6...sdk/python/v0.4.7
[0.4.6]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.5...sdk/python/v0.4.6
[0.4.5]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.4...sdk/python/v0.4.5
[0.4.4]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.2...sdk/python/v0.4.4
[0.4.2]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.1...sdk/python/v0.4.2
[0.4.1]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.4.0...sdk/python/v0.4.1
[0.4.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.3.0...sdk/python/v0.4.0
[0.3.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.2.0...sdk/python/v0.3.0
[0.2.0]: https://github.com/nanocached/nanocached/compare/sdk/python/v0.1.1...sdk/python/v0.2.0
[0.1.1]: https://github.com/nanocached/nanocached/releases/tag/sdk/python/v0.1.1
