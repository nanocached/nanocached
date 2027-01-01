# Changelog

All notable changes to the TypeScript SDK are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow the `sdk/typescript/vX.Y.Z` tags. From 0.4.4 on, every minor or major
release ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed; a patch release may ship only
some of them, an SDK always together with its language's adapters. There is no
`sdk/typescript/v0.4.3` tag: 0.4.3 was a server-only release.

## [Unreleased]

## [0.8.0] - 2027-01-01

### Changed

- The 30-second staleness refresh of the node list runs in the background: the operation that finds the list stale starts it and goes on with the list it has, instead of waiting for discovery. After a long idle period the first operations are therefore routed by the old list; a node that no longer owns the key answers `W`, which refreshes and retries as before. `clear` and `clearAll` still wait for the refresh, as do the operations that cannot be sent twice (`incr`/`decr`, the compare-and-set calls and a touch with TTL 0). (#2518)
- A replica leg of a write that a node answered `W` (it no longer owns the key by its own view of the membership) was only counted in `replicaWriteFailures`, so an owner the current node list names could be left without the write until the next one. Before the call returns, the client now forces a node-list refresh and sends the same write to every owner of the refreshed list it has not sent it to yet: `set`, `delete`, `touch`, the replicated result of `incr`/`decr` and of the CAS methods, and each key of `setMany` and `touchMany`/`getManyAndTouch`, per added owner in batched frames once the passes are over (with `fireAndForgetReplicas`, in the background leg, which still waits for the primary's answer, or for the batch's passes, before it sends anything). The owners already sent to are shared by every leg of the call, so two refusing replicas do not both send to the same owner, and when the primary failed too no follow-up is sent: the call is retried over the refreshed list, which reaches those owners itself. One round; a follow-up that fails is counted in `replicaWriteFailures` and never fails the call, and an unexpected error in one is only warned. No API change. (#2308)

### Fixed

- `incr`/`decr`, the compare-and-set calls (`putIfAbsent`, `replaceIfPresent`, `replace`, `deleteIfMatches`) and a touch with TTL 0 failed with `ConnectionLostError` (`requestWasSent` `true`, outcome unknown) during a graceful scale-in or rolling restart: a node-list refresh closed the connection of a node that had left the list at once, also while such a request was waiting on it for the `W` the leaving node was about to answer, and a request of this kind is not sent twice. The refresh now fails only the requests in flight that can be sent again (they are routed by the new list, as before) and keeps the connection open until the last request that cannot has its reply, so its `W` is read and the call runs on the new owner. Any other answer from the node that left still ends the call with `ConnectionLostError`, as before: the new list's owners would not hold what that node applied. No new request is sent on that connection, `close()` still closes it at once, and a node that never answers ends the call with the request timeout (30 seconds without a reply on the connection) instead of at the refresh. While such a request keeps the connection open, a request whose frame is still being written to a node that has stopped reading, and the ones queued behind it, wait until the request timeout ends the connection. (#2711)
- A single-key write (`set`, `delete`, `incr`, `touch`, `putIfAbsent`) failed with `DiscoveryBusyError` on every call when the key's primary had left the cluster and its address was now used by a discovery server that answers `L` with `B` (warming up, or a replication factor that disagrees with the cluster's). No refresh was forced, so this lasted until the next staleness refresh although discovery already listed the new owner. In proxy mode, reads failed too and the client never moved to another registered proxy. The address now counts as no longer a cache node, as it already did for any other discovery server: the write refreshes the node list and is routed again, a proxy-mode client moves to another registered proxy, and an operation that still meets the address rejects with a `ConnectionLostError` whose `requestWasSent` is `false`. `connect()` still rejects with `DiscoveryBusyError` when such an address is the only node listed. (#2712)
- A single-key write (`set`, `delete`, `incr`, `touch`, `putIfAbsent`) failed with a plain `NanocachedError` on every call when the key's primary had left the cluster and its address was now used by a discovery server whose reply to `L` is not a valid node list. No refresh was forced, so this lasted until the next staleness refresh although discovery already listed the new owner. In proxy mode, reads failed too and the client never moved to another registered proxy. The address now counts as no longer a cache node, as it does for a discovery server that answers `B`: the write refreshes the node list and is routed again, a proxy-mode client moves to another registered proxy, and an operation that still meets the address rejects with a `ConnectionLostError` whose `requestWasSent` is `false`. That is also what a client connected to one node address now gets when the address is taken over this way. `connect()` still rejects with the discovery server's own error when such an address is the only node listed. (#2712)
- In proxy mode (`viaProxy`), every operation failed with `AuthenticationError` until the process was restarted when the proxy in use had gone away and the redial of its address was answered by a server that rejects the client's secret (the address reused by a node or proxy of another deployment, or the proxy restarted with another secret): the client did not ask discovery for the proxy roster again, although another registered proxy accepted its secret. A rejected redial now fails over like one that cannot connect, as in the other five SDKs: the client fetches the roster and dials the other registered proxies, and uses the first that accepts it. This happens once per redial, so with the default reconnect cooldown a client whose secret every proxy rejects fetches the roster and sends one rejected handshake to each proxy once a second, whatever its request rate (a proxy that is the only one registered is not dialed a second time). Operations that arrive while the other proxies are being dialed wait for the outcome, as they do after a redial that could not connect; once it is known, the operations until the cooldown ends fail with the stored `AuthenticationError` without contacting anything, as before. (#2722)
- With `fireAndForgetReplicas`, a background replica leg could reach the replica after a later write to the same key and undo it, even when the caller waited for the first call before starting the second. It happened to a leg of `setMany`, `touchMany` or `getManyAndTouch` split into several frames, whose later frames wait for the answer to the first, and to any leg resent after a retryable answer. The replica then kept the older value, TTL or deletion until the key's next write or its TTL, and `stats()` showed nothing. A leg now leaves out every key that a later write, delete, expiring touch or clear has already been sent to that replica for. A call never waits for another's background leg. (#2600)
- `requestWasSent` was `false` for a `set`, `delete`, `touch` or `getAndTouch` the server had received, in cluster and proxy mode, when the connection was then lost and the resend could not connect. The error is now the first attempt's, whose `requestWasSent` is `true`. (#2564)
- With `fireAndForgetReplicas`, a client's memory grew for as long as it stayed open while a replica kept answering `W` to background replica legs (for example a node restarted on the address of one the node list still names): each such leg, and each follow-up that waited for a later write to its key or for a stale node-list refresh, left a few hundred bytes reachable until `close()`. They are now released when the leg is done. (#2734)
- `setMany`, when it could not reach a key's primary, could take the error's message and `requestWasSent` from a replica's failure, so `requestWasSent` was `false` for keys the primary had received, or `true` for keys it had not. Only the primary's failures count now. In `setMany`, and in `touchMany`/`getManyAndTouch` with a TTL other than 0, a primary that received the first attempt is also reported as sent when the retry could not be. (#2532)
- With `fireAndForgetReplicas`, the background follow-up of a replica leg answered `W` could overwrite a newer write. It checked only which owners its own call had been sent to, so when a refresh made a new node the key's primary and the caller's next write had already been acknowledged by that node, the follow-up then sent it the older value (or the older delete, expiring touch or counter), which reads returned until the next write or the TTL. A follow-up now leaves out every key a later call has written, deleted, expired or cleared, and waits, in the background, for a later call that has not been answered yet. A call never waits for the follow-up of another. (#2516)
- `getMany` could report a key as missing although its primary held it: when a node-list refresh dropped the owner a leg had failed on, the position of that owner was applied to the new owner list and the new primary was skipped. The owners already tried are now remembered by name. (#2516)
- `touch` and `getAndTouch` with `ttlSeconds === 0`, and `delete`, whose primary's reply was lost because a refresh dropped that node, sent the write to every current owner except the new primary, which kept serving the expired or deleted value. The node that lost the reply is now skipped by name. Read repair skips the node that answered the miss by name too, so it no longer passes over a node that became the primary during the read. (#2516)
- With several discovery addresses, one that accepts connections and does not answer (or drops packets) stalled every operation for 5 seconds at each staleness refresh. The refresh no longer holds operations, and it (like a forced refresh, and the failover to another proxy in proxy mode) starts from the address that answered last. (#2518)
- The reconnect cooldown, the node-list staleness check, the keep-alive idle time and the handshake deadline used the wall clock, so a backward clock step extended them by its size: after a one-hour step a client whose last dial had failed kept failing with the stored error for an hour. They use the monotonic clock now. (#2525)
- A replica leg in flight to a node that had just left the cluster could fail with a connection error instead of that node's `W`: the node-list refresh that drops a departed member closes its connection, failing the requests waiting on it. Such a failure was only counted in `replicaWriteFailures`, so the owner that took the departed node's place never got the write (a delete issued about 0.1 s after a decommissioning node left reached only the other owner, and the deleted key was served again from the copy the node had handed off). A replica leg that fails with a connection error on a member the current list no longer names is now followed up like one answered `W`, for every write the `W` follow-up covers. A leg whose member is still listed (a dead node discovery has not dropped yet) is not. (#2332)
- With `fireAndForgetReplicas`, `close()` could take the primary's whole request timeout (30 s by default) when a replica leg of a call still in flight had answered `W` (or failed on a node the list had dropped) before the primary answered: the detached leg waited for the primary's answer to decide whether to follow up, and `close()` drains the detached legs before it closes the connections that would fail that primary. A detached follow-up still waiting for its primary (or for a batch's passes) now stops when `close()` starts and sends nothing. (#2342)
- A batched `setMany`/`touchMany`/`getManyAndTouch` follows up a key a replica refused (or whose replica the refresh dropped) only when that key's primary answered it: stored it, for a set; touched it or reported it missing, for a touch, or (an expiring touch) lost the reply after the frame was written, since the other owners are expired then too. Before, a key whose primary failed both passes, or answered `En` to a touch, was followed up as well, awaited or from a fire-and-forget leg. A `setMany` whose later `o` chunk failed now keeps the failure as the `cause` of the `PartialConnectionLostError` it throws, so a node's `En` there is no longer read as a lost connection. (#2343)
- With `viaProxy`, `getMany`, `setMany`, `touchMany`, `getManyAndTouch` (and their bytes and namespace forms), `clear` and `clearAll` rejected with `ConnectionLostError` when their connection was lost in flight, while a single-key call was retried. They are now retried once too, as the README says and as the Go, Rust, Java and .NET SDKs do; a batch split into several frames resends only the lost frame. A request that timed out is not resent, and `touchMany`/`getManyAndTouch` with `ttlSeconds === 0` only when nothing was sent. (#2529)
- With `readRepair`, a background repair could replace a newer value with the replica's old one: a `set` the primary acknowledged after the repair had rechecked it was overwritten, and the primary served the old value for up to 60 seconds. The repair is now sent as a put-if-absent, so a primary that holds the key again keeps its value; that is not counted as a failed repair. A node that is no longer the key's primary refuses the repair, which counts as a failed repair and refreshes the node list. (#2601)
- `getManyAndTouch`/`getManyAndTouchBytes` against a single node or a proxy, with more than 400 keys, discarded the hits of the earlier frames when a later one was answered `R` on every attempt or `En`, or when `close()` ran in between (with `viaProxy`): it threw a bare `RetryableError`, `ServerTooOldError` or `AlreadyClosedError`. With `ttlSeconds === 0` those values had already expired on the server and were lost. It now throws `PartialConnectionLostError` with the hits in `.partialValues` and the failure as its `cause` (for `En`, `PartialServerTooOldError`). A failure of the first frame still throws the bare error, as `touchMany` always does. (#2605)
- `getManyAndTouch`/`getManyAndTouchBytes` with a TTL other than 0 on a `compress` client threw `DecompressionError` in place of the error for the keys that failed when one of the values that did resolve could not be decompressed. The `Partial*` error is now thrown with that value left out of `.partialValues`, as with `ttlSeconds === 0`. (#2605)
- `getMany` and `setMany` (and their bytes and namespace forms) with more than 400 keys discarded the answers of the earlier frames when a later one failed with anything but a connection error: an `R` on every attempt or a `close()` in between, against a single node or a proxy, or, for `getMany` in a cluster, a reconnect rejected for authentication. They threw a bare `RetryableError`, `AlreadyClosedError` or `AuthenticationError`, so the values already read were lost to the caller and the keys already stored were not named. They now throw `PartialConnectionLostError` with those answers in `.partialValues` and the failure as its `cause`; code that catches one of the three around a batch must look there too. A failure of the first frame still throws the bare error. (#2646)
- The `PartialConnectionLostError` of `getMany` has a `cause` now, and a value that does not decompress no longer replaces it (or a `PartialWrongNodeError`) with a `DecompressionError`: the value is left out of `.partialValues`. A `getMany` that fails for nothing else, or whose batch passes its decompression budget, still throws `DecompressionError`. What a failed decompression produced counts towards that budget. (#2646)
- For one reconnect cooldown (1 s by default) after `connect()`, `set`, `incr`, `delete` and the other writes to a key whose primary was a listed address that had not completed the `A` handshake at `connect()` (it answered with something that is no handshake reply, or accepted the connection and closed it) threw the plain `HandshakeError`, without a forced refresh or a reroute. The address is now installed with a `ConnectionLostError` marked as never sent, as a redial or a refresh's dial of such an address already raises, so the operation refreshes and reroutes. A `connect()` that reaches no listed node still rejects with the plain error. (#2608)
- `connect()` rejected with Node's raw `ECONNRESET` error, which is not a `NanocachedError`, when a discovery server answered the handshake and then reset the connection before its node list (or, with `viaProxy`, its proxy list) had arrived. It now rejects with a `ConnectionLostError` whose `requestWasSent` is `false` and whose `cause` is the system error, as a reset during the handshake already did. A node-list refresh that fails this way is swallowed as before. (#2609)
- `getManyAndTouch`/`getManyAndTouchBytes` with `ttlSeconds === 0` on a `compress` client lost values that would have fitted: once one value took the response past its 256 MiB of decompressed values (or a value that failed to decompress had inflated that much), every later value was left out too, although the touch had already expired it on the server. Now only a value that does not fit in what is left of the 256 MiB is left out, and the later ones that fit are returned. To keep the work bounded, the call stops decompressing once it has decompressed 512 MiB, counting the values it left out and what a failed decompression produced; the values after that point are still left out. The values a `Partial*` error carries are chosen the same way, whatever the TTL. A call with another TTL that fails for nothing else still throws `DecompressionError`, and `getMany` is unchanged. (#2645)
- `console.log(client)`, `util.inspect` and any logger that walks an object's enumerable properties wrote the client's `authSecret` in clear, also through an object that holds the client (such as a framework adapter's store) and after `close()`. A program that logged its client put the cluster's shared secret in its logs. The property is no longer enumerable, so they leave it out; `util.inspect` with `showHidden: true` still shows it.
- In a cluster, `get`, `getMany`, `getWithToken` and their `Bytes` and `Namespace` forms failed with `WrongNodeError` for several seconds after a node had been killed and started again on the same address, for every key whose primary it was, although a replica held the value: the new process answers `W` until discovery promotes it, the refreshed node list still named the old one, and the retry asked only that address again. When an owner answers `W` again after the refresh, the read now goes on to the next owner, and fails with `WrongNodeError` only when no owner gives an answer. (#2709)

## [0.7.0] - 2026-12-01

### Changed

- `stats().refreshFailures` now counts one failure per node-list refresh that did not produce a usable list (every discovery address unreachable, warming up, not a discovery server, or knowing no nodes or proxies), as in the Go and Rust SDKs. It used to add one per failed discovery address, so a single refresh could add several, and it also counted a failed dial of a newly listed node or proxy and a listed address that is not a node, none of which fail the refresh. (#1777)
- **Breaking:** `MAX_BATCH_KEYS` is no longer exported (it was exported only so tests could assert on it; the cache-manager adapter now holds its own copy of the number). `client.url` is no longer reachable (it was an undocumented public field) and `client.nodeUrls` is read-only.
- **Breaking:** the option mistakes `connect()` catches before dialing (an empty `addresses`, a bad `readHedgeAfterMs` or `reconnectCooldownMs`, `readHedgeAfterMs` with `viaProxy`, `ca` without `tls`) now throw a builtin `RangeError` instead of a `NanocachedError`, as the README already said caller mistakes do. Python raises `ValueError` for the same mistakes, Java `IllegalArgumentException`.
- `readHedgeAfterMs` above 365 days is now rejected, the bound the Java and .NET SDKs use. Above 2^31-1 ms (about 24.8 days) the hedge timer overflowed and fired after about a millisecond, so hedging sent a second request at once; the timer is now capped at 2^31-1 ms, which a read never lasts. (#2189)
- **Breaking:** `reconnectCooldownMs: 0` no longer switches the reconnect cooldown off; like omitting it, it now means the default (1000 ms), which is how the Go, Rust, Java and .NET SDKs read `0`. A negative or non-finite value is now rejected. To switch the cooldown off, use the new `disableReconnectCooldown: true` (combining it with a non-zero `reconnectCooldownMs` is rejected).

### Fixed

- With `viaProxy`, a failover to another proxy could pick the proxy that had just failed again, which cost one more dial when it refused connections and up to the connect deadline when it was black-holed. The failed proxy is now left out of the candidates unless the roster lists no other, as in the Go SDK. (#2203)
- With `viaProxy`, when the pinned proxy died under concurrent requests, a second forced refresh queued behind the first dialed the surviving proxy again and replaced the connection the first had just installed without closing it. That socket was never pinged and stayed open after `close()` until the proxy's idle timeout. A failover now does nothing when the connection is already live again, keeps a connection a same-proxy redial installed meanwhile, and closes the connection it replaces; a redial that finishes after a failover closes its own connection instead of returning one nothing tracks. (#2171)
- With `viaProxy`, `getMany`, `setMany`, `touchMany`, `getManyAndTouch` (and their bytes and namespace forms), `clear` and `clearAll` never failed over to another proxy: once the pinned proxy died they kept redialing it and threw its `ECONNREFUSED`, until a single-key operation happened to fail over. Every operation now fails over to another proxy from discovery's roster when the redial of the pinned one fails, as in the other SDKs. (#2170)
- With `viaProxy`, when every proxy in the roster a discovery address returned was unreachable, `connect()` asked the next discovery address for another roster. It now fails with the last dial error, as the Python, Go, Java and .NET SDKs do; every discovery address serves the same registry. (#2199)
- In a cluster, a read whose connection to a live owner was lost while it was in flight (a FIN or RST, a desynced reply) moved straight to the next owner: with replication 2 or more, a replica's miss (it may simply lack the copy) was returned as the answer, without the refresh and retry a failed read gets. The read is now resent once to the same owner on a new connection before it moves on, as in the Go, Rust, Java and .NET SDKs. This covers `get` and the other single-key reads, every hedge leg (`readHedgeAfterMs`), each `getMany` chunk sent to an owner, and read repair's probes and rechecks. A request timeout and the node's `En` are not resent, and an owner gets at most one redial and one resend per read. (#2186)
- In a cluster, a single-key request (`get`, `set`, `delete`, `incr`/`decr`, the compare-and-set calls) the node refused with `En` (a command it does not know, or one too large or malformed) was resent once after a forced node-list refresh; only a touch treated it as final. The same frame on a new connection is refused the same way, so the call dialed the node again for nothing. The refusal is now final for every single-key request, as in the Go and Rust SDKs. The requests pipelined behind it on the same connection still get a never-sent `ConnectionLostError` and are resent. (#2184)
- A node's `En` refusal was recognised from its first two bytes, before the line's LF arrived. It is now recognised only on a complete line starting with `En`, as in the Python, Go and Rust SDKs; an `E` line with no LF within 13 bytes (the longest legal `E <tag>`) is a protocol error. (#2180)
- A busy reply (`B`) did not check the byte after the marker: `BX` was read as `B\n` and the byte after it as the start of the next reply. A byte other than LF there is now a protocol error that poisons the connection, as in the Go, Java, .NET and Rust SDKs. (#2179)
- A response or discovery header line, and an `incr` counter body, were decoded with Buffer's `"ascii"` encoding, which clears each byte's high bit: `V \xB5\n` read as `V 5\n`, so a corrupt length, count, TTL or tag could pass as a valid one. A byte at or above 0x80 there is now a protocol error that poisons the connection (or fails the discovery request), as in the other five SDKs. (#2177)
- `get`, `getMany`, `getAndTouch` and `getManyAndTouch` (and the namespace forms, and the values a `Partial*` error carries) dropped a leading UTF-8 byte order mark from the value: a value set as `"\uFEFFabc"` came back as `"abc"`, while `getBytes` returned all six bytes. The decoder now keeps it, as the Python, Java, .NET and Rust SDKs do. (#2166)
- A node or proxy address from discovery with a bracketed IPv6 host (`[::1]:8356`) could not be dialed: the brackets were passed to `net.connect`, which failed with `ENOTFOUND`. They are now stripped; the bare form older discovery servers write (`::1:8356`) still works. (#2151)
- With `readHedgeAfterMs` and three or more owners, a hedge leg that failed at once (its node gone) while the primary was still silent did not start the next owner: that waited for the next hedge interval, so with replication 3, a 300 ms interval and the second owner's node down, a hit from the third owner took 611 ms. A failed leg now starts the next owner right away, as documented. A replica's provisional miss is unchanged: the next owner starts at once only when no other leg is in flight. (#2120)
- A `V`, `I`, `M`, `O` or `Y` response header did not check the byte after the marker: on an untagged connection `VX5\nhello` was read as a 5-byte hit. A byte other than the mandatory space there is now a protocol error that poisons the connection, as in the Go, Java and Rust SDKs. The same holds for the `N` header of a discovery server's node or proxy list (`NX1 2\n` was read as `N 1 2\n`). (#2105)
- A discovery response listing a node or proxy with a zero-length name or address is now rejected as a protocol error by `connect()` and by a refresh, as the discovery server's own parser and the Go and Python SDKs reject it. (#2000)
- `getManyAndTouch` and `getManyAndTouchBytes` (and the namespace forms) with `ttlSeconds` 0 failed the whole call when one hit could not be decoded: with `compress: true` a value with no or an unknown marker byte, or one past the 256 MiB cumulative decompressed budget, threw `DecompressionError`, and the text form threw `TypeError` for one value that was not valid UTF-8. By then the touch had expired every hit on all its owners, so the caller lost every value the call had consumed, and any `Partial*` error with them. With `ttlSeconds` 0 such a value is now left out and the rest are returned (or carried by the `Partial*` error), as the partial maps already leave it out. Any other TTL keeps `getMany`'s strict behavior and still fails the call. (#1944)
- In proxy or single-node mode an expiring touch or `getAndTouch` (`ttlSeconds` 0) whose redial timed out, against an address that accepts the connection but never answers the handshake, was neither retried after the forced refresh nor failed over to the next proxy, and threw a `ConnectionLostError` saying the request may have been sent. The dial now counts as not sent, as it already did for `incr` and CAS, so the call goes to the proxy discovery lists next. The connect and handshake deadlines' `ConnectionLostError` now has `requestWasSent: false`, since no request was ever written by then; this also corrects the flag that `touchMany` and `getManyAndTouch` report in those modes. (#1942)
- In a cluster `delete` sent the other owners their delete at the same time as the primary. When the primary failed or answered `W`, the retry reached a replica that had already deleted its copy and resolved `false` for a key that existed. The other owners are now sent the delete only after the primary has answered, as for an expiring touch (#934).
- A cluster `delete` whose primary stayed unreachable through the retry (dead, but still listed by discovery) threw without sending the delete to any other owner, so a read falling back to a replica returned the deleted value, and the replica kept it once discovery promoted it. The other owners are now sent the delete before the connection error is thrown. The caller still gets the error. (#2013)
- In a cluster an expiring `touch`, `getAndTouch`, `touchMany` or `getManyAndTouch` (`ttlSeconds` 0) whose primary's reply was lost after the request was sent threw without sending the touch to any other owner, since those are sent it only after the primary answers: a read falling back to a replica returned the value the caller expired, and the replica kept it once discovery promoted it. The lost keys' other owners are now sent the touch, all at once and awaited even with `fireAndForgetReplicas` (a failed leg counts in `replicaWriteFailures`), before the error is thrown. The caller still gets the error. A primary leg that was never sent (the primary dead but still listed by discovery through the retry, so the error has `requestWasSent: false`) touches no other owner, so the resend that error invites, once discovery has dropped the primary, still finds the value; in a batch this is decided per key. A `W` or `En` answer leaves the other owners alone as before. (#2052, #2140)
- With `readRepair`, a read racing a cluster `delete` could see the primary miss and a replica still hit (the replica legs go out only after the primary answers), and wrote the deleted value back to the primary for the 60 s repair TTL. The write-back now waits as long as the primary read that missed took (at least 5 ms, at most 50 ms), stops if the client was closed meanwhile, re-probes the primary (must still miss) and that replica (must still hold the same bytes), and writes only if both hold. This narrows the window but does not close it. (#2012)
- `connect({ authSecret: "" })` sent the empty secret as `A 0`, which every server answers `En` as malformed, so the client could not connect even to a server without a secret and threw `AuthenticationError`. An empty secret now means no secret, as in the Rust, Go, Java and .NET SDKs.
- Keep-alive skipped every connection idle for less than its 30 s interval, so a connection used just after a tick was pinged at almost 60 s idle, the node's idle timeout: any timer drift let the node close a healthy connection (a redial on next use, or `ConnectionLostError` for an `incr` racing the close). A tick now pings every connection idle for at least half the interval, so a healthy connection goes at most about 45 s without traffic. (#1894)
- An `incr`/`decr` reply carrying a remaining TTL of 10^18 seconds or more (set by another SDK) failed the connection with `invalid value length in response (missing header terminator)` when a TCP segment boundary split its header before the LF, failing every request pipelined on it. The header search now leaves room for a TTL of up to a u64's 20 digits, as it already did for a `getAndTouch` reply. (#1887)
- A node's `En` failed every request pipelined behind the rejected one on the same connection as well: a `touch`, `getAndTouch` or `touchMany` sent after a `touchMany` to a node that predates `y` was reported as `ServerTooOldError` and not retried, though the node never read it. The protocol makes `En` the answer to the oldest request still waiting only; that one now gets the rejection and the rest get a never-sent `ConnectionLostError`, so a cluster or proxy client redials and resends them, as in the Go and .NET SDKs. (#1876)
- A node address listed by discovery that answers as a discovery server or a proxy no longer fails the initial `connect()` with `discovery server returned a non-node address`. It is installed as a dead member with its reconnect cooldown armed (a never-sent `ConnectionLostError`, what a redial of such an address throws), like a listed address that fails to dial, so one reused IP no longer keeps every new client from starting while running clients carry on. `connect()` fails only when no listed node is reachable. (#1804)
- `setMany` and `touchMany`/`getManyAndTouch` on a namespace longer than 167,772 bytes sent `o`/`y` frames of 400 keys, over the 64 MiB limit on namespace length times key count; the node answered `En` and closed the connection, failing the other requests in flight on it. The frames now hold at most `floor(64 MiB / namespace length)` keys. (#1726)
- In proxy mode (`viaProxy`), a request that hit the request timeout (30 s) was redialed and resent once, so a call to a hung proxy took about twice the timeout. It now fails after one window, as in the Go, Rust, Java and .NET SDKs. In cluster mode the request is still retried once after a node-list refresh, as in those SDKs; a request lost to a closed connection is still resent in both. (#1722)
- Hedged reads (`readHedgeAfterMs`) stalled once an owner had stopped answering: after 32 hedge legs were left running against it, the next read waited for the request timeout (30 s) for one of them instead of returning the replica's answer, and against an owner that was only slow the limit made hedging ineffective at moderate read rates (about 400 reads per second and up against an owner answering in a few hundred milliseconds). An owner that has 32 hedge legs unanswered after the hedge interval is now tried last, so reads go to its replica first; a miss still waits for the primary. The limit on hedge legs in flight, which waits for a read's remaining legs, is raised from 32 to 256 and now only applies when every owner of a key is slow. (#1390)
- The limit of 256 on the hedge legs a client leaves running was compared against every hedge leg in flight, including the legs of reads that had not yet been answered, so it measured read concurrency rather than accumulation: 400 concurrent `get()` calls against a slow primary all waited for it, and any workload with more than 256 reads in flight made every read with a slow loser wait for it. The limit now counts only the legs left running after their read returned. (#1449)
- The last owner a hedged read started was never counted as late, because the hedge timer was armed only while another owner remained to start. With replication 2 a node was therefore demoted only for the keys it is primary for. The timer is now waited out once more for the final leg. (#1450)
- `getMany` and `getManyAndTouch` replaced the wrong-node or connection-loss error with a `TypeError` when one of the values already resolved was not valid UTF-8: the partial values were decoded strictly all at once, so the first binary value threw out of the `catch` that was re-throwing `PartialWrongNodeError`, `PartialConnectionLostError` or `PartialServerTooOldError`, and the caller lost both the error and the other values. The partial values are now decoded one by one: a value that is not valid UTF-8 is left out of `partialValues` (`getManyBytes` still returns its bytes) and the original error is re-thrown with the rest, as the Python SDK does. (#1484)
- A redial that finished after a node-list refresh had removed the member failed the operation with a plain `NanocachedError` ("... left the cluster while reconnecting"), which the refresh-and-retry layer does not recognise, so even a never-written `incr`/`decr` or compare-and-set failed instead of refreshing and rerouting to the new primary. The error is now a `ConnectionLostError` marked as never sent, like the other failures to obtain a member's connection. (#1569)
- The reconnect-cooldown map was pruned only for the members removed in the same refresh, so a redial that was still in flight when a refresh removed its member (a black-holed address takes up to the connect timeout to fail) wrote its cooldown afterwards and nothing deleted it, one small entry per such address. Every refresh now drops the cooldowns of addresses that are no longer listed, as the Python and Go SDKs do. (#1547)
- With `compress: true`, a key and value exactly at the request size limit passed the check on the original value and were then refused with a `RangeError` for the one byte the compression marker adds, which the Go SDK accepts; and `setMany`/`setManyBytes` with such a value in a later sub-frame stored the earlier sub-frames before throwing, although the size check is meant to run before any I/O. The limit is now applied to the value before compression, as in Go, and the encoders allow the marker byte on top of it. (#1546)
- The hash ring broke a tie between two equal scores by comparing node names as UTF-16 code units, while the server and the other SDKs compare them as UTF-8 bytes; the two orders differ for a name with a supplementary-plane character against one in U+E000..U+FFFF, so on a score tie (two equal 64-bit scores, practically unreachable) the client could pick a different primary than the node. Names are now compared by their UTF-8 bytes. (#1544)
- A forced node-list refresh (after an operation failed against a dead or wrong node) opened a new discovery connection for every failed operation: while discovery still listed a dead node, a caller looping over keys routed to it opened one connection per failure, measured at about 765 per second until loopback ephemeral ports ran out (`stats().refreshFailures` in the thousands). A forced refresh now waits at least 200 ms after the previous refresh finished: a caller that fails inside that window reuses the refresh that just finished, and callers waiting on an older refresh share one follow-up that starts when the window has passed. (#1530)
- A node-list refresh closed the connections of the nodes discovery no longer listed before it dialed the newly listed ones, and swapped the ring only afterwards. An operation routed to a departed node during those dials (up to a connect timeout when a new node is slow) found its member still in the old ring with a closed connection, redialed the node and stored the new connection on that member, which the swap then dropped: nothing referenced it any more, so it stayed open until the server's 60-second idle timeout. The refresh now closes the departed members' connections after it has installed the new ring, so such an operation keeps using the connection it had, and a redial that finishes after the swap is closed by the operation that made it. (#1615)
- A request that was already running when `close()` destroyed its connection (and then needed a redial, for instance as the retry after the connection failure) dialed the node anyway: the redial path checked whether the client was closed only after the dial had finished, so the request spent up to a connect deadline (5 s) opening a socket it then closed before failing with `AlreadyClosedError`. A single-node, cluster-member or proxy redial now fails with `AlreadyClosedError` before opening any connection once the client is closed. (#1613)
- `Connection.close()` only destroyed the socket, and the connection counted as closed when the socket's `'close'` event arrived on a later tick. A request issued in between (an operation that still held the connection of a member a node-list refresh had just closed) found it open, wrote into the destroyed socket and failed with a `ConnectionLostError` marked as sent although the node had received nothing, so an `incr`, compare-and-set or expiring touch was not retried. `close()` now marks the connection closed at once, through the same path as every other fatal error, so such a request is rejected as never sent and rerouted; requests already written when `close()` runs are still rejected as sent. (#1614)
- `touchMany` and `getManyAndTouch` with a TTL of `0` in a cluster gave up on every chunk from the failed one onward when a connection was lost after a chunk's frame was written: the chunks that were never sent were counted as lost as well, so they were neither expired nor retried and the call threw for all of them (1,200 keys in three chunks, connection dropped on the second: two frames sent, 800 keys reported lost). Only the chunk whose frame was written is now lost, because only it may have been applied; the chunks after it go to the retry pass and are sent, as the Rust, Java and .NET SDKs do. (#1601)
- A listed address that answered as a discovery server or proxy instead of a node (an address another kind of server now answers on) failed `set`, `incr` and the other operations on the keys it owns with a plain `NanocachedError`, whether it was met when a node-list refresh dialed a newly listed node (the error is cached for the reconnect cooldown) or when a lost connection was redialed. The refresh-and-retry layer does not recognise that error, so nothing refreshed or rerouted until the 30-second staleness refresh, and a never-written `incr` or compare-and-set failed too; reads fell back to the next owner. Both cases are now a `ConnectionLostError` marked as never sent, like the other failures to reach a node, so the operation refreshes the node list and reroutes. (#1596)
- A listed address that did not complete the `A` handshake — it answered with something that is no handshake reply at all (an HTTP server's `HTTP/1.1 400 Bad Request`), or it accepted the connection and closed it without answering (a load balancer or port forward with no backend, a TLS-only service dropping a plaintext client) — failed with a plain `NanocachedError` ("unexpected response to A", "connection closed before the expected response arrived"), which the refresh-and-retry layer does not recognise: the error sat in the reconnect cooldown and `set`, `incr` and the other operations on the keys it owns failed, without a forced refresh or a reroute, until the 30 s staleness refresh. A redial, or a refresh's dial of a freshly listed node, that meets it now fails with a `ConnectionLostError` marked as never sent (the handshake runs before any frame of the request exists), like an address that answers as a non-node, so the operation refreshes and reroutes. The first `connect()` still rejects with the plain `NanocachedError`, and a protocol error on an established connection is unchanged. (#1669)
- A cluster-mode request that was in flight when `close()` ran waited for a discovery dial before failing as closed: `close()` rejected it as connection-lost, and the retry wrapper then forced a node-list refresh, which had no closed check and dialed discovery. With a discovery address that accepts the connection and never completes the handshake, `AlreadyClosedError` arrived 5 s after `close()`. The refresh now returns at once on a closed client, so the retry meets the closed check and fails immediately. (#1674)

## [0.6.2] - 2026-11-03

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.1] - 2026-11-02

### Fixed

- With `fireAndForgetReplicas`, a write whose primary failed (a refused
  connection, say) still waited for every background replica write to settle
  before reporting the failure, so one slow or hung replica delayed the error
  and the refresh-and-retry behind it by up to its request timeout (35 s
  measured against a stopped node). Only the synchronous legs are waited for
  now; a programming error that a background leg has already raised is still
  reported (#1240).
- A forced node-list refresh (made after a connection failure or a wrong-node
  answer) joined a refresh that was already in flight, even when that one had
  fetched its list from discovery before the failure. If a node died in
  between, the stale list still contained it, the retried operation failed
  against it again and the error reached the caller. A forced refresh now
  waits such a refresh out and is satisfied only by one that started after
  the failure; callers that arrived during the old refresh share a single
  follow-up refresh (#1227).
- A `close()` that ran in the few microtasks between a redial finishing and
  its connection being installed (single-node, cluster member or proxy
  target) closed only the connections installed at that moment, so the new
  connection stayed open with nothing left to close it, until the server's
  60-second idle timeout. The redial's result is now checked against the
  closed flag before it is installed: it is closed, and the interrupted call
  rejects with `AlreadyClosedError` (#1216).
- Any `Error` carrying a string `code` was treated as a lost connection, so
  `ERR_INVALID_ARG_TYPE` (what `Buffer.concat` throws when a JavaScript
  caller passes a non-Buffer value, e.g. `set(k, 123 as any)`) made the
  client force a discovery refresh and run the operation a second time; in
  proxy mode the refresh also replaced a healthy connection without closing
  the old one. Only `ConnectionLostError` and the errno codes of a dead or
  unreachable peer (`ECONNRESET`, `EPIPE`, `ECONNREFUSED`, `ETIMEDOUT`,
  `ENOTFOUND`, `EHOSTUNREACH`, `ENETUNREACH`, `ECONNABORTED`) count now
  (#1188).
- A response that arrived with no request pending (a server or proxy
  replying to something nobody asked) was parsed and silently discarded, and
  the connection kept being used. The Python and Go SDKs treat it as a
  desynced stream; this SDK now does too: the connection is poisoned with a
  `ConnectionLostError` at once and later requests redial (#1177).
- `connect()` with a seed address whose port is not a valid TCP port (`NaN`
  from an unset environment variable, a fraction, a number above 65535)
  rejected at once, as it should, but the dial timer had already been armed
  and stayed armed: five seconds later it fired, touched the socket binding
  that was never initialised and threw a `ReferenceError` out of a timer
  callback — an uncaught exception that ended the process after the caller
  had handled the rejection. The socket is now created before the timer is
  armed, so a synchronous dial failure leaves nothing behind (#1163).
- With `fireAndForgetReplicas`, a replica write that was still waiting for its
  connection when `set`, `delete`, `touch`, `getAndTouch`, `incr` or the
  compare-and-set calls resolved read the caller's `Uint8Array` key and value
  at that later point, so a caller that reused its buffers after the `await`
  stored the new bytes under another key on the replica (a `set` of `A..A`
  followed by overwriting the key buffer with `Z` wrote `Z` on the replica).
  The read-repair write-back to the primary had the same problem with the key
  and with the value the read returned. These background legs now work from
  copies made when they are started; the legs a call waits for still use the
  caller's buffers without copying (#1277).

## [0.6.0] - 2026-11-01

### Fixed

- A string with a lone surrogate (`"x\ud800"`) as a key, value or namespace
  was encoded by `Buffer.from` as U+FFFD, so two different keys could be one
  entry and a value or namespace came back rewritten. The call now rejects it
  with a `RangeError` before any I/O, as the Python, Java and .NET SDKs do.
  A `Uint8Array` is unaffected.
- The lone-surrogate check that every string key, value and namespace goes
  through used a lookaround regular expression, which took about 5 ms on a
  1 MiB string of emoji and 1.5 ms on CJK text, on the event loop for every
  `set` of such a value. It now uses the engine's `String.prototype.isWellFormed`
  (Node 22, the package's minimum, has it), about forty times faster, with the
  same result.

### Changed

- The SDK is built and type-checked with TypeScript 7 (`typescript` is a
  development dependency only). The emitted `.d.ts` files are byte-for-byte
  identical to the TypeScript 5.9 output, so nothing changes for consumers.
  `tsconfig.json` now names `node` in `types`, which TypeScript 7 no longer
  includes implicitly.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Fixed

- A `ttlSeconds` `0` touch (`touch`, `getAndTouch`, `touchMany`,
  `getManyAndTouch`) no longer sends the other owners the plain touch before
  the primary has answered. A primary that could not be reached, or that
  answered `W` from a stale ring, is rerouted to the surviving replica, which
  had already expired its copy and answered `N`: `getAndTouch` and
  `getManyAndTouch` returned a miss for a key that existed (the value was
  consumed and never returned) and `touch` and `touchMany` reported `false`.
  Now the primary legs go first (both passes of a batch), and the replicas
  get one plain touch afterwards for every key whose primary answered, `N`
  included; a key whose primary failed or answered `W` gets no replica leg.
  These replica legs run after the primary's answer, outside the pipelined-
  order guarantee, like the existing retry paths. A live or removed TTL
  keeps the concurrent fan-out.
- `touch`, `getAndTouch`, `touchMany` and `getManyAndTouch` throw
  `ServerTooOldError` only for the node's `En`. The proxy answers a bare
  `E` (or `E <tag>`) when a touch's outcome is unknown, for example a
  backend failure after the frame was written with `ttlSeconds` `0`; that is
  now a `ConnectionLostError` with `requestWasSent` `true`, like a fatal `E`
  to any other command, and an expiring touch is not sent again.
- In a cluster, `getManyAndTouch` no longer discards the hits other
  primaries returned when one primary answers `En` to `y`. It throws
  `PartialServerTooOldError`, a `ServerTooOldError` subclass, with them in
  `.partialValues`; with `ttlSeconds` `0` they were consumed on the nodes
  and could not be read again. `touchMany` still throws the plain error.

### Added

- `touch(key, ttlSeconds)` replaces an entry's TTL in place and resolves
  whether the key existed; `getAndTouch(key, ttlSeconds)` and
  `getAndTouchBytes` read the value and replace the TTL in one step. All
  three are on `NanocachedNamespace` too. `ttlSeconds` has no default:
  `null` removes the TTL and `0` expires the entry at once (the opposite of
  `set`, where `0` means no expiry); omitting it throws a `RangeError`. They
  are idempotent, so unlike `incr` and the compare-and-set family a lost
  reply is retried; they go to every owner (`getAndTouch` asks only the
  primary for the value). Against a node that predates the command they
  throw the new `ServerTooOldError`. Needs a server release that includes
  the `t` command.
- `touchMany(keys, ttlSeconds)` and `getManyAndTouch(keys, ttlSeconds)`
  (with `getManyAndTouchBytes`, and all three on `NanocachedNamespace`) are
  `touch`/`getAndTouch` for a list of keys, in one round trip per involved
  node. `touchMany` resolves a map of key to whether it existed;
  `getManyAndTouch` resolves the hits, as `getMany` does. One TTL for the
  whole batch, with the meaning and no default of `touch`. Every owner is
  sent the batch; only a key's primary is asked for the value, so a node that
  is primary for some keys and a replica for others receives two frames.
  Failures follow `setMany`/`getMany`: `WrongNodeError` from `touchMany` and
  `PartialWrongNodeError`/`PartialConnectionLostError` from
  `getManyAndTouch`. Needs a server release that includes the `y` command;
  against a node that has `t` but not `y` they throw `ServerTooOldError`,
  which now has a `command` property (`"t"` or `"y"`).

### Changed

- The minimum supported Node.js is 22 (`engines.node` is `>=22`, was
  `>=20`). Node 20 reached end of life on 2026-04-30 and the 20 line has no
  release carrying the root-certificate update made after the eMudhra
  intermediate CA key compromise. The test suite now runs on Node 22, 24
  and the current LTS.
- `set` and the compare-and-set writes no longer copy a `Uint8Array` or
  `Buffer` value when they are called: a write that waits behind a slow or
  stalled peer holds a reference to the caller's buffer instead of a second
  copy of it (256 pending sets of one 512 KiB buffer held 130 MiB; they now
  hold about 3 MiB, and the container's peak against a node that never
  reads fell from 155 to 27 MiB). The bytes are read when the request is
  written, which can be after the call returns, so leave a buffer alone until
  the promise settles (the Go, Java, .NET and Rust SDKs do not copy it
  either). A string is still encoded when the call is made, and
  `setMany`/`setManyBytes` still take their snapshot up front. (#853)

## [0.4.8] - 2026-10-21

### Fixed

- `setMany`/`setManyBytes` report a key as stored when the owner that
  acknowledged it as a replica became its primary between the two
  passes (the old primary answered `W` and left the roster): the key
  sits on its primary, but the earlier acknowledgement was recorded as
  a replica's and the key was missing from
  `PartialConnectionLostError`'s stored keys.
- A connection reset or broken pipe while the server answers the
  handshake throws `ConnectionLostError` (`requestWasSent` `false`, the
  system error as `cause`), as a failed dial does. It escaped as the
  raw `ECONNRESET`/`EPIPE` system error once the legacy-server
  fallbacks were spent, the one connect failure
  `error instanceof NanocachedError` did not catch.
- A dial that fails — `ECONNREFUSED`, `ENOTFOUND`, a reset during the
  handshake — throws `ConnectionLostError` (`requestWasSent` `false`,
  the Node system error as `cause`) instead of the raw system error, so
  `error instanceof NanocachedError` catches it, from `connect()` and
  from the redial every operation makes after its node died (`incr`
  already wrapped its own). A node at its connection limit, which
  answers `B` and closes, is reported as busy instead of as a connection
  closed before the expected response.

- `setMany` stores an entry whose key is `"__proto__"` instead of
  silently dropping it: the string-to-bytes conversion collected the
  batch on a plain object, where assigning that key sets the prototype.
  `set` and `setManyBytes` were unaffected. Callers building a batch
  themselves need a prototype-less object (`Object.create(null)`) for
  that key, since an object literal drops it before the SDK sees it
  (#730).

- `setMany`/`setManyBytes` in cluster mode throw
  `PartialConnectionLostError` (with the keys whose primary did store
  them in `partialValues`) when a key's primary could not be reached at
  all on both passes, instead of `WrongNodeError`, which is now reserved
  for a primary that actually answered `W`. A caller that reacted to
  `WrongNodeError` by refreshing and retrying did so for a dead node, and
  the message claimed the node had answered (#722).
- A namespace is hashed once per batch rather than once per key:
  `getMany`/`setMany` under a 900 KB namespace took 8.8 s for 400 keys
  and blocked the event loop for the whole call.
- The pending-request queue is drained from a head index instead of
  `Array.shift()`, which is O(n): 200,000 concurrent requests on one
  connection spent 52 s in `shift` alone.
- A reply is received into one buffer sized from its header, filled in
  place, instead of one `Buffer` object per `data` event held until the
  frame completes: a peer trickling a 2 MiB reply one byte at a time held
  the client at about 450 MiB (a 64 MiB batch reply at 2.4 GB). The
  buffer is released once a large frame has been parsed.
- Socket writes respect backpressure: a request waits for the socket's
  `drain` before its frame is written (in call order, so wire order is
  unchanged), so a burst of requests to a stalled node no longer sits in
  the stream's buffer in full (600 queued 900 KiB sets held 1.1 GB).
- An idle client no longer keeps the Node process alive: a connection's
  socket is `unref`'d while no request is pending and `ref`'d while one
  is, so a script that never calls `close()` exits once its last request
  has been answered, as with the other SDKs.
- `getMany`/`getManyBytes` read a repeated key once, so a list of many
  copies of one key costs one key's worth of request and reply instead
  of one `m` frame per 400 copies and one retained reply per frame.
- `setMany` in cluster mode retries only the legs that failed. A key
  whose primary leg failed used to be re-sent to every owner after the
  refresh, including the replica that had already acknowledged it.

## [0.4.7] - 2026-10-19

### Fixed

- `getMany`/`getManyBytes` in cluster mode now read a key from its next
  owner when its primary cannot be reached at the connection level, the
  same walk a single `get` already did (#623, the TypeScript part of
  #616). Before, the batch sent every key to its primary only, retried the
  same primary once after a refresh, and then threw `PartialWrongNodeError`
  for keys that nothing had answered `W` for — seen in the field as a
  client that could not verify one node's rotated TLS certificate failing a
  bulk read although the other owner held every key. Keys whose every
  owner is unreachable now throw `PartialConnectionLostError` (or the bare
  connection error when nothing resolved) instead of a wrong-node error.

## [0.4.6] - 2026-10-17

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.5] - 2026-10-15

### Fixed

- `close()` no longer hangs when a node reset its connection between the
  identify handshake and the end of the dial round (#574). A `Connection`
  is built only once the round's slowest dial is done, so a socket reset
  in between had already emitted its `close` event; the connection then
  waited for that event forever and `close()` with it. Such a connection
  is now closed on construction, and the per-target open-connection guard
  no longer counts it, so a later single-address `connect()` to the same
  address is not told a `close()` was forgotten. The same guard was what
  made the client test suite flaky: its tests did not await `close()`, and
  an ephemeral port reused by the next test's mock node tripped it.
- A peer reset on a node socket that had finished identify but was still
  waiting on slower sibling dials in the same bootstrap or refresh round
  was an uncaught `ECONNRESET` that crashed the process; identified
  sockets now always carry an `error` listener.
- A malformed roster address (no port, port above 65535) now counts as one
  unreachable node during `connect()` and node-list refresh, instead of
  aborting the round and leaking the sockets its sibling dials had opened.
- A large reply no longer costs quadratic CPU while it arrives. Every
  fragment used to re-concatenate (and re-parse) everything received so
  far, so a 64 MiB multi-get reply in 64 KiB fragments held the event loop
  for about 3 s, and a 65536-node roster about 0.9 s. The connection now
  waits until the frame's declared length is buffered and concatenates once,
  and the discovery reader parses each roster entry once and drops it.
  Wire behavior is unchanged.
- Routing a key no longer scores every node with BigInt arithmetic and then
  sorts them all: `HashRing.owners` keeps only the best `replicas`
  candidates, like the Go, Rust, Java and .NET SDKs, and does the 64-bit
  scoring on 32-bit halves. A lookup takes about 3 us at 100 nodes (was
  22 us) and 31 us at 1000 nodes (was 278 us). The owner order, ties
  included, is unchanged.
- `connect()` and node-list refresh no longer dial a whole roster at once.
  A discovery server can list up to 65536 nodes, which opened that many
  sockets in a single tick; at most 64 dials are now in flight at a time.
  Outcomes (which nodes are installed, which count as unreachable) are
  unchanged.

## [0.4.4] - 2026-09-09

No changes. Version aligned with the rest of the project: from 0.4.4 on,
every release ships the server, the six SDKs and the seven framework
adapters at one version, whether or not a component changed.

## [0.4.2] - 2026-09-07

### Fixed

- **Breaking:** `connect()` now rejects `readHedgeAfterMs` combined with `viaProxy: true`
  and `ca` combined with `tls` unset or `false`, both previously accepted
  and silently inert. The error is a `NanocachedError` (issue #488).
- `incr`/`decr` no longer poison the connection when the key's remaining
  TTL in the reply is larger than `Number.MAX_SAFE_INTEGER`. A key written
  by another SDK with such a TTL made the reply parser throw `invalid ttl
  in response`, which tore down the shared connection and every request
  pipelined on it. The reply's TTL is now accepted over the wire's full
  unsigned 64-bit range (imprecise past 2^53) and clamped to
  `Number.MAX_SAFE_INTEGER` when forwarded to replicas (issue #501).

## [0.4.1] - 2026-09-05

### Fixed

- `close()` now resolves only after the sockets' `close` events have
  fired. Before, `await client.close()` followed by `connect()` to the same
  address could log a false "was close() forgotten?" warning, because the
  per-target open-connection guard had not been released yet. The warning
  still fires when `close()` is genuinely not awaited (issue #478).
- README only: the read-repair write-back is no longer described as
  uncapped and undrained (it shares the fire-and-forget replica budget and
  `close()` drains it).

## [0.4.0] - 2026-09-05

### Added

- Namespaces (issue #105): `client.namespace(ns)` returns a
  `NanocachedNamespace` handle scoped to `ns` (a `string` or `Uint8Array`,
  opaque bytes). The same key name under two namespaces, or under none, is
  an independent entry. The handle has the same operations as the client
  and shares its connections and routing. `namespace("")` is equivalent to
  the client itself, and the namespace-less API is unchanged. Namespaced
  requests use new wire frames, so every node in a cluster must be
  upgraded before clients use namespaces; the default namespace still sends
  the legacy frames, so existing placement and old servers are unaffected.
- Namespace clear and flush (issue #106): `handle.clear()` drops one
  namespace and `client.clearAll()` drops every namespace, the default one
  included. Both fan out to every node and resolve only once every node has
  acknowledged. If any node fails, the node list is refreshed once and the
  whole fan-out is retried; a node that still fails raises a
  `NanocachedError` naming it. Both are idempotent, so retrying is safe.
- SDK proxy mode (issue #122): `viaProxy: true` connects through a
  `nanocached-proxy` tier. `addresses` must still name discovery server(s),
  which now also serve the proxy roster. The client picks one proxy at
  random (spreading a fleet across the tier), fails over through the rest,
  and then runs in single-connection mode: no ring and no per-node
  connections. After a connection loss it redials the same proxy first and
  only then re-fetches the roster. Pointing it at a cache node address
  fails `connect()` fast. Off by default.
- Retryable-error status `R` (issue #125): every connection now declares
  that it understands a transient-failure reply, falling back transparently
  to the older handshakes against servers that do not. A request answered
  `R` (today only `nanocached-proxy` sends it) is retried on the same
  connection up to twice more, 50 ms then 100 ms apart. If the third
  attempt is still answered `R`, the operation rejects with the new
  `RetryableError`; the connection is never closed over it. Every `R`
  received is counted in the new `stats().transientRetries`.
- `incr(key, delta = 1)` and `decr(key, delta = 1)` (issue #129), also on
  namespace handles. They atomically add to an integer counter and resolve
  the new value, or `null` for a missing or expired key. A non-integer
  stored value, or a `delta` that would overflow, rejects with the new
  `NotNumericError`. In a cluster only the primary owner runs the
  increment; replicas receive its exact result as an ordinary `set`. A
  counter result past `Number.MAX_SAFE_INTEGER` rejects with the new
  `CounterOutOfRangeError` (the increment itself still happened), and an
  unsafe `delta` rejects with `RangeError` before any I/O. A client built
  with `compress: true` rejects `incr`/`decr` up front with the new
  `CompressionIncompatibleError` (issue #321). A counter is as volatile as
  any `set` value: eviction and expiry reclaim it.
- Compare-and-set (issue #141): `getWithToken(key)` resolves `{ value,
  token }` (or `null`), where `token` is a digest of the value's exact
  stored bytes. `putIfAbsent`, `replaceIfPresent`, `replace(key, token,
  newValue, ttlSeconds)` and `deleteIfMatches(key, token)` resolve `true`
  when applied and `false` on a condition mismatch, never throwing for the
  mismatch. `contentDigest` is exported. Only the primary owner evaluates
  the condition, and replicas receive the resulting state. This is not a
  distributed lock, because LRU eviction can reclaim a key.
- Batched get and set (issue #151): `getMany`/`getManyBytes` resolve a
  `Map` of the hits (misses are absent), and `setMany`/`setManyBytes` take a
  record and one shared TTL. Keys are `string`s, and the methods are also
  on namespace handles. One round trip per owner, with transparent
  chunking above `MAX_BATCH_KEYS` (now exported, 400) and by cumulative
  frame bytes so a chunk never exceeds the server's request cap. Hedged
  reads and read repair do not apply to batches. Each key's outcome is
  independent: if keys are still routed to the wrong node after one
  refresh-and-retry, `getMany`/`getManyBytes` throw `PartialWrongNodeError`
  (a `WrongNodeError` subclass whose `partialValues` holds every key that
  resolved), and `setMany`/`setManyBytes` throw a plain `WrongNodeError`.
  If the connection dies on a later chunk after an earlier one succeeded,
  the new `PartialConnectionLostError` (a `ConnectionLostError` subclass)
  carries `partialValues`: a `Map` for gets, or the `string[]` of keys
  already stored for sets. A reply is bounded to 64 MiB in total and, on
  a compress-enabled client, to 256 MiB decompressed across the batch.
- `ConnectionLostError` gained a `requestWasSent` property (default
  `true`), `false` only when the SDK can prove the request never reached
  the wire.

### Changed

- `incr`/`decr`, the compare-and-set operations and `deleteIfMatches` are
  no longer replayed after a lost reply (issue #225). They are retried only
  after a `WrongNodeError` (the node declined the request) or when the
  request provably never reached the primary. If the primary may have
  applied it and only the reply was lost, the call rejects with
  `ConnectionLostError`
  (`requestWasSent: true`), because replaying would double-apply an
  increment or misreport a successful compare-and-set as a mismatch.
  `get`/`set`/`delete`, `clear` and the batch operations are still retried
  as before.
- A node-list refresh that finds a newly listed node unreachable now keeps
  it in the ring without a connection, with its reconnect cooldown armed,
  like `connect()` does, instead of dropping it. Before, this client's
  primary and replica choice for keys near that node disagreed with every
  peer that did reach it until the next refresh. The failure stays silent
  and is counted in `stats().refreshFailures`.
- Newly listed nodes in a refresh are now dialed concurrently, so a
  scale-out of N slow nodes no longer stalls waiting requests for N
  connect timeouts.

### Fixed

- `ttlSeconds` above `Number.MAX_SAFE_INTEGER` (for example `1e21`) is
  now rejected synchronously with `RangeError` by `set`, the
  compare-and-set writes and `setMany`/`setManyBytes`, before any I/O.
  Before, it serialized as `1e+21`, which the server cannot parse. It
  answers with no reply and closes the connection, taking every pipelined
  request down with it.
- Wire integers (lengths, counts, TTLs, tags, discovery node counts and
  replication factors, ports) are now parsed digits-only. A leading `+`,
  an exponent or a digit string past the safe-integer range is treated as
  a protocol violation instead of being accepted through `Number()`
  (issues #462 and #233).
- Duplicate node names in a discovery roster are now deduplicated (first
  occurrence wins) during connect and refresh. A repeated name used to be
  dialed twice and could weigh double in rendezvous scoring (issue #461).
- Hedged reads (issue #276): the losing legs left running in the
  background are now capped at 32 per client. Past the cap a read awaits its
  own losers instead of detaching them, so a persistently slow owner can no
  longer make that set grow without bound.
- A `close()` racing a hedged read can no longer leave a hedge leg dialing
  a connection that teardown is already closing, which surfaced as a
  spurious mid-request error (issue #91).
- Reconnect-cooldown entries for addresses that left the cluster are now
  purged on refresh (issue #96), and in proxy mode when the client swaps
  to another proxy (issue #296). A long-lived client behind churning
  addresses used to leak one entry per departed address.
- Every connected socket now sets `TCP_NODELAY` (issue #301), as the other
  SDKs, the server and the proxy already did. Before, small request and
  response frames could wait on Nagle's algorithm.
- A genuine bug (a non-network error) in a fire-and-forget replica leg is
  no longer swallowed when the primary write fails: the real error now
  surfaces, as documented (issues #188 and #233).
- A response that fails to parse, or a frame that grows past the size cap
  without completing, now marks the connection closed immediately. Before,
  another request could be written into the already-dead connection
  before the socket's `close` event arrived (issue #187).
- The discovery and handshake read path no longer re-copies its buffer on
  every chunk (quadratic in the response size), and multi-get/set header
  length caps can no longer be bypassed by a complete header arriving in
  one chunk (issue #423).

## [0.3.0] - 2026-08-22

Aligned release of the server and all six SDKs. Server-side, this
release fixes the cluster data-loss and availability bugs found in the
v0.2.0 end-to-end run (issues #61–#63, #66) and changes the discovery
heartbeat acknowledgment so nodes learn of evictions: upgrade nodes
before discovery servers.

### Added

- Hedged reads: `readHedgeAfterMs` sends a read to the next owner as well
  once the primary has been silent for that many milliseconds (and the
  owner after it once another interval passes), taking the first answer:
  a hit from any owner, or a miss once every owner has answered or
  failed. A replica's miss is only provisional (the primary's answer still
  decides), and a `WrongNodeError` propagates as in the plain read path.
  Off by default (`undefined`); needs `replication >= 2`; a non-positive
  value is rejected at `connect()`. The losing leg is not cancelled: it
  runs to completion detached and `close()` drains it (issue #64).

### Changed

- `DiscoveryBusyError`'s message no longer claims the replica is "warming
  up after a restart": `B` is also what a replica whose replication factor
  disagrees with the cluster's answers (issue #68).

### Fixed

- `connect()` no longer fails just because one of the nodes discovery
  lists cannot be reached yet, typically one that just died and has not
  yet been evicted from discovery's liveness window. Every listed node is
  now dialed concurrently, and an unreachable one is installed as a member
  without a connection and with its reconnect cooldown armed, so requests
  for its keys fail over per request. Only a cluster with no reachable
  node at all still fails `connect()`, with the last dial error
  (issue #67).

## [0.2.0] - 2026-08-22

First aligned release of the server and all six SDKs at one version.
0.1.x were pipeline-validation releases; as a pre-1.0 line, behavior
changes ship without a deprecation cycle and are listed below.

### Added

- `NanocachedError` is now the common base class of every error the SDK
  raises (issue #44): `AlreadyClosedError`, `WrongNodeError`,
  `ConnectionLostError`, `DecompressionError` and `DiscoveryBusyError`
  extend it, and authentication, protocol and discovery-response failures
  that used to be plain `Error`s now throw it. Node socket errors such as
  `ECONNREFUSED` still surface unchanged.
- `AuthenticationError` (a `NanocachedError`) is thrown when the server
  rejects the handshake secret, whether none was supplied for a secured
  server or the secret was wrong. It lets callers tell a non-transient
  credentials problem from a protocol violation without matching on the
  message.
- `client.stats()` returns `{ replicaWriteFailures, readRepairFailures,
  refreshFailures }`, monotonic counters for the failures the SDK swallows
  by design. Only a failed repair write-back counts in
  `readRepairFailures`; a failed owner probe is silent.
- `reconnectCooldownMs` option (default 1000): an address whose redial
  just failed is treated as still down for that long, and requests routed
  to it fail immediately with the original dial error instead of each
  paying another connect timeout.
- Echoed response tags (issue #35): the handshake negotiates a per-request
  tag that the server echoes on every response, so a desynced stream is
  detected and the connection closed before a misaligned frame is
  delivered to a caller. Against a pre-tag server the client falls back
  transparently to the untagged protocol after one redial.
- A 30-second progress-based in-flight request timeout (issue #42): the
  deadline is armed when the pending queue goes non-empty and re-armed on
  each response, so a half-open server (TCP alive, silent after the
  handshake) can no longer hang requests, and everything pipelined behind
  them, indefinitely. An idle connection is never closed by it.

### Changed

- `close()` now returns `Promise<void>` and resolves only after every
  in-flight fire-and-forget replica write and read-repair write-back has
  finished and the connections are torn down (issue #47). Callers that
  ignore the result still compile, but must `await` it to get the drain
  guarantee, as a process that closes and exits no longer drops replica
  writes that were still being sent.
- Read repair now writes the repaired value with a 60-second TTL instead
  of none, so a repaired key can no longer resurrect already-expired data
  permanently. It also no longer re-probes the primary on a clean miss.
  Its write-backs are bounded and drained by `close()`.
- Empty keys and requests over the server's request size cap are now
  rejected client-side with `RangeError` before any I/O. The server
  silently closes the connection on both, which took every request
  pipelined on it down. A `set` is also checked against the size cap
  before compression, as in the other SDKs, rather than after.
- The keep-alive ping key is now the reserved `\0nanocached-keepalive`
  instead of the single byte `\0`, which is a valid application key whose
  LRU recency every ping silently refreshed.

### Fixed

- Failures that are bugs rather than network conditions (`TypeError`,
  `RangeError` and similar thrown from a replica leg, a read-repair
  write-back or a refresh) now propagate instead of being swallowed like a
  dead replica. This also fixes an unhandled-rejection crash on replica
  legs, and a replica leg error no longer replaces an already-successful
  primary result.
- A socket write error now closes the whole connection and rejects every
  pending request, instead of leaving a broken socket routable. An
  unsolicited `B` (connection-limit) frame closes the connection
  immediately, and `B` during a node handshake is a `ConnectionLostError`
  so the retry layer handles it.
- Receive buffers are bounded against a malicious server: header
  searches and total frame accumulation are capped (the cap includes the
  echoed tag, so a legal near-maximum value frame is not mistaken for a
  desync), a discovery node list is capped at 65536 nodes and 16 MiB
  total, and chunked accumulation replaces per-chunk `Buffer.concat`.
- Discovery-supplied ports are validated as 0-65535 and a bad one is a
  swallowable `NanocachedError`, restoring the "a refresh never throws to
  the caller" contract (it used to escape as a `RangeError`).
- Discovery now shares one deadline per seed address instead of two
  independent timers, and an empty node list counts as a refresh failure.
- Unterminated untagged fixed-size responses are checked for their trailing
  newline and close the connection if it is missing.

## [0.1.2] - 2026-08-20

0.1.x were pipeline-validation releases: 0.1.1 failed to publish, and
0.1.2 is the first release published by CI.

[Unreleased]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.8.0...HEAD
[0.8.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.7.0...sdk/typescript/v0.8.0
[0.7.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.6.2...sdk/typescript/v0.7.0
[0.6.2]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.6.1...sdk/typescript/v0.6.2
[0.6.1]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.6.0...sdk/typescript/v0.6.1
[0.6.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.5.1...sdk/typescript/v0.6.0
[0.5.1]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.5.0...sdk/typescript/v0.5.1
[0.5.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.8...sdk/typescript/v0.5.0
[0.4.8]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.7...sdk/typescript/v0.4.8
[0.4.7]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.6...sdk/typescript/v0.4.7
[0.4.6]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.5...sdk/typescript/v0.4.6
[0.4.5]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.4...sdk/typescript/v0.4.5
[0.4.4]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.2...sdk/typescript/v0.4.4
[0.4.2]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.1...sdk/typescript/v0.4.2
[0.4.1]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.4.0...sdk/typescript/v0.4.1
[0.4.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.3.0...sdk/typescript/v0.4.0
[0.3.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.2.0...sdk/typescript/v0.3.0
[0.2.0]: https://github.com/nanocached/nanocached/compare/sdk/typescript/v0.1.2...sdk/typescript/v0.2.0
[0.1.2]: https://github.com/nanocached/nanocached/releases/tag/sdk/typescript/v0.1.2
