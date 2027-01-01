# Changelog

All notable changes to the Go SDK are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow the `sdk/go/vX.Y.Z` tags.

From 0.4.4 on, every minor or major release ships the server, the six SDKs and
the seven framework adapters at one version, whether or not a component
changed; a patch release may ship only some of them, an SDK always together
with its language's adapters. There is no `sdk/go/v0.4.3` tag because 0.4.3
was a server-only release.

## [Unreleased]

## [0.8.0] - 2027-01-01

### Changed

- With `Compress`, compressor and decompressor state is reused between values instead of being allocated for each one: about 1 MB per value compressed and 40 KB per value decompressed. The stored bytes are the same. (#2527)
- The 30-second staleness refresh of the node list runs in the background: the operation that finds the list stale starts it and goes on with the list it has, instead of waiting for discovery. After a long idle period the first operations are therefore routed by the old list; a node that no longer owns the key answers `W`, which refreshes and retries as before. `Clear` and `ClearAll` still wait for the refresh, as do the operations that cannot be sent twice (`Incr`/`Decr`, the compare-and-set calls and a touch with TTL 0). (#2518)
- A replica leg of a write that a node answered `W` (it no longer owns the key by its own view of the membership) was only counted in `ReplicaWriteFailures`, so an owner the current node list names could be left without the write until the next one. Before the call returns, the client now forces a node-list refresh and sends the same write to every owner of the refreshed list it has not sent it to yet: `Set`, `Delete`, `Touch`, the replicated result of `Incr`/`Decr` and of the CAS methods, and each key of `SetMany` and `TouchMany`/`GetManyAndTouch`, per added owner in batched frames (with `FireAndForgetReplicas`, in the detached leg, which still waits for the primary's answer, or for the batch's passes, before it sends anything). The owners already sent to are shared by every leg of the call, so two refusing replicas do not both send to the same owner. When the primary failed too, no follow-up is sent: the call is retried over the refreshed list, which reaches those owners itself. One round; a follow-up that fails is counted in `ReplicaWriteFailures` and never fails the call. No API change. (#2308)

### Fixed

- `Incr`/`Decr`, the compare-and-set calls (`PutIfAbsent`, `ReplaceIfPresent`, `Replace`, `DeleteIfMatches`) and a touch with TTL 0 failed with `ErrConnectionLost` (outcome unknown) during a graceful scale-in or rolling restart: a node-list refresh closed the connection of a node that had left the list at once, also while such a request was waiting on it for the `W` the leaving node was about to answer, and a request of this kind is not sent twice. The refresh now fails only the requests in flight that can be sent again (they are routed by the new list, as before) and keeps the connection open until the last request that cannot has its reply, so its `W` is read and the call runs on the new owner. Any other answer from the node that left still ends the call with `ErrConnectionLost`, as before: the new list's owners would not hold what that node applied. No new request is sent on that connection, `Close` still closes it at once, and a node that never answers ends the call with the request timeout (30 seconds without a reply on the connection) instead of at the refresh. While such a request keeps the connection open, a request whose frame is still being written to a node that has stopped reading, and the ones queued behind it, wait until the request timeout ends the connection. (#2711)
- A single-key write (`Set`, `Delete`, `Incr`, `Touch`, `PutIfAbsent`) failed with `ErrDiscoveryBusy` on every call when the key's primary had left the cluster and its address was now used by a discovery server that answers `L` with `B` (warming up, or a replication factor that disagrees with the cluster's). No refresh was forced, so this lasted until the next staleness refresh although discovery already listed the new owner. The address now counts as no longer a cache node, as it already did for any other discovery server: the write refreshes the node list and is routed again, and a write that still meets the address returns `ErrConnectionLost`. `Connect` still returns `ErrDiscoveryBusy` when such an address is the only node listed. (#2712)
- With `Compress`, only three compressed values were decompressed at once per client, not the documented four: the budget was a flat 256 MiB, and each decompression reserves 64 MiB + 1 byte (the byte that tells a value of exactly the cap from a decompression bomb), so a fourth concurrent compressed read waited for another to finish. The budget is now 4 × (64 MiB + 1 byte). (#2621)
- `SetMany`/`SetManyBytes`, when a key's primary could not be reached, could wrap a replica's failure as the reason, so `errors.Is` matched an error the primary never gave. They now wrap the primary's. (#2532)
- When a node left the node list and returned while a redial to it was still running, a second connection to it was opened, and the redial that finished last replaced the live connection without closing it. `Close()` never saw the replaced one, which stayed open until the node's 60-second idle timeout. The connection already installed is now kept and the extra one is closed. (#2517)
- With `FireAndForgetReplicas`, the background replica legs of two writes to one key could reach the replica in reverse, even when the caller waited for the first write before starting the second. The replica then kept the older value, or no value when a delete was followed by a set, until the key's next write or its TTL, and `Stats()` showed nothing. A leg now leaves out every key that a later write, delete, expiring touch or clear has already been sent to that replica for. A call never waits for another's background leg. (#2551)
- With `FireAndForgetReplicas`, the background follow-up of a replica leg answered `W` could overwrite a newer write. It checked only which owners its own call had been sent to, so when a refresh made a new node the key's primary and the caller's next write had already been acknowledged by that node, the follow-up then sent it the older value (or the older delete, expiring touch or counter), which reads returned until the next write or the TTL. A follow-up now leaves out every key a later call has written, deleted, expired or cleared, and waits, in the background, for a later call that has not been answered yet. A call never waits for the follow-up of another. (#2516)
- `GetMany` could report a key as missing although its primary held it: when a node-list refresh dropped the owner a leg had failed on, the position of that owner was applied to the new owner list and the new primary was skipped. The owners already tried are now remembered by name. (#2516)
- `Touch` and `GetAndTouch` with `ttlSeconds == 0`, and `Delete`, whose primary's reply was lost because a refresh dropped that node, sent the write to every current owner except the new primary, which kept serving the expired or deleted value. The node that lost the reply is now skipped by name. Read repair skips the node that answered the miss by name too, so it no longer passes over a node that became the primary during the read. (#2516)
- With several discovery addresses, one that accepts connections and does not answer (or drops packets) stalled every operation for 5 seconds at each staleness refresh. The refresh no longer holds operations, and it (like a forced refresh, and the failover to another proxy in proxy mode) starts from the address that answered last. (#2518)
- A batched `SetMany`/`TouchMany` follows up a key a replica refused (or whose replica the refresh dropped) only when that key's primary answered it: stored it, for a set; touched it or reported it missing, for a touch, or (an expiring touch only) lost the reply after the frame was written. This covers the awaited follow-up, which runs on the error path too, and the fire-and-forget legs. Before, a key whose primary refused it on both passes, or answered `En` to a touch, was followed up as well, and after a further list change the key could reach the new owner after the call had already reported it as not written. (#2343)
- A replica leg in flight to a node that had just left the cluster could fail with a lost connection instead of that node's `W`: the node-list refresh that drops a departed member closes its connection, failing the requests waiting on it. Such a failure was only counted in `ReplicaWriteFailures`, so the owner that took the departed node's place never got the write (a delete issued about 0.1 s after a decommissioning node left reached only the other owner, and the deleted key was served again from the copy the node had handed off). A replica leg that fails with a connection error on a member the current list no longer names is now followed up like one answered `W`, for every write the `W` follow-up covers. A leg whose member is still listed (a dead node discovery has not dropped yet) is not. (#2332)
- With `FireAndForgetReplicas`, `Close()` could take the primary's whole request timeout (30 s) when a replica leg of a call still in flight had answered `W` (or failed on a node the list had dropped) before the primary answered: the detached leg waited for the primary's answer to decide whether to follow up, and `Close()` drains the detached legs before it closes the connections that would fail that primary. A detached follow-up still waiting for its primary (or for a batch's passes) now stops when `Close()` starts and sends nothing. (#2342)
- With `ReadRepair`, a background repair could replace a newer value with the replica's old one: a `Set` the primary acknowledged after the repair had rechecked it was overwritten, and the primary served the old value for up to 60 seconds. The repair is now sent as a put-if-absent, so a primary that holds the key again keeps its value; that is not counted as a failed repair. A node that is no longer the key's primary refuses the repair, which counts as a failed repair and refreshes the node list. (#2601)
- A request to a node that had stopped reading could take two request timeouts (60 s by default) instead of one: when the timeout closed the connection under a write that was still blocked, the write's failure was taken for a dead connection, and the request was sent again to the same node. It now fails as timed out and is not sent again on a new connection. In a cluster, the one retry after a node-list refresh still applies. (#2607)
- With `FireAndForgetReplicas`, a write that failed after a node-list refresh had made another node the key's primary (a `Delete` whose reply the old primary lost and whose retry could not connect to the new one, for example) was recorded as sent to the new primary although nothing had been. A background replica leg of an earlier write still pending for that node was then left out, without counting in `Stats().ReplicaWriteFailures`, and the node kept what it held before both writes. A node is now recorded only when a frame is written to it, when an increment or compare-and-set succeeds on it, or when the reply to one sent to it is lost. (#2633)
- With `ViaProxy`, a request that was failing over to another proxy when `Close()` ran went on to dial the remaining proxies of the roster, so with proxies that accept connections and do not answer its caller stayed blocked for 5 seconds per proxy after `Close()` had returned, and then got `ErrConnectionLost`. It now stops after the dial in flight and returns `ErrClosed`. (#2675)
- `GetManyAndTouch`/`GetManyAndTouchBytes` with `ttlSeconds == 0` on a client with `Config.Compress` lost values that would have fitted: once one value took the response past its 256 MiB of decompressed values, every later value was left out too, although the touch had already expired it on the server. Now only a value that does not fit in what is left of the 256 MiB is left out, and the later ones that fit are returned. To keep the work bounded, the call stops decompressing once it has decompressed 512 MiB, counting the values it left out and what a failed decompression produced; the values after that point are still left out. Before, a value that failed to decompress counted towards neither limit and the call went on decompressing every value. A call with another TTL still returns `ErrDecompression`, and `GetMany` is unchanged. (#2687)
- `Config` hides `AuthSecret` when it is formatted as text, but `json.Marshal` and `slog.JSONHandler` wrote the secret in clear, so a program that logged its `Config` as JSON put the cluster's shared secret in its logs. JSON output now shows `REDACTED` for a set `AuthSecret`; the other fields are unchanged, and reading a `Config` from JSON still takes the secret. A program that saves a `Config` by marshalling it no longer gets the secret back. A struct that embeds `Config` without its own `MarshalJSON` is now encoded as the `Config` alone, as it already was when formatted as text; make it a named field to keep the other fields.
- Formatting a `Config` with a verb other than `%v`, `%s`, `%q`, `%x` or `%X` (`%d`, for example, or a verb `fmt` does not know) wrote `AuthSecret` in clear, also for a `*Config` and for a `Config` held in a field of another struct. Every verb now shows `REDACTED` for a set `AuthSecret`; the output of `%v`, `%s`, `%#v`, `%q`, `%x` and `%X` is unchanged, and the other verbs still print the remaining fields (a `*Config` without the leading `&`).
- Formatting a `*Client` with `fmt` or logging it with `slog.TextHandler` wrote the shared secret, as text with `%s` and as byte values with `%v` and `%+v`, so a program that logged its client put the cluster's secret in its logs. No verb shows it any more; the rest of the output is unchanged.
- In a cluster, `Get`, `GetMany`, `GetWithToken` and their `Bytes` and `Namespace` forms failed with `ErrWrongNode` for several seconds after a node had been killed and started again on the same address, for every key whose primary it was, although a replica held the value: the new process answers `W` until discovery promotes it, the refreshed node list still named the old one, and the retry asked only that address again. When an owner answers `W` again after the refresh, the read now goes on to the next owner, and fails with `ErrWrongNode` only when no owner gives an answer. (#2709)

## [0.7.0] - 2026-12-01

### Changed

- `Connect` rejects a `ReadHedgeAfter` over 365 days with `ErrInvalidArgument`, as it rejects a negative one. There was no upper bound; every SDK now accepts at most 365 days. (#2191)
- **Breaking:** `HashRing`, `NewHashRing`, `DefaultCompressionThreshold` and `DefaultReconnectCooldown` are no longer exported. No public function took or returned a `HashRing`, and the two defaults were exported by no other SDK; `Config` documents them (256 bytes and 1 s; `CompressionThreshold: 0` means the default, and `1` compresses every non-empty value).
- A connection-limit `B` that arrives while requests are pending now matches `ErrConnectionLost`. It was an untyped error, so the cluster retry and the redial skipped it; the other SDKs treat it as a lost connection.
- `Connect`'s option checks (no addresses, a negative `CompressionThreshold` or `ReadHedgeAfter`, `ReadHedgeAfter` with `ViaProxy`, `CA` without `TLS`, an unreadable or empty CA file) now match `ErrInvalidArgument`, and a malformed handshake or discovery response matches `ErrProtocol`. They were untyped `fmt.Errorf` errors that matched no sentinel; messages are unchanged.
- The remaining untyped `Connect` and dial failures now match a sentinel too, as the README says they do and as the Rust SDK types them: `ViaProxy` pointed at an address that identifies as a cache node is `ErrInvalidArgument`; a discovery server that lists no live nodes or no proxies, that returns a non-node address, and an address that no longer identifies as a proxy are `ErrProtocol` (one that no longer identifies as a cache node is `ErrConnectionLost`, see Fixed); the fallback "could not connect to any address" is `ErrConnectionLost`. An unsolicited response on a connection now poisons it with `ErrConnectionLost`, like a tag mismatch does, so the requests pending on it are redialed and, when idempotent, retried. Messages are unchanged. (#1454)

### Fixed

- With `ViaProxy`, a failover whose proxy-roster fetch found no usable roster (every discovery address unreachable, or none listing a proxy) was not counted in `Stats().RefreshFailures`; only a failed node-list refresh was. It now counts once per such fetch, as in the other SDKs. (#2196)
- With `ReadHedgeAfter`, a hedged read that could not start its next leg because `Close()` had started waited for the legs already in flight and returned their result. It now returns `ErrClosed`, as the other SDKs do; the legs in flight are left for `Close()` to drain. (#2187)
- In a cluster, a `TouchMany` or `GetManyAndTouch` (and the `Bytes` and `Namespace` forms) with `ttlSeconds == 0` sent the keys whose primary reply was lost to every current owner except the current ring's primary, not except the node that lost the reply. When another key was still unresolved, the refresh before the second pass could drop that node from the roster (a decommission). Its replica then became the keys' primary and was never sent the expiring touch, so it kept serving the values the caller had expired. The node that lost the reply is now skipped by name, as in the other SDKs. A single `Touch` does not refresh between the two and was not affected. (#2165)
- In a cluster, a `Touch`, `GetAndTouch`, `TouchMany` or `GetManyAndTouch` (and the `Bytes` and `Namespace` forms) with `ttlSeconds == 0` whose primary's reply was lost after the send (which is not resent) returned `ErrConnectionLost` without sending the touch to any other owner: the primary may have expired the key, a `Get` falling back to a replica returned the value the caller had expired, and once discovery dropped the primary the replica was promoted with it. The other owners are now sent the plain expiring touch concurrently, and the error is returned only once they have answered, also with `FireAndForgetReplicas` (a failed one counts in `ReplicaWriteFailures`), as `Delete` does. For a batch this is per key: only the keys whose primary chunk was sent and lost. A primary leg that never left (the primary is dead but still listed by discovery, so the retry's dial failed too) touches no other owner and returns `ErrConnectionLost` as before: nothing was sent, so a resend once discovery has dropped the primary still finds the value on the replica. A primary that answers `W` or `En` leaves the other owners alone as before. (#2057, #2138)
- With `ReadHedgeAfter` and three or more owners, a hedge leg that failed at once (its node gone) while the primary was still silent did not start the next owner: that waited for the next hedge interval, so with replication 3, a 300 ms interval and the second owner's node down, a hit from the third owner took 605 ms. A failed leg now starts the next owner right away, as documented. A replica's provisional miss is unchanged: the next owner starts at once only when no other leg is in flight. (#2117)
- In a cluster, a `Touch`, `GetAndTouch`, `TouchMany` or `GetManyAndTouch` (and the `Bytes` and `Namespace` forms) with `ttlSeconds == 0` whose primary leg finally failed at the connection level (its reply was lost after the send, which is not resent, or the primary was dead but still listed by discovery, so the retry failed too) returned the error without sending the touch to any other owner: a `Get` falling back to a replica returned the value the caller had expired, and once discovery dropped the primary the replica was promoted with it. The other owners are now sent the plain expiring touch concurrently, and the error is returned only once they have answered, also with `FireAndForgetReplicas` (a failed one counts in `ReplicaWriteFailures`), as `Delete` does. A primary that answers `W` or `En` leaves the other owners alone as before. (#2057)
- A node's `En` failed the requests pipelined behind the one it refused on the same connection as a plain `ErrConnectionLost`, without the never-sent marker, although the node reads nothing after the request it refuses. An `Incr`, a CAS or a `Touch` with `ttlSeconds == 0` behind it therefore failed as outcome unknown instead of being redialed and resent. They are now marked never sent, as in the TypeScript and Python SDKs. (#2001)
- Since the delete became primary-first, a `Delete` whose primary was dead but still listed by discovery failed after the refresh and retry with no owner deleted: a `Get` then fell back to the replica and returned the deleted value, and once discovery dropped the primary the replica was promoted with it. When the primary leg still fails with `ErrConnectionLost` after the retry, the other owners are now sent the delete concurrently, and the error is returned only once they have answered, also with `FireAndForgetReplicas` (a failed one counts in `ReplicaWriteFailures`). The caller still gets the error and `existed` is unchanged; a primary that answers `W` is handled as before. (#2015)
- `GetManyAndTouch` and `GetManyAndTouchBytes` (and the `Namespace` forms) with `ttlSeconds == 0` returned on the first hit that failed to decompress (with `Compress`, a value with no or an unknown marker byte, or one past the cumulative decompressed budget): the map held only the hits before it, and the decompression error replaced the batch's own `ErrWrongNode`/`ErrConnectionLost`/`ErrServerTooOldBatch`. The touch had already expired every hit on all its owners, so every value after it was lost. With `ttlSeconds == 0` such a hit is now left out and the rest are returned with the batch's error; any other TTL still fails the call. (#1943)
- With `ReadRepair`, a read that landed between a delete's primary leg and its replica legs (the replicas are sent the delete after the primary answers) found the value on a replica and wrote it back to the primary with the 60 s repair TTL, so the deleted value was read from the primary for up to 60 s after `Delete` returned true. The repair now waits about one round trip (the primary read's time, between 5 and 50 ms), re-reads the primary (it must still miss) and the replica (it must return the same bytes), and writes only if both hold; a `Close()` that starts during the wait skips the repair and still waits for it. The window narrows but does not close; the README's "Read repair" section describes what remains. (#2014)
- In a cluster `Delete` sent the other owners their delete at the same time as the primary. When the primary could not be reached or answered `W`, the retry reached a replica that had already deleted its copy and reported `existed == false` for a key that existed. The other owners are now sent the delete only after the primary has answered, as for an expiring touch (#934); a failed or `W` primary is rerouted with no replica deleted yet. A delete whose reply was lost is still resent as before (#1714).
- Keep-alive skipped every connection idle for less than its 30 s interval, so a connection used just after a tick was pinged at almost 60 s idle, the node's idle timeout: a late tick let the node close a healthy connection (a redial on next use, or `ErrConnectionLost` for an `Incr` racing the close). And each round waited for all of its pings, so a ping to a half-open node, held for the 30 s request timeout, started every later round that late. A tick now pings every connection idle for at least half the interval, without waiting for the pings (a connection whose ping has not returned is skipped), so a healthy connection goes at most about 45 s without traffic. (#1894)
- A discovery `N` entry (node or proxy roster) with a zero-length name or address is now `ErrProtocol`, as the discovery server's own parser treats it. An empty name was accepted and collided with the single-mode slot, so `Connect` succeeded and the first operation routed to that member (and every `ClearAll`) panicked on a nil connection, in SDK-started goroutines where the caller cannot recover. (#1871)
- An untagged reply without a body (`B`, `S`, `D`, `N`, `W`, `C`, `R`, `T`) whose next byte is not `\n` is now a protocol error instead of being accepted, which left that byte to misalign the next reply, as in the TypeScript, Java and .NET SDKs. (#1859)
- Response headers (`V`, `I`, `M`, `Y`, `O`) are now split on single spaces, like the Python and TypeScript SDKs. A doubled space, a tab, a trailing space or a trailing `\r` was accepted through `strings.Fields`; each is now `ErrProtocol`. (#1849)
- A multi-key operation still running when `Close()` was called (`Close()` does not wait for it) ran its forced node-list refresh after a failed leg: a discovery round trip (with slow discovery, seconds) and dials of new nodes on a closed client. A closed client no longer refreshes, as in the Python, TypeScript and Java SDKs. (#1813)
- At the initial connect, a listed address that answers as a discovery server or a proxy (its IP reused by another process) failed the whole `Connect` with `ErrProtocol`, while running clients carried on and an address that failed to dial was already tolerated. It is now installed as a dead member with a reconnect cooldown, carrying a not-sent `ErrConnectionLost` ("does not identify as a cache node") like the one a redial gives it; `Connect` fails only when no listed node is reachable, and then with the same `ErrProtocol` as before for a non-node address. (#1800)
- In proxy mode, a failover to another proxy whose handshake reply was not a handshake reply (an HTTP server on a reused port) named the proxy being left in its error instead of the one that failed. A proxy in the roster that no longer identifies as a proxy was also reported as "did not complete the handshake"; it is still a lost connection that was never used, but the message now says what happened. (#1737)
- `SetMany` and `TouchMany`/`GetManyAndTouch` on a namespace longer than 167,772 bytes sent `o`/`y` frames of 400 keys, over the 64 MiB limit on namespace length times key count; the node answered `En` and closed the connection, failing the other requests in flight on it. The frames now hold at most `64 MiB / namespace length` keys. (#1724)
- Hedged reads (`ReadHedgeAfter`) stalled once an owner had stopped answering: after 32 hedge legs were left running against it, the next read waited for the request timeout (30 s) for one of them instead of returning the replica's answer, and against an owner that was only slow the limit made hedging ineffective at moderate read rates (about 400 reads per second and up against an owner answering in a few hundred milliseconds). An owner that has 32 hedge legs unanswered after the hedge interval is now tried last, so reads go to its replica first; a miss still waits for the primary. The limit on hedge legs in flight, which waits for a read's remaining legs, is raised from 32 to 256 and now only applies when every owner of a key is slow. (#1390)
- The limit of 256 on the hedge legs a client leaves running was compared against every hedge leg in flight, including the legs of reads that had not yet been answered, so it measured read concurrency rather than accumulation: 400 concurrent `Get` calls against a slow primary all waited for it, and any workload with more than 256 reads in flight made every read with a slow loser wait for it. The limit now counts only the legs left running after their read returned. (#1449)
- The last owner a hedged read started was never counted as late, because the hedge timer was armed only while another owner remained to start. With replication 2 a node was therefore demoted only for the keys it is primary for. The timer is now waited out once more for the final leg. (#1450)
- A forced node-list refresh (after an operation failed against a dead or wrong node) opened a new discovery connection for every failed operation: while discovery still listed a dead node, a caller looping over keys routed to it opened one connection per failure, and `Stats().RefreshFailures` reached 2,074 in 25 s while loopback ephemeral ports ran out. A forced refresh now waits at least 200 ms after the previous refresh finished: a caller that fails inside that window reuses the refresh that just finished, and callers queued behind an older refresh share one follow-up that starts when the window has passed. (#1531)
- The README and the `TouchMany` doc comment said the frames of a chunked ttl-0 `TouchMany` / `GetManyAndTouch` that had not been sent "still go out" after a frame was lost, which holds only in a cluster. Against a single address or a proxy the call returns at the first chunk that fails, the chunks after it are never sent, and the map holds only the keys before it; both now say so. Documentation only. (#1676)
- A request whose connection `Close()` had torn down was redialed before the client's closed flag was checked, so it waited for the dial to finish (up to the 5 s connect deadline against a node that never completed the handshake) and then failed with `ErrConnectionLost` instead of `ErrClosed`. The redial now checks the flag first and returns `ErrClosed` at once, in cluster, single-node and proxy mode alike. (#1611)
- `TouchMany` and `GetManyAndTouch` with a TTL of 0 treated a connection lost after one chunk's frame was written as the loss of every chunk after it as well, although those were never sent: 1,200 keys on one primary (three `y` frames) whose connection dropped on the second were reported as `could not reach the primary of 800 of 1200 keys`, and the third chunk's keys were left unexpired (and, for `GetManyAndTouch`, their values lost) with only two frames received. Only the chunk whose frame was written is lost now; the chunks after it go out in the refresh-and-retry pass, and the error names just the lost chunk's keys, as the Rust SDK does. (#1602)
- A listed node whose address answered as a discovery server or a proxy rather than a cache node failed every operation routed to it with `ErrProtocol`, which the cluster retry does not act on: a `Set` or `Incr` whose primary was that node kept failing until the 30 s staleness refresh, even after discovery had dropped the address, and no node-list refresh was requested. A redial that finds a non-node now fails with `ErrConnectionLost` before anything is sent (as for a dead address), and so does the reconnect-cooldown entry it arms, so the operation refreshes the node list and is retried on the right owner. (#1597)
- An address that answered the handshake with something that is not a handshake reply (an HTTP server's `400 Bad Request` on a port discovery still listed) failed every operation routed to it with `ErrProtocol`, which the cluster retry does not act on, so a `Set`, `Incr`, `Touch` or `TouchMany` whose primary was that address kept failing, with no node-list refresh, until the 30 s staleness refresh. A handshake failure on a redial, on the reconnect to another proxy, and in the cooldown entry that `Connect` arms for such an address is now a lost connection that was never used (`ErrConnectionLost`), like a dead address, so the operation refreshes and reroutes; `Connect` itself still returns the `ErrProtocol`. It also means a `TouchMany` or `GetManyAndTouch` with a TTL of 0 no longer counts a chunk as written when its dial found such an address. (#1667)

## [0.6.2] - 2026-11-03

### Fixed

- With `ReadRepair`, the background write-back to the primary sent the same slice that `GetBytes` and `GetWithToken` returned to the caller when `Compress` is off, so a caller that wrote to the slice it was returned while the repair was still queued or being written stored its own bytes on the primary (a 512 KiB value of `'A'` found on a replica, overwritten with `'B'` by the caller, left the primary with 46,330 to 324,657 `'B'` bytes in 6 of 6 runs while the replica kept all `'A'`; `go test -race` reported a data race). The repair now sends a copy made once the repair is certain to run (after the permit and closed checks), so a skipped repair pays no copy; with `Compress` on the caller already gets a freshly decompressed buffer and no copy is made (#1320).

## [0.6.1] - 2026-11-02

### Fixed

- A caller that hit a dead node and forced a node-list refresh could reuse a refresh that was already in flight when the node died: only the completion time of the previous fetch was compared, so a fetch that started before the failure and finished after the caller's check counted as fresh, and the caller retried against the roster from before the failure. A forced caller now reuses only a refresh that started after it observed its failure; callers that fail at the same time still share one refresh (#1247).
- `Close` and a node-list refresh closed connections while holding the client's mutex, which every operation takes to route. A TLS connection's close writes a close_notify alert with a write deadline of up to 5 s, so a node that had stopped reading could stall every operation on the client for that long. Connections are now collected under the lock and closed after it is released. (#1214)
- With `FireAndForgetReplicas`, a replica leg that was still queued behind another write on its connection when `SetBytes`, `SetManyBytes`, `PutIfAbsent`, `ReplaceIfPresent` or `Replace` returned sent the caller's value slice from that later point, so a caller that reused its buffer after the call stored the new bytes on the replica while the primary kept the old ones (`SetBytes(k, "AAAAAAAA")` followed by `copy(buf, "BBBBBBBB")` left the replica with `BBBBBBBB`). A detached leg now sends a copy made when it is started; the legs a call waits for still read the caller's slice without copying, and so does a compressed value, which is already a new buffer (#1278).

### Changed

- Minimum Go version is now 1.26 (`go 1.26` in `go.mod`). Go supports only the two most recent release lines, and the previous floor (1.22) and the CI toolchain (1.23) both left that window in 2025. 0.6.0 is the last release that declares a Go 1.22 floor. No code change; CI now tests on `oldstable` and `stable`.

## [0.6.0] - 2026-11-01

### Fixed

- A `TouchMany` or `GetManyAndTouch` with a TTL of 0 whose primary leg for
  some keys lost its connection after the frame was written (the keys are
  lost: not safe to resend) and whose retry pass then failed to dial another
  key's primary reported the dial failure, marked as never sent, instead of
  the connection loss that says the request may have been applied. The lost
  keys' own failure is now the one reported, as in the TypeScript SDK.

- `Incr`, `Decr`, `PutIfAbsent`, `Replace`, `ReplaceIfPresent` and
  `DeleteIfMatches` on a key whose primary had died and been dropped from
  discovery failed with a connection error instead of being rerouted, until
  the periodic refresh (up to 30 s) or another operation forced one. A failed
  dial to the primary, on the first attempt or on the redial, wrote nothing
  but was not marked as never sent, so the cluster retry did not refresh and
  retry. It is now marked, as it already was for a `Touch` with a TTL of 0, so
  these operations are rerouted like `Set`. A request whose frame was written
  is still never resent.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Added

- `Touch(key, ttlSeconds)` replaces an entry's TTL in place and reports
  whether the key existed; `GetAndTouch(key, ttlSeconds)` and
  `GetAndTouchBytes` read the value and replace the TTL in one step. All
  three are on `Namespace` too. `ttlSeconds` has no default: the new
  constant `RemoveTTL` removes the TTL and `0` expires the entry at once
  (the opposite of `Set`, where `0` means no expiry). They are idempotent,
  so unlike `Incr` and the compare-and-set family a lost reply is retried;
  they go to every owner (`GetAndTouch` asks only the primary for the
  value). Against a node that predates the command they return the new
  `ErrServerTooOld`. Needs a server release that includes the `t` command.
- `TouchMany(keys, ttlSeconds)` and `GetManyAndTouch(keys, ttlSeconds)`
  (with `GetManyAndTouchBytes`, and all three on `Namespace`) are
  `Touch`/`GetAndTouch` for a list of keys, in one round trip per involved
  node. `TouchMany` returns a map of key to whether it existed;
  `GetManyAndTouch` returns the hits, as `GetMany` does. One TTL for the
  whole batch, with the meaning and no default of `Touch`. Every owner is
  sent the batch; only a key's primary is asked for the value, so a node that
  is primary for some keys and a replica for others receives two frames. As
  with `GetMany` and `SetMany`, the map returned alongside an error holds
  what resolved. Needs a server release that includes the `y` command;
  against a node that has `t` but not `y` they return the new
  `ErrServerTooOldBatch`, which also matches `ErrServerTooOld`.

### Fixed

- A node's `En` rejects only the request it answered: the requests
  pipelined behind it on the same connection get the plain
  connection-lost error and keep their one redial, instead of the
  rejection, which `applyReconnecting` treats as final. A `Get` or `Set`
  that merely shared the connection with a touch sent to a node that
  predates `t` used to fail along with it (#940).
- Only a node's `En` makes a touch return `ErrServerTooOld` /
  `ErrServerTooOldBatch`. Any other `E` — the bare `E` (or `E <tag>`)
  nanocached-proxy answers when a request's outcome is unknown — is now
  `ErrConnectionLost` (not
  `ErrProtocol`): a `ttl == 0` touch and `Incr`/the compare-and-set family
  are not resent, and idempotent requests are replayed as for any lost
  reply (#939).
- `Touch`/`GetAndTouch` and `TouchMany`/`GetManyAndTouch` with
  `ttlSeconds == 0` no longer lose the value on a reroute. The plain
  `t ... 0` leg to a key's replicas was sent concurrently with the primary
  leg and expired the replica's copy; when the primary then failed before
  the frame left (a dial failure) or answered `W` from a stale ring, the
  retry made that replica the primary and its `G` form came back a miss —
  `GetAndTouch` returned no value for a key that existed, `Touch` reported
  `false`. The primary is now sent the touch alone and the other owners
  (on the ring in force when it answered) only after it answered; a batch
  sends both passes to the primaries only and then one plain fan-out for
  every key whose primary answered, `N` included. A primary that could not
  be reached, or answered `W`, is rerouted with no replica touched yet.
  Because those replica legs now run after the primary answered, they are
  outside the pipelined-order guarantee, the same class as the retry
  paths. A positive TTL and `RemoveTTL` keep the concurrent fan-out
  (#934).

## [0.4.8] - 2026-10-21

### Fixed

- `SetMany`/`SetManyBytes` report a key as stored when the owner that
  acknowledged it as a replica became its primary between the two
  passes (the old primary answered `W` and left the roster): the key
  sits on its primary, but the earlier acknowledgement was recorded as
  a replica's and the key was missing from the returned map.
- A request made on a connection another request had just timed out is
  redialed like any request that never reached the wire. It was
  reported with the earlier request's timed-out marker, which the retry
  layer reads as "do not redial", so a `Get` or `Incr` that was never
  sent failed outright. A write that blocks past the request deadline
  now also drains the requests pipelined behind it as timed out, so
  they are not resent against the same stalled peer.
- A node at its connection limit, which answers `B` and closes, is
  reported as busy (`ErrConnectionLost`, naming the limit) after one
  dial. The two-byte reply used to end the three-byte identity read
  short, which matched the legacy-server signal, so the dial was retried
  with the two lesser `A` forms and came out as "handshake read failed".

- `SetMany`/`SetManyBytes` in cluster mode return `ErrConnectionLost`
  (wrapped, naming how many keys; the returned map still names every
  key whose primary acknowledged) when a key's primary could not be
  reached at all on both passes, instead of `ErrWrongNode`, which is now
  reserved for a primary that actually answered `W`. A caller that
  reacted to `ErrWrongNode` by refreshing and retrying did so for a dead
  node, and the message claimed the node had answered (#722).
- A request that timed out is no longer redialed and resent once: the
  peer was reachable and simply did not answer, so the resend waited out
  a second full deadline — a cluster `Set` whose replica had stopped
  reading took 60 s instead of 30 s (#725).
- Forced node-list refreshes are single-flight: callers that hit a dead
  node at the same time used to run one full refresh each, one after
  another behind the refresh gate (5 s each when discovery is slow); a
  forced caller now reuses a refresh that finished while it waited.
- `SetMany`/`SetManyBytes` in cluster mode retry only the legs that
  failed. A key whose primary leg failed used to be re-sent to every
  owner after the refresh, including a replica that had already
  acknowledged it.
- `GetMany`/`GetManyBytes` read a repeated key once, so a list of many
  copies of one key costs one key's worth of request and reply instead
  of one `m` frame per 400 copies and one retained reply per frame.
- Concurrent decompressions are bounded by a client-wide budget
  (256 MiB of in-flight DEFLATE output; each decompression reserves the
  64 MiB per-value cap while it runs), so N concurrent reads of a value
  that inflates to the cap no longer hold N × 64 MiB at once.

## [0.4.7] - 2026-10-19

### Fixed

- `GetMany`/`GetManyBytes` in cluster mode now read a key from its next
  owner when its primary cannot be reached at the connection level, the
  same walk a single `Get` already did (#623, the Go part of #616).
  Before, the batch sent every key to its primary only, retried the same
  primary once after a refresh, and then returned `ErrWrongNode` for keys
  that nothing had answered `W` for — seen in the field as a client that
  could not verify one node's rotated TLS certificate failing a bulk read
  although the other owner held every key. Keys whose every owner is
  unreachable now come back with the last connection error
  (`ErrConnectionLost`) alongside the keys that did resolve, instead of
  `ErrWrongNode`.

## [0.4.6] - 2026-10-17

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.5] - 2026-10-15

### Fixed

- Large requests and large responses on one pipelined connection could
  deadlock. A request blocked mid-write (the server was not reading) held
  the lock the reader needs to dispatch each response, so a server blocked
  writing 1 MB values to a client that had stopped reading never got to read
  the next request: nothing moved until the request deadline (30 s) closed
  the connection, failing everything pending on it, non-idempotent calls
  included, as possibly sent. Writers now serialize on their own lock; the
  reader never waits for a write. A mixed batch of 96 concurrent 1 MB gets
  and sets, which stalled for 12 s and failed, now finishes in about 25 ms.
- `Connect` no longer dials a whole roster at once. A discovery server can
  list up to 65536 nodes, which started that many goroutines and sockets
  together; at most 64 dials are now in flight at a time. Outcomes are
  unchanged.
- Nodes and proxies registered with an IPv6 address were unreachable.
  Discovery lists them as `{ip}:{port}` without brackets
  (`2001:db8::1:8356`), and `net.Dial` rejects that with "too many colons
  in address". Roster addresses are now split on the last `:` and rebuilt
  with `net.JoinHostPort`, as the other SDKs effectively do by using the
  host verbatim; an already-bracketed `[::1]:8356` is accepted too. IPv4
  and hostnames are unchanged, and the TLS server name is still the bare
  host. This covers every dial: bootstrap, refresh, lazy redial, proxy
  rosters and the seed addresses.

## [0.4.4] - 2026-09-09

No changes. Version aligned with the rest of the project: from 0.4.4 on,
every release ships the server, the six SDKs and the seven framework
adapters at one version, whether or not a component changed.

## [0.4.2] - 2026-09-07

### Changed

- **Breaking: `Connect` now rejects `Config.ReadHedgeAfter > 0` combined
  with `Config.ViaProxy`, and `Config.CA` combined with `Config.TLS ==
  false`.** Both combinations used to be accepted and silently had no
  effect (a proxy connection has no replicas to hedge to; a CA file is
  only read over TLS, so `CA` without `TLS` connected in plaintext).
  Callers that toggle `ViaProxy` per environment must now unset
  `ReadHedgeAfter` alongside it (issue #488).

### Fixed

- In proxy mode the per-address reconnect-cooldown map is now bounded:
  arming a cooldown also drops every entry whose window has passed, and a
  proxy failover keeps only the addresses of the freshly fetched roster,
  so a proxy the client failed away from no longer leaves an entry behind
  for the life of the client (issue #486).
- A proxy (`Q`) roster result can no longer be misread as a node roster
  with a replication factor of zero; asking it for one is now an explicit
  error (issue #486).
- Documentation: the README now states the rule for retrying
  non-idempotent operations (`Incr`/`Decr`, the compare-and-set family,
  `DeleteIfMatches`) after a connection failure: they are replayed only
  when the request provably never left this process. No behavior change;
  Go already worked this way (issues #484, #487).

## [0.4.1] - 2026-09-05

### Fixed

- Documentation only (issue #478): the README no longer says the read-repair
  write-back is uncapped and not drained by `Close()`. It shares the
  fire-and-forget replica budget and `Close()` waits for it, as it already
  did since 0.2.0. No code change in the public API.

## [0.4.0] - 2026-09-05

### Added

- Namespaces (issue #105): `client.Namespace(ns)` returns a lightweight
  `*Namespace` handle that scopes every operation to `ns`. The same key
  under two different namespaces (or under no namespace) is a wholly
  independent entry. The handle has the same `Get`/`GetBytes`/`Set`/
  `SetBytes`/`Delete`, `GetMany*`/`SetMany*`, `Incr`/`Decr` and
  compare-and-set methods as `*Client`, shares the client's connections,
  routing, replication, hedging and compression, and returns `ErrClosed`
  once the client is closed. `Namespace("")` is equivalent to the client
  itself and is never rejected; `Name()` returns the namespace string.
  The namespace-less API is unchanged. Namespaced frames need a
  namespace-aware server.
- `HashRing.OwnersNS(namespace, key, replicas)` and
  `HashRing.RouteNS(namespace, key)` route a namespaced key, pinned against
  the same cross-language test vectors as the server and the other SDKs.
  `Owners` and `Route` keep their signatures and place an un-namespaced
  key exactly where it was placed before.
- Namespace clear (issue #106): `Namespace.Clear()` drops every entry in
  that namespace and `Client.ClearAll()` flushes every namespace, the
  default one included. Both fan out to every node the client knows
  about and succeed only once every node has acknowledged; if a node
  fails, the node list is refreshed once and the whole fan-out is retried,
  and a node that still fails fails the call. Both are idempotent, so
  callers can simply retry.
- `Incr`/`Decr` (issue #129): atomically add a signed `int64` delta to an
  integer counter and return the new value. `ok` is false on a missing or
  expired key, matching `Get`'s miss convention. They return
  `ErrNotNumeric` when the stored value is not a signed decimal integer or
  the result would overflow `int64`. In a cluster only the primary owner
  runs the increment; replicas receive the literal result as an ordinary
  set. Counters are exactly as volatile as `Set` (LRU eviction and TTL
  expiry reclaim them), so they suit rate limiting and approximate counts,
  not durable ones. `Decr(key, math.MinInt64)` returns `ErrInvalidArgument`
  (no valid negation, issue #182). On a client built with
  `Config.Compress`, `Incr`/`Decr` return `ErrCompressIncompatible` before
  any I/O (issue #321).
- Compare-and-set (issue #141): `GetWithToken` returns a value plus a
  `CasToken`; `PutIfAbsent`, `ReplaceIfPresent`, `Replace(key, token, ...)`
  and `DeleteIfMatches(key, token)` condition a write on that exact content
  and report whether it was applied. `CasToken` carries a 128-bit content
  digest (`Digest()`, `Hex()`); `ContentDigest` and `TokenFromDigest` build
  one from a value the caller already holds. Only the primary owner
  evaluates the condition and replicas receive the result. This is content
  based CAS, not a distributed lock: LRU eviction can reclaim a key used as
  a lock.
- Multi-get and multi-set (issues #128, #150, #151): `GetMany`/
  `GetManyBytes` and `SetMany`/`SetManyBytes` batch many keys into one
  round trip per owner, transparently chunked into several frames when a
  batch is large. A missing key is absent from the returned map, not an
  error. `SetMany*` takes one TTL for the whole batch. Partial failure is
  returned as a tuple: `GetMany*` returns the keys that resolved together
  with `ErrWrongNode` for the rest, and `SetMany*` returns `(map[string]bool,
  error)` where the map holds exactly the keys confirmed stored (issues
  #222, #411). In single-node and proxy mode a `W` answer propagates
  immediately.
- SDK proxy mode (issue #122): `Config.ViaProxy` connects through a
  `nanocached-proxy` tier. `Addresses` must still name discovery
  server(s); `Connect` fetches the proxy roster and lands on one proxy
  chosen at random, failing over through the rest in random order. From
  there the client runs in single-connection mode (no ring, no per-node
  connections). If the connection is lost, the same proxy is redialed
  first and only then is the roster re-fetched. Pointing `ViaProxy` at an
  address that identifies as a cache node fails `Connect` fast. Off by
  default.
- Retryable-error status `R` (issue #125): the handshake now negotiates
  support for a transient-failure reply, falling back transparently
  against older servers. A request answered `R` (today only
  `nanocached-proxy` sends it) is retried on the same connection up to
  twice more, 50ms then 100ms apart; if every attempt answers `R` the
  call fails with the new `ErrRetryable`. The connection is never closed
  or redialed for this. Every `R` received is counted in the new
  `Stats().TransientRetries` counter.

### Fixed

- `Incr`/`Decr`, the compare-and-set family and `DeleteIfMatches` are no
  longer replayed after a connection failure unless the request provably
  never reached the wire. Replaying could double-apply an increment or
  report an already-applied CAS as a mismatch. These operations are
  at-least-once: after a failure past that point they return
  `ErrConnectionLost` and the caller decides whether to retry (issue #225).
- A multi-get reply is now bounded to 64 MiB of cumulative value bytes,
  and the cumulative decompressed size of one `GetMany*` response is
  bounded to 256 MiB (charged before the check, and applied only when
  `Config.Compress` is enabled). A hostile or buggy node could previously
  force very large allocations from one response (issues #207, #410).
- `GetMany*`/`SetMany*` sub-frames are now also split by cumulative wire
  size, not just key count, so a batch of many mid-sized values no longer
  produces a frame over the server's request limit that the server can only
  reject by closing the connection (issue #222).
- The namespace length now counts toward the maximum request size, so a
  very long namespace is rejected with `ErrInvalidArgument` instead of
  producing an oversized frame that the server answers by closing the
  connection.
- A connection failure partway through a chunked multi-get or multi-set no
  longer discards the results of the chunks that already succeeded; they
  are returned alongside the error (issue #411).
- `SetMany*` in a cluster no longer blames a whole owner leg for a failure
  that only affected the chunks that got no response, which over-counted
  `Stats().ReplicaWriteFailures` and re-sent already stored keys.
- An unsolicited untagged `B` ("connection limit reached") arriving while
  requests are pending is now recognized and poisons the connection with
  the busy error. It used to be delivered to the oldest pending request
  and surface as a generic desync error (issue #334).
- Every integer parsed off the wire (value and multi-get lengths, TTLs,
  tags, discovery counts, replication factor, ports) must now be ASCII
  digits only; anything else (a leading `+`, whitespace, `_`, an exponent)
  poisons the connection. The `Incr` result keeps its single optional
  leading `-` (issue #462).
- The number of hedged-read losing legs left running detached is now
  bounded at 32; past that, a hedged read waits for the losing legs before
  returning, so sustained load against one slow owner can no longer grow
  them without limit (issue #276).
- `NewHashRing` now drops repeated node names, keeping the first
  occurrence. A duplicated name used to be scored once per slot and
  inflated that node's share of the owner set (issue #360).
- A duplicated node name in a discovery roster no longer leaks the live
  connection already moved into the member map, which used to leave a TCP
  socket and its read goroutine running past `Close()` (issue #389).
- TLS connections now get `TCP_NODELAY` like plaintext ones. Nagle's
  algorithm used to be enabled on every TLS connection, adding latency to
  small frames (issue #301).
- Reconnect-cooldown entries for addresses that have left the cluster are
  now purged when the node list is refreshed. A fresh IP:port per restart,
  as in container deployments, used to leak one entry per departed address
  for the life of the process (issue #96).
- `Close()` now waits for the keep-alive goroutine to exit, and keep-alive
  pings go to idle connections in parallel, so one slow node no longer
  delays the ping reaching every other member (issue #192).

## [0.3.0] - 2026-08-22

Aligned release of the server and all six SDKs. Server-side, this
release fixes the cluster data-loss and availability bugs found in the
v0.2.0 end-to-end run (issues #61-#63, #66) and changes the discovery
heartbeat acknowledgment so nodes learn of evictions: upgrade nodes
before discovery servers.

### Added

- Hedged reads: `Config.ReadHedgeAfter` sends a `Get`/`GetBytes` to the
  next owner as well once the primary has been silent for that long (and
  to the owner after it once another interval passes), taking the first
  answer: a hit from any owner, or a miss only when it comes from the
  primary. A replica's miss is provisional, so hedging can never turn a hit
  into a miss. Zero (the default) disables hedging; a negative value is
  rejected by `Connect`. It has no effect for a single-node client or when
  `Replication()` is below 2. The losing leg is never cancelled: it runs to
  completion detached and `Close()` waits for it, like a fire-and-forget
  replica write (issue #64).

### Changed

- `ErrDiscoveryBusy`'s message no longer claims the discovery server is
  "warming up after a restart". `B` is also what a discovery server whose
  replication factor disagrees with the cluster's answers (issue #68).

### Fixed

- `Connect` no longer fails outright just because one of the nodes
  discovery lists cannot be reached yet, typically one that just died and
  has not been evicted from discovery's liveness window. Every listed node
  is now dialed concurrently, and an unreachable one is installed as a
  member without a live connection and with its reconnect cooldown armed,
  so requests for its keys fail over per request. Only a cluster with no
  reachable node still fails `Connect`, with the last dial error
  (issue #67).

## [0.2.0] - 2026-08-22

First aligned release of the server and all six SDKs at one version.
0.1.x were pipeline-validation releases; as a pre-1.0 line, breaking
changes ship without a deprecation cycle and are listed below.

### Added

- `ErrAuthenticationFailed`: the server rejecting the `A` handshake's
  secret (no `AuthSecret` configured for a server that requires one, or a
  wrong one) is now matchable with `errors.Is`. It is never transient:
  retrying with the same configuration cannot succeed (issue #47).
- `ErrProtocol`: a malformed or unexpected response frame (garbage header
  or length, unparsable tag, unknown marker, over-long header line) is now
  reported as `ErrProtocol` instead of being rewrapped as
  `ErrConnectionLost`. The connection is still poisoned either way.
- `ErrInvalidArgument`: client-side validation that runs before any I/O
  (empty or oversized key, key plus value over the request cap, a negative
  TTL) now returns it.
- `Client.Stats()` returns monotonic counters for failures the client
  swallows by design: `ReplicaWriteFailures`, `ReadRepairFailures` and
  `RefreshFailures`.
- `Config.ReconnectCooldown` and `DefaultReconnectCooldown` (1s): after a
  failed dial, further dials to that address are skipped for the cooldown.
  Zero means the default; a negative value disables the cooldown.
- `Config.String()` and `GoString()` redact `AuthSecret`, so a logged
  `Config` no longer leaks it.
- Response tags: the handshake now asks the server to echo a per-request
  tag on every response, and the read loop verifies the pairing before
  dispatching a response, so a desynced pipelined stream poisons the
  connection instead of handing a caller a plausible wrong value. It falls
  back transparently to the untagged protocol against older servers.

### Changed

- **Breaking: `HashRing.Route` now returns `(string, error)` instead of
  `string`.** Calling it on an empty ring used to panic; it now returns an
  error wrapping `ErrInvalidArgument`.
- **Breaking: `DiscoveredNode` is no longer exported.** No public API
  returned or accepted it.
- `Connect` gives each connection attempt a single 5s budget covering dial,
  TLS handshake and the identify exchange, instead of a 10s dial plus a
  separate 5s identify deadline.
- `Connect` returns an error for a negative `Config.CompressionThreshold`.
- Established connections now enforce a 30s request timeout, so a
  half-open server can no longer hang requests forever or block `Close()`.
  The timeout is progress-based: it is armed when the first request becomes
  pending and re-armed each time a response arrives while others are still
  waiting, so steady traffic against a silent server no longer pushes it
  out indefinitely.
- Read repair now writes the repaired value with a 60s TTL instead of no
  TTL (a repaired key can no longer resurrect already-expired data
  permanently), and probes only the remaining owners rather than re-probing
  the primary that just missed. The write-back is bounded (it shares the
  fire-and-forget replica budget) and `Close()` waits for it.
- The keep-alive ping key is now the reserved `\x00nanocached-keepalive`
  instead of the one-byte key `\x00`, which is a valid application key
  whose recency every ping refreshed.

### Fixed

- `Get`, `GetBytes` and `Delete` now validate the key client-side, like
  `Set`. An oversized key used to poison the connection and every pipelined
  request on it.
- Discovery node-list responses are capped at 65536 nodes and an aggregate
  16 MiB, closing an out-of-memory path from a malicious discovery server.
- Response header lines are capped at 4 KiB.
- A final read that returns data together with EOF is now treated as
  success instead of a connection failure.
- `HashRing.Owners` now selects just the top `replicas` nodes instead of
  fully sorting the node list: `O(n * replicas)` instead of `O(n log n)`.
  Output is unchanged.

## [0.1.1] - 2026-08-20

Pipeline-validation release: the first tag-driven release of the aligned
SDK line, with no code change relative to 0.1.0.

## [0.1.0] - 2026-08-20

Pipeline-validation release of the first Go SDK.

[0.4.8]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.7...sdk/go/v0.4.8
[0.4.7]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.6...sdk/go/v0.4.7
[0.4.6]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.5...sdk/go/v0.4.6
[0.4.5]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.4...sdk/go/v0.4.5
[0.4.4]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.2...sdk/go/v0.4.4
[0.4.2]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.1...sdk/go/v0.4.2
[0.4.1]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.4.0...sdk/go/v0.4.1
[0.4.0]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.3.0...sdk/go/v0.4.0
[0.3.0]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.2.0...sdk/go/v0.3.0
[0.2.0]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.1.1...sdk/go/v0.2.0
[0.1.1]: https://github.com/nanocached/nanocached/compare/sdk/go/v0.1.0...sdk/go/v0.1.1
[0.1.0]: https://github.com/nanocached/nanocached/releases/tag/sdk/go/v0.1.0
