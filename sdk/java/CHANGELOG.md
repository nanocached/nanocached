# Changelog

All notable changes to the Java SDK are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow the `sdk/java/vX.Y.Z` tags. The Maven artifact is
`org.nanocached:nanocached`.

From 0.4.4 on, every minor or major release ships the server, the six SDKs and
the seven framework adapters at one version, whether or not a component
changed; a patch release may ship only some of them, an SDK always together
with its language's adapters. There is no `sdk/java/v0.4.3` tag: 0.4.3 was a
server-only release.

## [Unreleased]

## [0.8.0] - 2027-01-01

### Changed

- The 30-second staleness refresh of the node list runs in the background: the operation that finds the list stale starts it and goes on with the list it has, instead of waiting for discovery. After a long idle period the first operations are therefore routed by the old list; a node that no longer owns the key answers `W`, which refreshes and retries as before. `clear` and `clearAll` still wait for the refresh, as do the operations that cannot be sent twice (`incr`/`decr`, the compare-and-set calls and a touch with TTL 0). (#2518)
- A replica leg of a write that a node answered `W` (it no longer owns the key by its own view of the membership) was only counted in `replicaWriteFailures`, so an owner the current node list names could be left without the write until the next one. Before the call returns, the client now forces a node-list refresh and sends the same write to every owner of the refreshed list it has not sent it to yet: `set`, `delete`, `touch`, the replicated result of `incr`/`decr` and of the CAS methods, and each key of `setMany` and `touchMany`/`getManyAndTouch`, per added owner in batched frames once the passes are over (with `fireAndForgetReplicas`, in the background leg, which still waits for the primary's answer, or for the batch's passes, before it sends anything). The owners already sent to are shared by every leg of the call, so two refusing replicas do not both send to the same owner, and when the primary failed too no follow-up is sent: the call is retried over the refreshed list, which reaches those owners itself. One round; a follow-up that fails is counted in `replicaWriteFailures` and never fails the call, and an unexpected error in one is reported like a background write's (`backgroundWriteBugs`). No API change. (#2308)

### Fixed

- `incr`/`decr`, the compare-and-set calls (`putIfAbsent`, `replaceIfPresent`, `replace`, `deleteIfMatches`) and a touch with TTL 0 (`touch`, `getAndTouch`, `touchMany`, `getManyAndTouch`) failed with `NanocachedException.ConnectionLost` (outcome unknown) during a graceful scale-in or rolling restart: a node-list refresh closed the connection of a node that had left the list at once, also while such a request was waiting on it for the `W` the leaving node was about to answer, and a request of this kind is not sent twice. The refresh now fails only the requests in flight that can be sent again (they are routed by the new list, as before) and keeps the connection open until the last request that cannot has its reply, so its `W` is read and the call runs on the new owner. Any other answer from the node that left still ends the call with `NanocachedException.ConnectionLost`, as before: the new list's owners would not hold what that node applied. No new request is sent on that connection, `close()` still closes it at once, and a node that never answers ends the call with the request timeout (30 seconds without a reply on the connection, `timedOut()` is `true`) instead of at the refresh. While such a request keeps the connection open, a request whose frame is still being written to a node that has stopped reading, and the ones queued behind it, wait until the request timeout ends the connection. (#2711)
- A single-key write (`set`, `delete`, `incr`, `touch`, `putIfAbsent`) failed on every call when the key's primary had left the cluster and its address was now used by a discovery server that gives no node list: with `DiscoveryBusy` when it answers `L` with `B` (warming up, or a replication factor that disagrees with the cluster's), with a plain `NanocachedException` when its list is invalid. No refresh was forced, so this lasted until the next staleness refresh although discovery already listed the new owner. The address now counts as no longer a cache node, as it already did for any other discovery server: the write refreshes the node list and is routed again, and a write that still meets the address throws `ConnectionLost`. `connect()` still throws the discovery server's own exception when such an address is the only node listed. (#2712)
- A `set`, `delete`, `touch` or `getAndTouch` the node had received, whose connection was then lost, threw the error of the resend when that could not connect. Its `notSent()` was `true` when the resend met a server that is not a node. The call now throws the error of the attempt that was lost, whose `notSent()` is `false`. (#2564)
- `setMany`/`setManyBytes`, when a key's primary could not be reached, could give a replica's failure as the message and cause, so the cause's `notSent()` could be `true` for keys the primary had received. They now give the primary's. (#2532)
- With `fireAndForgetReplicas`, the background replica legs of two writes to one key could reach the replica in reverse, even when the caller waited for the first write before starting the second. The replica then kept the older value, or no value when a delete was followed by a set, until the key's next write or its TTL, and `stats()` showed nothing. A leg now leaves out every key that a later write, delete, expiring touch or clear has already been sent to that replica for. A call never waits for another's background leg. (#2551)
- With `fireAndForgetReplicas`, the background follow-up of a replica leg answered `W` could overwrite a newer write. It checked only which owners its own call had been sent to, so when a refresh made a new node the key's primary and the caller's next write had already been acknowledged by that node, the follow-up then sent it the older value (or the older delete, expiring touch or counter), which reads returned until the next write or the TTL. A follow-up now leaves out every key a later call has written, deleted, expired or cleared, and waits, in the background, for a later call that has not been answered yet. A call never waits for the follow-up of another. (#2516)
- `getMany` could report a key as missing although its primary held it: when a node-list refresh dropped the owner a leg had failed on, the position of that owner was applied to the new owner list and the new primary was skipped. The owners already tried are now remembered by name. (#2516)
- `touch` and `getAndTouch` with `ttlSeconds == 0`, and `delete`, whose primary's reply was lost because a refresh dropped that node, sent the write to every current owner except the new primary, which kept serving the expired or deleted value. The node that lost the reply is now skipped by name. Read repair skips the node the read took for the primary by name too, so it no longer passes over a node that became the primary during the read. (#2516)
- Over TLS, a peer that stopped reading (a stopped or hung process, a network partition) while a request was being written defeated the request timeout: the requests never failed, `close()` never returned, and once discovery dropped the node, operations on every other node hung too. Closing a TLS socket first sends a close_notify, which waited for the blocked write. The client now closes the TCP connection directly, so these end within the request timeout, and it closes connections without holding the lock every operation needs. The server logs the end of such a connection as `closed without TLS close_notify` at INFO. (#2517)
- `close()` took 5 seconds when a keep-alive ping was waiting for a node that did not answer. It now closes the connections before it waits for the pings. (#2517)
- With several discovery addresses, one that accepts connections and does not answer (or drops packets) stalled every operation for 5 seconds at each staleness refresh. The refresh no longer holds operations, and it (like a forced refresh, and the failover to another proxy in proxy mode) starts from the address that answered last. (#2518)
- A caller interrupted while it redialed or refreshed the node list (`Future.cancel(true)`, `shutdownNow()`) had its aborted attempt recorded for everyone: the reconnect cooldown started, so other callers failed for a second against a healthy node, and the next refresh was put off by 30 seconds. An attempt ended by its own caller's interrupt now records nothing, and the staleness refresh runs in a thread of its own. (#2518)
- A replica leg in flight to a node that had just left the cluster could fail with a connection error instead of that node's `W`: the node-list refresh that drops a departed member closes its connection, failing the requests waiting on it. Such a failure was only counted in `replicaWriteFailures`, so the owner that took the departed node's place never got the write (a delete issued about 0.1 s after a decommissioning node left could reach only the other owner, and the deleted key was served again from the copy the node had handed off). A replica leg that fails with a connection error on a member the current list no longer names is now followed up like one answered `W`, for every write the `W` follow-up covers; for `setMany` and `touchMany`/`getManyAndTouch`, the keys the failed leg left unanswered, including those of chunks it never sent. A leg whose member is still listed (a dead node discovery has not dropped yet) is not. (#2332)
- With `fireAndForgetReplicas`, `close()` could take the primary's whole request timeout (30 s by default) when a replica leg of a call still in flight had answered `W` (or failed on a node the list had dropped) before the primary answered: the detached leg waited for the primary's answer to decide whether to follow up, and `close()` drains the detached legs before it closes the connections that would fail that primary. A detached follow-up still waiting for its primary (or for a batch's passes) now stops when `close()` starts and sends nothing. (#2342)
- `close()` could take a node's whole request timeout (30 s by default) when a call on another thread was still waiting on that node for a leg the client runs on its replica-writer pool: every leg of `setMany`, `touchMany`/`getManyAndTouch` and `getMany`, and the replica legs of a write without `fireAndForgetReplicas`. `close()` now closes the connections before it waits for that pool, so it returns promptly and such a call ends at once: a batch call throws `AlreadyClosed` (`setMany`: `PartialConnectionLostSet` for the keys it could not write), and a write whose primary already stored it returns normally, its replica leg counted in `replicaWriteFailures`. (#2352)
- `setMany` and `touchMany`/`getManyAndTouch` follow up a key a replica refused (or whose replica the refresh dropped) only when that key's primary answered it in either pass: stored it, for a set; touched it or reported it missing, for a touch, or, with a TTL of 0, was sent the expiry and lost the reply. Before, a key whose primary refused or failed both passes, or answered `En` to a batched touch, was followed up as well, awaited or from a fire-and-forget leg. (#2343)
- With `readRepair`, a background repair could replace a newer value with the replica's old one: a `set` the primary acknowledged after the repair had rechecked it was overwritten, and the primary served the old value for up to 60 seconds. The repair is now sent as a put-if-absent, so a primary that holds the key again keeps its value; that is not counted as a failed repair. A node that is no longer the key's primary refuses the repair, which counts as a failed repair and refreshes the node list. (#2601)
- A batch of more than one frame dropped the answers of the frames already done when a later frame failed with anything but a connection error: a reconnect rejected for authentication (a node restarted with another secret), a `close()` from another thread, or, for `getMany` and `setMany` through a proxy, a transient failure (`R`) that outlasted its retries. `getManyAndTouch` with `ttlSeconds == 0` then lost for good the values those frames had expired, and `setMany` left stored keys out of `succeededKeys` or threw the bare error. They now throw `PartialConnectionLost` (its `Strings`, `Raw`, `Set` and `SetRaw` forms) with those answers and the error as its cause, as for a lost connection. Code that catches `AuthenticationFailed`, `AlreadyClosed` or `RetryableError` around a batch call must look at that cause too. When no key was answered, what is thrown has not changed. A hit that cannot be decompressed no longer replaces these errors with `DecompressionFailed`: it is left out, and the positional forms list it in `unresolvedIndices` (with a TTL of 0 it stays left out only). (#2606, #2643)
- A hit that cannot be decompressed no longer replaces the `PartialWrongNode` of `getMany`, nor, in a cluster, its `PartialConnectionLost`, with `DecompressionFailed`: it is left out, and the positional form lists it in `unresolvedIndices`. A `getMany` that fails for nothing else still throws `DecompressionFailed`. A batch that passes its decompression budget throws `DecompressionFailed` whatever else failed; with a TTL of 0, `getManyAndTouch` leaves out the rest of the hits as before, but no longer decompresses them first. What a failed decompression produced counts towards that budget too.
- With `fireAndForgetReplicas`, a write that failed after a node-list refresh had made another node the key's primary (a `delete` whose reply the old primary lost and whose retry could not connect to the new one, for example) was recorded as sent to the new primary although nothing had been. A background replica leg of an earlier write still pending for that node was then left out, without counting in `replicaWriteFailures`, and the node kept what it held before both writes. A node is now recorded only when a frame is written to it, when an increment or compare-and-set succeeds on it, or when the reply to one sent to it is lost. (#2633)
- A `setMany`, `touchMany` or `getManyAndTouch` the node had received, whose connection was then lost, threw the error of the resend when that could not connect. Its `notSent()` (for a cluster `setMany`, that of its cause) was `true` when the resend met a server that is not a node. The call now throws the error of the attempt that was lost, whose `notSent()` is `false`, for every key still unresolved whose primary had received it. In single-node and proxy mode the same holds for `get`, `getMany`, `clear` and `clearAll`. (#2610)
- In proxy mode, a request that was failing over to another proxy when `close()` ran went on to dial the remaining proxies of the roster, so with proxies that accept connections and do not answer its caller stayed blocked for 5 seconds per proxy after `close()` had returned. It now stops after the dial in flight and throws `AlreadyClosed`. (#2612)
- A node that restarted on the same address under a new name, after a dial to that address had failed, was shut out for longer than `reconnectCooldown`: up to twice as long, when one node-list refresh inside the cooldown saw the old name gone and the new one listed. The refresh skipped the dial because of the cooldown, dropped the cooldown with the old name, and started a new one for the new name. The cooldown of an address the refreshed list still names is now kept, and a dial the refresh skipped never starts a cooldown (it also did when the cooldown ended while the refresh was still dialing another new node that then failed), so the node is dialed again when the cooldown the failed dial started is over. (#2611)
- `getManyAndTouch`/`getManyAndTouchBytes` with `ttlSeconds == 0` on a client with `compress` lost values that would have fitted: once one value took the response past its 256 MiB of decompressed values, every later value was left out too, although the touch had already expired it on the server. Now only a value that does not fit in what is left of the 256 MiB is left out, and the later ones that fit are returned. To keep the work bounded, the call stops decompressing once it has decompressed 512 MiB, counting the values it left out and what a failed decompression produced; the values after that point are still left out. A call with another TTL still throws `DecompressionFailed` (or reports the hit as unresolved when the call fails anyway), and `getMany` is unchanged. (#2687)
- In a cluster, `get`, `getMany`, `getWithToken` and their `Bytes` and `Namespace` forms failed with `NanocachedException.WrongNode` for several seconds after a node had been killed and started again on the same address, for every key whose primary it was, although a replica held the value: the new process answers `W` until discovery promotes it, the refreshed node list still named the old one, and the retry asked only that address again. When an owner answers `W` again after the refresh, the read now goes on to the next owner, and fails with `NanocachedException.WrongNode` only when no owner gives an answer. (#2709)

## [0.7.0] - 2026-12-01

Never published to Maven Central: the Central Portal refused the 0.7.0 deployment on 2026-12-01 because the organization's monthly release limit was used up. The changes below reach Maven Central with 0.8.0, which follows 0.6.2 there.

### Changed

- **Breaking:** `HashRing` and `DiscoveredNode` are no longer public (package-private). No public method took or returned either.
- **Breaking:** `NanocachedClient.ClientStats` is now a final class, not a record: a new counter can be added in a minor release without breaking callers who build or deconstruct it. The five accessors (`replicaWriteFailures()` ... `transientRetries()`), `equals`, `hashCode` and `toString` are the same; the constructor is no longer public.
- The jar now declares `Automatic-Module-Name: org.nanocached`. Without it the module name was derived from the jar's file name.

- **Breaking:** `NanocachedException.ConnectionFailed` is now `ConnectionLost`, and `PartialConnectionFailed`, `PartialConnectionFailedStrings`, `PartialConnectionFailedRaw`, `PartialConnectionFailedSet` and `PartialConnectionFailedSetRaw` are now `PartialConnectionLost`, `PartialConnectionLostStrings`, `PartialConnectionLostRaw`, `PartialConnectionLostSet` and `PartialConnectionLostSetRaw`. The other five SDKs call this failure `ConnectionLost`; the old names are gone, with no alias. Entries below that name the old classes describe earlier releases.

### Fixed

- Tests only: the mock node, mock discovery server and `unusedPort()` now listen on 127.0.0.1 instead of the wildcard address. On macOS a wildcard listener can be given a port that another process already uses on 127.0.0.1. The client's dial then reached that process and failed after the 5 s connect timeout, so cluster tests such as `aPrimaryThatHasTheKeyAtTheRecheckIsNotOverwritten` failed now and then. (#2261)
- An `E` reply whose rest starts with `n` but is not exactly `n` or `n ...` (such as `EnT`, the node's refusal on a tagged connection) was raised as a plain `ConnectionLost` instead of `ServerRejected`. Any `E` line starting `En` is now the node's rejection, as in the other five SDKs. No reply after the handshake takes that form today. (#2259)
- With `viaProxy`, while every proxy was down, each request fetched the proxy roster from discovery again (two fetches per `get`, with its resend): the reconnect took the cooldown error of the proxy in use as a fresh dial failure. While that proxy is in its cooldown a request now fails at once with the stored error, so the failover (roster fetch plus dials) runs at most once per cooldown period, as in the Python and Go SDKs. (#2167)
- In a cluster, when a key's primary answered `W` to `setMany` and left the roster while a replica stored the key, the refresh made that replica the key's primary, but the key was left out of `PartialConnectionLostSet`'s `succeededKeys` (and the raw form's indices) when another key's primary could not be reached. Such a key is now reported as stored, as in the Python, Go and TypeScript SDKs; the caller no longer resends it. (#2173)
- A request the node refused with `En` was redialled and sent again on a new connection, except for a batched touch, and a single-key command in a cluster was sent once more after a roster refresh; the same node refuses the same frame again. Neither resend happens now, for any command, as in the Go and Rust SDKs. Requests pipelined behind the refused one still fail not-sent and are resent. The second pass of a cluster `setMany`, `getMany` or `clear` after a refresh still sends to every node that did not succeed, as the Go SDK does. (#2182)
- Bootstrap and roster refresh dialed at most 16 nodes at once; the other five SDKs dial up to 64. A large roster took up to four times as many connect waves. The cap is now 64. (#2204)
- With `readHedgeAfter` and three or more owners, a hedge leg that failed at once (its node gone) while the primary was still silent did not start the next owner: that waited for the next hedge interval, so with replication 3, a 300 ms interval and the second owner's node down, a hit from the third owner took 639 ms. A failed leg now starts the next owner right away, as documented. A replica's provisional miss is unchanged: the next owner starts at once only when no other leg is in flight. (#2118)
- With `readHedgeAfter`, a hedged `get` whose thread was interrupted while it waited (`Future.cancel(true)` on the task running it, an executor's `shutdownNow()`) threw with its legs still running and did not count them against the 256-leg cap on legs left running by reads that returned; neither did a read that gave up at the bound on waiting for a leg to report. They were counted only once a read had decided, so with interrupted reads the counter stayed under the cap and reads that then decided kept leaving their losers running instead of waiting for them. Every leg a read leaves running is now counted however the read ends. (#2093)
- `getManyAndTouch`, `getManyAndTouchBytes` and their `Namespace` forms with `ttlSeconds` 0 threw `DecompressionFailed` (or, for the text form, `UncheckedIOException`) when one hit could not be decompressed or was not valid UTF-8, after the touch had already expired every hit, so every value was lost. With 0 such a hit is now left out and the rest returned, or carried by the partial exception; other TTLs keep the strict behavior (#1946).
- In a cluster `delete` sent the other owners their delete at the same time as the primary. When the primary failed or answered `W`, the retry reached a replica that had already deleted its copy and returned `false` for a key that existed. The other owners are now sent the delete only after the primary has answered, as for an expiring touch (#934).
- Keep-alive skipped every connection idle for less than its 30 s interval,
  so a connection used just after a tick was pinged at almost 60 s idle, the
  node's idle timeout: any tick drift let the node close a healthy
  connection (a redial on next use, or `ConnectionLost` for an `incr` racing
  the close). A tick now pings every connection idle for at least half the
  interval, so a healthy connection goes at most about 45 s without traffic
  (#1894).

- The client-wide decompression budget was a flat 256 MiB, but each
  DEFLATE decompression reserves 64 MiB + 1 byte (the byte that tells a
  value of exactly the cap from a decompression bomb), so a fourth
  concurrent compressed `get`/`getMany` waited for another to finish
  instead of running, despite the documented four. The default is now
  4 × (64 MiB + 1 byte) (#1896).

- A node's `En` (a command it does not know, such as a `touchMany` sent to a
  node that predates it) failed every request pipelined behind the refused
  one as sent with an unknown outcome, so an `incr`, a `putIfAbsent` or a
  ttl=0 touch from another thread on the same connection failed instead of
  being resent, and a touch behind it was reported `ServerTooOld` for its own
  command. Only the oldest request gets the rejection now; the rest fail
  not-sent and are redialed, as in the Go and .NET SDKs (#1875).

- A multi-key operation still running when `close()` was called (`close()`
  lets it finish) ran its forced node-list refresh after a failed leg: a
  discovery round trip and dials of new nodes on a closed client (with slow
  discovery, the operation returned seconds after `close()`). A closed client
  no longer refreshes, as in the Python and TypeScript SDKs (#1738).

- At the initial cluster connect, a listed address that identified as a discovery server or a proxy (an IP reused by another process) failed the whole `connect()` with "discovery server returned a non-node address", while running clients carried on. It is now a dead member with a reconnect cooldown, a not-sent `ConnectionLost` ("does not identify as a cache node"), the class the redial path already used, like a listed address that fails to dial. `connect()` fails only when no listed node is reachable, and then still with the plain "discovery server returned a non-node address" exception when the last failure was such an answer. (#1802)
- `stats().refreshFailures()` counted once per failed discovery address and per failed dial of a newly listed node, and not at all for an empty roster, so one outage gave different numbers per SDK. It now counts once per refresh that did not produce a usable node list (every address unreachable, an empty roster, or a node-target answer), as the Go and Rust SDKs do; a failed dial of a new node during an otherwise successful refresh is not counted. Proxy-mode roster fetches count the same way. (#1735)
- A node-list refresh removed members that had left the roster first, then dialed the new nodes (up to the connect timeout), and only then swapped the ring. For that whole window the old ring still routed keys to the removed members and requests failed with a "no connection" `ConnectionLost`. The refresh now removes departed members, adds the new ones and swaps the ring in one step, as the Go and Rust SDKs do. (#1733)
- `setMany`/`touchMany`/`getManyAndTouch` under a namespace longer than 167,772 bytes packed up to 400 keys into one `o`/`y` frame, and the node rejects a frame whose namespace length times key count exceeds 64 MiB and closes the connection (failing every other request on it). Chunks are now capped at `min(400, 64 MiB / namespace length)` keys. (#1728)
- A member whose address answered the `A` handshake with something that is not a handshake reply at all (an HTTP server's `HTTP/1.1 400 Bad Request`, for instance, after a node's address was reused) failed with a plain `NanocachedException`, which the refresh-and-retry layer does not recognise, and the error sat in the reconnect cooldown. Every `set`, `incr`, `replaceIfPresent`, ttl-0 `touchMany` and the like whose primary was that member threw it at once, without the refresh that would have dropped or rerouted around the member, until the 30 s staleness refresh. A redial or a node-list refresh that meets such an answer now fails with `NanocachedException.ConnectionLost` marked never sent, handled as for a dead node; a ttl-0 touch chunk whose dial failed this way counts as never sent. The first `connect()` against such an address is unchanged: it still throws the plain `NanocachedException`. (#1671)
- A node that discovery lists with an unparseable address, or at an address that does not identify as a cache node, is kept in the ring, but its failure was a plain `NanocachedException`, which the refresh-and-retry layer does not recognise. Every `set`, `incr`, `replaceIfPresent` and the like whose primary was that node threw it at once, without the refresh that would have dropped the node or rerouted to the next owner, for as long as discovery listed the address (an unparseable one) or for a cooldown (a non-node one). Both failures are now `NanocachedException.ConnectionLost` marked never sent, handled as for a dead node. The first `connect()` against such an address is unchanged: it still throws the plain `NanocachedException`. (#1594)
- Hedged reads (`readHedgeAfter`) stalled once an owner had stopped answering: after 32 hedge legs were left running against it, the next read waited for the request timeout (30 s) for one of them instead of returning the replica's answer, and against an owner that was only slow the limit made hedging ineffective at moderate read rates (about 400 reads per second and up against an owner answering in a few hundred milliseconds). An owner that has 32 hedge legs unanswered after the hedge interval is now tried last, so reads go to its replica first; a miss still waits for the primary. The limit on hedge legs in flight, which waits for a read's remaining legs, is raised from 32 to 256 and now only applies when every owner of a key is slow. (#1390)
- The limit of 256 on the hedge legs a client leaves running was compared against every hedge leg in flight, including the legs of reads that had not yet been answered, so it measured read concurrency rather than accumulation: 400 concurrent `get` calls against a slow primary all waited for it, and any workload with more than 256 reads in flight made every read with a slow loser wait for it. The limit now counts only the legs left running after their read returned. (#1449)
- The last owner a hedged read started was never counted as late, because the hedge timer was armed only while another owner remained to start. With replication 2 a node was therefore demoted only for the keys it is primary for. The timer is now waited out once more for the final leg. (#1450)
- Hedge legs ran on the replica-writer pool (48 threads over a 48-deep queue, the caller running the task past that). A leg to an owner that has stopped answering holds a thread for the request timeout, so a burst of reads against such an owner within one hedge interval filled the pool: replica writes and batched owner legs queued behind the stuck legs, and further hedge legs ran on the caller's own thread for up to 30 s. Hedge legs now run on a pool of their own, sized from the limit on legs left running (256) plus headroom, with idle threads retiring after a minute. (#1451)
- The hash ring broke a tie between two equal scores with `String.compareTo`, which orders node names by UTF-16 code units, while the server and the other SDKs order them by UTF-8 bytes. The two orders differ for a name with a supplementary-plane character (U+10000 and up) against one with a character in U+E000..U+FFFF, so on a score tie, which needs two equal 64-bit scores and so is practically unreachable, the Java client could pick a different primary than the node. Names are now compared by their unsigned UTF-8 bytes. (#1495)
- `incr`, `decr`, `putIfAbsent`, `replaceIfPresent`, `replace` and `deleteIfMatches` threw `ConnectionLost` ("could not connect to ...: Connection refused") when the key's primary had died and discovery had already dropped it, where `set`, `get` and `delete` refreshed the node list and used the surviving owner. A failed dial was not marked as never sent, so the retry layer treated it like a lost reply and gave up without a refresh, and every call for such a key failed until the 30 s staleness refresh. A failure to obtain the connection at all is now marked never sent, and these commands refresh the node list and retry once on any `ConnectionLost` that is, as a touch already did; a request that may have reached the server is still never resent. (#1481)
- A forced node-list refresh (after an operation failed against a dead or wrong node) reused a refresh that was already in flight when the operation failed: that refresh had read discovery's list before the failure, so it could still name the dead node and the operation's one retry went back to it. A forced caller now reuses only a refresh that started after its failure, waits an older one out, and then runs or joins a fresh one. (#1582)
- A forced node-list refresh opened a new discovery connection for every failed operation: while discovery still listed a dead node, a caller looping over keys routed to it opened one connection per failure. A forced refresh now waits at least 200 ms after the previous refresh finished: a caller that fails inside that window reuses the refresh that just finished, and callers that waited behind an older refresh share one follow-up that starts when the window has passed. The 30-second staleness refresh is not throttled. (#1582)
- A redialed member connection was installed on the member object captured before the dial, without looking again at whether a concurrent node-list refresh had dropped that member or `close()` had run during the dial. The new connection then hung off a member nothing reached any more: its socket and reader thread stayed open until the server's idle timeout (about 60 s) and the forgotten-close tracker stayed incremented. The connection is now installed under the state lock after re-checking both; otherwise it is closed and the call ends in `AlreadyClosed`, or in a not-sent `ConnectionLost` when the member left the cluster. (#1543)
- In single-node and proxy mode, a request that `close()` had poisoned retried through the connection getter, which dialed and authenticated the node again (up to the 5 s connect timeout) before ending in `AlreadyClosed`; in proxy mode it also re-fetched the roster from discovery and dialed other proxies. With the node paused (SIGSTOP), a pending `get` returned `ConnectionLost` 5 s after `close()` had returned, instead of failing at once. The getter now checks `closed` before dialing, and re-checks it under the lock after the dial, closing the new connection if `close()` ran meanwhile. (#1542)
- A node-list refresh left a newly listed node out of the ring when its dial failed with a hard error (an unparseable address, or an endpoint that is not a cache node), while the other SDKs keep every listed node, so a Java client ranked the keys near such a node differently from every other client. The node is now installed as a member without a connection, with its reconnect cooldown armed with the hard error, as for a node whose dial failed softly. (#1541)
- `getMany` and `getManyAndTouch` replaced the wrong-node or connection-loss exception with an `UncheckedIOException` when one of the values already resolved was not valid UTF-8: the partial values were decoded strictly all at once, so the first binary value threw out of the `catch` that was converting `PartialWrongNode`, `PartialConnectionLost` or `PartialServerTooOld`, and the caller lost both the exception class and the other values. The partial values are now decoded one by one: a value that is not valid UTF-8 is left out of `partialValues` (`getManyBytes` still returns its bytes) and the `Partial*Strings` exception is thrown with the rest, as the TypeScript and Python SDKs do. (#1527)
- Response header lines were trimmed before parsing, so a header that broke the wire grammar was accepted: `V5` with no space after the marker, a trailing space or `\r` (`V 5 \r\n`), a tab, and on a tagged connection `S7` or `S 7 `. Only a doubled inner space was rejected. A header must now be the marker, one space, single-space separated fields and a bare `\n`; any other form is a `ConnectionLost` that poisons the connection, as in the Go and .NET SDKs. (#1998)
- A `delete` whose primary was dead but still listed by discovery failed after the node-list refresh without any other owner receiving the delete, since the other owners are sent it only after the primary answers: every replica kept the value, a `get` falling back to a replica on the dead primary returned it, and once discovery dropped the primary the replica was promoted holding it. When the primary leg finally fails with `ConnectionLost`, the other owners are now sent the delete, concurrently and awaited even with `fireAndForgetReplicas`, before the error is thrown (a failed leg counts in `replicaWriteFailures`). The caller still gets the error; a `W` answer is unchanged. (#2009)
- In a cluster an expiring `touch`, `getAndTouch`/`getAndTouchBytes`, `touchMany` or `getManyAndTouch` (`ttlSeconds == 0`) whose primary's reply was lost after the request was sent threw `ConnectionLost` without sending the touch to any other owner, since the other owners are sent it only after the primary answers: a `get` falling back to a replica returned the value the caller expired, and once discovery dropped the primary the replica was promoted holding it. Those keys' other owners are now sent the touch, concurrently and awaited even with `fireAndForgetReplicas`, before the error is thrown (a failed leg counts in `replicaWriteFailures`). A primary leg that never left (a primary dead but still listed by discovery, refused on the redial after the refresh) touches no other owner and throws its `notSent()` error unchanged, as the proxy does: nothing was expired, and the resend the error invites, once discovery has dropped the primary, still finds the value. A batch decides this per key, and its error is never `notSent()` when one of its keys was sent and lost. The caller still gets the error; a `W` or `En` answer is unchanged. (#2053, #2146)
- With `readRepair`, a read that raced a `delete` could write the deleted value back to the primary for 60 s. A delete reaches the other owners only after the primary has answered, so for about one round trip the primary misses while a replica still hits; the read repaired the primary from that replica, and every client then read the deleted value. The background repair now waits about one round trip (the missed primary read's time, clamped to 5-50 ms), then rechecks that the primary still misses and the replica that hit still returns the same bytes, and writes only if both hold. The window is narrower but not closed; the README's "Read repair" section says what remains. (#2008)

## [0.6.2] - 2026-11-03

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.1] - 2026-11-02

### Fixed

- With `readHedgeAfter` set, a hedge leg reported its outcome through a
  map and a queue that each allocate a node, so an `OutOfMemoryError` at
  that moment could still leave the reading thread waiting forever for the
  last leg. Reporting is now an array store and a semaphore release, which
  allocate nothing, and the final wait is bounded (twice the longest a leg
  can take: two dial-plus-request attempts, plus a pool-queue allowance), so
  a leg that ends without reporting fails the read with a
  `NanocachedException` instead of parking the caller (#1265).
- With `fireAndForgetReplicas`, the background replica legs of `delete`,
  `touch`, `getAndTouch`, `incr`/`decr`, `replace`/`cas`, `deleteIfMatches`
  and the batch `touchMany`/`getManyAndTouch` read the caller's key and
  namespace arrays when they ran, after the call had returned. A caller
  that overwrote those buffers right after the call made the replica
  delete, touch or store a different key. Each leg now gets its own copy of
  both; nothing changes with the option off (#1255).
- With `readHedgeAfter` set, a hedge leg that could not allocate its
  outcome object while recovering from an `OutOfMemoryError` could still
  leave the reading thread waiting forever, because the fallback outcome
  was built at that very point. The fallback is now allocated once, up
  front (#1248).
- `reconnectCooldown` and `readHedgeAfter` accepted any positive `Duration`.
  One beyond about 292 years failed later, at `connect`, with a bare
  `ArithmeticException`, and a large cooldown wrapped the nanosecond
  deadline so it was already over when read. Both setters now reject a
  duration above one year with an `IllegalArgumentException` (#1239).
- A request retrying while `close()` ran could still dial and authenticate
  a new connection to the node (up to the 5 s connect deadline) before
  failing with `AlreadyClosed`, leaving the node with one extra short-lived
  connection. The redial now checks that the client is closed before
  dialing (#1229).
- An `Error` (`OutOfMemoryError`, a `LinkageError`, an `AssertionError`
  under `-ea`) thrown by one of the parallel legs of `getMany`, `setMany`,
  `touchMany`, `clear`, or by a replica leg of a single-key write reached
  the caller as a `CompletionException`. It is now thrown as itself, after
  the remaining legs have been drained, as a hedged read already did
  (#1215).
- With `fireAndForgetReplicas`, the background replica leg of `set` and of
  the batch `setMany*` calls copied the value but still read the caller's
  key and namespace arrays when it ran. A caller that overwrote those
  buffers right after the call returned made the replica store the value
  under a different key or namespace. The leg now gets its own copies of
  both (#1199).
- `client.namespace(byte[])` kept the caller's array by reference, so
  overwriting the buffer afterwards silently re-scoped the handle: later
  calls hashed to a different owner and carried a different namespace in
  their frames. The handle now keeps its own copy, as its `namespace()`
  getter already returned one (#1181).
- With `readHedgeAfter` set, a read could block its calling thread forever
  when a hedge leg threw an `Error` (`OutOfMemoryError`, a `LinkageError`
  after a redeploy, an `AssertionError` under `-ea`): the leg recorded no
  outcome, so the caller kept waiting for an answer that never came. The
  leg now always reports back and the `Error` is rethrown to the caller as
  itself (#1150).
- With `readRepair`, the background write that repairs the primary after a
  replica answered a miss used the caller's own namespace and key arrays
  and the very `byte[]` that `getBytes` returns (when compression is off),
  and it runs after the call has returned, so reusing the key buffer or
  editing the returned value in place made the primary store the repair
  under a different key or with the edited bytes, for 60 seconds. Unlike a
  fire-and-forget replica leg this happens whether or not
  `fireAndForgetReplicas` is set. The repair now takes its own copy of
  namespace, key and value (#1288).

## [0.6.0] - 2026-11-01

### Fixed

- The Javadoc build failed with `reference not found` on a `{@link}` to a
  private comparator in `HashRing`, which stopped the Maven Central publish of
  this release: the publishing plugin stopped disabling DocLint in its 0.35
  release, so the broken reference became an error. The comment now names
  the comparator in plain code font. No API or behaviour change.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Fixed

- `touch`, `getAndTouch`, `touchMany` and `getManyAndTouch` with `ttlSeconds`
  `0` no longer lose the value when the primary has to be rerouted. The
  plain `t ... 0` legs went to the other owners at the same time as the
  primary's; if the primary then could not be dialled or answered `W`, the
  retry over the refreshed ring reached a replica that had already expired its
  copy and answered `N`, so `getAndTouch` / `getManyAndTouch` returned a miss
  for a key that existed and `touch` returned `false`. With `0` the primary is
  now sent its leg alone (in a batch: the primary legs of both passes), and the
  other owners are touched once it has answered `S`, `V` or `N` (in a batch: one
  fan-out at the end, for the keys a primary answered); an attempt whose primary
  failed or answered `W` touches no replica. These replica legs therefore run
  after the primary's answer, outside the pipelined-order guarantee, the same
  class as the existing retry paths; a positive TTL and `REMOVE_TTL` still go to
  every owner at once.
- `touch`, `getAndTouch`, `touchMany` and `getManyAndTouch` raise
  `ServerTooOld` only for a node's `En`. A bare `E` (`E\n`, or `E <tag>\n`
  from `nanocached-proxy`, which sends it when a `ttlSeconds` `0` touch's
  outcome is unknown or a request failed transiently) used to be reported as
  "server too old, upgrade every node"; it is now the `ConnectionFailed` every
  other command raises for it, a failure after the frame was written, so a
  `ttlSeconds` `0` touch is not resent.
- The documentation of `touchMany`, `getManyAndTouch` and
  `PartialConnectionFailed*` now says that with `ttlSeconds` `0` the keys a
  connection failure leaves unresolved include keys whose frame was sent and
  whose outcome is unknown, not only keys that were never sent. They must not
  be sent again with `0`: the first attempt may have expired them, and a
  second one reads them as misses. No behaviour change.
- `getManyAndTouch` against a proxy no longer discards the hits the earlier
  chunks of a batch of more than 400 keys returned when a later chunk is
  answered `R` (the proxy's retryable error). It ends the batch with them
  attached, as a lost connection does: it throws `PartialConnectionFailed*`
  whose cause is the `RetryableError`; with `ttlSeconds` `0` those values
  were consumed and could not be read again. An `R` means the chunk was not
  applied, so it is never counted as possibly applied. A first chunk
  answered `R` still throws the bare `RetryableError`, as does `touchMany`.
- `touch` and `getAndTouch` no longer redial and send the frame again to a
  replica that answers `En`. The primary leg already stopped at once; the
  replica leg took a second dial for the same answer on every call against a
  node that predates `t`.
- In a cluster, `getManyAndTouch` no longer discards the hits other
  primaries returned when one primary answers `En` to `y`. It throws
  `PartialServerTooOldStrings` (`PartialServerTooOld` for the `byte[]` map,
  `PartialServerTooOldRaw` for the positional form), subclasses of
  `ServerTooOld`, with them in `partialValues`; with `ttlSeconds` `0` they
  were consumed on the nodes and could not be read again. `ServerTooOld` is
  no longer `final`. `touchMany` still throws the plain error.

### Added

- `touch(key, ttlSeconds)` replaces an entry's TTL in place and returns
  whether the key existed; `getAndTouch(key, ttlSeconds)` and
  `getAndTouchBytes` read the value and replace the TTL in one step. All
  three are on `Namespace` too. `ttlSeconds` has no default: the new
  constant `NanocachedClient.REMOVE_TTL` removes the TTL and `0` expires
  the entry at once (the opposite of `set`, where `0` means no expiry).
  They are idempotent, so unlike `incr` and the compare-and-set family a
  lost reply is retried; they go to every owner (`getAndTouch` asks only
  the primary for the value). Against a node that predates the command
  they throw the new `NanocachedException.ServerTooOld`. Needs a server
  release that includes the `t` command.
- `touchMany(keys, ttlSeconds)` and `getManyAndTouch(keys, ttlSeconds)`
  (with `getManyAndTouchBytes`, positional `byte[][]` forms of all three,
  and all of them on `Namespace`) are `touch`/`getAndTouch` for a list of
  keys, in one round trip per involved node. `touchMany` returns a map of
  key to whether it existed; `getManyAndTouch` returns the hits, as
  `getMany` does. One TTL for the whole batch, with the meaning and no
  default of `touch`. Every owner is sent the batch; only a key's primary is
  asked for the value, so a node that is primary for some keys and a replica
  for others receives two frames. `getManyAndTouch` fails like `getMany`
  (partial results attached); `touchMany` throws a plain `WrongNode` or the
  connection failure. Needs a server release that includes the `y` command;
  against a node that has `t` but not `y` they throw `ServerTooOld` whose
  new `command()` is `"y"`.

## [0.4.8] - 2026-10-21

### Fixed

- The request-timeout expiry decides again, under the deadline lock,
  whether the deadline it was started for is still the current one
  before closing the connection: a response that landed between the
  watchdog's check and the expiry thread starting re-arms or clears
  the deadline, and the expiry used to close that answering connection
  anyway. If the expiry thread cannot be started, the watchdog expires
  the deadline itself instead of leaving the stalled requests unbounded.

- A node at its connection limit, which answers `B` and closes, is
  reported as busy (`NanocachedException.ConnectionFailed`, naming the
  limit) after one dial. The two-byte reply used to end the three-byte
  identity read short, which was taken for a legacy server's door-slam,
  so the dial was retried with the two lesser `A` forms and came out as
  a closed connection.
- A connection costs one platform thread, its reader, instead of two.
  Every connection carried a request-timeout watchdog thread of its own,
  parked between requests, so a client connected to a roster of N nodes
  held 2N threads (20,062 threads and 1 GiB of RSS at N = 10,000). One
  scheduled-executor thread per process now watches every connection's
  deadline; the timeout itself, its error and its effect on pending
  requests are unchanged.

- The error for a namespace, key or value over the request limit names
  the limit ("the server accepts requests of up to 1 MiB") instead of a
  server source constant and file (#734).
- A `String` key, namespace or value that is not well-formed UTF-16 (a
  lone surrogate) now throws `IllegalArgumentException`. Before,
  `String.getBytes(UTF_8)` silently encoded the lone surrogate as `?`,
  so `"x\uD800"` and `"x?"` were the same cache entry (#731).
- `getMany`/`getManyBytes` fetch a repeated key once. A list of many
  copies of one key used to be sent as one `m` frame per 400 copies with
  every frame's reply retained until the call returned, so about 60 KB
  of request could hold hundreds of MB of replies (#698).
- `setMany`/`setManyBytes` in cluster mode retry only the legs that
  failed: a key whose primary leg failed used to be re-sent to every
  owner after the refresh, including a replica that had already stored
  it (#720). And a key whose primary could not be reached at all (no `W`
  was ever received) now throws
  `NanocachedException.PartialConnectionFailedSet`, with the keys whose
  primary acknowledged in `succeededKeys`, instead of `WrongNode` (#722).
- Forced node-list refreshes are single-flight: callers that hit a dead
  node at the same time used to run one full refresh each, one after
  another behind the refresh gate; a forced caller now reuses a refresh
  that finished while it waited (#721).
- The identify exchange of every dial (connect, redial and refresh) has
  one absolute deadline, the 5-second connect timeout, enforced by a
  watchdog that closes the socket — including through the TLS handshake.
  The per-read socket timeout it used alone let a peer that sent one
  byte every few seconds hold `connect()`, and every caller waiting
  behind a refresh, for minutes (#707).
- Concurrent decompressions are bounded by a client-wide budget (256 MiB
  of in-flight DEFLATE output; each decompression reserves the 64 MiB
  per-value cap while it runs), so N concurrent reads of a value that
  inflates to the cap no longer hold N × 64 MiB at once (#712).
- A request that timed out is no longer redialed and resent once: the
  peer was reachable and simply did not answer, so the resend waited out
  a second full deadline — a cluster `set` whose replica had stopped
  reading took 60 s instead of 30 s (#725).
  `NanocachedException.ConnectionFailed#timedOut()` tells such a failure
  apart.

## [0.4.7] - 2026-10-19

### Fixed

- `getMany`/`getManyBytes` in cluster mode now read a key from its next
  owner when its primary cannot be reached at the connection level, the
  same walk a single `get` already did (#623, the Java part of #616).
  Before, the batch sent every key to its primary only, retried the same
  primary once after a refresh, and then threw
  `NanocachedException.PartialWrongNode` for keys that nothing had
  answered `W` for — seen in the field as a client that could not verify
  one node's rotated TLS certificate failing a bulk read although the
  other owner held every key. Keys whose every owner is unreachable now
  throw `NanocachedException.PartialConnectionFailed` (or the bare
  connection failure when nothing resolved) instead of a wrong-node
  exception.

## [0.4.6] - 2026-10-17

### Fixed

- A `RuntimeException` thrown on a connection's reader thread now poisons
  the connection at once, with the exception as the cause of the
  `ConnectionFailed` every pending request gets. Before, only `IOException`
  and `NanocachedException` were caught there: any other exception ended
  the reader thread through the JVM's default uncaught-exception handler
  with the socket still open, and every pending request waited for the
  request watchdog (30 s) to time it out. No such exception is known to be
  thrown by the response parser; this closes the hole the Python SDK's
  read loop already guards (#600).

## [0.4.5] - 2026-10-15

### Fixed

- A request blocked mid-write no longer stalls the reader thread. The writer
  held the connection monitor across the socket write, and the reader needs
  the same monitor to hand each response to its caller, so large values in
  both directions on one connection (a server that has stopped reading while
  it is blocked writing responses) deadlocked until the 30 s request timeout
  dropped the connection, failing every pending request. A writer lock now
  serializes tag claim, enqueue and write, and the monitor is released before
  the write, as in the Go and Rust SDKs.
- `NanocachedClient`: the cluster ring and replication count are now
  `volatile`. They are written under the client's state lock by a roster
  refresh but read lock-free on the request path, so a request thread could
  keep routing by a stale ring.
- Hedged reads: a hedge leg is now submitted to the leg pool after the
  client's hedge-registration lock is released. With the pool saturated the
  submitting thread runs the leg itself, and that whole read round trip used
  to run holding the lock, blocking every other hedged read and `close()`.
- A node-list refresh now dials newly listed nodes concurrently, in waves of
  at most 16, instead of one at a time under the refresh lock, so k
  unreachable new nodes no longer stall every caller for k connect timeouts.
  A new node that cannot be reached is kept as a member without a connection
  (reconnect cooldown armed, redialed on first use), as at connect time and
  in the other SDKs, so the ring matches its peers' instead of dropping it.
- Keep-alive pings run concurrently on a small pool (16 threads) instead of
  one after another on a single thread, with at most one ping in flight per
  connection. One half-open node used to hold its ping for the 30 s request
  timeout and delay the pings to every other node until about 60 s idle, the
  server's idle limit (issue #192).
- Host name resolution is now bounded by the 5 s connect deadline. A stalled
  DNS server used to hang a dial outside that deadline, because
  `new InetSocketAddress(host, port)` resolved on the calling thread; a lookup
  that times out now fails the dial like an unreachable address. IP literals
  are not resolved.

## [0.4.4] - 2026-09-09

No changes. Version aligned with the rest of the project: from 0.4.4 on,
every release ships the server, the six SDKs and the seven framework
adapters at one version, whether or not a component changed.

## [0.4.2] - 2026-09-07

### Changed

- **Breaking:** `connect()` now rejects `readHedgeAfter` combined with
  `viaProxy(true)` and `ca` combined with `tls(false)` with an
  `IllegalArgumentException`. Both combinations were previously accepted
  and silently inert (a proxy connection has no replica to hedge to; a CA
  file is only read over TLS, so the client connected in plaintext). A
  caller that toggles `viaProxy` per environment must now also leave
  `readHedgeAfter` unset there (issue #488).

### Fixed

- `incr`/`decr`, the compare-and-set operations and `deleteIfMatches` are
  now retried after a redial when a write or flush failure proves the frame
  never reached the server, as the Go SDK already did. Previously any write
  failure was treated as ambiguous and never retried. A failure after the
  frame was handed over in full is still never replayed, so none of these
  can be applied twice (issue #484).
- The replica-writer pool is now bounded (threads and queue). Previously a
  burst of synchronous-fallback or batched owner legs could queue without
  limit; on overflow the submitting thread now runs the task itself, and a
  shut-down pool still rejects work so the `close()` race handling is
  unchanged (issue #486).
- Reconnect cooldown entries are now dropped once their window has passed
  whenever a new cooldown is armed. In proxy mode nothing else pruned that
  map (issue #486).
- Fire-and-forget replica writes and read repair now run on their own pool,
  sized to the permit count, instead of sharing the replica-writer pool. A
  burst of synchronous or batched legs filling that shared queue could make
  a `set()` with `fireAndForgetReplicas(true)` run its replica leg inline
  and block the caller until the replica acked (measured 308 ms against a
  replica that delayed its ack by 300 ms) (issue #500).

## [0.4.1] - 2026-09-05

### Fixed

- Documentation only (issue #478): the read-repair doc comments and README
  no longer describe the write-back as uncapped and undrained (it shares the
  fire-and-forget replica budget and `close()` drains it), and stale
  comments were corrected. No behavior change.

## [0.4.0] - 2026-09-05

### Added

- Namespaces (issue #105): `client.namespace(String)` and
  `client.namespace(byte[])` return a lightweight `Namespace` handle scoped
  to a flat, opaque byte-string namespace. The same key under two
  namespaces, or under none, is a wholly independent entry. The handle
  exposes the same `get`/`getBytes`/`set`/`delete` surface as the client
  (and, from the features below, the bulk, counter, compare-and-set and
  `clear` operations) with identical routing, replication, hedging,
  `WrongNode` retry and compression behavior. It shares the client's
  connections and raises `AlreadyClosed` once the client is closed. An empty
  namespace is equivalent to the client itself. A non-empty namespace uses
  new wire frames and so needs a namespace-aware server; the default
  namespace keeps sending the legacy frames and its key placement does not
  move. `HashRing.owners(byte[] namespace, byte[] key, int replicas)` is a
  new overload; the existing two-argument form is unchanged.
- Namespace clear and flush (issue #106): `Namespace.clear()` drops every
  entry in that namespace and `NanocachedClient.clearAll()` flushes every
  namespace, the default one included. Both fan out to every known node and
  succeed only once all of them have acknowledged. If a node fails, the node
  list is refreshed once and the whole fan-out is retried; a node that
  still fails raises an exception naming it, never a silent partial clear.
  Both are idempotent, so a caller can simply retry.
- SDK proxy mode (issue #122): `Options.viaProxy(true)` connects through a
  `nanocached-proxy` tier instead of joining the cluster. `addresses` still
  names discovery servers; `connect()` fetches the proxy roster and lands on
  one proxy chosen at random, failing over through the rest of the roster.
  There is no ring and no per-node connection. If the connection is lost,
  the same proxy is redialed first and only then is the roster re-fetched.
  Pointing it at an address that identifies as a cache node fails
  `connect()` fast. Off by default.
- Retryable status `R` (issue #125): the handshake now declares that the
  client understands a transient-failure reply, falling back transparently
  to the older handshakes against older servers. A request answered `R` is
  retried on the same connection up to twice more (50 ms, then 100 ms
  apart); if the third attempt still answers `R` it fails with the new
  `NanocachedException.RetryableError`. The connection is never closed or
  redialed for this, and stays usable. Every `R` received is counted in the
  new `stats().transientRetries()` component of `ClientStats`.
- `incr`/`decr` (issue #129): atomically adds a signed `long` delta to an
  integer counter and returns the new value as an `OptionalLong`, empty on a
  missing or expired key. A stored value that is not a plain decimal
  integer, or a delta that would overflow `long`, raises the new
  `NanocachedException.NotNumeric`. In cluster mode the primary owner
  applies the delta and its literal result is forwarded to replicas as an
  ordinary set, so replicas stay byte-identical to the primary. A counter is
  as volatile as any entry: eviction and TTL expiry reclaim it, so it suits
  rate limiting and approximate counts, not durable ones. A client built
  with `compress(true)` rejects `incr`/`decr` before any I/O with the new
  `NanocachedException.CompressionIncompatible` (issue #321), since the
  protocol cannot tell a compressed value from a counter.
- Compare-and-set (issue #141): `putIfAbsent`, `replaceIfPresent`,
  `replace(key, token, newValue)` and `deleteIfMatches(key, token)`, each
  returning a `boolean` (a mismatch is `false`, not an exception), plus
  `getWithToken` returning a `CasEntry(value, token)`. The token is a digest
  of the key's exact stored bytes taken from the read, not a copy of the
  value, so it stays correct with compression enabled.
  `NanocachedClient.contentDigest(byte[])` computes one directly. As with
  `incr`, only the primary evaluates the condition and replicas receive the
  resulting state. This is not a distributed lock: eviction can still
  reclaim a key and let two callers both believe they acquired it.
- Multi-get and multi-set (issue #151): `getMany`/`getManyBytes` and
  `setMany`/`setManyBytes`, with `String`/`Map` forms and, from issue #160,
  positional `byte[][]` forms (`getManyBytes(byte[][])` and
  `setManyBytes(byte[][], byte[][], long)`). Keys are grouped by owner into
  one frame per node, large batches are split transparently (at 400 keys,
  and also by cumulative request bytes so no frame exceeds the server's
  request limit), and each key's outcome is independent. Hedged reads and
  read repair do not apply to batches.
- Partial-failure exceptions for batches. A key still routed to the wrong
  node after the one refresh-and-retry raises `PartialWrongNode` (byte
  values, `getManyBytes`), `PartialWrongNodeStrings` (`getMany`) or
  `PartialWrongNodeRaw` (positional `getManyBytes`, with
  `unresolvedIndices`); all three extend `WrongNode`, so existing
  `catch (WrongNode)` code keeps working. They are separate concrete classes
  because a Java `Throwable` cannot be generic. `setMany` and `setManyBytes`
  throw a plain `WrongNode`.
- A connection failure on a later chunk of a multi-chunk batch, after the
  client's own retry, no longer discards the earlier chunks' results (issue
  #411). It raises `PartialConnectionFailed`, `PartialConnectionFailedStrings`
  or `PartialConnectionFailedRaw` for gets (carrying `partialValues`, plus
  `unresolvedIndices` for the positional form) and
  `PartialConnectionFailedSet` or `PartialConnectionFailedSetRaw` for sets
  (carrying `succeededKeys` or `succeededIndices`). All extend
  `ConnectionFailed`, which is no longer `final`. A failure on the first
  chunk still raises a plain `ConnectionFailed`.
- `ConnectionFailed.notSent()` reports whether the failed request provably
  never reached the server (issues #225, #484).

### Changed

- Non-idempotent operations (`incr`/`decr`, compare-and-set,
  `deleteIfMatches`) are never blindly replayed after a connection failure.
  If the primary applied the operation and the reply was lost, the call
  throws `ConnectionFailed` instead of resending and double-applying an
  increment or reporting a succeeded compare-and-set as a mismatch. A
  redial and retry happens only when the request provably never reached the
  wire (issue #225).
- Every integer parsed off the wire (value and multi-op lengths and counts,
  TTLs, tags, discovery counts, lengths and ports, proxy-roster counts) now
  accepts ASCII digits only. A leading `+`, whitespace or any other
  character poisons the connection. The counter body of `incr`/`decr`
  keeps its single optional leading `-` (issue #462).

### Fixed

- Duplicate node names in a discovery roster are now deduplicated (first
  occurrence wins) in `HashRing` and in the initial connect and refresh
  paths. A repeated name was previously dialed twice, leaking the first
  connection, and scored once per slot in the ring (issue #461).
- Hedged reads: the number of losing hedge legs left detached is now capped
  (32). Sustained hedging against one persistently slow owner could
  previously accumulate one detached leg per hedged call; past the cap the
  losing legs are joined synchronously (issue #276).
- A hedge leg can no longer be registered after a concurrent `close()` has
  drained the hedge set, which surfaced as a spurious mid-request exception
  from a leg `close()` never awaited (issue #91).
- `close()` now waits for an in-flight synchronous replica leg, bounded by
  the request timeout, instead of tearing down the connection it was reading
  after a fixed 5 seconds (issue #97).
- A background (`fireAndForgetReplicas`) replica leg no longer reads the
  caller's own `byte[]` when compression is off: a caller that reused or
  mutated its array after `set()` returned could change what a replica
  stored. Background legs now write from a defensive copy (issue #326).
- A `getManyBytes` racing `close()` could leak a raw
  `RejectedExecutionException` out of the public API. It now falls back to
  running the leg inline (issue #277).
- A multi-get now drains every owner leg instead of stopping at the first
  failure, so a second leg's genuine bug is no longer hidden. The same
  first-failure-wins draining now applies to multi-set and to
  `clearAll()`, which previously kept only the last failing leg's bug
  (issues #230, #233).
- A `DecompressionFailed` from a concurrent multi-get leg is no longer
  miscounted in `stats().backgroundWriteBugs()` (issue #413).
- Bulk reply and decompression bounds, against a malicious or compromised
  node. A multi-get reply is poisoned if its entries total more than
  64 MiB (issue #179). Cumulative decompressed output across one multi-get
  is capped at 256 MiB, charged before the check so the crossing entry is
  caught, and applied only when compression is enabled (issues #386, #410).
- Bootstrap no longer sizes its dialer pool to the discovery roster
  (up to 65,536 entries). It is capped at 16 threads and dials a large
  cluster in waves, instead of dying with `OutOfMemoryError: unable to
  create native thread` (issue #178).
- Proxy mode: a failover to a different proxy now drops the abandoned
  proxy's reconnect-cooldown entry, and prunes the map against the fresh
  roster, so a churning proxy fleet no longer grows it without bound
  (issue #296).

## [0.3.0] - 2026-08-22

Aligned release of the server and all six SDKs. Server-side, this release
fixes the cluster data-loss and availability bugs found in the v0.2.0
end-to-end run (issues #61-#63, #66) and changes the discovery heartbeat
acknowledgment so nodes learn of evictions: upgrade nodes before discovery
servers.

### Added

- Hedged reads: `Options.readHedgeAfter(Duration)` sends a read to the next
  owner as well once the primary has been silent for that long (and to one
  more owner per further interval), taking the first answer. A hit from any
  owner is final; a miss is final only from the primary, so hedging never
  turns a hit into a miss. A `WrongNode` answer propagates as on the
  normal read path. Off by default (`null`), a non-positive duration is
  rejected, and it needs a replication factor of at least 2. The losing leg
  is never cancelled; it finishes on a background executor and is drained by
  `close()` (issue #64).

### Changed

- `DiscoveryBusy`'s message no longer claims the replica is "warming up
  after a restart": `B` is also what a replica whose replication factor
  disagrees with the cluster's answers (issue #68).

### Fixed

- `connect()` no longer fails outright because one node discovery lists is
  unreachable, typically one that just died and has not yet left discovery's
  liveness window. Every listed node is dialed, and one that cannot be
  reached is installed as a member without a live connection and with its
  reconnect cooldown armed, so its keys fail over per request. Only a
  cluster with no reachable node at all still fails `connect()` (issue #67).

## [0.2.0] - 2026-08-22

First aligned release of the server and all six SDKs at one version. 0.1.x
were pipeline-validation releases; as a pre-1.0 line, breaking changes ship
without a deprecation cycle and are listed below.

### Added

- Response tags: a client that authenticates with `A <len> T` has each
  request's tag echoed on every response, and the read loop verifies the
  pairing before dispatching, so a desynced stream poisons the connection
  instead of resolving queued requests with wrong values. Against a server
  that predates this, the client transparently redials with the untagged
  protocol once (issue #35).
- `NanocachedException.AuthenticationFailed`: a rejected secret (none
  configured against a server that requires one, or a wrong one) is now
  matchable instead of requiring a string match on the message (issue #47).
- `Options.reconnectCooldown(Duration)`: after a redial to an address fails,
  the address is treated as down for this long (default 1 s) and requests
  routed to it fail immediately with the original dial error instead of each
  paying another connect timeout. `Duration.ZERO` means the default and a
  negative or null duration is rejected;
  `Options.disableReconnectCooldown()` turns the cooldown off.
- `client.stats()`, returning a `ClientStats` record of monotonic counters
  for failures the client swallows by design: `replicaWriteFailures`,
  `readRepairFailures`, `refreshFailures` and `backgroundWriteBugs` (a
  programming bug in background-write handling, which must never increase
  and is also logged to stderr).
- A progress-based in-flight request timeout (30 s), armed when the pending
  queue goes from empty to non-empty and re-armed on each response. A
  half-open server that stays silent after authentication no longer hangs
  `get`/`set`/`delete` and everything pipelined behind them; on expiry the
  connection is poisoned and the redial/retry layer takes over. An idle
  connection is never closed by it (issue #42).

### Changed

- **Breaking:** TLS connections now verify that the server certificate was
  issued to the host being dialed (HTTPS-style endpoint identification).
  Previously only the certificate chain was checked, so a certificate from a
  trusted CA for any other name was accepted. A server certificate whose
  names do not cover the dialed host or IP will now fail to connect.
- Empty keys, and keys or key-plus-value pairs too large for one request,
  are now rejected with an `IllegalArgumentException` before any I/O. The
  server silently closed the connection on such requests, which poisoned
  every in-flight request sharing it.
- `Options.authSecret(null)` throws `IllegalArgumentException` instead of a
  `NullPointerException`, and `authSecret("")` is treated as no secret
  instead of being sent as a zero-length secret that the server rejects
  without replying (surfacing as an opaque `ConnectionFailed`).
- A negative `compressionThreshold` is rejected at `connect()`.
- Read repair no longer re-probes the primary on a clean miss, and its
  write-back now carries a 60 s TTL instead of none, so a repaired key can
  no longer resurrect expired data permanently.
- `HashRing.route` on an empty ring throws `IllegalStateException` instead
  of an index-out-of-bounds exception.
- The keep-alive ping key is now the reserved 21-byte `0x00` plus
  `nanocached-keepalive` instead of the single byte `0x00`, which is a valid
  application key whose LRU recency every tick silently refreshed.
- Failures swallowed by design (dead replica legs, read repair, refresh) are
  narrowed to the SDK's own exceptions and I/O errors, so programming bugs
  propagate instead of vanishing. An unexpected exception from a replica leg
  no longer replaces a successful primary result with a raw
  `CompletionException`: the primary's success wins, and the bug is counted
  and logged.

### Fixed

- Discovery replies are bounded: node-list responses are capped at 65,536
  nodes and 16 MiB in aggregate, header lines at 4 KiB (the discovery
  identify path previously had no cap and grew a buffer without bound), and
  a port outside the valid range is rejected as a `NanocachedException`.
  Malformed numbers in a discovery reply are wrapped in
  `NanocachedException` instead of leaking `NumberFormatException`.
- Decompressed output is capped at 64 MiB, so a tiny hostile or corrupt
  value with `compress(true)` can no longer expand into an arbitrarily large
  allocation. It surfaces as `DecompressionFailed` (issue #41).
- The identify exchange now has a read timeout. A peer that accepts the TCP
  connection but never answers hung `connect()`, redial and refresh forever
  (issue #40).
- A node-list refresh no longer dials newly listed nodes while holding the
  routing lock, where one unresponsive new node stalled all traffic for the
  whole dial.
- `close()` no longer races background replica writes: it acquires every
  background permit instead of snapshotting a task set, so a write that
  passed its closed check cannot register a new leg after the drain. Two
  concurrent `close()` calls no longer both run the teardown. The replica
  writer pool is bounded and awaited on close, and stale reconnect-cooldown
  entries are pruned.
- A failed `Connection` construction no longer leaks its socket or its slot
  in the open-target counter, and connection fields are `volatile` for
  cross-thread visibility.
- Untagged fixed-length responses now have their trailing LF verified.

## [0.1.1] - 2026-08-20

- First tag-driven release of the aligned SDK line (see the repository
  release history for earlier changes).

[Unreleased]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.8.0...HEAD
[0.8.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.7.0...sdk/java/v0.8.0
[0.7.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.6.2...sdk/java/v0.7.0
[0.6.2]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.6.1...sdk/java/v0.6.2
[0.6.1]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.6.0...sdk/java/v0.6.1
[0.6.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.5.1...sdk/java/v0.6.0
[0.5.1]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.5.0...sdk/java/v0.5.1
[0.5.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.8...sdk/java/v0.5.0
[0.4.8]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.7...sdk/java/v0.4.8
[0.4.7]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.6...sdk/java/v0.4.7
[0.4.6]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.5...sdk/java/v0.4.6
[0.4.5]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.4...sdk/java/v0.4.5
[0.4.4]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.2...sdk/java/v0.4.4
[0.4.2]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.1...sdk/java/v0.4.2
[0.4.1]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.4.0...sdk/java/v0.4.1
[0.4.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.3.0...sdk/java/v0.4.0
[0.3.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.2.0...sdk/java/v0.3.0
[0.2.0]: https://github.com/nanocached/nanocached/compare/sdk/java/v0.1.1...sdk/java/v0.2.0
[0.1.1]: https://github.com/nanocached/nanocached/releases/tag/sdk/java/v0.1.1
