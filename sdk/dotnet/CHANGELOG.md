# Changelog

All notable changes to the .NET SDK (NuGet package `Nanocached`) are
documented here. The format follows [Keep a
Changelog](https://keepachangelog.com/en/1.1.0/); versions follow the
`sdk/dotnet/vX.Y.Z` tags. From 0.4.4 on, every minor or major release ships
the server, the six SDKs and the seven framework adapters at one version,
whether or not a component changed; a patch release may ship only some of
them, an SDK always together with its language's adapters. There is no
`sdk/dotnet/v0.4.3` tag: 0.4.3 was a server-only release.

## [Unreleased]

## [0.8.0] - 2027-01-01

### Changed

- The 30-second staleness refresh of the node list runs in the background: the operation that finds the list stale starts it and goes on with the list it has, instead of waiting for discovery. After a long idle period the first operations are therefore routed by the old list; a node that no longer owns the key answers `W`, which refreshes and retries as before. `ClearAsync` and `ClearAllAsync` still wait for the refresh, as do the operations that cannot be sent twice (`IncrAsync`/`DecrAsync`, the compare-and-set calls and a touch with TTL 0). (#2518)
- A replica leg of a write that a node answered `W` (it no longer owns the key by its own view of the membership) was only counted in `ReplicaWriteFailures`, so an owner the current node list names could be left without the write until the next one. Before the call returns, the client now forces a node-list refresh and sends the same write to every owner of the refreshed list it has not sent it to yet: `SetAsync`, `DeleteAsync`, `TouchAsync`, the replicated result of `IncrAsync`/`DecrAsync` and of the CAS methods, and each key of `SetManyAsync` and `TouchManyAsync`/`GetManyAndTouchAsync`, per added owner in batched frames once the passes are over (with `FireAndForgetReplicas`, in the background leg, which still waits for the primary's answer, or for the batch's passes, before it sends anything). The owners already sent to are shared by every leg of the call, so two refusing replicas do not both send to the same owner, and when the primary failed too no follow-up is sent: the call is retried over the refreshed list, which reaches those owners itself. One round; a follow-up that fails is counted in `ReplicaWriteFailures` and never fails the call, and an unexpected error in one is only logged. No API change. (#2308)

### Fixed

- `IncrAsync`/`DecrAsync`, the compare-and-set calls (`PutIfAbsentAsync`, `ReplaceIfPresentAsync`, `ReplaceAsync`, `DeleteIfMatchesAsync`) and a touch with TTL 0 failed with `ConnectionLostException` (outcome unknown) during a graceful scale-in or rolling restart: a node-list refresh closed the connection of a node that had left the list at once, also while such a request was waiting on it for the `W` the leaving node was about to answer, and a request of this kind is not sent twice. The refresh now fails only the requests in flight that can be sent again (they are routed by the new list, as before) and keeps the connection open until the last request that cannot has its reply, so its `W` is read and the call runs on the new owner. Any other answer from the node that left still ends the call with `ConnectionLostException`, as before: the new list's owners would not hold what that node applied. No new request is sent on that connection, `Close()` still closes it at once, and a node that never answers ends the call with the request timeout (a `ConnectionLostException` with `TimedOut`, after 30 seconds without a reply on the connection) instead of at the refresh. While such a request keeps the connection open, a request whose frame is still being written to a node that has stopped reading, and the ones queued behind it, wait until the request timeout ends the connection. (#2711)
- With `Compress`, only three compressed values were decompressed at once per client, not the documented four: the budget was a flat 256 MiB, and each decompression reserves 64 MiB + 1 byte (the byte that tells a value of exactly the cap from a decompression bomb), so a fourth concurrent compressed read waited for another to finish. The budget is now 4 × (64 MiB + 1 byte). (#2621)
- `ConnectAsync` failed when one listed node rejected the secret, or its address was now used by a discovery server still warming up, although another node was reachable. Such a node is now kept in the ring as a dead member and redialed after the reconnect cooldown, like an unreachable one and as in the other SDKs, so a secret that is wrong on only some nodes no longer shows up at connect time. With no reachable node, `ConnectAsync` still throws the last node's error, and a malformed address in the node list still fails it. (#2532)
- A write whose primary's address was now used by a discovery server that was still warming up, or that sent an invalid node list, failed with that server's error (`DiscoveryBusyException` for the first) until the next staleness refresh. The address now counts as no longer a cache node, as it already did for any other discovery server: the write refreshes the node list and is routed again. (#2532)
- When a node left the node list and returned while a redial to it was still running, a second connection to it was opened, and the redial that finished last replaced the live connection without closing it. `Close()` never saw the replaced one, which stayed open until the node's 60-second idle timeout. The connection already installed is now kept and the extra one is closed. (#2517)
- With `FireAndForgetReplicas`, the background replica legs of two writes to one key could reach the replica in reverse, even when the caller waited for the first write before starting the second. The replica then kept the older value, or no value when a delete was followed by a set, until the key's next write or its TTL, and `Stats()` showed nothing. A leg now leaves out every key that a later write, delete, expiring touch or clear has already been sent to that replica for. A call never waits for another's background leg. (#2551)
- With `FireAndForgetReplicas`, the background follow-up of a replica leg answered `W` could overwrite a newer write. It checked only which owners its own call had been sent to, so when a refresh made a new node the key's primary and the caller's next write had already been acknowledged by that node, the follow-up then sent it the older value (or the older delete, expiring touch or counter), which reads returned until the next write or the TTL. A follow-up now leaves out every key a later call has written, deleted, expired or cleared, and waits, in the background, for a later call that has not been answered yet. A call never waits for the follow-up of another. (#2516)
- A request whose socket write failed also raised `TaskScheduler.UnobservedTaskException` for the failure already reported to the caller or retried. (#2532)
- With `Compress` in a cluster, `GetManyAsync` and `GetManyBytesAsync` over keys on two or more nodes whose values did not decompress (values written without compression, for example) threw the `DecompressionException` of the first node and also raised `TaskScheduler.UnobservedTaskException` for each further node at a later garbage collection. Only the exception thrown to the caller is reported now. (#2613)
- `GetManyAsync` and `GetManyBytesAsync` could report a key as missing although its primary held it: when a node-list refresh dropped the owner a leg had failed on, the position of that owner was applied to the new owner list and the new primary was skipped. The owners already tried are now remembered by name. (#2516)
- `TouchAsync` and `GetAndTouchAsync` with `ttlSeconds` 0, and `DeleteAsync`, whose primary's reply was lost because a refresh dropped that node, sent the write to every current owner except the new primary, which kept serving the expired or deleted value. The node that lost the reply is now skipped by name. Read repair skips the node that answered the miss by name too, so it no longer passes over a node that became the primary during the read. (#2516)
- With several discovery addresses, one that accepts connections and does not answer (or drops packets) stalled every operation for 5 seconds at each staleness refresh. The refresh no longer holds operations, and it (like a forced refresh, and the failover to another proxy in proxy mode) starts from the address that answered last. (#2518)
- `GetManyAsync` replaced the message "could not reach any owner of N of M keys" with "connection lost partway through a chunked batch". It now keeps the message `GetManyBytesAsync` gives. (#2532)
- A batched `SetManyAsync`/`TouchManyAsync`/`GetManyAndTouchAsync` follows up a key a replica refused (or whose replica the refresh dropped) only when that key's primary answered it: stored it for a set; touched it, reported it missing, or (with a TTL of 0) lost the reply after the frame was sent for a touch. Before, a key whose primary failed both passes, or answered `En` to a touch, was followed up as well, also when `SetManyAsync` threw; after a further node-list change, such a follow-up could land after the caller's own retry of the key. Cancelling a batch still only abandons the wait, as for a single-key write: the passes, and the follow-up of the keys whose primary answered, run on. (#2343)
- A replica leg in flight to a node that had just left the cluster could fail with a connection error instead of that node's `W`: the node-list refresh that drops a departed member closes its connection, failing the requests waiting on it. Such a failure was only counted in `ReplicaWriteFailures`, so the owner that took the departed node's place never got the write (a delete issued about 0.1 s after a decommissioning node left reached only the other owner, and the deleted key was served again from the copy the node had handed off). A replica leg that fails with a connection error on a member the current list no longer names is now followed up like one answered `W`, for every write the `W` follow-up covers. A leg whose member is still listed (a dead node discovery has not dropped yet) is not. (#2332)
- With `FireAndForgetReplicas`, `Close()` (and `Dispose()`/`DisposeAsync()`) could take the primary's whole request timeout (30 s by default) when a replica leg of a call still in flight had answered `W` (or failed on a node the list had dropped) before the primary answered: the detached leg waited for the primary's answer to decide whether to follow up, and `Close()` waits for the detached legs before it closes the connections that would fail that primary. A detached follow-up still waiting for its primary (or for a batch's passes) now stops when `Close()` starts and sends nothing. (#2342)
- `SetManyAsync`, when it could not reach a key's primary, could give a replica's failure as the reason in the exception's message and `InnerException`. It now gives the primary's. (#2532)
- With `ReadRepair`, a background repair could replace a newer value with the replica's old one: a `SetAsync` the primary acknowledged after the repair had rechecked it was overwritten, and the primary served the old value for up to 60 seconds. The repair is now sent as a put-if-absent, so a primary that holds the key again keeps its value; that is not counted as a failed repair. A node that is no longer the key's primary refuses the repair, which counts as a failed repair and refreshes the node list. (#2601)
- With `FireAndForgetReplicas`, a write that failed after a node-list refresh had made another node the key's primary (a `DeleteAsync` whose reply the old primary lost and whose retry could not connect to the new one, for example) was recorded as sent to the new primary although nothing had been. A background replica leg of an earlier write still pending for that node was then left out, without counting in `ReplicaWriteFailures`, and the node kept what it held before both writes. A node is now recorded only when a frame is written to it, when an increment or compare-and-set succeeds on it, or when the reply to one sent to it is lost. (#2633)
- In proxy mode (`ViaProxy`), a request that was failing over to another proxy when `Close()` ran went on to dial the remaining proxies of the roster, so with proxies that accept connections and do not answer its caller stayed blocked for 5 seconds per proxy after `Close()` had returned. It now stops after the dial in flight and throws `AlreadyClosedException`, also when the last proxy dialed had refused the secret. (#2676)
- `GetManyAndTouchAsync`/`GetManyAndTouchBytesAsync` with a TTL of 0 on a client with `Compress` lost values that would have fitted: once one value took the response past its 256 MiB of decompressed values, every later value was left out too, although the touch had already expired it on the server. Now only a value that does not fit in what is left of the 256 MiB is left out, and the later ones that fit are returned. To keep the work bounded, the call stops decompressing once it has decompressed 512 MiB, counting the values it left out and what a failed decompression produced; the values after that point are still left out. A value whose stream is corrupt or ends part-way counts what it produced plus the read in which the error occurred, at most 64 KiB more than it produced. Before, a value that failed to decompress counted towards neither limit and the call went on decompressing every value. A call with another TTL still throws `DecompressionException`, and `GetManyAsync` is unchanged. (#2687)
- `JsonSerializer.Serialize` wrote `NanocachedClient.Options.AuthSecret` in clear, so a program that logged its options as JSON put the cluster's shared secret in its logs. It is now left out of what `System.Text.Json` writes, by reflection or from a source-generated context; the other options are unchanged, and reading the options from JSON still takes the secret. A program that saves its options by serializing them no longer gets the secret back.
- In a cluster, `GetAsync`, `GetManyAsync`, `GetWithTokenAsync` and their `Bytes` and `NanocachedNamespace` forms failed with `WrongNodeException` for several seconds after a node had been killed and started again on the same address, for every key whose primary it was, although a replica held the value: the new process answers `W` until discovery promotes it, the refreshed node list still named the old one, and the retry asked only that address again. When an owner answers `W` again after the refresh, the read now goes on to the next owner, and fails with `WrongNodeException` only when no owner gives an answer. (#2709)

## [0.7.0] - 2026-12-01

### Added

- Every public async method of `NanocachedClient` and `NanocachedNamespace`, and `ConnectAsync`, takes an optional trailing `CancellationToken cancellationToken = default`. Cancelling abandons the wait (`OperationCanceledException`) while the operation may still complete on the cluster; a token that is already cancelled sends nothing; a client that finishes connecting after a cancelled `ConnectAsync` is closed. Added now because a trailing parameter is a binary break once the API is frozen.
- `NanocachedClient` implements `IAsyncDisposable`; `DisposeAsync()` runs `Close()` on the thread pool.
- `ClientStats.BackgroundWriteBugs` counts an unexpected exception (a bug in the SDK, never an expected failure) that escaped a background replica write or a read-repair task, as the Java SDK's `backgroundWriteBugs` does. It must never increase. (#2194)

### Changed

- **Breaking:** `HashRing` and `DiscoveredNode` are now `internal`. No public member took or returned either.
- **Breaking:** `NanocachedClient.ClientStats` is now a sealed record class with `init` properties instead of a positional `readonly record struct`, so a new counter can be added in a minor release without breaking code that builds or deconstructs it. The four property names are unchanged; reading `client.Stats().ReplicaWriteFailures` and the like compiles as before.

### Fixed

- With `ReadHedgeAfter` and three or more owners, a hedge leg that failed at once (its node gone) while the primary was still silent did not start the next owner: that waited for the next hedge interval, so with replication 3, a 300 ms interval and the second owner's node down, a hit from the third owner took 623 ms. A failed leg now starts the next owner right away, as documented. A replica's provisional miss is unchanged: the next owner starts at once only when no other leg is in flight. (#2119)
- An unexpected exception escaping a read-repair task was counted in `ReadRepairFailures`, which is documented as failed write-backs, and one escaping a background (`FireAndForgetReplicas`) replica write in `ReplicaWriteFailures`. Both are now counted in the new `BackgroundWriteBugs` instead. (#2194)
- A `V`, `I`, `M`, `O` or `Y` response header with no space after the marker was accepted: on an untagged connection `V5\nhello` was read as a 5-byte hit. It is now a protocol error that poisons the connection, as in the Go, Java and Rust SDKs. (#2095)
- A node's rejection on an established connection was recognised only when the `E` line was exactly `En`. Any `E` line whose rest starts with `n` (such as the `EnT` a node answers a failed tagged `A`) is now a rejection, the same test as the Python, Go and Rust SDKs. No request the SDK sends after the handshake gets such a reply today, so this aligns the parsing rather than changing a visible outcome. (#2181)
- When a node answered `En` (it does not know the command, then closes the connection), every request pipelined behind the rejected one failed as possibly sent, so an `IncrAsync`/`DecrAsync`, a CAS (`ReplaceAsync` with a token, `DeleteIfMatchesAsync`) or a ttl=0 touch queued behind it was never replayed although the node never ran it. Those requests now fail as not sent and are replayed after the redial, as in the other SDKs. (#2080)
- A request the node refused with `En` was redialled and sent again once (and, in a cluster, once more after a roster refresh), except for a touch; the same node refuses the same frame again. The refusal is now final for every command, as in the Go and Rust SDKs, and surfaces as the `ConnectionLostException` it always was. Requests pipelined behind the refused one still fail as not sent and are resent. (#2230)
- With `ReadRepair = true`, a read that ran alongside a delete of the same key could write the deleted value back to the primary for the 60 s repair TTL: the delete reaches the primary first and the replicas about one round trip later, and a read in that gap missed on the primary, hit a replica and repaired the primary with the value. The background repair now waits for the round trip of the primary read that missed (at least 5 ms, at most 50 ms), then re-reads the primary, which must still miss, and the replica, which must still return the same bytes, and writes only then; otherwise it skips the repair without counting a `ReadRepairFailures`. The same rule as the Rust SDK. A delete whose replica leg arrives after that wait can still be undone; the README's "Read repair" section says so. (#2006)
- A node-list refresh removed the members that left the roster before dialing the new ones, and swapped the ring only after those dials, so for up to the connect timeout the old ring still routed keys to a removed member and a request for them failed as not sent (then waited for the refresh and was rerouted). The refresh now removes departed members, adds the new ones and swaps the ring together once the dials are done, as in the Java SDK; requests in the dial window are served by the old ring's members. (#2197)
- `GetManyAndTouchAsync` and `GetManyAndTouchBytesAsync` (and their `NanocachedNamespace` forms) with `ttlSeconds` 0 threw for the whole batch when one hit failed to decompress (no or unknown marker with `Compress`, or the per-response decompression budget) or, in the text form, was not valid UTF-8 — after the touch had already expired every hit on all owners, so every value was lost. With a TTL of 0 such a hit is now left out and the rest returned (or carried by the `Partial*Exception`), as the Rust SDK does; other TTLs keep the strict behavior. (#1947)
- `SetManyAsync` and `SetManyBytesAsync` (and their `NanocachedNamespace` forms) left a key out of a `PartialConnectionLostException`'s stored keys when its primary answered `W` and left the roster while its replica stored it: after the refresh that replica is the key's primary, and the retry pass skipped it without recording the key as stored, so a caller resent a key that was already stored. Such a key is now reported stored, as in the Python, Go and TypeScript SDKs. (#2174)
- In a cluster `DeleteAsync` (and its `NanocachedNamespace` form) sent the other owners their delete at the same time as the primary. When the primary failed or answered `W`, the retry reached a replica that had already deleted its copy and returned `false` for a key that existed. The other owners are now sent the delete only after the primary has answered, as for an expiring touch (#934).
- In proxy mode, while every proxy was down, each operation fetched the proxy roster from discovery (twice, counting its own retry) and dialed every proxy, ignoring the reconnect cooldown: 50 gets opened 100 discovery connections. While the pinned proxy is in its cooldown an operation now fails at once with the stored error; a failover fetches the roster and dials the candidates (through their own cooldowns) at most once per cooldown period, as in the Python and Go SDKs. (#2168)
- In a cluster, a `DeleteAsync` (and its `NanocachedNamespace` form) whose primary was dead but still listed by discovery (until its liveness timeout) failed after the forced refresh, because the retry routed to the same primary, and no other owner was ever sent the delete: a `GetAsync` falling back to a replica on the connection failure returned the deleted value, and once discovery dropped the primary the replica was promoted with it. When the primary leg still fails with `ConnectionLostException` after the retry, the other owners are now sent the delete (awaited, failures counted in `ReplicaWriteFailures`) before the exception is rethrown. The caller still gets the exception, so the returned `bool` keeps meaning what the primary answered; a `W` answer leaves the other owners alone as before. The same rule as the Rust SDK. (#2007)
- In proxy mode, a failover that could not fetch the proxy roster from any discovery address threw the last raw `SocketException`, `IOException` or `AuthenticationException` from the operation. It is now a `ConnectionLostException` marked not sent, carrying that error. A discovery address that answers as a cache node during a failover is skipped like an unreachable one, as in the other SDKs, instead of failing the operation with a `NanocachedException`; the initial connect still rejects it. (#2172)
- In a cluster, a touch with `ttlSeconds` 0 (`TouchAsync`, `GetAndTouchAsync`, `GetAndTouchBytesAsync`, `TouchManyAsync`, `GetManyAndTouchAsync`, `GetManyAndTouchBytesAsync` and their `NanocachedNamespace` forms) whose connection was lost after the request was sent to the primary (not resent, #901) never sent the other owners their touch: they are sent it only after the primary has answered (#934), and the call threw `ConnectionLostException`. The primary may have expired the key, yet a `GetAsync` falling back to a replica returned the value the caller had expired, and once discovery dropped the primary the replica was promoted with it. In that case the other owners are now sent the touch (awaited, even with `FireAndForgetReplicas`; failures counted in `ReplicaWriteFailures`) before the exception is thrown, as for `DeleteAsync` (#2007). A primary leg that was never sent (the primary is dead but still listed by discovery, so the retry after the forced refresh failed to dial it too) touches no other owner: nothing was expired, and a resend once discovery has dropped the primary still finds the value, where expiring the replicas would have made it answer a miss (`false`, or `null` with the value lost). A batch decides this per key, by whether that key's primary chunk was sent, and throws the sent-and-lost failure whenever any key's outcome is unknown. A `W` or an `En` answer leaves the other owners alone as before. (#2056, #2142)
- In proxy mode, a failover after the pinned proxy's redial failed picked from the whole roster, so it could dial the proxy that had just failed again: one more refused connection, or up to the connect timeout for an address that does not answer. That proxy is now left out of the candidates unless it is the only one, as in the Go SDK. (#2201)
- Keep-alive skipped every connection idle for less than its 30 s interval, so a connection used just after a tick was pinged at almost 60 s idle, the node's idle timeout: any tick drift let the node close a healthy connection (a redial on next use, or `ConnectionLostException` for an `IncrAsync` racing the close). A tick now pings every connection idle for at least half the interval, so a healthy connection goes at most about 45 s without traffic. (#1894)
- The request-timeout watchdog did nothing when its timer fired before the deadline and was not re-armed, so a request to a node that stopped answering could hang until another response arrived instead of failing after 30 s. On Windows the runtime's timer clock differs from `Environment.TickCount64`, so an early fire is possible (dotnet/runtime#100455). An early fire now re-arms the timer for the time left. (#1895)
- With `ReadRepair` in a cluster, a cancelled `byte[]` read (`GetAsync`, `GetBytesAsync`, `GetWithTokenAsync`, `GetBytesWithTokenAsync` and their `NanocachedNamespace` forms) kept reading the caller's key array after the call had thrown; a caller that reused the buffer for another key (an `ArrayPool` rental) made the abandoned read, after its primary's miss, "repair" that other key on its primary with the replicas' possibly stale copy and a 60 s TTL. The key is now copied at call time when read repair can run, as the writes already did. (#1872)
- A `ViaProxy` client whose proxy died re-fetched the proxy roster from the first discovery address only when that address had proxies: a first address answering `Q` with an empty roster (a replica that had just restarted) failed the operation with "no proxies registered" without asking the next address, and the refresh was not counted in `Stats().RefreshFailures`. An empty roster is now skipped and the next address asked, and one refresh failure is counted when no address yields a proxy list, as in the other SDKs. The initial `ConnectAsync` already did this. (#1839)
- A multi-key operation still running when `Close()` was called (`Close()` does not wait for it) ran its forced node-list refresh after a failed leg: a discovery round trip (with slow discovery, seconds) and dials of new nodes on a closed client. A closed client no longer refreshes, as in the Python, TypeScript and Java SDKs. (#1815)
- At the initial cluster connect, a listed address that answered as a discovery server or a proxy (an IP reused by another process) failed the whole `ConnectAsync` with "discovery server returned a non-node address", while running clients carried on. It is now a dead member with a reconnect cooldown, as a listed address that fails to dial already was; its keys fail over, with a not-sent lost-connection error ("does not identify as a cache node"), as the redial path reports it. `ConnectAsync` still throws the plain `NanocachedException` "discovery server returned a non-node address" when no listed node is reachable and the last failure was such an answer. (#1805)
- `Stats().RefreshFailures` counted one failure per unreachable discovery address (so one refresh added up to the number of addresses) and per new node that could not be dialed, and did not count a refresh whose discovery answered with an empty roster or as a cache node. It now counts one failure per refresh that produced no usable node list, as the Go and Rust SDKs do; a failed dial of a newly listed node is not counted. (#1772)
- `SetManyAsync`/`SetManyBytesAsync` and `TouchManyAsync`/`GetManyAndTouchAsync` with a long namespace sent a frame over the node's limit of namespace length x key count <= 64 MiB (a namespace over 167,772 bytes with a full chunk of 400 keys): the node answered `En` and closed the connection, failing the other requests in flight on it. A chunk of an `o` or `y` frame now holds at most `min(400, floor(64 MiB / namespace length))` keys. (#1729)
- The first `ConnectAsync` failed with a plain `NanocachedException` when discovery listed a node whose address answered the `A` handshake with something that is not a handshake reply (an HTTP server that had reused a node's IP), even though the other listed nodes were healthy; Go, Rust, Java, Python and TypeScript start. Such a listed node is now installed as a dead member with its reconnect cooldown armed, like a refused dial, and requests for its keys fail over. A cluster in which no node is reachable still fails with the plain exception, and a listed address that answers as discovery or a proxy stays a hard error. (#1712)
- A member whose address answered the `A` handshake with something that is not a handshake reply at all (an HTTP server's `HTTP/1.1 400 Bad Request`, for instance, after a node's address was reused) failed with a plain `NanocachedException`, which the retry layer does not recognise, and that error sat in the reconnect cooldown. Every `SetAsync`, `IncrAsync`, `ReplaceIfPresentAsync` and the like whose primary was that member threw it at once, without the refresh that would have dropped or rerouted around the member, until the 30 s staleness refresh. A redial or a node-list refresh that meets such an answer now fails with a `ConnectionLostException` marked never sent, as for an address that answers as a non-node (#1599), so the operation refreshes and reroutes, non-idempotent ones too, and an expiring batch touch counts the chunk as never sent. The initial `ConnectAsync` still fails with a plain `NanocachedException`. (#1672)
- With `ViaProxy = true`, a `ConnectAsync` whose discovery server listed only an address that answers as discovery (not as a proxy) threw the SDK's internal `NotACacheNodeException`, which the type's own documentation says never reaches a caller and which a `catch (NanocachedException)` could match only by accident of inheritance. It now fails with the plain `NanocachedException` the cluster connect throws for a listed non-node. (#1675)
- Hedged reads (`ReadHedgeAfter`) stalled once an owner had stopped answering: after 32 hedge legs were left running against it, the next read waited for the request timeout (30 s) for one of them instead of returning the replica's answer, and against an owner that was only slow the limit made hedging ineffective at moderate read rates (about 400 reads per second and up against an owner answering in a few hundred milliseconds). An owner that has 32 hedge legs unanswered after the hedge interval is now tried last, so reads go to its replica first; a miss still waits for the primary. The limit on hedge legs in flight, which waits for a read's remaining legs, is raised from 32 to 256 and now only applies when every owner of a key is slow. (#1390)
- The limit of 256 on the hedge legs a client leaves running was compared against every hedge leg in flight, including the legs of reads that had not yet been answered, so it measured read concurrency rather than accumulation: 400 concurrent `GetAsync` calls against a slow primary all waited for it, and any workload with more than 256 reads in flight made every read with a slow loser wait for it. The limit now counts only the legs left running after their read returned. (#1449)
- The last owner a hedged read started was never counted as late, because the hedge timer was armed only while another owner remained to start. With replication 2 a node was therefore demoted only for the keys it is primary for. The timer is now waited out once more for the final leg. (#1450)
- A forced node-list refresh (after an operation failed against a dead or wrong node) opened a new discovery connection for every failed operation: while discovery still listed a dead node (its liveness window), each operation routed to it forced a refresh that installed the same list, so a caller looping over keys routed to it opened one connection per failure. A forced refresh now starts at least 200 ms after the previous refresh finished; an operation that fails inside that window reuses the refresh that just finished and still retries. (#1583)
- A forced node-list refresh reused a refresh that was already in flight when the operation failed, because it compared the time the last fetch completed instead of when the refresh began. A refresh that had read discovery's list before the node died (say the 30 s staleness refresh) installed the list that still named the dead node, and the operation's one retry went back to that node. Such a refresh is now waited out, and the caller runs, or joins, a refresh that began after its failure (after the 200 ms interval). (#1583)
- `GetManyAsync` and `GetManyAndTouchAsync` replaced the wrong-node, connection-loss or server-too-old exception with a `DecoderFallbackException` when one of the values already resolved was not valid UTF-8: the partial values were decoded strictly all at once, so the first binary value threw out of the `catch` that was re-throwing `PartialWrongNodeException`, `PartialConnectionLostException` or `PartialServerTooOldException`, and the caller lost both the exception and the other values. The partial values are now decoded one by one: a value that is not valid UTF-8 is left out of `PartialValues` (`GetManyBytesAsync` still returns its bytes) and the original exception is re-thrown with the rest, as the TypeScript and Python SDKs do. (#1528)
- The hash ring broke a tie between two equal scores with `string.CompareOrdinal`, which orders node names by UTF-16 code units, while the server and the other SDKs order them by UTF-8 bytes. The two orders differ for a name with a supplementary-plane character (U+10000 and up) against one with a character in U+E000..U+FFFF, so on a score tie, which needs two equal 64-bit scores and so is practically unreachable, the .NET client could pick a different primary than the node. Names are now compared by their unsigned UTF-8 bytes. (#1545)
- `IncrAsync`, `DecrAsync`, `PutIfAbsentAsync`, `ReplaceAsync`, `ReplaceIfPresentAsync`, `DeleteIfMatchesAsync` and an expiring `TouchAsync` threw `ConnectionLostException` ("has no open connection", outcome unknown) for a key whose primary a node-list refresh had just dropped, for as long as that refresh was still dialing newly listed nodes, where `GetAsync`/`SetAsync`/`DeleteAsync` waited for the refresh and used the new primary. The refresh removes departed members before it swaps the ring, so the request found a ring entry with no member; that failure, and the same one from a redial finishing after its member left, were not marked as never sent, so the retry layer took them for a lost reply and did not refresh. Both are now marked never sent, so these commands wait for the refresh and reroute, and a request that may have reached a node is still never resent. (#1525)
- A write abandoned by cancellation kept reading the caller's `byte[]` arguments: when the call was waiting on a redial, a node-list refresh or the write gate, the operation built its frame after `OperationCanceledException` had been thrown, so a caller that reused its buffers (an `ArrayPool` rental, a reused request buffer) made `SetAsync`, `DeleteAsync`, `IncrAsync`/`DecrAsync`, `PutIfAbsentAsync`, `ReplaceIfPresentAsync`, `ReplaceAsync`, `DeleteIfMatchesAsync`, an expiring `TouchAsync`/`GetAndTouchAsync` or `SetManyBytesAsync` store, delete, change or expire a different key or value than the one it was called with (a cancelled `DeleteAsync("mine0001")` deleted `victim01` after the buffer was overwritten). The `byte[]` key, value and batch values of these overloads, on the client and on a namespace handle, are now copied at the call when the token can be cancelled; a token that cannot be cancelled copies nothing, and the `string` overloads never held the caller's memory. The README's cancellation section says so. (#1592)
- A forced node-list refresh that threw did not record when it ended, so the next forced caller was not held to the 200 ms interval and opened another discovery connection at once; the end time is now recorded whether the refresh returns or throws, as in the Java, TypeScript and Python SDKs. The README described a not-sent failure during a refresh as waiting for it and rerouting on the new list; it waits out that refresh, then the rest of the 200 ms interval, runs one more refresh and only then retries, and now says so. (#1608)
- A node-list refresh that found a new node whose address answered as discovery or a proxy stored a plain `NanocachedException` ("no longer identifies as a cache node") in that node's reconnect cooldown, and a redial finding a member's address now answering that way threw the same. The retry layer refreshes and reroutes only on a `ConnectionLostException`, so every operation whose primary was that address kept failing with it, even after discovery had dropped the address, until the 30 s staleness refresh. Both now throw a `ConnectionLostException` marked never sent, as a refused dial does, so the operation refreshes and reroutes (non-idempotent ones too). The initial `ConnectAsync` still fails with a plain `NanocachedException` for a listed non-node. (#1599)
- `IncrAsync`, `DecrAsync`, `PutIfAbsentAsync`, `ReplaceAsync`, `ReplaceIfPresentAsync`, `DeleteIfMatchesAsync`, `TouchAsync(key, 0)`, `GetAndTouchAsync(key, 0)` and `TouchManyAsync(keys, 0)` failed with a `ConnectionLostException` ("outcome unknown") when the key's primary no longer answered the connect (a cloud VM that disappeared, so its SYNs are dropped) and discovery had already removed it, while `GetAsync`/`SetAsync` rerouted. A dial that ran into the connect deadline was not marked as never sent, as a refused dial already was, so the retry layer took it for a lost reply and neither refreshed nor rerouted; the same unmarked exception was held in the reconnect cooldown for its whole length. It is now marked never sent. (#1593)

## [0.6.2] - 2026-11-03

### Fixed

- With `Options.Ca`, the server certificate's extended key usage was not
  checked. The SDK replaces `SslStream`'s validation with its own chain build
  and never set the chain's application policy, so a certificate the private CA
  had issued for client authentication or code signing only was accepted as a
  server certificate whenever its SAN matched the dialed address (`ConnectAsync`
  succeeded for leaves with serverAuth, clientAuth-only and codeSigning-only
  EKU). The chain now requires the serverAuth purpose, as rustls and the JDK do:
  clientAuth-only and codeSigning-only leaves are refused with an
  `AuthenticationException`, while a leaf that lists serverAuth among other
  purposes, or has no EKU extension at all (valid for any use), still connects.
  A leaf following the TLS guide (`extendedKeyUsage=serverAuth`) is unaffected.
  (#1344)

- `Options.ReadHedgeAfter` had no upper bound. `ConnectAsync` only refused a
  value that was not positive, so a hedge interval of about 49.7 days or more
  was accepted and then every hedged read of a key with a second owner threw a
  raw `ArgumentOutOfRangeException` from `Task.Delay`, after the primary leg had
  already been started (30 days worked, 60 days threw on the first `GetAsync`).
  `ConnectAsync` now throws `ArgumentOutOfRangeException` for a value above one
  year, the bound the Java SDK uses; a value `Task.Delay` cannot take (past
  about 49.7 days) is capped to that when the timer is armed, which is
  indistinguishable from never hedging. (#1343)

## [0.6.1] - 2026-11-02

### Fixed

- With `FireAndForgetReplicas`, the replica legs of `SetManyBytesAsync`,
  `IncrAsync` / `DecrAsync`, `PutIfAbsentAsync`, `ReplaceIfPresentAsync`,
  `ReplaceAsync` and `DeleteIfMatchesAsync` kept reading the caller's `byte[]`
  key and value arrays after the call had returned, so a caller that reused its
  buffers while a leg waited on a busy or redialing replica made the replica
  store a different value or address a different key. The arrays are now copied
  at call time when the option is on. (#1256)

### Fixed

- A request that `Close()` poisoned while in flight, and then retried, redialed
  and identified against the node before the closed check rejected it with
  `AlreadyClosedException`, leaving one extra connection on the node after
  `Close()` had returned. The redial path now checks for a closed client before
  dialing. (#1244)

### Fixed

- A connection's read loop only handled I/O-type failures. Any other
  exception (a TLS `AuthenticationException`, an `InvalidOperationException`,
  an unexpected parser error) ended the fire-and-forget loop unobserved: the
  connection stayed open with no reader and every pending request waited for
  the 30 s request watchdog. Such an exception now closes the connection and
  fails the pending requests at once with a `ConnectionLostException` that
  carries it. (#1217)

### Fixed

- With `FireAndForgetReplicas`, the replica legs of `SetAsync`, `DeleteAsync`,
  `TouchAsync` and `GetAndTouchBytesAsync` kept reading the caller's `key`
  (and, for `SetAsync` without compression, `value`) arrays after the call had
  returned. A byte[] caller that reused its buffers while a leg was still
  waiting on a busy or redialing replica made the replica store, delete or
  touch a different key. The namespace, key and value are now copied at call
  time when the option is on. (#1203)

### Fixed

- `NanocachedNamespace` kept the caller's `byte[]` namespace and returned its
  own array from `NamespaceBytes`, so overwriting either buffer later changed
  the HRW input and the namespace of every later call through the handle (keys
  written through one handle landed on different nodes). The handle now copies
  on the way in and returns a copy from `NamespaceBytes`. (#1182)
- With `ReadRepair`, the background write that repairs the primary after a
  replica answered a miss used the caller's own namespace and key arrays and
  the very `byte[]` that `GetBytesAsync` returns (when compression is off),
  and it runs after the call has returned, so reusing the key buffer or
  editing the returned value in place made the primary store the repair under
  a different key or with the edited bytes, for 60 seconds. Unlike a
  fire-and-forget replica leg this happens whether or not
  `FireAndForgetReplicas` is set. The repair now takes its own copy of
  namespace, key and value. (#1289)

### Changed

- Target framework is now `net10.0`; .NET 8 and .NET 9 reach end of support on 2026-11-10, and 0.6.0 is the last release that targets `net8.0`. Packages are built with the .NET 10 SDK.

## [0.6.0] - 2026-11-01

### Fixed

- With `Ca` set, a server certificate issued through an intermediate CA was
  refused: the validation callback rebuilt the chain from the leaf alone and
  never looked at the intermediates the server sent, so the build stopped
  at `PartialChain` whenever the CA file held only the root (a private CA's
  usual shape), while the Java and Rust SDKs accepted the same setup. The
  presented intermediates are now used to build the chain; the root in `Ca`
  stays the only trust anchor.
- A compressed value whose DEFLATE stream ends early (a truncated or corrupt
  write) was returned as the prefix `DeflateStream` could inflate, with no
  error. The SDK now turns on `System.IO.Compression.UseStrictValidation` for
  the process when its assembly loads (unless the application set the switch
  itself), so such a value fails the read with a `DecompressionException`, as
  in the other SDKs. The switch is read once, on the first use of
  `DeflateStream` in the process; an application that uses it before loading
  the SDK sets the switch in its own runtime configuration instead.
- The per-address reconnect cooldown and the node-list staleness check were
  measured on the wall clock (`DateTime.UtcNow`). A backward step of that
  clock (an NTP correction, a VM restore) suppressed non-forced node-list
  refreshes and kept an armed cooldown failing fast for the size of the step.
  Both now use the monotonic `Stopwatch` clock, as the Python and Java SDKs
  use theirs.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Fixed

- A touch with a TTL of 0 (`TouchAsync`, `GetAndTouchAsync`,
  `TouchManyAsync`, `GetManyAndTouchAsync`) no longer sends the plain touch
  to a key's replicas alongside the primary's. When the primary could not be
  reached or answered `W`, the retry over the refreshed roster went to the
  surviving replica, which had already expired its copy: it answered a miss
  for a key that existed, and the value was lost. The replicas are now
  touched only after the primary answered (for a batch: one fan-out after
  both primary-only passes, for the keys a primary answered), so a rerouted
  call finds the entry. A positive or removed TTL keeps the concurrent
  fan-out. The replica legs of a TTL-0 touch now run after the primary
  answered, outside the pipelined-order guarantee, as the retry paths do.
- Only a node's `En` to a touch is reported as `ServerTooOldException`.
  Any other `E` answer to `TouchAsync`, `GetAndTouchAsync`, `TouchManyAsync`
  or `GetManyAndTouchAsync` (a bare `E`, or the tagged `E <tag>`
  nanocached-proxy answers when an expiring touch's outcome is unknown) is now
  a `ConnectionLostException`, as for every other command: a TTL-0 touch is
  not resent after it, and it no longer tells the caller to upgrade every node.
- The documentation of `TouchManyAsync`, `GetManyAndTouchAsync` and
  `PartialConnectionLostException<T>` now says that with a TTL of 0 the keys
  a connection failure leaves unresolved include ones whose frame was sent
  and whose outcome is unknown: the node may already have expired them, so
  they must not be sent again (a second touch finds them gone). No
  behaviour change.
- A failed redial of a dead node is now marked request-not-sent, as the
  first connect already did. `TouchAsync(key, 0)`, `GetAndTouchAsync(key, 0)`,
  `TouchManyAsync(keys, 0)`, `GetManyAndTouchAsync(keys, 0)`, `IncrAsync`
  and the compare-and-set family used to throw `ConnectionLostException`
  ("could not connect") when the key's primary was dead and already dropped
  from the roster, instead of refreshing the roster and rerouting to the
  surviving owner as a TTL of 30 or a removed TTL already did.
- In a cluster, `GetManyAndTouchAsync` no longer discards the hits other
  primaries returned when one primary answers `En` to `y`. It throws
  `PartialServerTooOldException<T>`, a `ServerTooOldException` subclass, with
  them in `PartialValues`; with a TTL of 0 they were consumed on the nodes
  and could not be read again. `ServerTooOldException` is no longer
  `sealed`. `TouchManyAsync` still throws the plain exception.

### Added

- `TouchAsync(key, ttlSeconds)` replaces an entry's TTL in place and
  returns whether the key existed; `GetAndTouchAsync(key, ttlSeconds)` and
  `GetAndTouchBytesAsync` read the value and replace the TTL in one step.
  All three are on `NanocachedNamespace` too. `ttlSeconds` is a required
  `long?`: `null` removes the TTL and `0` expires the entry at once (the
  opposite of `SetAsync`, where `0` means no expiry). They are idempotent,
  so unlike `IncrAsync` and the compare-and-set family a lost reply is
  retried; they go to every owner (`GetAndTouchAsync` asks only the primary
  for the value). Against a node that predates the command they throw the
  new `ServerTooOldException`. Needs a server release that includes the
  `t` command.
- `TouchManyAsync(keys, ttlSeconds)` and `GetManyAndTouchAsync(keys,
  ttlSeconds)` (with `GetManyAndTouchBytesAsync`, and all three on
  `NanocachedNamespace`) are `TouchAsync`/`GetAndTouchAsync` for a list of
  keys, in one round trip per involved node. `TouchManyAsync` returns a
  dictionary of key to whether it existed; `GetManyAndTouchAsync` returns
  the hits, as `GetManyAsync` does. One TTL for the whole batch, with the
  meaning and no default of `TouchAsync`. Every owner is sent the batch;
  only a key's primary is asked for the value, so a node that is primary for
  some keys and a replica for others receives two frames.
  `GetManyAndTouchAsync` fails like `GetManyAsync` (partial results
  attached); `TouchManyAsync` throws a plain `WrongNodeException` or the
  connection failure. Needs a server release that includes the `y` command;
  against a node that has `t` but not `y` they throw
  `ServerTooOldException`, whose new `Command` is `"y"`.

## [0.4.8] - 2026-10-21

### Fixed

- The request-timeout callback decides under the deadline gate whether
  the deadline is still armed before closing the connection. Read
  outside it, the callback could see a deadline a response being
  dispatched at that moment was about to clear, and close a connection
  that had just answered.
- `ConnectAsync` throws `ConnectionLostException` (the
  `SocketException`/`IOException` as `InnerException`) when no address
  could be reached, instead of the raw exception of the last address
  tried, so `catch (NanocachedException)` covers it as it already covered
  a failed redial; a rejected TLS certificate stays an
  `AuthenticationException`. A node at its
  connection limit, which answers `B` and closes, is reported as busy
  instead of as a connection closed during the handshake.

- The error for a namespace, key or value over the request limit names
  the limit ("the server accepts requests of up to 1 MiB") instead of a
  server source constant and file (#734).
- A `string` key, namespace or value that is not well-formed UTF-16 (a
  lone surrogate) now throws `ArgumentException`. Before,
  `Encoding.UTF8.GetBytes` silently encoded the lone surrogate as U+FFFD,
  so `"x\uD800"` and `"x\uFFFD"` were the same cache entry (#731).
- `GetManyAsync`/`GetManyBytesAsync` fetch a repeated key once. A list of
  many copies of one key used to be sent as one `m` frame per 400 copies
  with every frame's reply retained until the call returned, so about
  60 KB of request could hold hundreds of MB of replies (#698).
- `SetManyAsync`/`SetManyBytesAsync` in cluster mode retry only the legs
  that failed: a key whose primary leg failed used to be re-sent to every
  owner after the refresh, including a replica that had already stored
  it (#720). And a key whose primary could not be reached at all (no `W`
  was ever received) now throws
  `PartialConnectionLostException<HashSet<string>>`, with the keys whose
  primary acknowledged in `PartialValues`, instead of `WrongNodeException`
  (#722).
- A cluster `GetManyAsync`/`GetManyBytesAsync` whose unresolved keys had
  no reachable owner says "could not reach any owner of N of M keys"
  instead of describing a chunked batch interrupted partway, which was
  not what happened (#671).
- Forced node-list refreshes are single-flight: callers that hit a dead
  node at the same time used to run one full refresh each, one after
  another behind the refresh gate; a forced caller now reuses a refresh
  that finished while it waited (#721).
- Concurrent decompressions are bounded by a client-wide budget (256 MiB
  of in-flight DEFLATE output; each decompression reserves the 64 MiB
  per-value cap while it runs), so N concurrent reads of a value that
  inflates to the cap no longer hold N × 64 MiB at once (#712).
- A request that timed out is no longer redialed and resent once: the
  peer was reachable and simply did not answer, so the resend waited out
  a second full deadline — a cluster `SetAsync` whose replica had stopped
  reading took 60 s instead of 30 s (#725).
  `ConnectionLostException.TimedOut` tells such a failure apart.

## [0.4.7] - 2026-10-19

### Fixed

- A request that fails inside the connection's read loop (a desynced or
  over-large reply, a reset mid-response) now sees the connection marked
  closed before its own failure is delivered. The failure used to be
  delivered first, so the client's redial step could run before `Close()`
  and reuse the dying connection, whose drain then rejected the retry with
  a generic "connection closed" instead of the read's own reason (#633).
- `GetManyAsync`/`GetManyBytesAsync` in cluster mode now read a key from
  its next owner when its primary cannot be reached at the connection
  level, the same walk a single `GetAsync` already did (#623, the .NET
  part of #616). Before, the batch sent every key to its primary only,
  retried the same primary once after a refresh, and then threw
  `PartialWrongNodeException<T>` for keys that nothing had answered `W`
  for — seen in the field as a client that could not verify one node's
  rotated TLS certificate failing a bulk read although the other owner
  held every key. Keys whose every owner is unreachable now throw
  `PartialConnectionLostException<T>` (or the bare connection error when
  nothing resolved) instead of a wrong-node error.

## [0.4.6] - 2026-10-17

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.5] - 2026-10-15

### Fixed

- A TLS certificate or handshake failure (`AuthenticationException`) on a
  node dial is now treated like any other unreachable node, as in the other
  SDKs. Before, it escaped the dial paths, so one new node with a bad
  certificate faulted a node-list refresh (breaking its "never throws"
  contract and orphaning the connections its sibling dials had opened) and
  aborted `ConnectAsync` for the whole cluster; and a bad-certificate first
  address ended `ConnectAsync` instead of trying the next one. A bad-certificate
  node is now installed without a connection and fails over per request, and a
  connect to a single address still reports the `AuthenticationException`.
- Keep-alive pings now run concurrently, one per idle connection, instead of
  one after another. A single half-open node held its ping for the 30 s request
  timeout and delayed the pings to every other node until about 60 s idle,
  which is the server's idle limit (issue #192).
- Dialing a discovered roster is now bounded to 64 nodes at a time, both at
  connect and on a node-list refresh. A roster of up to 65536 nodes used to be
  dialed all at once.

## [0.4.4] - 2026-09-09

No changes. Version aligned with the rest of the project: from 0.4.4 on,
every release ships the server, the six SDKs and the seven framework
adapters at one version, whether or not a component changed.

## [0.4.2] - 2026-09-07

### Fixed

- **Breaking:** `ConnectAsync` now throws `ArgumentException` for `ReadHedgeAfter`
  combined with `ViaProxy = true`, and for `Ca` combined with
  `Tls = false`. Both combinations were previously accepted and silently
  ignored (a proxy connection has no replicas to hedge to; a CA file is
  only read over TLS, so `Ca` without `Tls` connected in plaintext).
  Callers that set both must now unset one (issue #488).
- `IncrAsync`/`DecrAsync`, the compare-and-set methods and
  `DeleteIfMatchesAsync` are replayed after a redial only when the SDK can
  prove no complete request frame reached the server. Previously any
  failure from the write or flush was treated as "not sent", so a
  read-loop FIN, the request-timeout watchdog or an explicit `Close()`
  disposing the stream under an in-flight write could replay a request
  the server had already applied (a double increment, or a successful CAS
  reported as a mismatch). A `FlushAsync` failure after the write
  completed, or any failure once the connection is already closed, now
  surfaces as `ConnectionLostException` (issue #484).
- Cluster-mode `GetManyAsync`/`GetManyBytesAsync` keep the chunks an owner
  already answered when a later chunk of the same owner's group fails at
  the connection level, and retry only the unresolved tail. Previously the
  completed chunks were discarded and the whole group was resent, and a
  persisting failure's `PartialWrongNodeException<T>` carried none of
  them (issue #485).
- Arming a reconnect cooldown now also drops every entry whose window has
  passed, so in proxy mode (where no node-list refresh ever prunes the
  table) the cooldown map stays bounded (issue #486).

## [0.4.1] - 2026-09-05

### Fixed

- Documentation only (issue #478): the README and the class-level doc
  comments no longer claim every operation is idempotent
  (`IncrAsync`/`DecrAsync`/`ReplaceAsync`/`DeleteIfMatchesAsync` are not,
  see issue #225), and the read-repair description no longer calls the
  write-back untracked/undrained: it shares the fire-and-forget replica
  budget and `Close()` drains it. No behaviour change.

## [0.4.0] - 2026-09-05

### Added

- Namespaces (issue #105): `client.Namespace(string)` /
  `client.Namespace(byte[])` return a lightweight `NanocachedNamespace`
  handle. The same key under two namespaces (or under no namespace) is a
  wholly independent entry. The handle exposes the same operations as
  `NanocachedClient` with identical semantics (routing, replication,
  hedged reads, `W` refresh-and-retry, compression), shares the client's
  connections, and throws `AlreadyClosedException` once the client is
  closed. `Namespace("")` is equivalent to the client itself and sends
  the legacy frames unchanged, so existing code and connections to a
  pre-namespace server are unaffected. Non-empty namespaces need a
  namespace-aware server. `HashRing` gained `Owners(namespaceBytes, key,
  replicas)` and `Route(namespaceBytes, key)` overloads; the existing
  overloads route un-namespaced keys exactly as before.
- Namespace clear / flush-everything (issue #106):
  `NanocachedNamespace.ClearAsync()` drops every entry in one namespace
  (`Namespace("").ClearAsync()` clears the default namespace);
  `NanocachedClient.ClearAllAsync()` flushes every namespace. Both fan out
  to every node the client knows about and succeed only once every node
  has acked, never a partial clear. On any failure the node list is
  refreshed once and the whole fan-out is retried; a node still failing
  fails the call with `ConnectionLostException` naming it. Both are
  idempotent, so callers can simply retry.
- SDK proxy mode (issue #122): `Options.ViaProxy = true` connects through a
  `nanocached-proxy` tier instead of joining the cluster. `Addresses`
  must name discovery server(s); `ConnectAsync` fetches the proxy roster
  and connects to one proxy chosen at random, failing over through the
  rest on a failed dial. The client then runs in its single-connection
  mode (no ring, no per-node connections). If the connection is lost the
  same proxy is redialed first, and only if that fails is the roster
  re-fetched and another proxy chosen. Pointing `ViaProxy` at an address
  that identifies as a cache node fails `ConnectAsync` fast. Off by
  default.
- Retryable-error status `R` (issue #125): the connect handshake now
  declares that this client understands a transient-failure reply, with a
  transparent fallback for older servers. When a request is answered `R`
  (today only `nanocached-proxy` sends it) it is retried on the same
  connection up to twice more (three attempts, 50 ms then 100 ms apart);
  if the third still answers `R` the call throws the new
  `RetryableException`. The connection is never closed or redialed. Every
  `R` received is counted in the new `Stats().TransientRetries` counter.
- `IncrAsync`/`DecrAsync` (issue #129): atomically add a signed `long`
  delta to an integer counter and return the new value, or `null` for a
  missing or expired key (the same miss convention as `GetAsync`). A
  stored value that is not a plain signed decimal integer, or a delta that
  would overflow `long`, throws the new `NotNumericException`. Also on
  `NanocachedNamespace`. In cluster mode only the key's primary runs the
  increment and the resulting value is forwarded to the replicas as an
  ordinary set, so replicas cannot drift. A counter is exactly as
  volatile as any other entry (LRU eviction, TTL expiry), so it suits rate
  limiting and approximate counts, not durable ones. `DecrAsync` rejects
  `long.MinValue` with `ArgumentOutOfRangeException` instead of silently
  wrapping it into an increment (issue #182). Both throw the new
  `CompressionIncompatibleException` before any I/O on a client created
  with `Compress = true`, because an incremented value cannot round-trip
  through compression (issue #321).
- Compare-and-set (issue #141): `GetWithTokenAsync`/`GetBytesWithTokenAsync`
  return the value together with a content-digest token;
  `PutIfAbsentAsync`, `ReplaceIfPresentAsync`, `ReplaceAsync(key, token,
  newValue)` and `DeleteIfMatchesAsync(key, token)` return `true` when the
  condition held and `false` otherwise (a mismatch is not an exception).
  `NanocachedClient.ContentDigest(byte[])` computes a token locally. The
  digest is taken over the exact stored wire bytes, so it stays correct
  with `Compress` enabled. Only the primary evaluates the condition; on
  success the result is forwarded to the replicas as an ordinary set or
  delete. A malformed token (anything other than 32 lowercase hex
  characters) is rejected with `ArgumentException` before any frame is
  built, so a token taken from external input cannot smuggle a second
  request onto the connection (issue #223). These are not a distributed
  lock: LRU eviction can reclaim the key and let a second caller win.
- Multi-get / multi-set (issue #151): `GetManyAsync`/`GetManyBytesAsync`
  (returning a dictionary of the keys that hit) and
  `SetManyAsync`/`SetManyBytesAsync`, also on `NanocachedNamespace`. Keys
  are grouped per owner and sent as one frame per owner, split
  transparently into sub-frames of at most 400 keys and at most the
  server's request-size limit. Hedged reads and read repair do not apply
  to batches. A batch never fails as a whole: when some keys are still
  wrong-node after one refresh-and-retry, `GetManyAsync` throws
  `PartialWrongNodeException<T>` (a `WrongNodeException` subclass) whose
  `PartialValues` holds every key that resolved; `SetManyAsync` throws a
  plain `WrongNodeException`.
- `PartialConnectionLostException<T>` (a `ConnectionLostException`
  subclass): when a connection failure interrupts a chunked batch after an
  earlier sub-frame already succeeded and the built-in reconnect-and-retry
  also fails, `PartialValues` carries what was confirmed (the resolved
  entries for a multi-get, the `HashSet<string>` of stored keys for a
  multi-set) instead of implying nothing happened. A failure on the very
  first sub-frame still throws a bare `ConnectionLostException`.

### Changed

- **Breaking: `NanocachedClient.ClientStats` gained a fourth positional
  member, `TransientRetries`.** Code that constructs or deconstructs the
  record positionally must be updated; reading the existing properties is
  unaffected.
- `WrongNodeException` and `ConnectionLostException` are no longer
  `sealed`, so the partial-result exceptions above can subclass them.
  Existing `catch` blocks keep working unchanged.

### Fixed

- Every integer field read off the wire (value and counter lengths,
  counts, TTLs, tags, discovery node counts, ports) is parsed digits-only
  with the invariant culture. A leading `+`, surrounding whitespace or
  culture-dependent forms such as `V +5` or `V  5` are no longer accepted
  and poison the connection; the counter body keeps its one documented
  exception, a single leading `-` (issue #462).
- A duplicated node name in a discovery roster no longer corrupts the
  client. `HashRing` now deduplicates (first occurrence wins) so a repeated
  name cannot inflate its share of the ring; `ConnectAsync` no longer
  dials the duplicate twice and leaks the first connection; and the
  node-list refresh no longer throws `ArgumentException` from every
  get/set/delete that triggers it (issue #461).
- A multi-get reply is bounded: its cumulative size is capped at 64 MiB,
  checked before each entry's body is read (issue #207), and cumulative
  decompression across one reply is capped at 256 MiB, counting the entry
  that crosses the cap and applied only when `Compress` is on (issues
  #386, #410). Previously a hostile or compromised node could force up to
  batch size times the per-value limit of allocation from one reply.
- A full 400-key multi-get reply, whose `M` header line can reach about
  3200 bytes, no longer trips the 1024-byte header limit and poisons the
  connection; the limit is now 4096 bytes (issue #273).
- Multi-set and multi-get sub-frames are now bounded by cumulative bytes,
  not only by key count. A batch of individually valid pairs (for example
  400 keys with 5 KiB values) could previously build a frame over the
  server's 1 MiB request limit, which the server answers by silently
  closing the connection (issue #222).
- A connection lost after a request frame was fully written no longer
  replays `IncrAsync`/`DecrAsync`, compare-and-set or `DeleteIfMatchesAsync`
  (a double increment, or a successful CAS reported as a mismatch); it
  throws `ConnectionLostException` instead. The redial-and-retry applies
  to these only when the request was provably not sent (issue #225).
- A node whose dial fails on a node-list refresh stays in the ring as a
  member without a live connection, with its reconnect cooldown armed,
  matching initial connect. Previously the node was dropped, so this
  client's primary/replica choice for nearby keys disagreed with every
  peer that did reach it until the next refresh. Newly discovered nodes
  are also dialed concurrently, not one after another under the refresh
  gate.
- Hedged reads: losing hedge legs are bounded at 32 in flight. Beyond
  that the remaining losers are awaited synchronously, so a persistently
  slow owner can no longer accumulate one detached leg per read (issue
  #276). Hedge-leg registration is rechecked against a concurrent
  `Close()`, which could otherwise register a leg after the drain had
  finished and dial a connection teardown was closing (issue #91).
- Reconnect-cooldown entries for departed addresses are purged on
  node-list refresh, and in proxy mode when the client fails over to a
  different proxy, so address churn (containers, pods) no longer leaks one
  entry per departed address for the life of the process (issues #96,
  #296).
- A redial that completes after `Close()` no longer installs its fresh
  connection and read loop into a closed client. It is discarded and the
  call throws `AlreadyClosedException` (issue #330).

## [0.3.1] - 2026-08-22

.NET-only patch release; the server and the other SDKs stay at 0.3.0.

### Fixed

- `Close()`/`Dispose()` no longer throws `InvalidOperationException` when a
  hedged-read leg finishes while the hedge set is being drained (issue
  #89). It showed up on three of nine CI runs of the v0.3.0 tag.

## [0.3.0] - 2026-08-22

Aligned release of the server and all six SDKs. Server-side, this
release fixes the cluster data-loss and availability bugs found in the
v0.2.0 end-to-end run (issues #61-#63, #66) and changes the discovery
heartbeat acknowledgment so nodes learn of evictions: upgrade nodes
before discovery servers.

### Added

- Hedged reads: `Options.ReadHedgeAfter` (`TimeSpan?`, off by default)
  sends a read to the next owner as well once the primary has been silent
  for that long, and to each further owner after another interval, taking
  the first answer. A hit from any owner is final; a miss is final only
  from the primary, since a replica's miss is provisional, so hedging never
  turns a hit into a miss. A connection-level failure hedges onward
  immediately, and `WrongNodeException` propagates exactly as on the
  non-hedged path. Needs replication of 2 or more; a non-positive value is
  rejected with `ArgumentOutOfRangeException`. Losing legs are never
  cancelled: they finish detached and are drained by `Close()`, like
  fire-and-forget replica writes. Writes are unaffected (issue #64).

### Changed

- `DiscoveryBusyException`'s message no longer claims the replica is
  "warming up after a restart"; `B` is also what a replica whose
  replication factor disagrees with the cluster's answers (issue #68).

### Fixed

- `ConnectAsync` no longer fails outright just because one of the nodes
  discovery lists can't be reached yet, typically one that just died and
  hasn't been evicted from discovery's liveness window (a few seconds).
  Every listed node is now dialed concurrently; one that can't be reached
  is installed as a member without a live connection and with its
  reconnect cooldown armed, exactly the state a member is in after dying
  mid-life, so requests for its keys fail over per request. Only a cluster
  with no reachable node at all still fails, with the last dial error. A
  node that answers but no longer identifies as a cache node remains a
  hard error (issue #67).

## [0.2.0] - 2026-08-22

First aligned release of the server and all six SDKs at one version.
0.1.x were pipeline-validation releases; as a pre-1.0 line, breaking
changes ship without a deprecation cycle and are listed below.

### Added

- `AuthenticationFailedException` (a `NanocachedException` subclass),
  raised when the server rejects the handshake secret, whether none was
  configured for a server that requires one or the secret is wrong. It lets
  callers tell a non-transient credentials problem apart from other
  failures without matching the message text.
- `Options.ReconnectCooldown` (default 1 s) and
  `Options.DisableReconnectCooldown`. After a reconnect dial to an address
  fails, calls routed to it fail immediately with the original error for
  the cooldown window instead of each paying a full connect timeout.
  `TimeSpan.Zero` means "use the default", not "disable"; use
  `DisableReconnectCooldown = true` to disable. A negative value is
  rejected with `ArgumentOutOfRangeException`.
- `NanocachedClient.Stats()` returning `ClientStats` with
  `ReplicaWriteFailures`, `ReadRepairFailures` and `RefreshFailures`:
  monotonic counters for the failures the client swallows by design, so a
  silently degrading replica or a stuck node-list refresh is detectable
  without watching for exceptions.
- Echoed response tags: the connect handshake negotiates a per-request tag
  that the server echoes, and the read loop verifies it before handing a
  response to its caller. A desynced stream is now poisoned before any
  misaligned response can resolve a queued request with a plausible wrong
  value. A pre-tag server is detected from the connection closing before
  any reply, and the client redials once in the old untagged form.
- A progress-based in-flight request timeout (30 s), armed when requests
  are outstanding and re-armed on every response. A half-open server that
  accepts the TCP connection but never answers no longer hangs
  `GetAsync`/`SetAsync`/`DeleteAsync` and everything pipelined behind them
  forever; the connection is poisoned with `ConnectionLostException`, and
  the existing redial/retry layer takes over. An idle connection is never
  closed by it (issue #42).

### Changed

- `Options.AuthSecret = ""` now means no secret, matching the other SDKs.
  Previously an explicit zero-length secret reached the wire, which the
  server rejects and closes without replying, surfacing as an opaque
  `ConnectionLostException`.
- Empty keys and requests over the server's 1 MiB request limit are
  rejected client-side with `ArgumentException`/`ArgumentOutOfRangeException`
  before any I/O. Previously the server silently closed the connection,
  which also failed every other request pipelined on it.
- A negative `CompressionThreshold` is rejected by `ConnectAsync`.
- Read repair no longer re-probes the primary on a clean miss (it already
  missed there on the normal read path) and writes the repaired value back
  with a 60-second TTL instead of none, so a repaired key can no longer
  resurrect expired data permanently.
- `HashRing.Owners` selects the top `replicas` nodes with a bounded
  insertion instead of sorting every node, which matters because it runs
  per key under the routing lock. Output is unchanged.
- `HashRing.Route` on an empty ring now throws `InvalidOperationException`
  instead of an index-out-of-range error.
- A `Close()` that races a read no longer aborts the owner walk early; the
  walk continues as in the other SDKs, and the caller still sees
  `AlreadyClosedException` (issue #47).
- The keep-alive ping key is now the reserved 21-byte `0x00` +
  `"nanocached-keepalive"` instead of the single byte `{0x00}`, which was a
  valid application key whose LRU recency every tick silently refreshed.

### Fixed

- A custom `Ca` no longer causes TLS hostname mismatches to be ignored; the
  certificate must now match the host being dialed.
- A compressed value can no longer expand without bound: decompressed
  output is capped at 64 MiB per value and surfaces as
  `DecompressionException` (issue #41).
- `Close()` no longer loses in-flight background replica writes to a race:
  a write that passed its closed check could register after the drain's
  snapshot and have its connection torn down under it. `Close()` now waits
  for every replica-write permit. Two concurrent `Close()` calls no longer
  both run the teardown.
- When the request-timeout watchdog fired, the stalled caller could see a
  raw `ObjectDisposedException` and escape the retry layer. It now always
  sees `ConnectionLostException`.
- A server FIN racing an in-flight request now surfaces as
  `ConnectionLostException` rather than a raw `EndOfStreamException`.
- The read loop could strand a request forever when its emptiness check and
  dequeue raced; it now dequeues atomically. A busy marker arriving with a
  request pending, or a trailing byte other than `\n` on an untagged fixed
  response, now poisons the connection instead of silently desyncing it.
- A failure on a replica leg of a write can no longer replace the outcome
  of the primary leg.
- Discovery responses are bounded: header and handshake lines are capped,
  node-list responses at 65536 nodes and an aggregate 16 MiB, and an
  out-of-range port is rejected as `NanocachedException` rather than
  surfacing later as a raw `ArgumentOutOfRangeException` from the socket
  layer.
- Replica writes and read-repair write-backs share one bounded pool of 32
  background permits, and read-repair write-backs are now drained by
  `Close()`. Failed TLS handshakes dispose their streams, and exceptions
  from fire-and-forget tasks are observed and counted instead of vanishing.
- The by-design swallow sites for dead replicas and failed repairs now catch
  only the SDK's own exceptions and I/O errors, so a genuine programming
  error propagates instead of being counted as a dead replica.

### Performance

- Response header lines are read through a read-only buffering stream
  instead of one 1-byte `ReadExactlyAsync` per byte.

## [0.1.1] - 2026-08-20

- First tag-driven release of the aligned SDK line. 0.1.x were
  pipeline-validation releases (see the repository release history for
  earlier changes).

[Unreleased]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.8.0...HEAD
[0.8.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.7.0...sdk/dotnet/v0.8.0
[0.7.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.6.2...sdk/dotnet/v0.7.0
[0.6.2]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.6.1...sdk/dotnet/v0.6.2
[0.6.1]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.6.0...sdk/dotnet/v0.6.1
[0.6.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.5.1...sdk/dotnet/v0.6.0
[0.5.1]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.5.0...sdk/dotnet/v0.5.1
[0.5.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.8...sdk/dotnet/v0.5.0
[0.4.8]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.7...sdk/dotnet/v0.4.8
[0.4.7]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.6...sdk/dotnet/v0.4.7
[0.4.6]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.5...sdk/dotnet/v0.4.6
[0.4.5]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.4...sdk/dotnet/v0.4.5
[0.4.4]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.2...sdk/dotnet/v0.4.4
[0.4.2]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.1...sdk/dotnet/v0.4.2
[0.4.1]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.4.0...sdk/dotnet/v0.4.1
[0.4.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.3.1...sdk/dotnet/v0.4.0
[0.3.1]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.3.0...sdk/dotnet/v0.3.1
[0.3.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.2.0...sdk/dotnet/v0.3.0
[0.2.0]: https://github.com/nanocached/nanocached/compare/sdk/dotnet/v0.1.1...sdk/dotnet/v0.2.0
[0.1.1]: https://github.com/nanocached/nanocached/releases/tag/sdk/dotnet/v0.1.1
