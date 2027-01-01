# Changelog

All notable changes to nanocached-jcache are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow the `adapter/jcache/vX.Y.Z` tags. Every minor or major release ships
the server, the six SDKs and the seven framework adapters at one version,
whether or not a component changed; a patch release may ship only some of
them, an SDK always together with its language's adapters. What 1.0.0 will
promise is described on the [compatibility
page](https://nanocached.org/compatibility.html).

## [Unreleased]

## [0.8.0] - 2027-01-01

### Fixed

- `CachingProvider.close()` could drop a manager that another caller's `getCacheManager` created while the close was still running: the manager stayed open with its connections, a later `close()` did not close it, and `getCacheManager` returned a different manager for the same URI and class loader. Such a manager is now either closed by that `close()` or stays the one the provider returns, so the next `close()` closes it. (#2616)
- `destroyCache` on an unreachable node removed the cache from the manager but left it open, with its statistics MBean registered even after the manager was closed, so with statistics enabled the next `createCache` of that name failed with `InstanceAlreadyExistsException`. The cache is now closed before its data is cleared: `destroyCache` still throws, the name can be used again, and calling `destroyCache` again retries the clear. (#2538)
- A `createCache` that could not register its statistics MBean (another manager with the same URI and a different class loader has a cache of that name) threw but left the cache in the manager, so every later attempt failed with "already exists". The cache is now removed again. (#2538)
- A `destroyCache` or `close` that ran while `createCache` or `enableStatistics` was still turning statistics on could leave the closed cache's statistics MBean registered for good. Statistics are no longer registered for a closed cache. (#2538)
- `putAll` treated existing keys as new when their current values together exceeded the 16 MiB a batch reply can carry: it fired `Created` instead of `Updated`, applied the creation expiry, and with a zero update expiry stored the new value instead of removing the entry. It now reads again the keys a full reply may have left out. (#2538)
- A `createCache` that `CacheManager.close()` overtook returned an open cache from the closed manager and, with statistics enabled, left its statistics MBean registered, so `createCache` of that name on a new manager with the same URI failed with `InstanceAlreadyExistsException`. It now throws `IllegalStateException`, as on a manager that was closed before the call, and leaves nothing behind. (#2617)
- Closing a cache did not call `close` on its `ExpiryPolicy` and its registered `CacheEntryListener`s that implement `java.io.Closeable`, as JSR-107 requires, so a policy or listener that owns a thread, file or connection leaked it on `Cache.close()`, `destroyCache`, `CacheManager.close()` and `CachingProvider.close()` alike. Each instance is now closed once when its cache is closed; one that throws from `close` is reported on `System.err` and does not stop the others. A `Closeable` instance that one factory hands to several caches is therefore closed with the first of them: let the factory create one per cache. A `createCache` or `registerCacheEntryListener` that fails after creating a listener (a failing filter factory, a cache closed meanwhile) also closes what it created, and a `registerCacheEntryListener` that a close overtook now throws `IllegalStateException` instead of leaving a listener on the closed cache. Listener and filter factories now run outside the cache's registration lock, so two concurrent registrations of equal configurations may both call the factory before one is rejected. A listener removed with `deregisterCacheEntryListener` is not closed, and neither is a `Closeable` event filter. (#2618)
- A cached value that is or contains a `java.lang.reflect.Proxy` of an interface only the class loader passed to `getCacheManager` can see (the adapter in a parent loader, the application's interfaces in a child) could not be read back: every hit threw `CacheException` caused by `ClassNotFoundException`, while a plain class from the same loader was read. The proxy's interfaces are now resolved with the manager's class loader, like every other class of the value. One read that succeeded now fails: a value whose class wrote such a proxy as data it never reads back (a custom `writeObject`, or a field the class no longer has) was read because the proxy could not be resolved and was skipped; the proxy is now resolved, so when the JVM-wide serial filter rejects one of its interfaces or the generated proxy class the whole value fails with `CacheException` caused by `InvalidClassException`, as with a plain `ObjectInputStream`. (#2619, #2679)
- `createCache` for a name that already exists ran the `ExpiryPolicy`, listener and filter factories before it threw `CacheException`, and closed nothing of what they created, so every such call leaked one `Closeable` policy and one of each `Closeable` listener. The factories no longer run when the name is taken. A `createCache` that loses the name to a concurrent one for the same name closes the policy and listeners it created; an instance that a cache of the manager also holds, such as one that a factory handed to both calls, stays open and is closed with that cache. Only the caches registered in the same manager at that moment count: an instance shared with a cache of another manager, with a cache that is still being created, or with one that was closed meanwhile is closed by the losing call, so let the factory create one instance per cache. A factory that throws for a name that already exists is therefore no longer reached: the call fails with `CacheException` ("already exists"). (#2655)

## [0.7.0] - 2026-12-01

Never published to Maven Central: the Central Portal refused the 0.7.0 deployment on 2026-12-01 because the organization's monthly release limit was used up. The changes below reach Maven Central with 0.8.0, which follows 0.6.2 there.

### Changed

- **Breaking:** a `nanocached.*` property the provider does not read (for example a mistyped `nanocached.tsl`) is now a `CacheException` naming it, where it used to be ignored: a mistyped TLS key left TLS off and sent the secret in the clear. Properties outside the `nanocached.` prefix are still left alone. The check runs on every `getCacheManager` call, including one that returns the existing manager for the same URI and class loader (whose properties are otherwise ignored, as JSR-107 allows). (#1457)

### Fixed

- Documentation: the README's setup example used `CreatedExpiryPolicy`, whose `getExpiryForUpdate()` is `null`, which this adapter treats as eternal, so every entry the example overwrote never expired. The example now uses `ModifiedExpiryPolicy`, and the README says which policies have that problem. The source comments (and the 0.4.8 entry below) said that a manager created without a class loader deserializes values with the reading thread's context class loader; the provider substitutes its default class loader, the adapter's own, so that fallback is never used. The comments are corrected, and the README now says so and to pass the application's loader. (#2101)
- `CacheManager.getProperties()` always returned an empty `Properties`, where JSR-107 says it returns the properties the manager was created with. It now returns a copy of them (defaults included, taken when the manager was created), leaving out `nanocached.secret` so the cluster credential is not handed to code that only holds the manager. (#2086)
- Statistics were recorded while they were disabled: `enableStatistics(name, false)` (and a cache created with statistics off) only left the MBean unregistered, so operations still counted and appeared once statistics were enabled — with statistics off, `get("a")`, `get("b")` and `put("c", ...)` followed by `enableStatistics(name, true)` showed `CacheMisses` 2 and `CachePuts` 1 instead of 0. Operations now count only while statistics are enabled, as in the JSR-107 reference implementation; the counts gathered before a disable are kept. (#2082)
- Listener events did not follow JSR-107 1.1's `CacheEntryEvent`: a `Removed` event's `getValue()` returned `null` instead of the removed value (the same as `getOldValue()`, where 1.0 listeners read it), and `getOldValue()` threw `UnsupportedOperationException` when there was no old value (a create, the two-argument `replace`, a previous value that could not be deserialized) instead of returning `null`. The exception escaped from the `put` or `replace` after the write had landed, so a listener that read the old value without checking `isOldValueAvailable()` made a successful write look failed.
- `destroyCache` after `Cache.close()` left the cache's data on the server: `close()` deregisters the cache, and `destroyCache` cleared the namespace only when it found the name registered, so a destroy after a close was a silent no-op and a cache re-created under the same name still saw the old entries. `destroyCache` now clears the namespace through the manager's client when the name is not registered; closing a handle alone still does not delete data. (#1678)
- `getAndPut`, `getAndReplace` and `getAndRemove` recorded no hits or misses, and `putIfAbsent`, `replace(K, V)`, `replace(K, V, V)` and `remove(K, V)` recorded none either, so `CacheHits` and `CacheMisses` stayed 0 for them with statistics enabled. Every operation JSR-107's "Statistics Effects of Cache Operations" table lists now records hits, misses, puts and removals as the table, the reference implementation and the TCK's `CacheMBStatisticsBeanTest` do: a hit when a mapping exists (for the two CAS forms even when the old value does not match), a miss when it does not. Not counted, as the README's statistics section now says: the removals of `removeAll()` (the wire protocol does not report how many entries a namespace clear removed) and `invoke`/`invokeAll` (unsupported). (#1679)
- The README said the value size limit is measured after serialization and optional compression. The SDK checks the serialized value before compressing it, so a value over the limit is rejected even if it would compress to less; the README now says so. (#1603)
- `put`, `putAll`, `replace(K, V)` and `remove(K)` threw `CacheException` ("failed to deserialize cache value") after the write had already landed when the key's previous value could not be deserialized any more (a changed `serialVersionUID`, a class removed by a redeploy, a serial-filter rejection): the old value was decoded as an argument to the listener event, before the event machinery checked for listeners, and `putAll` stopped between its expiry groups, leaving the later groups unwritten. The previous value is now decoded only when a listener is registered, and if it cannot be decoded the event fires without an old value; the write succeeds. `getAndPut`, `getAndReplace`, `getAndRemove`, `replace(K, V, V)` and `remove(K, V)` still throw, since their result depends on the old value. (#1485)
- `put`, `putAll`, `remove(K)` and `replace(K, V)` still threw after the write had landed when decoding the previous value raised a `LinkageError` (`ExceptionInInitializerError` from a stored class whose static initializer fails, `NoClassDefFoundError` after a redeploy), which the fix above did not cover because it caught only `RuntimeException`. A `LinkageError` is now treated like any other undecodable previous value: the event fires without an old value. (#1550)
- `registerCacheEntryListener` accepted a `CacheEntryListenerConfiguration` equal to one already registered, so that listener received every event twice and one `deregisterCacheEntryListener` (which matches by `equals`) removed both. JSR-107 specifies an `IllegalArgumentException`; the registration is now rejected with one, both from the API call and for a configuration given at `createCache` (which then fails without registering the cache). (#1549)
- A listener or filter that threw any `RuntimeException` other than `CacheEntryListenerException` (and a filter throwing anything, since it ran outside the `try`) made a `put`, `replace` or `remove` that had already landed throw, skipped every listener registered after it, and stopped `putAll` between its expiry groups, leaving the later groups unwritten. The exception is now logged and delivery continues with the next listener; the write succeeds. (#1948)
- `getConfiguration` returned the caller's own configuration object, so changing a `MutableConfiguration` reused as a template after `createCache` changed the types `getCache(name, K, V)` checks and the flags the cache reports; `isManagementEnabled()` reported whatever the caller set, and `isStatisticsEnabled()` stayed `false` after `enableStatistics(name, true)`. The cache now keeps its own copy, with management always off; `getConfiguration` returns a fresh copy each call, and `enableStatistics` updates its statistics flag. (#1949)
- `putAll` resent a whole expiry group, up to three times, after the SDK reported a wrong-node error for it, though every other key of the group had already been stored, so a key another client had written in between was overwritten with this call's older value. The wrong-node error now propagates as a `CacheException`, as it does for `getAll` once the SDK's retry is spent, and nothing is resent. (#1950)
- **Key format change:** two `equals()`-equal keys could get different wire keys when one held the same `String`, boxed primitive, `UUID`, `BigInteger` or `BigDecimal` instance twice and the other two equal copies: JDK serialization writes a repeated instance as a back-reference. A multi-argument key such as Spring's `SimpleKey` (through Spring's JCache bridge) for `(from, from)` was stored under one key and evicted under another, so the evict missed and the stale value was served. A value of those types equal to one already written is now always written as a back-reference, so such keys encode the same. An entry cached under a key that held two separate equal values of those types becomes a miss once. (#1996)
- `registerCacheEntryListener` and `deregisterCacheEntryListener` did not update the configuration `getConfiguration` returns, so it still listed a deregistered listener and left out one registered later; a cache created from that configuration (`createCache("b", a.getConfiguration(CompleteConfiguration.class))`) got the deregistered listener back. Both now add or remove the listener configuration as well, as the JSR-107 reference implementation does. `deregisterCacheEntryListener(null)`, a silent no-op before, now throws `NullPointerException`, as `registerCacheEntryListener(null)` and the reference implementation do. (#1997)

## [0.6.2] - 2026-11-03

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.1] - 2026-11-02

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.0] - 2026-11-01

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Changed

- With an access-based `ExpiryPolicy` (`AccessedExpiryPolicy`,
  `TouchedExpiryPolicy`), `get()` reads and refreshes the TTL in one wire
  step (`getAndTouch`) instead of a read followed by a full re-write: the
  value no longer travels back to the node, and a write landing between
  the two is no longer overwritten with the value the `get()` observed. An
  access duration of zero returns the value and expires the entry in the
  same step. Needs a server release that includes the `t` command and a
  Java SDK release that includes `getAndTouch`; against an older server
  `get()` under an access policy fails with a `CacheException` caused by
  the SDK's `ServerTooOld`.
- With an access-based `ExpiryPolicy`, `getAll` reads and refreshes the
  TTL of every key in one batched touch (`getManyAndTouch`) instead of a
  batched read followed by a batched re-set of the values it read: one
  round trip per owning node as before, but a write landing between the
  read and the refresh is no longer overwritten with the value `getAll`
  observed. A zero access duration expires the hits in the same step
  instead of one `delete` per hit. Needs a server release that includes
  the `y` command and a Java SDK release that includes `getManyAndTouch`;
  against an older server `getAll` under an access policy fails with a
  `CacheException` caused by the SDK's `ServerTooOld`. Without an access
  policy `getAll` is unchanged.

### Fixed

- `getAll()` under an access expiry of zero no longer re-fetches the keys of
  a batched touch whose frame was sent and whose connection was then lost.
  Those keys come back from the SDK as unresolved, like the keys it never
  sent, and the adapter's one follow-up for a connection failure fetched them
  again with the same zero TTL — asking for values the lost frame may already
  have consumed and reporting them as misses. An expiring batch now
  propagates the failure, with the values resolved so far on it; a positive
  access TTL keeps the follow-up, and a wrong-node remainder is still retried
  under any TTL.

## [0.4.8] - 2026-10-21

### Fixed

- `getAll` and `putAll` keep resolving when their one follow-up call
  after a mid-batch connection failure meets a ring change: the
  remainder is resent through the wrong-node retry, and a second
  connection failure is reported as a `CacheException`. The follow-up's
  own failure used to escape as the SDK's raw exception, with the
  values the batch had already resolved discarded. `getAll` also
  retries a whole-batch wrong-node answer under the same budget
  `putAll` has.
- A `Character` key holding a lone surrogate is rejected with
  `IllegalArgumentException`, as a `String` key holding one is. It was
  encoded through UTF-8, which turns every lone surrogate into `?`, so
  such keys all addressed one entry.
- Backend failures are reported as `CacheException` (with the SDK's
  exception as the cause), as every `javax.cache.Cache` operation
  declares: a stopped node used to surface as
  `NanocachedException.ConnectionFailed`, a value over the size limit as
  `IllegalArgumentException`, and a value that could not be read back as
  `IllegalStateException` (#676).
- `getAndPut`, `getAndReplace`, `getAndRemove`, `replace(k, old, new)`
  and `remove(k, old)` retry their compare-and-set until it succeeds or
  5 seconds have passed, and then fail with `CacheException`. The fixed
  budget of ten attempts they had, followed by an unconditional write or
  delete, was exhausted by four writers on one key in ordinary use, so
  the same previous value was returned to more than one caller and
  `getAndRemove` handed out a value it had not removed (#677, #726).
- Values are deserialized with the class loader the `CacheManager` was
  created with (`getCacheManager(uri, classLoader, props)`), or the
  reading thread's context class loader when none was given, instead of
  the adapter's own loader, which cannot see application classes in a
  child loader: every cache hit failed with `ClassNotFoundException`
  (#675).
- `getCacheManager` reports a property it cannot parse, or that the
  client rejects, as a `CacheException` naming the property instead of a
  raw `NumberFormatException`/`IllegalArgumentException`; booleans accept
  only `true`/`false`, so `nanocached.tls=yes` no longer silently connects
  in plaintext; `nanocached.reconnect-cooldown-millis=0` now disables the
  cooldown, as the Boot starter's zero does (#728).
- A `String` key that is not well-formed UTF-16 (a lone surrogate) is
  rejected with `IllegalArgumentException` instead of being encoded as
  `?`, which made `"x\uD800"`, `"x\uD801"` and `"x?"` one cache entry
  (#679).

## [0.4.7] - 2026-10-19

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.6] - 2026-10-17

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.5] - 2026-10-15

### Fixed

- A `nanocached.addresses` entry that is not a valid `host:port` (no port,
  empty host, non-numeric or out-of-range port) now fails with a
  `CacheException` naming the entry, instead of escaping as an
  `ArrayIndexOutOfBoundsException`. The last colon splits the entry, so a
  bracketed IPv6 host works (PR #531).
- The static thread pool behind `removeAll(Set)` no longer keeps up to 256
  idle threads alive for the life of the JVM after one large call: its core
  threads now exit after 2 seconds idle, so the pool drains back to zero
  threads (and stops pinning the adapter's classloader across redeploys).

## [0.4.4] - 2026-09-09

First release: a JSR-107 (`javax.cache`) provider on the Java SDK.
