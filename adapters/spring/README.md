# nanocached-spring

Spring Cache adapter for the [nanocached](https://github.com/nanocached/nanocached)
Java SDK: `org.springframework.cache.CacheManager` / `Cache` implemented on
`org.nanocached:nanocached`, so `@Cacheable`, `@CachePut`, `@CacheEvict` and
friends run against a nanocached cluster.

- **Named cache ⇄ namespace.** Each Spring cache is one nanocached
  namespace named after it — same key in two caches never collides, and
  `Cache.clear()` is the namespace's `CLEAR` on every node (no key scan:
  one sub-map removal, with the entries freed off the node's cache
  thread, so other requests are not held up behind it).
- **`get`/`put`/`evict`** map to the SDK's namespaced get/set/delete, with
  all of its routing, replication, hedged reads and retries.
- **`get(key, valueLoader)`** (read-through) computes on a miss once per
  key per JVM: concurrent callers for the same key wait for the loader
  already running and share its result, and no lock is held across the
  loader or the network, so loaders that read other keys of the same
  cache never deadlock each other and virtual threads are not pinned.
  Processes sharing the cluster may compute concurrently (last write
  wins) — the usual stampede trade-off, same as Spring's other
  non-distributed adapters.
- **Per-cache TTL**, a default TTL, and `Duration.ZERO` = no expiry. A
  TTL rounds up to whole seconds (the wire's unit): 1.2 s becomes 2 s, so
  an entry never expires earlier than asked.
- **Null caching** on by default (Spring's `NullValue` marker), like
  Spring's own cache implementations; disable with
  `allowNullValues(false)`.

## Install

> 0.7.0 is not on Maven Central yet: its publish is planned for January 2027.
> Until then, the newest version there is 0.6.2.

```groovy
implementation 'org.nanocached:nanocached-spring:0.7.0'
```

```xml
<dependency>
  <groupId>org.nanocached</groupId>
  <artifactId>nanocached-spring</artifactId>
  <version>0.7.0</version>
</dependency>
```

Brings in the `org.nanocached:nanocached` SDK of the same version. Spring
Boot applications should use the starter instead
(`nanocached-spring-boot-starter`), which depends on this module.

## Setup

Two beans set the adapter up — the SDK client and the manager — plus
`@EnableCaching`. Without the Spring Boot starter nothing happens by
merely adding the dependency or editing `application.yaml`: these beans
are the setup.

```java
@Configuration
@EnableCaching
class CacheConfig {

    // destroyMethod: the client owns real connections; Spring closes it
    // with the context. The manager borrows it and needs no closing.
    @Bean(destroyMethod = "close")
    NanocachedClient nanocachedClient() {
        return NanocachedClient.connect(new NanocachedClient.Options()
                .addresses(List.of(new NanocachedClient.Address("10.0.0.1", 8357))));
    }

    @Bean
    CacheManager cacheManager(NanocachedClient client) {
        return NanocachedCacheManager.builder(client)
                .defaultTtl(Duration.ofMinutes(10))
                .ttl("sessions", Duration.ofSeconds(30))
                // .cacheNames(List.of("users", "sessions"))  // optional: closed set
                .build();
    }
}
```

In a Spring Boot app the same two beans apply, and you can source the
values from `application.yaml` yourself the ordinary way — property
binding is Boot's, nothing adapter-specific:

```yaml
nanocached:
  addresses: "10.0.0.1:8357,10.0.0.2:8357"
  default-ttl: 10m
```

```java
@Bean(destroyMethod = "close")
NanocachedClient nanocachedClient(
        @Value("${nanocached.addresses}") List<String> addresses) {
    return NanocachedClient.connect(new NanocachedClient.Options()
            .addresses(addresses.stream()
                    .map(a -> a.split(":", 2))
                    .map(a -> new NanocachedClient.Address(a[0], Integer.parseInt(a[1])))
                    .toList()));
}

@Bean
CacheManager cacheManager(
        NanocachedClient client,
        @Value("${nanocached.default-ttl:0s}") Duration defaultTtl) {
    return NanocachedCacheManager.builder(client).defaultTtl(defaultTtl).build();
}
```

Boot's `spring.cache.*` keys (e.g. `spring.cache.type`) do **not** know
this adapter; they configure Boot's own autoconfigured managers, and your
explicit `CacheManager` bean takes precedence over those — Boot's
`CacheAutoConfiguration` backs off whenever a `CacheManager` bean exists,
so with the two beans above nanocached wins even with the Redis starter on
the classpath and even with a stray `spring.cache.type=redis` left in the
yaml (`BootAutoConfigurationInteractionTest` pins all of this against real
Boot autoconfiguration). Boot users who would rather skip the two `@Bean`
methods above can instead add
[`nanocached-spring-boot-starter`](../spring-boot-starter), which
autoconfigures both beans from `nanocached.*` properties — same adapter,
zero Java config.

## Usage

With the setup in place, cache with the standard annotations —
`@Cacheable`, `@CachePut`, `@CacheEvict` work as on any other Spring
`CacheManager`:

```java
@Service
class UserService {
    @Cacheable("users")
    User findUser(String name) { /* hits the DB only on a cache miss */ }

    @CachePut(cacheNames = "users", key = "#user.name")
    User saveUser(User user) { /* refreshes the cached entry */ }

    @CacheEvict("users")
    void deleteUser(String name) {}

    @CacheEvict(cacheNames = "users", allEntries = true)
    void deleteEveryUser() {}   // one CLEAR on every node, not N deletes
}
```

`sync = true` routes through the adapter's `get(key, valueLoader)`
(per-JVM herding, see below). If the loader succeeds but storing its
result fails (the node went away between the miss and the store, or the
value is over the size limit), the adapter throws that failure as-is
rather than as a `ValueRetrievalException`, so your `CacheErrorHandler`
sees it (as a get error) and, if it swallows it, Spring invokes the
method again to produce the value — the same behaviour as Spring's Redis
cache. A loader that re-enters `get` for its own key on the same thread
is reported with an `IllegalStateException` instead of waiting on
itself. SpEL keys that name method parameters (`key = "#user.name"`)
need the `-parameters` compiler flag, as usual with Spring.

By default any cache name works — namespaces need no server-side setup, so
`getCache("anything")` creates the cache on first use. `cacheNames(...)`
switches to a closed, eagerly-created set (`getCache` answers `null` for
unknown names, letting a `CompositeCacheManager` fall through).

## Serialization

Values: pluggable `CacheValueSerializer`; the default is JDK serialization
(`JdkCacheValueSerializer`), which round-trips every `Serializable` value
including Spring's `NullValue`. Plug in JSON/Kryo when values are shared
with non-JVM readers — such a serializer must handle `NullValue` if null
caching stays enabled.

Keys: pluggable `CacheKeyConverter`. The default maps `byte[]` to its bytes
behind a one-byte `0x00` marker; `String`, boxed numbers, `Boolean`, `Character` and `UUID` to a
type-prefixed canonical string (so `"42"` and `42L` stay distinct);
Spring's multi-argument `SimpleKey` to a `0x01` marker followed by each
argument, length-prefixed and encoded by these same rules, so the bytes
depend only on the arguments' values; and everything else through JDK
serialization.
Key bytes must be canonical across every JVM sharing the cache — prefer
simple keys, or plug in a converter that knows your key type. A `String`
key (or `SimpleKey` argument) that is not well-formed
UTF-16 (a lone surrogate) is rejected with `IllegalArgumentException`
rather than being encoded as `?`, which would make it the same key as
another. One consequence of JDK serialization: equal collections of different classes (`ArrayList` versus
`List.of`, `HashSet` versus `TreeSet`) serialize differently and are
therefore different keys, although Spring would consider them equal —
use the same collection type for `@Cacheable` and `@CacheEvict`, or a
converter that canonicalizes your key type.

JDK serialization also writes an object it has already written as a
reference to the first copy. For a
`String`, boxed primitive, `UUID`, `BigInteger` or `BigDecimal` inside
such a key, the adapter writes every value `equals()`-equal to one
already written as such a reference, whether or not it is the same
instance, so a key object whose two fields hold one `String` matches an
equal one holding two separately parsed copies (and a `@CacheEvict` built
from the latter removes the former). A key that repeated such a value as
two separate instances is sent differently than before this change, so
its existing entry becomes a miss once. Other types keep plain JDK
serialization: two separate but equal instances (dates, collections,
your own classes) are written in full, the same instance twice as a
reference, so equal keys can still encode differently; so can a key whose
own `equals` is not structural (a `HashMap` built in a different
insertion order) — a converter that knows your key type avoids this.

Values are deserialized with the class loader given to
`classLoader(...)` on the builder (the Boot starter passes the
application context's), or, without one, the reading thread's context
class loader: an application whose classes live in a child loader of the
adapter's (a Boot devtools restart, a shared server library directory)
would otherwise fail every cache hit with `ClassNotFoundException`.

## Trust boundary / deserialization

`JdkCacheValueSerializer` (the default `CacheValueSerializer`) deserializes
every cached value with `ObjectInputStream.readObject()`. That means
**anyone who can write to this cache's namespace can execute code in the
process that reads it back** — the same model as Spring Data Redis's JDK
serializer. "Anyone who can write" is: any holder of the cluster's auth
secret, or, when no secret is configured, any peer that can reach the
server at all. This is not specific to nanocached; it's inherent to Java
object deserialization of untrusted bytes.

Mitigate with all of:

- **TLS + an auth secret** on the `NanocachedClient`, so only trusted
  processes can write to the namespace at all.
- **Never share a namespace (or its secret) with an untrusted writer** —
  namespaces are cheap and isolated (see above), so give each trust
  domain its own.
- **A JVM-wide serial filter** (`-Djdk.serialFilter=...`, or
  `ObjectInputFilter.Config.setSerialFilter(...)`): `JdkCacheValueSerializer`
  applies it explicitly on every deserialization, so it is honored even on
  JVMs where `ObjectInputStream` would not otherwise pick it up by
  default. The constructor overload `JdkCacheValueSerializer(ObjectInputFilter)`
  lets you supply a filter scoped tighter than the process-wide one (e.g.
  an allowlist of the value classes this cache actually stores).
- **Prefer a non-Java serialization format** where the writers aren't
  fully trusted: implement `CacheValueSerializer` with a JSON library
  (Jackson, Gson, ...) instead of using `JdkCacheValueSerializer` — JSON
  deserialization does not construct arbitrary classes the way JDK
  serialization does.

## Consistency notes

`putIfAbsent` uses the wire's compare-and-set `putIfAbsent`
and is genuinely atomic: exactly one of two racing writers for the same
key stores its value, the other gets back the winner's. Cross-JVM
`get(key, valueLoader)` stampedes are still possible as described above —
the per-key in-flight map only protects one process from computing the
same key twice.

## When the node is unreachable

Every operation fails fast with the SDK's `NanocachedException.ConnectionLost`
(a `RuntimeException`); nothing hangs. Spring's default is fail-closed:
the exception propagates out of the `@Cacheable` method. Configure a
`CachingConfigurer.errorHandler()` to degrade instead — the handler
receives get and put errors and the annotated method runs as if
uncached. `@Cacheable` on a method returning `CompletableFuture` is not
supported (`Cache.retrieve` is optional in Spring and not implemented
here) and throws `UnsupportedOperationException`.

## Value size limit

A serialized value must fit the server's request limit of 1 MiB (key
and value together, measured after serialization and before optional
compression, so compression cannot bring a larger value under it); a
larger one is rejected by the SDK with `IllegalArgumentException` before
anything is sent, which the error handler sees as a put error.

## Requirements

Java 17+, Spring Framework 7.0 or later 7.x, nanocached server 0.4.0 or later (the
first release with namespaces, `CLEAR` and compare-and-set, which
`putIfAbsent` uses).

The adapter is tested on Spring Framework 7.0 and 7.1. The version your build
manages applies, from 7.0.12 on; a Gradle build that manages versions with
`platform(...)` raises an older 7.0.x to 7.0.12.

Version 0.5.1 is the last release that supports Spring Framework 6.2;
open-source support for that line ended on 2026-06-30.

## Policy note

Framework adapters are ecosystem-specific and live **outside** the
six-language SDK parity policy: parity applies to the SDK core
only. This module exists for Spring; other ecosystems get their own
idiomatic adapters (`IDistributedCache`, Django cache backend,
cache-manager store, [JCache](../jcache), [Keyv](../keyv)) rather than
mirrors of this one.

## Building

```
cd adapters/spring
./gradlew spotlessApply   # format sources and build scripts (palantir-java-format)
./gradlew check           # spotlessCheck + javac -Xlint:all -Werror + Javadoc (doclint) + tests
./gradlew test            # tests only
```

The build includes the sibling `sdk/java` sources (Gradle composite
build), so a checkout needs no locally-installed SDK artifact. Gradle
itself needs JDK 21+; the code compiles for Java 17 via a toolchain.

MIT license.
