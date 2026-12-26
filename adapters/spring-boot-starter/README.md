# nanocached-spring-boot-starter

Spring Boot autoconfiguration for [`nanocached-spring`](../spring): the same
`CacheManager`/`Cache` adapter, wired from `nanocached.*` properties instead
of the two manual `@Bean` methods that module's README describes. Adding
this dependency and setting `nanocached.addresses` is the whole setup.

## Install

> 0.7.0 is not on Maven Central yet: its publish is planned for January 2027.
> Until then, the newest version there is 0.6.2.

```groovy
implementation 'org.nanocached:nanocached-spring-boot-starter:0.7.0'
```

```xml
<dependency>
  <groupId>org.nanocached</groupId>
  <artifactId>nanocached-spring-boot-starter</artifactId>
  <version>0.7.0</version>
</dependency>
```

Brings in `nanocached-spring` and the `org.nanocached:nanocached` SDK of
the same version, plus `spring-boot-starter`.

## Setup

```yaml
nanocached:
  addresses:
    - 10.0.0.1:8357
    - 10.0.0.2:8357
  cache:
    default-ttl: 10m
    ttl:
      sessions: 30s
```

The comma-separated string form (`addresses: "10.0.0.1:8357,10.0.0.2:8357"`)
binds identically — use whichever your configuration style prefers.

```java
@SpringBootApplication
@EnableCaching
class Application { }
```

No `@Bean` methods. The autoconfiguration registers a `NanocachedClient`
(closed with the context) and a `CacheManager` on top of it, both
`@ConditionalOnMissingBean`. Both exist only when `nanocached.addresses` is
set; with it set, define either yourself and the starter backs off just that
one, leaving the other autoconfigured.

**Inert without `nanocached.addresses`.** The autoconfiguration is gated on
that property (a `Binder`-based condition that accepts both the YAML-list
and comma-string forms), so adding the dependency alone
changes nothing — same principle as Boot's own autoconfigurations backing
off until configured. It also runs `@AutoConfigureBefore` Boot's own
`CacheAutoConfiguration`, so it wins over Boot's default manager (e.g. the
Redis starter's) with zero `spring.cache.*` configuration, and a stray
`spring.cache.type=...` left over from a migration does not override it —
those keys only steer Boot's own autoconfiguration, which has already
backed off once an explicit `CacheManager` bean exists.

## Properties

All under the `nanocached` prefix, passed straight to
`NanocachedClient.Options` / `NanocachedCacheManager.Builder` (see
[nanocached-spring](../spring) and the Java SDK for what each one means):

| Property | Maps to |
|---|---|
| `addresses` | `Options.addresses` — required, `host:port` list |
| `secret` | `Options.authSecret` |
| `tls` | `Options.tls` |
| `ca` | `Options.ca` |
| `compress` | `Options.compress` |
| `compression-threshold` | `Options.compressionThreshold` |
| `fire-and-forget-replicas` | `Options.fireAndForgetReplicas` |
| `read-repair` | `Options.readRepair` |
| `reconnect-cooldown` | `Options.reconnectCooldown` (a bare number, e.g. `2`, is seconds) |
| `read-hedge-after` | `Options.readHedgeAfter` (a bare number, e.g. `50`, is milliseconds) |
| `cache.default-ttl` | `NanocachedCacheManager.Builder.defaultTtl` (a bare number is seconds) |
| `cache.ttl.<name>` | `NanocachedCacheManager.Builder.ttl(name, ...)` (a bare number is **milliseconds** — see below) |
| `cache.allow-null-values` | `NanocachedCacheManager.Builder.allowNullValues` |
| `cache.cache-names` | `NanocachedCacheManager.Builder.cacheNames` |

`cache.cache-names` is aligned with Boot's own `spring.cache.cache-names`:
restricts the manager to a closed, eagerly-created set instead of creating
a cache on first use. An empty value (e.g. `${CACHE_NAMES:}` with the
variable unset) counts as unset, as it does for Boot's own cache providers.

Every `Duration` property above accepts Spring Boot's usual unit-suffixed
form (`2s`, `500ms`, `10m`, ...); a bare number falls back to the unit
noted in the table rather than Boot's own default of milliseconds — except
`cache.ttl.<name>`, where Spring Boot's `Map`-valued property binding
doesn't apply that per-field default, so a bare number there is always
milliseconds regardless of what `cache.default-ttl` does. Always give
`cache.ttl.<name>` entries an explicit unit suffix (e.g. `sessions: 30s`).

A cache name that contains a dot must be written in brackets, because Boot
reads an unbracketed dotted key as a nested path and binds nothing for it:

```yaml
nanocached:
  cache:
    ttl:
      "[users.by.id]": 40s     # application.properties: nanocached.cache.ttl.[users.by.id]=40s
```

`users.by.id: 40s` without the brackets would leave `@Cacheable("users.by.id")`
on the default TTL (no expiry unless `cache.default-ttl` is set), so the
starter refuses to start and names the property instead. Names without a dot
(`user_sessions`, `my-cache`, `UserCache`) need no brackets; the case of the
name is kept. An environment variable cannot name a cache with an underscore
or a dot at all (`NANOCACHED_CACHE_TTL_USER_SESSIONS` is read as
`nanocached.cache.ttl.user.sessions`, which the starter also rejects); put
such a cache in `application.properties` or YAML.
`reconnect-cooldown: 0s` (or any zero duration) disables the reconnect
cooldown outright, rather than mapping to the SDK's own default cooldown —
the one case where zero and "unset" are not the same thing.

## Usage

Once autoconfigured, the standard annotations work exactly as documented in
[nanocached-spring](../spring)'s README — `@Cacheable`, `@CachePut`,
`@CacheEvict`, `sync = true` read-through, and everything else that
module's `NanocachedCache` implements. This module contributes nothing
beyond the two beans; it does not change adapter behavior.

## Requirements

Java 17+, Spring Boot 4.0 or later 4.x, nanocached server 0.4.0 or later
(the first release with namespaces, `CLEAR` and compare-and-set).

The starter is tested on Spring Boot 4.0, 4.1 and 4.2. It does not choose
your Spring Boot version: the version your build manages applies, from
4.0.11 on. In a Gradle build that manages versions with `platform(...)`, an
older 4.0.x is raised to 4.0.11 for the modules the starter depends on but
not for the others, so use 4.0.11 or later there.

Version 0.5.1 is the last release that supports Spring Boot 3.5;
open-source support for that line ended on 2026-06-30.

## Policy note

Framework adapters are ecosystem-specific and live **outside** the
six-language SDK parity policy: parity applies to the SDK core
only.

## Building

```
cd adapters/spring-boot-starter
./gradlew spotlessApply   # format sources and build scripts (palantir-java-format)
./gradlew check           # spotlessCheck + javac -Xlint:all -Werror + Javadoc (doclint) + tests
./gradlew test            # tests only
```

The build includes the sibling `sdk/java` and `adapters/spring` sources
(Gradle composite build), so a checkout needs no locally-installed
artifacts. Gradle itself needs JDK 21+; the code compiles for Java 17
via a toolchain.

MIT license.
