# Changelog

All notable changes to Nanocached.Caching are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow the `adapter/dotnet/vX.Y.Z` tags. Every minor or major release ships
the server, the six SDKs and the seven framework adapters at one version,
whether or not a component changed; a patch release may ship only some of
them, an SDK always together with its language's adapters. What 1.0.0 will
promise is described on the [compatibility
page](https://nanocached.org/compatibility.html).

## [Unreleased]

## [0.8.0] - 2027-01-01

### Fixed

- `JsonSerializer.Serialize` wrote `NanocachedCacheOptions.Secret` in clear, so a program that logged its options as JSON put the cluster's shared secret in its logs. It is now left out of what `System.Text.Json` writes, by reflection or from a source-generated context; the other options are unchanged, and reading the options from JSON still takes the secret. A program that saves its options by serializing them no longer gets the secret back.

## [0.7.0] - 2026-12-01

### Changed

- **Breaking:** `NanocachedDistributedCache` is `sealed`, and its `(NanocachedClient, NanocachedCacheOptions)` constructor is gone: it read only `Namespace` and ignored every other option. Use `(client, namespace)`, or `AddNanocachedDistributedCache`. A container still disposes the cache it created through the registration that owns its client.
- The `CancellationToken` of `GetAsync`, `SetAsync`, `RefreshAsync` and `RemoveAsync` is now passed to the SDK, so cancelling abandons the wait; it used to be checked on entry only.

### Fixed

- The README said the value size limit is measured after compression when `Compress` is on. The SDK checks the value before compressing it, so a value over the limit throws `ArgumentOutOfRangeException` even if it would compress to less; the README now says so. (#1603)
- `GetAsync` on an entry past its absolute expiry threw `NanocachedException` when the conditional delete that cleans it up could not reach the node. The delete is cleanup only, so a failure is now ignored and the call returns the miss, as a failed sliding renewal returns the hit (#1234). (#1956)
- `AddNanocachedDistributedCache(Action<NanocachedCacheOptions>)` leaked a connected client on every resolve when the namespace was invalid: the client was dialed before the cache constructor rejected the namespace, and nothing closed it. The client is now closed before the error is rethrown. (#1955)

## [0.6.2] - 2026-11-03

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.1] - 2026-11-02

### Fixed

- `GetAsync` on an entry with a sliding window threw when the renewal write
  failed (the node reachable for the read and gone for the next request),
  discarding a value it had already read. The renewal is now skipped and the
  value returned; the skip is counted in the new
  `NanocachedDistributedCache.SlidingRenewalFailures` and the first one is
  written to stderr. `RefreshAsync` still throws. (#1234)
- A `NanocachedCacheOptions.Addresses` entry such as `host:99999`, `host:0`,
  `host:-5` or `host: 80` was accepted: the port was parsed with the default
  number style and the current culture and never range-checked, so the
  mistake surfaced later as a socket error from the dial. The port must now
  be plain digits (invariant culture) within 1..65535, otherwise
  registration throws an `ArgumentException` naming the entry, as the Spring
  Boot starter does. (#1228)

### Changed

- Target framework is now `net10.0`, following the SDK; .NET 8 and .NET 9 reach end of support on 2026-11-10, and 0.6.0 is the last release that targets `net8.0`. `Microsoft.Extensions.*` references move from 8.0.0 to 10.0.14.

## [0.6.0] - 2026-11-01

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.8] - 2026-10-21

### Fixed

- An entry with an absolute expiry and no sliding window is no longer
  served up to one second past its deadline: the wire TTL rounds up to
  whole seconds, so a 1.2 s `AbsoluteExpirationRelativeToNow` lived 2 s
  on the node and a `Get` at 1.8 s hit. `Get` now checks the envelope's
  exact deadline for every entry, as `MemoryDistributedCache` misses at
  the exact time (#679).

### Fixed

- A key that is not well-formed UTF-16 (a lone surrogate) throws
  `ArgumentException` from every member instead of being encoded as
  U+FFFD, under which `"x\uD800"` and `"x\uD801"` shared one entry and
  `Get` under one returned the other's value (#679).
- `Addresses` accepts an IPv6 literal in brackets (`"[::1]:8357"`): the
  brackets are stripped before the address reaches the SDK (#729).
- README: the namespace is not interchangeable with direct SDK access
  (every value is wrapped in the adapter's envelope, so a direct write
  makes `Get` throw and a direct read sees envelope bytes), plus new
  sections on an unreachable node and the request size limit, and the
  minimum server version is named (#672, #736).

## [0.4.7] - 2026-10-19

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.6] - 2026-10-17

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.5] - 2026-10-15

### Added

- `NanocachedCacheOptions` gains `Tls`, `Ca`, `Compress` and
  `CompressionThreshold`, forwarded to the client the "owns its own client"
  overload connects. Before, a cache configured with a `Secret` could only
  connect in plaintext. Defaults are unchanged (plaintext, no compression,
  threshold 256); the names and semantics mirror the Django adapter's `TLS`,
  `CA`, `COMPRESS` and `COMPRESSION_THRESHOLD` options (#231).

## [0.4.4] - 2026-09-09

First release: an `IDistributedCache` implementation on the .NET SDK.
