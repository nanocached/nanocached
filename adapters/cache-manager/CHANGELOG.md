# Changelog

All notable changes to nanocached-cache-manager are documented here. The
format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow the `adapter/cache-manager/vX.Y.Z` tags. Every minor or major
release ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed; a patch release may ship only
some of them, an SDK always together with its language's adapters. What 1.0.0
will promise is described on the [compatibility
page](https://nanocached.org/compatibility.html).

## [Unreleased]

## [0.8.0] - 2027-01-01

### Fixed

- A stored value that is not valid UTF-8 (an entry another application left in the same namespace, such as a Python pickle or a Java-serialized object) made `get` throw a `TypeError` and made `mget` throw for the whole batch, losing every good value next to it. Such an entry is now a miss (`undefined`), like one that is not valid JSON, and is left in place. (#2713)

## [0.7.0] - 2026-12-01

### Added

- `disableReconnectCooldown` is passed through to the SDK. Since the SDK
  started reading `reconnectCooldownMs: 0` as the default, this switch is the
  only way to turn the reconnect cooldown off, and the store did not forward
  it.

### Fixed

- `mdel()` rejected as soon as one delete failed, while the other deletes of its 400-key chunk could still be in flight, and never sent the later chunks: deleting 1,000 keys with a failure in the first chunk left keys 401–1,000 in the cache. `mset()` with a negative `ttl` deletes through the same path. Every delete is now sent and settled first, and the call then rejects with the first failure, as the Django backend's `delete_many` and the JCache adapter's `removeAll` do. (#2081)
- `set()`/`mset()` with a `ttl` of `Infinity`, or any value past the SDK's range, threw a `RangeError` from the SDK. It now writes with no expiry, as the Django backend does. (#1851)
- The README said the value size limit is measured after compression when `compress` is on. The SDK checks the value before compressing it, so a value over the limit is rejected with `RangeError` even if it would compress to less; the README now says so. (#1603)
- `mset()` sent the whole batch again after the SDK's `setMany` threw a plain `WrongNodeError`. That error comes after the SDK's own refresh and retry, with every other key already stored, so the resend wrote those keys again with the old values and could overwrite a newer write from another client, and the call still failed. The error now reaches the caller without a resend. (#1953)

## [0.6.2] - 2026-11-03

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.1] - 2026-11-02

### Fixed

- A stored value that is not valid JSON (an entry another application left in
  the same namespace, or one written with a different serialization) made
  `get` throw a `SyntaxError` and made `mget` throw for the whole batch,
  losing every good value next to it. Each entry is now decoded on its own and
  one that does not parse is a miss (`undefined`), like the Django adapter's
  `get_many` (#1205).

## [0.6.0] - 2026-11-01

### Changed

- Built and type-checked with TypeScript 7 (a development dependency only;
  no change to the published package). `tsconfig.json` now names `node` in
  `types`, which TypeScript 7 no longer includes implicitly.

## [0.5.1] - 2026-10-27

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.5.0] - 2026-10-26

### Changed

- The minimum supported Node.js is 22 (`engines.node` is `>=22`, was
  `>=20`), as for the TypeScript SDK this adapter is built on: Node 20 reached
  end of life on 2026-04-30. The test suite now runs on Node 22, 24 and the
  current LTS.

## [0.4.8] - 2026-10-21

### Changed

- Storing `undefined` throws `NoCacheableError` instead of being a
  silent no-op, and the config's `isCacheable` predicate is honoured by
  `set` and `mset` (the whole batch is checked before any entry is
  written). This is what cache-manager's own memory store and
  `cache-manager-redis-yet` do; the README's claim that the old no-op
  matched the Redis store was wrong. Through `wrap()` the difference is
  an `error` event instead of silence (#679).

### Fixed

- `mset` stores an entry whose key is `"__proto__"` instead of dropping
  it: the batch was collected on a plain object, where assigning that
  key sets the prototype. `set` on the same key always worked, so the
  two calls disagreed about one key (#730).
- The README no longer claims hedged reads for `mget`/`mset` (the SDK
  applies them to single-key reads only), names the minimum server
  version, and describes what happens when the node is unreachable and
  when a value is over the request size limit (#672, #736).

## [0.4.7] - 2026-10-19

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.6] - 2026-10-17

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.5] - 2026-10-15

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.4.4] - 2026-09-09

First release: a `cache-manager` v5 `Store` (`nanocachedStore`) for the TypeScript SDK.
