# Changelog

All notable changes to nanocached-django are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow the `adapter/django/vX.Y.Z` tags. Every minor or major release ships
the server, the six SDKs and the seven framework adapters at one version,
whether or not a component changed; a patch release may ship only some of
them, an SDK always together with its language's adapters. What 1.0.0 will
promise is described on the [compatibility
page](https://nanocached.org/compatibility.html).

## [Unreleased]

## [0.8.0] - 2027-01-01

### Fixed

- `shutdown()` (or `close()` with `OPTIONS["CLOSE_ON_REQUEST"]`) could block other threads forever: it stopped the loop without waiting for the operations still running on it, so one that was sleeping before a retry (the node had answered with a retryable error) was never resumed. `shutdown()` now waits for the operations in flight, which fail with a `ConnectionError` or the SDK's `AlreadyClosedError` as soon as they resume on the closed client. (#2526)
- When the first connect failed, every thread waiting for it ran its own connect attempt, one after another: with a server that accepts connections and does not answer, six threads failed after 5, 10, 15, 20, 25 and 30 seconds. The threads that wait for a connect now share it, and its failure; the next operation after a failure connects again. (#2526)
- `delete_many()` (and `set_many()` with a zero or negative timeout) started one task per key on the loop every thread shares, so a large batch held up all other cache operations of the process and took memory in proportion to its size. It now runs at most 400 deletes at a time; a failed delete still does not stop the rest, unless all 400 fail with a connection error: the remaining keys are then not sent, so that a dead node costs one timeout and not one per 400 keys. (#2526)

## [0.7.0] - 2026-12-01

### Added

- `OPTIONS["DISABLE_RECONNECT_COOLDOWN"]` is passed through to the SDK as
  `disable_reconnect_cooldown`. Since the SDK started reading
  `reconnect_cooldown=0` as the default, this switch is the only way to turn
  the reconnect cooldown off, and the backend did not forward it.

### Changed

- **Breaking:** an `OPTIONS` key the backend does not know now raises `ImproperlyConfigured` when the cache is created. Before, it was ignored, so a misspelled `"Tls": True` left TLS off and sent the secret in the clear. Django's own `MAX_ENTRIES` and `CULL_FREQUENCY` (either case) are still accepted.
- **Breaking:** `nanocached_django.__version__` is gone. It read `"0.1.0"` while the package was 0.6.2 and nothing kept it current; use `importlib.metadata.version("nanocached-django")`.

### Fixed

- The README said the value size limit is measured after compression when `OPTIONS.COMPRESS` is on. The SDK checks the value before compressing it, so a value over the limit is rejected with `ValueError` even if it would compress to less; the README now says so. (#1603)
- `shutdown()` blocked forever in a `fork()` child that had inherited a started bridge (Gunicorn `preload_app = True`, or uWSGI without `lazy-apps`, with a cache touch in the master before the fork), because it waited on a loop whose thread did not survive the fork. With `OPTIONS["CLOSE_ON_REQUEST"]` the first request in a worker that had not used the cache (a health check, a static file) reached `close()` and hung the worker; a worker-exit hook calling `shutdown()` hung the same way. In a child, `shutdown()` and `close()` now drop the inherited loop and client without waiting on them and return, leaving the parent's connection alone; the next cache operation starts a fresh loop. (#1482)
- The reset of the backend's locks in a forked child did not cover the private bridge of a `CLOSE_ON_REQUEST` instance, so a lock another thread held at the moment of the fork stayed locked in the worker. Those bridges are now reset too. The README's "Preforking servers" section now says what is covered. (#1482)
- A cache operation running while another thread called `shutdown()` (or `close()` with `OPTIONS["CLOSE_ON_REQUEST"]`) could block its thread forever. The operation read the loop under the bridge lock but submitted its coroutine after releasing it; a submission that landed after the shutdown had stopped the loop was discarded by `loop.close()` and never completed, and one that landed after `loop.close()` raised `RuntimeError: Event loop is closed`. The submission is now made under the same lock, so it always reaches a running loop. (#2107)
- `set_many()` sent the whole batch again after the SDK's `set_many` raised a plain `WrongNodeError`. That error comes after the SDK's own refresh and retry, with every other key already stored, so the resend wrote those keys again with the old values and could overwrite a newer write from another process, and the call still raised. The error now reaches the caller without a resend; the remainder retry after `PartialSetConnectionLostError` is unchanged. (#1954)

## [0.6.2] - 2026-11-03

No changes. Version aligned with the rest of the project: every release
ships the server, the six SDKs and the seven framework adapters at one
version, whether or not a component changed.

## [0.6.1] - 2026-11-02

### Fixed

- `timeout=float("inf")` raised `OverflowError` and a timeout beyond 2**64-1 seconds (for example `10**30`) raised the SDK's `ValueError`, while Django's `LocMemCache` accepts both and never expires the entry. Such timeouts now mean "never expires", the same as `timeout=None`. (#1187)

### Changed

- Minimum Django version is now 5.2 LTS (`Django>=5.2`). Django 4.2's extended support ended on 2026-04-07; 0.6.0 is the last release that supports it. CI now tests both the 5.2 floor and the current 6.x line instead of only the newest release. `requires-python` is unchanged (3.11+).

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

- `touch()` is the wire's own touch instead of a read followed by a full
  re-write: the TTL is replaced on the node in place, no value travels
  either way, and a write that lands at the same time is no longer
  overwritten with the pre-touch value. Django's `timeout=None` removes
  the TTL; `0` or a negative timeout still deletes the entry. Needs a
  server release that includes the `t` command and a Python SDK release
  that includes `touch`; against an older server `touch()` raises
  `ServerTooOldError`.

## [0.4.8] - 2026-10-21

### Fixed

- `LOCATION = "[::1]:8357"` connects: the brackets around an IPv6
  literal are stripped before the address reaches the SDK, which used to
  try to resolve `[::1]` as a host name and fail on the first cache call
  (#729).
- An `int` outside the signed 64-bit range (for example `10**4300`) is
  pickled like any other value instead of raising `ValueError` from the
  decimal fast path; `incr`/`decr` on such a key raise `NotNumericError`
  as for any non-counter value (#679).
- README: `add()` has been atomic (put-if-absent) since the wire gained
  compare-and-set; only `touch()` is get-then-set. The Python SDK
  requirement now matches `pyproject.toml`, the minimum server version
  is named, and new sections describe an unreachable node and the
  request size limit (#672, #736).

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

- Every short-lived thread or ASGI request context used to build its own
  `NanocachedCache` with a private loop thread, client and sockets that
  were never released (`close()` is a no-op by default and the keepalive
  pings stop the server's idle timeout from reclaiming them), eventually
  exhausting the node connection limit. Instances with the same
  connection options now share one loop thread and client, closed at
  interpreter exit. `shutdown()` now applies to all instances sharing it;
  `CLOSE_ON_REQUEST` instances keep a private one.

## [0.4.4] - 2026-09-09

First release: a Django cache backend on the Python SDK.
