import type { Socket } from "node:net";
import type { TLSSocket } from "node:tls";
import { NanocachedError, ServerRejectedError } from "./errors.js";
import { NotAdmittedError, type Admission } from "./writeOrder.js";
import {
  EMPTY_NAMESPACE,
  encodeCas,
  encodeCasDelete,
  encodeClear,
  encodeClearAll,
  encodeDelete,
  encodeGet,
  encodeIncr,
  encodeTouch,
  encodeMultiGet,
  encodeMultiSet,
  encodeMultiTouch,
  encodeSet,
  headerText,
  MAX_RESPONSE_FRAME_LENGTH,
  parseCounterValue,
  peekMultiFrameLength,
  utf8Bytes,
  tryParseResponse,
  type CasCondition,
  type MultiAckEntry,
  type MultiEntry,
  type MultiTouchEntry,
  type ParsedResponse,
} from "./protocol.js";

/** A FIFO drained from a moving head index rather than `Array.shift()`,
 * which is O(n) on a large array: with the pending queue as a plain
 * array, 200,000 concurrent requests on one connection spent 52 s in
 * `shift` alone (quadratic), where Python's `deque.popleft` and Go's
 * reslice are O(1). Consumed slots are released in bulk once the head
 * has passed half of the backing array. */
export class HeadQueue<T> {
  private items: (T | undefined)[] = [];
  private head = 0;

  get length(): number {
    return this.items.length - this.head;
  }

  push(item: T): void {
    this.items.push(item);
  }

  shift(): T | undefined {
    if (this.head >= this.items.length) return undefined;
    const item = this.items[this.head];
    this.items[this.head] = undefined;
    this.head++;
    if (this.head >= 1024 && this.head * 2 >= this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    return item;
  }

  /** Every queued item, in order, leaving the queue empty. */
  drain(): T[] {
    const drained = this.items.slice(this.head) as T[];
    this.items = [];
    this.head = 0;
    return drained;
  }
}

/** Past this capacity an emptied receive buffer is released rather than
 * kept for the next frame, so one large reply does not pin its size for
 * the connection's life. */
const RECEIVE_BUFFER_RELEASE_BYTES = 64 * 1024;

interface Waiter {
  resolve: (response: ParsedResponse) => void;
  reject: (error: Error) => void;
  /** echoed response tags: the tag this request was sent with, which its response
   * must echo — `undefined` on untagged connections. */
  tag?: number;
  unrepeatable: boolean;
}

// `Buffer.from(uint8array)` copies its input, and every caller here
// immediately hands the result to `Buffer.concat` (in encodeGet/encodeSet/
// encodeDelete), which copies again to build the final frame — a Uint8Array
// key/value paid for two copies where one suffices. `Buffer.concat` accepts
// plain `Uint8Array` entries directly, so a `Uint8Array` input is returned
// unchanged here; only the string case needs a fresh Buffer, since encoding
// text to bytes has no existing buffer to reuse.
function toBytes(value: string | Uint8Array): Uint8Array {
  return typeof value === "string" ? utf8Bytes(value) : value;
}

/** Bounds how long the connection may go without progress while requests
 * are outstanding (issue #42) — each response must arrive within this
 * window of the previous one (or of its own send, when the queue was
 * empty): without it, a half-open server that accepts the TCP connection
 * but never writes back — or stops mid-stream — would hang get/set/delete
 * forever. Generous versus the server's own 10s outbound timeouts, and
 * the same 30s the Go and Rust SDKs use. Exported as a mutable object
 * only so tests can shorten it, mirroring KEEPALIVE_TUNING. */
export const REQUEST_TIMEOUT_TUNING = { timeoutMs: 30_000 };

/** Thrown by get/set/delete when the node answers `W` (staged node join): per its
 * own current view of cluster membership, this node no longer (or not yet)
 * owns the key — the caller's routing table is stale. Carries no
 * forwarding address; `NanocachedClient` catches this to re-fetch the node
 * list and retry once (see its own doc comment), not something callers of
 * `NanocachedClient.get`/`set`/`delete` normally need to handle themselves
 * unless they're bypassing that retry (e.g. by calling a single `Connection`
 * directly). */
export class WrongNodeError extends NanocachedError {
  constructor() {
    super("nanocached: this node no longer owns the requested key");
    this.name = "WrongNodeError";
  }
}

/** A connection-level failure: the socket died (or was already dead) out
 * from under a request. In cluster mode the client treats this like `W` —
 * refresh the node list and retry once — since the usual cause is a node
 * death that discovery has since noticed. That blanket retry is only safe
 * for idempotent requests (get/set/delete/clear/multiGet/multiSet):
 * replaying incr/decr, CAS (replace/putIfAbsent) or deleteIfMatches can
 * double-apply the write, or turn a CAS that actually succeeded into a
 * reported mismatch, if the request had already reached the server and
 * only the reply was lost (issue #225). `requestWasSent` distinguishes
 * the two cases so `NanocachedClient`'s non-idempotent call sites can
 * retry only when it's provably `false`. */
export class ConnectionLostError extends NanocachedError {
  /** Whether the request this error is rejecting had already begun being
   * written to the socket. `false` only for the one case where `Connection`
   * rejects before ever calling `socket.write()` — the connection was
   * already closed when the call was made, so the frame for *this*
   * specific request definitely never reached the wire, and replaying it
   * is always safe. Defaults to `true` (the conservative "may have been
   * applied" assumption) for every other path: a `socket.write()` failure
   * partway through the frame, and an ordinary close/timeout/mismatch/tag
   * desync discovered after the frame was already handed to the socket —
   * none of those can prove the server never received (and acted on) the
   * bytes, so this stays `true` there even though the exact boundary
   * between "definitely sent" and "ambiguous" isn't tracked separately. */
  readonly requestWasSent: boolean;

  /** Whether this is the request deadline expiring (the node accepted the
   * frame and never answered). Such a request is not redialed and resent:
   * the same hung node would stall the retry for another full window, so
   * a call would take twice the timeout. Matches the Go, Rust, Java and
   * .NET SDKs. */
  readonly requestTimedOut: boolean;

  /** `cause` is the Node system error (ECONNREFUSED, ENOTFOUND, a TLS
   * handshake failure, ...) a failed dial wraps — see `connectSocket` —
   * so a caller that needs the platform's `code` still has it, under
   * this SDK's own class. */
  constructor(message: string, options?: { requestWasSent?: boolean; requestTimedOut?: boolean; cause?: unknown }) {
    super(message);
    this.name = "ConnectionLostError";
    this.requestWasSent = options?.requestWasSent ?? true;
    this.requestTimedOut = options?.requestTimedOut ?? false;
    if (options?.cause !== undefined) this.cause = options.cause;
  }
}

/** The Node system error codes a dead, unreachable or reset peer produces.
 * Deliberately a closed list (issue #1188): Node attaches a string `code` to
 * many errors that have nothing to do with the connection — an
 * `ERR_INVALID_ARG_TYPE` from `Buffer.concat` on a bad value, say — and
 * treating those as connection-shaped made the client force a discovery
 * refresh and retry a caller's programming error (in proxy mode replacing a
 * healthy connection without closing the old one). */
const CONNECTION_ERRNO_CODES: ReadonlySet<string> = new Set([
  "ECONNRESET",
  "EPIPE",
  "ECONNREFUSED",
  "ETIMEDOUT",
  "ENOTFOUND",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "ECONNABORTED",
]);

/** Whether an error is connection-shaped: our own ConnectionLostError, or
 * a Node system error for a dead or unreachable peer (ECONNREFUSED,
 * ECONNRESET, EPIPE, ...). */
export function isConnectionError(error: unknown): boolean {
  if (error instanceof ConnectionLostError) return true;
  if (!(error instanceof Error)) return false;
  const code = (error as NodeJS.ErrnoException).code;
  return typeof code === "string" && CONNECTION_ERRNO_CODES.has(code);
}

/** Thrown by get/set/delete/clear/clearAll when a request is answered the
 * retryable-error status `R` (issue #125) on every one of
 * `RETRYABLE_RETRY_DELAYS_MS.length + 1` attempts: the request itself
 * kept failing transiently — e.g. a `nanocached-proxy`'s upstream node was
 * briefly unreachable and stayed that way through the proxy's own
 * refresh-and-retry — but unlike every other error this SDK raises, the
 * connection itself is fine. It is never poisoned by `R`: a caller
 * catching (or ignoring) this error can immediately reuse the same
 * `NanocachedClient`/`Connection` for another operation. */
export class RetryableError extends NanocachedError {
  constructor() {
    super("nanocached: request failed transiently and was not accepted after retrying (connection is still usable)");
    this.name = "RetryableError";
  }
}

/** Thrown by touch/getAndTouch (issue #825) when the node answered `En` to
 * the `t` command, and by touchMany/getManyAndTouch (issue #871) when it
 * answered `En` to `y`: a node that predates the command does not know it
 * and closes the connection. Every node must be upgraded before a client
 * sends it; nothing is retried to get past it, since the same node would
 * answer the same way. `command` is the wire command the node did not
 * know. */
export class ServerTooOldError extends NanocachedError {
  constructor(public readonly command: "t" | "y" = "t") {
    super(
      `nanocached: the server does not know the ${command === "t" ? "touch" : "batched touch"} command (${command}) — upgrade every node to a release that includes it`,
    );
    this.name = "ServerTooOldError";
  }
}

/** Whether `error` is, or was caused by, the node's `En` (issue #825): a
 * sent request that fails because the connection was poisoned arrives
 * wrapped in a `ConnectionLostError`, with the original as its `cause`. */
export function wasRejectedByServer(error: unknown): boolean {
  for (let current: unknown = error, depth = 0; current instanceof Error && depth < 8; current = current.cause, depth++) {
    if (current instanceof ServerRejectedError) return true;
  }
  return false;
}

/** Thrown by incr/decr (issue #129) when the key exists but its stored
 * value isn't INCR's counter grammar, or applying `<delta>` would overflow
 * the representable range — the server answers `T` for either case, since
 * the client has no way to tell which apart without the raw stored value
 * itself. */
export class NotNumericError extends NanocachedError {
  constructor() {
    super("nanocached: the stored value is not an integer INCR can operate on");
    this.name = "NotNumericError";
  }
}

/** Thrown by incr/decr (issue #224) when the counter's new value, after
 * applying `delta`, falls outside `±Number.MAX_SAFE_INTEGER` — the wire
 * protocol's counter is a full signed 64-bit integer, but a JS `number`
 * can only represent integers exactly up to 2^53 - 1. Returning a rounded
 * `number` past that point would silently misreport the counter (and,
 * before this fix, corrupt replicas that re-encoded the rounded value —
 * see `NanocachedClient`'s `incrOnOwners`, which now forwards the exact
 * digit bytes received from the primary instead). The write itself always
 * still succeeds and is still replicated byte-exact; only the value
 * handed back from this call is unrepresentable as a `number`. */
export class CounterOutOfRangeError extends NanocachedError {
  constructor(raw: string) {
    super(
      `nanocached: counter value ${raw} exceeds the safe integer range (±${Number.MAX_SAFE_INTEGER}) and cannot be returned as a number — the write itself succeeded and was replicated exactly`,
    );
    this.name = "CounterOutOfRangeError";
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Retryable-error status (issue #125): up to 2 retries (3 attempts total)
// on the same connection before giving up with a RetryableError. The
// delay before each retry — 50ms before the first, 100ms before the
// second — mirrors the other five SDKs' identical bounded-retry policy.
const RETRYABLE_RETRY_DELAYS_MS = [50, 100];

function mayHaveBeenApplied(response: ParsedResponse): boolean {
  if (response.kind === "wrongNode" || response.kind === "retryable") return false;
  const roster = response.touchEntries ?? response.entries ?? [];
  return roster.length === 0 || roster.some((entry) => entry.kind !== "wrongNode");
}

/**
 * One already-identified (see `identify.ts`) connection to a single
 * nanocached-node. Requests are pipelined onto one TCP (or TLS) connection
 * and matched to responses in send order, since the protocol has no
 * request IDs — nanocached-node itself only ever answers in the order it
 * received requests, so this is safe as long as nothing else writes to the
 * same socket concurrently.
 */
export class Connection {
  private readonly socket: Socket | TLSSocket;
  /** echoed response tags: negotiated during identify — when true, every request
   * carries a tag the server echoes, and `onData` verifies the echo
   * against the oldest waiter before resolving it. */
  private readonly tagged: boolean;
  private nextTag = 0;
  // Chunks are accumulated in an array and only concatenated once a parse
  // can actually succeed, instead of concatenating on every onData call —
  // avoids an O(n^2) cost re-copying the whole buffer for each fragment of
  // a large value or batch reply. `neededLength` is the total frame length
  // a previous incomplete parse said it was waiting for (0 while unknown,
  // i.e. while the header itself is still incomplete): until that many
  // bytes are buffered, a new chunk is just appended.
  private receive: Buffer = Buffer.alloc(0);
  private receiveLength = 0;
  private neededLength = 0;
  private readonly pending = new HeadQueue<Waiter>();
  /** Serialises `sendOnce`'s writes so each waits for the socket to be
   * writable (`writableNeedDrain` false) before claiming its tag and
   * writing — see `whenWritable`. */
  private writeGate: Promise<void> = Promise.resolve();
  private closed = false;
  private retired = false;
  private unrepeatableRepliesAwaited = 0;
  private lastError: Error | null = null;
  private lastUsed = performance.now();
  /** The progress-based request deadline (issue #42): armed when the
   * pending queue goes from empty to non-empty, re-armed by `onData` each
   * time a response is dispatched with more still outstanding, cleared
   * once nothing is. Never fires on an idle connection. */
  private requestTimer: NodeJS.Timeout | null = null;
  /** Retryable-error status (issue #125): invoked once per `R` this
   * connection receives (whether the retry that followed ultimately
   * succeeded or not) — backs `NanocachedClient`'s `stats().transientRetries`
   * counter. `undefined` until wired up (see `setOnTransientRetry`), which
   * matters only for the handful of connections `NanocachedClient.connect`
   * opens before the client instance (and so this callback) exists; no `R`
   * can arrive before then, since identify traffic never sees one. */
  private onTransientRetry: (() => void) | undefined;

  /** Set by the socket's `"close"` handler — distinct from `closed`, which
   * `poison()` flips *before* the event fires, and from `socket.destroyed`,
   * which `destroy()` flips synchronously; only this one means the event
   * itself (and every listener on it) has run. See `whenClosed`. */
  private closeEmitted = false;

  constructor(socket: Socket | TLSSocket, tagged = false, onTransientRetry?: () => void) {
    this.socket = socket;
    this.tagged = tagged;
    this.onTransientRetry = onTransientRetry;
    this.socket.on("data", (chunk: Buffer) => this.onData(chunk));
    this.socket.on("error", (error: Error) => this.onError(error));
    this.socket.on("close", () => this.onClose());
    // An idle connection does not keep the process alive: a script that
    // ends without close() exits, as it does with the other SDKs. The
    // socket is ref'd again for as long as a request is pending (see
    // sendOnce/onData), so a reply in flight is always waited for.
    this.socket.unref();
    // A socket whose "close" has already been emitted never emits it
    // again (issue #574): a peer RST that lands between a dial's identify
    // handshake and the end of its round — the round only builds
    // Connections once its slowest dial is done — closes the socket
    // before this listener exists. Without this, `whenClosed()` would
    // wait forever and `NanocachedClient.close()` with it.
    if (socket.closed) this.onClose();
  }

  /** Deferred wiring for the `onTransientRetry` callback — see its own
   * doc comment on why this exists alongside the constructor parameter. */
  setOnTransientRetry(callback: () => void): void {
    this.onTransientRetry = callback;
  }

  /** `namespace` (first-class namespaces, issue #105) defaults to the
   * default (empty) namespace, which sends the exact legacy `G` frame —
   * see `encodeGet`. */
  async get(key: string | Uint8Array, namespace: Uint8Array = EMPTY_NAMESPACE): Promise<Buffer | null> {
    const response = await this.send((tag) => encodeGet(toBytes(key), tag, namespace));
    // A `V` carrying a TTL only ever answers a get-and-touch; one answering
    // a plain get means the streams are misaligned.
    if (response.kind === "value" && response.ttlSeconds === undefined) return response.value ?? Buffer.alloc(0);
    if (response.kind === "notFound") return null;
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  /** `t` — touch (issue #825): replaces the entry's TTL in place, to this
   * node only (cluster fan-out to every owner is `NanocachedClient`'s job,
   * as for `set`). `null` removes the TTL and `0` expires the entry at
   * once. Returns whether the key existed (`S`); `N` for a missing or
   * expired key — a touch never creates one. */
  async touch(
    key: string | Uint8Array,
    ttlSeconds: number | null,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    admit?: Admission,
    unrepeatable = false,
  ): Promise<boolean> {
    const response = await this.send((tag) => encodeTouch(toBytes(key), ttlSeconds, false, tag, namespace), admit, unrepeatable);
    if (response.kind === "stored") return true;
    if (response.kind === "notFound") return false;
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  /** `t ... G` — get-and-touch (issue #825): replaces the TTL and returns
   * the raw value, or `null` for a miss. The reply's own TTL field (the
   * TTL now in effect) is read and dropped: the caller just set it. */
  async getAndTouch(
    key: string | Uint8Array,
    ttlSeconds: number | null,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    admit?: Admission,
    unrepeatable = false,
  ): Promise<Buffer | null> {
    const response = await this.send((tag) => encodeTouch(toBytes(key), ttlSeconds, true, tag, namespace), admit, unrepeatable);
    if (response.kind === "value") return response.value ?? Buffer.alloc(0);
    if (response.kind === "notFound") return null;
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  async set(
    key: string | Uint8Array,
    value: string | Uint8Array,
    ttlSeconds = 0,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    admit?: Admission,
  ): Promise<void> {
    const response = await this.send((tag) => encodeSet(toBytes(key), toBytes(value), ttlSeconds, tag, namespace), admit);
    if (response.kind === "wrongNode") throw new WrongNodeError();
    if (response.kind !== "stored") throw this.mismatch(response);
  }

  /** Returns whether the key existed before this call. */
  async delete(key: string | Uint8Array, namespace: Uint8Array = EMPTY_NAMESPACE, admit?: Admission): Promise<boolean> {
    const response = await this.send((tag) => encodeDelete(toBytes(key), tag, namespace), admit);
    if (response.kind === "deleted") return true;
    if (response.kind === "notFound") return false;
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  /** INCR/DECR (issue #129): applies `delta` (signed) to `key`'s stored
   * counter, always namespaced on the wire (unlike get/set/delete, `i` has
   * no separate uppercase legacy form — namespace-length 0 addresses the
   * default namespace, matching `namespace`'s own default here). Returns
   * `null` on a miss, matching `get`'s own miss convention; throws
   * `NotNumericError` when the stored value isn't INCR's counter grammar
   * (or applying `delta` would overflow). `value` is the new counter,
   * decimal-parsed as a `number` — imprecisely once it passes
   * `Number.MAX_SAFE_INTEGER` (issue #224), which is why `raw` is also
   * returned alongside it: the exact ASCII digit bytes this node answered
   * with, unrounded, for a caller that needs to forward them byte-exact
   * rather than trust the parsed `number`. `ttlSeconds` is the entry's
   * remaining TTL, present only when it has one. This is the single-node
   * primitive only — `NanocachedClient` is what turns a successful
   * primary increment into a cluster-wide, drift-free write by forwarding
   * `raw` to replicas as an ordinary `set` (never `String(value)`, which
   * would re-round it), never replaying `i` there (see its own doc
   * comment); it's also what decides whether `value` is safe to hand back
   * to its own caller, throwing `CounterOutOfRangeError` when it isn't. */
  async incr(
    key: string | Uint8Array,
    delta: number,
    namespace: Uint8Array = EMPTY_NAMESPACE,
  ): Promise<{ value: number; raw: Buffer; ttlSeconds?: number } | null> {
    const response = await this.send((tag) => encodeIncr(toBytes(key), delta, tag, namespace), undefined, true);
    if (response.kind === "incremented") {
      const raw = response.value ?? Buffer.alloc(0);
      // Strict decimal-ASCII-with-optional-leading-minus grammar (issue
      // #462) — bare `Number(headerText(raw))` would silently accept
      // "+5", " 5", "1e2", etc. as if the server had answered with a
      // legitimate counter, instead of the desynced-stream signal it
      // actually is.
      const value = parseCounterValue(headerText(raw));
      if (value === undefined) {
        throw this.desynced("invalid incr value in response");
      }
      return { value, raw, ttlSeconds: response.ttlSeconds };
    }
    if (response.kind === "notFound") return null;
    if (response.kind === "notNumeric") throw new NotNumericError();
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  /** `k` — compare-and-set (issue #141): stores `value` for `key` only if
   * `cond` holds against the key's current stored bytes — see
   * `CasCondition`. Returns `true` on success (the wire's `S`), `false` on
   * a condition mismatch (the wire's `N`, the same status a miss already
   * uses — a mismatch is a normal outcome here, never an exception).
   * Always namespaced on the wire, matching `incr`'s own default here.
   * This is the single-node primitive only — `NanocachedClient` is what
   * turns a successful primary CAS into a cluster-wide, drift-free write
   * by forwarding the literal new value to replicas as an ordinary `set`,
   * never replaying `k` there (see its own doc comment, mirroring
   * `incr`'s). */
  async cas(
    key: string | Uint8Array,
    value: Uint8Array,
    cond: CasCondition,
    ttlSeconds = 0,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    unrepeatable = true,
  ): Promise<boolean> {
    const response = await this.send(
      (tag) => encodeCas(toBytes(key), value, cond, ttlSeconds, tag, namespace),
      undefined,
      unrepeatable,
    );
    if (response.kind === "stored") return true;
    if (response.kind === "notFound") return false;
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  /** `x` — compare-and-delete (issue #141): removes `key` only if its
   * current stored bytes hash to exactly `digest` (see `contentDigest`).
   * Returns `true` on success (the wire's `D`), `false` on a mismatch or a
   * missing key (the wire's `N`) — never an exception for either. Always
   * namespaced on the wire. Like `cas` above, this is the single-node
   * primitive; `NanocachedClient` forwards a successful primary delete to
   * replicas as an ordinary `delete`, never replaying `x` there. */
  async casDelete(key: string | Uint8Array, digest: string, namespace: Uint8Array = EMPTY_NAMESPACE): Promise<boolean> {
    const response = await this.send((tag) => encodeCasDelete(toBytes(key), digest, tag, namespace), undefined, true);
    if (response.kind === "deleted") return true;
    if (response.kind === "notFound") return false;
    if (response.kind === "wrongNode") throw new WrongNodeError();
    throw this.mismatch(response);
  }

  /** Clears one namespace on this node (issue #106) — `namespace`
   * defaults to the default (empty) namespace, matching `get`/`set`/
   * `delete` above. Unlike those, a clear is never key-addressed, so the
   * node never answers `W` for it (a `W` here would just be an
   * unexpected kind, handled below like any other mismatch); it's
   * `NanocachedClient` that turns this per-connection primitive into a
   * cluster-wide operation by fanning it out to every node — see its
   * `fanoutClear`. */
  async clear(namespace: Uint8Array = EMPTY_NAMESPACE, admit?: Admission): Promise<void> {
    const response = await this.send((tag) => encodeClear(namespace, tag), admit);
    if (response.kind !== "cleared") throw this.mismatch(response);
  }

  /** Flushes every namespace on this node, default included (issue
   * #106) — the `F` command's per-connection primitive; see `clear` and
   * `NanocachedClient.clearAll` for the cluster-wide fan-out. */
  async clearAll(admit?: Admission): Promise<void> {
    const response = await this.send((tag) => encodeClearAll(tag), admit);
    if (response.kind !== "cleared") throw this.mismatch(response);
  }

  /** Batched get (issues #128/#150/#151): `n` keys under one round trip
   * through the cache, instead of `n` independent `get()` calls. Always
   * namespaced on the wire (namespace defaults to the default
   * namespace, matching `incr`'s own default) — `m` has no legacy
   * uppercase form. Returns one entry per key, in request order: a
   * batch never fails as a whole (docs/protocol.html#multi), so a
   * per-key `W` lives inside the returned array, never as a thrown
   * `WrongNodeError` for the whole call. This is the single-node
   * primitive only — `NanocachedClient` is what groups keys by owner
   * and drives the per-key refresh-and-retry pass. */
  async multiGet(keys: readonly Uint8Array[], namespace: Uint8Array = EMPTY_NAMESPACE): Promise<MultiEntry[]> {
    const response = await this.send((tag) => encodeMultiGet(keys, tag, namespace));
    if (response.kind !== "multi" || response.entries === undefined) throw this.mismatch(response);
    if (response.entries.length !== keys.length) {
      throw this.desynced(
        `multi-get response roster length ${response.entries.length} does not match request key count ${keys.length}`,
      );
    }
    return response.entries;
  }

  /** Batched set (issues #150/#151): `n` keys stored under one round
   * trip, one shared `ttlSeconds` for the whole batch rather than per
   * key. See `multiGet` for the same per-key independence contract and
   * always-namespaced shape. */
  async multiSet(
    keys: readonly Uint8Array[],
    values: readonly Uint8Array[],
    ttlSeconds = 0,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    admit?: Admission,
  ): Promise<MultiAckEntry[]> {
    const response = await this.send((tag) => encodeMultiSet(keys, values, ttlSeconds, tag, namespace), admit);
    if (response.kind !== "multiAck" || response.ackEntries === undefined) throw this.mismatch(response);
    if (response.ackEntries.length !== keys.length) {
      throw this.desynced(
        `multi-set response roster length ${response.ackEntries.length} does not match request key count ${keys.length}`,
      );
    }
    return response.ackEntries;
  }

  /** `y` — batched touch (issue #871): `n` keys of one namespace touched
   * under one TTL, on this node only (cluster fan-out to every owner is
   * `NanocachedClient`'s job, as for `multiSet`). One entry per key, in
   * request order: `touched`, `missing` (a touch never creates a key) or a
   * per-key `wrongNode` — see `multiGet` for the per-key independence
   * contract. */
  async multiTouch(
    keys: readonly Uint8Array[],
    ttlSeconds: number | null,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    admit?: Admission,
    unrepeatable = false,
  ): Promise<MultiTouchEntry[]> {
    const response = await this.send((tag) => encodeMultiTouch(keys, ttlSeconds, false, tag, namespace), admit, unrepeatable);
    if (response.kind !== "multiTouch" || response.touchEntries === undefined) throw this.mismatch(response);
    if (response.touchEntries.length !== keys.length) {
      throw this.desynced(
        `multi-touch response roster length ${response.touchEntries.length} does not match request key count ${keys.length}`,
      );
    }
    return response.touchEntries;
  }

  /** `y ... G` — batched get-and-touch (issue #871): the reply is
   * `multiGet`'s roster for the keys the node touched, so a hit's value
   * carries the frame's TTL, a miss is `miss`, and a value the node had no
   * room for in its reply is also `miss` and left untouched. Unlike
   * `getAndTouch` the reply carries no per-key TTL. */
  async multiGetAndTouch(
    keys: readonly Uint8Array[],
    ttlSeconds: number | null,
    namespace: Uint8Array = EMPTY_NAMESPACE,
    admit?: Admission,
    unrepeatable = false,
  ): Promise<MultiEntry[]> {
    const response = await this.send((tag) => encodeMultiTouch(keys, ttlSeconds, true, tag, namespace), admit, unrepeatable);
    if (response.kind !== "multi" || response.entries === undefined) throw this.mismatch(response);
    if (response.entries.length !== keys.length) {
      throw this.desynced(
        `multi-get response roster length ${response.entries.length} does not match request key count ${keys.length}`,
      );
    }
    return response.entries;
  }

  /** A well-formed response of the wrong kind (a `stored` answering a G)
   * means the request/response streams are misaligned — every later
   * response would answer the wrong request, silently returning other
   * keys' data. Poison the connection, and classify as a connection error
   * so the client's retry layer redials and retries once. * Requests already queued behind the mismatched one may have been
   * resolved with misaligned data by then — the window inherent to
   * matching by order on an untagged connection, documented once for
   * every SDK at docs/protocol.html#untagged-desync.
   */
  private mismatch(response: ParsedResponse): ConnectionLostError {
    return this.desynced(`response "${response.kind}" does not match the request`);
  }

  /** Same fatal classification as `mismatch` above, but for a
   * well-formed response of the *right* kind whose roster length still
   * disagrees with the request (issues #128/#150/#151, `multiGet`/
   * `multiSet`) — the streams are just as desynced as a kind mismatch
   * would indicate. */
  private desynced(message: string): ConnectionLostError {
    const error = new ConnectionLostError(`nanocached: ${message} (connection desynced)`);
    this.poison(error);
    return error;
  }

  /** Marks the connection closed, clears the request timer, and destroys
   * the socket — every fatal path (a kind mismatch, a tag mismatch, an
   * unsolicited busy response, the request timeout, and a failed write)
   * converges here, mirroring the Python SDK's `_poison()`
   * (_connection.py), which every one of its own fatal paths already
   * goes through. Marking closed synchronously matters: destroy()'s
   * 'close' event only lands on a later tick, and the client's retry
   * layer re-checks isClosed() before then to decide whether to redial.
   * Rejecting every still-pending waiter (including whichever one
   * triggered this) is left to the 'close' handler this destroy() call
   * guarantees will fire. Safe to call more than once — only the first
   * call has any effect. */
  private poison(error: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.lastError = error;
    this.clearRequestTimer();
    this.socket.destroy();
  }

  /** Closes the connection. Goes through `poison()` so `closed` is set
   * synchronously (issue #1614): destroy()'s 'close' event lands on a later
   * tick, and a request issued in between (an operation that holds this
   * connection while a node-list refresh closes it) must be rejected by
   * `sendOnce`'s closed-at-entry check as never sent, not written into the
   * destroyed socket and reported as sent. The error is the default
   * `requestWasSent: true` one on purpose: it is what the requests already
   * written and still waiting for their reply are rejected with, and those
   * cannot be proven not to have reached the server. */
  close(): void {
    this.poison(new ConnectionLostError("nanocached: connection closed"));
  }

  closeAfterUnrepeatableReplies(): void {
    if (this.closed || this.retired) return;
    this.retired = true;
    const error = new ConnectionLostError("nanocached: connection closed");
    for (const waiter of this.pending.drain()) {
      if (waiter.unrepeatable) this.unrepeatableRepliesAwaited++;
      else waiter.reject(error);
      this.pending.push(waiter);
    }
    if (this.unrepeatableRepliesAwaited === 0) this.close();
  }

  /** Resolves once the socket's native `"close"` event has fired — i.e.
   * after every listener registered on it (including the per-target
   * open-connection bookkeeping in `client.ts`) has run. `destroy()` only
   * schedules that event; it is emitted on a later tick, so a caller that
   * needs "the connection is gone" as a settled fact (`NanocachedClient.close()`)
   * awaits this after `close()`. Resolves immediately when the event has
   * already fired — a closed socket never emits `"close"` again. */
  whenClosed(): Promise<void> {
    if (this.closeEmitted) return Promise.resolve();
    return new Promise((resolve) => this.socket.once("close", () => resolve()));
  }

  /** Whether the underlying socket has closed — locally via close(), or
   * remotely (e.g. the server's 60s idle timeout sent a FIN). Once true, a
   * caller holding this connection must open a new one; see
   * `NanocachedClient.routedConnection`. */
  isClosed(): boolean {
    return this.closed;
  }

  /** Milliseconds since the last request was sent on this connection —
   * what the keep-alive timer checks against the ping interval, so pings
   * only go out on connections real traffic isn't already keeping alive. */
  idleMs(): number {
    return performance.now() - this.lastUsed;
  }

  /** Retryable-error status (issue #125): wraps `sendOnce`, transparently
   * retrying an `R`-answered request — possible on any data command — up
   * to `RETRYABLE_RETRY_DELAYS_MS.length` times, sleeping the configured
   * delay before each retry. `R` is not a connection error (no `mismatch`,
   * no `poison`): the connection stays open and reusable throughout,
   * whether this ultimately resolves or throws `RetryableError`. Every
   * retry re-sends the request fresh (a new tag in tagged mode), same as
   * calling `sendOnce` again — the protocol has no concept of resuming a
   * specific prior attempt. */
  private async send(
    build: (tag: number | undefined) => Buffer,
    admit?: Admission,
    unrepeatable = false,
  ): Promise<ParsedResponse> {
    let response = await this.sendOnce(build, admit, unrepeatable);
    for (let attempt = 0; response.kind === "retryable"; attempt++) {
      this.onTransientRetry?.();
      if (attempt >= RETRYABLE_RETRY_DELAYS_MS.length) {
        throw new RetryableError();
      }
      await sleep(RETRYABLE_RETRY_DELAYS_MS[attempt]);
      response = await this.sendOnce(build, admit, unrepeatable);
    }
    return response;
  }

  private sendOnce(build: (tag: number | undefined) => Buffer, admit?: Admission, unrepeatable = false): Promise<ParsedResponse> {
    if (this.closed || this.retired) {
      // Issue #225: nothing was ever written for *this* call — this
      // branch returns before ever building a frame or touching the
      // socket — so it's always safe to replay, regardless of what
      // killed the connection (a previous request's failure, an
      // idle-FIN the server sent before this call was even made, ...).
      // Wrapped fresh with requestWasSent: false rather than reusing
      // `this.lastError` as-is, so this classification never depends on
      // which error the connection happened to die with.
      const cause = this.lastError;
      return Promise.reject(
        new ConnectionLostError(
          cause ? `nanocached: connection is closed: ${cause.message}` : "nanocached: connection is closed",
          { requestWasSent: false },
        ),
      );
    }
    if (admit === undefined) this.lastUsed = performance.now();

    return new Promise((resolve, reject) => {
      // Runs once the socket is writable (its buffered writes are under
      // the high-water mark): `socket.write` never refuses, so without
      // waiting for `drain` a burst of requests sat in the stream's own
      // buffer in full — 600 queued 900 KiB sets held 1.1 GB with the
      // node stalled. Requests are gated in call order, so queue order
      // still equals wire order.
      const start = (): void => {
        if (this.closed || this.retired) {
          // Nothing was written for this call: see the check at entry.
          const cause = this.lastError;
          reject(
            new ConnectionLostError(
              cause ? `nanocached: connection is closed: ${cause.message}` : "nanocached: connection is closed",
              { requestWasSent: false },
            ),
          );
          return;
        }
        // The tag is claimed in the same synchronous span that enqueues the
        // waiter and writes the frame (request pipelining's enqueue+write atomicity),
        // so tag order can never skew from queue/wire order (echoed response tags).
        const tag = this.tagged ? this.claimTag() : undefined;
        // Build before enqueueing: an encoder that rejects its input (e.g.
        // encodeSet's TTL check) must fail with nothing queued, or the next
        // response would resolve an orphaned waiter and desync the stream.
        let frame: Buffer;
        try {
          frame = build(tag);
        } catch (error) {
          reject(error);
          return;
        }
        if (admit !== undefined) {
          if (!admit()) {
            reject(new NotAdmittedError());
            return;
          }
          this.lastUsed = performance.now();
        }
        const waiter: Waiter = { resolve, reject, tag, unrepeatable };
        this.pending.push(waiter);
        // Armed only on the empty→non-empty transition: arming on *every*
        // request would let a continuous stream of new requests push the
        // deadline forever ahead of a server that has stopped answering —
        // exactly the half-open hang the timeout exists to catch.
        if (this.pending.length === 1) {
          this.armRequestTimer();
          this.socket.ref();
        }

        this.socket.write(frame, (error) => {
          if (error) {
            // A write can fail (EPIPE, ECONNRESET, ...) after the frame
            // went only partially onto the wire — desyncing every request
            // pipelined behind this one, not just this one. Poison the
            // whole connection like the other fatal paths instead of
            // splicing out and rejecting just this waiter: that used to
            // leave everything else pending until the 30s request timeout
            // eventually noticed the socket was dead. Mirrors Python's
            // `_poison()` on any write OSError (_connection.py:233-247);
            // `waiter` (and every other still-pending waiter) is rejected
            // by the 'close' handler this triggers.
            this.poison(new ConnectionLostError(`nanocached: connection failed: ${error.message}`));
          }
        });
      };

      const turn = this.writeGate.then(() => this.whenWritable()).then(start);
      // The gate never rejects: a failure is delivered to this call's
      // promise above, and the next sender must still get its turn.
      this.writeGate = turn.catch(() => {});
    });
  }

  /** Resolves once the socket's buffered writes are under its high-water
   * mark again (or the socket closed, which ends every wait): what a
   * sender waits for before writing, so the stream's own buffer holds at
   * most about one frame over the mark. */
  private whenWritable(): Promise<void> {
    if (this.closed || !this.socket.writableNeedDrain) return Promise.resolve();
    return new Promise((resolve) => {
      const done = (): void => {
        this.socket.off("drain", done);
        this.socket.off("close", done);
        resolve();
      };
      this.socket.on("drain", done);
      this.socket.on("close", done);
    });
  }

  private claimTag(): number {
    const tag = this.nextTag;
    this.nextTag = (this.nextTag + 1) >>> 0; // wrap at u32, matching the wire's width
    return tag;
  }

  /** Appends `chunk` to the receive buffer, growing it to the frame's
   * known total (`neededLength`) in one step or by doubling while the
   * header is still incomplete. Received bytes used to be kept as one
   * `Buffer` object per `data` event until the frame was complete, so a
   * peer trickling a 2 MiB reply one byte at a time held the client at
   * about 450 MiB (and a 64 MiB batch reply at 2.4 GB) — about 390 bytes
   * of bookkeeping per event. One buffer of the frame's size, filled in
   * place, holds the frame's bytes and nothing more. */
  private receiveChunk(chunk: Buffer): void {
    const needed = this.receiveLength + chunk.length;
    if (needed > this.receive.length) {
      const capacity = Math.max(needed, this.neededLength, Math.min(this.receive.length * 2, MAX_RESPONSE_FRAME_LENGTH), 4096);
      const grown = Buffer.allocUnsafe(capacity);
      this.receive.copy(grown, 0, 0, this.receiveLength);
      this.receive = grown;
    }
    chunk.copy(this.receive, this.receiveLength);
    this.receiveLength = needed;
  }

  private onData(chunk: Buffer): void {
    this.receiveChunk(chunk);
    // The body of a frame whose header is already parsed is still short:
    // nothing to parse until the rest of it has arrived. Safe for the
    // incomplete-frame backstop below too — `neededLength` is itself
    // already within it (a `V`/`I` length is capped, a batch reply's
    // total is what the backstop widens to).
    if (this.receiveLength < this.neededLength) return;

    for (;;) {
      const buffer = this.receive.subarray(0, this.receiveLength);

      let parsed;
      const incomplete = { needed: 0 };
      try {
        parsed = tryParseResponse(buffer, this.tagged, incomplete);
      } catch (error) {
        // Route through poison() (issue #187) rather than destroying the
        // socket directly: poison() flips `closed` synchronously, before
        // destroy()'s 'close' event lands next tick. A direct destroy()
        // left that window open for another request to pick this
        // connection and write to an already-dead socket.
        if (error instanceof ServerRejectedError) {
          // Issue #1876: a bare `En` answers only the oldest request still
          // waiting (docs/protocol.html); whatever was pipelined behind it
          // is never answered, so it must not inherit the rejection (which
          // `wasRejectedByServer()` would read as "the node does not know
          // this command" and never retry). Reject the oldest with it now,
          // as the Go SDK's `poisonRejecting` (#940) does, and let the
          // 'close' handler fail the rest with a plain ConnectionLostError
          // that keeps their redial/resend.
          const oldest = this.pending.shift();
          oldest?.reject(new ConnectionLostError(`nanocached: connection closed: ${error.message}`, { cause: error }));
          this.poison(
            new ConnectionLostError("nanocached: connection closed after the server rejected an earlier request", {
              requestWasSent: false,
            }),
          );
          return;
        }
        this.poison(error as Error);
        return;
      }

      if (parsed === null) {
        // A frame this large without ever completing means the server
        // will never send a valid terminator — tryParseResponse already
        // bounds the `V` header search on its own, but this is a backstop
        // covering the value body (and any other response kind), so a
        // malicious server can't wedge this open by trickling bytes that
        // never assemble into a parseable frame (issue #12 follow-up).
        // A batched `M`/`O` reply's total size depends on its roster
        // (issues #128/#150/#151) rather than one fixed value, so
        // MAX_RESPONSE_FRAME_LENGTH alone — sized for exactly one
        // maximally-sized `V` — would kill a large, perfectly legitimate
        // batch reply mid-flight. peekMultiFrameLength reads the
        // already-received header (if any) to compute the real total
        // once it's known, widening the backstop to match; every other
        // response kind's bound is completely unaffected (peek returns
        // undefined for them).
        const expectedMultiLength = peekMultiFrameLength(buffer, this.tagged);
        const limit =
          expectedMultiLength === undefined
            ? MAX_RESPONSE_FRAME_LENGTH
            : Math.max(MAX_RESPONSE_FRAME_LENGTH, expectedMultiLength);
        if (buffer.length > limit) {
          // poison() (issue #187), not a direct destroy(): see the parse-
          // failure branch above for why isClosed() must flip synchronously.
          this.poison(new NanocachedError("nanocached: response frame exceeds maximum size (connection desynced)"));
          return;
        }
        // The frame's total is known once its header is: size the
        // buffer for it now, so the rest of the body is copied straight
        // into place as it arrives.
        this.neededLength = incomplete.needed;
        if (this.neededLength > this.receive.length) {
          const grown = Buffer.allocUnsafe(this.neededLength);
          this.receive.copy(grown, 0, 0, this.receiveLength);
          this.receive = grown;
        }
        return;
      }

      // Parsed values are copies (see tryParseResponse), so the buffer
      // can be reused in place: the unparsed remainder moves to the
      // front. An emptied buffer past the release threshold is dropped,
      // so a large reply's buffer is not pinned for the connection's
      // life.
      const remaining = this.receiveLength - parsed.consumed;
      if (remaining > 0) {
        this.receive.copyWithin(0, parsed.consumed, this.receiveLength);
      } else if (this.receive.length > RECEIVE_BUFFER_RELEASE_BYTES) {
        this.receive = Buffer.alloc(0);
      }
      this.receiveLength = remaining;
      this.neededLength = 0;

      // An unsolicited "busy" response means the server hit its connection
      // limit right after accept and is about to close the connection; it
      // isn't an answer to anything we sent. Poison immediately (issue
      // #45), like the other five SDKs and the tag-mismatch path below —
      // waiting for the server's follow-up FIN would let the client keep
      // writing requests into a connection the server has already
      // declared it is abandoning.
      if (parsed.response.kind === "busy" && this.pending.length === 0) {
        this.poison(new NanocachedError("nanocached: server rejected the connection (connection limit reached)"));
        return;
      }

      const waiter = this.pending.shift();
      if (waiter === undefined) {
        // A reply nobody asked for: the peer is not speaking the protocol
        // this connection believes it is (issue #1177). Dropping it would
        // keep the pairing intact but leave the client trusting a stream
        // it can no longer vouch for, so poison like the Python and Go
        // SDKs do. Nothing is pending, so there is no waiter to reject;
        // later requests see `lastError`.
        this.poison(
          new ConnectionLostError(`nanocached: unsolicited ${parsed.response.kind} response from server (connection desynced)`),
        );
        return;
      }

      // Progress-based deadline (see send()): a dispatched response is
      // progress, so the next-oldest request gets a fresh window; with
      // nothing left waiting, clear it so an otherwise-idle connection is
      // never closed by it — and let go of the process (see the
      // constructor's unref).
      if (this.pending.length === 0) {
        this.clearRequestTimer();
        this.socket.unref();
      } else {
        this.armRequestTimer();
      }

      // Echoed response tags: on a tagged connection, verify the echoed tag against
      // the request this response is about to answer — *before* it can
      // reach any caller. A mismatch means the streams are misaligned;
      // unlike the caller-side kind check (`mismatch()`), catching it
      // here stops the misdelivery instead of merely noticing it later.
      if (this.tagged && parsed.response.tag !== waiter.tag) {
        const error = new ConnectionLostError(
          `nanocached: response tag ${parsed.response.tag} does not answer request tag ${waiter.tag} (connection desynced)`,
        );
        this.poison(error);
        // The shifted waiter is no longer in `pending`, so onClose won't
        // reach it — reject it here; the rest drain on the close event.
        waiter.reject(error);
        return;
      }

      if (this.retired && waiter.unrepeatable && mayHaveBeenApplied(parsed.response)) {
        waiter.reject(new ConnectionLostError("nanocached: connection closed"));
      } else {
        waiter.resolve(parsed.response);
      }
      if (this.retired && waiter.unrepeatable && --this.unrepeatableRepliesAwaited === 0) {
        this.close();
        return;
      }
    }
  }

  private armRequestTimer(): void {
    this.clearRequestTimer();
    this.requestTimer = setTimeout(() => {
      // Poison, exactly like a read error: the 'close' event then
      // rejects every pending waiter (the stalled request and everything
      // pipelined behind it) with this error, and the client's retry
      // layer redials.
      this.requestTimer = null;
      this.poison(
        new ConnectionLostError(
          `nanocached: no response from server within ${REQUEST_TIMEOUT_TUNING.timeoutMs}ms (request timed out)`,
          { requestTimedOut: true },
        ),
      );
    }, REQUEST_TIMEOUT_TUNING.timeoutMs);
  }

  private clearRequestTimer(): void {
    if (this.requestTimer !== null) {
      clearTimeout(this.requestTimer);
      this.requestTimer = null;
    }
  }

  private onError(error: Error): void {
    this.lastError = error;
  }

  private onClose(): void {
    this.closed = true;
    this.closeEmitted = true;
    this.clearRequestTimer();
    const error = this.closeError();
    const waiters = this.pending.drain();
    for (const waiter of waiters) waiter.reject(error);
  }

  /** The error used to reject every waiter still pending when the socket
   * closes. Every one of these waiters already had its frame handed to
   * `socket.write()` before this fires — a request that never got that
   * far is rejected synchronously by `sendOnce`'s own closed-at-entry
   * check (`requestWasSent: false`) and never reaches `pending` at all —
   * so none of these can be proven not to have reached the server;
   * always a `ConnectionLostError` at its default `requestWasSent: true`
   * (issue #225). `lastError` may already be a `ConnectionLostError` from
   * `poison()` (a mismatch, a request timeout, a write failure, ...) —
   * used as-is — or a raw socket error Node's own 'error' event recorded
   * via `onError` without going through `poison()` first (e.g. a bare
   * ECONNRESET on read) — wrapped here so every caller checking
   * `requestWasSent` sees a `ConnectionLostError`, never a raw
   * `NodeJS.ErrnoException` that would otherwise skip that check
   * entirely and risk being replayed. */
  private closeError(): Error {
    const cause = this.lastError;
    if (cause === null) return new ConnectionLostError("nanocached: connection closed");
    if (cause instanceof ConnectionLostError) return cause;
    // `cause` rides along (issue #825) so a caller can still tell why the
    // connection died — touch/getAndTouch look for the node's `En` in it.
    return new ConnectionLostError(`nanocached: connection closed: ${cause.message}`, { cause });
  }
}
