import { readFileSync } from "node:fs";
import type { Socket } from "node:net";
import type { TLSSocket } from "node:tls";
import {
  Connection,
  ConnectionLostError,
  CounterOutOfRangeError,
  isConnectionError,
  REQUEST_TIMEOUT_TUNING,
  wasRejectedByServer,
  WrongNodeError,
} from "./connection.js";
import { NotAdmittedError, WriteCall, WriteOrder, type Admission, type BatchLeg } from "./writeOrder.js";
import { ServerTooOldError } from "./connection.js";
import {
  AuthenticationError,
  connectAndIdentify,
  connectAndListProxies,
  DiscoveryBusyError,
  HandshakeError,
  InvalidListError,
  type DiscoveredNode,
  type IdentifyOptions,
  type IdentifyResult,
} from "./identify.js";
import { HashRing } from "./hashRing.js";
import {
  compressValue,
  decompressValue,
  DecompressionError,
  inflatedBeforeFailing,
  maxGetManyAndTouchInflatedBytes,
  maxMultiGetDecompressedBytes,
} from "./compression.js";
import { NanocachedError } from "./errors.js";
import {
  checkKey,
  checkKeyAndValue,
  utf8Bytes,
  checkTouchTtl,
  contentDigest,
  EMPTY_NAMESPACE,
  MAX_REQUEST_BYTES,
  multiGetEntryCost,
  multiSetEntryCost,
  MULTI_FRAME_HEADER_SLACK,
  parseStrictInteger,
  type CasCondition,
  type MultiAckEntry,
  type MultiEntry,
} from "./protocol.js";

export {
  ConnectionLostError,
  CounterOutOfRangeError,
  NotNumericError,
  RetryableError,
  ServerTooOldError,
  WrongNodeError,
} from "./connection.js";
export { NanocachedError } from "./errors.js";
export { DecompressionError } from "./compression.js";
export { contentDigest } from "./protocol.js";

// A value decoded by get() must be exactly what set() would have encoded —
// no silent U+FFFD replacement for bytes that aren't valid UTF-8. A single
// shared instance is fine: decode() carries no state across calls unless
// `stream: true` is passed, which this SDK never does. `ignoreBOM` keeps a
// leading U+FEFF in the value: without it decode() drops a leading EF BB BF,
// so a value set as "\uFEFFabc" would come back as "abc".
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** Thrown by get/set/delete when called after close(). Not thrown by
 * close() itself, which is idempotent (see NanocachedClient.close). */
export class AlreadyClosedError extends NanocachedError {
  constructor() {
    super("nanocached: this client is closed");
    this.name = "AlreadyClosedError";
  }
}

/** Thrown by incr/decr (issue #321), before any I/O, on a client
 * constructed with `compress` enabled. The protocol has no marker byte on
 * the wire form incr/decr's ASCII result takes, so a compress-enabled
 * client can neither incr a key a compress-enabled `set` wrote (server-
 * side NotNumericError) nor have a later `get` decompress an incremented
 * key's unmarked result — there is no way to make this combination work,
 * only to fail it clearly instead of corrupting reads. */
export class CompressionIncompatibleError extends NanocachedError {
  constructor() {
    super("nanocached: incr/decr is incompatible with value compression (disable compress or use a separate client)");
    this.name = "CompressionIncompatibleError";
  }
}

/** Thrown by getMany/getManyBytes (issues #128/#150/#151) when some
 * keys are still wrong-node after the one bounded refresh-and-retry
 * every batch gets (the per-key analogue of get/set's own `W`
 * refresh-and-retry) — a subclass of WrongNodeError, so existing
 * `catch (WrongNodeError)` handling keeps working unchanged.
 * `partialValues` holds every key that DID resolve (a `Map<string,
 * Buffer>` from getManyBytes, `Map<string, string>` from getMany) —
 * a batch never fails as a whole (docs/protocol.html#multi), so a
 * handful of stale placements shouldn't force discarding an otherwise
 * successful batch. setMany/setManyBytes have nothing to return on
 * success, so they just throw a plain WrongNodeError on the same
 * condition — there's no partial payload worth attaching (a primary
 * that could not be reached at all, as opposed to one that answered
 * `W`, is a PartialConnectionLostError carrying the keys that were
 * stored). */
export class PartialWrongNodeError<T = unknown> extends WrongNodeError {
  constructor(public readonly partialValues: T) {
    super();
    this.name = "PartialWrongNodeError";
  }
}

/** Thrown by getManyAndTouch/getManyAndTouchBytes (issue #924) when a
 * node answered `En` to `y` after other keys of the batch had already
 * resolved: on other primaries in a cluster, or in an earlier frame of a
 * chunked batch against a single node or a proxy. A subclass of
 * `ServerTooOldError`, so existing `catch (ServerTooOldError)` handling
 * keeps working unchanged.
 * `partialValues` holds every hit that DID resolve — a `Map<string,
 * Buffer>` from getManyAndTouchBytes, `Map<string, string>` from
 * getManyAndTouch — which with `ttlSeconds === 0` were consumed on the
 * nodes that returned them and cannot be read again. touchMany has nothing
 * partial worth attaching and throws a plain `ServerTooOldError`. */
export class PartialServerTooOldError<T = unknown> extends ServerTooOldError {
  constructor(public readonly partialValues: T) {
    super("y");
    this.name = "PartialServerTooOldError";
  }
}

/** Thrown by getMany/getManyBytes/setMany/setManyBytes (issue #411) when a
 * batch spans more than one `m`/`o` sub-frame (batch chunking, see
 * MAX_BATCH_KEYS/MAX_REQUEST_BYTES/`nextChunkEnd`) and fails partway
 * through — on chunk 2 or later, after at least one earlier chunk
 * already succeeded. Without this, that earlier success was silently
 * discarded: the bare error that ended the later chunk propagated
 * alone, wrongly implying nothing had been read or written. A subclass of `ConnectionLostError` (mirroring
 * `PartialWrongNodeError`'s own relationship to `WrongNodeError`), so
 * existing `catch (ConnectionLostError)` handling keeps working unchanged,
 * and `requestWasSent` is forwarded from whichever chunk actually failed.
 * `partialValues` holds whatever the earlier, already-successful chunks
 * produced: a `Map<string, Buffer>` (getManyBytes) or `Map<string,
 * string>` (getMany), mirroring `PartialWrongNodeError`'s get-side usage;
 * for setMany/setManyBytes it's the `string[]` of keys already confirmed
 * stored — unlike the wrong-node case (whose doc comment explains why a
 * plain `WrongNodeError` has nothing worth attaching), a failure
 * mid-batch DOES leave something meaningful to report. If the very first
 * chunk fails, there's no partial data yet, so the plain, unwrapped
 * error still propagates instead — only chunk 2+ failing after
 * chunk 1 succeeded goes through this class.
 *
 * It is thrown for more than a lost connection: whatever ends the batch
 * once an earlier chunk was answered, such as an `AuthenticationError` when
 * the redial is rejected, a proxy's `RetryableError` or an
 * `AlreadyClosedError`. That error is the `cause`, except for setMany and
 * getManyAndTouch in a cluster. */
export class PartialConnectionLostError<T = unknown> extends ConnectionLostError {
  constructor(
    public readonly partialValues: T,
    message: string,
    options?: { requestWasSent?: boolean; cause?: unknown },
  ) {
    super(message, options);
    this.name = "PartialConnectionLostError";
  }
}

// Constructors that only ever show up at a by-design swallow site because
// of an actual bug in this SDK's own code (or in a caller's arguments,
// e.g. an invalid ttlSeconds surfacing from encodeSet deep inside a
// replica leg) — never something nanocached deliberately throws on
// purpose, which is always NanocachedError or one of its subclasses
// (WrongNodeError, ConnectionLostError, DiscoveryBusyError,
// AlreadyClosedError). isSwallowable below uses this as the discriminator
// instead of an allowlist of "expected" error classes, since the set of
// plain Errors a flaky discovery/node can legitimately produce during a
// refresh (a stale auth secret, a malformed response, …) is open-ended
// and all of it must stay swallowed, exactly as it is today.
const PROGRAMMING_ERROR_CONSTRUCTORS = [TypeError, RangeError, ReferenceError, SyntaxError, EvalError, URIError];

/** Whether `error` is safe for a by-design swallow site (replica-leg
 * writes, read repair, node-list refresh — see stats()/ClientStats) to
 * absorb. Everything except PROGRAMMING_ERROR_CONSTRUCTORS is: those
 * indicate an actual bug, which must propagate instead of vanishing
 * identically to a dead replica or a stuck refresh. */
function isSwallowable(error: unknown): boolean {
  return !PROGRAMMING_ERROR_CONSTRUCTORS.some((ctor) => error instanceof ctor);
}

/** Whether `error` proves its request never left this client (issue
 * #225): a `ConnectionLostError` with `requestWasSent === false`, the
 * classification every non-idempotent call (incr/decr, CAS, an expiring
 * touch) relies on to decide that a resend is safe. Any other connection
 * error may have been applied. */
function wasNeverSent(error: unknown): boolean {
  return error instanceof ConnectionLostError && error.requestWasSent === false;
}

interface DecompressionBudget {
  decompressed: number;
  leftOut?: DecompressionError;
}

interface TouchedDecompressionBudget extends DecompressionBudget {
  returned: number;
}

function partialLoss<T>(answered: T, failure: unknown): PartialConnectionLostError<T> {
  return new PartialConnectionLostError(answered, (failure as Error).message, {
    requestWasSent: failure instanceof ConnectionLostError ? failure.requestWasSent : true,
    cause: failure,
  });
}

function isUnexpected(error: unknown): boolean {
  return !isSwallowable(error) && !(error instanceof RangeError);
}

function mayHaveBeenApplied(error: unknown): boolean {
  return isConnectionError(error) && !wasNeverSent(error) && !wasRejectedByServer(error);
}

function firstLoss(indices: readonly number[], losses: ReadonlyMap<number, unknown>): unknown {
  return indices.map((index) => losses.get(index)).find((loss) => loss !== undefined);
}

function failureOfKey(index: number, legError: unknown, losses: ReadonlyMap<number, unknown>): unknown {
  if (losses.has(index) || !mayHaveBeenApplied(legError)) return legError;
  const message = legError instanceof Error ? legError.message : String(legError);
  return new ConnectionLostError(message, { requestWasSent: false, cause: legError });
}

type Exchange = <T>(request: (connection: Connection) => Promise<T>) => Promise<T>;

/** Whether a read that failed with `error` is resent once to the same owner
 * on a fresh connection (see `readOnOwner`): its connection was lost (a
 * peer FIN or RST, a desynced reply, a request pipelined behind another's
 * `En`). Not a request timeout: the node accepted the frame and did not
 * answer, so a resend would most likely wait out another full window. Not
 * the node's own `En`: it would refuse the same frame again. */
function isReadResendable(error: unknown): boolean {
  return error instanceof ConnectionLostError && !error.requestTimedOut && !wasRejectedByServer(error);
}

/** `connectAndIdentify` for the paths that dial a member after the client
 * is up (a redial, a refresh's dial of a freshly listed node). An address
 * that does not complete the `A` handshake — it answers with something that
 * is no handshake reply (an HTTP server's `400 Bad Request`) or accepts the
 * connection and closes it — fails there with a `HandshakeError`; that is
 * raised before any frame of the caller's
 * request exists, so it is re-tagged as the connection-classified, never-sent
 * `ConnectionLostError` that the refresh-and-retry layer reroutes (even a
 * non-idempotent op), exactly like an address that answers as a non-node.
 * Only the handshake's own error is re-tagged — a protocol error on an
 * established connection never comes through here — and the first
 * `connect()` does not use this, keeping its documented plain error. An
 * address where a discovery server answers `L` with `B`, or with something
 * that is no node list, is a non-node too, and fails the same way. */
async function dialMember(address: string, options: IdentifyOptions): Promise<IdentifyResult> {
  try {
    return await connectAndIdentify(options);
  } catch (error) {
    if (isFailedDiscoveryReply(error)) throw noLongerACacheNode(address);
    if (!(error instanceof HandshakeError)) throw error;
    throw neverSentConnectionLoss(error);
  }
}

function isFailedDiscoveryReply(error: unknown): boolean {
  return error instanceof DiscoveryBusyError || error instanceof InvalidListError;
}

function noLongerACacheNode(address: string): ConnectionLostError {
  return new ConnectionLostError(`nanocached: ${address} no longer identifies as a cache node`, { requestWasSent: false });
}

function notACacheNode(address: string): ConnectionLostError {
  return new ConnectionLostError(`nanocached: ${address} does not identify as a cache node`, { requestWasSent: false });
}

function neverSentConnectionLoss(handshakeFailure: HandshakeError): ConnectionLostError {
  return new ConnectionLostError(handshakeFailure.message, { requestWasSent: false, cause: handshakeFailure });
}

/** What one setMany call learns across its two multiSetPass passes.
 * `acknowledged` records, per key index, every owner (by name) that
 * answered `S` for it, so the retry pass sends a key only to the owners
 * that have not acknowledged it yet. `primaryUnreachable` holds the
 * indices whose primary leg's latest outcome was a connection failure
 * rather than a `W`; `primaryAcknowledged` the indices whose primary
 * stored them, `primaryLost` those whose primary may have stored them
 * although no answer said so. */
interface MultiSetTracker extends BatchFollowUp {
  acknowledged: Map<number, Set<string>>;
  primaryUnreachable: Set<number>;
  primaryAcknowledged: Set<number>;
  primaryLost: Map<number, unknown>;
  lastPrimaryFailure: unknown;
}

/** What a batched write needs for issue #2308's follow-up: `sent` holds,
 * per key index, every owner the call has sent the key to (detached legs
 * included; a follow-up claims an added owner by adding it), and
 * `replicaRefused` the keys an awaited replica leg answered `W` for,
 * followed up once the passes are over. `passesDone` resolves then, on
 * every way out: a detached leg that a replica refused waits for it, so its
 * claim sees what the retry pass sent and does not send it again.
 * `followedUp` picks, from the keys a replica refused, the ones to follow
 * up: only a key whose primary answered it in either pass. A key whose
 * primary failed both passes was not written, and following it up could
 * land after the caller's own retry; it is called once the passes are
 * over, so it sees both. */
interface BatchFollowUp {
  call: WriteCall;
  sent: Map<number, Set<string>>;
  replicaRefused: Set<number>;
  passesDone: Promise<void>;
  endPasses: () => void;
  followedUp: (refused: Iterable<number>) => number[];
}

/** `primaryAnswered` says whether a key's primary answered it: for a set,
 * stored it; for a touch, touched it or reported it missing, or (an
 * expiring touch only) lost the reply after the frame was written. Not
 * `W`, not `En`, not any other failure. */
function batchFollowUp(call: WriteCall, primaryAnswered: (index: number) => boolean): BatchFollowUp {
  let endPasses!: () => void;
  const passesDone = new Promise<void>((resolve) => {
    endPasses = resolve;
  });
  return {
    call,
    sent: new Map(),
    replicaRefused: new Set(),
    passesDone,
    endPasses,
    followedUp: (refused) => [...refused].filter(primaryAnswered),
  };
}

/** Records that key `index` of a batch is sent to `name` (issue #2308). */
function markSent(sent: Map<number, Set<string>>, index: number, name: string): void {
  let owners = sent.get(index);
  if (!owners) {
    owners = new Set();
    sent.set(index, owners);
  }
  owners.add(name);
}

/** One key's replica fan-out (issue #2308): what a follow-up to a replica
 * leg that answered `W` needs. `sent` is every owner the call has sent the
 * write to, shared by all its legs (detached ones included): a follow-up
 * claims an added owner by adding it, so two replicas that both answered
 * `W` do not both send to it. `refused` is set by an awaited leg; the
 * caller follows up once the primary has answered. A detached leg waits
 * for `settled` and follows up only if `primaryOk`: a failed primary is
 * retried over the refreshed list, which reaches the added owners itself.
 * `primaryOk` given to the constructor settles at once (the primary had
 * answered before the fan-out began); otherwise the caller must call
 * settle() on every path. */
class ReplicaFanout {
  readonly sent: Set<string>;
  refused = false;
  primaryOk = false;
  readonly settled: Promise<void>;
  private resolveSettled!: () => void;

  constructor(sent: Iterable<string>, primaryOk?: boolean) {
    this.sent = new Set(sent);
    this.settled = new Promise<void>((resolve) => {
      this.resolveSettled = resolve;
    });
    if (primaryOk !== undefined) this.settle(primaryOk);
  }

  settle(primaryOk: boolean): void {
    this.primaryOk = primaryOk;
    this.resolveSettled();
  }
}

/** One key's answer from a batched touch's primary (issue #871): a `hit`
 * (the `G` form; carries the value), `touched` (the plain form), `missing`
 * (no live entry) or `wrongNode`. */
type TouchAnswer =
  | { readonly kind: "hit"; readonly value: Buffer }
  | { readonly kind: "touched" }
  | { readonly kind: "missing" }
  | { readonly kind: "wrongNode" };

type CollectTouched = (answers: ReadonlyMap<number, TouchAnswer>, leaveOutUndecodable?: boolean) => Map<string, boolean | Buffer>;

/** What one touchMany/getManyAndTouch call learns across its two
 * multiTouchPass passes. `results` maps a key index to its primary's
 * answer; `wrongNode` holds the indices whose primary leg's latest outcome
 * was a `W` rather than a connection failure; `lastCause` is the most
 * recent primary-leg connection failure and `rejected` whether any primary
 * leg was answered `En` (a node that predates `y`). `lost` holds the
 * indices a `ttlSeconds === 0` call must not resend (issue #901): their
 * primary leg failed after the frame was written, so the node may have
 * expired them already. */
interface MultiTouchState {
  results: Map<number, TouchAnswer>;
  wrongNode: Set<number>;
  lastCause: unknown;
  rejected: boolean;
  lost: Set<number>;
  lostAnswers: Map<number, unknown>;
  /** Which node answered each key in `results` as its primary (issue #934),
   * so the deferred ttl-0 replica fan-out skips exactly that node. */
  answeredBy: Map<number, string>;
  /** The node each key in `lost` had its frame written to (issue #2052):
   * the call sends those keys' other owners the touch before it throws,
   * since that node may have expired them. A key whose primary leg never
   * left is not here, and no other owner is touched for it (issue #2140). */
  lostOn: Map<number, string>;
  /** Issue #2308, as in MultiSetTracker. */
  followUp: BatchFollowUp;
}

/** Snapshot of counters for failures this client swallows by design
 * (client-side replication / fire-and-forget replica writes / read repair) instead of raising them to a caller — observability
 * for silently degrading replication or a stuck node-list refresh, which
 * would otherwise be invisible. See NanocachedClient.stats(). */
export interface ClientStats {
  /** Replica-leg write failures swallowed during a cluster write
   * (writeToOwners), whether the leg ran synchronously or as a
   * fireAndForgetReplicas background write (client-side replication,
   * Fire-and-forget replica writes). */
  replicaWriteFailures: number;
  /** Read-repair write-backs that failed: the repaired value could not be
   * written to the primary (read repair). A failed probe of an owner,
   * including the re-probe of the primary and that replica just before the
   * write-back, is swallowed without being counted. */
  readRepairFailures: number;
  /** Node-list refreshes that did not produce a usable list: every
   * configured discovery address was unreachable, still warming up, no
   * longer a discovery server, or knew no live nodes (in proxy mode, no
   * registered proxies). Counted once per such refresh, however many
   * addresses were tried. A failed dial of a newly listed node, or of a
   * proxy, during a refresh that did return a list is not counted —
   * discovery outages degrade only topology updates, never
   * already-established cache traffic. */
  refreshFailures: number;
  /** Retryable-error status (issue #125): every `R` this client has
   * received on any data command (`G`/`S`/`D`/`g`/`s`/`d`/`c`/`F`),
   * whether the transparent, bounded retry that followed it ultimately
   * succeeded or exhausted into a `RetryableError`. Today only
   * `nanocached-proxy` emits `R` — for a request whose upstream node was
   * briefly unreachable and survived its own refresh-and-retry — but this
   * counts it on any connection, since the SDK handles `R` uniformly
   * regardless of what's on the other end. */
  transientRetries: number;
}

export interface NanocachedAddress {
  host: string;
  port: number;
}

export interface NanocachedClientOptions {
  /** Connect targets: one or more nanocached-node or nanocached-discovery
   * addresses (discovery HA), tried in order. A one-element list is the
   * single-target case — there is no separate host/port shorthand. Both
   * the initial connect and every later node-list refresh walk this list
   * until one provides a node list, so losing any one discovery replica
   * costs nothing. An address that answers `B` (still inside its startup
   * grace after a restart) is skipped the same way as an unreachable
   * one. */
  addresses: NanocachedAddress[];
  /** SDK proxy mode (issue #122): connect through one `nanocached-proxy`
   * instead of routing directly to the cluster. Only meaningful when
   * every configured address is a discovery server — if the first one
   * reached identifies as a cache node instead, `connect()` fails fast
   * with a clear error, since proxy mode has no direct-node fallback.
   * Once connected, this client is in the same single-connection mode a
   * lone node address puts it in: no ring view, no per-node connections,
   * and no hedged reads — `connect()` rejects a `readHedgeAfterMs` set
   * together with `viaProxy` (issue #488), since a proxy connection has no
   * replicas to hedge to. Namespaces, clear/clearAll,
   * tags, keep-alive, and compression all work unchanged over that one
   * connection. The proxy is chosen at random from discovery's roster
   * (spreading a fleet of clients across proxies), with random failover
   * through the rest if the chosen one is unreachable; on a later
   * connection loss, the same proxy is retried first (it may have simply
   * restarted) before the roster is re-fetched and another is picked.
   * Off by default. */
  viaProxy?: boolean;
  /** Shared secret to authenticate with, matching NANOCACHED_AUTH_SECRET
   * on the server. Omit if the server has no secret configured. */
  authSecret?: string;
  /** Connect over TLS instead of plaintext — required if the server was
   * started with --tls-cert/--tls-key. `boolean`, not just the literal
   * `true`, so a single config value (e.g. an env var) can toggle this
   * across environments without an `x ? true : undefined` workaround. */
  tls?: boolean;
  /** Path to a PEM file of trusted root certificate(s) to use instead of
   * Node's default, publicly-trusted CA store — for a server running a
   * self-signed certificate with no CA-issued alternative available.
   * Read once (synchronously) inside `connect()` and reused for every
   * dial this client ever makes, including reconnects and node-list
   * refreshes. Only meaningful when `tls` is true; set without it,
   * `connect()` rejects the options (issue #488). An unreadable or
   * unparseable file is a connect-time error. */
  ca?: string;
  /** Transparently compress values above `compressionThreshold` on `set`
   * and decompress them on `get`/`getBytes` (value compression). Off by
   * default. **Every client that reads or writes a given set of keys must
   * agree on this setting** — it is a per-keyspace format decision, not a
   * per-client preference; take care before enabling
   * this against an existing keyspace another client may still touch
   * with `compress` off. */
  compress?: boolean;
  /** Values shorter than this (in bytes) are never compressed — the
   * per-value overhead of attempting it outweighs the savings. Only
   * meaningful when `compress` is true. Default 256. */
  compressionThreshold?: number;
  /** Let `set`/`delete` return as soon as the primary owner acks,
   * letting replica legs finish in the background instead of waiting
   * for them too (fire-and-forget replica writes). Off by default. Unlike `compress`,
   * this is a pure latency/durability trade for this client's own
   * writes — it carries no wire format and needs no agreement with other
   * clients. */
  fireAndForgetReplicas?: boolean;
  /** On a clean miss (the key's first-reached owner reports it missing),
   * probe the remaining owners before accepting that, and repair the
   * primary in the background if one still has the value
   * (read repair). Off by default. Costs extra reads only on the
   * misses this actually applies to. */
  readRepair?: boolean;
  /** Hedged reads (issue #64): if the primary owner hasn't answered a read
   * within this many milliseconds, the same read is also sent to the next
   * owner — and so on, one more owner per interval, until every owner is
   * in flight. The first answer decides: a hit from any owner is final; a
   * miss is final only from the primary (a replica's miss is provisional,
   * since it may simply lack the copy); a failure hedges onward
   * immediately. Undefined (the default) turns this off — reads then use
   * the plain sequential path in `readFromOwners`, which only moves past
   * an owner that has *failed*, so one slow-but-alive owner bounds every
   * read that touches it at its full round trip. Only applies when the
   * key has at least 2 owners (`replication >= 2`); with a single copy
   * there is nobody to hedge to. Must be a positive number of at most 365
   * days when set — any other value is rejected at `connect()`, and so is
   * setting it
   * together with `viaProxy` (issue #488): a proxy connection is
   * single-connection mode, so there is never a second owner to hedge to
   * either. */
  readHedgeAfterMs?: number;
  /** How long, after a reconnect dial to an address fails, that address is
   * treated as still down — a request routed to it during this window
   * fails immediately with the original dial error instead of paying
   * another full `CONNECT_DEADLINE_MS` (5s, socket.ts) redialing an
   * address that just proved unreachable. Default `DEFAULT_RECONNECT_COOLDOWN_MS`
   * (1s). Keep well under `NODE_LIST_STALE_AFTER_MS` so a node that
   * genuinely recovers isn't shut out for long. `0` (or omitting it) means
   * the default, as in the other SDKs; a negative or non-finite value is
   * rejected. To switch the cooldown off, set `disableReconnectCooldown`. */
  reconnectCooldownMs?: number;
  /** Turn the reconnect cooldown off: every request that finds a dead
   * connection pays its own full dial attempt. Combining it with a non-zero
   * `reconnectCooldownMs` is rejected (the two contradict each other). */
  disableReconnectCooldown?: boolean;
}

// See `NanocachedClientOptions.reconnectCooldownMs`.
const DEFAULT_RECONNECT_COOLDOWN_MS = 1_000;

/** The cooldown the client runs with: `0` ms when it is switched off,
 * otherwise the configured value, where omitting it or passing `0` means the
 * default (the same reading as Go, Rust, Java and .NET). */
export function resolveReconnectCooldownMs(options: NanocachedClientOptions): number {
  const configured = options.reconnectCooldownMs;
  if (configured !== undefined && !(Number.isFinite(configured) && configured >= 0)) {
    throw new RangeError("nanocached: reconnectCooldownMs must be a non-negative number of milliseconds");
  }
  if (options.disableReconnectCooldown === true) {
    if (configured !== undefined && configured !== 0) {
      throw new RangeError("nanocached: disableReconnectCooldown contradicts a non-zero reconnectCooldownMs; unset one of them");
    }
    return 0;
  }
  return configured === undefined || configured === 0 ? DEFAULT_RECONNECT_COOLDOWN_MS : configured;
}

const DEFAULT_COMPRESSION_THRESHOLD = 256;

/** Longest `readHedgeAfterMs` accepted: 365 days, as in the Java and .NET
 * SDKs. */
const MAX_READ_HEDGE_AFTER_MS = 365 * 24 * 60 * 60 * 1000;

/** Longest delay `setTimeout` takes: above 2^31-1 ms it overflows and fires
 * after about a millisecond, which would turn hedging into an immediate
 * second request. The hedge timer is capped at this (about 24.8 days); a
 * read's legs time out long before either delay elapses, so the cap never
 * changes when a hedge starts. */
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;

// TTL a read-repair write uses (read repair), in whole seconds —
// the protocol's TTL unit throughout (see encodeSet in protocol.ts). The
// original TTL isn't recoverable from a GET response, and repairing with
// TTL 0 (no expiry) would permanently resurrect data that was legitimately
// expiring; 60s bounds the overshoot instead — an immortal key just gets
// re-repaired on a later miss. Cross-SDK policy decision, applied
// identically across all SDKs.
const READ_REPAIR_TTL_SECONDS = 60;

/** How long a read-repair write-back waits after the replica hit before it
 * re-probes the primary (it must still miss) and that replica (it must
 * still hold the same bytes): the elapsed time of the primary read that
 * missed (the whole retried read), clamped to [minMs, maxMs]. A delete sends
 * its replica legs only after the primary has answered, so for about one
 * round trip the primary misses while the replica still has the key; without
 * the recheck a repair landing in that window wrote the deleted value back to
 * the primary. The floor covers a writer farther from the primary than this
 * reader; the ceiling keeps the held background slot short. Same bounds in
 * every SDK. Mutable only so tests can change them, mirroring
 * FIRE_AND_FORGET_TUNING. */
export const READ_REPAIR_TUNING = { recheckMinMs: 5, recheckMaxMs: 50 };

/** The read-repair recheck wait for a primary read that took
 * `primaryReadMs`: clamped to READ_REPAIR_TUNING's bounds. */
export function readRepairRecheckWaitMs(primaryReadMs: number): number {
  return Math.min(Math.max(primaryReadMs, READ_REPAIR_TUNING.recheckMinMs), READ_REPAIR_TUNING.recheckMaxMs);
}

/** Bounds how many replica writes a single client may have running in
 * the background at once when `fireAndForgetReplicas` is enabled
 * (fire-and-forget replica writes) — once the cap is reached, further replica legs
 * fall back to running synchronously, the same as with the option off.
 * A mutable object only so tests can shrink it, mirroring
 * KEEPALIVE_TUNING. */
export const FIRE_AND_FORGET_TUNING = { maxInFlight: 32, maxWaitingFollowUps: 32 };

interface BackgroundSlot {
  write?: Promise<void>;
}

/** Hedged reads (issue #64): an owner that has stopped answering is tried
 * last. A hedge "fires" when the interval elapses with no answer; every leg
 * still unanswered at that moment is a *late* leg of its node
 * (`suspectLateLegs` below). A node with that many late legs outstanding is
 * treated as not answering, and a read that has another owner tries that
 * owner first, so the silent node stops collecting a new leg per read. A
 * leg is counted only once it is late — unanswered when the interval
 * elapsed — not while merely in flight, so a burst of concurrent reads to a
 * node that answers within the interval never demotes it; one whose round
 * trip is longer than the interval is demoted by concurrency alone, which
 * only changes the order its replicas are tried in.
 *
 * `maxLoserLegs` bounds how many hedged-read legs a single client may have
 * left running in the background (issue #276), analogous to
 * FIRE_AND_FORGET_TUNING above but tracked in `detachedHedgeLegs` — the
 * legs of reads that have already returned (or whose caller gave up), not
 * the legs of reads still in flight, whose number is the read concurrency
 * and says nothing about accumulation. It is the backstop for when trying a
 * silent owner last is not enough because every owner of the key is slow:
 * past it, a further losing leg is awaited synchronously right there
 * (readHedged's resolveLosers) instead of being left detached, the same
 * "fall back to synchronous" shape FIRE_AND_FORGET_TUNING's cap uses. It
 * must sit well above `suspectLateLegs` times the replication factor, or it
 * would fire before a slow node has been demoted. A mutable object only so
 * tests can shrink them, mirroring FIRE_AND_FORGET_TUNING. */
export const HEDGE_READ_TUNING = { maxLoserLegs: 256, suspectLateLegs: 32 };

/** Keep-alive is always on and internal (issue #27): every interval, a
 * lightweight request goes out on each connection real traffic has left
 * idle for at least half an interval (issue #1894), so a healthy
 * connection goes at most 1.5 intervals (45s) without traffic — 15s short
 * of the server's 60s idle timeout. Half the idle timeout by design;
 * exported as a mutable object only so tests can shorten it. */
export const KEEPALIVE_TUNING = { intervalMs: 30_000 };

function splitHostPort(address: string): { host: string; port: number } {
  const separator = address.lastIndexOf(":");
  if (separator === -1) {
    throw new NanocachedError(`nanocached: invalid node address from discovery server: ${address}`);
  }

  const host = address.slice(0, separator);
  // Strict decimal-digits-only (issue #462) — `address` is discovery-
  // response-derived (every call site passes a `node.address`/
  // `proxy.address` off the wire), so its port substring must reject the
  // same "+80"/" 80"/"8e1" desync signals every other wire integer field
  // does rather than let bare `Number()` coerce them.
  const port = parseStrictInteger(address.slice(separator + 1));
  // Must be a valid TCP port (0-65535, matching the Python SDK's
  // split_host_port) — a bogus value like "999999" or "-1" would
  // otherwise reach net.connect/tls.connect and throw a synchronous
  // RangeError there instead, which — being a programming-error
  // constructor, see PROGRAMMING_ERROR_CONSTRUCTORS/isSwallowable — is
  // not swallowable and would escape refreshNodeList() into the
  // caller's get/set/delete, breaking "refresh never throws to the
  // caller". Throwing NanocachedError here instead keeps this a
  // by-design swallow, exactly like every other malformed-address case
  // above.
  if (port === undefined || port > 65535) {
    throw new NanocachedError(`nanocached: invalid node address from discovery server: ${address}`);
  }

  // Discovery writes an IPv6 host in brackets (`[::1]:8356`); an older one
  // wrote it bare (`::1:8356`), which the last ':' above still splits.
  // net.connect and the TLS server name take the host without brackets.
  if (host.startsWith("[") && host.endsWith("]")) {
    return { host: host.slice(1, -1), port };
  }
  return { host, port };
}

interface ClusterMember {
  /** Last-known address for this node name — kept so a connection the
   * server closed (e.g. its 60s idle timeout) can be reopened lazily on
   * the next request that routes here, without waiting for a node-list
   * refresh. */
  address: string;
  /** `null` for a member that was listed by discovery but unreachable
   * when this client bootstrapped (issue #67): it stays routable — a
   * request for one of its keys fails over the same way it would after a
   * mid-life node death — and the next request after the reconnect
   * cooldown redials it (ensureConnected/memberConnection). */
  connection: Connection | null;
}

type Target =
  | { kind: "single"; connection: Connection }
  // SDK proxy mode (issue #122, `viaProxy`): a single connection to one
  // `nanocached-proxy`, exactly like `"single"` except `address` is
  // mutable — a `refreshProxyTarget` can swap it to a different proxy
  // after a reconnect-time `Q` re-fetch, unlike a plain node target's
  // fixed `NanocachedClient.url`.
  | { kind: "proxy"; connection: Connection; address: string }
  // `members` is keyed by node *name* (node identity decoupled from address), matching what
  // `ring.owners()` returns — not by address, which carries no identity
  // meaning and is only used to open connections. `replication` is
  // discovery's R (client-side replication), learned from the same `L` response as the
  // member list.
  | { kind: "cluster"; ring: HashRing; members: Map<string, ClusterMember>; replication: number };

/** A value as a `Buffer` over the caller's own bytes. A string is encoded; a
 * `Uint8Array` is not copied (`Buffer.from(<Uint8Array>)` copies), so a write
 * that waits behind a slow peer holds a reference to the caller's buffer
 * and not a second copy of it: 256 pending sets of one 512 KiB buffer held
 * 130 MiB of copies. The caller must leave the bytes alone until the call
 * settles. A replica leg that outlives the call (`fireAndForgetReplicas`,
 * the read-repair write-back) is the exception: it gets its own copy, made
 * when the leg is started (`detachedLegBytes`), so the caller owns its
 * buffers again as soon as the promise resolves. */
function valueBytesOf(value: string | Uint8Array): Buffer {
  if (typeof value === "string") return utf8Bytes(value);
  return Buffer.isBuffer(value) ? value : Buffer.from(value.buffer, value.byteOffset, value.byteLength);
}

function keyBytesOf(key: string | Uint8Array): Uint8Array {
  return typeof key === "string" ? utf8Bytes(key) : key;
}

/** The caller's bytes as one replica leg sends them. */
interface LegBytes {
  readonly key: string | Uint8Array;
  /** Only for an op that sends the caller's own value bytes (an
   * uncompressed `set`/`replace`); `undefined` when the op builds its own. */
  readonly value: Buffer | undefined;
}

/** A follow-up to a refused replica write (issue #2308) never fails the
 * call: an unexpected error in one is warned, like a replica leg's. */
function warnFollowUp(error: unknown): void {
  console.warn("nanocached: a replica write raised an unexpected error:", error);
}

/** What a replica leg that outlives its call may read. A leg awaited by the
 * call can read the caller's buffers directly, but a background leg
 * (`fireAndForgetReplicas`) can still be waiting for its connection when
 * the call resolves and the caller reuses the buffers, so it sends copies
 * of them. The copy is made on the first call and shared by every
 * background leg of one operation; a leg must call this synchronously when
 * it is started, not after its first `await`. A string key is immutable and
 * is not copied. */
function detachedLegBytes(key: string | Uint8Array, value?: Buffer): () => LegBytes {
  let copy: LegBytes | undefined;
  return () =>
    (copy ??= {
      key: typeof key === "string" ? key : Buffer.from(key),
      value: value === undefined ? undefined : Buffer.from(value),
    });
}

function targetKey(options: { host: string; port: number }): string {
  return `${options.host}:${options.port}`;
}

/** Fisher-Yates over a copy of `items` — never mutates its argument.
 * Backs SDK proxy mode's random proxy selection (issue #122): spreading a
 * fleet of fresh clients across a discovery server's proxy roster, and
 * failing over through the rest in random order (rather than roster
 * order) when the first pick turns out to be down. */
function shuffled<T>(items: readonly T[]): T[] {
  const result = [...items];
  for (let i = result.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [result[i], result[j]] = [result[j], result[i]];
  }
  return result;
}

// How long a cluster client's node list may go without being re-fetched
// from discovery before get/set/delete refreshes it first. Checked lazily
// on use rather than on a timer — see NanocachedClient.maybeRefreshNodeList.
const NODE_LIST_STALE_AFTER_MS = 30_000;

/** Minimum time between two forced node-list refreshes. While discovery
 * still lists a dead node (its liveness window), every operation whose
 * primary is that node fails and forces a refresh that installs the same
 * list; without a floor, a sequential caller opens one discovery
 * connection per failed operation. A forced caller that finds a refresh
 * completed within this window reuses its result, and callers that were
 * waiting out an older refresh share one follow-up that starts once the
 * window has passed. */
const FORCED_REFRESH_MIN_INTERVAL_MS = 200;

// Batch chunking (issues #128/#150/#151): NanocachedClient never sends
// more than this many keys in one `m`/`o` sub-frame — larger batches
// transparently become more than one sub-frame per owner, invisible to
// callers. Sized against protocol.ts's MAX_MULTI_HEADER_LENGTH (see its
// own derivation comment) — matches the Go SDK's identically-derived
// maxBatchKeys (sdk/go/client.go). Exported only so tests can assert
// against it directly, mirroring FIRE_AND_FORGET_TUNING/KEEPALIVE_TUNING.
//
// A key count bound alone isn't enough, though (issue #222): MAX_BATCH_KEYS
// individually-valid pairs can still sum past the server's own per-request
// cap (a 400-key batch of 5 KiB values is nowhere near 400 keys but is
// well over 1 MiB). nextChunkEnd below adds the missing cumulative-bytes
// bound on top of this one.
export const MAX_BATCH_KEYS = 400;

// The most a node accepts of an `o`/`y` frame's namespace length x key count.
const MAX_NAMESPACE_KEY_PRODUCT = 64 * 1024 * 1024;

/** Keys per `o`/`y` chunk for `namespace`: MAX_BATCH_KEYS, or fewer when
 * the namespace is long enough for 400 of them to pass the node's
 * namespace-length x key-count limit. */
function maxKeysForNamespace(namespace: Uint8Array): number {
  if (namespace.length === 0) return MAX_BATCH_KEYS;
  return Math.max(1, Math.min(MAX_BATCH_KEYS, Math.floor(MAX_NAMESPACE_KEY_PRODUCT / namespace.length)));
}

// Batch chunking's byte bound (issue #222): finds the largest run starting
// at `start` — at most MAX_BATCH_KEYS entries — whose namespace, plus
// protocol.ts's own MULTI_FRAME_HEADER_SLACK, plus per-entry wire cost
// (`entryBytes` — protocol.ts's multiGetEntryCost for `m`, multiSetEntryCost
// for `o`, both already honest about the header field(s) each entry adds,
// not just its key/value bytes) still fits protocol.ts's MAX_REQUEST_BYTES.
// This mirrors encodeMultiGet/encodeMultiSet's own "total" bound exactly,
// entry cost and header slack alike — including its first-entry
// exemption (issue #390) — so a chunk built this way can never trip the
// encoder's RangeError: a lone entry whose cost overshoots the budget is
// exempt in both places (MAX_REQUEST_BYTES' 256-byte header headroom
// keeps the resulting frame under the server's real cap; see
// encodeMultiGet). checkKey/checkKeyAndValue already validated every
// entry eagerly, before chunking ever starts (see
// getManyBytesInNamespace/setManyInNamespace), so a run is never empty
// and this always makes progress.
//
// `o` and `y` frames have one more bound: the node rejects (`En`, then
// closes) a frame whose namespace length times its key count exceeds 64 MiB,
// which would also fail every other request in flight on that connection.
// `maxKeys` is how a chunk of those stays below it; a namespace is at most
// 1 MiB, so it is never under 64 keys.
function nextChunkEnd(
  namespace: Uint8Array,
  count: number,
  start: number,
  entryBytes: (index: number) => number,
  maxKeys: number = MAX_BATCH_KEYS,
): number {
  let end = start;
  let total = namespace.length + MULTI_FRAME_HEADER_SLACK;
  while (end < count && end - start < maxKeys) {
    const next = total + entryBytes(end);
    if (end > start && next > MAX_REQUEST_BYTES) break;
    total = next;
    end++;
  }
  return end;
}

// Tracks, per connect() target (not per instance), how many live sockets
// are still open for it. Purely a programming-error guard: catches
// "connect() called again for the same target before the previous one was
// ever released" without affecting behavior — connecting again still
// works, this only warns. Cleared via each socket's own native "close"
// event, so every path that destroys a socket (close(), a redial replacing
// a dead connection, a remote FIN) releases it. That event is emitted a
// tick after `destroy()`, which is why `close()` below awaits it
// (`Connection.whenClosed`) before resolving — otherwise a
// close-then-reconnect sequence would trip this guard (issue #478).
const openTargets = new Map<string, number>();

function trackOpenTarget(key: string, sockets: Array<Socket | TLSSocket>): void {
  // A socket already closed (a peer RST during the dial round, issue #574)
  // would never emit the "close" that releases it, and would pin `key` as
  // open for the rest of the process.
  sockets = sockets.filter((socket) => !socket.closed);
  if (sockets.length === 0) return;
  openTargets.set(key, (openTargets.get(key) ?? 0) + sockets.length);

  for (const socket of sockets) {
    socket.once("close", () => {
      const remaining = (openTargets.get(key) ?? 1) - 1;
      if (remaining <= 0) {
        openTargets.delete(key);
      } else {
        openTargets.set(key, remaining);
      }
    });
  }
}

/** Outcome of dialing one node discovery listed, during cluster bootstrap
 * (issue #67). `"ok"` and `"unreachable"` are both tolerated — see
 * `NanocachedClient.connect`'s cluster branch; `"hard"` (a listed address
 * that fails with an actual programming bug surfacing from the dial)
 * aborts connect() outright. An address that identifies as something other
 * than a node, or that does not complete the `A` handshake, is
 * `"unreachable"` with a `cooldownError`. */
type ClusterDialOutcome =
  | { node: DiscoveredNode; kind: "ok"; socket: Socket | TLSSocket; tagged: boolean }
  | { node: DiscoveredNode; kind: "unreachable"; error: Error; cooldownError?: Error }
  | { node: DiscoveredNode; kind: "hard"; error: Error; cooldownError?: undefined };

/** Dials one node from discovery's list. Never rejects — every outcome,
 * including a hard failure, comes back as a `ClusterDialOutcome` so
 * `connect()` can run every dial concurrently with a plain `Promise.all`
 * and still tell "no one home yet" (tolerated) apart from "something is
 * actually wrong" (isSwallowable — a real programming bug, or a listed
 * address that isn't a node at all) without losing track of sockets
 * already opened by other concurrent dials. */
async function dialClusterNode(
  node: DiscoveredNode,
  authSecret: string | undefined,
  tls: boolean | undefined,
  ca: Buffer | undefined,
): Promise<ClusterDialOutcome> {
  let identified;
  try {
    // Inside the try: a malformed roster entry (no port, port > 65535)
    // is a NanocachedError, so it lands in "unreachable" like any other
    // dial failure instead of rejecting this promise — which would
    // reject connect()'s Promise.all and orphan every sibling dial's
    // socket.
    const { host, port } = splitHostPort(node.address);
    identified = await connectAndIdentify({ host, port, authSecret, tls, ca });
  } catch (error) {
    if (!isSwallowable(error)) return { node, kind: "hard", error: error as Error };
    if (error instanceof HandshakeError) {
      return { node, kind: "unreachable", error, cooldownError: neverSentConnectionLoss(error) };
    }
    if (isFailedDiscoveryReply(error)) {
      return { node, kind: "unreachable", error: error as Error, cooldownError: notACacheNode(node.address) };
    }
    // Connection-level failure (issue #67): typically a node that just
    // died and discovery hasn't evicted yet — its liveness window is
    // seconds long, and every key is still served by another owner when
    // replication >= 2. Tolerated here; installed as a connectionless
    // member by the caller.
    return { node, kind: "unreachable", error: error as Error };
  }

  if (identified.kind !== "node") {
    // Like a failed dial: the address is installed as a dead member. The
    // cooldown error is connection-classified and never sent (what a redial
    // of such an address throws), so an operation routed here refreshes and
    // reroutes; `error` is what connect() throws if nothing else is reachable.
    return {
      node,
      kind: "unreachable",
      error: new NanocachedError(`nanocached: discovery server returned a non-node address: ${node.address}`),
      cooldownError: notACacheNode(node.address),
    };
  }

  return { node, kind: "ok", socket: identified.socket, tagged: identified.tagged };
}

/** How many of a roster's nodes a dial round (`connect()`'s bootstrap,
 * `refreshNodeList`) has in flight at once. A discovery server may list up
 * to 65536 nodes; dialing them all at once opens that many sockets (and
 * identify timers) in one tick, past most processes' file-descriptor
 * limit. Dials are bounded rather than serialized (issue #226): 64 keeps a
 * typical roster fully parallel while capping the burst. (The Java SDK
 * bounds its bootstrap dialers too, at 16 threads.) */
const MAX_CONCURRENT_DIALS = 64;

/** `Promise.all(items.map(fn))`, except that at most `limit` calls to `fn`
 * are in flight at a time (started in `items` order); results come back in
 * `items` order. `fn` must not reject — like `dialClusterNode`, which
 * reports every outcome as a value (see `allSettledBounded` for one that
 * may). */
async function mapBounded<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const results: R[] = new Array(items.length);
  let next = 0;
  const worker = async (): Promise<void> => {
    while (next < items.length) {
      const index = next++;
      results[index] = await fn(items[index]);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return results;
}

/** `Promise.allSettled(items.map(fn))` with `mapBounded`'s concurrency
 * bound. */
function allSettledBounded<T, R>(
  items: readonly T[],
  limit: number,
  fn: (item: T) => Promise<R>,
): Promise<PromiseSettledResult<R>[]> {
  return mapBounded(items, limit, async (item): Promise<PromiseSettledResult<R>> => {
    try {
      return { status: "fulfilled", value: await fn(item) };
    } catch (reason) {
      return { status: "rejected", reason };
    }
  });
}

/** Drops repeated node names from discovery's raw list, first occurrence
 * winning (issue #461) — mirrors Go's `dedupeDiscoveredNodes` (issue #389)
 * and the same stance `HashRing`'s constructor takes (issues #328/#360).
 * `HashRing` dedupes on its own now too (defense in depth), but that alone
 * isn't enough here: before this fix, `connect()`'s bootstrap dialed every
 * *raw* occurrence of a duplicated name concurrently (a wasted, racy
 * double-dial of the same node) and `refreshNodeList`'s `newNodes`
 * construction could do the same for a newly-discovered duplicated name —
 * and in both places, installing the second dial's outcome into the
 * `members`/`ClusterMember` map via `members.set(name, ...)` silently
 * overwrote (orphaned) the first dial's connection, never closing it.
 * Deduping the discovered-node list itself, once, before any of that,
 * closes both holes at the source. */
function dedupeDiscoveredNodes(nodes: readonly DiscoveredNode[]): DiscoveredNode[] {
  const seen = new Set<string>();
  const deduped: DiscoveredNode[] = [];
  for (const node of nodes) {
    if (seen.has(node.name)) continue;
    seen.add(node.name);
    deduped.push(node);
  }
  return deduped;
}

/** The forwarding operations `NanocachedNamespace` delegates to — bound
 * closures over one `NanocachedClient` instance and one namespace, built by
 * `NanocachedClient.namespace()`. Kept as a plain object of closures
 * (rather than handing the handle the client instance itself) so the
 * handle can only ever reach the client through this narrow, namespace-
 * scoped surface — never anything else `NanocachedClient` exposes. */
interface NamespaceOps {
  get(key: string | Uint8Array): Promise<string | null>;
  getBytes(key: string | Uint8Array): Promise<Buffer | null>;
  getWithToken(key: string | Uint8Array): Promise<{ value: Buffer; token: string } | null>;
  set(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds: number): Promise<void>;
  delete(key: string | Uint8Array): Promise<boolean>;
  getMany(keys: readonly string[]): Promise<Map<string, string>>;
  getManyBytes(keys: readonly string[]): Promise<Map<string, Buffer>>;
  setMany(values: Record<string, string>, ttlSeconds: number): Promise<void>;
  setManyBytes(values: Record<string, Uint8Array>, ttlSeconds: number): Promise<void>;
  clear(): Promise<void>;
  incr(key: string | Uint8Array, delta: number): Promise<number | null>;
  decr(key: string | Uint8Array, delta: number): Promise<number | null>;
  putIfAbsent(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds: number): Promise<boolean>;
  replaceIfPresent(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds: number): Promise<boolean>;
  replace(key: string | Uint8Array, token: string, newValue: string | Uint8Array, ttlSeconds: number): Promise<boolean>;
  deleteIfMatches(key: string | Uint8Array, token: string): Promise<boolean>;
  touch(key: string | Uint8Array, ttlSeconds: number | null): Promise<boolean>;
  getAndTouch(key: string | Uint8Array, ttlSeconds: number | null): Promise<string | null>;
  getAndTouchBytes(key: string | Uint8Array, ttlSeconds: number | null): Promise<Buffer | null>;
  touchMany(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, boolean>>;
  getManyAndTouch(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, string>>;
  getManyAndTouchBytes(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, Buffer>>;
}

/**
 * A lightweight handle scoped to one namespace (first-class namespaces,
 * issue #105), returned by `NanocachedClient.namespace(ns)`. Exposes the
 * same data operations the client itself does, with identical semantics —
 * routing (HRW over `(namespace, key)`), replication fan-out, hedged
 * reads, `W` refresh-and-retry, response tags, compression, error types —
 * because every method here just forwards to the client's own internal
 * (namespace, key)-taking machinery instead of duplicating any of its
 * networking. Cheap to create, shares the client's connections, and — like
 * every client method — throws `AlreadyClosedError` once the client is
 * closed.
 */
export class NanocachedNamespace {
  /** The raw namespace bytes this handle addresses (a UTF-8-encoded
   * string is stored this way too) — useful for the framework adapters
   * built on top of this (#107/#108), which need to name a namespace back
   * to its caller. */
  readonly namespace: Buffer;

  constructor(
    namespace: Buffer,
    private readonly ops: NamespaceOps,
  ) {
    this.namespace = namespace;
  }

  /** See `NanocachedClient.get`. */
  get(key: string | Uint8Array): Promise<string | null> {
    return this.ops.get(key);
  }

  /** See `NanocachedClient.getBytes`. */
  getBytes(key: string | Uint8Array): Promise<Buffer | null> {
    return this.ops.getBytes(key);
  }

  /** See `NanocachedClient.set`. */
  set(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds = 0): Promise<void> {
    return this.ops.set(key, value, ttlSeconds);
  }

  /** See `NanocachedClient.delete`. */
  delete(key: string | Uint8Array): Promise<boolean> {
    return this.ops.delete(key);
  }

  /** See `NanocachedClient.getMany`. */
  getMany(keys: readonly string[]): Promise<Map<string, string>> {
    return this.ops.getMany(keys);
  }

  /** See `NanocachedClient.getManyBytes`. */
  getManyBytes(keys: readonly string[]): Promise<Map<string, Buffer>> {
    return this.ops.getManyBytes(keys);
  }

  /** See `NanocachedClient.setMany`. */
  setMany(values: Record<string, string>, ttlSeconds = 0): Promise<void> {
    return this.ops.setMany(values, ttlSeconds);
  }

  /** See `NanocachedClient.setManyBytes`. */
  setManyBytes(values: Record<string, Uint8Array>, ttlSeconds = 0): Promise<void> {
    return this.ops.setManyBytes(values, ttlSeconds);
  }

  /** Clears this namespace (issue #106) — every entry in it, on every
   * node. See `NanocachedClient.clearAll` to flush every namespace
   * instead, and `NanocachedClient`'s `fanoutClear` for the underlying
   * fan-out/retry mechanics this forwards to. */
  clear(): Promise<void> {
    return this.ops.clear();
  }

  /** See `NanocachedClient.incr`. */
  incr(key: string | Uint8Array, delta = 1): Promise<number | null> {
    return this.ops.incr(key, delta);
  }

  /** See `NanocachedClient.decr`. */
  decr(key: string | Uint8Array, delta = 1): Promise<number | null> {
    return this.ops.decr(key, delta);
  }

  /** See `NanocachedClient.getWithToken`. */
  getWithToken(key: string | Uint8Array): Promise<{ value: Buffer; token: string } | null> {
    return this.ops.getWithToken(key);
  }

  /** See `NanocachedClient.putIfAbsent`. */
  putIfAbsent(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds = 0): Promise<boolean> {
    return this.ops.putIfAbsent(key, value, ttlSeconds);
  }

  /** See `NanocachedClient.replaceIfPresent`. */
  replaceIfPresent(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds = 0): Promise<boolean> {
    return this.ops.replaceIfPresent(key, value, ttlSeconds);
  }

  /** See `NanocachedClient.replace`. */
  replace(key: string | Uint8Array, token: string, newValue: string | Uint8Array, ttlSeconds = 0): Promise<boolean> {
    return this.ops.replace(key, token, newValue, ttlSeconds);
  }

  /** See `NanocachedClient.deleteIfMatches`. */
  deleteIfMatches(key: string | Uint8Array, token: string): Promise<boolean> {
    return this.ops.deleteIfMatches(key, token);
  }

  /** See `NanocachedClient.touch`. */
  touch(key: string | Uint8Array, ttlSeconds: number | null): Promise<boolean> {
    return this.ops.touch(key, ttlSeconds);
  }

  /** See `NanocachedClient.getAndTouch`. */
  getAndTouch(key: string | Uint8Array, ttlSeconds: number | null): Promise<string | null> {
    return this.ops.getAndTouch(key, ttlSeconds);
  }

  /** See `NanocachedClient.getAndTouchBytes`. */
  getAndTouchBytes(key: string | Uint8Array, ttlSeconds: number | null): Promise<Buffer | null> {
    return this.ops.getAndTouchBytes(key, ttlSeconds);
  }

  /** See `NanocachedClient.touchMany`. */
  touchMany(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, boolean>> {
    return this.ops.touchMany(keys, ttlSeconds);
  }

  /** See `NanocachedClient.getManyAndTouch`. */
  getManyAndTouch(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, string>> {
    return this.ops.getManyAndTouch(keys, ttlSeconds);
  }

  /** See `NanocachedClient.getManyAndTouchBytes`. */
  getManyAndTouchBytes(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, Buffer>> {
    return this.ops.getManyAndTouchBytes(keys, ttlSeconds);
  }
}

/**
 * A client for nanocached: each configured address may name either a
 * single nanocached-node or a nanocached-discovery server fronting a
 * cluster — `connect()` doesn't take a separate option or shape for either
 * case, it finds out from the server's own response to the connection
 * handshake (see the server type in the auth response). Callers never need to know or care
 * which they're talking to.
 *
 * This establishes the connection(s) and routing table, and exposes
 * `get`/`set`/`delete`/`close`.
 */
export class NanocachedClient {
  private closed = false;
  private lastNodeListFetch = performance.now();
  private nodeListRefresh: Promise<void> | null = null;
  private preferredAddress: number;
  /** How many node-list/proxy refreshes have been started — lets a forced
   * refresh tell one that began after its failure from one already in
   * flight (issue #1227). */
  private refreshStarts = 0;
  /** `performance.now()` when the last refresh (forced or not) finished,
   * successfully or not — the floor `FORCED_REFRESH_MIN_INTERVAL_MS` is
   * measured from. */
  private lastRefreshEnd = Number.NEGATIVE_INFINITY;
  /** True while `nodeListRefresh` is a follow-up still waiting out the
   * minimum interval: it has not fetched anything yet, so a forced caller
   * arriving now can share it — it will start after that caller's failure. */
  private refreshWaitingForInterval = false;
  /** One in-flight lazy reconnect per connection slot (the node name in
   * cluster mode, "" in single mode) — concurrent requests that all find
   * the same dead connection share one reconnect instead of dialing N
   * times. See routedConnection. */
  private retiring: Connection[] = [];
  private readonly reconnects = new Map<string, Promise<Connection>>();
  /** Per-address reconnect cooldown (see `NanocachedClientOptions.reconnectCooldownMs`):
   * the address of the most recently failed dial, and how long it stays
   * "down" before another dial to it is attempted. Keyed by address, not
   * slot — `memberConnection`'s slot (node name) can be reassigned to a
   * different address by a refresh, but the address itself is what's
   * actually unreachable. */
  private readonly reconnectCooldowns = new Map<string, { until: number; error: Error }>();
  private readonly failoversFromRejectedSecret = new WeakMap<AuthenticationError, Promise<void>>();
  private keepAliveTimer: NodeJS.Timeout | null = null;

  // Backing counters for stats()/ClientStats — see its doc comment.
  private replicaWriteFailures = 0;
  private readRepairFailures = 0;
  private refreshFailures = 0;
  /** Retryable-error status (issue #125) — see ClientStats.transientRetries.
   * Wired into every `Connection` this client ever opens: the handful
   * created before this instance exists (the initial `connect()`/
   * `connectViaProxy()` dial) via `Connection.setOnTransientRetry` right
   * after construction, every later one (reconnects, refreshes) by
   * passing the callback straight to `new Connection(...)`. */
  private transientRetries = 0;

  /** The node(s) actually being talked to, by address (for display/
   * introspection — routing itself uses each node's name, not its
   * address, see node identity decoupled from address): `[url]` in single mode, or the set of
   * nodes this instance currently holds a connection to in cluster mode —
   * kept current by maybeRefreshNodeList(), which reconciles `target`'s
   * ring/connections to match (see refreshNodeList). */
  get nodeUrls(): readonly string[] {
    return this.nodeUrlList;
  }
  private nodeUrlList: readonly string[];

  private constructor(
    private target: Target,
    /** The address that answered connect() — a node's own address in
     * single mode (which is also what a lazy reconnect redials), the
     * winning discovery server's address in cluster mode. */
    private readonly url: string,
    nodeUrls: readonly string[],
    /** Every configured address (discovery HA) — what fetchNodeList walks on a
     * refresh, not just the address that happened to win the initial
     * connect. */
    private readonly addresses: readonly NanocachedAddress[],
    private readonly authSecret: string | undefined,
    private readonly tls: boolean | undefined,
    /** PEM contents read once from `NanocachedClientOptions.ca` (if any)
     * by connect(); reused for every dial this instance makes. */
    private readonly ca: Buffer | undefined,
    private readonly compress: boolean,
    private readonly compressionThreshold: number,
    private readonly fireAndForgetReplicas: boolean,
    private readonly readRepair: boolean,
    /** See `NanocachedClientOptions.reconnectCooldownMs`. */
    private readonly reconnectCooldownMs: number,
    /** See `NanocachedClientOptions.readHedgeAfterMs`. */
    private readonly readHedgeAfterMs: number | undefined,
  ) {
    this.nodeUrlList = nodeUrls;
    Object.defineProperty(this, "authSecret", { enumerable: false });
    this.preferredAddress = Math.max(
      0,
      addresses.findIndex((address) => targetKey(address) === url),
    );
    this.startKeepAlive(KEEPALIVE_TUNING.intervalMs);
  }

  /** fire-and-forget replica writes: replica writes currently running in the
   * background (fireAndForgetReplicas) — close() drains these before
   * tearing down connections instead of abandoning them. */
  private readonly backgroundReplicaWrites = new Set<Promise<void>>();
  private readonly waitingFollowUps = new Set<Promise<void>>();
  private readonly writeOrder = new WriteOrder();
  /** Resolves `closing`; called by close(). Declared first: a field
   * initializer below assigns it. */
  private signalClosing!: () => void;
  private readonly closeSignal = new AbortController();
  /** Resolved by close() (issue #2342): a detached replica follow-up still
   * waiting for its primary's answer, or for a later call to its keys to be
   * answered, stops waiting and sends nothing. */
  private readonly closing = new Promise<void>((resolve) => {
    this.signalClosing = resolve;
  });

  /** Hedged reads (issue #64): legs still in flight after a read has
   * already returned (the losers) — never cancelled, just left to finish
   * detached, their outcome retrieved so nothing surfaces as an unhandled
   * rejection, and drained by close() exactly like
   * `backgroundReplicaWrites`. See `readHedged`. */
  private readonly hedgedReads = new Set<Promise<unknown>>();
  /** How many of those a read left running after it returned (or its
   * caller gave up on it): the legs HEDGE_READ_TUNING.maxLoserLegs bounds.
   * The rest of `hedgedReads` belong to reads still in flight. */
  private detachedHedgeLegs = 0;
  /** Late hedge legs outstanding per node name (see HEDGE_READ_TUNING); an
   * entry exists only while it is positive. */
  private readonly lateHedgeLegs = new Map<string, number>();

  static async connect(options: NanocachedClientOptions): Promise<NanocachedClient> {
    const addresses = options.addresses ?? [];
    if (addresses.length === 0) {
      throw new RangeError("nanocached: connect() needs a non-empty addresses list");
    }
    if (
      options.readHedgeAfterMs !== undefined &&
      !(options.readHedgeAfterMs > 0 && options.readHedgeAfterMs <= MAX_READ_HEDGE_AFTER_MS)
    ) {
      throw new RangeError(
        `nanocached: readHedgeAfterMs must be a positive number of milliseconds, at most ${MAX_READ_HEDGE_AFTER_MS}`,
      );
    }
    // Issue #488: an option that can have no effect in this configuration
    // is a misconfiguration, not something to ignore quietly.
    if (options.viaProxy === true && options.readHedgeAfterMs !== undefined) {
      throw new RangeError(
        "nanocached: readHedgeAfterMs has no effect with viaProxy (a proxy connection has no replicas to hedge to); unset one of them",
      );
    }
    if (options.ca !== undefined && options.tls !== true) {
      throw new RangeError("nanocached: ca is only used when tls is true; enable tls or unset ca");
    }

    // ca is meaningful only paired with tls: true (checked above). Read
    // once here (not per-dial) and reused for every connection this
    // instance ever opens, including reconnects and node-list refreshes.
    const ca = options.tls === true && options.ca !== undefined ? readFileSync(options.ca) : undefined;
    const compress = options.compress === true;
    const compressionThreshold = options.compressionThreshold ?? DEFAULT_COMPRESSION_THRESHOLD;
    const reconnectCooldownMs = resolveReconnectCooldownMs(options);

    if (options.viaProxy === true) {
      return NanocachedClient.connectViaProxy(options, addresses, ca, compress, compressionThreshold, reconnectCooldownMs);
    }

    // Walk the addresses in order until one yields a working target. An
    // address is skipped when it's unreachable, answers `B` (discovery HA
    // startup grace), or knows no live nodes — the next replica may do
    // better.
    let lastError: Error | null = null;

    for (const address of addresses) {
      const key = targetKey(address);
      // Only meaningful for a single explicit target: with an addresses
      // list, another client instance legitimately holding connections to
      // the same address makes this heuristic false-positive (issue #12).
      if (addresses.length === 1 && openTargets.has(key)) {
        console.warn(
          `nanocached: connect() called for ${key} while a previous connection to it is still open — was close() forgotten?`,
        );
      }

      let identified;
      try {
        identified = await connectAndIdentify({
          host: address.host,
          port: address.port,
          authSecret: options.authSecret,
          tls: options.tls,
          ca,
        });
      } catch (error) {
        lastError = error as Error;
        continue;
      }

      if (identified.kind === "node") {
        if (addresses.length > 1) {
          // Multiple addresses imply the caller expected redundancy, but a
          // node target pins the client to exactly this one server: the
          // remaining addresses don't form a cluster, and a later death of
          // this node is redialed, never failed over. Direct node targets
          // are for development or single-node deployments — clusters
          // should point addresses at discovery servers.
          console.warn(
            `nanocached: ${key} is a cache node, so this client is pinned to that single server — ` +
              `the ${addresses.length - 1} remaining address(es) will not be used. ` +
              `Point addresses at discovery servers for cluster routing and failover.`,
          );
        }

        trackOpenTarget(key, [identified.socket]);
        // Retryable-error status (issue #125): this connection is opened
        // before the client instance exists, so `transientRetries` can't
        // be closed over yet — wire it up right after construction
        // instead (see the `transientRetries` field's doc comment). Safe
        // because no `R` can arrive before then: identify traffic never
        // produces one.
        const connection = new Connection(identified.socket, identified.tagged);
        const client = new NanocachedClient(
          { kind: "single", connection },
          key,
          [key],
          addresses,
          options.authSecret,
          options.tls,
          ca,
          compress,
          compressionThreshold,
          options.fireAndForgetReplicas === true,
          options.readRepair === true,
          reconnectCooldownMs,
          options.readHedgeAfterMs,
        );
        connection.setOnTransientRetry(() => client.transientRetries++);
        return client;
      }

      if (identified.nodes.length === 0) {
        lastError = new NanocachedError(`nanocached: no live nodes registered with the discovery server at ${key}`);
        continue;
      }

      // Deduped once, up front (issue #461) — see dedupeDiscoveredNodes.
      // Every use of the discovered node list below (the dial round, the
      // members map, the addresses this client remembers, and the ring)
      // reads from this deduped list, never the raw `identified.nodes`.
      const nodes = dedupeDiscoveredNodes(identified.nodes);

      // Dials every node discovery listed, concurrently (issue #67). A
      // node that can't be reached — typically one that just died and
      // discovery hasn't evicted yet — is tolerated: it's installed as a
      // member with no connection and its reconnect cooldown armed
      // (exactly the state a member is in after dying mid-life), so it
      // stays in the ring and requests for its keys fail over per
      // request instead of the whole connect() failing. So is a listed
      // address that identifies as something other than a node (an IP
      // another kind of server reused). An actual dial bug is still a hard
      // error — another address would hand back the same node list, so
      // don't try one. Only a cluster with *no* reachable
      // node at all fails connect(), with the last dial error.
      const outcomes = await mapBounded(nodes, MAX_CONCURRENT_DIALS, (node) =>
        dialClusterNode(node, options.authSecret, options.tls, ca),
      );

      const hard = outcomes.find((outcome) => outcome.kind === "hard");
      if (hard) {
        for (const outcome of outcomes) {
          if (outcome.kind === "ok") outcome.socket.destroy();
        }
        throw hard.error;
      }

      const members = new Map<string, ClusterMember>();
      const sockets: Array<Socket | TLSSocket> = [];
      const cooldowns: Array<[string, { until: number; error: Error }]> = [];
      let reachable = 0;
      let lastNodeError: Error | null = null;

      for (const outcome of outcomes) {
        if (outcome.kind === "ok") {
          members.set(outcome.node.name, {
            address: outcome.node.address,
            connection: new Connection(outcome.socket, outcome.tagged),
          });
          sockets.push(outcome.socket);
          reachable++;
        } else {
          members.set(outcome.node.name, { address: outcome.node.address, connection: null });
          cooldowns.push([
            outcome.node.address,
            { until: performance.now() + reconnectCooldownMs, error: outcome.cooldownError ?? outcome.error },
          ]);
          lastNodeError = outcome.error;
        }
      }

      if (reachable === 0) {
        throw lastNodeError as Error;
      }

      trackOpenTarget(key, sockets);

      const client = new NanocachedClient(
        {
          kind: "cluster",
          // Built from the members map's own keys, not `nodes` (issue
          // #461) — matching refreshNodeList's already-correct pattern
          // below; either would be fine here since `nodes` is already
          // deduped, but this keeps the two call sites in lockstep.
          ring: new HashRing([...members.keys()]),
          members,
          replication: identified.replication,
        },
        key,
        nodes.map((node) => node.address),
        addresses,
        options.authSecret,
        options.tls,
        ca,
        compress,
        compressionThreshold,
        options.fireAndForgetReplicas === true,
        options.readRepair === true,
        reconnectCooldownMs,
        options.readHedgeAfterMs,
      );
      // Armed after construction (reconnectCooldowns is initialized by the
      // constructor's field declarations before its body runs) — the same
      // cooldown state a mid-life redial failure would have left behind
      // (ensureConnected), so the first request for one of these nodes'
      // keys fails over immediately instead of paying a dial timeout, and
      // only redials once the cooldown has elapsed.
      for (const [nodeAddress, cooldown] of cooldowns) {
        client.reconnectCooldowns.set(nodeAddress, cooldown);
      }
      // Retryable-error status (issue #125): same deferred wiring as the
      // single-target branch above, one member connection at a time.
      for (const member of members.values()) {
        member.connection?.setOnTransientRetry(() => client.transientRetries++);
      }
      return client;
    }

    throw lastError ?? new NanocachedError("nanocached: could not connect to any address");
  }

  /** SDK proxy mode (issue #122, `viaProxy`): walks `addresses` — every
   * one of which must be a discovery server, never a bare node — for a
   * proxy roster via `Q` (mirroring the plain flow's walk for `L`), then
   * dials one proxy chosen at random from it, failing over through the
   * rest in random order if the pick is unreachable. A proxy looks
   * exactly like a single node that owns every key (full `G`/`S`/`D`,
   * never `W`), so once connected this client runs the same
   * single-connection path a lone node target does — `Target.kind ===
   * "proxy"` just additionally knows how to re-fetch `Q` and pick a new
   * proxy on reconnect (`refreshProxyTarget`), the way a cluster target
   * re-fetches `L` (`refreshNodeList`). See via-proxy-spec.md. */
  private static async connectViaProxy(
    options: NanocachedClientOptions,
    addresses: NanocachedAddress[],
    ca: Buffer | undefined,
    compress: boolean,
    compressionThreshold: number,
    reconnectCooldownMs: number,
  ): Promise<NanocachedClient> {
    let lastError: Error | null = null;

    for (const address of addresses) {
      let result;
      try {
        result = await connectAndListProxies({
          host: address.host,
          port: address.port,
          authSecret: options.authSecret,
          tls: options.tls,
          ca,
        });
      } catch (error) {
        // Unreachable, still warming up (DiscoveryBusyError), or an
        // actual programming bug — either way, try the next address the
        // same way the plain flow does for a discovery seed.
        lastError = error as Error;
        continue;
      }

      if (result.kind === "node") {
        // A hard config error, not a transient one (issue #122): every
        // other configured address would identify the same way (either
        // they're all discovery servers, or the caller pointed viaProxy
        // at the wrong thing), so there is no point trying the rest —
        // fail fast with a clear message instead of quietly falling back
        // to a node the caller never asked this mode to talk to directly.
        throw new NanocachedError(
          `nanocached: viaProxy is set, but ${address.host}:${address.port} identifies as a cache node, not a discovery server — proxy mode needs discovery addresses`,
        );
      }

      if (result.proxies.length === 0) {
        lastError = new NanocachedError(
          `nanocached: no proxies registered with the discovery server at ${address.host}:${address.port}`,
        );
        continue;
      }

      // Random spread (issue #122): a fleet of fresh clients spreads
      // evenly across proxies, and a down first pick fails over through
      // the rest in that same random order rather than roster order.
      for (const proxy of shuffled(result.proxies)) {
        let identified;
        try {
          identified = await connectAndIdentify({
            ...splitHostPort(proxy.address),
            authSecret: options.authSecret,
            tls: options.tls,
            ca,
          });
        } catch (error) {
          lastError = error as Error;
          continue;
        }

        if (identified.kind !== "node") {
          // A listed proxy that no longer identifies as one — treat like
          // any other bad candidate and keep failing over.
          lastError = new NanocachedError(`nanocached: ${proxy.address} no longer identifies as a proxy`);
          continue;
        }

        const key = targetKey(address);
        trackOpenTarget(key, [identified.socket]);
        // Retryable-error status (issue #125): same deferred wiring as
        // the plain-node branch of connect() above.
        const connection = new Connection(identified.socket, identified.tagged);
        const client = new NanocachedClient(
          { kind: "proxy", connection, address: proxy.address },
          key,
          [proxy.address],
          addresses,
          options.authSecret,
          options.tls,
          ca,
          compress,
          compressionThreshold,
          options.fireAndForgetReplicas === true,
          options.readRepair === true,
          reconnectCooldownMs,
          options.readHedgeAfterMs,
        );
        connection.setOnTransientRetry(() => client.transientRetries++);
        return client;
      }
      // Every listed proxy was unreachable: unlike cluster bootstrap
      // (issue #67), a proxy target needs exactly one live connection to
      // start with — there is no connectionless-member fallback to install.
      // The first non-empty roster is the one connect() commits to, as in
      // the Python, Go, Java and .NET SDKs: another discovery address
      // serves the same registry, so fail with the last dial error now
      // instead of asking it (issue #2199).
      throw lastError ?? new NanocachedError("nanocached: could not connect to any proxy");
    }

    throw lastError ?? new NanocachedError("nanocached: could not connect to any address");
  }

  /** Whether close() has already been called on this instance. */
  isClosed(): boolean {
    return this.closed;
  }

  /** Resolves only after every in-flight background replica write has
   * finished and the connections are torn down (fire-and-forget replica writes as
   * amended by issue #47 item 3 — the drain contract every SDK now
   * shares). "Torn down" means the sockets' `"close"` events have fired,
   * so once this resolves a fresh `connect()` to the same address is
   * clean (issue #478). Callers that don't await keep the old
   * fire-and-forget behavior: `closed` flips synchronously, and teardown
   * still happens once the drain settles. */
  async close(): Promise<void> {
    // Still idempotent (not an error, matching how socket.destroy() itself
    // behaves on an already-destroyed socket) — but a second close() is
    // usually a sign the caller lost track of this instance's lifecycle,
    // so flag it the same way connect() flags a forgotten close().
    if (this.closed) {
      console.warn("nanocached: close() called again on an already-closed client");
      return;
    }
    this.closed = true;
    this.signalClosing();
    this.closeSignal.abort();

    if (this.keepAliveTimer !== null) {
      clearInterval(this.keepAliveTimer);
      this.keepAliveTimer = null;
    }

    // A loop, not a single snapshot-and-await: registerBackgroundReplicaWrite
    // rechecks `this.closed` before adding to the set, so the window for a
    // leg to be registered after this line has mostly closed already — but
    // a write() that read `this.closed === false` a moment before this
    // method flipped it, and is now between that read and actually adding
    // its leg, can still land one after the first await settles. Looping
    // until the set is genuinely empty catches that leg too instead of
    // abandoning it mid-flight when teardownConnections runs (issue #47
    // item 3 / audit finding, mirroring the Go and Rust SDKs' drain loops).
    while (this.backgroundReplicaWrites.size + this.waitingFollowUps.size > 0) {
      await Promise.allSettled([...this.backgroundReplicaWrites, ...this.waitingFollowUps]);
    }
    // Hedged reads (issue #64): same drain shape as backgroundReplicaWrites
    // above, for the same reason — a losing leg is left running detached
    // (readHedged), not cancelled, so close() must still wait for it
    // instead of abandoning it mid-flight.
    while (this.hedgedReads.size > 0) {
      await Promise.allSettled(this.hedgedReads);
    }
    await Promise.all(this.teardownConnections().map((connection) => connection.whenClosed()));
  }

  /** Destroys every connection this client holds and returns them, so the
   * caller can wait for their sockets to actually close. */
  private teardownConnections(): Connection[] {
    // Both "single" and "proxy" (issue #122) targets are one bare
    // `connection` — only "cluster" has a member map to fan out over.
    if (this.target.kind !== "cluster") {
      this.target.connection.close();
      return [this.target.connection];
    }

    const closed: Connection[] = [];
    for (const member of this.target.members.values()) {
      if (member.connection === undefined || member.connection === null) continue;
      member.connection.close();
      closed.push(member.connection);
    }
    for (const connection of this.retiring) {
      connection.close();
      closed.push(connection);
    }
    this.retiring = [];
    return closed;
  }

  /** How many nodes hold each key (client-side replication) — discovery's replication
   * factor in cluster mode, 1 against a single node. */
  get replication(): number {
    return this.target.kind === "cluster" ? this.target.replication : 1;
  }

  /** Observability for failures this client swallows by design
   * (client-side replication / fire-and-forget replica writes / read repair) — lets operators detect silently degrading
   * replication or a stuck node-list refresh. A snapshot, not a live
   * view; each count is monotonic for the lifetime of this client. */
  stats(): ClientStats {
    return {
      replicaWriteFailures: this.replicaWriteFailures,
      readRepairFailures: this.readRepairFailures,
      refreshFailures: this.refreshFailures,
      transientRetries: this.transientRetries,
    };
  }

  /** Resolves the value strictly decoded as UTF-8 — a value that isn't
   * valid UTF-8 rejects (native `TypeError` from `TextDecoder`'s fatal
   * mode), it is never silently replaced. Use `getBytes` for raw bytes,
   * e.g. for values this client didn't itself write as a UTF-8 string. */
  async get(key: string | Uint8Array): Promise<string | null> {
    return this.getInNamespace(EMPTY_NAMESPACE, key);
  }

  /** The raw-bytes companion to `get`: same routing/retry/cluster
   * behavior, no decoding. Transparently decompresses when `compress` is
   * enabled (value compression). With `readRepair`, a clean miss probes
   * the remaining owners before being accepted as final
   * (read repair). */
  async getBytes(key: string | Uint8Array): Promise<Buffer | null> {
    return this.getBytesInNamespace(EMPTY_NAMESPACE, key);
  }

  /** Compare-and-set (issue #141): reads `key` like `getBytes`, but also
   * returns a `token` — a content digest of the value's exact stored
   * bytes — that `replace`/`deleteIfMatches` accept as their expected
   * value, so a caller can act on a value only if nothing else changed it
   * since this read. `null` on a miss, matching `get`'s own convention.
   * See README.md's "Compare-and-set" section and docs/protocol.html#cas. */
  async getWithToken(key: string | Uint8Array): Promise<{ value: Buffer; token: string } | null> {
    return this.getWithTokenInNamespace(EMPTY_NAMESPACE, key);
  }

  private async getInNamespace(namespace: Uint8Array, key: string | Uint8Array): Promise<string | null> {
    const value = await this.getBytesInNamespace(namespace, key);
    return value === null ? null : UTF8_DECODER.decode(value);
  }

  private async getBytesInNamespace(namespace: Uint8Array, key: string | Uint8Array): Promise<Buffer | null> {
    const value = await this.getRawInNamespace(namespace, key);
    if (value === null || !this.compress) return value;
    return decompressValue(value);
  }

  /** The raw-wire-bytes fetch `getBytes`/`getWithToken` both build on:
   * routing, `W` refresh-and-retry, and read repair, but no decompression
   * — for a compression-enabled client this is exactly the marker-
   * prefixed bytes the server itself stores, never the decompressed
   * value. Factored out so `getWithToken` (issue #141) can compute
   * `contentDigest` over these same bytes: the digest MUST match what the
   * server would compute, and the server never decompresses, so hashing
   * anything else would silently break every CAS call once compression is
   * on. */
  private async getRawInNamespace(namespace: Uint8Array, key: string | Uint8Array): Promise<Buffer | null> {
    if (this.closed) throw new AlreadyClosedError();
    this.refreshIfStale();
    const started = performance.now();
    let askedFirst: string | undefined;
    let afterRefresh = false;
    let value = await this.withWrongNodeRetry(() => {
      const isRetry = afterRefresh;
      afterRefresh = true;
      if (this.target.kind !== "cluster") {
        return this.connectionForSingleTarget().then((connection) => connection.get(key, namespace));
      }
      const names = this.ownerNames(key, namespace);
      askedFirst = names[0];
      return this.readFromOwners(names, (connection) => connection.get(key, namespace), isRetry);
    });
    if (value === null && this.readRepair && this.target.kind === "cluster") {
      value = await this.tryReadRepair(key, namespace, askedFirst, performance.now() - started);
    }
    return value;
  }

  /** Compare-and-set (issue #141): the low-level "get with a CAS token"
   * primitive — `null` on a miss, matching `get`'s own convention.
   * `token` is `contentDigest` of the exact raw wire bytes (marker byte
   * included, for a compression-enabled client), computed *before*
   * decompression — the same bytes the server itself hashes — so it can
   * be handed straight to `replace`/`deleteIfMatches` to condition on
   * exactly the value just read, regardless of `compress`. `value` is the
   * ordinary, decompressed result `getBytes` would return. */
  private async getWithTokenInNamespace(
    namespace: Uint8Array,
    key: string | Uint8Array,
  ): Promise<{ value: Buffer; token: string } | null> {
    const raw = await this.getRawInNamespace(namespace, key);
    if (raw === null) return null;
    const token = contentDigest(raw);
    const value = this.compress ? decompressValue(raw) : raw;
    return { value, token };
  }

  /** read repair: probes every owner of `key` but `askedFirst`, the node
   * the read that missed took for the primary, in rank order, for a
   * value the normal read path already reported missing. The first
   * owner that has it wins: its value is returned, and — detached, not
   * awaited by this method's own caller — that same value repairs
   * `names[0]` (the true primary) in the background, unless that is the
   * owner that has it (a refresh during the read promoted it), with TTL
   * READ_REPAIR_TTL_SECONDS (the original TTL can't be recovered from a
   * GET, and TTL 0 would permanently resurrect already-expired data),
   * but only if, after waiting `primaryReadMs` (the primary read that
   * missed) clamped by readRepairRecheckWaitMs, the client is still open,
   * the primary still misses and that owner still holds the same bytes.
   * That write-back is bounded and tracked the same way a
   * fireAndForgetReplicas replica write is (FIRE_AND_FORGET_TUNING.maxInFlight,
   * backgroundReplicaWrites — fire-and-forget replica writes), so close() drains it too
   * and an unlucky run of misses can't spawn unbounded background writes;
   * past the cap, the repair for that miss is simply skipped — read
   * repair is opportunistic, so a later miss on the same key repairs it.
   * Every failure along the way (connection lost, WrongNode, another
   * miss) is swallowed; only a failed repair *write-back* is counted in
   * stats().readRepairFailures — a failed owner probe is silent, matching
   * the counter's write-back semantics in the other five SDKs (issue
   * #43). Nothing here may turn an already-accepted miss into an error —
   * except an actual programming bug (isSwallowable), which still
   * propagates. */
  private async tryReadRepair(
    key: string | Uint8Array,
    namespace: Uint8Array,
    askedFirst: string | undefined,
    primaryReadMs: number,
  ): Promise<Buffer | null> {
    const names = this.ownerNames(key, namespace);
    for (const name of names) {
      if (name === askedFirst) continue;
      let value: Buffer | null;
      try {
        value = await this.readOnOwner(name, (connection) => connection.get(key, namespace));
      } catch (error) {
        if (!isSwallowable(error)) throw error;
        continue;
      }
      if (value === null) continue;

      const primaryName = names[0];
      // Bounded and tracked the same way a fireAndForgetReplicas replica
      // write is (fire-and-forget replica writes) — reusing backgroundReplicaWrites and
      // FIRE_AND_FORGET_TUNING.maxInFlight — so close() drains this
      // write-back too instead of abandoning it, and this can't grow
      // unbounded the way an untracked spawn-per-miss would. Past the
      // cap, skip the repair for this miss; it's opportunistic, so a
      // later miss on the same key repairs it.
      // `!this.closed` is rechecked here, synchronously and immediately
      // before this leg is ever registered in backgroundReplicaWrites —
      // no await happens between this check and the `.add()` below, so
      // close()'s own drain can't race a leg into existence after it
      // already took its snapshot (issue #47 item 3 / audit finding). When
      // closed, the repair is simply skipped, same as when the cap is
      // already reached — read repair is opportunistic, so a later miss
      // repairs it.
      if (
        primaryName !== undefined &&
        name !== primaryName &&
        !this.closed &&
        this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight
      ) {
        // This write outlives the read, and both the key and `value` are
        // the caller's to reuse as soon as it resolves (the value is what
        // the read returns), so the write-back sends copies.
        const repair = detachedLegBytes(key, value)();
        const replicaName = name;
        const waitMs = readRepairRecheckWaitMs(primaryReadMs);
        const repaired = (async () => {
          // Recheck before writing (see READ_REPAIR_TUNING): a delete racing
          // this read removes the replica's copy about one round trip after
          // the primary's, and a write racing it fills the primary. Either
          // way nothing is written. A failed re-probe, or close() during the
          // wait, skips the repair silently, as a failed owner probe does.
          await new Promise((resolve) => setTimeout(resolve, waitMs));
          if (this.closed) return;
          try {
            const stillThere = await this.readOnOwner(primaryName, (connection) => connection.get(repair.key, namespace));
            if (stillThere !== null) return;
            const again = await this.readOnOwner(replicaName, (connection) => connection.get(repair.key, namespace));
            if (again === null || !again.equals(repair.value!)) return;
          } catch (error) {
            if (!isSwallowable(error)) throw error;
            return;
          }
          try {
            const connection = await this.memberConnection(primaryName);
            await connection.cas(repair.key, repair.value!, { kind: "absent" }, READ_REPAIR_TTL_SECONDS, namespace, false);
          } catch (error) {
            // Swallowed by design — see the doc comment.
            if (!isSwallowable(error)) throw error;
            this.readRepairFailures++;
            if (error instanceof WrongNodeError) await this.maybeRefreshNodeList({ force: true });
          }
        })();
        // This write is detached: tryReadRepair has already returned to
        // its caller by the time it settles, so an actual programming bug
        // rethrown above has nowhere left to propagate to. Attach a no-op
        // catch anyway, synchronously — otherwise Node would flag the
        // rethrow above as an unhandled rejection (it isn't counted in
        // readRepairFailures either way, so it stays distinguishable from
        // a routine swallow to anything inspecting stats()) — before
        // tracking it in backgroundReplicaWrites, mirroring writeToOwners.
        const settled = repaired.catch(() => {});
        this.backgroundReplicaWrites.add(repaired);
        void settled.finally(() => this.backgroundReplicaWrites.delete(repaired));
      }
      return value;
    }
    return null;
  }

  /** `ttlSeconds` (whole seconds, default 0) is when the key expires; 0
   * means no expiry. Must be a non-negative integer. Transparently
   * compresses values at or above `compressionThreshold` when `compress`
   * is enabled (value compression). A `Uint8Array` value is not copied: it
   * is read when the request is written, which can be after this call
   * returns while the connection is busy, so leave it unchanged until the
   * promise settles. A replica leg that outlives the call
   * (`fireAndForgetReplicas`) works from its own copy, so the buffer is
   * yours again once the promise has settled. */
  async set(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds = 0): Promise<void> {
    return this.setInNamespace(EMPTY_NAMESPACE, key, value, ttlSeconds);
  }

  /** Returns whether the key existed before this call. In a cluster the
   * other owners are sent the delete only after the primary has answered
   * (issue #934's ordering for an expiring touch): a replica deleted up
   * front would answer `N` when a primary that fails or answers `W` is
   * rerouted to it. The primary's answer is returned. A primary still
   * unreachable after the retry throws, but only once the other owners
   * have been sent the delete. */
  async delete(key: string | Uint8Array): Promise<boolean> {
    return this.deleteInNamespace(EMPTY_NAMESPACE, key);
  }

  /** Replaces the TTL of an existing entry in place, without rewriting
   * its value (issue #825). Resolves whether the key existed: `false` for a
   * missing or expired key, which a touch never creates. `ttlSeconds` is
   * counted from the moment the node receives the request and has **no
   * default** — `null` removes the TTL (the entry never expires) and `0`
   * expires the entry at once, the opposite of `set`, where 0 means no
   * expiry. A negative or non-integer value is rejected with a
   * `RangeError` before any I/O, as is omitting it.
   *
   * Unlike `incr` and the compare-and-set family a touch is idempotent, so
   * a request whose reply was lost is retried like `get`/`set`/`delete`
   * are, never thrown as `ConnectionLostError` — with one exception (issue
   * #901): a `0` TTL expires the entry, so a resend after the node already
   * applied it would resolve `false` for a key that existed. That call is
   * retried only when its request was never sent, and a reply lost after
   * the send throws `ConnectionLostError`, as `incr` does. In a cluster it
   * goes to every owner, like a `set`, and the primary's answer is
   * returned; with `0` the other owners are sent it once the primary has
   * answered, or, when the primary's reply was lost after the send, before
   * that error is thrown. A primary still unreachable after the retry was
   * never sent it, so no other owner is either, and the error has
   * `requestWasSent: false`: a resend once discovery has dropped the
   * primary still finds the key. Throws `ServerTooOldError` against a node that
   * predates the command. */
  async touch(key: string | Uint8Array, ttlSeconds: number | null): Promise<boolean> {
    return this.touchInNamespace(EMPTY_NAMESPACE, key, ttlSeconds);
  }

  /** Reads a value and replaces its TTL in one step (issue #825); `null` on
   * a miss, which creates nothing. See `touch` for `ttlSeconds` (no
   * default; `null` removes the TTL, `0` expires the entry at once).
   * Strictly UTF-8 decoded like `get`.
   *
   * A read that writes: it goes to the key's primary like a write (one
   * refresh and retry on a wrong-node answer or a connection failure; no
   * hedging, and no fallback to a replica on a miss) and the other owners
   * are sent the plain touch, so a replica is never the only owner touched.
   * It counts as a read on the primary, which makes the entry the most
   * recently used.
   *
   * With `ttlSeconds === 0` a reply lost after the request was sent throws
   * `ConnectionLostError` instead of being resent (issue #901): the node
   * may have expired the entry and consumed its value, and a resend would
   * report a miss. */
  async getAndTouch(key: string | Uint8Array, ttlSeconds: number | null): Promise<string | null> {
    return this.getAndTouchInNamespace(EMPTY_NAMESPACE, key, ttlSeconds);
  }

  /** The raw-bytes companion to `getAndTouch`: no decoding. Transparently
   * decompresses when `compress` is enabled. */
  async getAndTouchBytes(key: string | Uint8Array, ttlSeconds: number | null): Promise<Buffer | null> {
    return this.getAndTouchBytesInNamespace(EMPTY_NAMESPACE, key, ttlSeconds);
  }

  /** Batched `touch` (issue #871): replaces the TTL of every existing key in
   * `keys` in place, one round trip per involved node instead of one per
   * key. `keys` must be non-empty. Resolves a `Map` from each key to
   * whether it existed: `true`, or `false` for a missing or expired key,
   * which a touch never creates. `ttlSeconds` is one TTL for the whole
   * batch and means what it means for `touch`: no default, `null` removes
   * the TTL, `0` expires the keys at once.
   *
   * Like `touch` it is idempotent, so a request whose reply was lost is
   * retried — except with `ttlSeconds === 0`, where a primary whose
   * connection fails after the frame was written is not resent (issue
   * #901) and the call throws that connection error, every other key
   * having been touched (and, in a cluster, the lost keys' other owners
   * having been sent the touch; a key whose primary was never sent it is
   * sent to no other owner). In a cluster it goes to every owner of a key, the
   * primary's answer being the key's. A replica's failure or `W` is
   * counted in `stats().replicaWriteFailures` and never fails the batch.
   * Larger batches are transparently split into more than one `y`
   * sub-frame per node (see MAX_BATCH_KEYS). If some keys' primaries are
   * still wrong-node after one bounded refresh-and-retry this throws a
   * plain `WrongNodeError`, and a key whose primary could not be reached on
   * both passes throws that connection error — every other key was still
   * touched, and since a touch is idempotent the whole batch may simply be
   * sent again, so nothing partial is attached. Throws `ServerTooOldError`
   * against a node that predates the command, at once: its `En` is final
   * and is neither redialed nor resent. */
  async touchMany(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, boolean>> {
    return this.touchManyInNamespace(EMPTY_NAMESPACE, keys, ttlSeconds);
  }

  /** Batched `getAndTouch` (issue #871): reads the values of `keys` and
   * replaces their TTL in one step, one round trip per involved node.
   * `keys` must be non-empty. A miss is absent from the returned map,
   * creates nothing and is not an error. See `touchMany` for `ttlSeconds`.
   * Strictly UTF-8 decoded like `get`.
   *
   * A read that writes, as `getAndTouch` is: each key goes to its primary
   * in the `G` form, with no hedging and no fallback to a replica on a
   * miss, and its other owners are sent the plain touch, so a replica is
   * never the only owner touched. It counts as a read on the primary,
   * which makes the entries the most recently used. A value the node had
   * no room for in its reply (16 MiB per frame) is left out and left
   * untouched, so it reads as a miss here.
   *
   * Failures follow `getMany`: keys still wrong-node after one bounded
   * refresh-and-retry throw `PartialWrongNodeError`, and keys whose primary
   * was unreachable on both passes throw `PartialConnectionLostError` (the
   * bare connection error when nothing resolved), each carrying
   * `.partialValues`, the keys that did resolve. Unlike `getMany` a key is
   * not tried on its next owner when its primary is down — a replica's
   * answer would leave the primary untouched. With `ttlSeconds === 0` a
   * primary whose connection fails after the frame was written is not
   * resent (issue #901): it may have expired and consumed its values
   * already, so those keys throw `PartialConnectionLostError` at once
   * instead of reading as misses. Throws `ServerTooOldError` against a
   * node that predates the command, at once, as `touchMany` does — when
   * other primaries, or earlier frames of the batch, had already answered,
   * its subclass `PartialServerTooOldError` carrying their hits in
   * `.partialValues`. Against a single node or a proxy, any other failure
   * of a later frame (a `RetryableError` too) throws
   * `PartialConnectionLostError` with the earlier frames' hits and that
   * failure as its `cause`.
   *
   * Decoding follows `getMany` — one value that is not valid UTF-8 (or,
   * with `compress`, fails to decompress) fails the whole call — except
   * with `ttlSeconds === 0`. By then every hit has already expired on all
   * its owners, so an error would lose every value the call consumed: such
   * a value is left out instead, as the `Partial*` errors leave it out of
   * their maps, and the rest are returned. */
  async getManyAndTouch(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, string>> {
    return this.decodeBatch(this.getManyAndTouchBytesInNamespace(EMPTY_NAMESPACE, keys, ttlSeconds), ttlSeconds === 0);
  }

  /** The raw-bytes companion to `getManyAndTouch`: no decoding.
   * Transparently decompresses when `compress` is enabled. A hit that fails
   * to decompress (a value with no or an unknown marker byte, or one past
   * the cumulative decompressed budget of a response) fails the call with
   * `DecompressionError`, as for `getManyBytes` — except with
   * `ttlSeconds === 0`, which has already consumed every hit: it is left
   * out and the other values are returned, or carried by the `Partial*`
   * error. The values returned decompress to at most 256 MiB in total;
   * one that does not fit is left out and a later one that fits is
   * returned, until the call has decompressed 512 MiB, left-out values
   * included, after which the remaining values are left out. */
  async getManyAndTouchBytes(keys: readonly string[], ttlSeconds: number | null): Promise<Map<string, Buffer>> {
    return this.getManyAndTouchBytesInNamespace(EMPTY_NAMESPACE, keys, ttlSeconds);
  }

  /** Atomically adds `delta` (signed, default 1) to `key`'s stored
   * counter and returns the new value — `null` if the key is missing or
   * expired, matching `get`'s own miss convention. Throws
   * `CompressionIncompatibleError` (issue #321), before any I/O, if this
   * client has `compress` enabled — incr/decr and value compression are
   * incompatible, see "Value compression" in README.md. Throws
   * `NotNumericError` if the stored value isn't an integer INCR can
   * operate on, or if applying `delta` would overflow; throws
   * `CounterOutOfRangeError` (issue #224) if the new counter falls
   * outside `±Number.MAX_SAFE_INTEGER` — the wire protocol's counter is a
   * full signed 64-bit integer, wider than a JS `number` can represent
   * exactly, so this call refuses to silently hand back a rounded value.
   * The increment itself still happened (and, in a cluster, was still
   * replicated byte-exact) even when this throws — only the value handed
   * back to *this* call is affected.
   *
   * **As volatile as `set`**: LRU eviction and TTL expiry reclaim an
   * incremented value exactly like any other entry, so this is for rate
   * limiting / approximate counters, never for a durable count (billing,
   * inventory). See README.md's "incr / decr" section for the cluster
   * replication caveat: only the primary owner ever runs the increment,
   * replicas just receive its literal result.
   *
   * **At-least-once, not exactly-once** (issue #225): unlike get/set/
   * delete, `incr` is only retried after a connection loss when the
   * request is provably known to have never reached the primary; if the
   * primary applied the increment and only its reply was lost, this call
   * throws `ConnectionLostError` instead of silently retrying (retrying
   * would double-apply the delta). The increment may still have
   * happened even though this call failed — a caller that must know
   * whether it did should `get()` the counter afterwards. See
   * README.md's "incr / decr" section. */
  async incr(key: string | Uint8Array, delta = 1): Promise<number | null> {
    return this.incrInNamespace(EMPTY_NAMESPACE, key, delta);
  }

  /** `incr` with a negated delta — there is no separate wire operation for
   * decrement, the server (and the wire protocol) only ever sees `i`. Same
   * at-least-once caveat as `incr` on a connection loss (issue #225), and
   * the same `CompressionIncompatibleError` on a compress-enabled client
   * (issue #321). */
  async decr(key: string | Uint8Array, delta = 1): Promise<number | null> {
    return this.incrInNamespace(EMPTY_NAMESPACE, key, -delta);
  }

  /** Compare-and-set (issue #141): `add`/`k` with an `absent` condition —
   * stores `value` only if `key` doesn't currently hold an unexpired
   * value. Resolves `true` if stored, `false` if the key already existed
   * — a condition mismatch is a normal boolean outcome, never an
   * exception, the same idiom `delete()` already uses for "nothing to
   * act on". See README.md's "Compare-and-set" section for the
   * not-a-distributed-lock caveat: LRU eviction can still reclaim `key`
   * exactly as it would after a plain `set`.
   *
   * **At-least-once, not exactly-once** (issue #225): like `incr`, this
   * is only retried after a connection loss when the request is provably
   * known to have never reached the primary; if the primary applied the
   * CAS and only its reply was lost, this call throws
   * `ConnectionLostError` — never silently retries, since replaying it
   * would evaluate the condition against the already-changed value and
   * could misreport a real success as `false`. */
  async putIfAbsent(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds = 0): Promise<boolean> {
    return this.casInNamespace(EMPTY_NAMESPACE, key, value, { kind: "absent" }, ttlSeconds);
  }

  /** Compare-and-set (issue #141): the two-argument `replace(key, value)`
   * — `k` with a `present` condition — stores `value` only if `key`
   * currently holds any (unexpired) value, whatever it is. Resolves
   * `true` if replaced, `false` if the key was absent — a mismatch is a
   * normal boolean outcome, never an exception. Same at-least-once
   * caveat as `putIfAbsent` on a connection loss (issue #225). */
  async replaceIfPresent(key: string | Uint8Array, value: string | Uint8Array, ttlSeconds = 0): Promise<boolean> {
    return this.casInNamespace(EMPTY_NAMESPACE, key, value, { kind: "present" }, ttlSeconds);
  }

  /** Compare-and-set (issue #141): the three-argument
   * `replace(key, old, new)` — `k` with a digest condition — stores
   * `newValue` only if `key`'s current stored bytes hash to exactly
   * `token` (see `contentDigest`/`getWithToken`). Resolves `true` if
   * replaced, `false` on a mismatch (the key changed, or is missing) —
   * never an exception for a mismatch.
   *
   * `token` accepts the hex-digest string `contentDigest`/`getWithToken`
   * produce directly. A token taken from a real prior read (via
   * `getWithToken`) is always correct. A token *reconstructed* by
   * re-serializing/re-compressing a value the caller already holds,
   * rather than one taken from an actual read, is only correct if that
   * reconstruction produces byte-identical output to what the server
   * actually stores — exactly as sensitive to encoding as memcached's own
   * value-based CAS, and not guaranteed across languages or compression
   * settings the way the read-then-write-back path always is. Same
   * at-least-once caveat as `putIfAbsent` on a connection loss (issue
   * #225). */
  async replace(key: string | Uint8Array, token: string, newValue: string | Uint8Array, ttlSeconds = 0): Promise<boolean> {
    return this.casInNamespace(EMPTY_NAMESPACE, key, newValue, { kind: "digest", digest: token }, ttlSeconds);
  }

  /** Compare-and-set (issue #141): the two-argument `remove(key, old)` —
   * `x` — deletes `key` only if its current stored bytes hash to exactly
   * `token` (see `contentDigest`/`getWithToken`). Resolves `true` if
   * deleted, `false` on a mismatch or a missing key — never an exception
   * for either.
   *
   * **At-least-once, not exactly-once** (issue #225): like `replace`,
   * this is only retried after a connection loss when the request is
   * provably known to have never reached the primary; if the primary
   * applied the delete and only its reply was lost, this call throws
   * `ConnectionLostError` instead of silently retrying and misreporting
   * the real success as a mismatch. */
  async deleteIfMatches(key: string | Uint8Array, token: string): Promise<boolean> {
    return this.casDeleteInNamespace(EMPTY_NAMESPACE, key, token);
  }

  private async setInNamespace(
    namespace: Uint8Array,
    key: string | Uint8Array,
    value: string | Uint8Array,
    ttlSeconds: number,
  ): Promise<void> {
    if (this.closed) throw new AlreadyClosedError();
    this.refreshIfStale();
    const keyBytes = typeof key === "string" ? utf8Bytes(key) : Buffer.from(key);
    const valueBytes = valueBytesOf(value);
    // Validate the *original* value's size before compressing, matching
    // Python's Set (issue #47 audit item 3) — an oversized value must be
    // rejected outright, not silently forwarded just because DEFLATE
    // happens to shrink it under the cap. Re-checked after compression
    // too, purely as a defense-in-depth backstop should compressValue
    // ever grow a value by more than its marker byte (encodeSet, reached
    // through connection.set below, does that second check, allowing the
    // marker).
    checkKeyAndValue(keyBytes, valueBytes, namespace);
    const outgoing = this.compress ? compressValue(valueBytes, this.compressionThreshold) : valueBytes;
    return this.withWriteCall(namespace, [keyBytes], true, (call) =>
      this.withWrongNodeRetry(() =>
        this.target.kind === "cluster"
          ? this.writeToOwners(
              call,
              key,
              namespace,
              (connection, bytes, admit) => connection.set(bytes.key, bytes.value ?? outgoing, ttlSeconds, namespace, admit),
              undefined,
              false,
              false,
              // `outgoing` is the caller's own buffer unless it was compressed.
              this.compress || typeof value === "string" ? undefined : outgoing,
            )
          : this.connectionForSingleTarget().then((connection) => connection.set(key, outgoing, ttlSeconds, namespace)),
      ),
    );
  }

  private async deleteInNamespace(namespace: Uint8Array, key: string | Uint8Array): Promise<boolean> {
    if (this.closed) throw new AlreadyClosedError();
    this.refreshIfStale();
    return this.withWriteCall(namespace, [keyBytesOf(key)], true, (call) => this.deleteOnOwners(call, namespace, key));
  }

  private async deleteOnOwners(call: WriteCall, namespace: Uint8Array, key: string | Uint8Array): Promise<boolean> {
    // Replicas only after the primary answered: a reroute to a replica
    // deleted up front would answer `N` for a key that existed.
    try {
      return await this.withWrongNodeRetry(() =>
        this.target.kind === "cluster"
          ? this.writeToOwners(
              call,
              key,
              namespace,
              (connection, bytes, admit) => connection.delete(bytes.key, namespace, admit),
              undefined,
              false,
              true,
            )
          : this.connectionForSingleTarget().then((connection) => connection.delete(key, namespace)),
      );
    } catch (error) {
      // The primary stayed unreachable through the retry (dead, but still
      // listed until discovery's liveness timeout), so no replica was sent
      // the delete, and a read falling back to one would return the deleted
      // value. A delete is safe to apply at any time, so the other owners
      // are sent it before the error is thrown; the caller still gets the
      // error, since whether the key existed is the primary's answer. A `W`
      // is not a connection error and keeps its own path.
      if (this.target.kind === "cluster" && !this.closed && isConnectionError(error)) {
        call.settle(true);
        await this.deleteFromReplicas(call, key, namespace);
      }
      throw error;
    }
  }

  /** Sends a plain delete to every owner of `key` but the node the last
   * attempt took for the primary, awaited,
   * with each failure swallowed and counted in `replicaWriteFailures` like a
   * replica leg's. */
  private async deleteFromReplicas(call: WriteCall, key: string | Uint8Array, namespace: Uint8Array): Promise<void> {
    await this.applyOnOtherOwners(call, key, namespace, (connection, admit) => connection.delete(key, namespace, admit));
  }

  /** An expiring `touch`/`getAndTouch` whose primary's reply was lost after
   * the request was sent (so not resent) sent no other owner the touch
   * (issue #2052), though the primary may have expired the key: a read
   * falling back to a replica would return the value the caller expired,
   * and the replica would be promoted with it. They are sent the plain
   * `t ... 0` here, before the caller sees `error`.
   *
   * A primary leg that never left (`wasNeverSent`: the primary is dead but
   * still listed, so the retry's dial failed too) leaves them alone (issue
   * #2140): nothing was expired, the caller gets a not-sent error that
   * invites a resend, and that resend, once discovery has dropped the
   * primary, must still find the value on the replica. A `W` or `En` is
   * not a connection error and leaves them alone too. */
  private async expireOnOtherOwnersAfterFailure(
    call: WriteCall,
    error: unknown,
    key: string | Uint8Array,
    namespace: Uint8Array,
  ): Promise<void> {
    if (this.target.kind !== "cluster" || this.closed || !isConnectionError(error) || wasNeverSent(error)) return;
    call.settle(true);
    await this.applyOnOtherOwners(call, key, namespace, (connection, admit) => connection.touch(key, 0, namespace, admit));
  }

  /** Sends `op` to every owner of `key` on the ring in force now but the
   * node the last attempt was sent to, all at once and awaited (even with fireAndForgetReplicas), with each failure swallowed
   * and counted in `replicaWriteFailures` like a replica leg's. */
  private async applyOnOtherOwners(
    call: WriteCall,
    key: string | Uint8Array,
    namespace: Uint8Array,
    op: (connection: Connection, admit?: Admission) => Promise<unknown>,
  ): Promise<void> {
    const names = this.ownerNames(key, namespace);
    const replicaNames = names.filter((name) => name !== call.primary);
    // The primary failed, but the write goes to these owners whatever it
    // answers, so a refusal is followed up regardless (issue #2308).
    const fan = new ReplicaFanout(names, true);
    const results = await Promise.allSettled(
      replicaNames.map(async (name) => {
        if (await this.sendReplicaLeg(call, name, op)) fan.refused = true;
      }),
    );
    for (const result of results) {
      if (result.status === "rejected") {
        console.warn("nanocached: a replica write raised an unexpected error:", result.reason);
      }
    }
    await this.finishReplicaWrites(call, fan, key, namespace, op);
  }

  private async touchInNamespace(namespace: Uint8Array, key: string | Uint8Array, ttlSeconds: number | null): Promise<boolean> {
    if (this.closed) throw new AlreadyClosedError();
    checkTouchTtl(ttlSeconds);
    checkKey(typeof key === "string" ? utf8Bytes(key) : key, namespace);
    if (ttlSeconds === 0) await this.maybeRefreshNodeList();
    else this.refreshIfStale();
    return this.withWriteCall(namespace, [keyBytesOf(key)], ttlSeconds === 0, (call) =>
      this.touchOnOwners(call, namespace, key, ttlSeconds),
    );
  }

  private async touchOnOwners(
    call: WriteCall,
    namespace: Uint8Array,
    key: string | Uint8Array,
    ttlSeconds: number | null,
  ): Promise<boolean> {
    // A touch that expires the entry is resent only if never sent (issue #901).
    const expiring = ttlSeconds === 0;
    try {
      return await this.withWrongNodeRetry(
        () =>
          this.target.kind === "cluster"
            ? this.writeToOwners(
                call,
                key,
                namespace,
                (connection, bytes, admit) => connection.touch(bytes.key, ttlSeconds, namespace, admit, expiring),
                (connection, bytes, admit) => connection.touch(bytes.key, ttlSeconds, namespace, admit),
                expiring,
                expiring,
              )
            : this.dialForWrite(() => this.connectionForSingleTarget()).then((connection) =>
                connection.touch(key, ttlSeconds, namespace, undefined, expiring),
              ),
        { nonIdempotent: expiring },
      );
    } catch (error) {
      if (wasRejectedByServer(error)) throw new ServerTooOldError();
      if (expiring) await this.expireOnOtherOwnersAfterFailure(call, error, key, namespace);
      throw error;
    }
  }

  private async getAndTouchInNamespace(
    namespace: Uint8Array,
    key: string | Uint8Array,
    ttlSeconds: number | null,
  ): Promise<string | null> {
    const value = await this.getAndTouchBytesInNamespace(namespace, key, ttlSeconds);
    return value === null ? null : UTF8_DECODER.decode(value);
  }

  private async getAndTouchBytesInNamespace(
    namespace: Uint8Array,
    key: string | Uint8Array,
    ttlSeconds: number | null,
  ): Promise<Buffer | null> {
    if (this.closed) throw new AlreadyClosedError();
    checkTouchTtl(ttlSeconds);
    checkKey(typeof key === "string" ? utf8Bytes(key) : key, namespace);
    if (ttlSeconds === 0) await this.maybeRefreshNodeList();
    else this.refreshIfStale();
    const value = await this.withWriteCall(namespace, [keyBytesOf(key)], ttlSeconds === 0, (call) =>
      this.getAndTouchOnOwners(call, namespace, key, ttlSeconds),
    );
    if (value === null || !this.compress) return value;
    return decompressValue(value);
  }

  private async getAndTouchOnOwners(
    call: WriteCall,
    namespace: Uint8Array,
    key: string | Uint8Array,
    ttlSeconds: number | null,
  ): Promise<Buffer | null> {
    // See touchOnOwners: ttl 0 is resent only if never sent (issue #901).
    const expiring = ttlSeconds === 0;
    try {
      return await this.withWrongNodeRetry(
        () =>
          this.target.kind === "cluster"
            ? this.writeToOwners(
                call,
                key,
                namespace,
                (connection, bytes, admit) => connection.getAndTouch(bytes.key, ttlSeconds, namespace, admit, expiring),
                (connection, bytes, admit) => connection.touch(bytes.key, ttlSeconds, namespace, admit),
                expiring,
                expiring,
              )
            : this.dialForWrite(() => this.connectionForSingleTarget()).then((connection) =>
                connection.getAndTouch(key, ttlSeconds, namespace, undefined, expiring),
              ),
        { nonIdempotent: expiring },
      );
    } catch (error) {
      if (wasRejectedByServer(error)) throw new ServerTooOldError();
      if (expiring) await this.expireOnOtherOwnersAfterFailure(call, error, key, namespace);
      throw error;
    }
  }

  // ── batched touch (issue #871) ─────────────────────────────────────
  //
  // touchMany/getManyAndTouch are touch/getAndTouch for N keys in one `y`
  // sub-frame per involved node (docs/protocol.html "y — batched touch"),
  // chunked like getMany/setMany. A touch is idempotent and not
  // primary-only, so every owner of a key is sent it, as for setMany, and
  // only the primary's answer decides the key's outcome. `G` belongs to the
  // whole frame, so a node that is primary for some keys of a
  // getManyAndTouch batch and a replica for others gets two frames: the G
  // form for the first, the plain form for the second (setMany's "exactly
  // one sub-frame per node" does not hold). Keys are deduplicated like
  // getMany's.

  private async touchManyInNamespace(
    namespace: Uint8Array,
    keys: readonly string[],
    ttlSeconds: number | null,
  ): Promise<Map<string, boolean>> {
    return (await this.multiTouch(namespace, keys, ttlSeconds, false, "touchMany")) as Map<string, boolean>;
  }

  private async getManyAndTouchBytesInNamespace(
    namespace: Uint8Array,
    keys: readonly string[],
    ttlSeconds: number | null,
  ): Promise<Map<string, Buffer>> {
    return (await this.multiTouch(namespace, keys, ttlSeconds, true, "getManyAndTouch/getManyAndTouchBytes")) as Map<
      string,
      Buffer
    >;
  }

  /** The shared body of touchMany (`get` false: a map of boolean per key)
   * and getManyAndTouchBytes (`get` true: the hits). */
  private async multiTouch(
    namespace: Uint8Array,
    keys: readonly string[],
    ttlSeconds: number | null,
    get: boolean,
    method: string,
  ): Promise<Map<string, boolean | Buffer>> {
    if (this.closed) throw new AlreadyClosedError();
    if (keys.length === 0) {
      throw new RangeError(`nanocached: ${method} requires at least one key`);
    }
    checkTouchTtl(ttlSeconds);
    // A repeated key is touched once, as getMany reads it once.
    keys = [...new Set(keys)];
    // Eager, up-front, before any network I/O — see
    // getManyBytesInNamespace's own doc comment for why.
    const keyBytes = keys.map((key) => {
      const bytes = utf8Bytes(key);
      checkKey(bytes, namespace);
      return bytes;
    });
    if (ttlSeconds === 0) await this.maybeRefreshNodeList();
    else this.refreshIfStale();

    // See getManyBytesInNamespace: one decompression budget for the response.
    // A `ttlSeconds === 0` call has already expired every hit on all its
    // owners, so a hit that fails to decompress is left out rather than
    // failing the call: the error would lose every other value it consumed.
    const budget: TouchedDecompressionBudget = { decompressed: 0, returned: 0 };
    const collect: CollectTouched = (results, leaveOutUndecodable = ttlSeconds === 0) => {
      const out = new Map<string, boolean | Buffer>();
      for (const index of [...results.keys()].sort((a, b) => a - b)) {
        const answer = results.get(index)!;
        if (!get) out.set(keys[index], answer.kind === "touched");
        else if (answer.kind === "hit") {
          const value = leaveOutUndecodable
            ? this.decompressTouchedOrLeaveOut(answer.value, budget)
            : this.decompressForBatch(answer.value, budget);
          if (value !== undefined) out.set(keys[index], value);
        }
      }
      return out;
    };

    if (this.target.kind !== "cluster") {
      const { entries, resolved, error } = await this.multiTouchChunked(
        this.singleTargetExchange({ nonIdempotent: ttlSeconds === 0 }),
        namespace,
        keyBytes,
        ttlSeconds,
        get,
        {},
        ttlSeconds === 0,
      );
      const collectAnswered = () =>
        collect(new Map(entries.flatMap((entry, i) => (entry.kind === "wrongNode" ? [] : [[i, entry] as const]))), true);
      if (error !== undefined) {
        const rejected = wasRejectedByServer(error);
        if (get && resolved > 0) {
          if (rejected) throw new PartialServerTooOldError(collectAnswered());
          throw partialLoss(collectAnswered(), error);
        }
        throw rejected ? new ServerTooOldError("y") : error;
      }
      if (entries.some((entry) => entry.kind === "wrongNode")) {
        if (get) throw new PartialWrongNodeError(collectAnswered());
        throw new WrongNodeError();
      }
      return collect(new Map(entries.map((entry, i) => [i, entry] as const)));
    }

    return this.withWriteCall(namespace, keyBytes, ttlSeconds === 0, (call) =>
      this.multiTouchOnOwners(call, namespace, keyBytes, ttlSeconds, get, method, collect),
    );
  }

  private async multiTouchOnOwners(
    call: WriteCall,
    namespace: Uint8Array,
    keyBytes: readonly Buffer[],
    ttlSeconds: number | null,
    get: boolean,
    method: string,
    collect: CollectTouched,
  ): Promise<Map<string, true | false | Buffer>> {
    const results = new Map<number, TouchAnswer>();
    const lost = new Set<number>();
    const state: MultiTouchState = {
      results,
      wrongNode: new Set(),
      lastCause: undefined,
      rejected: false,
      lost,
      lostAnswers: new Map(),
      answeredBy: new Map(),
      lostOn: new Map(),
      // A key whose expiring touch lost its reply after the frame was
      // written counts as answered: its other owners are expired anyway
      // (issue #2052), and an added owner must not keep the value either.
      followUp: batchFollowUp(call, (index) => results.has(index) || lost.has(index)),
    };
    // With `get`, the hits other primaries already returned ride along
    // (issue #924): a `ttlSeconds === 0` call consumed them.
    const tooOld = (): ServerTooOldError =>
      get && state.results.size > 0 ? new PartialServerTooOldError(collect(state.results, true)) : new ServerTooOldError("y");
    let retryIndices: number[];
    let finalRejection: boolean;
    // A detached leg's follow-up waits for the passes to end (issue #2308):
    // they end on every way out, so none waits for ever.
    try {
      retryIndices = await this.multiTouchPass(namespace, keyBytes, ttlSeconds, get, undefined, state);
      // `En` is final: the node would refuse the same frame again, so neither
      // the refresh nor the second pass (which would redial it) is worth it.
      finalRejection = retryIndices.length > 0 && state.rejected;
      if (retryIndices.length > 0 && !finalRejection) {
        // One bounded refresh-and-retry over everything a primary left
        // unresolved: a `W` is stale routing the refresh fixes, a primary
        // that could not be reached gets a fresh view of who the owners
        // are. A touch is idempotent, so the keys go to every owner of the
        // fresh ring again.
        await this.maybeRefreshNodeList({ force: true });
        retryIndices = await this.multiTouchPass(namespace, keyBytes, ttlSeconds, get, retryIndices, state);
      }
    } catch (error) {
      if (isUnexpected(error)) call.settle(true);
      throw error;
    } finally {
      call.settle((index) => results.has(index) || lost.has(index));
      state.followUp.endPasses();
    }
    // An expiring touch (issue #934) sent only the primary legs; now that
    // the primaries have answered, expire the other owners' copies too. Runs
    // before any of the outcomes below, whichever way the call ends.
    if (ttlSeconds === 0) {
      await this.multiTouchReplicaFanOut(namespace, keyBytes, state.answeredBy, true, state.followUp);
      // Issue #2052: a key whose primary's reply was lost after its frame
      // was written got no replica leg, so a read falling back to a replica
      // would return the value the primary may have expired, and the
      // replica would be promoted with it. Its other owners are sent the
      // touch now, awaited even with fireAndForgetReplicas, before the
      // error below is thrown. A key whose primary leg never left (still
      // unreachable after the second pass: a dead primary that discovery
      // still lists) gets nothing (issue #2140): nothing was expired, and
      // the resend the not-sent error invites must still find the value.
      // A `W` or `En` key keeps its own path.
      if (state.lostOn.size > 0 && !this.closed) {
        await this.multiTouchReplicaFanOut(namespace, keyBytes, state.lostOn, false, state.followUp);
      }
    }
    // Issue #2308: what an awaited replica leg refused goes to the owners
    // the refreshed list adds, before any of the outcomes below. Only a key
    // whose primary answered it: not one whose primary answered `En` (a
    // final rejection, thrown below) or failed both passes.
    await this.sendTouchKeysToAddedOwners(
      call,
      undefined,
      namespace,
      state.followUp.followedUp(state.followUp.replicaRefused),
      keyBytes,
      ttlSeconds,
      state.followUp.sent,
    );
    if (finalRejection) throw tooOld();
    if (retryIndices.length === 0 && state.lost.size === 0) return collect(state.results);
    if (state.rejected) throw tooOld();
    if (state.lost.size === 0 && retryIndices.some((index) => state.wrongNode.has(index))) {
      if (get) throw new PartialWrongNodeError(collect(state.results, true));
      throw new WrongNodeError();
    }
    // No primary answered `W` for these keys: each one's primary was
    // unreachable on both passes, or (`ttlSeconds === 0`) lost its
    // connection after the frame was written and was not resent. That is a
    // connection loss and is reported as one, as getMany does. A lost
    // key's own failure is reported, never a later not-sent one: only it
    // says the request may have been applied (`requestWasSent`).
    const cause = firstLoss([...state.lost, ...retryIndices], state.lostAnswers) ?? state.lastCause;
    const message =
      `nanocached: ${method} could not reach the primary of ${retryIndices.length + state.lost.size} of ${keyBytes.length} keys: ` +
      (cause instanceof Error ? cause.message : "no owner is reachable for these keys");
    const requestWasSent = cause instanceof ConnectionLostError ? cause.requestWasSent : true;
    if (get && state.results.size > 0)
      throw new PartialConnectionLostError(collect(state.results, true), message, { requestWasSent });
    if (cause instanceof Error) throw cause;
    throw new ConnectionLostError(message);
  }

  private async sendChunk<T>(
    exchange: Exchange,
    keyBytes: readonly Buffer[],
    start: number,
    end: number,
    leftOut: T,
    { leg, admit }: { leg?: BatchLeg; admit?: Admission },
    send: (connection: Connection, positions: readonly number[], admit?: Admission) => Promise<T[]>,
  ): Promise<T[]> {
    for (;;) {
      const entries = new Array<T>(end - start).fill(leftOut);
      const positions: number[] = [];
      for (let i = start; i < end; i++) if (!leg?.overtaken(keyBytes[i])) positions.push(i);
      if (positions.length === 0) return entries;
      const admission = leg ? leg.admits(positions.map((i) => keyBytes[i])) : admit;
      try {
        const answers = await exchange((connection) => send(connection, positions, admission));
        positions.forEach((position, i) => {
          entries[position - start] = answers[i];
        });
        return entries;
      } catch (error) {
        if (leg === undefined || !(error instanceof NotAdmittedError)) throw error;
      }
    }
  }

  /** multiGetChunked's twin for `y`, chunked like `m` (MAX_BATCH_KEYS,
   * MAX_REQUEST_BYTES; `nextChunkEnd`). `get` selects the `G` form. Unlike
   * multiGetChunked it does not throw on a failure: it returns the answers
   * of the chunks that completed (`entries`, `resolved` of them — the index
   * the failing chunk began at, or the key count when none failed) and the
   * `error` that stopped it, since the callers need both. `sentEnd` says
   * where the written frames end (issue #1601): the positions from
   * `resolved` up to `sentEnd` are the failing chunk's, which was written
   * when its error came from the request rather than from obtaining the
   * connection, and the ones from `sentEnd` on were never sent. An error
   * that is a programming bug (see isSwallowable) is still thrown. */
  private async multiTouchChunked(
    exchange: Exchange,
    namespace: Uint8Array,
    keyBytes: readonly Buffer[],
    ttlSeconds: number | null,
    get: boolean,
    admission: { leg?: BatchLeg; admit?: Admission } = {},
    unrepeatable = false,
  ): Promise<{ entries: TouchAnswer[]; resolved: number; sentEnd: number; error: unknown }> {
    const entries: TouchAnswer[] = [];
    for (let start = 0; start < keyBytes.length;) {
      const end = nextChunkEnd(
        namespace,
        keyBytes.length,
        start,
        (i) => multiGetEntryCost(keyBytes[i]),
        maxKeysForNamespace(namespace),
      );
      let connected = false;
      try {
        const answers = await this.sendChunk<TouchAnswer | MultiEntry>(
          exchange,
          keyBytes,
          start,
          end,
          { kind: "touched" },
          admission,
          (connection, positions, admit) => {
            connected = true;
            const chunk = positions.map((i) => keyBytes[i]);
            return get
              ? connection.multiGetAndTouch(chunk, ttlSeconds, namespace, admit, unrepeatable)
              : connection.multiTouch(chunk, ttlSeconds, namespace, admit, unrepeatable);
          },
        );
        for (const entry of answers) entries.push(entry.kind === "miss" ? { kind: "missing" } : entry);
      } catch (error) {
        if (!isSwallowable(error)) throw error;
        return { entries, resolved: start, sentEnd: connected ? end : start, error };
      }
      start = end;
    }
    return { entries, resolved: keyBytes.length, sentEnd: keyBytes.length, error: undefined };
  }

  /** One pass of the cluster routing of touchMany and getManyAndTouch:
   * every key still needing resolution (every key when retryIndices is
   * undefined, or just what the previous pass left unresolved) is sent to
   * **every owner**, in one leg per (owner, form): with `get` a key's
   * primary gets it in the `G` form and every other owner in the plain
   * one, without it every owner gets the plain form, so a node holding
   * some keys as primary and others as replica gets one frame in the
   * second case and two in the first. Only the primary's answer is
   * recorded in `state.results`; a replica's failure or `W` is swallowed
   * into stats().replicaWriteFailures, as in multiSetPass. A leg that
   * holds no key as primary is eligible for fireAndForgetReplicas, exactly
   * like a single-key replica write.
   *
   * Returns the indices whose primary answered `W` or could not be reached
   * (a key with no owners at all counts as `W`: a refresh may populate the
   * ring). `state` learns which of the two it was, and whether a primary
   * was a node that predates `y`.
   *
   * With `ttlSeconds === 0` only the primary legs are sent (issue #934):
   * a plain `t ... 0` already sent to a replica expires its copy, and a
   * primary that then answers `W` or cannot be reached is rerouted to
   * exactly that replica, which would answer `N` for a key that existed.
   * `multiTouchReplicaFanOut` sends the replica legs once the passes are
   * over, outside the pipelined-order guarantee (same class as the retry
   * paths). */
  private async multiTouchPass(
    namespace: Uint8Array,
    keyBytes: readonly Buffer[],
    ttlSeconds: number | null,
    get: boolean,
    retryIndices: readonly number[] | undefined,
    state: MultiTouchState,
  ): Promise<number[]> {
    const indices = retryIndices ?? keyBytes.map((_, index) => index);

    const legs = new Map<string, { name: string; get: boolean; indices: number[]; isPrimary: boolean[] }>();
    const retry: number[] = [];
    for (const index of indices) {
      const names = this.ownerNames(keyBytes[index], namespace);
      if (names.length === 0) {
        state.wrongNode.add(index);
        retry.push(index);
        continue;
      }
      (ttlSeconds === 0 ? names.slice(0, 1) : names).forEach((name, rank) => {
        const form = get && rank === 0;
        const id = `${form ? "G" : "P"}${name}`;
        let leg = legs.get(id);
        if (!leg) {
          leg = { name, get: form, indices: [], isPrimary: [] };
          legs.set(id, leg);
        }
        leg.indices.push(index);
        leg.isPrimary.push(rank === 0);
        markSent(state.followUp.sent, index, name);
      });
    }

    const syncLegs: Promise<void>[] = [];
    // The real fire-and-forget leg promises (issue #188), kept so a genuine
    // programming bug on one of them can still surface, as in multiSetPass.
    const backgroundLegs: Promise<unknown>[] = [];
    for (const leg of legs.values()) {
      // Returns the keys this owner refused as a replica (issue #2308).
      const runLeg = async (): Promise<number[]> => {
        const refused: number[] = [];
        const holdsPrimary = leg.isPrimary.some(Boolean);
        // A touch that expires the keys is resent only if never sent (issue
        // #901): a frame none of whose keys has this node as primary decides
        // nothing and keeps the plain path.
        const resentOnlyIfNeverSent = ttlSeconds === 0 && holdsPrimary;
        const exchange: Exchange = resentOnlyIfNeverSent
          ? (request) => this.dialForWrite(() => this.memberConnection(leg.name)).then(request)
          : this.memberExchange(leg.name);
        const { entries, resolved, sentEnd, error } = await this.multiTouchChunked(
          exchange,
          namespace,
          leg.indices.map((index) => keyBytes[index]),
          ttlSeconds,
          leg.get,
          { leg: state.followUp.call.batchLegTo(leg.name, namespace) },
          resentOnlyIfNeverSent,
        );
        // A failure after the frame was written (requestWasSent) of a touch
        // that expires: the node may have applied it, and a resend would
        // report the keys as missing — and, with `G`, lose the values it
        // consumed. A failure that never sent stays retryable, and an `En`
        // keeps its own handling. Only the chunk whose frame was written
        // may have been applied (issue #1601): the chunks after it were
        // never sent and go to the retry like any other unresolved key.
        const answerLost = mayHaveBeenApplied(error);
        if (holdsPrimary && wasRejectedByServer(error)) state.rejected = true;
        const departed = await this.leftTheList(leg.name, error);
        for (let i = 0; i < leg.indices.length; i++) {
          const index = leg.indices[i];
          const answered = i < resolved && entries[i].kind !== "wrongNode";
          if (!leg.isPrimary[i]) {
            if (!answered) this.replicaWriteFailures++;
            // Issue #2332: an unanswered key of a leg failed on a member the
            // list has since dropped counts as refused.
            if (i < resolved ? entries[i].kind === "wrongNode" : departed) refused.push(index);
          } else if (answered) {
            state.results.set(index, entries[i]);
            state.answeredBy.set(index, leg.name);
          } else {
            if (i < resolved) state.wrongNode.add(index);
            else {
              state.wrongNode.delete(index);
              const keyLost = answerLost && i < sentEnd;
              if (keyLost) state.lostAnswers.set(index, error);
              state.lastCause = failureOfKey(index, error, state.lostAnswers);
              if (keyLost && ttlSeconds === 0) {
                state.lost.add(index);
                state.lostOn.set(index, leg.name);
                continue;
              }
            }
            retry.push(index);
          }
        }
        return refused;
      };

      const pureReplica = leg.isPrimary.every((primary) => !primary);
      if (
        this.fireAndForgetReplicas &&
        pureReplica &&
        !this.closed &&
        this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight
      ) {
        // Detached, as in multiSetPass: a pure-replica leg holds no
        // primary key, so it has nothing to contribute to `retry`, and
        // `!this.closed` is rechecked synchronously, with no `await`
        // between it and `.add()` (issue #47 audit invariant). Its
        // follow-up is kept out of `backgroundLegs`, as in multiSetPass.
        const background = runLeg();
        backgroundLegs.push(background);
        void this.trackReplicaWrite(state.followUp.call, (slot) =>
          this.detachedBatchFollowUp(background, state.followUp, (refused) =>
            this.sendTouchKeysToAddedOwners(
              state.followUp.call,
              slot,
              namespace,
              refused,
              keyBytes,
              ttlSeconds,
              state.followUp.sent,
            ),
          ),
        );
        continue;
      }

      const promise = runLeg().then((refused) => {
        for (const index of refused) state.followUp.replicaRefused.add(index);
      });
      promise.catch(() => {});
      syncLegs.push(promise);
    }

    try {
      await Promise.all(syncLegs);
    } catch (error) {
      // See multiSetPass: a bug found in a detached leg takes priority.
      const backgroundResults = await Promise.allSettled(backgroundLegs);
      const backgroundBug = backgroundResults.find((result): result is PromiseRejectedResult => result.status === "rejected");
      throw backgroundBug ? backgroundBug.reason : error;
    }
    return retry;
  }

  /** The deferred replica legs of an expiring batch touch (issue #934): one
   * plain `y ... 0` per other owner, on the ring in force now, covering
   * every key of `primaries` (key index → the node its primary leg went to,
   * which is skipped). For the keys whose primary answered `S`/`V` or `N`
   * (an `N` primary may still have a replica copy through fire-and-forget
   * replication, and the caller meant "expire everywhere"), or whose
   * primary's reply was lost after the frame was written (issue #2052).
   * Keys still `W`, rejected or never sent get no replica leg. Failures are swallowed
   * into stats().replicaWriteFailures as in `multiTouchPass`; with
   * `detachable` a leg is eligible for fireAndForgetReplicas, without it
   * every leg is awaited. */
  private async multiTouchReplicaFanOut(
    namespace: Uint8Array,
    keyBytes: readonly Buffer[],
    primaries: ReadonlyMap<number, string>,
    detachable: boolean,
    followUp: BatchFollowUp,
  ): Promise<void> {
    const legs = new Map<string, number[]>();
    for (const [index, primaryName] of primaries) {
      for (const name of this.ownerNames(keyBytes[index], namespace)) {
        if (name === primaryName) continue;
        const indices = legs.get(name);
        if (indices) indices.push(index);
        else legs.set(name, [index]);
        markSent(followUp.sent, index, name);
      }
    }

    const syncLegs: Promise<void>[] = [];
    const backgroundLegs: Promise<unknown>[] = [];
    for (const [name, indices] of legs) {
      // Returns the keys this owner refused (issue #2308).
      const runLeg = async (): Promise<number[]> => {
        const { entries, resolved, error } = await this.multiTouchChunked(
          this.memberExchange(name),
          namespace,
          indices.map((index) => keyBytes[index]),
          0,
          false,
          { leg: followUp.call.batchLegTo(name, namespace) },
        );
        const refused: number[] = [];
        const departed = await this.leftTheList(name, error);
        for (let i = 0; i < indices.length; i++) {
          if (!(i < resolved && entries[i].kind !== "wrongNode")) this.replicaWriteFailures++;
          // Issue #2332, as in multiTouchPass.
          if (i < resolved ? entries[i].kind === "wrongNode" : departed) refused.push(indices[i]);
        }
        return refused;
      };

      if (
        detachable &&
        this.fireAndForgetReplicas &&
        !this.closed &&
        this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight
      ) {
        const background = runLeg();
        backgroundLegs.push(background);
        void this.trackReplicaWrite(followUp.call, (slot) =>
          this.detachedBatchFollowUp(background, followUp, (refused) =>
            this.sendTouchKeysToAddedOwners(followUp.call, slot, namespace, refused, keyBytes, 0, followUp.sent),
          ),
        );
        continue;
      }

      const promise = runLeg().then((refused) => {
        for (const index of refused) followUp.replicaRefused.add(index);
      });
      promise.catch(() => {});
      syncLegs.push(promise);
    }

    try {
      await Promise.all(syncLegs);
    } catch (error) {
      const backgroundResults = await Promise.allSettled(backgroundLegs);
      const backgroundBug = backgroundResults.find((result): result is PromiseRejectedResult => result.status === "rejected");
      throw backgroundBug ? backgroundBug.reason : error;
    }
  }

  // ── batched get/set (issues #128/#150/#151) ────────────────────────

  /** Returns every requested key's value as a string, in one round trip
   * per owner (batched get) instead of one round trip per key — see
   * `getManyBytes`, which this decodes, for the full contract (missing
   * keys, the partial-result error, chunking). */
  async getMany(keys: readonly string[]): Promise<Map<string, string>> {
    return this.getManyInNamespace(EMPTY_NAMESPACE, keys);
  }

  private async getManyInNamespace(namespace: Uint8Array, keys: readonly string[]): Promise<Map<string, string>> {
    return this.decodeBatch(this.getManyBytesInNamespace(namespace, keys));
  }

  /** Awaits a batched read's raw result and decodes its values, as
   * `getMany` and `getManyAndTouch` both do — including the values a
   * partial-result error carries. `lenient` (an expiring getManyAndTouch,
   * whose hits are already consumed) leaves out a value that is not valid
   * UTF-8 on the success path too, as `decodePartial` does. */
  private async decodeBatch(fetch: Promise<Map<string, Buffer>>, lenient = false): Promise<Map<string, string>> {
    try {
      const raw = await fetch;
      return lenient ? this.decodePartial(raw) : this.decodeMany(raw);
    } catch (error) {
      if (error instanceof PartialWrongNodeError) {
        throw new PartialWrongNodeError(this.decodePartial(error.partialValues as Map<string, Buffer>));
      }
      if (error instanceof PartialConnectionLostError) {
        throw new PartialConnectionLostError(this.decodePartial(error.partialValues as Map<string, Buffer>), error.message, {
          requestWasSent: error.requestWasSent,
          cause: error.cause,
        });
      }
      if (error instanceof PartialServerTooOldError) {
        throw new PartialServerTooOldError(this.decodePartial(error.partialValues as Map<string, Buffer>));
      }
      throw error;
    }
  }

  /** Decodes the values a partial-result error carries. Decoding is as
   * strict as the success path's, but a stored value need not be valid
   * UTF-8 (nothing on the write side enforces it), and a `TypeError`
   * thrown here would replace the wrong-node or connection-loss error
   * the caller needs. So a value the fatal decoder rejects is left out
   * rather than handed back with replacement characters — a cache must
   * never return a value it did not store; `getManyBytes` still has the
   * exact bytes. */
  private decodePartial(raw: Map<string, Buffer>): Map<string, string> {
    const values = new Map<string, string>();
    for (const [key, value] of raw) {
      try {
        values.set(key, UTF8_DECODER.decode(value));
      } catch {
        continue;
      }
    }
    return values;
  }

  private decodeMany(raw: Map<string, Buffer>): Map<string, string> {
    const values = new Map<string, string>();
    for (const [key, value] of raw) values.set(key, UTF8_DECODER.decode(value));
    return values;
  }

  /** Returns every requested key's raw value in one round trip per
   * owner (batched get, docs/protocol.html#multi) — a missing key is
   * simply absent from the returned map, never an error, the same "a
   * miss is not an error" contract `getBytes` itself has. `keys` must
   * be non-empty.
   *
   * A batch never fails as a whole, and it survives an unreachable owner
   * the way a single `getBytes` does: a key whose owner cannot be
   * reached at the connection level (a dead node, a certificate this
   * client cannot verify) is read from its next owner in rank order (see
   * `multiGetPass`), so with replication the batch still resolves. If
   * some keys are still wrong-node after one bounded refresh-and-retry
   * (the same policy `getBytes` itself applies, generalized to a per-key
   * roster instead of an all-or-nothing retry), this throws
   * `PartialWrongNodeError` whose `.partialValues` holds every key that
   * DID resolve, rather than discarding a mostly-successful batch over
   * a handful of stale placements. If some keys' every owner was
   * unreachable, this throws `PartialConnectionLostError` (its
   * `.partialValues` the keys that did resolve, its message naming the
   * last connection error), or the bare connection error when nothing
   * resolved — a connection loss is never reported as a wrong-node
   * answer. In single-node/proxy mode a `W` propagates immediately as a
   * plain `PartialWrongNodeError` — there is no ring to refresh against.
   *
   * Larger batches are transparently split into more than one `m`
   * sub-frame per owner (batch chunking, see MAX_BATCH_KEYS and, for
   * the cumulative-bytes bound alongside it, MAX_REQUEST_BYTES /
   * `nextChunkEnd`) — callers never need to think about this. If a
   * chunked batch fails partway, for a lost connection or anything else,
   * after at least one earlier sub-frame already succeeded, this throws
   * `PartialConnectionLostError` instead (issue #411) — same idea as
   * `PartialWrongNodeError` above — with the failure as its `cause`. A
   * value that does not decompress is left out of either error; without
   * one, or once the batch's decompression budget is spent, it throws
   * `DecompressionError`. */
  async getManyBytes(keys: readonly string[]): Promise<Map<string, Buffer>> {
    return this.getManyBytesInNamespace(EMPTY_NAMESPACE, keys);
  }

  private async getManyBytesInNamespace(namespace: Uint8Array, keys: readonly string[]): Promise<Map<string, Buffer>> {
    if (this.closed) throw new AlreadyClosedError();
    if (keys.length === 0) {
      throw new RangeError("nanocached: getMany/getManyBytes requires at least one key");
    }
    // A repeated key is read once: a batched read is a set query (the
    // result is a Map), and sending every copy would retain one reply
    // per copy — 20,000 copies of one key naming a large value is 50
    // frames and hundreds of MB of replies for 60 KB of request.
    const seen = new Set<string>();
    const distinct: string[] = [];
    for (const key of keys) {
      if (seen.has(key)) continue;
      seen.add(key);
      distinct.push(key);
    }
    keys = distinct;
    // Eager, up-front, before any network I/O — the same fail-fast
    // contract every other public method already gets from its own
    // encoder; a bad key deep in a 900-key batch must not leave earlier
    // sub-frames already sent before it's discovered.
    const keyBytes = keys.map((key) => {
      const bytes = utf8Bytes(key);
      checkKey(bytes, namespace);
      return bytes;
    });
    this.refreshIfStale();

    const values = new Map<string, Buffer>();
    // Cumulative decompressed bytes across this whole response — see
    // maxMultiGetDecompressedBytes. Shared (by reference) across both
    // cluster passes so the bound spans the entire batch, not one pass.
    const budget: DecompressionBudget = { decompressed: 0 };

    if (this.target.kind !== "cluster") {
      let entries: MultiEntry[];
      try {
        entries = await this.multiGetChunked(this.singleTargetExchange(), namespace, keyBytes);
      } catch (error) {
        // issue #411: a chunked batch's earlier sub-frames already
        // resolved — apply them to `values` and hand them back instead of
        // discarding a mostly-successful batch.
        if (error instanceof PartialConnectionLostError) {
          const partial = error.partialValues as MultiEntry[];
          for (let i = 0; i < partial.length; i++) {
            const entry = partial[i];
            const value = entry.kind === "hit" ? this.decompressReadableAgain(entry.value, budget) : undefined;
            if (value !== undefined) values.set(keys[i], value);
          }
          throw new PartialConnectionLostError(values, error.message, {
            requestWasSent: error.requestWasSent,
            cause: error.cause,
          });
        }
        throw error;
      }
      const refused = entries.some((entry) => entry.kind === "wrongNode");
      for (let i = 0; i < entries.length; i++) {
        const entry = entries[i];
        // Same decompression `getBytesInNamespace` applies to a single
        // get (issue #294) — without it, a compress-enabled client's
        // batch reads would hand back marker-prefixed DEFLATE bytes
        // instead of the original value.
        if (entry.kind === "hit") {
          const value = this.decompressReadableAgain(entry.value, budget);
          if (value !== undefined) values.set(keys[i], value);
          else if (!refused && budget.leftOut) throw budget.leftOut;
        }
      }
      if (refused) throw new PartialWrongNodeError(values);
      return values;
    }

    let { wrongNode, unreachable, lastError } = await this.multiGetPass(
      namespace,
      keys,
      keyBytes,
      values,
      undefined,
      false,
      budget,
    );
    if (wrongNode.length > 0 || unreachable.length > 0) {
      // One bounded refresh-and-retry, as before, over everything still
      // unresolved: a `W` is stale routing the refresh fixes; a key whose
      // every owner was unreachable gets one more walk of its (possibly
      // re-ranked) owners, which is what the old same-primary retry
      // amounted to for it.
      await this.maybeRefreshNodeList({ force: true });
      const unresolved = [...wrongNode, ...unreachable];
      const second = await this.multiGetPass(namespace, keys, keyBytes, values, unresolved, true, budget);
      wrongNode = second.wrongNode;
      unreachable = second.unreachable;
      lastError = second.lastError ?? lastError;
    }
    if (wrongNode.length > 0) throw new PartialWrongNodeError(values);
    if (unreachable.length > 0) {
      // Nothing answered `W` for these keys: every owner of each was
      // unreachable, on both passes. That is a connection loss, reported
      // the way the single-node branch reports a mid-batch one — with
      // whatever did resolve attached — or as a bare connection error
      // when nothing resolved, exactly as readFromOwners throws for a
      // single key. `lastError` may be multiGetChunked's own
      // PartialConnectionLostError<MultiEntry[]> (a chunked group that
      // died after an earlier chunk landed); its entries were already
      // applied in the pass, so it is never handed to the caller as is —
      // its partialValues are not a key→value map.
      const message =
        `nanocached: getMany/getManyBytes could not reach any owner of ${unreachable.length} of ${keys.length} keys: ` +
        (lastError instanceof Error ? lastError.message : String(lastError));
      const requestWasSent = lastError instanceof ConnectionLostError ? lastError.requestWasSent : true;
      const cause = lastError instanceof PartialConnectionLostError ? lastError.cause : lastError;
      if (values.size > 0 || budget.leftOut) throw new PartialConnectionLostError(values, message, { requestWasSent, cause });
      if (lastError instanceof PartialConnectionLostError && isConnectionError(cause)) {
        throw new ConnectionLostError(message, { requestWasSent });
      }
      throw cause ?? new ConnectionLostError(message);
    }
    if (budget.leftOut) throw budget.leftOut;
    return values;
  }

  /** Decompresses one hit value for a getMany batch and charges its
   * decompressed size against the response's cumulative budget (issue:
   * pass-7 audit). decompressValue already caps a single value; this
   * bounds the whole response so a batch of highly-compressible values
   * can't amplify that per-value cap into gigabytes of allocation.
   *
   * The budget only applies when compression is actually enabled (issue
   * #410b) — with it off, `value` below is just `raw` and the
   * per-response read size already bounds this path on its own, so
   * charging it here would just be an undocumented total-batch cap on
   * uncompressed batches. And the charge happens before the check (issue
   * #410a) so the entry that actually crosses the cap is caught — and
   * excluded — rather than slipping through, which matters most when it
   * is the last hit in the response. */
  private decompressForBatch(raw: Buffer, budget: DecompressionBudget): Buffer {
    const value = this.compress ? decompressValue(raw) : raw;
    if (this.compress) {
      budget.decompressed += value.length;
      if (budget.decompressed > maxMultiGetDecompressedBytes) {
        throw new DecompressionError(
          "cumulative decompressed size of this getMany response exceeds the maximum — " +
            "possible decompression bomb across the batch",
        );
      }
    }
    return value;
  }

  private decompressOrLeaveOut(raw: Buffer, budget: DecompressionBudget): Buffer | undefined {
    if (budget.decompressed > maxMultiGetDecompressedBytes) return undefined;
    try {
      return this.decompressForBatch(raw, budget);
    } catch (error) {
      if (!(error instanceof DecompressionError)) throw error;
      budget.leftOut ??= error;
      if (budget.decompressed <= maxMultiGetDecompressedBytes) budget.decompressed += inflatedBeforeFailing(raw);
      return undefined;
    }
  }

  private decompressTouchedOrLeaveOut(raw: Buffer, budget: TouchedDecompressionBudget): Buffer | undefined {
    if (!this.compress) return raw;
    if (budget.decompressed >= maxGetManyAndTouchInflatedBytes) return undefined;
    let value: Buffer;
    try {
      value = decompressValue(raw);
    } catch (error) {
      if (!(error instanceof DecompressionError)) throw error;
      budget.decompressed += inflatedBeforeFailing(raw);
      return undefined;
    }
    budget.decompressed += value.length;
    if (budget.returned + value.length > maxMultiGetDecompressedBytes) return undefined;
    budget.returned += value.length;
    return value;
  }

  private decompressReadableAgain(raw: Buffer, budget: DecompressionBudget): Buffer | undefined {
    const value = this.decompressOrLeaveOut(raw, budget);
    if (budget.leftOut && budget.decompressed > maxMultiGetDecompressedBytes) throw budget.leftOut;
    return value;
  }

  /** One pass of getManyBytes' cluster routing, with the same owner
   * fallback a single get has. The given indices (every key, when
   * retryIndices is undefined — the initial pass — or just what a
   * previous pass left unresolved) are grouped by their current owner
   * and one (possibly chunked) `m` exchange is dispatched per owner
   * concurrently; hits are spliced into `values`. A key whose owner
   * answered a per-key `W` is done for this pass: that is stale
   * routing, and the caller's refresh is the answer, exactly as
   * readFromOwners rethrows WrongNodeError rather than trying the next
   * owner. In the pass after the refresh (`afterRefresh`) it moves on to
   * its next owner instead, as in readFromOwners, and ends the pass on a
   * `W` only once no owner answered. A key whose owner group failed at the connection level — a
   * dead or unreachable node, a certificate this client cannot verify,
   * a possibly idle-closed connection; indistinguishable, the stance
   * readFromOwners takes — is sent to its *next* owner in rank order,
   * the same walk readFromOwners does for one key, until an owner
   * answers or the key has run out of owners. On a chunked group only
   * the keys from the failing chunk onward move on (issue #411; the
   * hits earlier chunks returned are kept).
   *
   * Returns the indices that ended the pass on a `W`, the indices whose
   * every owner was unreachable, and the last connection-level error
   * seen (undefined when there was none). Keys with no owners at all (an
   * empty ring view) count as `W`: a refresh may populate it. Called
   * once for the initial pass and once more, if needed, after a single
   * forced refresh — see getManyBytesInNamespace. This deliberately does
   * not reuse withWrongNodeRetry (whole-operation, exception-driven);
   * it's the same two-pass-with-forced-refresh idiom fanoutClear/
   * clearFanoutAttempt already use, just keyed per-key instead of
   * per-node. */
  private async multiGetPass(
    namespace: Uint8Array,
    keys: readonly string[],
    keyBytes: readonly Buffer[],
    values: Map<string, Buffer>,
    retryIndices: readonly number[] | undefined,
    afterRefresh: boolean,
    budget: DecompressionBudget,
  ): Promise<{ wrongNode: number[]; unreachable: number[]; lastError: unknown }> {
    let pending = retryIndices ? [...retryIndices] : keyBytes.map((_, index) => index);
    const failed = new Map<number, string[]>();
    const refused = new Set<number>();
    const moveOn = (index: number, owner: string): void => {
      const names = failed.get(index);
      if (names) names.push(owner);
      else failed.set(index, [owner]);
      pending.push(index);
    };
    const wrongNode: number[] = [];
    const unreachable: number[] = [];
    let lastError: unknown = undefined;

    const runGroup = async (
      owner: string,
      groupIndices: number[],
    ): Promise<{ owner: string; groupIndices: number[]; entries: MultiEntry[]; error: unknown; resolved: number }> => {
      const groupKeyBytes = groupIndices.map((index) => keyBytes[index]);
      try {
        const entries = await this.multiGetChunked((request) => this.readOnOwner(owner, request), namespace, groupKeyBytes);
        return { owner, groupIndices, entries, error: undefined, resolved: groupIndices.length };
      } catch (error) {
        // issue #411: this owner's group already got chunked into more
        // than one `m` sub-frame, and an earlier one succeeded — keep what
        // it already fetched instead of re-reading keys that are already
        // resolved; only the indices the failing chunk never reached move
        // on to their next owner.
        if (error instanceof PartialConnectionLostError) {
          const partial = error.partialValues as MultiEntry[];
          return { owner, groupIndices, entries: partial, error, resolved: partial.length };
        }
        // issue #390: this was the file's one undiscriminating swallow
        // site — a genuine programming error thrown here was folded into
        // the per-key retry list and finally misreported as
        // PartialWrongNodeError (stale routing). Only the listed
        // connection-level failures may stand in for "move this group to
        // its next owner", the same isSwallowable stance multiSetPass and
        // every other swallow site already take.
        if (!isSwallowable(error)) throw error;
        return { owner, groupIndices, entries: [], error, resolved: 0 };
      }
    };

    while (pending.length > 0) {
      const groups = new Map<string, number[]>();
      for (const index of pending) {
        const owners = this.ownerNames(keyBytes[index], namespace);
        const owner = owners.find((name) => !failed.get(index)?.includes(name));
        if (owners.length === 0 || (owner === undefined && refused.has(index))) wrongNode.push(index);
        else if (owner === undefined) unreachable.push(index);
        else {
          const group = groups.get(owner);
          if (group) group.push(index);
          else groups.set(owner, [index]);
        }
      }
      pending = [];
      const results = await Promise.all([...groups.entries()].map(([owner, groupIndices]) => runGroup(owner, groupIndices)));
      for (const { owner, groupIndices, entries, error, resolved } of results) {
        for (let i = 0; i < resolved; i++) {
          const index = groupIndices[i];
          const entry = entries[i];
          if (entry.kind === "wrongNode" && afterRefresh) {
            refused.add(index);
            moveOn(index, owner);
          } else if (entry.kind === "wrongNode") wrongNode.push(index);
          // Same decompression getBytesInNamespace applies to a single get
          // (issue #294) — a cluster-mode batch read must not hand back
          // marker-prefixed DEFLATE bytes when compress is enabled.
          else if (entry.kind === "hit") {
            const value = this.decompressReadableAgain(entry.value, budget);
            if (value !== undefined) values.set(keys[index], value);
          }
        }
        if (error !== undefined) {
          lastError = error;
          const cause = error instanceof PartialConnectionLostError ? error.cause : error;
          for (const index of groupIndices.slice(resolved)) {
            if (cause instanceof AlreadyClosedError) refused.delete(index);
            moveOn(index, owner);
          }
        }
      }
    }

    return { wrongNode, unreachable, lastError };
  }

  /** Splits into chunks bounded by both
   * MAX_BATCH_KEYS and MAX_REQUEST_BYTES (batch chunking, issue #222,
   * see `nextChunkEnd`) so no reply header risks exceeding protocol.ts's
   * MAX_MULTI_HEADER_LENGTH, and no request frame risks exceeding the
   * server's own per-request cap. */
  private async multiGetChunked(exchange: Exchange, namespace: Uint8Array, keyBytes: readonly Buffer[]): Promise<MultiEntry[]> {
    const entries: MultiEntry[] = new Array(keyBytes.length);
    for (let start = 0; start < keyBytes.length;) {
      const end = nextChunkEnd(namespace, keyBytes.length, start, (i) => multiGetEntryCost(keyBytes[i]));
      try {
        const chunk = keyBytes.slice(start, end);
        const chunkEntries = await exchange((connection) => connection.multiGet(chunk, namespace));
        for (let i = start; i < end; i++) entries[i] = chunkEntries[i - start];
      } catch (error) {
        throw start > 0 && isSwallowable(error) ? partialLoss(entries.slice(0, start), error) : error;
      }
      start = end;
    }
    return entries;
  }

  /** Stores every value in `values` in one round trip per involved node
   * (batched set) instead of one round trip per key — see
   * `setManyBytes` for the raw-bytes form this wraps, including its
   * wrong-node and replication contract. `ttlSeconds` is shared by the
   * whole batch, not per key (one real caller of a batched set —
   * Django's `set_many`, cache-manager's `mset` — already passes one
   * TTL per call). */
  async setMany(values: Record<string, string>, ttlSeconds = 0): Promise<void> {
    return this.setManyStringInNamespace(EMPTY_NAMESPACE, values, ttlSeconds);
  }

  private async setManyStringInNamespace(
    namespace: Uint8Array,
    values: Record<string, string>,
    ttlSeconds: number,
  ): Promise<void> {
    // Prototype-less: on a plain `{}`, `raw["__proto__"] = ...` sets the
    // prototype instead of adding an own property, so a key with that
    // name would be silently dropped from the batch (`set` stores it).
    const raw: Record<string, Uint8Array> = Object.create(null) as Record<string, Uint8Array>;
    for (const [key, value] of Object.entries(values)) raw[key] = utf8Bytes(value);
    return this.setManyInNamespace(namespace, raw, ttlSeconds);
  }

  /** Stores every raw value in `values` in one round trip per involved
   * node (batched set, docs/protocol.html#multi). `ttlSeconds` is a
   * whole number of seconds shared by the whole batch; 0 means no
   * expiry, negative or non-integer is rejected. `values` must be
   * non-empty. Transparently compresses values at or above
   * `compressionThreshold` when `compress` is enabled, exactly like
   * `setBytes`.
   *
   * Within one batch, the same node can be a key's primary and another
   * key's replica at once — it receives exactly one `o` sub-frame
   * either way, and only its answer for the keys it is primary for
   * decides those keys' outcome; a replica-held key's failure is
   * logged-and-swallowed into `stats().replicaWriteFailures`, exactly
   * like `setBytes`' own replica legs (`writeToOwners`). A batch never
   * fails as a whole: if some keys' primaries are still wrong-node
   * after one bounded refresh-and-retry, this throws `WrongNodeError`
   * — every other key in the batch was still stored; a key whose
   * primary could not be reached at all on both passes (no `W` was
   * ever received) throws `PartialConnectionLostError` instead, its
   * `partialValues` the keys whose primary did store them. In
   * single-node/proxy mode a `W` propagates immediately, exactly as
   * `setBytes`' own single-mode behavior does.
   *
   * Larger batches are transparently split into more than one `o`
   * sub-frame per node (batch chunking, see MAX_BATCH_KEYS and, for
   * the cumulative-bytes bound alongside it, MAX_REQUEST_BYTES /
   * `nextChunkEnd`). If a chunked sub-frame sequence fails partway, for a
   * lost connection or anything else, after at least one earlier one
   * already stored its keys, this throws `PartialConnectionLostError`
   * (issue #411) whose `.partialValues` lists the keys already confirmed
   * stored, rather than an information-losing bare error. */
  async setManyBytes(values: Record<string, Uint8Array>, ttlSeconds = 0): Promise<void> {
    return this.setManyInNamespace(EMPTY_NAMESPACE, values, ttlSeconds);
  }

  private async setManyInNamespace(namespace: Uint8Array, values: Record<string, Uint8Array>, ttlSeconds: number): Promise<void> {
    if (this.closed) throw new AlreadyClosedError();
    const keys = Object.keys(values);
    if (keys.length === 0) {
      throw new RangeError("nanocached: setMany/setManyBytes requires at least one key");
    }
    // `isSafeInteger`, matching `set`/
    // `cas` and `encodeMultiSet` — `Number.isInteger(2 ** 53)` is true, so
    // the old check let an unsafe TTL through to the encoder, which only
    // rejected it *after* the node-list refresh and connection setup below
    // had run, breaking the "rejected before any I/O" invariant.
    if (!Number.isSafeInteger(ttlSeconds) || ttlSeconds < 0) {
      throw new RangeError(`nanocached: ttlSeconds must be a non-negative safe integer, got ${ttlSeconds}`);
    }
    // Eager, up-front, before any network I/O — see
    // getManyBytesInNamespace's own doc comment for why.
    const keyBytes = new Array<Buffer>(keys.length);
    const valueBytes = new Array<Buffer>(keys.length);
    for (let i = 0; i < keys.length; i++) {
      const key = utf8Bytes(keys[i]);
      const original = Buffer.from(values[keys[i]]);
      checkKeyAndValue(key, original, namespace);
      keyBytes[i] = key;
      valueBytes[i] = this.compress ? compressValue(original, this.compressionThreshold) : original;
    }
    this.refreshIfStale();

    if (this.target.kind !== "cluster") {
      let entries: MultiAckEntry[];
      try {
        entries = await this.multiSetChunked(this.singleTargetExchange(), namespace, keyBytes, valueBytes, ttlSeconds);
      } catch (error) {
        // issue #411: an earlier sub-frame already stored its keys — report
        // which keys are confirmed stored instead of an information-losing
        // bare throw.
        if (error instanceof PartialConnectionLostError) {
          const partial = error.partialValues as MultiAckEntry[];
          const stored: string[] = [];
          for (let i = 0; i < partial.length; i++) {
            if (partial[i].kind === "stored") stored.push(keys[i]);
          }
          throw new PartialConnectionLostError(stored, error.message, {
            requestWasSent: error.requestWasSent,
            cause: error.cause,
          });
        }
        throw error;
      }
      if (entries.some((entry) => entry.kind === "wrongNode")) throw new WrongNodeError();
      return;
    }

    return this.withWriteCall(namespace, keyBytes, true, (call) =>
      this.setManyOnOwners(call, namespace, keys, keyBytes, valueBytes, ttlSeconds),
    );
  }

  private async setManyOnOwners(
    call: WriteCall,
    namespace: Uint8Array,
    keys: readonly string[],
    keyBytes: readonly Buffer[],
    valueBytes: readonly Buffer[],
    ttlSeconds: number,
  ): Promise<void> {
    // Which owners acknowledged which key, shared across both passes so
    // the retry sends only the legs that failed: a key whose primary leg
    // failed used to be re-sent to every owner after the refresh,
    // including the replica that had already stored it — duplicate
    // traffic, and a chance to re-apply an older value over a newer
    // concurrent write. getMany keeps its completed chunks the same way.
    const primaryAcknowledged = new Set<number>();
    const primaryLost = new Map<number, unknown>();
    const tracker: MultiSetTracker = {
      acknowledged: new Map(),
      primaryUnreachable: new Set(),
      primaryAcknowledged,
      primaryLost,
      lastPrimaryFailure: undefined,
      ...batchFollowUp(call, (index) => primaryAcknowledged.has(index)),
    };
    try {
      await this.setManyPasses(namespace, keys, keyBytes, valueBytes, ttlSeconds, tracker);
    } catch (error) {
      if (isUnexpected(error)) call.settle(true);
      throw error;
    } finally {
      // Issue #2308: what a replica refused goes to the owners the
      // refreshed list adds once the passes are over, whichever way they
      // ended, before the call returns or throws; detached legs follow up
      // on their own once they see the passes end. Only the keys whose
      // primary stored them.
      call.settle((index) => primaryAcknowledged.has(index) || primaryLost.has(index));
      tracker.endPasses();
      await this.sendSetKeysToAddedOwners(
        call,
        undefined,
        namespace,
        tracker.followedUp(tracker.replicaRefused),
        keyBytes,
        valueBytes,
        ttlSeconds,
        tracker.sent,
      );
    }
  }

  /** The passes of a cluster setMany: the first over every key, a forced
   * refresh and a second over the keys whose primary did not store them,
   * then the error for what is still unresolved. */
  private async setManyPasses(
    namespace: Uint8Array,
    keys: readonly string[],
    keyBytes: readonly Buffer[],
    valueBytes: readonly Buffer[],
    ttlSeconds: number,
    tracker: MultiSetTracker,
  ): Promise<void> {
    let retryIndices = await this.multiSetPass(namespace, keyBytes, valueBytes, ttlSeconds, undefined, tracker);
    if (retryIndices.length === 0) return;

    await this.maybeRefreshNodeList({ force: true });
    retryIndices = await this.multiSetPass(namespace, keyBytes, valueBytes, ttlSeconds, retryIndices, tracker);
    if (retryIndices.length === 0) return;
    // A key is still unresolved after the retry pass. Only a real `W`
    // from its primary is a wrong-node outcome; a primary that could not
    // be reached at the connection level on both passes (the leg's
    // connection closed or timed out, no `W` ever received) is a
    // connection failure and is reported as one, with the keys whose
    // primary did acknowledge attached — a caller that reacts to
    // WrongNodeError by refreshing and retrying must not do that for a
    // dead node, and one that logs the message must not be told the
    // node answered.
    if (retryIndices.some((index) => !tracker.primaryUnreachable.has(index))) throw new WrongNodeError();
    const cause = firstLoss(retryIndices, tracker.primaryLost) ?? tracker.lastPrimaryFailure;
    const causeMessage = cause instanceof Error ? cause.message : "nanocached: no owner is reachable for these keys";
    const stored = keys.filter((_, index) => tracker.primaryAcknowledged.has(index));
    throw new PartialConnectionLostError(
      stored,
      `nanocached: setMany could not reach the primary of ${retryIndices.length} of ${keys.length} keys: ${causeMessage}`,
      {
        requestWasSent: cause instanceof ConnectionLostError ? cause.requestWasSent : true,
      },
    );
  }

  /** multiGetChunked's write-side twin: one or more `o` sub-frames, chunked by both
   * MAX_BATCH_KEYS and MAX_REQUEST_BYTES the same way (issue #222,
   * `nextChunkEnd`) — a chunk's namespace + every key's and every
   * value's bytes together must fit MAX_REQUEST_BYTES, mirroring
   * encodeMultiSet's own bound. */
  private async multiSetChunked(
    exchange: Exchange,
    namespace: Uint8Array,
    keyBytes: readonly Buffer[],
    valueBytes: readonly Buffer[],
    ttlSeconds: number,
    { onLost, ...admission }: { leg?: BatchLeg; admit?: Admission; onLost?: (index: number, error: unknown) => void } = {},
  ): Promise<MultiAckEntry[]> {
    const entries: MultiAckEntry[] = new Array(keyBytes.length);
    for (let start = 0; start < keyBytes.length;) {
      const end = nextChunkEnd(
        namespace,
        keyBytes.length,
        start,
        (i) => multiSetEntryCost(keyBytes[i], valueBytes[i]),
        maxKeysForNamespace(namespace),
      );
      let connected = false;
      try {
        const chunkEntries = await this.sendChunk<MultiAckEntry>(
          exchange,
          keyBytes,
          start,
          end,
          { kind: "stored" },
          admission,
          (connection, positions, admit) => {
            connected = true;
            return connection.multiSet(
              positions.map((i) => keyBytes[i]),
              positions.map((i) => valueBytes[i]),
              ttlSeconds,
              namespace,
              admit,
            );
          },
        );
        for (let i = start; i < end; i++) entries[i] = chunkEntries[i - start];
      } catch (error) {
        if (connected && mayHaveBeenApplied(error)) for (let i = start; i < end; i++) onLost?.(i, error);
        throw start > 0 && isSwallowable(error) ? partialLoss(entries.slice(0, start), error) : error;
      }
      start = end;
    }
    return entries;
  }

  /** One pass of setManyBytes' cluster routing: for every key still
   * needing resolution (every key, when retryIndices is undefined, or
   * just what a previous pass left unresolved), build one sub-batch
   * per **owner name across every rank** — not just primaries, unlike
   * multiGetPass — because within one batch the same node can be
   * primary for one key and a replica for another (see setManyBytes'
   * own doc comment); each owner therefore gets exactly one `o`
   * sub-frame covering every key it holds in any role. Only a leg's
   * *primary* keys can end up in the returned retry list; a leg's
   * replica-held keys are logged-and-swallowed into
   * stats().replicaWriteFailures instead, mirroring writeToOwners'
   * stance for single-key set. A leg that is a pure replica for every
   * key it holds is eligible for fireAndForgetReplicas, exactly like a
   * single-key replica write. */
  private async multiSetPass(
    namespace: Uint8Array,
    keyBytes: readonly Buffer[],
    valueBytes: readonly Buffer[],
    ttlSeconds: number,
    retryIndices: readonly number[] | undefined,
    tracker: MultiSetTracker,
  ): Promise<number[]> {
    const indices = retryIndices ?? keyBytes.map((_, index) => index);
    const { acknowledged } = tracker;

    const groups = new Map<string, { indices: number[]; isPrimary: boolean[] }>();
    const retry: number[] = [];
    for (const index of indices) {
      const names = this.ownerNames(keyBytes[index], namespace);
      if (names.length === 0) {
        retry.push(index);
        continue;
      }
      // An owner that already acknowledged this key in an earlier pass
      // is not sent it again; a key every current owner of which has
      // acknowledged needs nothing more.
      const done = acknowledged.get(index);
      names.forEach((name, rank) => {
        if (done?.has(name)) {
          // If the refresh between the passes promoted this owner to
          // the key's primary (the old primary left the roster), the
          // key is stored on its primary now and is reported so: the
          // earlier pass recorded the acknowledgement as a replica's.
          if (rank === 0) tracker.primaryAcknowledged.add(index);
          return;
        }
        let group = groups.get(name);
        if (!group) {
          group = { indices: [], isPrimary: [] };
          groups.set(name, group);
        }
        group.indices.push(index);
        group.isPrimary.push(rank === 0);
        markSent(tracker.sent, index, name);
      });
    }

    const legs: Promise<void>[] = [];
    // The real fire-and-forget leg promises (issue #188), kept so a
    // genuine programming bug on one of them can still surface — see the
    // fire-and-forget branch below and the drain after Promise.all(legs).
    const backgroundLegs: Promise<unknown>[] = [];
    for (const [name, group] of groups) {
      const acknowledge = (index: number, primary: boolean): void => {
        let owners = acknowledged.get(index);
        if (!owners) {
          owners = new Set();
          acknowledged.set(index, owners);
        }
        owners.add(name);
        if (primary) tracker.primaryAcknowledged.add(index);
      };
      // A primary position that is unresolved is remembered as either
      // never answered (the leg's connection failed) or answered `W`,
      // which decides what setMany throws once the retry is exhausted.
      const refusedByPrimary = (index: number): void => {
        tracker.primaryUnreachable.delete(index);
        retry.push(index);
      };
      const unansweredByPrimary = (index: number, error: unknown): void => {
        tracker.primaryUnreachable.add(index);
        tracker.lastPrimaryFailure = failureOfKey(index, error, tracker.primaryLost);
        retry.push(index);
      };
      // The keys this owner refused as a replica (issue #2308), followed up
      // once the passes are over.
      const runLeg = async (): Promise<number[]> => {
        const refused: number[] = [];
        let entries: MultiAckEntry[];
        try {
          const groupKeyBytes = group.indices.map((index) => keyBytes[index]);
          const groupValueBytes = group.indices.map((index) => valueBytes[index]);
          entries = await this.multiSetChunked(this.memberExchange(name), namespace, groupKeyBytes, groupValueBytes, ttlSeconds, {
            leg: tracker.call.batchLegTo(name, namespace),
            onLost: (i, error) => {
              if (group.isPrimary[i]) tracker.primaryLost.set(group.indices[i], error);
            },
          });
        } catch (error) {
          // issue #411: this leg already got chunked into more than one
          // `o` sub-frame, and an earlier one succeeded — without this, the
          // whole leg (including chunks that already succeeded) got marked failed
          // for both retry-index bookkeeping and
          // stats().replicaWriteFailures, overcounting failures for keys
          // that had already been stored. Indices covered by the partial
          // ack get the same real-ack treatment as the success path below;
          // only what the failing chunk never reached falls through to
          // the whole-leg-failure bookkeeping.
          if (error instanceof PartialConnectionLostError) {
            const partial = error.partialValues as MultiAckEntry[];
            const failure = error.cause;
            const departed = await this.leftTheList(name, failure);
            for (let i = 0; i < group.indices.length; i++) {
              if (i < partial.length) {
                if (partial[i].kind === "stored") acknowledge(group.indices[i], group.isPrimary[i]);
                if (!group.isPrimary[i]) {
                  if (partial[i].kind === "wrongNode") {
                    this.replicaWriteFailures++;
                    refused.push(group.indices[i]);
                  }
                  continue;
                }
                if (partial[i].kind === "wrongNode") refusedByPrimary(group.indices[i]);
              } else if (group.isPrimary[i]) {
                unansweredByPrimary(group.indices[i], failure);
              } else {
                this.replicaWriteFailures++;
                // Issue #2332: a key the chunk never answered, on a member
                // the list has since dropped, counts as refused.
                if (departed) refused.push(group.indices[i]);
              }
            }
            return refused;
          }
          // Swallowed by design, mirroring writeToOwners' replicaWrite
          // closure — an actual programming bug (isSwallowable) still
          // propagates instead of vanishing into a retry/stat.
          if (!isSwallowable(error)) throw error;
          // Issue #2332, as above.
          const leftTheList = await this.leftTheList(name, error);
          for (let i = 0; i < group.indices.length; i++) {
            if (group.isPrimary[i]) unansweredByPrimary(group.indices[i], error);
            else {
              this.replicaWriteFailures++;
              if (leftTheList) refused.push(group.indices[i]);
            }
          }
          return refused;
        }
        for (let i = 0; i < group.indices.length; i++) {
          if (entries[i].kind === "stored") acknowledge(group.indices[i], group.isPrimary[i]);
          if (!group.isPrimary[i]) {
            if (entries[i].kind === "wrongNode") {
              this.replicaWriteFailures++;
              refused.push(group.indices[i]);
            }
            continue;
          }
          if (entries[i].kind === "wrongNode") refusedByPrimary(group.indices[i]);
        }
        return refused;
      };

      const pureReplica = group.isPrimary.every((primary) => !primary);
      if (
        this.fireAndForgetReplicas &&
        pureReplica &&
        !this.closed &&
        this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight
      ) {
        // Detached: a pure-replica leg holds no primary key, so it has
        // nothing to contribute to `retry` — see runLeg's own bounds.
        // `!this.closed` is rechecked synchronously, immediately before
        // `.add()`, with no `await` between (issue #47 audit
        // invariant), mirroring writeToOwners exactly. Not awaited here
        // (that would delay this whole pass by however long the slowest
        // pure-replica leg takes, defeating fireAndForgetReplicas'
        // point) — `backgroundLegs` keeps the real promise around so a
        // genuine bug on it can still surface below if a primary-holding
        // leg fails anyway (issue #188). Its follow-up (issue #2308) waits
        // for the passes to end, so it is kept out of `backgroundLegs`,
        // which a failing pass awaits; close() drains it.
        const background = runLeg();
        backgroundLegs.push(background);
        void this.trackReplicaWrite(tracker.call, (slot) =>
          this.detachedBatchFollowUp(background, tracker, (refused) =>
            this.sendSetKeysToAddedOwners(tracker.call, slot, namespace, refused, keyBytes, valueBytes, ttlSeconds, tracker.sent),
          ),
        );
        continue;
      }

      const leg = runLeg().then((refused) => {
        for (const index of refused) tracker.replicaRefused.add(index);
      });
      leg.catch(() => {});
      legs.push(leg);
    }

    try {
      await Promise.all(legs);
    } catch (error) {
      // A primary-holding leg hit a genuine bug (isSwallowable) — this
      // pass is failing regardless, so draining the fire-and-forget
      // pure-replica legs here costs nothing, and surfacing a bug found
      // among them takes priority: it's evidence of the same class of
      // problem, and losing it silently is exactly what issue #188 was
      // filed against.
      const backgroundResults = await Promise.allSettled(backgroundLegs);
      const backgroundBug = backgroundResults.find((result): result is PromiseRejectedResult => result.status === "rejected");
      throw backgroundBug ? backgroundBug.reason : error;
    }
    return retry;
  }

  /** INCR/DECR (issue #129). Unlike `writeToOwners` (which sends the same
   * write to every owner), a cluster incr only ever sends `i` to the
   * primary — see `incrOnOwners` for why and how the result reaches
   * replicas instead. In single/proxy mode there is nothing to replicate,
   * so this is just the one connection's own `incr`.
   *
   * Either branch can come back with a `value` that lost precision being
   * parsed into a `number` (issue #224: the wire's counter is a full
   * signed 64-bit integer, `Number.MAX_SAFE_INTEGER` is 2^53 - 1) — that
   * check is applied once, here, after any replica fan-out already
   * happened using the exact wire bytes (`incrOnOwners`'s `raw`), so a
   * counter too large for this call to report back still leaves every
   * replica byte-identical to the primary; only the value handed back to
   * *this* caller is refused. */
  private async incrInNamespace(namespace: Uint8Array, key: string | Uint8Array, delta: number): Promise<number | null> {
    if (this.closed) throw new AlreadyClosedError();
    if (this.compress) throw new CompressionIncompatibleError();
    await this.maybeRefreshNodeList();
    const result = await this.withWriteCall(
      namespace,
      [keyBytesOf(key)],
      true,
      (call) =>
        this.withWrongNodeRetry(
          () =>
            this.target.kind === "cluster"
              ? this.incrOnOwners(call, key, namespace, delta)
              : this.dialForWrite(() => this.connectionForSingleTarget()).then((connection) =>
                  connection.incr(key, delta, namespace),
                ),
          { nonIdempotent: true },
        ),
      (incremented) => incremented !== null,
    );
    if (result === null) return null;
    if (!Number.isSafeInteger(result.value)) throw new CounterOutOfRangeError(result.raw.toString("ascii"));
    return result.value;
  }

  /** Compare-and-set (issue #141). Encodes/validates/compresses `value`
   * exactly like `setInNamespace` — a new value written by CAS must go
   * through the same compression pipeline `set` uses, or a later plain
   * `get` from any compress-enabled client would fail to decompress it —
   * then dispatches to the primary only (`casOnOwners`), mirroring
   * `incrInNamespace`'s own split between single/proxy mode (one
   * connection's own `cas`) and cluster mode. */
  private async casInNamespace(
    namespace: Uint8Array,
    key: string | Uint8Array,
    value: string | Uint8Array,
    cond: CasCondition,
    ttlSeconds: number,
  ): Promise<boolean> {
    if (this.closed) throw new AlreadyClosedError();
    await this.maybeRefreshNodeList();
    const keyBytes = typeof key === "string" ? utf8Bytes(key) : Buffer.from(key);
    const valueBytes = valueBytesOf(value);
    // Same two-layer size check setInNamespace uses: the *original* value
    // must fit MAX_REQUEST_BYTES, not just its compressed form (issue #47
    // audit item 3).
    checkKeyAndValue(keyBytes, valueBytes, namespace);
    const outgoing = this.compress ? compressValue(valueBytes, this.compressionThreshold) : valueBytes;
    return this.withWriteCall(
      namespace,
      [keyBytes],
      true,
      (call) =>
        this.withWrongNodeRetry(
          () =>
            this.target.kind === "cluster"
              ? this.casOnOwners(call, key, namespace, outgoing, cond, ttlSeconds, !this.compress && typeof value !== "string")
              : this.dialForWrite(() => this.connectionForSingleTarget()).then((connection) =>
                  connection.cas(key, outgoing, cond, ttlSeconds, namespace),
                ),
          { nonIdempotent: true },
        ),
      (stored) => stored,
    );
  }

  /** Compare-and-delete (issue #141): the `x` op's client-side driver,
   * mirroring `casInNamespace` above for the delete case — dispatches to
   * the primary only (`casDeleteOnOwners`). */
  private async casDeleteInNamespace(namespace: Uint8Array, key: string | Uint8Array, token: string): Promise<boolean> {
    if (this.closed) throw new AlreadyClosedError();
    await this.maybeRefreshNodeList();
    return this.withWriteCall(
      namespace,
      [keyBytesOf(key)],
      true,
      (call) =>
        this.withWrongNodeRetry(
          () =>
            this.target.kind === "cluster"
              ? this.casDeleteOnOwners(call, key, namespace, token)
              : this.dialForWrite(() => this.connectionForSingleTarget()).then((connection) =>
                  connection.casDelete(key, token, namespace),
                ),
          { nonIdempotent: true },
        ),
      (deleted) => deleted,
    );
  }

  /** Clears one namespace (issue #106): every entry in it, on every node.
   * `namespace` defaults to the default (empty) namespace — see `clearAll`
   * for the client's own `clear_all`-style flush of every namespace at
   * once. See `fanoutClear` for the shared fan-out/retry mechanics. */
  private clearInNamespace(namespace: Uint8Array): Promise<void> {
    return this.fanoutClear(namespace, (connection, admit) => connection.clear(namespace, admit));
  }

  /** Flushes every namespace, the default one included (issue #106) —
   * the client-level counterpart to a namespace handle's `clear()`. See
   * `fanoutClear`. */
  async clearAll(): Promise<void> {
    return this.fanoutClear(undefined, (connection, admit) => connection.clearAll(admit));
  }

  /** Returns a lightweight handle scoped to `ns` (first-class namespaces,
   * issue #105) — see `NanocachedNamespace`. `ns` accepts the same
   * key-ish types this client accepts for keys: a `string` is UTF-8
   * encoded, a `Uint8Array` is used as-is (namespaces are opaque bytes —
   * no delimiter, no escaping, no hierarchy, matching `src/key.rs` on the
   * server). The empty namespace (`""`/an empty `Uint8Array`) is not
   * rejected: it returns a handle that behaves exactly like this client,
   * since it addresses the very same default namespace `get`/`set`/
   * `delete` already do — see `getInNamespace`/`encodeGet` and friends,
   * which all send the legacy frame for it. The handle shares this
   * client's connections and forwards every call to this client's own
   * (namespace, key)-taking methods — it opens nothing of its own and
   * duplicates none of this client's networking. */
  namespace(ns: string | Uint8Array): NanocachedNamespace {
    const namespaceBytes = typeof ns === "string" ? utf8Bytes(ns) : Buffer.from(ns);
    return new NanocachedNamespace(namespaceBytes, {
      get: (key) => this.getInNamespace(namespaceBytes, key),
      getBytes: (key) => this.getBytesInNamespace(namespaceBytes, key),
      getWithToken: (key) => this.getWithTokenInNamespace(namespaceBytes, key),
      set: (key, value, ttlSeconds) => this.setInNamespace(namespaceBytes, key, value, ttlSeconds),
      delete: (key) => this.deleteInNamespace(namespaceBytes, key),
      getMany: (keys) => this.getManyInNamespace(namespaceBytes, keys),
      getManyBytes: (keys) => this.getManyBytesInNamespace(namespaceBytes, keys),
      setMany: (values, ttlSeconds) => this.setManyStringInNamespace(namespaceBytes, values, ttlSeconds),
      setManyBytes: (values, ttlSeconds) => this.setManyInNamespace(namespaceBytes, values, ttlSeconds),
      clear: () => this.clearInNamespace(namespaceBytes),
      incr: (key, delta) => this.incrInNamespace(namespaceBytes, key, delta),
      decr: (key, delta) => this.incrInNamespace(namespaceBytes, key, -delta),
      putIfAbsent: (key, value, ttlSeconds) => this.casInNamespace(namespaceBytes, key, value, { kind: "absent" }, ttlSeconds),
      replaceIfPresent: (key, value, ttlSeconds) =>
        this.casInNamespace(namespaceBytes, key, value, { kind: "present" }, ttlSeconds),
      replace: (key, token, newValue, ttlSeconds) =>
        this.casInNamespace(namespaceBytes, key, newValue, { kind: "digest", digest: token }, ttlSeconds),
      deleteIfMatches: (key, token) => this.casDeleteInNamespace(namespaceBytes, key, token),
      touch: (key, ttlSeconds) => this.touchInNamespace(namespaceBytes, key, ttlSeconds),
      getAndTouch: (key, ttlSeconds) => this.getAndTouchInNamespace(namespaceBytes, key, ttlSeconds),
      getAndTouchBytes: (key, ttlSeconds) => this.getAndTouchBytesInNamespace(namespaceBytes, key, ttlSeconds),
      touchMany: (keys, ttlSeconds) => this.touchManyInNamespace(namespaceBytes, keys, ttlSeconds),
      getManyAndTouch: (keys, ttlSeconds) =>
        this.decodeBatch(this.getManyAndTouchBytesInNamespace(namespaceBytes, keys, ttlSeconds), ttlSeconds === 0),
      getManyAndTouchBytes: (keys, ttlSeconds) => this.getManyAndTouchBytesInNamespace(namespaceBytes, keys, ttlSeconds),
    });
  }

  private async withWriteCall<T>(
    namespace: Uint8Array,
    keys: readonly Uint8Array[],
    writes: boolean,
    operation: (call: WriteCall) => Promise<T>,
    wrote: (result: T) => boolean = () => true,
  ): Promise<T> {
    const call = this.fireAndForgetReplicas ? this.writeOrder.begin(namespace, keys, writes) : new WriteCall();
    try {
      const result = await operation(call);
      call.settle(wrote(result));
      return result;
    } catch (error) {
      call.settle(call.mayHaveWritten || isUnexpected(error));
      throw error;
    } finally {
      call.release();
    }
  }

  private async sendToPrimary<T>(
    call: WriteCall,
    name: string,
    send: () => Promise<T>,
    wrote: (result: T) => boolean = () => true,
  ): Promise<T> {
    try {
      const result = await send();
      if (wrote(result)) call.reached(name);
      return result;
    } catch (error) {
      if (mayHaveBeenApplied(error)) {
        call.mayHaveWritten = true;
        call.reached(name);
      }
      throw error;
    }
  }

  private trackReplicaWrite(call: WriteCall, start: (slot: BackgroundSlot) => Promise<void>): Promise<void> {
    const slot: BackgroundSlot = {};
    const write = start(slot);
    slot.write = write;
    call.retain();
    this.backgroundReplicaWrites.add(write);
    void write
      .catch(() => {})
      .finally(() => {
        this.backgroundReplicaWrites.delete(write);
        this.waitingFollowUps.delete(write);
        call.release();
      });
    return write;
  }

  private park({ write }: BackgroundSlot): boolean {
    if (write === undefined) return false;
    if (this.waitingFollowUps.has(write)) return true;
    if (this.waitingFollowUps.size >= FIRE_AND_FORGET_TUNING.maxWaitingFollowUps) return false;
    this.backgroundReplicaWrites.delete(write);
    this.waitingFollowUps.add(write);
    return true;
  }

  /** The names of `key`'s top-R owners in `namespace`, primary first
   * (client-side replication). Only meaningful in cluster mode. */
  private ownerNames(key: string | Uint8Array, namespace: Uint8Array): string[] {
    if (this.target.kind !== "cluster") return [];
    const keyBytes = typeof key === "string" ? utf8Bytes(key) : Buffer.from(key);
    return this.target.ring.owners(keyBytes, this.target.replication, namespace);
  }

  /** Cluster read (client-side replication): ask the key's owners, `names`, in rank order,
   * falling through to the next one only on a connection-level failure —
   * a replica is a hedge against a *dead* holder, not an extra lookup on
   * every miss (a `notFound` from a live owner is the answer). A `W`
   * propagates untouched: it means this client's routing table is stale,
   * which withWrongNodeRetry fixes with a refresh and one retry. That retry
   * (`afterRefresh`) moves on to the next owner instead: a node restarted
   * on the address of the owner the list still names answers `W` while a
   * replica holds the key. */
  private async readFromOwners<T>(
    names: string[],
    op: (connection: Connection) => Promise<T>,
    afterRefresh: boolean,
  ): Promise<T> {
    // Hedged reads (issue #64): only meaningful with at least 2 owners —
    // with a single copy there is nobody to hedge to, so the plain
    // sequential path below runs unchanged.
    if (this.readHedgeAfterMs !== undefined && names.length > 1) {
      return this.readHedged(op, names, afterRefresh);
    }

    let lastError: Error | null = null;

    for (const name of names) {
      try {
        return await this.readOnOwner(name, op);
      } catch (error) {
        if (error instanceof WrongNodeError && !afterRefresh) throw error;
        if (!(lastError instanceof WrongNodeError) || error instanceof AlreadyClosedError) lastError = error as Error;
      }
    }

    throw lastError ?? new ConnectionLostError("nanocached: no owner is reachable for this key");
  }

  /** Runs the read `op` against owner `name`, and once more on a fresh
   * connection to the same owner when the first attempt's connection was
   * lost in flight (`isReadResendable`), before the caller moves on to the
   * next owner — the redial-and-resend wrapper the Go, Rust, Java and .NET
   * SDKs run every owner's read through. Without it a read whose
   * connection to a live primary dropped went straight to the replica,
   * whose miss (it may simply lack the copy) was then returned as the
   * answer. A failed dial, a request timeout and the node's `En` are not
   * retried, as in those SDKs, so an owner gets at most one redial and
   * one resend per read. */
  private async readOnOwner<T>(name: string, op: (connection: Connection) => Promise<T>): Promise<T> {
    const connection = await this.memberConnection(name);
    try {
      return await op(connection);
    } catch (error) {
      if (!isReadResendable(error)) throw error;
      return await op(await this.memberConnection(name));
    }
  }

  /** Hedged reads (issue #64): one slow — not dead — owner otherwise
   * bounds every read that touches it at its full round trip, since
   * `readFromOwners` only moves on to the next owner when the current one
   * *fails*. Here the read starts at the primary, and if no answer has
   * arrived within `readHedgeAfterMs` the same read is also sent to the
   * next owner (and so on, one more owner per interval); the first answer
   * decides:
   *
   * - a hit from any owner is final;
   * - a miss is final only from the primary — a replica's miss is
   *   provisional (it may simply lack a copy) and the primary is still
   *   waited for, so hedging never turns a hit into a miss; a miss is
   *   accepted only once every owner has answered or failed;
   * - a failure (anything but `WrongNodeError`) hedges onward
   *   immediately, even while other legs are still in flight — the same
   *   fall-through condition `readFromOwners` uses;
   * - `WrongNodeError` propagates exactly as in `readFromOwners`, and
   *   with `afterRefresh` hedges onward like a failure.
   *
   * The losing legs are never cancelled — there is nothing to cancel a
   * pending Promise with, and doing so would risk poisoning a connection
   * mid-request anyway — they are normally left to finish detached in
   * `hedgedReads`, their outcome retrieved (so nothing surfaces as an
   * unhandled rejection), and drained by close(). Past
   * HEDGE_READ_TUNING.maxLoserLegs concurrently tracked legs, though, the
   * decided read's own losers are awaited synchronously right here
   * instead (issue #276) — see resolveLosers below. */
  private async readHedged<T>(
    op: (connection: Connection) => Promise<T>,
    ownerNames: string[],
    afterRefresh: boolean,
  ): Promise<T> {
    const hedgeAfterMs = this.readHedgeAfterMs;
    if (hedgeAfterMs === undefined) {
      throw new NanocachedError("nanocached: internal error — readHedged called without readHedgeAfterMs");
    }

    // A miss is final only from the key's primary, which is tracked by
    // name: `names` below may put a silent owner last.
    const primaryName = ownerNames[0];
    const names = this.demoteSilentOwners(ownerNames);
    const lateCounted = new Set<number>();

    type Outcome = { index: number; ok: true; value: T } | { index: number; ok: false; error: unknown };

    // Wraps a leg so it never rejects (failures become { ok: false }
    // outcomes instead) — Promise.race below is then safe to use freely,
    // and a leg that outlives the read (a loser) can't trip Node's
    // unhandled-rejection detector, since its rejection is handled right
    // here, synchronously, in the same expression that creates it.
    const start = (index: number): Promise<Outcome> => {
      // Recheck this.closed immediately before registering, exactly as the
      // fire-and-forget replica path does (see registerBackgroundReplicaWrite),
      // so a read racing close() can't add a leg the drain has already passed
      // (issue #91): close() sets this.closed before draining hedgedReads, and
      // this check-and-add runs synchronously (Node is single-threaded), so
      // once this.closed is set no further leg is ever added and the drain
      // sees a set that only shrinks. A read that lost this race fails the
      // same way its own closed-check would have.
      if (this.closed) throw new AlreadyClosedError();
      const outcome: Promise<Outcome> = this.readOnOwner(names[index], op).then(
        (value): Outcome => ({ index, ok: true, value }),
        (error): Outcome => ({ index, ok: false, error }),
      );
      this.hedgedReads.add(outcome);
      // Self-removing: once this leg settles — whether it's the winner or
      // a loser left running past the read's return — it no longer needs
      // close() to wait on it specifically (a loser still in flight stays
      // in the set via this same entry until then).
      void outcome.finally(() => this.hedgedReads.delete(outcome));
      return outcome;
    };

    // issue #276: `losers` are legs still pending once this read has
    // decided its answer. Normally they're simply left running — already
    // registered in `hedgedReads` by start() above — for close() to
    // eventually drain, same as always, and counted in `detachedHedgeLegs`
    // until they settle. But past HEDGE_READ_TUNING.maxLoserLegs legs
    // already left running that way (the legs of reads still in flight
    // are not accumulation and do not count, so a burst of concurrent
    // reads cannot by itself force every read to wait for its slow
    // loser), the losers are removed from `hedgedReads` and awaited right
    // here instead — the same "fall back to synchronous" shape
    // FIRE_AND_FORGET_TUNING's cap uses — so a client issuing many
    // concurrent hedged reads against a slow owner can't accumulate
    // unbounded background legs. Outcomes are ignored either way: a
    // loser's result was never going to be used.
    const resolveLosers = async (losers: Array<{ promise: Promise<Outcome>; index: number }>): Promise<void> => {
      if (losers.length === 0) return;
      if (this.detachedHedgeLegs < HEDGE_READ_TUNING.maxLoserLegs) {
        for (const loser of losers) this.countDetachedLeg(loser.promise);
        return;
      }
      for (const loser of losers) {
        this.hedgedReads.delete(loser.promise);
      }
      await Promise.allSettled(losers.map((loser) => loser.promise));
    };

    let pending: Array<{ promise: Promise<Outcome>; index: number }> = [{ promise: start(0), index: 0 }];
    let nextIndex = 1;
    let lastError: unknown = null;
    let replicaMissed = false;

    while (pending.length > 0) {
      let timer: NodeJS.Timeout | null = null;
      const racers: Array<Promise<Outcome | "timeout">> = pending.map((leg) => leg.promise);
      // The hedge interval is raced while there is another owner to
      // start, and once more for a leg not yet counted as late — the last
      // owner started has no owner after it, but its silence counts like
      // any other's. With every owner started and every leg counted, only
      // the legs are waited for.
      const uncounted = pending.some((leg) => !lateCounted.has(leg.index));
      if (nextIndex < names.length || uncounted) {
        racers.push(
          new Promise<"timeout">((resolve) => {
            timer = setTimeout(() => resolve("timeout"), Math.min(hedgeAfterMs, MAX_TIMER_DELAY_MS));
          }),
        );
      }

      const winner = await Promise.race(racers);
      // Cleared unconditionally, whether the timer itself won the race or
      // a leg beat it — an uncleared timer would otherwise keep the event
      // loop alive until it eventually fires, long after this read (and
      // possibly this whole client) is done with it.
      if (timer !== null) clearTimeout(timer);

      if (winner === "timeout") {
        // Hedge interval elapsed with no answer: every leg still pending
        // is late; then one more owner, if any, with no change to
        // `pending` for the legs already in flight.
        for (const leg of pending) {
          if (!lateCounted.has(leg.index)) {
            lateCounted.add(leg.index);
            this.countLateLeg(names[leg.index], leg.promise);
          }
        }
        if (nextIndex < names.length) {
          pending.push({ promise: start(nextIndex), index: nextIndex });
          nextIndex++;
        }
        continue;
      }

      pending = pending.filter((leg) => leg.index !== winner.index);

      if (!winner.ok) {
        if (winner.error instanceof WrongNodeError && !afterRefresh) {
          await resolveLosers(pending);
          throw winner.error;
        }
        if (!(lastError instanceof WrongNodeError) || winner.error instanceof AlreadyClosedError) lastError = winner.error;
        if (nextIndex < names.length) {
          // A failed leg is replaced by the next owner right away, even
          // while other legs (a silent primary) are still in flight.
          pending.push({ promise: start(nextIndex), index: nextIndex });
          nextIndex++;
        }
      } else if (winner.value !== null || names[winner.index] === primaryName) {
        await resolveLosers(pending);
        return winner.value;
      } else {
        // A replica miss is provisional — it may simply lack the copy.
        replicaMissed = true;
      }

      if (pending.length === 0 && nextIndex < names.length) {
        // Everything so far missed provisionally: the next owner gets
        // its turn right away, no waiting for the interval.
        pending.push({ promise: start(nextIndex), index: nextIndex });
        nextIndex++;
      }
    }

    if (replicaMissed) return null as T;
    throw lastError ?? new ConnectionLostError("nanocached: no owner is reachable for this key");
  }

  /** `names` with the owners that have stopped answering (see
   * HEDGE_READ_TUNING.suspectLateLegs) moved to the end, order otherwise
   * kept. Returned unchanged when none, or all, of the owners are in that
   * state: with no healthy owner to prefer there is nothing to reorder. */
  private demoteSilentOwners(names: string[]): string[] {
    if (this.lateHedgeLegs.size === 0) return names;
    const threshold = HEDGE_READ_TUNING.suspectLateLegs;
    const silent = names.filter((name) => (this.lateHedgeLegs.get(name) ?? 0) >= threshold);
    if (silent.length === 0 || silent.length === names.length) return names;
    return [...names.filter((name) => !silent.includes(name)), ...silent];
  }

  /** Counts `leg` as a late leg of `name` until it settles, however it
   * settles. `leg` never rejects (readHedged wraps failures into
   * outcomes), so the release below runs exactly once. */
  private countLateLeg(name: string, leg: Promise<unknown>): void {
    this.lateHedgeLegs.set(name, (this.lateHedgeLegs.get(name) ?? 0) + 1);
    void leg.then(() => {
      const remaining = (this.lateHedgeLegs.get(name) ?? 0) - 1;
      if (remaining > 0) this.lateHedgeLegs.set(name, remaining);
      else this.lateHedgeLegs.delete(name);
    });
  }

  /** Counts `leg`, a hedge leg left running by a read that has returned,
   * in `detachedHedgeLegs` until it settles. `leg` never rejects (see
   * readHedged), so the release runs exactly once; a leg that has already
   * settled is released on the next microtask. */
  private countDetachedLeg(leg: Promise<unknown>): void {
    this.detachedHedgeLegs++;
    void leg.then(() => {
      this.detachedHedgeLegs--;
    });
  }

  /** Cluster write (client-side replication): fan the operation out to every owner in
   * parallel. The primary's outcome is the operation's outcome — a
   * successful primary write is always what's returned, even if a
   * replica leg goes on to hit a genuine bug — replica failures are
   * swallowed — a dead replica must not fail writes, it just leaves the
   * key under-replicated until the next node-list refresh drops the dead
   * node out of the ranking. A replica that answers `W` (its own
   * membership view disagrees: this client's list is stale) gets a
   * follow-up instead (issue #2308): one forced refresh, then the write to
   * the owners the refreshed list adds — once the primary has answered,
   * and only if it succeeded, since a failed primary is retried over the
   * refreshed list, which reaches them itself. An awaited leg's follow-up
   * is awaited before the call returns; a detached leg's runs in that
   * leg. */
  private async writeToOwners<T>(
    call: WriteCall,
    key: string | Uint8Array,
    namespace: Uint8Array,
    op: (connection: Connection, bytes: LegBytes, admit?: Admission) => Promise<T>,
    /** What the non-primary owners are sent when it differs from the
     * primary's `op` (issue #825): a get-and-touch asks only the primary
     * for the value. A background replica leg is handed copies of the
     * caller's key and `callerValue` (see `detachedLegBytes`); the legs
     * this call awaits get the caller's own. */
    replicaOp: (connection: Connection, bytes: LegBytes, admit?: Admission) => Promise<unknown> = op,
    /** The primary leg is not safe to resend once its frame may have been
     * written (a touch with ttl 0, issue #901): reaching the primary then
     * goes through `dialForWrite`, so a failure to get a connection counts
     * as "never sent" for `withWrongNodeRetry`'s `nonIdempotent` option. */
    primaryNotResendable = false,
    /** The replica legs go out only after the primary has answered (issue
     * #934), to the owners of the ring in force at that moment. For a touch
     * with ttl 0: a plain `t ... 0` already sent to a replica would expire
     * its copy, and a primary that then fails or answers `W` is rerouted to
     * exactly that replica, which would answer `N` for a key that existed.
     * Those legs run after the primary's answer, outside the pipelined-order
     * guarantee, the same class as the retry paths. A primary that fails
     * gets no replica leg here; when its reply was lost after the send, the
     * caller sends the other owners the touch once the retry is over
     * (issue #2052). */
    replicasAfterPrimary = false,
    /** The value bytes `op` sends when they are the caller's own buffer
     * (an uncompressed `set`), for a background leg to copy. */
    callerValue?: Buffer,
  ): Promise<T> {
    const [primaryName, ...replicaNames] = this.ownerNames(key, namespace);
    if (primaryName === undefined) {
      throw new ConnectionLostError(
        "nanocached: no owner is reachable for this key",
        primaryNotResendable ? { requestWasSent: false } : undefined,
      );
    }
    call.primary = primaryName;

    // Genuine programming errors (non-swallowable) raised by background
    // legs, recorded the moment they happen (issue #1240) so a failed
    // primary can report one that has already occurred without waiting
    // for legs that have not settled.
    const backgroundBugs: unknown[] = [];
    const liveBytes: LegBytes = { key, value: callerValue };
    const detachBytes = detachedLegBytes(key, callerValue);
    // The owners are added as their legs launch (issue #2308).
    const fan = new ReplicaFanout([primaryName]);
    const replicaWrite = async (name: string, slot?: BackgroundSlot): Promise<void> => {
      // Before the first `await`: a background leg may resume after the
      // call has resolved.
      const bytes = slot ? detachBytes() : liveBytes;
      const send = (connection: Connection, admit?: Admission): Promise<unknown> => replicaOp(connection, bytes, admit);
      let refused: boolean;
      try {
        refused = await this.sendReplicaLeg(call, name, send);
      } catch (error) {
        if (slot) backgroundBugs.push(error);
        throw error;
      }
      if (refused) await this.followUpRefusedLeg(call, fan, slot, bytes.key, namespace, send);
    };

    // Fire-and-forget replica writes: with fireAndForgetReplicas, up to
    // FIRE_AND_FORGET_TUNING.maxInFlight replica legs run in the
    // background instead of being waited for below — past that cap,
    // further legs fall back to the synchronous path exactly as with the
    // option off. `synchronousReplicaWrites` holds only the legs this
    // call always waits for; the fire-and-forget legs are tracked in
    // backgroundReplicaWrites (for close()'s drain) and their genuine
    // bugs in `backgroundBugs` (issue #188) — replicaWrite already maps a
    // swallowable failure to a resolve and only rejects on a genuine
    // programming bug. These are
    // deliberately kept OUT of synchronousReplicaWrites: awaiting them
    // unconditionally would delay every fireAndForgetReplicas write by
    // however long its slowest replica takes, defeating the option's
    // entire point (see "returns as soon as the primary acks" below).
    // If the primary itself fails, a genuine bug a background leg has
    // already raised is reported (issue #188), but the legs still running
    // are not waited for (issue #1240): the call is failing anyway, and a
    // slow or hung replica must not delay that report and the
    // refresh-and-retry behind it.
    const synchronousReplicaWrites: Promise<void>[] = [];
    const launchReplicaLegs = (names: string[]): void => {
      for (const name of names) fan.sent.add(name);
      for (const name of names) {
        // `!this.closed` is rechecked here, synchronously and immediately
        // before this leg is ever registered in backgroundReplicaWrites —
        // no await happens between this check and the `.add()` below, so
        // close()'s own drain can't race a leg into existence after it
        // already took its snapshot (issue #47 item 3 / audit finding). When
        // closed, this falls through to the synchronous branch below instead,
        // exactly as if fireAndForgetReplicas were off — that leg is awaited
        // by this very call via Promise.allSettled below, so it can't outlive
        // close()'s teardown either.
        if (
          this.fireAndForgetReplicas &&
          !this.closed &&
          this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight
        ) {
          void this.trackReplicaWrite(call, (slot) => replicaWrite(name, slot));
          // Now that replicaWrite can legitimately reject (a programming bug
          // — see isSwallowable), attach a rejection handler synchronously,
          // in the same tick this promise is created: without it, Node
          // would flag it as an unhandled rejection before
          // anything else gets a chance to observe it, since nothing else
          // awaits it until the `.finally` below, close()'s drain, or (on a
          // failed primary) the Promise.allSettled below runs, possibly
          // ticks later.
          continue;
        }
        const write = replicaWrite(name);
        // Same reasoning as above: attach a no-op catch synchronously so a
        // genuine programming bug surfacing here doesn't trip Node's
        // unhandled-rejection detector before the `Promise.allSettled`
        // below gets a chance to await this exact promise and propagate the
        // real error to the caller of set()/delete() — unless the primary
        // already succeeded, in which case that success wins instead (see
        // below).
        write.catch(() => {});
        synchronousReplicaWrites.push(write);
      }
    };
    if (!replicasAfterPrimary) launchReplicaLegs(replicaNames);

    let primary: { ok: true; value: T } | { ok: false; error: unknown };
    try {
      const connection = primaryNotResendable
        ? await this.dialForWrite(() => this.memberConnection(primaryName))
        : await this.memberConnection(primaryName);
      primary = {
        ok: true,
        value: await this.sendToPrimary(call, primaryName, () => op(connection, liveBytes, call.legTo(primaryName))),
      };
    } catch (error) {
      primary = { ok: false, error };
    }
    if (primary.ok) call.settle(true);
    fan.settle(primary.ok);

    // The deferred legs (issue #934): only a primary that answered gets
    // them; a failure or a `W` is rerouted with no replica touched yet.
    if (replicasAfterPrimary && primary.ok) {
      launchReplicaLegs(this.ownerNames(key, namespace).filter((name) => name !== primaryName));
    }

    // Always drain the synchronous replica legs — for close()'s tracking,
    // and so a genuine replica-leg bug (isSwallowable) doesn't linger as
    // an unhandled rejection — but never let one override an
    // already-successful primary write: the write happened, so
    // set()/delete() throwing despite that would misreport a completed
    // write as failed (this used to be a plain `finally { await
    // Promise.all(...) }`, whose rejection silently replaced a
    // successful `return` from the try). A genuine replica bug is only
    // ever surfaced when the primary itself failed, same as before.
    const replicaResults = await Promise.allSettled(synchronousReplicaWrites);

    if (primary.ok) {
      await this.finishReplicaWrites(call, fan, key, namespace, (connection, admit) => replicaOp(connection, liveBytes, admit));
      return primary.value;
    }

    // The primary failed. A genuine bug on a fire-and-forget leg that has
    // already surfaced is reported too (issue #188) instead of silently
    // vanishing just because it ran in the background — but only one that
    // has already happened: waiting for the rest would hold this failure
    // back by up to a replica's whole request timeout (issue #1240).
    const syncBug = replicaResults.find((result): result is PromiseRejectedResult => result.status === "rejected");
    if (syncBug) throw syncBug.reason;
    if (backgroundBugs.length > 0) throw backgroundBugs[0];
    throw primary.error;
  }

  private async sendReplicaLeg(
    call: WriteCall,
    name: string,
    send: (connection: Connection, admit?: Admission) => Promise<unknown>,
  ): Promise<boolean> {
    try {
      await send(await this.memberConnection(name), call.legTo(name));
      return false;
    } catch (error) {
      if (error instanceof NotAdmittedError) return false;
      if (!isSwallowable(error)) throw error;
      this.replicaWriteFailures++;
      return error instanceof WrongNodeError || (await this.leftTheList(name, error));
    }
  }

  /** Issue #2332: whether a replica leg to `name` that failed with `error`
   * is followed up like one answered `W`. A refresh that drops a member
   * fails the legs in flight on its connection; the member had left, so it
   * would have answered `W`. The refresh installs the new list before it
   * fails them, so such a leg always finds its member gone here. Only a
   * connection error counts (not a node's `En`), and only once the list no
   * longer names the member: a leg to a member still listed (a dead node
   * discovery has not dropped yet) is left short, as before. */
  private async leftTheList(name: string, error: unknown): Promise<boolean> {
    if (!isConnectionError(error) || wasRejectedByServer(error)) return false;
    if (this.nodeListRefresh !== null && this.nodeListIsStale()) {
      await Promise.race([this.nodeListRefresh.catch(() => {}), this.closing]);
    }
    return this.target.kind === "cluster" && !this.target.members.has(name);
  }

  private nodeListIsStale(): boolean {
    return performance.now() - this.lastNodeListFetch >= NODE_LIST_STALE_AFTER_MS;
  }

  /** A replica leg of `fan` answered `W` (issue #2308), or failed on a
   * member the list has since dropped (issue #2332). An awaited leg
   * only records it, for finishReplicaWrites once the primary has answered;
   * a detached one waits for the primary here and follows up itself, unless
   * the primary failed. A detached leg passes its own copy of the key, for
   * routing as for `send`: the caller may reuse its buffer once the call
   * has returned. */
  private async followUpRefusedLeg(
    call: WriteCall,
    fan: ReplicaFanout,
    slot: BackgroundSlot | undefined,
    key: string | Uint8Array,
    namespace: Uint8Array,
    send: (connection: Connection, admit?: Admission) => Promise<unknown>,
  ): Promise<void> {
    if (slot === undefined) {
      fan.refused = true;
      return;
    }
    if ((await this.settledUnlessClosed(fan.settled)) && fan.primaryOk) {
      await this.sendToAddedOwners(call, slot, key, namespace, fan.sent, send);
    }
  }

  /** Issue #2342: what a detached replica follow-up waits on before it
   * sends (its primary's answer, or a batch's passes), cut short by
   * close(). close() drains the detached legs before it closes any
   * connection, and closing them is what would fail a primary that has not
   * answered, so a leg left waiting would hold close() for the primary's
   * whole request timeout. Resolves to whether to go on: only if `settled`
   * resolved and close() has not started — a closing client does not
   * refresh, so the follow-up would send nothing anyway. */
  private async settledUnlessClosed(settled: Promise<void>): Promise<boolean> {
    const done = await Promise.race([settled.then(() => true), this.closing.then(() => false)]);
    return done && !this.closed;
  }

  /** Issue #2308's follow-up to the awaited replica legs of `fan`, once the
   * primary has answered: if one of them answered `W` and the primary
   * succeeded, the write goes to the owners the refreshed list adds. Not
   * run when the primary failed: the retry over the refreshed list reaches
   * those owners itself, and following up as well would send them the write
   * twice, the second copy possibly over a newer concurrent write. */
  private async finishReplicaWrites(
    call: WriteCall,
    fan: ReplicaFanout,
    key: string | Uint8Array,
    namespace: Uint8Array,
    send: (connection: Connection, admit?: Admission) => Promise<unknown>,
  ): Promise<void> {
    if (fan.refused && fan.primaryOk) await this.sendToAddedOwners(call, undefined, key, namespace, fan.sent, send);
  }

  /** Issue #2308: a replica leg answered `W` — the node no longer owns the
   * key by its own view, so the list the call routed by is stale and an
   * owner the current list has may never have been sent the write.
   * Refreshes once (forced, with the usual single flight and minimum
   * interval) and sends the write to every owner of the refreshed list not
   * in `sent`, claiming each by adding it. One round: a follow-up leg that
   * fails, `W` included, only counts in replicaWriteFailures. Nothing is
   * sent once a later call has written the key (issue #2516): with
   * fireAndForgetReplicas an added owner may already have acknowledged that
   * call, whose write this older one would overwrite. The follow-up of a
   * detached leg waits for a later call that has not been answered yet (one
   * a call awaits does not, and counts as failed), and is checked again as
   * its frame is written (`Connection.sendOnce`): a write that starts
   * after that goes out behind it on the same connection.
   * Never throws: an unexpected error is warned, like a replica leg's. */
  private async sendToAddedOwners(
    call: WriteCall,
    slot: BackgroundSlot | undefined,
    key: string | Uint8Array,
    namespace: Uint8Array,
    sent: Set<string>,
    send: (connection: Connection, admit?: Admission) => Promise<unknown>,
  ): Promise<void> {
    try {
      await this.maybeRefreshNodeList({ force: true });
      const added = this.ownerNames(key, namespace).filter((name) => !sent.has(name));
      for (const name of added) sent.add(name);
      const results = await Promise.allSettled(
        added.map((name) =>
          this.followUp(call, slot, name, namespace, [keyBytesOf(key)], async (only, admit) => {
            try {
              await send(await this.memberConnection(name), admit);
            } catch (error) {
              if (error instanceof NotAdmittedError) return only;
              if (!isSwallowable(error)) throw error;
              this.replicaWriteFailures++;
            }
            return [];
          }),
        ),
      );
      for (const result of results) {
        if (result.status === "rejected") warnFollowUp(result.reason);
      }
    } catch (error) {
      warnFollowUp(error);
    }
  }

  private async followUp(
    call: WriteCall,
    slot: BackgroundSlot | undefined,
    name: string,
    namespace: Uint8Array,
    keys: readonly Uint8Array[],
    send: (positions: number[], admit?: Admission) => Promise<number[]>,
  ): Promise<void> {
    const { order } = call;
    let remaining = keys.map((_, position) => position);
    if (order === undefined) {
      await send(remaining);
      return;
    }
    let timedOut = false;
    let timer: NodeJS.Timeout | undefined;
    const giveUp = new Promise<void>((resolve) => {
      timer = setTimeout(() => {
        timedOut = true;
        resolve();
      }, REQUEST_TIMEOUT_TUNING.timeoutMs);
    });
    try {
      for (;;) {
        const { ready, blocked, settled } = order.sortFollowUp(call, namespace, keys, remaining);
        remaining = blocked;
        if (ready.length > 0) {
          const admit = order.admits(
            call,
            name,
            namespace,
            ready.map((position) => keys[position]),
          );
          remaining = [...blocked, ...(await send(ready, admit))];
        } else if (blocked.length > 0) {
          if (slot === undefined || !this.park(slot)) {
            this.replicaWriteFailures += blocked.length;
            return;
          }
          await Promise.race([settled, this.closing, giveUp]);
        }
        if (remaining.length === 0 || this.closed) return;
        if (timedOut) {
          this.replicaWriteFailures += remaining.length;
          return;
        }
      }
    } finally {
      clearTimeout(timer);
    }
  }

  /** sendToAddedOwners for the keys of a batched set a replica refused
   * (positions into keyBytes/valueBytes): one forced refresh for all of
   * them, then each key to the owners of the refreshed list not in its
   * `sent`, grouped per added owner into `o` frames (chunked as usual),
   * since a displaced replica refuses its whole share of a batch. Every key
   * an owner does not store counts in replicaWriteFailures. A key a later
   * call has written since is left out, as in sendToAddedOwners. Never
   * throws. */
  private async sendSetKeysToAddedOwners(
    call: WriteCall,
    slot: BackgroundSlot | undefined,
    namespace: Uint8Array,
    refused: Iterable<number>,
    keyBytes: readonly Buffer[],
    valueBytes: readonly Buffer[],
    ttlSeconds: number,
    sent: Map<number, Set<string>>,
  ): Promise<void> {
    const indices = [...refused];
    if (indices.length === 0) return;
    try {
      await this.maybeRefreshNodeList({ force: true });
      const byOwner = this.claimAddedOwners(namespace, indices, keyBytes, sent);
      const results = await Promise.allSettled(
        [...byOwner].map(([name, group]) =>
          this.followUp(
            call,
            slot,
            name,
            namespace,
            group.map((index) => keyBytes[index]),
            async (positions, admit) => {
              let entries: MultiAckEntry[];
              let notAdmitted: number[] = [];
              try {
                entries = await this.multiSetChunked(
                  this.memberExchange(name),
                  namespace,
                  positions.map((position) => keyBytes[group[position]]),
                  positions.map((position) => valueBytes[group[position]]),
                  ttlSeconds,
                  { admit },
                );
              } catch (error) {
                if (!isSwallowable(error)) throw error;
                const partial = error instanceof PartialConnectionLostError;
                entries = partial ? (error.partialValues as MultiAckEntry[]) : [];
                const unanswered = positions.slice(entries.length);
                if ((partial ? error.cause : error) instanceof NotAdmittedError) notAdmitted = unanswered;
                else this.replicaWriteFailures += unanswered.length;
              }
              for (const entry of entries) if (entry.kind !== "stored") this.replicaWriteFailures++;
              return notAdmitted;
            },
          ),
        ),
      );
      for (const result of results) {
        if (result.status === "rejected") warnFollowUp(result.reason);
      }
    } catch (error) {
      warnFollowUp(error);
    }
  }

  /** sendSetKeysToAddedOwners for a batched touch: `y` frames per added
   * owner. Never throws. */
  private async sendTouchKeysToAddedOwners(
    call: WriteCall,
    slot: BackgroundSlot | undefined,
    namespace: Uint8Array,
    refused: Iterable<number>,
    keyBytes: readonly Buffer[],
    ttlSeconds: number | null,
    sent: Map<number, Set<string>>,
  ): Promise<void> {
    const indices = [...refused];
    if (indices.length === 0) return;
    try {
      await this.maybeRefreshNodeList({ force: true });
      const byOwner = this.claimAddedOwners(namespace, indices, keyBytes, sent);
      const results = await Promise.allSettled(
        [...byOwner].map(([name, group]) =>
          this.followUp(
            call,
            slot,
            name,
            namespace,
            group.map((index) => keyBytes[index]),
            async (positions, admit) => {
              const { entries, resolved, error } = await this.multiTouchChunked(
                this.memberExchange(name),
                namespace,
                positions.map((position) => keyBytes[group[position]]),
                ttlSeconds,
                false,
                { admit },
              );
              for (const entry of entries) if (entry.kind === "wrongNode") this.replicaWriteFailures++;
              const unanswered = positions.slice(resolved);
              if (error instanceof NotAdmittedError) return unanswered;
              this.replicaWriteFailures += unanswered.length;
              return [];
            },
          ),
        ),
      );
      for (const result of results) {
        if (result.status === "rejected") warnFollowUp(result.reason);
      }
    } catch (error) {
      warnFollowUp(error);
    }
  }

  /** A detached batch leg's follow-up (issue #2308): once the leg has
   * answered and the call's passes are over, the keys the owner refused
   * whose primary answered them go to the owners the refreshed list adds —
   * unless close() starts first (issue #2342). */
  private async detachedBatchFollowUp(
    leg: Promise<number[]>,
    batch: BatchFollowUp,
    followUp: (refused: number[]) => Promise<void>,
  ): Promise<void> {
    const refused = await leg;
    if (refused.length === 0) return;
    if (!(await this.settledUnlessClosed(batch.passesDone))) return;
    const keys = batch.followedUp(refused);
    if (keys.length > 0) await followUp(keys);
  }

  /** The claims of a batched follow-up (issue #2308) after its forced
   * refresh: each refused key's owners under the refreshed list that are
   * not in its `sent`, added there and grouped per owner. */
  private claimAddedOwners(
    namespace: Uint8Array,
    indices: readonly number[],
    keyBytes: readonly Buffer[],
    sent: Map<number, Set<string>>,
  ): Map<string, number[]> {
    const byOwner = new Map<string, number[]>();
    for (const index of indices) {
      for (const name of this.ownerNames(keyBytes[index], namespace)) {
        if (sent.get(index)?.has(name)) continue;
        markSent(sent, index, name);
        const group = byOwner.get(name);
        if (group) group.push(index);
        else byOwner.set(name, [index]);
      }
    }
    return byOwner;
  }

  /** Cluster INCR/DECR (issue #129) — deliberately **not**
   * `writeToOwners`'s same-op-to-every-owner pattern. `i` is sent to the
   * primary owner only; if it succeeds, the *literal result* (the new
   * value, and its TTL if any) is forwarded to the remaining owners as an
   * ordinary `set` — never replayed as `i` there. Replaying the increment
   * on a replica would let it drift from the primary (e.g. if an earlier
   * replica-leg write was dropped, or the replica separately evicted and
   * reset the key); forwarding the absolute result instead keeps every
   * replica byte-identical to the primary, the same reasoning the node's
   * own migration/decommission-handoff logic uses server-side.
   *
   * A miss or `NotNumericError` from the primary is returned/thrown
   * directly, before any replica is touched — nothing was written, so
   * there is nothing to fan out. A dead/wrong-node primary throws out to
   * `withWrongNodeRetry`, which retries this whole call once against a
   * freshly refreshed ranking — but only via its `nonIdempotent` option
   * (issue #225): a failure here always precedes ever reaching a replica
   * write, but it does *not* prove the primary's own `i` was never
   * applied — the primary can apply the increment and then die (or lose
   * the connection) before its reply reaches this client, in which case
   * replaying `i` would double-apply it. `nonIdempotent` retries this
   * call only when the primary connection was provably never written to
   * (`dialForWrite`/`ConnectionLostError.requestWasSent === false`);
   * otherwise the `ConnectionLostError` propagates to the caller instead
   * of being replayed — see its own doc comment, and README.md's "incr /
   * decr" section for the at-least-once caveat this leaves callers with.
   * Replica-leg failures are swallowed exactly like `writeToOwners`'s own
   * (stats().replicaWriteFailures, fireAndForgetReplicas-aware) — but
   * because the primary's increment already succeeded and was (at least
   * best-effort) forwarded, its result is always what's returned,
   * regardless of what happens on replicas.
   *
   * The replica `set` carries `result.raw` — the exact ASCII digit bytes
   * the primary answered with — never `String(result.value)`. `value` is
   * a `number`, which loses precision past `Number.MAX_SAFE_INTEGER`
   * (issue #224); re-encoding *that* for the replica would silently
   * diverge it from the primary's actual stored bytes once a counter grew
   * past 2^53. Returning `raw` alongside `value` (rather than deciding
   * here whether `value` is safe to hand back) lets `incrInNamespace`
   * apply that check once, after this fan-out, for both the cluster and
   * single/proxy paths. */
  private async incrOnOwners(
    call: WriteCall,
    key: string | Uint8Array,
    namespace: Uint8Array,
    delta: number,
  ): Promise<{ value: number; raw: Buffer } | null> {
    const [primaryName, ...replicaNames] = this.ownerNames(key, namespace);
    if (primaryName === undefined) {
      throw new ConnectionLostError("nanocached: no owner is reachable for this key", { requestWasSent: false });
    }

    const primaryConnection = await this.dialForWrite(() => this.memberConnection(primaryName));
    const result = await this.sendToPrimary(
      call,
      primaryName,
      () => primaryConnection.incr(key, delta, namespace),
      (answer) => answer !== null,
    );
    if (result === null || replicaNames.length === 0) {
      return result === null ? null : { value: result.value, raw: result.raw };
    }

    call.settle(true);
    const valueBytes = result.raw;
    // Issue #501: the primary echoes the entry's TTL as a u64, which
    // another SDK (Python, Rust) may have stored past 2^53 — beyond what
    // encodeSet accepts (Number.isSafeInteger). Clamp rather than fail:
    // both values are hundreds of millions of years out, so the replica's
    // entry is "never expires" either way, and a RangeError here would
    // throw out of incr() after the primary already applied the delta.
    const ttlSeconds = Math.min(result.ttlSeconds ?? 0, Number.MAX_SAFE_INTEGER);

    const detachBytes = detachedLegBytes(key);
    const fan = new ReplicaFanout([primaryName, ...replicaNames], true);
    const replicaWrite = async (name: string, slot?: BackgroundSlot): Promise<void> => {
      // Before the first `await`, as in writeToOwners.
      const legKey = slot ? detachBytes().key : key;
      const send = (connection: Connection, admit?: Admission): Promise<void> =>
        connection.set(legKey, valueBytes, ttlSeconds, namespace, admit);
      if (await this.sendReplicaLeg(call, name, send)) {
        await this.followUpRefusedLeg(call, fan, slot, legKey, namespace, send);
      }
    };

    // Fire-and-forget replica writes (same cap/fallback as writeToOwners):
    // with fireAndForgetReplicas, up to FIRE_AND_FORGET_TUNING.maxInFlight
    // replica legs run in the background instead of being waited for
    // below — past that cap, further legs fall back to the synchronous
    // path exactly as with the option off. Issue #233: kept in a separate
    // `backgroundLegs` list (the #188 pattern) rather than folded into
    // `synchronousReplicaWrites` as a resolved placeholder — unlike
    // writeToOwners there's no primary-failure branch below to drain it
    // into (the increment already committed by the time this runs), but
    // discarding the real promise there is exactly the anti-pattern #188
    // fixed, so this keeps it instead of repeating it.
    const synchronousReplicaWrites: Promise<void>[] = [];
    const backgroundLegs: Promise<void>[] = [];
    for (const name of replicaNames) {
      if (this.fireAndForgetReplicas && !this.closed && this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight) {
        const background = this.trackReplicaWrite(call, (slot) => replicaWrite(name, slot));
        backgroundLegs.push(background);
        continue;
      }
      const write = replicaWrite(name);
      // No-op catch attached synchronously, same reasoning as
      // writeToOwners: a genuine programming bug surfacing here must not
      // trip Node's unhandled-rejection detector before Promise.allSettled
      // below gets a chance to observe it.
      write.catch(() => {});
      synchronousReplicaWrites.push(write);
    }

    // Drained for close()'s tracking and so a genuine replica-leg bug
    // doesn't linger as an unhandled rejection — but the primary's
    // increment already happened, so its result is always what's
    // returned; nothing here can turn it into a failure. `backgroundLegs`
    // is deliberately not drained here (see the comment above it) — it's
    // already tracked via `this.backgroundReplicaWrites` for close().
    await Promise.allSettled(synchronousReplicaWrites);
    await this.finishReplicaWrites(call, fan, key, namespace, (connection, admit) =>
      connection.set(key, valueBytes, ttlSeconds, namespace, admit),
    );

    return { value: result.value, raw: result.raw };
  }

  /** Cluster compare-and-set (issue #141) — deliberately **not**
   * `writeToOwners`'s same-op-to-every-owner pattern, mirroring
   * `incrOnOwners` exactly: `k` is sent to the primary owner only. On a
   * condition mismatch, nothing was written, so nothing is replicated —
   * `false` is returned directly, before any replica is touched. On
   * success, the *literal new value* (and its TTL) is forwarded to the
   * remaining owners as an ordinary `set` — never replayed as `k` there.
   * A replica evaluating the same condition against its own possibly-
   * different copy could reach a different outcome than the primary just
   * did, so every replica always ends up with the exact bytes the primary
   * just stored, regardless of what its own prior copy held.
   *
   * A dead/wrong-node primary throws out to `withWrongNodeRetry`, which
   * retries this whole call once against a freshly refreshed ranking —
   * but, like `incrOnOwners`, only via its `nonIdempotent` option (issue
   * #225): a failure here does not prove the primary's own `k` was never
   * applied, and replaying a CAS/conditional write that actually
   * succeeded would evaluate its condition against the already-changed
   * value and (mis)report a mismatch. `nonIdempotent` retries this call
   * only when the primary connection was provably never written to
   * (`dialForWrite`/`ConnectionLostError.requestWasSent === false`);
   * otherwise the `ConnectionLostError` propagates to the caller instead
   * of being replayed. Replica-leg failures are swallowed exactly like
   * `incrOnOwners`'s own
   * (stats().replicaWriteFailures, fireAndForgetReplicas-aware) — the
   * primary's write already succeeded, so its result is always what's
   * returned. */
  private async casOnOwners(
    call: WriteCall,
    key: string | Uint8Array,
    namespace: Uint8Array,
    value: Buffer,
    cond: CasCondition,
    ttlSeconds: number,
    /** `value` is the caller's own buffer (uncompressed, not a string), so a
     * background replica leg sends a copy of it. */
    callerOwnsValue: boolean,
  ): Promise<boolean> {
    const [primaryName, ...replicaNames] = this.ownerNames(key, namespace);
    if (primaryName === undefined) {
      throw new ConnectionLostError("nanocached: no owner is reachable for this key", { requestWasSent: false });
    }

    const primaryConnection = await this.dialForWrite(() => this.memberConnection(primaryName));
    const stored = await this.sendToPrimary(
      call,
      primaryName,
      () => primaryConnection.cas(key, value, cond, ttlSeconds, namespace),
      (written) => written,
    );
    if (!stored || replicaNames.length === 0) {
      return stored;
    }

    call.settle(true);
    const detachBytes = detachedLegBytes(key, callerOwnsValue ? value : undefined);
    const fan = new ReplicaFanout([primaryName, ...replicaNames], true);
    const replicaWrite = async (name: string, slot?: BackgroundSlot): Promise<void> => {
      // Before the first `await`, as in writeToOwners.
      const bytes = slot ? detachBytes() : undefined;
      const send = (connection: Connection, admit?: Admission): Promise<void> =>
        connection.set(bytes?.key ?? key, bytes?.value ?? value, ttlSeconds, namespace, admit);
      if (await this.sendReplicaLeg(call, name, send)) {
        await this.followUpRefusedLeg(call, fan, slot, bytes?.key ?? key, namespace, send);
      }
    };

    // Fire-and-forget replica writes (same cap/fallback as
    // writeToOwners/incrOnOwners): with fireAndForgetReplicas, up to
    // FIRE_AND_FORGET_TUNING.maxInFlight replica legs run in the
    // background instead of being waited for below — past that cap,
    // further legs fall back to the synchronous path exactly as with the
    // option off. Issue #233: kept in a separate `backgroundLegs` list
    // (the #188 pattern) rather than folded into `synchronousReplicaWrites`
    // as a resolved placeholder — see `incrOnOwners`'s identical comment.
    const synchronousReplicaWrites: Promise<void>[] = [];
    const backgroundLegs: Promise<void>[] = [];
    for (const name of replicaNames) {
      if (this.fireAndForgetReplicas && !this.closed && this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight) {
        const background = this.trackReplicaWrite(call, (slot) => replicaWrite(name, slot));
        backgroundLegs.push(background);
        continue;
      }
      const write = replicaWrite(name);
      // No-op catch attached synchronously, same reasoning as
      // writeToOwners/incrOnOwners: a genuine programming bug surfacing
      // here must not trip Node's unhandled-rejection detector before
      // Promise.allSettled below gets a chance to observe it.
      write.catch(() => {});
      synchronousReplicaWrites.push(write);
    }

    // Drained for close()'s tracking and so a genuine replica-leg bug
    // doesn't linger as an unhandled rejection — but the primary's write
    // already happened, so its result is always what's returned; nothing
    // here can turn it into a failure. `backgroundLegs` is deliberately
    // not drained here — see `incrOnOwners`.
    await Promise.allSettled(synchronousReplicaWrites);
    await this.finishReplicaWrites(call, fan, key, namespace, (connection, admit) =>
      connection.set(key, value, ttlSeconds, namespace, admit),
    );

    return true;
  }

  /** Cluster compare-and-delete (issue #141) — the `x` counterpart to
   * `casOnOwners`, mirroring it exactly: only the primary evaluates the
   * digest; on success the deletion (not a replayed `x`) is forwarded to
   * the remaining owners as an ordinary `delete`, since a replica
   * evaluating the same digest against its own possibly-different copy
   * could reach a different outcome. Also mirrors `casOnOwners`'s
   * `withWrongNodeRetry({ nonIdempotent: true })` handling (issue #225):
   * a dead/wrong-node primary only retries when the connection was
   * provably never written to, since replaying an `x` that actually
   * deleted the key would report a mismatch instead of the true
   * success. */
  private async casDeleteOnOwners(
    call: WriteCall,
    key: string | Uint8Array,
    namespace: Uint8Array,
    token: string,
  ): Promise<boolean> {
    const [primaryName, ...replicaNames] = this.ownerNames(key, namespace);
    if (primaryName === undefined) {
      throw new ConnectionLostError("nanocached: no owner is reachable for this key", { requestWasSent: false });
    }

    const primaryConnection = await this.dialForWrite(() => this.memberConnection(primaryName));
    const deleted = await this.sendToPrimary(
      call,
      primaryName,
      () => primaryConnection.casDelete(key, token, namespace),
      (written) => written,
    );
    if (!deleted || replicaNames.length === 0) {
      return deleted;
    }

    call.settle(true);
    const detachBytes = detachedLegBytes(key);
    const fan = new ReplicaFanout([primaryName, ...replicaNames], true);
    const replicaWrite = async (name: string, slot?: BackgroundSlot): Promise<void> => {
      // Before the first `await`, as in writeToOwners.
      const legKey = slot ? detachBytes().key : key;
      const send = (connection: Connection, admit?: Admission): Promise<boolean> => connection.delete(legKey, namespace, admit);
      if (await this.sendReplicaLeg(call, name, send)) {
        await this.followUpRefusedLeg(call, fan, slot, legKey, namespace, send);
      }
    };

    // Issue #233: same `backgroundLegs`/`synchronousReplicaWrites` split
    // as `incrOnOwners`/`casOnOwners` — a fire-and-forget leg's real
    // promise is kept, not swapped for a resolved placeholder.
    const synchronousReplicaWrites: Promise<void>[] = [];
    const backgroundLegs: Promise<void>[] = [];
    for (const name of replicaNames) {
      if (this.fireAndForgetReplicas && !this.closed && this.backgroundReplicaWrites.size < FIRE_AND_FORGET_TUNING.maxInFlight) {
        const background = this.trackReplicaWrite(call, (slot) => replicaWrite(name, slot));
        backgroundLegs.push(background);
        continue;
      }
      const write = replicaWrite(name);
      write.catch(() => {});
      synchronousReplicaWrites.push(write);
    }

    await Promise.allSettled(synchronousReplicaWrites);
    await this.finishReplicaWrites(call, fan, key, namespace, (connection, admit) => connection.delete(key, namespace, admit));

    return true;
  }

  /** Shared fan-out for `clearAll()`/a namespace handle's `clear()`
   * (issue #106). Unlike get/set/delete, a clear isn't key-addressed —
   * a namespace's keys are spread across every node by HRW, so there's
   * no single owner (or owner set) to route to the way `ownerNames`
   * finds for a key.
   *
   * In cluster mode: `send` goes out to every current member
   * concurrently (clearFanoutAttempt). Success requires every member to
   * have acked; if any failed — a dead connection, a timeout, anything
   * — the node list is refreshed once, the same refresh path a `W`/dead
   * primary retry uses (withWrongNodeRetry), and the clear is retried
   * against every member of the *refreshed* list (clearFanoutAttempt
   * reads `this.target.members` fresh each call, so this falls out
   * naturally once the refresh has swapped `target` in). A member that
   * still fails after that raises the SDK's normal error type, naming
   * it — never a silent partial clear, since a caller has no way to
   * tell which entries actually survived. The operation is idempotent,
   * so a caller that gets this error can simply retry it. refreshNodeList's
   * own failures are already counted in stats().refreshFailures, so
   * nothing new needs tracking here (per issue #106: reuse an existing
   * counter that fits rather than adding one). */
  private async fanoutClear(
    namespace: Uint8Array | undefined,
    send: (connection: Connection, admit?: Admission) => Promise<void>,
  ): Promise<void> {
    if (this.closed) throw new AlreadyClosedError();
    await this.maybeRefreshNodeList();

    if (this.target.kind !== "cluster") return this.singleTargetExchange()((connection) => send(connection));

    const call = this.fireAndForgetReplicas ? this.writeOrder.beginClear(namespace) : new WriteCall();
    try {
      let failedNodes = await this.clearFanoutAttempt(call, send);
      if (failedNodes.length === 0) return;

      await this.maybeRefreshNodeList({ force: true });
      failedNodes = await this.clearFanoutAttempt(call, send);
      if (failedNodes.length === 0) return;

      throw new NanocachedError(`nanocached: clear failed on node(s): ${failedNodes.join(", ")}`);
    } finally {
      call.settle(true);
      call.release();
    }
  }

  /** One pass of the clear fan-out: `send` against every node currently
   * in the cluster's member list, concurrently — returning the names of
   * whichever ones failed (see fanoutClear). Always reads
   * `this.target.members` fresh, so a second call after a node-list
   * refresh naturally targets the refreshed list, not the one this
   * fan-out started with. */
  private async clearFanoutAttempt(
    call: WriteCall,
    send: (connection: Connection, admit?: Admission) => Promise<void>,
  ): Promise<string[]> {
    if (this.target.kind !== "cluster") return [];
    const names = [...this.target.members.keys()];
    const results = await Promise.allSettled(
      names.map((name) => this.memberConnection(name).then((connection) => send(connection, call.legTo(name)))),
    );
    return names.filter((_, index) => results[index].status === "rejected");
  }

  /** Runs `operation`; if a routed-to node answers `W` (staged node join: it
   * doesn't hold this key per its own view of cluster membership — this
   * client's routing table is stale), forces a node-list refresh and
   * retries the whole operation once against the fresh ranking. A second
   * `W` after a *fresh* refresh is unusual enough (this client, the
   * routed-to node, and discovery all disagreeing right after resyncing)
   * that retrying further would likely just mask a real problem, so that
   * error propagates. In single mode there's no discovery to refresh
   * from, so `W` propagates immediately — see `WrongNodeError`. Proxy
   * mode (issue #122) *does* have discovery to fall back on — a
   * connection-level failure there forces a `Q` re-fetch and a retry
   * against whichever proxy that lands on, the same shape as the cluster
   * case (`WrongNodeError` itself can't happen against a proxy, which
   * never answers `W`, but the shared connection-error branch still
   * applies).
   *
   * `nonIdempotent` (issue #225): incr/decr, CAS (replace/putIfAbsent)
   * and deleteIfMatches are not safe to blanket-retry the way
   * get/set/delete/clear are — if the primary actually applied the op
   * and only the reply was lost, replaying it double-applies the
   * increment, or turns a CAS/conditional delete that actually succeeded
   * into a reported mismatch. When set, a `ConnectionLostError` only
   * counts as retryable when `requestWasSent` is provably `false` (the
   * connection was already dead before this attempt's frame was ever
   * built — see `ConnectionLostError`'s own doc comment); every other
   * connection error propagates as-is instead of being retried.
   * `WrongNodeError` stays retryable regardless: a `W` response means the
   * node explicitly declined to apply the op, so nothing was written. */
  private async withWrongNodeRetry<T>(
    operation: () => Promise<T>,
    options?: { nonIdempotent?: boolean; prefersFirstLoss?: boolean },
  ): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      // An `En` is the node refusing the request itself (a command it does
      // not know, one too large or malformed), a final answer for every
      // single-key request that comes through here (issues #902, #2184):
      // a refresh and a second attempt would only send the same frame and
      // be refused the same way, as Go and Rust treat it. The requests
      // pipelined behind it fail with a never-sent ConnectionLostError
      // instead (see Connection.onData) and keep this retry.
      if (wasRejectedByServer(error)) throw error;
      // Connection-level failures retry the same way `W` does: the usual
      // cause is a node death that discovery has since noticed, so a
      // forced refresh re-ranks the key onto survivors. The retry window
      // for a dead primary is therefore bounded by discovery's liveness
      // timeout.
      const retryable =
        error instanceof WrongNodeError || (options?.nonIdempotent ? wasNeverSent(error) : isConnectionError(error));
      if (!retryable || this.target.kind === "single") throw error;
      // In proxy mode a request's own timeout is not resent: the proxy
      // accepted the frame and never answered, so a redial would stall for
      // another full window (Go, Rust, Java and .NET do not resend it
      // either). In cluster mode the retry stays, as in those SDKs: it
      // refreshes and re-resolves the owners, and a hung node may have
      // been dropped from discovery by then.
      if (this.target.kind === "proxy" && error instanceof ConnectionLostError && error.requestTimedOut) throw error;
      try {
        await this.maybeRefreshNodeList({ force: true });
        return await operation();
      } catch (retryError) {
        const isRequestOutcome = mayHaveBeenApplied(retryError) || wasRejectedByServer(retryError) || !isSwallowable(retryError);
        const yieldsToFirstLoss = wasNeverSent(retryError) || (options?.prefersFirstLoss === true && !isRequestOutcome);
        throw mayHaveBeenApplied(error) && yieldsToFirstLoss ? error : retryError;
      }
    }
  }

  /** Dials (or reuses) the connection a non-idempotent primary-only write
   * (incr/cas/casDelete) is about to send its op on — issue #225. Any
   * connection-shaped failure here (a dead primary, a proxy dial
   * refused, a member not currently connected, ...) happens strictly
   * before that op's own frame can ever be built, so it's always safe to
   * replay via `withWrongNodeRetry`'s `nonIdempotent` option — re-tagged
   * as `ConnectionLostError` with `requestWasSent: false` so that option
   * recognizes it as such regardless of what kind of error the dial
   * itself actually produced (a raw Node system error like ECONNREFUSED,
   * or a `ConnectionLostError` already). A non-connection failure (e.g.
   * `AlreadyClosedError`) is left untouched — `withWrongNodeRetry` never
   * retries those regardless of this option. */
  private async dialForWrite(dial: () => Promise<Connection>): Promise<Connection> {
    try {
      return await dial();
    } catch (error) {
      if (!isConnectionError(error)) throw error;
      if (wasNeverSent(error)) throw error;
      const message = error instanceof Error ? error.message : String(error);
      throw new ConnectionLostError(`nanocached: ${message}`, { requestWasSent: false });
    }
  }

  /** No-op in single mode. In cluster mode, re-fetches the node list from
   * discovery if it's older than NODE_LIST_STALE_AFTER_MS, or unconditionally
   * when `force` is set (see withWrongNodeRetry). In proxy mode (issue
   * #122) there's no periodic staleness check — a single proxy connection
   * doesn't drift the way cluster membership does — so this is a no-op
   * there too unless `force` is set, which only ever happens after the
   * connected proxy has already died (`withWrongNodeRetry`). Concurrent
   * callers that both need a refresh share one in-flight refresh
   * (nodeListRefresh is set synchronously, before the first await, so a
   * second caller arriving before the first refresh resolves sees it
   * already set) rather than each starting their own. A `force` call is
   * different (issue #1227): it reacts to a failure it has just seen, and
   * a refresh that was already in flight fetched its list before that
   * failure, so it may still list the dead node. The forced caller waits
   * that refresh out but is only satisfied by one that *started* after it
   * decided to refresh — one a concurrent forced caller started in the
   * meantime, or its own. All forced callers that arrived during the old
   * refresh therefore share a single follow-up refresh.
   *
   * Forced refreshes are also rate-limited (FORCED_REFRESH_MIN_INTERVAL_MS):
   * a forced caller that finds a refresh completed within that window
   * reuses its result instead of opening another discovery connection, and
   * the shared follow-up above starts only once the window has passed. */
  private async maybeRefreshNodeList(options?: { force?: boolean }): Promise<void> {
    if (this.target.kind === "single") return;
    // A closed client has nothing to refresh (issue #1674): a request that
    // was in flight when close() ran arrives here from the retry wrapper,
    // and a refresh would dial discovery and hold it for the handshake
    // deadline before the request could fail as closed. Its retry then
    // meets the closed check in ensureConnected at once.
    if (this.closed) return;
    if (this.target.kind === "proxy") {
      if (!options?.force) return;
    } else if (!options?.force && !this.nodeListIsStale()) {
      return;
    }

    // Every refresh started so far began before this point (issue #1227).
    const observed = this.refreshStarts;
    let waitedOutOlderRefresh = false;
    for (;;) {
      const inFlight = this.nodeListRefresh;
      if (inFlight !== null) {
        if (!options?.force || this.refreshStarts > observed || this.refreshWaitingForInterval) {
          await inFlight;
          return;
        }
        // Forced, and this refresh began before the failure was seen: let
        // it finish (its starter reports its own errors) and look again.
        await inFlight.catch(() => {});
        waitedOutOlderRefresh = true;
        continue;
      }
      // A refresh that started after `observed` has already completed.
      if (options?.force && this.refreshStarts > observed) return;
      break;
    }

    // Minimum interval between forced refreshes. A caller that arrived with
    // no refresh running and finds one completed within the window reuses
    // it: the node list it installed is the freshest discovery will hand out
    // at this rate. A caller that waited out an older refresh cannot (that
    // refresh began before its failure), so its follow-up starts once the
    // window has passed, and later callers share it.
    let delayMs = 0;
    if (options?.force) {
      delayMs = FORCED_REFRESH_MIN_INTERVAL_MS - (performance.now() - this.lastRefreshEnd);
      if (delayMs > 0 && !waitedOutOlderRefresh) return;
    }

    const refresh = async (): Promise<void> => {
      if (delayMs > 0) {
        this.refreshWaitingForInterval = true;
        try {
          await new Promise<void>((resolve) => setTimeout(resolve, delayMs));
        } finally {
          this.refreshWaitingForInterval = false;
        }
        // Closed while waiting: nothing was fetched, so nothing finished.
        if (this.closed) return;
      }
      this.refreshStarts++;
      try {
        await (this.target.kind === "proxy" ? this.refreshProxyTarget() : this.refreshNodeList());
      } finally {
        this.lastRefreshEnd = performance.now();
      }
    };
    this.nodeListRefresh = refresh();
    try {
      await this.nodeListRefresh;
    } finally {
      this.nodeListRefresh = null;
    }
  }

  private refreshIfStale(): void {
    if (this.nodeListRefresh !== null) return;
    this.maybeRefreshNodeList().catch(() => {
      this.refreshFailures++;
    });
  }

  private addressesFromLastAnswered(): [number, NanocachedAddress][] {
    const indexed = [...this.addresses.entries()];
    return [...indexed.slice(this.preferredAddress), ...indexed.slice(0, this.preferredAddress)];
  }

  /** Re-fetches the node list and reconciles `target`'s ring/connections
   * to match: closes connections to nodes no longer listed, opens
   * connections to newly listed ones, and leaves unchanged nodes' existing
   * connections (and any in-flight requests on them) alone.
   *
   * By design, a discovery outage should degrade only topology updates,
   * not already-established cache traffic — so failure here (discovery
   * unreachable, or a specific new node failing to connect) never throws
   * out to the get/set/delete call that triggered it. It fails silently
   * (a refresh that produced no usable node list is counted once in
   * stats().refreshFailures — see ClientStats), keeps the current target
   * as-is (skipping just the node that failed to connect, if only one
   * did), and tries again on the next stale check. */
  private async refreshNodeList(): Promise<void> {
    if (this.target.kind !== "cluster") return;
    const currentMembers = this.target.members;

    const identified = await this.fetchNodeList();
    if (identified === null) {
      this.refreshFailures++;
      this.lastNodeListFetch = performance.now();
      return;
    }

    // Deduped once, up front (issue #461) — see dedupeDiscoveredNodes.
    // Before this fix, a duplicated *newly discovered* name could still
    // reach `newNodes` twice below (both occurrences fail the `members.get`
    // check, since neither is installed yet), get dialed twice, and have
    // the second `members.set(node.name, ...)` silently overwrite (orphan)
    // the first dial's connection — never closed, invisible to close() and
    // stats(). Every use of the discovered node list for the rest of this
    // method reads from this deduped list.
    const nodes = dedupeDiscoveredNodes(identified.nodes);

    // Reconciled by name (node identity decoupled from address), not address — see `Target`.
    const nodeByName = new Map<string, DiscoveredNode>(nodes.map((node) => [node.name, node]));
    const members = new Map<string, ClusterMember>(currentMembers);

    // Closed only after the new ring is installed below (issue #1615), not
    // here: until then an operation routed to a departed node still finds
    // its member in `this.target`, and with the connection already closed it
    // would redial the node and store the new connection on a member the
    // swap then orphans, leaving it open until the server's idle timeout.
    const departed: ClusterMember[] = [];
    for (const [name, member] of currentMembers) {
      if (!nodeByName.has(name)) {
        departed.push(member);
        members.delete(name);
      }
    }

    const newNodes: DiscoveredNode[] = [];
    for (const node of nodes) {
      const existing = members.get(node.name);
      if (existing) {
        // Same name means the same node process (names are per-process
        // UUIDs), but keep the address current for lazy reconnects anyway.
        existing.address = node.address;
        continue;
      }
      newNodes.push(node);
    }

    // Dial every newly listed node concurrently, not one at a time (issue
    // #226) — sequentially here stalls every waiting get/set/delete
    // (maybeRefreshNodeList shares this one in-flight promise) for up to
    // N × connect timeout during a scale-out or a mass rejoin after a
    // partition heals, exactly the bug #67 already fixed for connect()'s
    // bootstrap dial (see the Promise.all there). Promise.allSettled, not
    // Promise.all, since one node's dial failing must not lose track of
    // the others' outcomes — every new node here is tolerated
    // individually (see the doc comment above), never fatal on its own to
    // the whole refresh.
    //
    // `async` so a malformed roster entry (splitHostPort throws) becomes
    // that one node's rejection — treated as unreachable below — rather
    // than a synchronous throw out of this `.map` that would skip
    // allSettled and orphan the dials already started for earlier nodes.
    //
    // At most MAX_CONCURRENT_DIALS at a time, though: a roster of tens of
    // thousands of new nodes must not open that many sockets at once.
    const dialResults = await allSettledBounded(newNodes, MAX_CONCURRENT_DIALS, async (node) =>
      dialMember(node.address, { ...splitHostPort(node.address), authSecret: this.authSecret, tls: this.tls, ca: this.ca }),
    );

    if (this.closed) {
      // close() ran while we were dialing (issue #10): installing any of
      // these sockets now would leak them — nothing will ever close them
      // again.
      for (const result of dialResults) {
        if (result.status === "fulfilled" && result.value.kind === "node") result.value.socket.destroy();
      }
      return;
    }

    // A genuine programming bug surfacing from one of the dials
    // (isSwallowable) still propagates, exactly as it always has — but
    // first destroy every socket this round of concurrent dials opened,
    // so aborting the whole refresh here doesn't leak sockets that a
    // sequential dial never would have opened concurrently with the one
    // that failed hard.
    const hardFailure = dialResults.find(
      (result): result is PromiseRejectedResult => result.status === "rejected" && !isSwallowable(result.reason),
    );
    if (hardFailure) {
      for (const result of dialResults) {
        if (result.status === "fulfilled" && result.value.kind === "node") result.value.socket.destroy();
      }
      throw hardFailure.reason;
    }

    for (let i = 0; i < newNodes.length; i++) {
      const node = newNodes[i];
      const result = dialResults[i];

      if (result.status === "rejected") {
        // Connecting to this new node failed. Keep it in the ring with a
        // null connection and arm its cooldown, rather than dropping it
        // (issue #67, matching openCluster and the Go/Rust/.NET SDKs): the
        // HashRing ranks by the full candidate set, so dropping a
        // just-discovered node on a transient dial failure would make this
        // client route keys near it differently from every peer that did
        // reach it until the next refresh. Kept, its keys fail over per
        // request; the next refresh still retries the dial. The failure
        // stays silent to the caller and is not a refresh failure: the
        // refresh did produce a node list.
        members.set(node.name, { address: node.address, connection: null });
        this.reconnectCooldowns.set(node.address, {
          until: performance.now() + this.reconnectCooldownMs,
          error: result.reason as Error,
        });
        continue;
      }

      const nodeIdentified = result.value;
      if (nodeIdentified.kind !== "node") {
        // Discovery returned an address that identifies as a discovery/
        // proxy, not a cache node. Treated the same as a failed dial above
        // so the ring still agrees with peers (the socket was already
        // closed by connectAndIdentify).
        members.set(node.name, { address: node.address, connection: null });
        this.reconnectCooldowns.set(node.address, {
          until: performance.now() + this.reconnectCooldownMs,
          // Connection-classified and never sent (like the dial failure
          // above), so the refresh-and-retry layer reroutes an operation
          // that meets the cached error, even a non-idempotent one.
          error: new ConnectionLostError(`nanocached: discovery returned a non-node address: ${node.address}`, {
            requestWasSent: false,
          }),
        });
        continue;
      }

      trackOpenTarget(this.url, [nodeIdentified.socket]);
      members.set(node.name, {
        address: node.address,
        connection: new Connection(nodeIdentified.socket, nodeIdentified.tagged, () => this.transientRetries++),
      });
    }

    this.target = {
      kind: "cluster",
      ring: new HashRing([...members.keys()]),
      members,
      replication: identified.replication,
    };
    this.nodeUrlList = nodes.filter((node) => members.has(node.name)).map((node) => node.address);

    // Read here, after the swap, so a connection a concurrent operation
    // redialed onto a departed member during the dials above is closed too;
    // one that finishes later finds the member gone (memberConnection) and
    // closes itself. `null` just means this member never had a live
    // connection (issue #67) — nothing to close.
    this.retiring = this.retiring.filter((connection) => !connection.isClosed());
    for (const member of departed) {
      if (member.connection === null) continue;
      member.connection.closeAfterUnrepeatableReplies();
      if (!member.connection.isClosed()) this.retiring.push(member.connection);
    }

    // A departed node's address is never reused (names/addresses are
    // per-process), so its per-address cooldown entry would otherwise linger
    // forever in a churny deployment (issue #96). Swept against the whole
    // roster on every refresh rather than only for the members removed in
    // this one: a redial still in flight when its member was removed (a
    // black-holed address takes up to the connect timeout to fail) writes its
    // cooldown after the removal's cleanup has run, and this sweep drops it
    // at the next refresh.
    const liveAddresses = new Set<string>();
    for (const member of members.values()) liveAddresses.add(member.address);
    for (const address of this.reconnectCooldowns.keys()) {
      if (!liveAddresses.has(address)) this.reconnectCooldowns.delete(address);
    }
    this.lastNodeListFetch = performance.now();
  }

  /** Walks every configured address (discovery HA) in order for a fresh node
   * list. Returns `null` — keep the last-known list — when none can
   * provide one: unreachable, still inside its startup grace (`B`), no
   * longer a discovery server, or knowing no live nodes. Fails silently;
   * see the doc comment on refreshNodeList. The caller counts the refresh
   * in stats().refreshFailures when this returns `null`. */
  private async fetchNodeList(): Promise<{ nodes: DiscoveredNode[]; replication: number } | null> {
    for (const [index, address] of this.addressesFromLastAnswered()) {
      if (this.closed) break;
      let identified;
      try {
        identified = await connectAndIdentify({
          host: address.host,
          port: address.port,
          authSecret: this.authSecret,
          signal: this.closeSignal.signal,
          tls: this.tls,
          ca: this.ca,
        });
      } catch (error) {
        // An actual programming bug (isSwallowable) still propagates.
        if (!isSwallowable(error)) throw error;
        continue;
      }

      if (identified.kind !== "cluster") {
        identified.socket.destroy();
        continue;
      }

      if (identified.nodes.length === 0) {
        // A discovery server that's up but knows no live nodes is just as
        // unusable for this refresh as one that's unreachable — count it
        // the same way, matching the initial connect() path's treatment
        // of an empty node list as a real failure (issue #47 audit item
        // 7), not a silent skip.
        continue;
      }

      this.preferredAddress = index;
      return identified;
    }

    return null;
  }

  /** SDK proxy mode's counterpart to `fetchNodeList` (issue #122): walks
   * every configured address for a fresh proxy roster via `Q` instead of
   * `L`. Same "keep the last-known list, never throw" contract —
   * unreachable, still warming up (`B`), no longer a discovery server, or
   * registering zero proxies are all just reasons to try the next
   * address; the caller counts the refresh in stats().refreshFailures
   * when this returns `null`. An actual programming bug (isSwallowable)
   * still propagates. */
  private async fetchProxyList(): Promise<DiscoveredNode[] | null> {
    for (const [index, address] of this.addressesFromLastAnswered()) {
      if (this.closed) break;
      let result;
      try {
        result = await connectAndListProxies({
          host: address.host,
          port: address.port,
          authSecret: this.authSecret,
          signal: this.closeSignal.signal,
          tls: this.tls,
          ca: this.ca,
        });
      } catch (error) {
        if (!isSwallowable(error)) throw error;
        continue;
      }

      if (result.kind !== "cluster") {
        // A configured address stopped identifying as a discovery server
        // — connect() is what hard-errors on this at bootstrap (issue
        // #122); here it's just another reason this address can't serve
        // the refresh, same as an unreachable one.
        continue;
      }

      if (result.proxies.length === 0) {
        continue;
      }

      this.preferredAddress = index;
      return result.proxies;
    }

    return null;
  }

  /** Proxy mode's reconnect-on-loss (issue #122): only ever reached via a
   * *forced* `maybeRefreshNodeList`, triggered once `proxyConnection`'s
   * own same-address redial has failed (issue #2170) or a request on the
   * connection was lost (`withWrongNodeRetry`) — so this always starts
   * from "the connected proxy was just seen failing." Re-fetches the roster
   * (`fetchProxyList`) and dials candidates in random order — the same
   * random-spread/failover shape `connectViaProxy`'s bootstrap uses —
   * until one connects, swapping it into `target`.
   *
   * Mirrors `refreshNodeList`'s failure contract: never throws to the
   * caller (an actual programming bug still propagates), and when nothing
   * reachable turns up, simply leaves `target` holding its already-dead
   * connection — the retried operation's own `proxyConnection` call then
   * redials that same (still dead) address once more and surfaces a real
   * connection error, rather than this method hanging or manufacturing a
   * misleading success. */
  private async refreshProxyTarget(): Promise<void> {
    if (this.target.kind !== "proxy") return;
    // Re-check under the refresh's single flight (issue #2171): a forced
    // refresh queued behind an earlier one (see maybeRefreshNodeList)
    // arrives after that one has already failed over. The connection is
    // live again, so there is nothing to replace, and dialing another
    // proxy would open a second connection.
    if (!this.target.connection.isClosed()) return;

    const proxies = await this.fetchProxyList();
    if (proxies === null) {
      this.refreshFailures++;
      this.lastNodeListFetch = performance.now();
      return;
    }

    // Leave out the proxy that just failed (issue #2203), as Go does: a
    // black-holed one would cost a whole connect deadline. It stays a
    // candidate only when the roster lists nothing else and it is not in
    // the reconnect cooldown of a rejected secret. Only a closed
    // connection marks `target.address` as failed: a live one means an
    // earlier failover already moved to that address.
    const failedAddress = this.target.connection.isClosed() ? this.target.address : null;
    const others = proxies.filter((proxy) => proxy.address !== failedAddress);
    const candidates = others.length > 0 ? others : proxies.filter((proxy) => !this.rejectedSecretWithinCooldown(proxy.address));

    for (const proxy of shuffled(candidates)) {
      if (this.closed) return; // close() ran while we were dialing (issue #10-style race)

      let identified;
      try {
        identified = await connectAndIdentify({
          ...splitHostPort(proxy.address),
          authSecret: this.authSecret,
          tls: this.tls,
          ca: this.ca,
        });
      } catch (error) {
        if (!isSwallowable(error)) throw error;
        continue;
      }

      if (identified.kind !== "node") {
        // A listed proxy that no longer identifies as one — skip it like
        // any other bad candidate, same as fetchProxyList's own handling
        // of a stale address.
        continue;
      }

      if (this.closed) {
        identified.socket.destroy();
        return;
      }
      // A same-proxy redial (proxyConnection) may have installed a live
      // connection while this one was dialing: keep that one, so no socket
      // is left open outside `target` (issue #2171).
      if (this.target.kind !== "proxy" || !this.target.connection.isClosed()) {
        identified.socket.destroy();
        return;
      }

      trackOpenTarget(this.url, [identified.socket]);
      this.target.connection.close(); // already closed (checked above); a no-op kept for clarity
      this.target = {
        kind: "proxy",
        connection: new Connection(identified.socket, identified.tagged, () => this.transientRetries++),
        address: proxy.address,
      };
      this.nodeUrlList = [proxy.address];
      this.lastNodeListFetch = performance.now();
      // In proxy mode `target.address` is the only address this client
      // ever dials, so reconnectCooldowns should hold at most that one
      // entry at a time — without this, every proxy this client is ever
      // swapped away from (issue #296) leaks its cooldown entry forever
      // in a churning proxy fleet, the same leak refreshNodeList already
      // prunes for departed cluster members.
      for (const address of this.reconnectCooldowns.keys()) {
        if (address !== proxy.address) this.reconnectCooldowns.delete(address);
      }
      return;
    }

    // Every candidate was unreachable — see the doc comment above.
    this.lastNodeListFetch = performance.now();
  }

  /** The "ensure connected" path (issue #1) for a single-node target: if
   * the one connection has died since it was opened — most commonly the
   * server's 60s idle timeout — reconnect to the same node first.
   * Reconnecting is lazy (nothing watches for closes in the background)
   * and shared (concurrent requests finding the same dead connection
   * await one dial, see `reconnects`). */
  private async singleConnection(): Promise<Connection> {
    if (this.target.kind !== "single") {
      throw new NanocachedError("nanocached: internal error — singleConnection on a cluster target");
    }
    if (!this.target.connection.isClosed()) return this.target.connection;

    const connection = await this.ensureConnected("", this.url);
    this.discardIfClosed(connection);
    if (this.target.kind === "single" && this.target.connection.isClosed()) {
      this.target.connection = connection;
    }
    return connection;
  }

  /** The proxy-mode "ensure connected" path (issue #122): the same shape
   * as `singleConnection` — redial first before doing anything more
   * drastic, since the proxy may have simply restarted — except the
   * address it redials is `target.address` rather than the fixed
   * `this.url`: a `refreshProxyTarget` can have swapped it to a different
   * proxy since the connection this call finds dead was opened.
   *
   * When that redial fails (or the address is still in its reconnect
   * cooldown), this fails over to another proxy right here, through a
   * forced refresh (`refreshProxyTarget`), and returns the connection it
   * installs (issue #2170). When the proxy rejected the secret, only the
   * redial itself starts a failover: the cooldown's replays of that
   * rejection wait for it and start none. */
  private async proxyConnection(): Promise<Connection> {
    if (this.target.kind !== "proxy") {
      throw new NanocachedError("nanocached: internal error — proxyConnection on a non-proxy target");
    }
    if (!this.target.connection.isClosed()) return this.target.connection;

    let connection: Connection;
    try {
      connection = await this.ensureConnected("", this.target.address);
    } catch (error) {
      if (error instanceof AuthenticationError) await this.failoverFromRejectedSecret(error);
      else if (isConnectionError(error)) await this.maybeRefreshNodeList({ force: true });
      else throw error;
      if (this.closed) throw new AlreadyClosedError();
      if (this.target.kind === "proxy" && !this.target.connection.isClosed()) return this.target.connection;
      throw error;
    }
    this.discardIfClosed(connection);
    // A failover (refreshProxyTarget) may have installed a live
    // connection while this redial was in flight: use it, and close this
    // one rather than hand out a connection nothing tracks (issue #2171).
    if (this.target.kind === "proxy" && !this.target.connection.isClosed() && this.target.connection !== connection) {
      connection.close();
      return this.target.connection;
    }
    if (this.target.kind === "proxy") this.target.connection = connection;
    return connection;
  }

  private failoverFromRejectedSecret(rejection: AuthenticationError): Promise<void> {
    let failover = this.failoversFromRejectedSecret.get(rejection);
    if (failover === undefined) {
      const refreshesBefore = this.refreshStarts;
      failover = this.maybeRefreshNodeList({ force: true }).finally(() => {
        const refreshWasSkipped = this.refreshStarts === refreshesBefore;
        if (refreshWasSkipped) this.failoversFromRejectedSecret.delete(rejection);
      });
      this.failoversFromRejectedSecret.set(rejection, failover);
    }
    return failover;
  }

  private rejectedSecretWithinCooldown(address: string): boolean {
    const cooldown = this.reconnectCooldowns.get(address);
    return cooldown !== undefined && performance.now() < cooldown.until && cooldown.error instanceof AuthenticationError;
  }

  /** Dispatches to whichever single-connection path applies —
   * `singleConnection` for a plain node target, `proxyConnection` for a
   * proxy one (issue #122) — so get/set/delete/clear's non-cluster branch
   * doesn't need its own three-way `target.kind` check at every call
   * site. Never called in cluster mode. */
  private connectionForSingleTarget(): Promise<Connection> {
    return this.target.kind === "proxy" ? this.proxyConnection() : this.singleConnection();
  }

  private memberExchange(name: string): Exchange {
    return (request) => this.memberConnection(name).then(request);
  }

  private singleTargetExchange(options?: { nonIdempotent?: boolean }): Exchange {
    return (request) =>
      this.withWrongNodeRetry(() => this.connectionForSingleTarget().then(request), { ...options, prefersFirstLoss: true });
  }

  /** The cluster-mode "ensure connected" path: the named member's
   * connection, redialing its last-known address first if the connection
   * has died (same laziness and sharing as `singleConnection`). Every
   * read and every write leg funnels through here, per owner. */
  private async memberConnection(name: string): Promise<Connection> {
    if (this.target.kind !== "cluster") {
      throw new NanocachedError("nanocached: internal error — memberConnection on a single target");
    }

    const member = this.target.members.get(name);
    if (!member) {
      // Connection-classified (issue #8): the usual cause is a refresh
      // racing this operation, which the refresh-and-retry layer heals.
      throw new ConnectionLostError(`nanocached: ${name} has no open connection`);
    }
    // `null` (issue #67: this member was listed by discovery but
    // unreachable at bootstrap, or has since died mid-life) is handled
    // exactly like a closed connection below — ensureConnected redials,
    // respecting the reconnect cooldown armed for its address.
    if (member.connection !== null && !member.connection.isClosed()) return member.connection;

    const connection = await this.ensureConnected(name, member.address);
    this.discardIfClosed(connection);

    // A node-list refresh may have swapped `target` while we dialed; adopt
    // the new connection only into a member still holding the dead (or
    // absent) one, and defer to the refresh's own connection otherwise so
    // no socket is left open but untracked.
    const current = this.target.kind === "cluster" ? this.target.members.get(name) : null;
    if (!current) {
      connection.close();
      // Connection-classified like the "no open connection" case above: the
      // request was never written, so the refresh-and-retry layer may
      // reroute it (isConnectionError recognises this; a plain
      // NanocachedError would fail even a never-sent incr/cas outright).
      throw new ConnectionLostError(`nanocached: ${name} left the cluster while reconnecting`, { requestWasSent: false });
    }
    const currentConnection = current.connection;
    if (currentConnection === null || currentConnection.isClosed()) {
      current.connection = connection;
      return connection;
    }
    if (currentConnection !== connection) connection.close();
    return currentConnection;
  }

  /** Called right after a redial resolves, before the connection is
   * installed (issue #1216). `openNodeConnection` checked `this.closed`
   * when the dial finished, but `close()` can still run in the few
   * microtasks before the caller installs the result — and `close()` only
   * closes what is installed at that moment, so installing afterwards
   * would leave a live connection nothing ever closes. Checked here
   * synchronously, with no `await` between this and the install. */
  private discardIfClosed(connection: Connection): void {
    if (!this.closed) return;
    connection.close();
    throw new AlreadyClosedError();
  }

  private async ensureConnected(slot: string, address: string): Promise<Connection> {
    // Checked before any dial (issue #1613): a request that was already
    // running when close() destroyed its connection arrives here with the
    // client closed, and openNodeConnection would only notice after the
    // dial finished, up to a connect deadline later.
    if (this.closed) throw new AlreadyClosedError();

    const inFlight = this.reconnects.get(slot);
    if (inFlight) return inFlight;

    // Per-address reconnect cooldown (see reconnectCooldowns' own doc
    // comment): an address whose dial just failed stays "down" for
    // reconnectCooldownMs, so a burst of requests routed to it — or one
    // request every keep-alive tick — fails immediately with the same
    // error the dial itself produced, instead of each paying another full
    // CONNECT_DEADLINE_MS in turn.
    const cooldown = this.reconnectCooldowns.get(address);
    if (cooldown && performance.now() < cooldown.until) {
      throw cooldown.error;
    }

    const attempt = this.openNodeConnection(address).then(
      (connection) => {
        this.reconnectCooldowns.delete(address);
        return connection;
      },
      (error: Error) => {
        this.reconnectCooldowns.set(address, { until: performance.now() + this.reconnectCooldownMs, error });
        throw error;
      },
    );
    this.reconnects.set(slot, attempt);
    try {
      return await attempt;
    } finally {
      this.reconnects.delete(slot);
    }
  }

  private async openNodeConnection(address: string): Promise<Connection> {
    const identified = await dialMember(address, {
      ...splitHostPort(address),
      authSecret: this.authSecret,
      tls: this.tls,
      ca: this.ca,
    });

    if (identified.kind !== "node") {
      // Connection-classified and never sent: the usual cause is an address
      // another kind of server now answers on, which a node-list refresh
      // fixes, so the refresh-and-retry layer must recognise it (a plain
      // NanocachedError would fail even a never-sent incr/cas outright).
      throw noLongerACacheNode(address);
    }
    if (this.closed) {
      identified.socket.destroy();
      throw new AlreadyClosedError();
    }

    trackOpenTarget(this.url, [identified.socket]);
    return new Connection(identified.socket, identified.tagged, () => this.transientRetries++);
  }

  /** See KEEPALIVE_TUNING. Each tick pings only
   * connections that are open (dead ones stay lazy, reconnected on use)
   * and that real traffic has left idle for at least half an interval. Any
   * parseable reply proves liveness and resets the server's idle timer —
   * `N` from a node without the key, or `W` from a clustered node that
   * doesn't own it (there is no dedicated ping in the wire protocol, so
   * the ping is a real `G` against KEEPALIVE_KEY, a byte sequence reserved
   * by the SDKs so it can never collide with a real application key — a
   * `G` does refresh the server's LRU recency of whatever key it names,
   * so a collision would have silently reset a real key's recency every
   * tick) — hence errors are swallowed rather than routed through the
   * wrong-node retry. */
  private startKeepAlive(intervalMs: number): void {
    const timer = setInterval(() => {
      const connections =
        // "single" and "proxy" (issue #122) are both one bare connection.
        this.target.kind !== "cluster"
          ? [this.target.connection]
          : [...this.target.members.values()]
              .map((member) => member.connection)
              // `null` (issue #67): no connection to ping — stays lazy,
              // dialed on the next request that routes there.
              .filter((connection): connection is Connection => connection !== null);

      for (const connection of connections) {
        if (connection.isClosed()) continue;
        // Issue #1894: skip only a connection used within the last half
        // interval. Skipping every one idle for less than a full interval
        // left a connection used just after a tick unpinged until almost
        // two intervals — the server's 60s idle limit — so any timer
        // drift let the server close it.
        if (connection.idleMs() < intervalMs / 2) continue;
        connection.get(KEEPALIVE_KEY).catch(() => {});
      }
    }, intervalMs);

    // A keep-alive timer must never be what keeps the process running.
    timer.unref();
    this.keepAliveTimer = timer;
  }
}

// Reserved for keep-alive pings: 0x00 followed by the ASCII bytes of
// "nanocached-keepalive" (21 bytes total) — not just a single NUL, which
// is itself a valid application key. A keep-alive `G` refreshes the
// server's LRU recency of whatever key it names (see startKeepAlive), so
// an app that happened to use key "\x00" would have had its recency
// silently reset every tick; this longer, namespaced sequence is reserved
// by the SDKs so a real application key can never collide with it.
const KEEPALIVE_KEY = Uint8Array.from([0, ...Buffer.from("nanocached-keepalive", "ascii")]);
