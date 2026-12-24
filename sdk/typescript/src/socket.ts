import { connect as netConnect, type Socket } from "node:net";
import { addAbortSignal } from "node:stream";
import { connect as tlsConnect, type TLSSocket } from "node:tls";
import { ConnectionLostError } from "./connection.js";

/** Default bound on dial (and TLS handshake), matching the Go and Java
 * SDKs. Without it, a node whose IP has been reclaimed (a stopped
 * container, a dead cloud instance) blackholes the TCP connect and a
 * caller hangs for the kernel's own timeout — minutes — instead of
 * failing over. */
export const CONNECT_DEADLINE_MS = 5_000;

export interface ConnectSocketOptions {
  host: string;
  port: number;
  /** Connect over TLS instead of plaintext. Plain `boolean` so a single
   * config value (e.g. an env var) can toggle this across environments. */
  tls?: boolean;
  /** PEM-encoded trusted root certificate(s), already read from disk by
   * the caller (see `NanocachedClientOptions.ca`) — this *replaces* Node's
   * default (publicly-trusted) CA store rather than adding to it, matching
   * how Node's own `tls.connect` treats an explicit `ca`. Only meaningful
   * when `tls` is true; ignored otherwise. Leave unset to verify against
   * Node's default, publicly-trusted CA store — the normal case whenever
   * the server's certificate is issued by a trusted CA. */
  ca?: Buffer;
  /** Bound on the dial (and TLS handshake); defaults to
   * `CONNECT_DEADLINE_MS`. Exposed for tests. */
  connectDeadlineMs?: number;
  /** Destroys the socket when aborted, at any point of its life. */
  signal?: AbortSignal;
}

function ignoreSocketError(): void {}

/** Opens a plain TCP or TLS connection and resolves once it's usable
 * (connected, or connected *and* the TLS handshake has completed). */
export async function connectSocket(options: ConnectSocketOptions): Promise<Socket | TLSSocket> {
  return new Promise((resolve, reject) => {
    // The socket is created before the dial timer is armed. `net.connect`
    // and `tls.connect` throw synchronously for an invalid port (NaN, a
    // fraction, above 65535) or host; that throw rejects this promise
    // through the executor, and a timer armed earlier would stay armed
    // and, on firing, touch a `socket` binding that was never
    // initialised — a ReferenceError thrown from a timer callback, which
    // is an uncaught exception that ends the process five seconds after
    // `connect()` had already rejected (issue #1163).
    let socket: Socket | TLSSocket;
    try {
      socket = options.tls
        ? tlsConnect({
            host: options.host,
            port: options.port,
            ...(options.ca !== undefined ? { ca: options.ca } : {}),
          })
        : netConnect({ host: options.host, port: options.port });
    } catch (error) {
      reject(error);
      return;
    }

    const deadline = options.connectDeadlineMs ?? CONNECT_DEADLINE_MS;
    const timer = setTimeout(() => {
      socket.destroy();
      reject(
        new ConnectionLostError(`nanocached: connecting to ${options.host}:${options.port} timed out after ${deadline}ms`, {
          requestWasSent: false,
        }),
      );
    }, deadline);
    // A dial that fails — refused, unresolvable, reset, a TLS handshake
    // that does not complete — is this SDK's own `ConnectionLostError`,
    // with the Node system error as `cause` and `requestWasSent: false`
    // (nothing was ever written), the same shape as the deadline above
    // and the same family the other SDKs raise; `error instanceof
    // NanocachedError` catches it, and the OS message stays in the text.
    const onError = (error: Error) => {
      clearTimeout(timer);
      reject(
        new ConnectionLostError(`nanocached: could not connect to ${options.host}:${options.port}: ${error.message}`, {
          requestWasSent: false,
          cause: error,
        }),
      );
    };

    // Disable Nagle's algorithm (issue #301): every other SDK, the
    // server, the proxy, and discovery all disable it explicitly — left
    // on, small request/response frames (the common case for this
    // protocol) can sit buffered for up to Nagle's own delay before
    // going out, adding latency this client has no way to work around.
    // `TLSSocket.setNoDelay` forwards to the underlying plaintext
    // socket, so this applies on both paths regardless of `tls`.
    socket.setNoDelay(true);

    socket.once("error", onError);
    if (options.signal !== undefined) addAbortSignal(options.signal, socket);
    socket.once(options.tls ? "secureConnect" : "connect", () => {
      clearTimeout(timer);
      socket.removeListener("error", onError);
      // Swapped for a no-op rather than just removed: a socket handed
      // back here can sit with no owner (identified, but waiting on
      // sibling dials in the same bootstrap/refresh round, up to the dial
      // deadline) before `Connection` attaches its own `error` handler,
      // and an `error` event with no listener is an uncaught exception
      // that takes the process down. The leftover listener is harmless
      // once an owner exists — it only keeps Node from treating an
      // unobserved RST as fatal; `Connection` still sees the event.
      socket.on("error", ignoreSocketError);
      resolve(socket);
    });
  });
}
