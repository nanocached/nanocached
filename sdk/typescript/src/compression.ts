import { deflateRawSync, inflateRawSync } from "node:zlib";
import { NanocachedError } from "./errors.js";

// Value compression: the one-byte marker every value carries once
// `compress` is enabled on this client — 0x00 for "stored as-is" (below
// threshold, or compressing didn't actually shrink it), 0x01 for
// "raw-DEFLATE-compressed" (RFC 1951, no zlib/gzip wrapper). Never
// present when `compress` is off.
const MARKER_RAW = 0x00;
const MARKER_DEFLATE = 0x01;

// Bounds a DEFLATE value's expanded output. The wire cap (MAX_VALUE_LENGTH)
// bounds only the compressed bytes received; without this, a small,
// highly-repetitive value written by a compromised node could expand to
// gigabytes and exhaust client memory on a plain get (a decompression
// bomb). Far above any realistic cache value.
const MAX_DECOMPRESSED_LENGTH = 64 * 1024 * 1024;

// Bounds the CUMULATIVE decompressed size of one getMany/getManyBytes
// response. MAX_DECOMPRESSED_LENGTH caps a single value, but a batch (up to
// MAX_BATCH_KEYS entries) could pair that per-value cap with the key count
// to force ~MAX_BATCH_KEYS * 64 MiB of client allocation from one small,
// highly-compressible wire response — the per-value bomb defense amplified
// across the batch. 256 MiB leaves ample room for a legitimate large batch
// (a 640 KiB average across 400 keys) while bounding the worst case. A
// mutable binding (with the test-only setter below) only so a test can
// lower it without allocating the real bound.
export let maxMultiGetDecompressedBytes = 256 * 1024 * 1024;

/** Test-only: lower {@link maxMultiGetDecompressedBytes} so the cumulative
 * multi-get budget can be exercised without allocating 256 MiB. */
export function setMaxMultiGetDecompressedBytesForTest(bytes: number): void {
  maxMultiGetDecompressedBytes = bytes;
}

export let maxGetManyAndTouchInflatedBytes = 512 * 1024 * 1024;

export function setMaxGetManyAndTouchInflatedBytesForTest(bytes: number): void {
  maxGetManyAndTouchInflatedBytes = bytes;
}

/** Thrown by get/getBytes when a value with `compress` enabled can't be
 * interpreted — almost always a `compress` mismatch between clients
 * sharing this key (see value compression's compatibility caveat: every
 * client touching a given keyspace must agree on `compress`), not a
 * transient failure. */
export class DecompressionError extends NanocachedError {
  constructor(message: string) {
    super(message);
    this.name = "DecompressionError";
  }
}

/** value compression: below `threshold`, or when compressing doesn't
 * actually shrink the value (incompressible data — already-compressed
 * media, random bytes), the marker byte alone is added and the value is
 * stored unchanged. Always returns a value with the marker byte prefixed,
 * since a mix of marked and unmarked values under the same `compress`
 * setting would make `decompressValue` ambiguous. */
export function compressValue(value: Buffer, threshold: number): Buffer {
  if (value.length < threshold) {
    return Buffer.concat([Buffer.from([MARKER_RAW]), value]);
  }

  const compressed = deflateRawSync(value);
  if (compressed.length < value.length) {
    return Buffer.concat([Buffer.from([MARKER_DEFLATE]), compressed]);
  }

  return Buffer.concat([Buffer.from([MARKER_RAW]), value]);
}

const MAX_DEFLATE_RATIO = 1032;

const EARLY_REJECTION_LENGTH = 16 * 1024 - 1;

export function inflatedBeforeFailing(value: Buffer): number {
  if (value[0] !== MARKER_DEFLATE) return 0;
  const body = value.subarray(1);
  const atMost = Math.min(MAX_DECOMPRESSED_LENGTH, body.length * MAX_DEFLATE_RATIO);
  if (atMost <= EARLY_REJECTION_LENGTH) return atMost;
  try {
    inflateRawSync(body, { maxOutputLength: EARLY_REJECTION_LENGTH });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ERR_BUFFER_TOO_LARGE") return EARLY_REJECTION_LENGTH;
  }
  return atMost;
}

/** The `get`/`getBytes` counterpart to `compressValue`. Only ever called
 * when `compress` is enabled on this client — see value compression. */
export function decompressValue(value: Buffer): Buffer {
  if (value.length === 0) {
    throw new DecompressionError(
      "nanocached: compress is enabled but this value has no marker byte (it's empty) — " +
        "was it written by a client with compress disabled?",
    );
  }

  const marker = value[0];
  const body = value.subarray(1);

  // No copy needed here: by the time `value` reaches this function it's
  // already a standalone Buffer — protocol.ts's tryParseResponse builds it
  // with `Buffer.from(buf.subarray(...))`, which copies out of the
  // connection's shared, reused read buffer at parse time. `body` is a
  // view onto that already-independent memory, not onto anything the
  // connection can later overwrite, so returning the view directly is
  // safe (audit finding, redundant copy on the uncompressed path).
  if (marker === MARKER_RAW) return body;

  if (marker === MARKER_DEFLATE) {
    try {
      // maxOutputLength makes zlib throw rather than allocate past the cap.
      return inflateRawSync(body, { maxOutputLength: MAX_DECOMPRESSED_LENGTH });
    } catch (error) {
      throw new DecompressionError(
        `nanocached: failed to decompress a value marked as compressed — did every client ` +
          `sharing this key enable compress (value compression)? (${(error as Error).message})`,
      );
    }
  }

  throw new DecompressionError(
    `nanocached: unrecognized compression marker byte ${marker} — was this value written by a ` +
      "client with compress disabled (value compression)?",
  );
}
