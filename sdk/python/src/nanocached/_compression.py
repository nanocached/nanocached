"""value compression: transparent, opt-in value compression. Values are
prefixed with a one-byte marker once ``compress`` is enabled on a client —
``0x00`` for stored-as-is (below threshold, or compression didn't shrink
it), ``0x01`` for raw-DEFLATE-compressed (RFC 1951, no zlib/gzip
wrapper). Never present when ``compress`` is off."""

from __future__ import annotations

import zlib

from ._errors import NanocachedError

_MARKER_RAW = 0x00
_MARKER_DEFLATE = 0x01

# Raw DEFLATE (no zlib header/checksum): wbits=-15 selects it on both the
# compress and decompress side. See value compression for why raw DEFLATE
# was chosen over a zlib/gzip wrapper.
_WBITS_RAW_DEFLATE = -15

# Bounds a DEFLATE value's expanded output. The wire cap
# (_MAX_VALUE_LENGTH) bounds only the compressed bytes received; without
# this, a small, highly-repetitive value written by a compromised node
# could expand to gigabytes and exhaust client memory on a plain get (a
# decompression bomb). Far above any realistic cache value.
_MAX_DECOMPRESSED_LENGTH = 64 * 1024 * 1024

# Bounds the CUMULATIVE decompressed size of one get_many/get_many_bytes
# response. _MAX_DECOMPRESSED_LENGTH caps a single value, but a batch (up to
# _MAX_BATCH_KEYS entries) could pair that per-value cap with the key count
# to force ~_MAX_BATCH_KEYS * 64 MiB of client allocation from one small,
# highly-compressible wire response — the per-value bomb defense amplified
# across the batch. 256 MiB leaves ample room for a legitimate large batch
# (a 640 KiB average across 400 keys) while bounding the worst case. Module
# global (not a Final) only so a test can lower it without allocating the
# real bound.
_MAX_MULTIGET_DECOMPRESSED_BYTES = 256 * 1024 * 1024

_MAX_GET_MANY_AND_TOUCH_INFLATED_BYTES = 512 * 1024 * 1024

_INFLATED_COUNT_STEP = 64 * 1024


class DecompressionError(NanocachedError):
    """Raised by get/get_bytes when a value with ``compress`` enabled
    can't be interpreted — almost always a ``compress`` mismatch between
    clients sharing this key (value compression's compatibility caveat:
    every client touching a given keyspace must agree on ``compress``),
    not a transient failure."""

    _inflated_bytes: int | None = None


def _failed_after_inflating(message: str, inflated_bytes: int) -> DecompressionError:
    failure = DecompressionError(message)
    failure._inflated_bytes = inflated_bytes
    return failure


def compress_value(value: bytes, threshold: int) -> bytes:
    """Below ``threshold``, or when compressing doesn't actually shrink
    the value (incompressible data), the marker byte alone is added and
    the value is stored unchanged. Always returns a value with the marker
    byte prefixed."""
    if len(value) < threshold:
        return bytes([_MARKER_RAW]) + value

    # zlib.compress() always emits a zlib-wrapped stream; compressobj()
    # with a negative wbits is what produces the header-less raw DEFLATE
    # form this SDK's wire format uses (see the module docstring).
    compressor = zlib.compressobj(6, zlib.DEFLATED, _WBITS_RAW_DEFLATE)
    compressed = compressor.compress(value) + compressor.flush()

    if len(compressed) < len(value):
        return bytes([_MARKER_DEFLATE]) + compressed
    return bytes([_MARKER_RAW]) + value


def inflated_before_failing(value: bytes, failure: DecompressionError) -> int:
    if failure._inflated_bytes is not None:
        return failure._inflated_bytes
    if not value or value[0] != _MARKER_DEFLATE:
        return 0
    decompressor = zlib.decompressobj(_WBITS_RAW_DEFLATE)
    pending = value[1:]
    inflated = 0
    try:
        while pending and inflated <= _MAX_DECOMPRESSED_LENGTH:
            inflated += len(decompressor.decompress(pending, _INFLATED_COUNT_STEP))
            pending = decompressor.unconsumed_tail
    except zlib.error:
        pass
    return inflated


def decompress_value(value: bytes) -> bytes:
    """The get/get_bytes counterpart to compress_value(). Only ever called
    when ``compress`` is enabled on this client — see value compression."""
    if len(value) == 0:
        raise DecompressionError(
            "nanocached: compress is enabled but this value has no marker byte "
            "(it's empty) — was it written by a client with compress disabled?"
        )

    marker, body = value[0], value[1:]

    if marker == _MARKER_RAW:
        return body

    if marker == _MARKER_DEFLATE:
        try:
            decompressor = zlib.decompressobj(_WBITS_RAW_DEFLATE)
            # max_length caps output; a non-empty unconsumed_tail (or an
            # over-cap result) means more would follow — a bomb — so we stop
            # rather than let flush() expand the rest into memory.
            out = decompressor.decompress(body, _MAX_DECOMPRESSED_LENGTH + 1)
            if decompressor.unconsumed_tail or len(out) > _MAX_DECOMPRESSED_LENGTH:
                raise _failed_after_inflating(
                    "nanocached: decompressed value exceeds the maximum size — "
                    "possible decompression bomb",
                    len(out),
                )
            out += decompressor.flush()
            # zlib stops at the end of the input and reports what it has;
            # only ``eof`` says the stream's final block was reached. A
            # value cut short (a truncated or corrupt write) used to come
            # back as its decodable prefix, silently.
            if not decompressor.eof:
                raise _failed_after_inflating(
                    "nanocached: a value marked as compressed ends before its DEFLATE stream "
                    "does (truncated or corrupt) — it was not written whole",
                    len(out),
                )
            return out
        except zlib.error as error:
            raise DecompressionError(
                "nanocached: failed to decompress a value marked as compressed — "
                f"did every client sharing this key enable compress (value compression)? ({error})"
            ) from error

    raise DecompressionError(
        f"nanocached: unrecognized compression marker byte {marker} — was this value "
        "written by a client with compress disabled (value compression)?"
    )
