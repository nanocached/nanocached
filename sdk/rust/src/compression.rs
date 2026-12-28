//! Value compression: transparent, opt-in value compression. Values are
//! prefixed with a one-byte marker once `compress` is enabled on a
//! client — `0x00` for stored-as-is (below threshold, or compression
//! didn't shrink it), `0x01` for raw-DEFLATE-compressed (RFC 1951, no
//! zlib/gzip wrapper). Never present when `compress` is off.
//!
//! Gated behind the `compression` Cargo feature (default-on, same shape
//! as `tls` — see `Options::compress`): `resolve_compression` is the only
//! item this module exposes when the feature is disabled, so `compress(true)`
//! without it fails clearly at `connect()` time instead of silently
//! compiling to a no-op.

use crate::error::{Error, Result};

/// Resolves `Options::compress` against whether the `compression` feature
/// was compiled in — mirrors `identify::resolve_tls`'s shape exactly.
#[cfg(feature = "compression")]
pub(crate) fn resolve_compression(enabled: bool) -> Result<bool> {
    Ok(enabled)
}

#[cfg(not(feature = "compression"))]
pub(crate) fn resolve_compression(enabled: bool) -> Result<bool> {
    if enabled {
        return Err(Error::InvalidArgument(
            "nanocached: compress(true) requires the `compression` feature".to_string(),
        ));
    }
    Ok(false)
}

#[cfg(feature = "compression")]
mod deflate {
    use super::*;
    use flate2::Compression as Flate2Compression;
    use flate2::{Compress, Decompress, FlushCompress, FlushDecompress, Status};
    use std::sync::atomic::{AtomicU64, Ordering};

    const MARKER_RAW: u8 = 0x00;
    const MARKER_DEFLATE: u8 = 0x01;

    /// Bounds a DEFLATE value's expanded output. The wire cap
    /// (`MAX_VALUE_LENGTH`) bounds only the compressed bytes received;
    /// without this, a small, highly-repetitive value written by a
    /// compromised node could expand to gigabytes and exhaust client
    /// memory on a plain `get` (a decompression bomb). Far above any
    /// realistic cache value.
    const MAX_DECOMPRESSED_LENGTH: u64 = 64 * 1024 * 1024;

    /// Charges one decompressed multi-get entry of `decompressed_len`
    /// bytes against the batch's running `budget` and fails once the total
    /// passes `cap` — the cumulative bound across a whole `get_many`
    /// response, which [`super::decompress_value`]'s per-value bound cannot give
    /// (issue #410). The entry is charged before the cap is checked, so
    /// the entry that crosses it is the one reported. Lives here, next to
    /// the only error variant it can return (`Error::Decompression`
    /// exists only with the `compression` feature), so client.rs needs no
    /// cfg gating of its own.
    pub(crate) fn charge_batch_budget(
        budget: &AtomicU64,
        cap: u64,
        decompressed_len: usize,
    ) -> Result<()> {
        let charged =
            budget.fetch_add(decompressed_len as u64, Ordering::Relaxed) + decompressed_len as u64;
        if charged > cap {
            return Err(Error::Decompression(
                "nanocached: cumulative decompressed size of this get_many response exceeds \
                 the maximum — possible decompression bomb across the batch"
                    .to_string(),
            ));
        }
        Ok(())
    }

    #[derive(Default)]
    pub(crate) struct Compressor {
        state: Option<Compress>,
    }

    impl Compressor {
        fn clean_state(&mut self) -> &mut Compress {
            if let Some(used) = &mut self.state {
                used.reset();
            }
            self.state
                .get_or_insert_with(|| Compress::new(Flate2Compression::default(), false))
        }

        pub(crate) fn compress(&mut self, value: &[u8], threshold: usize) -> Vec<u8> {
            if value.len() < threshold {
                return prefixed(MARKER_RAW, value);
            }

            let mut compressed = Vec::with_capacity(value.len());
            let status = self
                .clean_state()
                .compress_vec(value, &mut compressed, FlushCompress::Finish)
                .expect("compressing an in-memory slice cannot fail");

            let shrank = status == Status::StreamEnd && compressed.len() < value.len();
            if shrank {
                prefixed(MARKER_DEFLATE, &compressed)
            } else {
                prefixed(MARKER_RAW, value)
            }
        }
    }

    #[derive(Default)]
    pub(crate) struct Decompressor {
        state: Option<Decompress>,
        inflated: u64,
    }

    impl Decompressor {
        fn clean_state(&mut self) -> &mut Decompress {
            if let Some(used) = &mut self.state {
                used.reset(false);
            }
            self.state.get_or_insert_with(|| Decompress::new(false))
        }

        pub(crate) fn inflated_by_last_decompress(&self) -> u64 {
            self.inflated
        }

        pub(crate) fn decompress(&mut self, value: &[u8]) -> Result<Vec<u8>> {
            self.inflated = 0;
            let Some((&marker, body)) = value.split_first() else {
                return Err(Error::Decompression(
                    "nanocached: compress is enabled but this value has no marker byte (it's \
                     empty) — was it written by a client with compress disabled?"
                        .to_string(),
                ));
            };

            match marker {
                MARKER_RAW => {
                    self.inflated = body.len() as u64;
                    Ok(body.to_vec())
                }
                MARKER_DEFLATE => {
                    let state = self.clean_state();
                    let inflated = inflate_bounded(state, body);
                    self.inflated = state.total_out();
                    inflated
                }
                other => Err(Error::Decompression(format!(
                    "nanocached: unrecognized compression marker byte {other} — was this value \
                     written by a client with compress disabled (value compression)?"
                ))),
            }
        }
    }

    /// Inflates a raw-DEFLATE `body` to its end, bounded by
    /// `MAX_DECOMPRESSED_LENGTH`. Drives `flate2::Decompress` directly
    /// because the `Read` adapters report `Ok` at end of input without
    /// checking that the stream reached its final block, so a truncated
    /// body would decode to a silent prefix. Anything short of
    /// `Status::StreamEnd` — including an empty body — is an error.
    fn inflate_bounded(decompress: &mut Decompress, body: &[u8]) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut chunk = [0u8; 32 * 1024];
        loop {
            let consumed_before = decompress.total_in();
            let produced_before = decompress.total_out();
            let input = &body[consumed_before as usize..];
            let status = decompress
                .decompress(input, &mut chunk, FlushDecompress::None)
                .map_err(|error| {
                    Error::Decompression(format!(
                        "nanocached: failed to decompress a value marked as compressed — did \
                         every client sharing this key enable compress (value compression)? \
                         ({error})"
                    ))
                })?;
            let produced = (decompress.total_out() - produced_before) as usize;
            out.extend_from_slice(&chunk[..produced]);
            if out.len() as u64 > MAX_DECOMPRESSED_LENGTH {
                return Err(Error::Decompression(
                    "nanocached: decompressed value exceeds the maximum size — possible \
                     decompression bomb"
                        .to_string(),
                ));
            }
            match status {
                Status::StreamEnd => return Ok(out),
                Status::Ok | Status::BufError => {
                    // No input consumed and no output produced: the body
                    // ended before the final DEFLATE block.
                    if decompress.total_in() == consumed_before && produced == 0 {
                        return Err(Error::Decompression(
                            "nanocached: compressed value is truncated — the DEFLATE stream \
                             ended before its final block"
                                .to_string(),
                        ));
                    }
                }
            }
        }
    }

    fn prefixed(marker: u8, body: &[u8]) -> Vec<u8> {
        let mut result = Vec::with_capacity(body.len() + 1);
        result.push(marker);
        result.extend_from_slice(body);
        result
    }
}

#[cfg(feature = "compression")]
pub(crate) use deflate::{charge_batch_budget, Compressor, Decompressor};

// Unreachable at runtime without the `compression` feature:
// `resolve_compression` rejects `compress(true)` at `connect()` time, so
// `Inner::compress` can only be `true` — the guard every call site checks
// before calling these — when the feature is actually compiled in. These
// stubs exist purely so client.rs's call sites don't need their own cfg
// gating (mirrors identify::resolve_tls's shape).
#[cfg(not(feature = "compression"))]
#[derive(Default)]
pub(crate) struct Compressor;

#[cfg(not(feature = "compression"))]
impl Compressor {
    pub(crate) fn compress(&mut self, _value: &[u8], _threshold: usize) -> Vec<u8> {
        unreachable!("Compressor::compress called without the `compression` feature")
    }
}

#[cfg(not(feature = "compression"))]
#[derive(Default)]
pub(crate) struct Decompressor;

#[cfg(not(feature = "compression"))]
impl Decompressor {
    pub(crate) fn decompress(&mut self, _value: &[u8]) -> Result<Vec<u8>> {
        unreachable!("Decompressor::decompress called without the `compression` feature")
    }

    pub(crate) fn inflated_by_last_decompress(&self) -> u64 {
        unreachable!(
            "Decompressor::inflated_by_last_decompress called without the `compression` feature"
        )
    }
}

#[cfg(not(feature = "compression"))]
pub(crate) fn charge_batch_budget(
    _budget: &std::sync::atomic::AtomicU64,
    _cap: u64,
    _decompressed_len: usize,
) -> Result<()> {
    unreachable!("charge_batch_budget called without the `compression` feature")
}

pub(crate) fn compress_value(value: &[u8], threshold: usize) -> Vec<u8> {
    Compressor::default().compress(value, threshold)
}

pub(crate) fn decompress_value(value: &[u8]) -> Result<Vec<u8>> {
    Decompressor::default().decompress(value)
}

#[cfg(test)]
#[cfg(feature = "compression")]
mod tests {
    use super::*;

    #[cfg(feature = "compression")]
    fn corrupt_after_stored_blocks(blocks: usize, block_length: u16) -> Vec<u8> {
        let mut value = vec![0x01];
        for _ in 0..blocks {
            value.push(0x00);
            value.extend(block_length.to_le_bytes());
            value.extend((!block_length).to_le_bytes());
            value.extend(std::iter::repeat_n(b'v', block_length as usize));
        }
        value.push(0x06);
        value
    }

    #[cfg(feature = "compression")]
    fn corrupt_after_compressed_bytes(length: usize) -> Vec<u8> {
        let plain: Vec<u8> = (0..length).map(|i| b"abcdefgh"[(i / 3) % 8]).collect();
        let mut value = Vec::with_capacity(length + 16);
        value.push(0x01);
        flate2::Compress::new(flate2::Compression::default(), false)
            .compress_vec(&plain, &mut value, flate2::FlushCompress::Sync)
            .unwrap();
        value.push(0x06);
        value
    }

    #[cfg(feature = "compression")]
    #[test]
    fn a_failed_inflation_reports_every_byte_it_produced() {
        for corrupt in [
            corrupt_after_stored_blocks(4, 25_000),
            corrupt_after_compressed_bytes(100_000),
        ] {
            let mut decompressor = Decompressor::default();
            assert!(decompressor.decompress(&corrupt).is_err());
            assert_eq!(decompressor.inflated_by_last_decompress(), 100_000);
        }
    }

    // Value compression: one canonical plaintext and its raw-DEFLATE
    // compressed bytes (produced once via Python's zlib, level 6,
    // wbits=-15), hardcoded identically into every SDK's test suite — the
    // same duplicated-pinned-constant pattern the hash-ring FNV-1a/score
    // vectors use (see hash_ring.rs). This asserts real cross-language
    // interop: that this SDK's decompressor accepts bytes another
    // language's compressor produced, not merely that it round-trips its
    // own output.
    const CROSS_LANGUAGE_PLAINTEXT: &[u8] = b"{\"user\":\"alice\",\"role\":\"admin\",\"tags\":[\"a\",\"b\",\"c\"],\"note\":\"the quick brown fox jumps over the lazy dog the quick brown fox jumps over the lazy dog\"}";
    const CROSS_LANGUAGE_DEFLATE_HEX: &str = "958acb0d833010055b59bd3315d00ae2609bc531b1bdc41f9280d23b7609393ce98d662ed4cc0923947786312089e78e4b70b1615136639ca0dad76d06f38028a537e5c1f4aace3c492779475ae5435b0d7b26393851d75e9d5f5ac4d21f2d7e37";

    fn hex_to_bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn round_trips_a_value_at_or_above_the_threshold() {
        let value = vec![b'x'; 1000];
        let stored = compress_value(&value, 256);
        assert_eq!(stored[0], 0x01);
        assert!(stored.len() < value.len());
        assert_eq!(decompress_value(&stored).unwrap(), value);
    }

    #[test]
    fn leaves_a_value_below_the_threshold_uncompressed() {
        let value = b"short".to_vec();
        let stored = compress_value(&value, 256);
        assert_eq!(stored[0], 0x00);
        assert_eq!(&stored[1..], &value[..]);
        assert_eq!(decompress_value(&stored).unwrap(), value);
    }

    #[test]
    fn incompressible_data_passes_through_unbloated() {
        // A small dependency-free xorshift64* PRNG (no extra crate
        // needed) — high enough entropy that DEFLATE cannot shrink it
        // below its own overhead, unlike a simple arithmetic sequence.
        let mut state = 0x9E3779B97F4A7C15u64;
        let mut next = || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545F4914F6CDD1D)
        };
        let value: Vec<u8> = (0..512).map(|_| next() as u8).collect();

        let stored = compress_value(&value, 256);
        assert_eq!(stored[0], 0x00);
        assert_eq!(&stored[1..], &value[..]);
        assert_eq!(decompress_value(&stored).unwrap(), value);
    }

    #[test]
    fn round_trips_an_empty_value() {
        let stored = compress_value(&[], 256);
        assert_eq!(decompress_value(&stored).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn decompresses_the_pinned_cross_language_vector() {
        let mut compressed = vec![0x01u8];
        compressed.extend(hex_to_bytes(CROSS_LANGUAGE_DEFLATE_HEX));
        assert_eq!(
            decompress_value(&compressed).unwrap(),
            CROSS_LANGUAGE_PLAINTEXT
        );
    }

    #[test]
    fn unrecognized_marker_byte_errors() {
        assert!(decompress_value(&[0x02, 1, 2, 3]).is_err());
    }

    #[test]
    fn empty_value_with_compress_enabled_errors() {
        assert!(decompress_value(&[]).is_err());
    }

    #[test]
    fn corrupt_deflate_marked_value_errors() {
        assert!(decompress_value(&[0x01, 0xFF, 0xFF, 0xFF, 0xFF]).is_err());
    }

    // A value whose compressed body was cut short must be an error, not a
    // silent prefix of the original (the `Read` adapters return Ok at end
    // of input without checking for the final block).
    #[test]
    fn truncated_deflate_body_errors() {
        // Deterministic, moderately compressible 40,000-byte value.
        let value: Vec<u8> = (0..40_000u32)
            .map(|i| b"abcdefgh"[((i * 7 + i / 13) % 8) as usize] ^ ((i / 997) as u8 & 3))
            .collect();
        let stored = compress_value(&value, 256);
        assert_eq!(stored[0], 0x01);
        assert_eq!(decompress_value(&stored).unwrap(), value);

        let body_len = stored.len() - 1;
        for cut in [1, body_len / 2, body_len - 3, body_len - 1] {
            let truncated = &stored[..1 + cut];
            assert!(
                decompress_value(truncated).is_err(),
                "a body cut to {cut} of {body_len} bytes must be an error"
            );
        }
    }

    #[test]
    fn marker_only_deflate_value_errors() {
        assert!(decompress_value(&[0x01]).is_err());
    }

    #[test]
    fn decompressed_size_over_the_cap_errors() {
        // 65 MiB of zeros compresses to ~64 KiB and must trip the bomb cap.
        let value = vec![0u8; 65 * 1024 * 1024];
        let stored = compress_value(&value, 256);
        assert_eq!(stored[0], 0x01);
        assert!(decompress_value(&stored).is_err());
    }

    fn compressible_value(seed: usize, len: usize) -> Vec<u8> {
        (seed..)
            .flat_map(|i| format!("{{\"user\":{},\"role\":\"admin\"}},", i * 7919).into_bytes())
            .take(len)
            .collect()
    }

    #[test]
    fn a_value_compresses_to_the_same_bytes_whatever_was_compressed_before() {
        let value = compressible_value(1, 4096);
        let expected = compress_value(&value, 256);
        assert_eq!(expected[0], 0x01);

        let mut compressor = Compressor::default();
        for previous in [
            compressible_value(1, 300),
            compressible_value(2, 100_000),
            vec![b'x'; 1000],
            vec![b'x'; 10],
        ] {
            compressor.compress(&previous, 256);
            assert_eq!(
                compressor.compress(&value, 256),
                expected,
                "after a {}-byte value",
                previous.len()
            );
        }
    }

    #[test]
    fn a_value_decompresses_after_a_corrupt_or_truncated_one() {
        let value = compressible_value(1, 100_000);
        let stored = compress_value(&value, 256);
        let mut decompressor = Decompressor::default();
        for broken in [&[0x01, 0xFF, 0xFF, 0xFF, 0xFF], &stored[..stored.len() / 2]] {
            assert!(matches!(
                decompressor.decompress(broken),
                Err(Error::Decompression(_))
            ));
            assert_eq!(decompressor.decompress(&stored).unwrap(), value);
        }
    }
}
