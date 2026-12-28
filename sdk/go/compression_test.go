package nanocached

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// Value compression: one canonical plaintext and its raw-DEFLATE
// compressed bytes (produced once via Python's zlib, level 6,
// wbits=-15), hardcoded identically into every SDK's test suite — the
// same duplicated-pinned-constant pattern the hash-ring FNV-1a/score
// vectors use. This asserts real cross-language interop: that this SDK's
// decompressor accepts bytes another language's compressor produced, not
// merely that it round-trips its own output.
const crossLanguagePlaintext = `{"user":"alice","role":"admin","tags":["a","b","c"],"note":"the quick brown fox jumps over the lazy dog the quick brown fox jumps over the lazy dog"}`

const crossLanguageDeflateHex = "958acb0d833010055b59bd3315d00ae2609bc531b1bdc41f9280d23b7609393ce9" +
	"8d662ed4cc0923947786312089e78e4b70b1615136639ca0dad76d06f38028a537e5c1f4aace3c492779475ae5435b0d" +
	"7b26393851d75e9d5f5ac4d21f2d7e37"

func TestRoundTripsAValueAtOrAboveTheThreshold(t *testing.T) {
	value := bytes.Repeat([]byte("x"), 1000)
	stored := compressValue(value, 256)
	if stored[0] != compressionMarkerDeflate {
		t.Fatalf("marker = %d, want %d", stored[0], compressionMarkerDeflate)
	}
	if len(stored) >= len(value) {
		t.Fatalf("compressed length %d >= original length %d", len(stored), len(value))
	}
	got, err := decompressValue(stored, nil)
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("decompressValue = %v, %v", got, err)
	}
}

func TestLeavesAValueBelowTheThresholdUncompressed(t *testing.T) {
	value := []byte("short")
	stored := compressValue(value, 256)
	if stored[0] != compressionMarkerRaw {
		t.Fatalf("marker = %d, want %d", stored[0], compressionMarkerRaw)
	}
	if !bytes.Equal(stored[1:], value) {
		t.Fatalf("body = %v, want %v", stored[1:], value)
	}
	got, err := decompressValue(stored, nil)
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("decompressValue = %v, %v", got, err)
	}
}

func TestIncompressibleDataPassesThroughUnbloated(t *testing.T) {
	value := make([]byte, 512)
	if _, err := rand.Read(value); err != nil {
		t.Fatal(err)
	}
	stored := compressValue(value, 256)
	if stored[0] != compressionMarkerRaw {
		t.Fatalf("marker = %d, want %d", stored[0], compressionMarkerRaw)
	}
	if !bytes.Equal(stored[1:], value) {
		t.Fatalf("body = %v, want %v", stored[1:], value)
	}
	got, err := decompressValue(stored, nil)
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("decompressValue = %v, %v", got, err)
	}
}

func TestRoundTripsAnEmptyValue(t *testing.T) {
	stored := compressValue(nil, 256)
	got, err := decompressValue(stored, nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("decompressValue = %v, %v", got, err)
	}
}

func TestDecompressesThePinnedCrossLanguageVector(t *testing.T) {
	body, err := hex.DecodeString(crossLanguageDeflateHex)
	if err != nil {
		t.Fatal(err)
	}
	compressed := append([]byte{compressionMarkerDeflate}, body...)
	got, err := decompressValue(compressed, nil)
	if err != nil || string(got) != crossLanguagePlaintext {
		t.Fatalf("decompressValue = %q, %v", got, err)
	}
}

func TestUnrecognizedMarkerByteErrors(t *testing.T) {
	if _, err := decompressValue([]byte{0x02, 1, 2, 3}, nil); !errors.Is(err, ErrDecompression) {
		t.Fatalf("err = %v, want ErrDecompression", err)
	}
}

func TestEmptyValueWithCompressEnabledErrors(t *testing.T) {
	if _, err := decompressValue(nil, nil); !errors.Is(err, ErrDecompression) {
		t.Fatalf("err = %v, want ErrDecompression", err)
	}
}

func TestCorruptDeflateMarkedValueErrors(t *testing.T) {
	if _, err := decompressValue([]byte{compressionMarkerDeflate, 0xFF, 0xFF, 0xFF, 0xFF}, nil); !errors.Is(err, ErrDecompression) {
		t.Fatalf("err = %v, want ErrDecompression", err)
	}
	// Sanity check on the message itself, not just the sentinel.
	if _, err := decompressValue([]byte{compressionMarkerDeflate, 0xFF, 0xFF, 0xFF, 0xFF}, nil); !strings.Contains(err.Error(), "failed to decompress") {
		t.Fatalf("err = %v, want a message mentioning the failure", err)
	}
}

func compressibleValue(seed, length int) []byte {
	var value bytes.Buffer
	for i := seed; value.Len() < length; i++ {
		fmt.Fprintf(&value, `{"user":%d,"role":"admin"},`, i*7919)
	}
	return value.Bytes()[:length]
}

func allocatedBytesPerCall(calls int, call func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < calls; i++ {
		call()
	}
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) / uint64(calls)
}

func TestCompressingManyValuesDoesNotAllocateACompressorForEach(t *testing.T) {
	value := compressibleValue(1, 1024)
	if got := allocatedBytesPerCall(400, func() { compressValue(value, 256) }); got > 512*1024 {
		t.Fatalf("compressing a 1 KiB value allocates %d bytes, want at most 512 KiB", got)
	}
}

func TestDecompressingManyValuesDoesNotAllocateADecompressorForEach(t *testing.T) {
	stored := compressValue(compressibleValue(1, 1024), 256)
	got := allocatedBytesPerCall(400, func() {
		if _, err := decompressValue(stored, nil); err != nil {
			t.Fatal(err)
		}
	})
	if got > 20*1024 {
		t.Fatalf("decompressing to a 1 KiB value allocates %d bytes, want at most 20 KiB", got)
	}
}

func TestAValueCompressesToTheSameBytesWhateverWasCompressedBefore(t *testing.T) {
	value := compressibleValue(1, 4096)
	want := compressValue(value, 256)
	if got, err := decompressValue(want, nil); err != nil || !bytes.Equal(got, value) {
		t.Fatalf("decompressValue = %d bytes, %v, want the %d original bytes", len(got), err, len(value))
	}
	for _, other := range [][]byte{value[:300], compressibleValue(2, 100_000), bytes.Repeat([]byte("x"), 1000)} {
		compressValue(other, 256)
		if got := compressValue(value, 256); !bytes.Equal(got, want) {
			t.Fatalf("after a %d-byte value: stored bytes differ (%d bytes, want %d)", len(other), len(got), len(want))
		}
	}
}

func TestAValueDecompressesAfterACorruptOrTruncatedOne(t *testing.T) {
	value := compressibleValue(1, 4096)
	stored := compressValue(value, 256)
	for _, broken := range [][]byte{{compressionMarkerDeflate, 0xFF, 0xFF, 0xFF, 0xFF}, stored[:len(stored)/2]} {
		if _, err := decompressValue(broken, nil); !errors.Is(err, ErrDecompression) {
			t.Fatalf("err = %v, want ErrDecompression", err)
		}
		got, err := decompressValue(stored, nil)
		if err != nil || !bytes.Equal(got, value) {
			t.Fatalf("decompressValue = %d bytes, %v, want the %d original bytes", len(got), err, len(value))
		}
	}
}

func TestConcurrentRoundTripsKeepTheirOwnValues(t *testing.T) {
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				value := compressibleValue(worker*1000+i, 300+i*40)
				got, err := decompressValue(compressValue(value, 256), nil)
				if err != nil || !bytes.Equal(got, value) {
					t.Errorf("worker %d, value %d: got %d bytes, %v", worker, i, len(got), err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func corruptAfterStoredBlocks(blocks, blockLength int) []byte {
	value := []byte{compressionMarkerDeflate}
	for i := 0; i < blocks; i++ {
		value = append(value, 0x00, byte(blockLength), byte(blockLength>>8), ^byte(blockLength), ^byte(blockLength>>8))
		value = append(value, bytes.Repeat([]byte("v"), blockLength)...)
	}
	return append(value, 0x06)
}

func corruptAfterCompressedBytes(t *testing.T, length int) []byte {
	t.Helper()
	var deflated bytes.Buffer
	writer, err := flate.NewWriter(&deflated, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(compressibleValue(7, length)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	return append(append([]byte{compressionMarkerDeflate}, deflated.Bytes()...), 0x06)
}

func TestAFailedInflationReportsEveryByteItProduced(t *testing.T) {
	for name, corrupt := range map[string][]byte{
		"stored blocks":     corruptAfterStoredBlocks(4, 25_000),
		"compressed blocks": corruptAfterCompressedBytes(t, 100_000),
	} {
		_, inflated, err := inflateValue(corrupt, nil)
		if !errors.Is(err, ErrDecompression) {
			t.Fatalf("%s: err = %v, want ErrDecompression", name, err)
		}
		if inflated != 100_000 {
			t.Errorf("%s: counted %d bytes, want the 100000 produced before the corruption", name, inflated)
		}
	}
}
