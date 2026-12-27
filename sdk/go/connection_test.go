package nanocached

import (
	"bufio"
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"
)

// TestParseStrictUintRejectsAnythingButDigits is issue #462: every
// integer field the wire protocol sends (lengths, counts, tags, TTLs)
// must accept ASCII digits only — ^[0-9]+$ — rejecting a leading `+`,
// leading/trailing whitespace, `_` digit-group separators, an exponent,
// a leading `-`, and empty input, while still accepting leading zeros
// ("007") since the server's own parse_length grammar (src/command.rs)
// allows them.
func TestARequestOnAConnectionPoisonedByATimeoutIsNotSentAndNotTimedOut(t *testing.T) {
	// The closed-at-entry branch of attemptRequest reported the poison's
	// own error for a request that never reached the wire. A poison from
	// a request timeout carries errRequestTimedOut, which the retry
	// layer reads as "do not redial": a never-sent Get or Incr on a
	// connection another request had just timed out failed outright
	// instead of being redialed.
	client, server := net.Pipe()
	defer server.Close()
	conn := newConnection(client, func() {}, false, nil)
	conn.poison(timedOut(connectionLost("no response from server within 1s (request timed out)", nil)))

	_, _, _, _, err := conn.attemptRequest(func(uint32) []byte { return []byte("G 1\nk") })
	if !errors.Is(err, errRequestNotSent) {
		t.Fatalf("err = %v, want the not-sent marker", err)
	}
	if !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v, want ErrConnectionLost", err)
	}
	if errors.Is(err, errRequestTimedOut) {
		t.Fatalf("err = %v, must not carry the earlier request's timed-out marker", err)
	}
	if !strings.Contains(err.Error(), "request timed out") {
		t.Fatalf("err = %v, want the poison's cause kept as text", err)
	}
}

func TestAWriteCutShortByTheConnectionClosingIsTimedOutOnlyIfTheDeadlineClosedIt(t *testing.T) {
	for _, tc := range []struct {
		name         string
		closedBy     error
		wantTimedOut bool
	}{
		{"request deadline", timedOut(connectionLost("no response from server", nil)), true},
		{"lost connection", connectionLost("connection failed", errors.New("EOF")), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer server.Close()
			conn := newConnection(client, func() {}, false, nil)

			failed := make(chan error, 1)
			go func() {
				_, _, _, _, err := conn.attemptRequest(func(uint32) []byte { return []byte("G 1\nk") })
				failed <- err
			}()
			if _, err := server.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			conn.poison(tc.closedBy)

			err := <-failed
			if !errors.Is(err, ErrConnectionLost) || !errors.Is(err, errRequestNotSent) {
				t.Fatalf("err = %v, want ErrConnectionLost with the not-sent marker", err)
			}
			if got := errors.Is(err, errRequestTimedOut); got != tc.wantTimedOut {
				t.Fatalf("timed out = %v, want %v (err = %v)", got, tc.wantTimedOut, err)
			}
		})
	}
}

func TestParseStrictUintRejectsAnythingButDigits(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    uint64
		wantErr bool
	}{
		{"plain digit", "5", 5, false},
		{"zero", "0", 0, false},
		{"leading zeros", "007", 7, false},
		{"multi-digit", "12345", 12345, false},
		{"leading plus", "+5", 0, true},
		{"leading space", " 5", 0, true},
		{"trailing space", "5 ", 0, true},
		{"underscore digit group", "1_000", 0, true},
		{"exponent", "1e2", 0, true},
		{"leading minus", "-5", 0, true},
		{"empty", "", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseStrictUint(tt.in, 64)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseStrictUint(%q) = %d, nil, want an error", tt.in, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseStrictUint(%q) = %v, want %d, nil", tt.in, err, tt.want)
			}
			if got != tt.want {
				t.Fatalf("parseStrictUint(%q) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

// TestParseStrictIntSameGrammarAsUintAndBoundsToInt checks parseStrictInt
// shares parseStrictUint's grammar (issue #462) and additionally rejects
// a value that would overflow int, mirroring strconv.Atoi's own overflow
// contract.
func TestParseStrictIntSameGrammarAsUintAndBoundsToInt(t *testing.T) {
	for _, tt := range []struct {
		name    string
		in      string
		want    int
		wantErr bool
	}{
		{"plain digit", "5", 5, false},
		{"leading zeros", "007", 7, false},
		{"leading plus", "+5", 0, true},
		{"leading space", " 5", 0, true},
		{"trailing space", "5 ", 0, true},
		{"underscore digit group", "1_000", 0, true},
		{"exponent", "1e2", 0, true},
		{"leading minus", "-5", 0, true},
		{"empty", "", 0, true},
		{"overflows int64", "99999999999999999999", 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseStrictInt(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseStrictInt(%q) = %d, nil, want an error", tt.in, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseStrictInt(%q) = %v, want %d, nil", tt.in, err, tt.want)
			}
			if got != tt.want {
				t.Fatalf("parseStrictInt(%q) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

// TestParseStrictInt64BoundaryAtMaxInt64 confirms the existing
// range/overflow behavior at the int64 boundary is unchanged by the
// digits-only grammar check: math.MaxInt64 itself parses, one past it
// doesn't (it's a legal digit string, just out of range for int64,
// exactly like strconv.ParseInt's own contract).
func TestParseStrictInt64BoundaryAtMaxInt64(t *testing.T) {
	maxStr := strconv.FormatInt(math.MaxInt64, 10)
	got, err := parseStrictInt64(maxStr)
	if err != nil || got != math.MaxInt64 {
		t.Fatalf("parseStrictInt64(%q) = %d, %v, want %d, nil", maxStr, got, err, int64(math.MaxInt64))
	}

	overStr := "9223372036854775808" // math.MaxInt64 + 1
	if _, err := parseStrictInt64(overStr); err == nil {
		t.Fatalf("parseStrictInt64(%q) = nil error, want a range error", overStr)
	}

	// The digits-only grammar still applies at the boundary: a `+`-prefixed
	// in-range value must still be rejected, not silently accepted because
	// it happens to fit.
	if _, err := parseStrictInt64("+" + maxStr); err == nil {
		t.Fatalf("parseStrictInt64(%q) = nil error, want rejection of the leading +", "+"+maxStr)
	}
}

// TestParseCounterValueAllowsOnlyALeadingMinus is the one documented
// exception (issue #462): an `I` response's counter body allows exactly
// one optional leading `-` (never `+`), the same grammar the request's
// own <delta> field uses (appendIncrFrame) — mirroring Python's
// `_INCR_VALUE_RE = re.compile(rb"-?[0-9]{1,19}")` and .NET's
// TryParseWireCounter/ParseTag split.
func TestParseCounterValueAllowsOnlyALeadingMinus(t *testing.T) {
	for _, tt := range []struct {
		name    string
		in      string
		want    int64
		wantErr bool
	}{
		{"plain digit", "5", 5, false},
		{"leading zeros", "007", 7, false},
		{"leading minus", "-5", -5, false},
		{"negative with leading zeros", "-007", -7, false},
		{"leading plus", "+5", 0, true},
		{"leading space", " 5", 0, true},
		{"trailing space", "5 ", 0, true},
		{"underscore digit group", "1_000", 0, true},
		{"exponent", "1e2", 0, true},
		{"empty", "", 0, true},
		{"double minus", "--5", 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseCounterValue(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseCounterValue(%q) = %d, nil, want an error", tt.in, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseCounterValue(%q) = %v, want %d, nil", tt.in, err, tt.want)
			}
			if got != tt.want {
				t.Fatalf("parseCounterValue(%q) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

// TestParseTagRejectsLeadingPlus is issue #462's site-specific check for
// parseTag (connection.go), on top of the shared-helper table above:
// echoed response tags must reject a `+`-prefixed value and surface
// ErrProtocol, exactly like any other malformed header field.
func TestParseTagRejectsLeadingPlus(t *testing.T) {
	if _, err := parseTag("+5"); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseTag(%q) = %v, want ErrProtocol", "+5", err)
	}
	tag, err := parseTag("5")
	if err != nil || tag != 5 {
		t.Fatalf("parseTag(%q) = %d, %v, want 5, nil", "5", tag, err)
	}
}

// TestResponseHeadersSplitOnSingleSpacesOnly is issue #1849: the V, I and M
// header fields are split on single spaces like the Python and TypeScript
// SDKs, so a doubled space, a tab, a trailing space or a trailing "\r" is a
// protocol error instead of being tolerated the way strings.Fields did.
func TestResponseHeadersSplitOnSingleSpacesOnly(t *testing.T) {
	tests := []struct {
		name   string
		tagged bool
		reply  string
		wantOK bool
	}{
		{"V canonical", false, "V 5\nhello", true},
		{"V doubled space", false, "V  5\nhello", false},
		{"V tab", false, "V\t5\nhello", false},
		{"V trailing space", false, "V 5 \nhello", false},
		{"V trailing CR", false, "V 5\r\nhello", false},
		{"V tagged canonical", true, "V 5 7\nhello", true},
		{"V tagged doubled space", true, "V 5  7\nhello", false},
		{"I canonical", false, "I 5\nhello", true},
		{"I doubled space", false, "I  5\nhello", false},
		{"I trailing CR", false, "I 5\r\nhello", false},
		{"M canonical", false, "M 2 5 -\nhello", true},
		{"M doubled space", false, "M 2 5  -\nhello", false},
		{"M tab", false, "M 2 5\t-\nhello", false},
		{"M trailing CR", false, "M 2 5 -\r\nhello", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer server.Close()
			defer client.Close()
			// Built by hand: newConnection would start a readLoop that
			// consumes the reply before readOneResponse could.
			conn := &connection{conn: client, reader: bufio.NewReader(client), tagged: tt.tagged}
			go func() { _, _ = server.Write([]byte(tt.reply)) }()
			_, _, _, _, _, err := conn.readOneResponse()
			if tt.wantOK && err != nil {
				t.Fatalf("readOneResponse(%q) = %v, want success", tt.reply, err)
			}
			if !tt.wantOK && !errors.Is(err, ErrProtocol) {
				t.Fatalf("readOneResponse(%q) = %v, want ErrProtocol", tt.reply, err)
			}
		})
	}
}
