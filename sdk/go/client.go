// Package nanocached is the Go client SDK for nanocached, a tiny
// distributed cache with client-side replication.
//
// A Config's Addresses may name either a single nanocached-node or
// discovery server(s) fronting a cluster — Connect finds out from the
// server's own handshake response (the server type in the auth response), so calling code
// is identical either way.
//
// Cluster mode implements client-side replication client-side replication: writes fan
// out to each key's top-R owners (the primary's result decides; a dead
// replica never fails a write), reads ask the primary and fall over to
// the next owner only when the holder is unreachable. Dead connections
// are redialed lazily on use (with one transparent retry when that is safe —
// a socket only learns of a peer FIN on I/O; Incr, Decr and the
// compare-and-set calls are replayed only when provably not sent), and a
// keep-alive that is always on holds connections open across the server's
// 60s idle timeout.
//
// The Client is safe for concurrent use. Requests are pipelined per
// connection (request pipelining): concurrent callers on the same
// connection each pay only their own network latency, not everyone
// else's ahead of them.
//
// Client.Namespace(ns) returns a lightweight *Namespace handle scoping
// Get/Set/Delete to ns — the same key name in different namespaces (or
// in a namespace versus no namespace at all) names independent entries
// (issue #105: first-class namespaces). The namespace-less methods on
// Client remain the default and are unaffected; namespace("") is
// equivalent to using Client directly.
//
// Config.ViaProxy (issue #122) connects through a nanocached-proxy
// fronting the cluster instead of joining the ring directly: Addresses
// still names discovery server(s), but Connect fetches the registered
// proxy roster and picks one at random rather than fetching the node
// roster and building a ring, and the client then runs in its ordinary
// single-connection mode for its whole lifetime — see Config.ViaProxy's
// own doc comment for the full connect/reconnect/caveats story.
package nanocached

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// nodeListStaleAfter is how long the node list may go without a re-fetch
// from discovery before Get/Set/Delete refreshes it first (checked lazily
// on use).
const nodeListStaleAfter = 30 * time.Second

// forcedRefreshMinInterval is the minimum time between two forced node-list
// refreshes. While discovery still lists a dead node (its liveness window),
// every operation whose primary is that node fails and forces a refresh
// that installs the same list; without a floor, a sequential caller opens
// one discovery connection per failed operation. A forced caller that finds
// a refresh completed within this window reuses its result, and callers that
// waited behind an older refresh share one follow-up that starts once the
// window has passed.
const forcedRefreshMinInterval = 200 * time.Millisecond

// keepaliveKey is reserved by the SDKs precisely so a real application
// key can never collide with it: a leading 0x00 already keeps it out of
// any UTF-8 key space, and "nanocached-keepalive" makes an accidental
// binary-key collision vanishingly unlikely too. Collision would matter
// because a G does refresh the server-side LRU recency of whatever key
// it names — colliding with a real key would silently keep that key
// artificially "hot" on every keep-alive tick.
var keepaliveKey = []byte("\x00nanocached-keepalive")

// Address is a "host:port" connect target: a single nanocached-node, or
// one discovery replica (discovery HA) fronting a cluster.
type Address struct {
	Host string
	Port int
}

func (a Address) String() string {
	return net.JoinHostPort(a.Host, strconv.Itoa(a.Port))
}

// Config configures Connect.
type Config struct {
	// Addresses lists connect targets, tried in order — one entry for a
	// single node, or every discovery replica (discovery HA) for a cluster.
	Addresses []Address
	// AuthSecret matches NANOCACHED_AUTH_SECRET on the server; empty
	// means no authentication configured.
	AuthSecret string
	// TLS connects every socket over TLS when true (plaintext otherwise).
	TLS bool
	// CA names a PEM file of trusted root certificate(s), replacing the
	// platform/system trust store. Only meaningful when TLS is true; a
	// set CA with TLS false is rejected by Connect (issue #488).
	CA string
	// Compress transparently DEFLATE-compresses values at or above
	// CompressionThreshold on Set/SetBytes and decompresses them on
	// Get/GetBytes (value compression). Off by default. Every client that
	// reads or writes a given set of keys must agree on Compress — it is
	// a per-keyspace format decision, not a per-client preference.
	Compress bool
	// CompressionThreshold is the byte length at or above which Compress
	// actually compresses a value; below it (or when compressing doesn't
	// shrink the value) the value is stored as-is behind the marker
	// byte, to avoid bloating small values with compression overhead.
	// Zero means the default (256 bytes); use 1 to compress every
	// non-empty value. Only meaningful when
	// Compress is true. Negative is rejected by Connect.
	CompressionThreshold int
	// FireAndForgetReplicas lets Set/SetBytes/Delete return as soon as
	// the primary owner acks, letting replica legs finish in the
	// background instead of waiting for them too (fire-and-forget replica writes).
	// Off by default. Unlike Compress, this is a pure latency/durability
	// trade for this client's own writes — it carries no wire format and
	// needs no agreement with other clients.
	FireAndForgetReplicas bool
	// ReadRepair probes the remaining owners on a clean primary miss and
	// repairs the gap in the background if one still holds the value
	// (read repair). Off by default. Costs extra reads only on the
	// misses it actually applies to. Before writing, the repair waits
	// about one round trip (5 to 50 ms) and checks that the primary still misses
	// and the replica still holds the same bytes, so a delete racing the
	// read is not written back in the common case.
	ReadRepair bool
	// ReadHedgeAfter routes a Get/GetBytes around a slow — not dead —
	// owner (hedged reads): if the primary hasn't answered within this
	// long, the same read is also sent to the next owner (and so on, one
	// more owner per interval, until every owner is in flight); the first
	// answer decides, except that a miss is only final coming from the
	// primary — a replica's miss is provisional (it may simply lack the
	// copy), so hedging can never turn a hit into a miss. Zero (the
	// default) disables hedging: the read then bounds on whichever owner
	// it happens to touch, exactly as before this option existed. Only
	// meaningful once a ring is known and the key has at least two owners
	// (Replication() >= 2); a single-node client, or a key with only one
	// owner, is unaffected either way. Negative, or more than 365 days
	// (maxReadHedgeAfter), is rejected by Connect.
	// Losing legs are never cancelled — cancelling mid-write would poison
	// a shared connection (see connection.request) — they run to
	// completion detached, tracked so Close() waits for them exactly like
	// a fire-and-forget replica write.
	ReadHedgeAfter time.Duration
	// ReconnectCooldown is how long, after a reconnect dial to an address
	// fails, that address is treated as still down — a request routed to
	// it during this window fails immediately with the original dial
	// error instead of paying another full 5-second connect deadline
	// redialing an address that just proved unreachable. Zero means
	// the default (1s) — the zero value of Config can't
	// distinguish "not specified" from "explicitly zero", so zero has to
	// mean "default". Keep it well under nodeListStaleAfter (30s) so a
	// node that genuinely recovers isn't shut out for long. A negative
	// value disables the cooldown entirely — every request that finds a
	// dead connection pays its own full dial attempt. This mirrors the
	// Rust SDK's Options::reconnect_cooldown (where Duration::ZERO also
	// means "default") and its Options::disable_reconnect_cooldown()
	// (the equivalent of a negative value here).
	ReconnectCooldown time.Duration
	// ViaProxy connects through a nanocached-proxy fronting the cluster
	// instead of joining the ring directly (issue #122). Only meaningful
	// when Addresses names discovery server(s): Connect fetches the
	// registered proxy roster (`Q`, discovery's ListProxies command)
	// instead of the node roster (`L`), and connects to one proxy chosen
	// at random — spreading a fleet of clients across the proxy fleet —
	// failing over through the rest, still in random order, if the first
	// choice can't be reached. Pointing ViaProxy at a plain node address
	// (the SDK's identify handshake tells the two apart) fails Connect
	// with a clear error, since there is no roster to fetch from a node.
	// A proxy answers the identify handshake exactly like a single node
	// that owns every key, so from then on the client runs in its
	// ordinary single-connection mode: no ring, no per-node connections,
	// and — since a single connection has no replicas to hedge to — a
	// configured ReadHedgeAfter is rejected by Connect (issue #488; every
	// other option — Compress, FireAndForgetReplicas, ReadRepair,
	// namespaces, clear/clear-all, keep-alive — is unaffected). Losing the proxy connection first
	// retries the same proxy (it may simply have restarted); only if
	// that also fails does the client re-fetch the roster and pick
	// another at random. Off by default.
	ViaProxy bool
}

// String implements fmt.Stringer, redacting AuthSecret so a Config never
// leaks its shared secret through logging, error messages, or %v/%s
// formatting (issue #47 audit item G3) — a Config is otherwise a
// tempting thing to log wholesale for debugging.
func (c Config) String() string {
	secret := "unset"
	if c.AuthSecret != "" {
		secret = "REDACTED"
	}
	return fmt.Sprintf(
		"Config{Addresses:%v AuthSecret:%s TLS:%v CA:%q Compress:%v CompressionThreshold:%d "+
			"FireAndForgetReplicas:%v ReadRepair:%v ReadHedgeAfter:%v ReconnectCooldown:%v ViaProxy:%v}",
		c.Addresses, secret, c.TLS, c.CA, c.Compress, c.CompressionThreshold,
		c.FireAndForgetReplicas, c.ReadRepair, c.ReadHedgeAfter, c.ReconnectCooldown, c.ViaProxy)
}

// GoString implements fmt.GoStringer, returning what String returns.
func (c Config) GoString() string {
	return c.String()
}

// MarshalJSON implements json.Marshaler, replacing a set AuthSecret with
// "REDACTED", as String does. This also covers a Config logged through
// slog.JSONHandler. Reading a Config from JSON is unaffected.
func (c Config) MarshalJSON() ([]byte, error) {
	return json.Marshal(c.secretRedacted())
}

// Format implements fmt.Formatter so that no verb shows AuthSecret. %v, %s,
// %q, %x and %X format what String returns; every other verb formats the
// fields one by one, as fmt does for a struct, with a set AuthSecret
// replaced by "REDACTED".
func (c Config) Format(state fmt.State, verb rune) {
	var formatted any = c.secretRedacted()
	switch verb {
	case 'v':
		verb, formatted = 's', c.String()
	case 's', 'q', 'x', 'X':
		formatted = c.String()
	}
	fmt.Fprintf(state, fmt.FormatString(state, verb), formatted)
}

type configFields Config

func (c Config) secretRedacted() configFields {
	if c.AuthSecret != "" {
		c.AuthSecret = "REDACTED"
	}
	return configFields(c)
}

// defaultCompressionThreshold is the CompressionThreshold used when
// Config.CompressionThreshold is left at zero.
const defaultCompressionThreshold = 256

// defaultReconnectCooldown is the ReconnectCooldown used when
// Config.ReconnectCooldown is left at zero.
const defaultReconnectCooldown = time.Second

// maxRequestBytes bounds namespace+key+value size before any network
// I/O. The server's own request cap (src/server.rs's MAX_REQUEST_SIZE)
// is 1 MiB for the *entire* frame — header line plus namespace plus key
// plus value; a request over that limit is rejected by simply closing
// the connection without a response, which poisons whatever else is
// pipelined behind it on that same connection. This reserves 256 bytes
// of headroom for the header itself (marker byte, decimal lengths, an
// optional TTL, echoed response tags's tag field, spaces, the trailing
// newline — always comfortably under this even for the largest fields),
// so a namespace+key+value that clears maxRequestBytes is guaranteed to
// fit under the server's own cap (issue #47 audit item G1; issue #105
// namespaces; issue #228 folded namespace length into this bound
// alongside key and value, matching client.py's _check_key/
// _check_key_and_value, client.rs's validate_key/validate_key_and_value,
// and NanocachedClient.java's validateKey/validateKeyAndValue). Also the
// per-sub-frame byte budget multiGetChunked/multiSetChunked enforce
// (issue #222): validateKey/validateKeyAndValue only bound one
// namespace+key(+value) at a time, never the sum across a whole `m`/`o`
// batch, so a batch of individually valid pairs could otherwise add up
// to a multi-megabyte sub-frame that the server can only reject by
// closing the connection outright (see maxBatchKeys).
const maxRequestBytes = 1024*1024 - 256

// maxBatchKeys bounds how many keys GetMany/GetManyBytes/SetMany/
// SetManyBytes send in one `m`/`o` sub-frame before splitting into more
// than one (batch chunking, issues #128/#150/#151) — purely a
// client-side concern, invisible to callers: a call with more keys than
// this simply becomes more than one sub-frame per owner, transparently
// reassembled. Derived from connection.go's maxHeaderLineLength (4 KiB):
// an `M` response's roster carries one token per key, at worst a decimal
// byte length up to maxValueLength's own digit count plus its
// separating space (len("2097152")+1 = 8 bytes). 400*8 = 3200 bytes
// leaves comfortable headroom under 4 KiB even with a trailing tag
// field, well before this constant would ever need revisiting. A chunk
// can still end before reaching this key count: multiGetChunked/
// multiSetChunked also cut a sub-frame short as soon as the next entry
// would push its cumulative wire size past maxRequestBytes (issue #222)
// — large keys/values hit that bound long before 400 keys would.
const maxBatchKeys = 400

// maxNamespaceKeyProduct is the most a node accepts of an `o`/`y` frame's
// namespace length times key count; past it the node answers `En` and
// closes the connection, failing every other request pipelined on it.
const maxNamespaceKeyProduct = 64 * 1024 * 1024

// maxKeysPerOYChunk is the key count an `o`/`y` sub-frame for namespace may
// carry: maxBatchKeys, or fewer when a long namespace would push 400 keys
// past maxNamespaceKeyProduct. A namespace is at most 1 MiB, so the result
// is never under 64.
func maxKeysPerOYChunk(namespace []byte) int {
	if len(namespace) == 0 {
		return maxBatchKeys
	}
	return max(1, min(maxBatchKeys, maxNamespaceKeyProduct/len(namespace)))
}

// validateKey rejects an empty key, or a namespace+key pair that alone
// already exceeds maxRequestBytes, before any network I/O: the server
// has no way to answer either shape except by closing the connection
// outright, silently poisoning every other request already pipelined on
// that connection. The size bound matters here specifically because
// getRawNS/deleteNS/incrNS/deleteIfMatchesNS and getManyNS's per-key loop
// call validateKey directly (they have no value to combine it with,
// unlike validateKeyAndValue) — without it, an oversized namespace+key on
// GET/DELETE/INCR/DECR/DeleteIfMatches/GetMany would sail past
// client-side validation and only be caught by the server slamming the
// connection shut (issue #47 audit item G1 follow-up; issue #228 folded
// the namespace in, matching client.py's _check_key, client.rs's
// validate_key, and NanocachedClient.java's validateKey, which all fold
// namespace into the key-only validator rather than leaving it to the
// key+value check alone). A nil/empty namespace costs nothing here,
// keeping this byte-identical to the pre-namespace check for
// namespace-less callers. Matches the style of the ttlSeconds < 0 check
// in SetBytes.
func validateKey(namespace []byte, key string) error {
	if len(key) == 0 {
		return invalidArgument("nanocached: key must not be empty")
	}
	total := len(namespace) + len(key)
	if total > maxRequestBytes {
		if len(namespace) == 0 {
			// Keeps the pre-namespace message unchanged for the common,
			// namespace-less case.
			return invalidArgument(fmt.Sprintf(
				"nanocached: key exceeds maxRequestBytes (%d bytes), got %d bytes",
				maxRequestBytes, len(key)))
		}
		return invalidArgument(fmt.Sprintf(
			"nanocached: namespace (%d bytes) + key (%d bytes) exceeds maxRequestBytes (%d bytes)",
			len(namespace), len(key), maxRequestBytes))
	}
	return nil
}

// validateKeyAndValue is validateKey plus a maxRequestBytes bound on
// len(namespace)+len(key)+valueLen — anything past it can never fit the
// server's own request cap, so failing fast here is strictly better than
// sending a frame the server can only reject by silently closing the
// connection.
func validateKeyAndValue(namespace []byte, key string, valueLen int) error {
	if err := validateKey(namespace, key); err != nil {
		return err
	}
	total := len(namespace) + len(key) + valueLen
	if total > maxRequestBytes {
		if len(namespace) == 0 {
			return invalidArgument(fmt.Sprintf(
				"nanocached: key (%d bytes) + value (%d bytes) exceeds the %d-byte request limit",
				len(key), valueLen, maxRequestBytes))
		}
		return invalidArgument(fmt.Sprintf(
			"nanocached: namespace (%d bytes) + key (%d bytes) + value (%d bytes) exceeds the %d-byte request limit",
			len(namespace), len(key), valueLen, maxRequestBytes))
	}
	return nil
}

// validateNamespaceForClear is clearNS's own bound (issue #106): a clear
// frame carries no key or value, only the namespace, so unlike
// validateKey/validateKeyAndValue there is nothing to sum it against —
// the namespace alone just needs to fit under the server's own request
// cap, same rationale as those two (issue #47 audit item G1 follow-up;
// issue #228; matches client.py's _check_namespace, client.rs's
// validate_namespace_for_clear, and NanocachedClient.java's
// validateNamespace). A nil/empty namespace always passes, matching
// clearNS's own "clears the default namespace, never rejected" rule.
func validateNamespaceForClear(namespace []byte) error {
	if len(namespace) > maxRequestBytes {
		return invalidArgument(fmt.Sprintf(
			"nanocached: namespace exceeds maxRequestBytes (%d bytes), got %d bytes",
			maxRequestBytes, len(namespace)))
	}
	return nil
}

// maxInFlightBackgroundReplicaWrites bounds how many replica writes a
// single client may have running in the background at once when
// FireAndForgetReplicas is enabled (fire-and-forget replica writes) — once the cap is
// reached, further replica legs fall back to running synchronously, the
// same as with the option off. A variable only so tests can shrink it.
var maxInFlightBackgroundReplicaWrites = 32

// hedgeSuspectLateLegs is how many late hedge legs an owner may have
// outstanding before reads try it last. A hedge fires when the interval
// elapses with no answer; every leg still unanswered at that moment is a
// late leg of its node. A node with this many late legs is treated as not
// answering, and a read that has another owner tries that owner first, so
// the silent node stops collecting a new leg per read. A leg is counted
// only once it is late — unanswered when the interval elapsed — not while
// merely in flight, so a burst of concurrent reads to a node that answers
// within the interval never demotes it; one whose round trip is longer
// than the interval is demoted by concurrency alone, which only changes
// the order its replicas are tried in. A variable only so tests can
// shrink it.
var hedgeSuspectLateLegs int32 = 32

// maxInFlightHedgeReadLosers bounds how many hedged-read legs may be left
// running detached in the background at once (issue #276), mirroring
// maxInFlightBackgroundReplicaWrites above but for readHedged's losing
// legs instead of fire-and-forget replica writes. It is the backstop for
// when trying a silent owner last (hedgeSuspectLateLegs) is not enough
// because every owner of the key is slow, and it must sit well above
// hedgeSuspectLateLegs times the replication factor or it would fire
// before a slow node has been demoted. Unlike a replica leg, a hedge leg
// can't be deferred before it starts running — it has to race the primary
// concurrently to actually hedge anything — so this can't gate a leg's
// start the way backgroundReplicaSem does. Instead it bounds
// hedgedReadsDetached, a live count of the legs that reads which have
// already returned left running (the legs of reads still in flight are
// the read concurrency, not accumulation, and are not counted): once a
// read's outcome is decided, its remaining pending legs are left running
// detached (hedgedReadsWG already tracks them for Close() to drain) only
// while that count is under this cap: at or past it, the read instead
// blocks right there draining their results before returning — the same
// "fall back to synchronous" shape fanReplicas uses past its own cap. A
// variable only so tests can shrink it, mirroring
// maxInFlightBackgroundReplicaWrites.
var maxInFlightHedgeReadLosers = 256

// maxConcurrentDials bounds how many of a roster's nodes openCluster dials
// at once. Discovery may list up to 65536 nodes; one goroutine and socket
// each, all at once, runs past most processes' file-descriptor limit.
// Bounded rather than serialized (see openCluster): 64 keeps a typical
// roster fully parallel while capping the burst. (The Java SDK bounds its
// bootstrap dialers too, at 16 threads.) A variable only so tests can
// shrink it.
var maxConcurrentDials = 64

// keepAliveInterval is the always-on keep-alive cadence (issue #27):
// half the server's 60s idle timeout. Each tick pings every connection
// idle for at least half an interval (issue #1894), so a healthy
// connection goes at most 1.5 intervals (45s) without traffic — 15s
// short of the server's cutoff. A variable only so tests can shorten it.
var keepAliveInterval = 30 * time.Second

// readRepairTTL is the TTL a read-repair write applies to the primary
// (read repair). G's response carries no TTL, so the key's
// original expiry is unrecoverable; repairing with TTL 0 would make an
// expiring key immortal, permanently resurrecting data the primary had
// correctly let expire. 60s bounds the overshoot instead — a key
// repaired past its true expiry simply gets re-repaired (or genuinely
// found missing) on a later miss.
const readRepairTTL = 60

// readRepairRecheckMin and readRepairRecheckMax bound how long a read repair
// waits after a replica hit before it re-probes the primary and that
// replica: the time the primary read took (about one round trip), clamped
// to these. A delete reaches the replicas only after the primary answered,
// so for about one round trip the primary misses a deleted key while a
// replica still holds it; a repair written in that window would put the
// deleted value back on the primary for readRepairTTL. The floor covers a
// writer farther from the primary than this reader; the ceiling keeps the
// background slot the repair holds short. Variables only so tests can
// lengthen them.
var (
	readRepairRecheckMin = 5 * time.Millisecond
	readRepairRecheckMax = 50 * time.Millisecond
)

type member struct {
	address    string
	connection *connection
}

// redialCooldown records a failed dial's outcome for one address (see
// Client.reconnectCooldown): the deadline the address stays "down" until,
// and the error to hand back verbatim to every caller that hits the
// cooldown window.
type redialCooldown struct {
	until time.Time
	err   error
}

// Stats holds counters for failures this SDK deliberately swallows
// (client-side replication / fire-and-forget replica writes / read repair) — observability for silently degrading
// replication or a stuck node-list (or, with ViaProxy, proxy-roster) refresh that would otherwise have no
// visible symptom until reads start missing more often than expected.
// Every field is monotonic and never reset.
type Stats struct {
	ReplicaWriteFailures uint64
	ReadRepairFailures   uint64
	RefreshFailures      uint64
	// TransientRetries counts every retryable-error status `R` this
	// client has received (issue #125) — one nanocached-proxy (today, the
	// only server that sends it) reported a single request failed
	// transiently and asked for a retry on the same connection. Counted
	// whether or not the retry that followed it succeeded, so this can
	// run ahead of any visible error: a request that ultimately succeeded
	// after one `R` still bumps this once.
	TransientRetries uint64
}

// clientStats holds the live, atomically-updated counters Stats()
// snapshots; kept separate from the exported Stats so the atomic types
// stay an implementation detail.
type clientStats struct {
	replicaWriteFailures atomic.Uint64
	readRepairFailures   atomic.Uint64
	refreshFailures      atomic.Uint64
	transientRetries     atomic.Uint64
}

// Client is a nanocached client handle.
type Client struct {
	mu          sync.Mutex // guards single/members/ring/replication/lastFetch
	refreshMu   sync.Mutex
	redialMu    sync.Mutex
	redialGates map[string]*sync.Mutex

	// reconnectCooldown and redialCooldowns implement the per-address
	// reconnect cooldown (see Config.ReconnectCooldown): the address of
	// the most recently failed dial, and how long it stays "down" before
	// another dial to it is attempted. Keyed by address, not slot — a
	// cluster refresh can reassign a slot (node name) to a different
	// address, but the address itself is what's actually unreachable.
	// <= 0 disables the cooldown.
	reconnectCooldown time.Duration
	redialCooldownMu  sync.Mutex
	redialCooldowns   map[string]redialCooldown

	stats clientStats

	addresses  []Address
	authSecret func() []byte
	tlsConfig  *tls.Config

	compress             bool
	compressionThreshold int
	// inflate is this client's share of concurrent decompression output —
	// see maxInflightDecompressedBytes.
	inflate *inflateBudget

	fireAndForgetReplicas bool
	// backgroundReplicaSem bounds in-flight background replica writes;
	// backgroundReplicaWG lets Close() drain them before tearing down
	// connections (fire-and-forget replica writes).
	backgroundReplicaSem chan struct{}
	waitingFollowUpSem   chan struct{}
	backgroundReplicaWG  sync.WaitGroup
	writes               writeOrder

	readRepair bool

	// readHedgeAfter is Config.ReadHedgeAfter (hedged reads); <= 0 disables
	// hedging. hedgedReadsWG lets Close() drain hedging's losing legs
	// before tearing down connections, exactly like backgroundReplicaWG
	// does for fire-and-forget replica writes. hedgedReadsDetached is a
	// live count of the hedge legs that reads which have already returned
	// left running, checked against maxInFlightHedgeReadLosers (issue
	// #276) so a client issuing many concurrent hedged reads against a
	// slow owner can't accumulate an unbounded number of detached losing
	// legs — see maxInFlightHedgeReadLosers's doc comment for why this is
	// a live counter rather than an acquire/release semaphore like
	// backgroundReplicaSem.
	readHedgeAfter      time.Duration
	hedgedReadsWG       sync.WaitGroup
	hedgedReadsDetached atomic.Int32

	// lateHedgeLegs counts, per node name, the hedge legs that were still
	// unanswered when the hedge interval elapsed and have not finished
	// (see hedgeSuspectLateLegs). lateHedgeTotal is the sum, so a read
	// can skip the lock while no node has any. An entry exists only
	// while it is positive; an add/release pair can run in either order
	// for a leg finishing at the very moment it is counted, which at
	// worst leaves a count of -1 for an instant and never reaches the
	// threshold.
	lateHedgeMu    sync.Mutex
	lateHedgeLegs  map[string]int32
	lateHedgeTotal atomic.Int32

	// targetKey is the address this client's connect() ultimately settled
	// on — a node's own address in single mode, the winning discovery
	// server's address in cluster mode (and in proxy mode, issue #122:
	// the discovery seed the proxy was fetched from, not the proxy's own
	// address, which can change across a proxy failover). Every socket
	// this client ever opens (initial connect, lazy reconnect, newly
	// discovered members) is tracked in openTargets under this one key,
	// mirroring the TypeScript SDK's `this.url`.
	targetKey string

	// viaProxy is Config.ViaProxy (issue #122): true means this client's
	// single connection (see single/singleAddress below — proxy mode
	// never populates ring/members, exactly like plain single-node mode)
	// is to a nanocached-proxy discovered via discovery's `Q`, and a lost
	// connection's reconnect should fail over to another proxy — chosen
	// by re-fetching `Q` — rather than only ever retrying singleAddress.
	// See connectViaProxy and dialSlot.
	viaProxy bool

	closed        bool
	stopKeepalive chan struct{}
	// closing is closed by Close() as it starts (issue #2342): a detached
	// replica follow-up still waiting for its primary's outcome, or for a
	// batch's passes, stops waiting and sends nothing (settledUnlessClosing).
	closing chan struct{}
	// keepaliveWG lets Close() wait for the keepalive goroutine itself to
	// exit (issue #192) — otherwise it could still be mid-ping against a
	// connection Close()'s teardown() is about to close out from under
	// it, racing the very thing every other background-work WaitGroup
	// here (backgroundReplicaWG, hedgedReadsWG) exists to prevent.
	keepaliveWG sync.WaitGroup

	single        *connection // single-node mode
	singleAddress string
	members       map[string]*member // cluster mode
	retiring      []*connection
	ring          *hashRing
	replication   int
	lastFetch     time.Time
	// When the fetch behind lastFetch began. A forced refresh may reuse a
	// refresh that completed while it waited for the gate only if that
	// refresh started after the caller observed its failure: one that was
	// already in flight fetched the roster from before the failure (issue
	// #1247).
	lastFetchStarted time.Time
	// When the last refresh (forced or not) finished, successfully or not:
	// the point forcedRefreshMinInterval is measured from.
	lastRefreshEnd time.Time

	staleRefresh     chan struct{}
	preferredAddress atomic.Int64
}

// ── open-connection tracking (forgotten-close detection) ────────────
//
// A process-global count of open SDK sockets per target address, purely
// a programming-error guard: it catches "connect() called again for the
// same address before the previous client's close() was ever called"
// without affecting behavior — connecting again still works, this only
// warns. Mirrors sdk/typescript/src/client.ts's openTargets.
var (
	openTargetsMu sync.Mutex
	openTargets   = map[string]int{}
)

func trackOpenTarget(key string) {
	openTargetsMu.Lock()
	openTargets[key]++
	openTargetsMu.Unlock()
}

func untrackOpenTarget(key string) {
	openTargetsMu.Lock()
	if openTargets[key] <= 1 {
		delete(openTargets, key)
	} else {
		openTargets[key]--
	}
	openTargetsMu.Unlock()
}

func openTargetCount(key string) int {
	openTargetsMu.Lock()
	defer openTargetsMu.Unlock()
	return openTargets[key]
}

// trackedConnection wraps netConn, counting it against this client's
// targetKey until it closes (whichever of the several close() call
// sites — Close(), refresh reconciliation, dead-connection replacement —
// eventually fires).
func (c *Client) trackedConnection(netConn net.Conn, tagged bool) *connection {
	key := c.targetKey
	trackOpenTarget(key)
	return newConnection(netConn, func() { untrackOpenTarget(key) }, tagged, &c.stats.transientRetries)
}

// Connect dials the first working address and returns a ready client.
// maxReadHedgeAfter is the largest Config.ReadHedgeAfter Connect accepts:
// one year, the bound every SDK puts on this option. It is far past any
// useful hedge interval.
const maxReadHedgeAfter = 365 * 24 * time.Hour

func Connect(config Config) (*Client, error) {
	if len(config.Addresses) == 0 {
		return nil, invalidArgumentf("nanocached: connect() needs a non-empty addresses list")
	}
	if config.CompressionThreshold < 0 {
		return nil, invalidArgumentf(
			"nanocached: CompressionThreshold must not be negative, got %d", config.CompressionThreshold)
	}
	if config.ReadHedgeAfter < 0 {
		return nil, invalidArgumentf(
			"nanocached: ReadHedgeAfter must not be negative, got %v", config.ReadHedgeAfter)
	}
	if config.ReadHedgeAfter > maxReadHedgeAfter {
		return nil, invalidArgumentf(
			"nanocached: ReadHedgeAfter must not exceed %v, got %v", maxReadHedgeAfter, config.ReadHedgeAfter)
	}
	// Issue #488: an option that can have no effect in this configuration
	// is a misconfiguration, not something to ignore quietly — a caller
	// that toggles ViaProxy per environment must unset ReadHedgeAfter
	// alongside it, and a CA without TLS is almost always a forgotten
	// TLS: true.
	if config.ViaProxy && config.ReadHedgeAfter > 0 {
		return nil, invalidArgumentf(
			"nanocached: ReadHedgeAfter has no effect with ViaProxy (a proxy connection has no replicas to hedge to); unset one of them")
	}
	if config.CA != "" && !config.TLS {
		return nil, invalidArgumentf("nanocached: CA is only used when TLS is true; enable TLS or unset CA")
	}

	tlsConfig, err := buildTLSConfig(config)
	if err != nil {
		return nil, err
	}

	compressionThreshold := config.CompressionThreshold
	if compressionThreshold == 0 {
		compressionThreshold = defaultCompressionThreshold
	}

	reconnectCooldown := config.ReconnectCooldown
	if reconnectCooldown == 0 {
		reconnectCooldown = defaultReconnectCooldown
	}

	var authSecret []byte
	if config.AuthSecret != "" {
		authSecret = []byte(config.AuthSecret)
	}

	client := &Client{
		authSecret:            func() []byte { return authSecret },
		redialGates:           map[string]*sync.Mutex{},
		reconnectCooldown:     reconnectCooldown,
		redialCooldowns:       map[string]redialCooldown{},
		addresses:             append([]Address(nil), config.Addresses...),
		tlsConfig:             tlsConfig,
		members:               map[string]*member{},
		replication:           1,
		lastFetch:             time.Now(),
		stopKeepalive:         make(chan struct{}),
		closing:               make(chan struct{}),
		compress:              config.Compress,
		inflate:               newInflateBudget(maxInflightDecompressedBytes),
		compressionThreshold:  compressionThreshold,
		fireAndForgetReplicas: config.FireAndForgetReplicas,
		backgroundReplicaSem:  make(chan struct{}, maxInFlightBackgroundReplicaWrites),
		waitingFollowUpSem:    make(chan struct{}, maxWaitingFollowUps),
		writes:                writeOrder{keys: map[scopedKey]*keyWrites{}},
		readRepair:            config.ReadRepair,
		readHedgeAfter:        config.ReadHedgeAfter,
		viaProxy:              config.ViaProxy,
	}

	if config.ViaProxy {
		// Issue #122: an entirely separate connect flow — a `Q` roster
		// fetch and a random pick among proxies, rather than `L` and
		// ring construction — so it doesn't tangle with the node/cluster
		// loop below. Ends in the same single-connection state
		// Connect's plain single-node path does (client.single set,
		// client.ring left nil), so every other method (Get/Set/Delete,
		// keep-alive, Close) needs no proxy-mode awareness at all.
		if err := client.connectViaProxy(); err != nil {
			client.teardown()
			return nil, err
		}
		client.startKeepalive(keepAliveInterval)
		return client, nil
	}

	// Walk the addresses until one yields a working target; an address
	// that is unreachable, warming up (B, discovery HA), or knows no live
	// nodes is skipped — the next replica may do better.
	var lastError error
	for index, addr := range client.addresses {
		key := addr.String()

		// Only meaningful for a single explicit target: with an
		// addresses list, another client instance legitimately holding
		// connections to the same address makes this heuristic a false
		// positive (issue #12).
		if len(client.addresses) == 1 && openTargetCount(key) > 0 {
			fmt.Fprintf(os.Stderr,
				"nanocached: connect() called for %s while a previous connection to it is "+
					"still open — was close() forgotten?\n", key)
		}

		result, err := connectAndIdentify(key, client.authSecret(), client.tlsConfig)
		if err != nil {
			lastError = err
			continue
		}

		client.targetKey = key
		client.preferredAddress.Store(int64(index))

		if result.conn != nil {
			if len(client.addresses) > 1 {
				fmt.Fprintf(os.Stderr,
					"nanocached: %s is a cache node, so this client is pinned to that single "+
						"server — the %d remaining address(es) will not be used. Point addresses "+
						"at discovery servers for cluster routing and failover.\n",
					key, len(client.addresses)-1)
			}
			client.single = client.trackedConnection(result.conn, result.tagged)
			client.singleAddress = key
			client.startKeepalive(keepAliveInterval)
			return client, nil
		}

		if len(result.nodes) == 0 {
			lastError = protocolErrorf(
				"nanocached: no live nodes registered with the discovery server at %s", key)
			continue
		}

		if err := client.openCluster(result); err != nil {
			client.teardown()
			return nil, err
		}
		client.startKeepalive(keepAliveInterval)
		return client, nil
	}

	if lastError == nil {
		lastError = connectionLost("nanocached: could not connect to any address", nil)
	}
	return nil, lastError
}

// buildTLSConfig turns Config.TLS/CA into a *tls.Config, or nil for
// plaintext. CA is meaningful only when TLS is true — when TLS is false
// it is silently ignored, matching every other SDK's semantics.
func buildTLSConfig(config Config) (*tls.Config, error) {
	if !config.TLS {
		return nil, nil
	}
	if config.CA == "" {
		return &tls.Config{}, nil // system/platform trust store
	}
	pemBytes, err := os.ReadFile(config.CA)
	if err != nil {
		return nil, errors.Join(ErrInvalidArgument, fmt.Errorf("nanocached: could not read CA file %s: %w", config.CA, err))
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, invalidArgumentf("nanocached: no valid certificates found in CA file %s", config.CA)
	}
	return &tls.Config{RootCAs: pool}, nil
}

// clusterDialOutcome is one node's identify result from openCluster's
// concurrent dial round: exactly one of err/result.conn is set on
// success, matching connectAndIdentify's own contract.
type clusterDialOutcome struct {
	result *identified
	err    error
}

// dedupeDiscoveredNodes drops repeated node names from discovery's raw
// list, first occurrence winning — the same stance newHashRing takes
// (issues #328/#360), carried into the connection layer (issue #389).
// Without it, refreshNodeList's move-then-install dance clobbers a live
// member with a deadConnection() placeholder on a name's second
// occurrence: the first occurrence moves the live member into `fresh` and
// deletes it from c.members, the second finds c.members empty for that
// name and overwrites the fresh slot — and the no-longer-listed close
// sweep only walks what's left in c.members, so the orphaned socket and
// its readLoop goroutine are never closed, invisible to Close() and
// Stats(). openCluster's per-name map writes leak a tracked connection
// the same way.
func dedupeDiscoveredNodes(nodes []discoveredNode) []discoveredNode {
	seen := make(map[string]bool, len(nodes))
	deduped := make([]discoveredNode, 0, len(nodes))
	for _, node := range nodes {
		if seen[node.Name] {
			continue
		}
		seen[node.Name] = true
		deduped = append(deduped, node)
	}
	return deduped
}

// openCluster dials every node discovery listed, concurrently — the
// per-dial timeout is connectDeadline either way, so doing this
// concurrently instead of one at a time is purely a latency win once more
// than one node is unreachable. A node that can't be reached (issue #67:
// typically one that just died and discovery hasn't evicted yet — its
// liveness window is seconds long, and every key is still served by
// another owner when replication > 1) is installed as a member with no
// live connection — the same deadConnection placeholder a freshly
// discovered node gets in refreshNodeList — and its reconnect cooldown
// armed, exactly the state a member is in after dying mid-life: requests
// for its keys fail over per request instead of the whole Connect
// failing, and the next request after the cooldown redials it. Only a
// cluster with *no* reachable node fails Connect, with the last dial
// error. A listed address that identifies as something other than a node
// (its IP reused by a discovery or proxy process) is treated the same way,
// with the not-sent lost-connection error a redial gives it; nothing
// belonging to the other members is closed.
func (c *Client) openCluster(result *identified) error {
	replication, err := result.nodeReplication()
	if err != nil {
		return err
	}
	nodes := dedupeDiscoveredNodes(result.nodes)
	outcomes := make([]clusterDialOutcome, len(nodes))
	var wg sync.WaitGroup
	// At most maxConcurrentDials dials (goroutines and sockets) in
	// flight: discovery may list up to 65536 nodes.
	slots := make(chan struct{}, maxConcurrentDials)
	wg.Add(len(nodes))
	for i, node := range nodes {
		slots <- struct{}{}
		go func(i int, address string) {
			defer wg.Done()
			defer func() { <-slots }()
			ident, err := connectAndIdentify(address, c.authSecret(), c.tlsConfig)
			outcomes[i] = clusterDialOutcome{result: ident, err: err}
		}(i, node.Address)
	}
	wg.Wait()

	names := make([]string, 0, len(nodes))
	reachable := 0
	var lastError error
	for i, node := range nodes {
		names = append(names, node.Name)
		outcome := outcomes[i]

		// A listed address that identifies as something other than a
		// cache node (its IP reused by a discovery or proxy process) is
		// the dial's failure like an unreachable one — the same not-sent
		// lost connection openNodeConnection gives a redial — so one
		// such address cannot keep every new client from starting.
		cooldownError := error(nil)
		if outcome.err != nil {
			cooldownError = handshakeFailureAsLost(node.Address, outcome.err)
		} else if outcome.result.conn == nil {
			cooldownError = notSent(connectionLost(
				"nanocached: "+node.Address+" does not identify as a cache node", nil))
			// What Connect returns when nothing is reachable stays the
			// protocol error it was for this answer.
			outcome.err = protocolErrorf(
				"nanocached: discovery server returned a non-node address: %s", node.Address)
		}

		if outcome.err != nil {
			c.members[node.Name] = &member{address: node.Address, connection: deadConnection()}
			if c.reconnectCooldown > 0 {
				c.redialCooldownMu.Lock()
				c.redialCooldowns[node.Address] = redialCooldown{
					until: time.Now().Add(c.reconnectCooldown),
					// What Connect returns stays as it is; the entry is
					// what an operation routed to the address will see.
					err: cooldownError,
				}
				c.redialCooldownMu.Unlock()
			}
			lastError = outcome.err
			continue
		}

		c.members[node.Name] = &member{
			address:    node.Address,
			connection: c.trackedConnection(outcome.result.conn, outcome.result.tagged),
		}
		reachable++
	}

	if reachable == 0 {
		if lastError == nil {
			lastError = connectionLost("nanocached: could not connect to any address", nil)
		}
		return lastError
	}

	c.ring = newHashRing(names)
	c.replication = replication
	return nil
}

// ── プロキシモード (issue #122) ──────────────────────────────────────

// connectViaProxy implements Config.ViaProxy's connect flow: reach a
// discovery seed (the same seed-iteration and B/warming-up handling
// Connect's node/cluster path uses), fetch the registered nanocached-proxy
// roster (`Q`), and connect to one of them, chosen at random — spreading
// a fleet of clients across the proxy fleet instead of every client
// piling onto whichever proxy happens to be listed first. A discovery
// seed that identifies a listed address as a plain node (not itself —
// the seed is already known to be discovery by the time result.nodes is
// populated) is a hard misconfiguration and fails Connect immediately
// rather than falling through to the next seed, the same treatment
// openCluster gives a non-node address in an `L` reply.
func (c *Client) connectViaProxy() error {
	var lastError error
	for index, seed := range c.addresses {
		key := seed.String()
		result, err := connectAndIdentifyProxies(key, c.authSecret(), c.tlsConfig)
		if err != nil {
			lastError = err
			continue
		}

		if result.conn != nil {
			// ViaProxy needs a discovery address, not a node's — unlike
			// the plain single-node path (which happily pins to a lone
			// node address), this is exactly the misconfiguration
			// Config.ViaProxy's doc calls out, so fail fast instead of
			// silently connecting to the wrong thing.
			_ = result.conn.Close()
			return invalidArgumentf(
				"nanocached: ViaProxy requires a discovery server address, but %s identifies as "+
					"a cache node", key)
		}

		if len(result.nodes) == 0 {
			lastError = protocolErrorf(
				"nanocached: no proxies registered with the discovery server at %s", key)
			continue
		}

		// targetKey is the discovery seed, not whichever proxy is chosen
		// below — see its own doc comment: it must stay stable across a
		// later proxy failover for the forgotten-close tracker to mean
		// anything.
		c.targetKey = key
		c.preferredAddress.Store(int64(index))
		conn, address, err := c.dialRandomProxy(result.nodes)
		if err != nil {
			return err
		}
		c.single = conn
		c.singleAddress = address
		return nil
	}

	if lastError == nil {
		lastError = connectionLost("nanocached: could not connect to any address", nil)
	}
	return lastError
}

// dialRandomProxy connects to one of proxies, tried in a random order
// (math/rand/v2's top-level functions are auto-seeded as of Go 1.22, so
// no explicit seeding is needed) so that repeated Connect calls across a
// client fleet spread themselves over every registered proxy rather than
// converging on one. A dial failure fails over to the next candidate in
// that same random order, exactly as the initial connect's own
// seed-iteration does for discovery addresses; every candidate
// unreachable (or, oddly, no longer identifying as a node/proxy) returns
// the last such failure. When that failure is a dial or handshake error,
// address is the candidate it came from, so a caller that rewrites a
// handshake failure (handshakeFailureAsLost) names the right proxy; for the
// other two failures (no proxies listed, a candidate that is no longer a
// proxy) address is empty and the error is not a handshake reply's.
func (c *Client) dialRandomProxy(proxies []discoveredNode) (conn *connection, address string, err error) {
	var lastError error
	var lastDialed string
	for _, i := range rand.Perm(len(proxies)) {
		if c.IsClosed() {
			return nil, "", ErrClosed
		}
		candidate := proxies[i].Address
		result, dialErr := connectAndIdentify(candidate, c.authSecret(), c.tlsConfig)
		if dialErr != nil {
			lastError = dialErr
			lastDialed = candidate
			continue
		}
		if result.conn == nil {
			// discovery's own ProxyAnnounce bookkeeping said this was a
			// proxy; if it no longer identifies as one, treat it like any
			// other unreachable candidate rather than erroring out
			// early — another registered proxy may still be reachable.
			lastError = protocolErrorf("nanocached: %s no longer identifies as a proxy", candidate)
			lastDialed = ""
			continue
		}
		return c.trackedConnection(result.conn, result.tagged), candidate, nil
	}
	if c.IsClosed() {
		return nil, "", ErrClosed
	}
	if lastError == nil {
		lastError = protocolError("nanocached: no proxies registered with discovery")
	}
	return nil, lastDialed, lastError
}

// fetchProxyList walks every configured discovery address (discovery HA)
// for the registered-proxy roster (`Q`), mirroring fetchNodeList's own
// address-walk exactly — ok=false just means none could be reached (or
// identified as discovery, or listed any proxies) right now. Such a fetch
// counts once in Stats().RefreshFailures, the counter a failed node-list
// refresh uses: either way the roster this client routes with is stale.
func (c *Client) fetchProxyList() ([]discoveredNode, bool) {
	for index, addr := range c.addressesFromLastAnswered() {
		result, err := connectAndIdentifyProxies(addr.String(), c.authSecret(), c.tlsConfig)
		if err != nil {
			continue
		}
		if result.conn != nil {
			_ = result.conn.Close()
			continue
		}
		if len(result.nodes) == 0 {
			continue
		}
		c.preferredAddress.Store(int64(index))
		return result.nodes, true
	}
	c.stats.refreshFailures.Add(1)
	return nil, false
}

// ── 公開 API ──────────────────────────────────────────────────────

// Replication reports how many nodes hold each key (client-side replication) — 1
// against a single node.
func (c *Client) Replication() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ring == nil {
		return 1
	}
	return c.replication
}

// IsClosed reports whether Close has been called.
func (c *Client) IsClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Stats returns a snapshot of counters for failures this SDK swallows by
// design (client-side replication / fire-and-forget replica writes / read repair) — lets operators detect silently
// degrading replication or a stuck node-list refresh.
func (c *Client) Stats() Stats {
	return Stats{
		ReplicaWriteFailures: c.stats.replicaWriteFailures.Load(),
		ReadRepairFailures:   c.stats.readRepairFailures.Load(),
		RefreshFailures:      c.stats.refreshFailures.Load(),
		TransientRetries:     c.stats.transientRetries.Load(),
	}
}

// Get returns the key's value as a string; ok is false when the key is
// missing. string(bytes) is a lossless conversion in Go, so unlike some
// other nanocached SDKs there is no decode-failure error path — use
// GetBytes for the raw bytes if the value isn't meant to be text.
func (c *Client) Get(key string) (value string, ok bool, err error) {
	raw, ok, err := c.GetBytes(key)
	if err != nil || !ok {
		return "", ok, err
	}
	return string(raw), true, nil
}

// GetBytes returns the key's raw value; ok is false when the key is
// missing. Transparently decompresses when Config.Compress is enabled
// (value compression). With Config.ReadRepair, a clean miss probes the
// remaining owners before being accepted as final, repairing the gap in
// the background if one still holds the value (read repair).
func (c *Client) GetBytes(key string) (value []byte, ok bool, err error) {
	return c.getBytesNS(nil, key)
}

// getBytesNS is GetBytes scoped to namespace (issue #105: first-class
// namespaces) — the internal (namespace, key) entry point every
// namespace-aware operation funnels through, including a *Namespace
// handle's own GetBytes, so routing, replication, hedging, tagging,
// compression and read repair all stay in exactly one place regardless
// of which namespace a caller is in. A nil/empty namespace is the
// default namespace, byte-identical on the wire to a pre-#105 client.
func (c *Client) getBytesNS(namespace []byte, key string) (value []byte, ok bool, err error) {
	raw, ok, err := c.getRawNS(namespace, key)
	if err != nil || !ok || !c.compress {
		return raw, ok, err
	}
	value, err = decompressValue(raw, c.inflate)
	return value, ok, err
}

// getRawNS fetches (namespace, key)'s raw wire bytes — exactly what
// getBytesNS itself used to do before this helper existed, still applying
// the same cluster retry and read repair policy, but stopping short of
// this SDK's own client-side decompression. Shared by getBytesNS and
// getBytesWithTokenNS/GetWithToken (issue #141: compare-and-set), whose
// CasToken must be computed from these exact bytes — the ones the server
// itself hashes, since the server never decompresses (value compression)
// — never from the decompressed value getBytesNS goes on to return.
func (c *Client) getRawNS(namespace []byte, key string) (raw []byte, ok bool, err error) {
	if err := validateKey(namespace, key); err != nil {
		return nil, false, err
	}
	if err := c.beforeOperation(); err != nil {
		return nil, false, err
	}
	keyBytes := []byte(key)
	started := time.Now()
	var primary string
	afterRefresh := false
	err = c.withClusterRetry(func() error {
		v, o, askedFirst, readErr := c.read(namespace, keyBytes, afterRefresh, func(conn *connection) ([]byte, bool, error) {
			return conn.getNS(namespace, keyBytes)
		})
		afterRefresh = true
		raw, ok, primary = v, o, askedFirst
		return readErr
	})
	if err == nil && !ok && c.readRepair {
		recheckAfter := min(max(time.Since(started), readRepairRecheckMin), readRepairRecheckMax)
		raw, ok = c.tryReadRepair(namespace, keyBytes, primary, recheckAfter)
	}
	return raw, ok, err
}

// tryReadRepair probes the remaining owners of key — every owner but
// askedFirst, the node the read that missed took for the primary — in rank
// order, for a value. The first one that has it wins: its
// value is returned, and a best-effort write repairs the primary in the
// background (read repair) with readRepairTTL, unless it is the primary
// that has it (a refresh during the read promoted it). The background task first
// waits recheckAfter (the primary read's time, clamped to
// readRepairRecheckMin..readRepairRecheckMax) and re-probes the primary,
// which must still miss, and then that replica, which must still return the same bytes; it
// writes the repair only if both hold, so a delete whose replica legs were
// still on their way (they follow the primary's answer) is not written back
// in the common case. A delete landing between that recheck and the write is
// still written back; the window narrows but does not close. A skipped
// repair is not a failure and is not counted. The background task
// is bounded and drained exactly like a fire-and-forget replica write: it
// takes a backgroundReplicaSem slot and is tracked on backgroundReplicaWG
// so Close() waits for it, and no more than
// maxInFlightBackgroundReplicaWrites run at once. Past the cap the repair
// for this miss is simply skipped — it's opportunistic, so a later miss
// repairs the key instead, and it must never add latency or unbounded
// goroutine growth to the read it rides on. Every failure along the way
// (connection lost, WrongNode, another miss) is swallowed; nothing here may
// turn an already-accepted miss into an error. A failed repair write is
// counted in Stats().ReadRepairFailures.
func (c *Client) tryReadRepair(namespace, key []byte, askedFirst string, recheckAfter time.Duration) (value []byte, ok bool) {
	names := c.ownerNames(namespace, key)
	if len(names) == 0 {
		return nil, false
	}
	for _, name := range names {
		if name == askedFirst {
			continue
		}
		v, found, err := c.get(name, namespace, key)
		if err != nil || !found {
			continue
		}
		if name != names[0] {
			primary := names[0]
			repair := func(repairValue []byte) {
				if err := c.applyNonIdempotent(primary, func(conn *connection) error {
					_, err := conn.readRepairNS(namespace, key, repairValue)
					return err
				}); err != nil {
					c.stats.readRepairFailures.Add(1)
					if errors.Is(err, ErrWrongNode) {
						c.maybeRefresh(true)
					}
				}
			}
			select {
			case c.backgroundReplicaSem <- struct{}{}:
				// Register under c.mu, rechecking c.closed — the same
				// ordering the replica path uses to guarantee every Add
				// happens-before Close()'s Wait (and to avoid the
				// "Add called concurrently with Wait" panic). If Close
				// already won, release the slot and skip: unlike a replica
				// write there's no synchronous fallback, since a missed
				// repair is harmless and this must not delay teardown.
				c.mu.Lock()
				if !c.closed {
					c.backgroundReplicaWG.Add(1)
					c.mu.Unlock()
					// The repair outlives this call and v is returned to
					// the caller, who may write to it (without Compress it
					// is the very slice the caller gets back), so the repair
					// sends a copy made now — only once the repair is
					// certain to run, so a skipped one pays nothing. With
					// Compress on, the caller is handed a freshly
					// decompressed buffer and v stays ours. namespace and
					// key are the client's own: a Namespace handle's bytes
					// and a []byte copy of the caller's key string.
					repairValue := v
					if !c.compress {
						repairValue = bytes.Clone(v)
					}
					replica := name
					go func() {
						defer c.backgroundReplicaWG.Done()
						defer func() { <-c.backgroundReplicaSem }()
						if c.readRepairStillNeeded(namespace, key, primary, replica, repairValue, recheckAfter) {
							repair(repairValue)
						}
					}()
				} else {
					c.mu.Unlock()
					<-c.backgroundReplicaSem
				}
			default:
			}
		}
		return v, true
	}
	return nil, false
}

// readRepairStillNeeded is the recheck tryReadRepair runs before writing a
// repair: after recheckAfter the primary must still miss (a clean miss, not
// an error) and the replica must still return value. Anything else — a hit
// or an error on the primary, a miss, an error or other bytes on the
// replica — skips the repair. The replica is re-probed last: a racing delete
// reaches it last. A client that Close() has started closing during the wait
// skips the repair, as in the Rust and Java SDKs; Close() still waits for
// the task to exit (it is on backgroundReplicaWG), so the wait adds at most
// readRepairRecheckMax to Close().
func (c *Client) readRepairStillNeeded(namespace, key []byte, primary, replica string, value []byte, recheckAfter time.Duration) bool {
	time.Sleep(recheckAfter)
	if c.IsClosed() {
		return false
	}
	if _, found, err := c.get(primary, namespace, key); err != nil || found {
		return false
	}
	current, found, err := c.get(replica, namespace, key)
	return err == nil && found && bytes.Equal(current, value)
}

func (c *Client) get(slot string, namespace, key []byte) (value []byte, ok bool, err error) {
	err = c.applyReconnecting(slot, func(conn *connection) error {
		var opErr error
		value, ok, opErr = conn.getNS(namespace, key)
		return opErr
	})
	return value, ok, err
}

// Set stores the string value under the key. ttlSeconds is a whole
// number of seconds; 0 means no expiry, negative is rejected.
func (c *Client) Set(key, value string, ttlSeconds int64) error {
	return c.SetBytes(key, []byte(value), ttlSeconds)
}

// SetBytes stores the raw value under the key. ttlSeconds is a whole
// number of seconds; 0 means no expiry, negative is rejected.
// Transparently compresses values at or above Config.CompressionThreshold
// when Config.Compress is enabled (value compression).
func (c *Client) SetBytes(key string, value []byte, ttlSeconds int64) error {
	return c.setBytesNS(nil, key, value, ttlSeconds)
}

// setBytesNS is SetBytes scoped to namespace — see getBytesNS's doc
// comment; the same internal (namespace, key) entry point a *Namespace
// handle's SetBytes forwards to.
func (c *Client) setBytesNS(namespace []byte, key string, value []byte, ttlSeconds int64) error {
	if err := validateKeyAndValue(namespace, key, len(value)); err != nil {
		return err
	}
	if ttlSeconds < 0 {
		return invalidArgument(fmt.Sprintf("nanocached: ttlSeconds must not be negative, got %d", ttlSeconds))
	}
	if err := c.beforeOperation(); err != nil {
		return err
	}
	wireTTL := int64(-1) // no expiry
	if ttlSeconds > 0 {
		wireTTL = ttlSeconds
	}
	outgoing := value
	if c.compress {
		outgoing = compressValue(value, c.compressionThreshold)
	}
	keyBytes := []byte(key)
	// outgoing is the caller's own slice unless it was compressed (which
	// builds a new one), so only then does a detached replica leg need a
	// copy of it (see fanReplicasValue).
	var callerValue []byte
	if !c.compress {
		callerValue = outgoing
	}
	call := c.beginWrite(namespace, keyBytes)
	defer call.end()
	err := c.withClusterRetry(func() error {
		return c.writeValue(call, namespace, keyBytes, callerValue, func(conn *connection, _ bool, value []byte, admit func() bool) error {
			if value == nil {
				value = outgoing
			}
			return conn.setNS(namespace, keyBytes, value, wireTTL, admit)
		})
	})
	call.settle(err == nil || call.unsure)
	return err
}

// Delete removes the key, reporting whether it existed before this call.
//
// In a cluster the other owners are sent the delete only after the primary
// has answered, as for Touch with ttlSeconds == 0 (issue #934): a primary
// that could not be reached or answered `W` is rerouted with no replica
// deleted yet, so the reroute does not report false from a copy this call
// already removed. A primary that is still unreachable after the refresh
// and retry returns ErrConnectionLost, but only after the other owners have
// been sent the delete, so a read that falls back to a replica does not
// return the deleted value.
func (c *Client) Delete(key string) (existed bool, err error) {
	return c.deleteNS(nil, key)
}

// deleteNS is Delete scoped to namespace — see getBytesNS's doc comment;
// the same internal (namespace, key) entry point a *Namespace handle's
// Delete forwards to.
func (c *Client) deleteNS(namespace []byte, key string) (existed bool, err error) {
	if err := validateKey(namespace, key); err != nil {
		return false, err
	}
	if err := c.beforeOperation(); err != nil {
		return false, err
	}
	keyBytes := []byte(key)
	call := c.beginWrite(namespace, keyBytes)
	defer call.end()
	err = c.withClusterRetry(func() error {
		return c.writeWith(call, namespace, keyBytes, func(conn *connection, primary bool, admit func() bool) error {
			e, opErr := conn.deleteNS(namespace, keyBytes, admit)
			// Only the primary's answer decides (client-side replication) — and only the
			// primary leg may touch `existed`: the replica legs run on
			// other goroutines, so writing it there would both race and
			// let a replica's answer overwrite the primary's.
			if primary {
				existed = e
			}
			return opErr
		}, c.applyReconnecting, true)
	})
	lostPrimary := err != nil && errors.Is(err, ErrConnectionLost) && !errors.Is(err, ErrWrongNode)
	call.settle(err == nil || lostPrimary || call.unsure)
	if lostPrimary {
		c.sendToOtherOwnersAfterLostPrimary(call, namespace, keyBytes, func(conn *connection, admit func() bool) error {
			_, err := conn.deleteNS(namespace, keyBytes, admit)
			return err
		})
	}
	return existed, err
}

// sendToOtherOwnersAfterLostPrimary runs op (a delete, or the plain touch
// of an expiring touch, issue #2057) against the other owners of a
// primary-first write whose primary leg still failed with a lost connection
// after the refresh and retry (for a delete, also a dead primary discovery
// still lists; for an expiring touch, only a reply lost after the send, see
// expireOtherOwnersAfterLostPrimary) before the caller
// gets the error. Without it no owner would receive the delete: a read falls back
// to a replica on the dead primary and finds the value, and once discovery
// drops the primary that replica is promoted with it. A delete is safe to
// apply at any time, and the caller still gets the error, so existed is
// unchanged. A primary that answered `W` is not covered: it is reachable and
// the retry already rerouted. The replicas are the owners on the ring in
// force now, without the node the last attempt was sent to, by name: a
// refresh may have dropped that node, and the new primary is then an owner
// that must be sent it too.
// They are sent concurrently and awaited before the error is returned, even
// with FireAndForgetReplicas (as in the other SDKs): the caller learns of
// the failure only once the delete has reached every owner it can. A failed
// leg is counted in Stats().ReplicaWriteFailures.
func (c *Client) sendToOtherOwnersAfterLostPrimary(call *writeCall, namespace, key []byte, op func(conn *connection, admit func() bool) error) {
	names := c.ownersExcept(namespace, key, call.primary)
	sent := newSentOwners(append([]string{call.primary}, names...))
	var wg sync.WaitGroup
	for _, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.applyReconnecting(name, func(conn *connection) error { return op(conn, call.legTo(name)) }); err != nil && !errors.Is(err, errNotAdmitted) {
				c.stats.replicaWriteFailures.Add(1)
				// Issues #2308 and #2332, as for every replica leg.
				if errors.Is(err, ErrWrongNode) || c.leftTheList(name, err) {
					c.sendToAddedOwners(call, nil, namespace, key, sent, op)
				}
			}
		}()
	}
	wg.Wait()
}

// replicaFanout is a key's replica fan-out (fanReplicasValue): the legs
// the caller waits for, and whether one of them answered `W` (or failed
// on a member the list has since dropped, issue #2332).
type replicaFanout struct {
	wg      sync.WaitGroup
	refused atomic.Bool
	// settled is closed once the primary's outcome is known, primaryOK set
	// just before: a detached leg that answered `W` waits for it and
	// follows up only if the primary succeeded, as finish does.
	settled   chan struct{}
	primaryOK atomic.Bool
	c         *Client
	call      *writeCall
	namespace []byte
	key       []byte
	sent      *sentOwners
	op        func(conn *connection, admit func() bool) error
}

// finish waits for the awaited legs and then, if one of them answered `W`
// and primaryOK, follows the write up to the owners the refreshed list adds
// (issue #2308). A failed primary is followed by the caller's retry over a
// refreshed list, which reaches those owners itself: following up as well
// would send them the write twice, the second copy possibly over a newer
// concurrent write.
//
// Every fan-out must be finished, on every path: its detached legs wait for
// it.
func (f *replicaFanout) finish(primaryOK bool) {
	f.primaryOK.Store(primaryOK)
	close(f.settled)
	f.wg.Wait()
	if primaryOK && f.refused.Load() {
		f.c.sendToAddedOwners(f.call, nil, f.namespace, f.key, f.sent, f.op)
	}
}

// settledUnlessClosing is what a detached replica follow-up waits on before
// it sends (its primary's outcome, or a batch's passes), cut short by
// Close() (issue #2342). Close() drains the detached legs before it closes
// any connection, and closing them is what would fail a primary that has
// not answered, so a leg left waiting would hold Close() for the primary's
// whole request timeout. It reports whether to go on: only if settled is
// closed and Close() has not started — a closing client does not refresh,
// so the follow-up would send nothing anyway.
func (c *Client) settledUnlessClosing(settled <-chan struct{}) bool {
	select {
	case <-settled:
	case <-c.closing:
	}
	select {
	case <-c.closing:
		return false
	default:
	}
	select {
	case <-settled:
		return true
	default:
		return false
	}
}

// sentOwners is the set of owners one key of one call has been sent to
// (issue #2308), shared by every leg of the call, detached ones included:
// a follow-up claims an added owner by inserting it here, so two replicas
// that both answered `W` do not both send the write to the same owner.
type sentOwners struct {
	mu    sync.Mutex
	names map[string]struct{}
}

func newSentOwners(names []string) *sentOwners {
	s := &sentOwners{names: make(map[string]struct{}, len(names))}
	s.add(names)
	return s
}

func (s *sentOwners) add(names []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range names {
		s.names[name] = struct{}{}
	}
}

// claim returns the owners not sent to yet and marks them sent.
func (s *sentOwners) claim(owners []string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var added []string
	for _, name := range owners {
		if _, ok := s.names[name]; !ok {
			s.names[name] = struct{}{}
			added = append(added, name)
		}
	}
	return added
}

// sendKeysToAddedOwners is sendToAddedOwners for the keys of a batched set
// that a replica refused (positions into keyBytes/valueBytes): one forced
// refresh for all of them, then each added owner gets its keys in `o`
// frames (chunked as usual), since a displaced replica refuses its whole
// share of a batch, not a key or two. A key the owner does not store
// counts in Stats().ReplicaWriteFailures. A key a later call has written
// since is left out, as in sendToAddedOwners.
func (c *Client) sendKeysToAddedOwners(call *writeCall, slot *backgroundSlot, namespace []byte, refused []int, keyBytes, valueBytes [][]byte, ttlSeconds int64, sent []*sentOwners) {
	c.maybeRefresh(true)
	byOwner := make(map[string][]int)
	for _, idx := range refused {
		for _, name := range sent[idx].claim(c.ownerNames(namespace, keyBytes[idx])) {
			byOwner[name] = append(byOwner[name], idx)
		}
	}
	var wg sync.WaitGroup
	for name, indices := range byOwner {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ownerKeys := make([][]byte, len(indices))
			for i, idx := range indices {
				ownerKeys[i] = keyBytes[idx]
			}
			c.followUp(call, slot, name, namespace, ownerKeys, func(positions []int, admit func() bool) (notAdmitted []int) {
				groupKeys := make([][]byte, len(positions))
				groupValues := make([][]byte, len(positions))
				for i, position := range positions {
					groupKeys[i] = keyBytes[indices[position]]
					groupValues[i] = valueBytes[indices[position]]
				}
				entries, err := c.multiSetChunked(name, namespace, groupKeys, groupValues, ttlSeconds, followUpAdmission(admit))
				for i, entry := range entries {
					switch {
					case entry.ok:
					case !entry.wrongNode && errors.Is(err, errNotAdmitted):
						notAdmitted = append(notAdmitted, positions[i])
					default:
						c.stats.replicaWriteFailures.Add(1)
					}
				}
				return notAdmitted
			})
		}()
	}
	wg.Wait()
}

// leftTheList reports whether a replica leg to name that failed with err is
// followed up like one answered `W` (issue #2332). A refresh that drops a
// member closes its connection, failing the legs in flight on it with
// ErrConnectionLost (their redial then finds the member gone, which fails
// the same way); the member had left, so it would have answered `W`.
// refreshNodeList installs the new list before it closes the dropped
// connections, so a leg failed by that close always finds its member
// unlisted here. Only a connection-level failure counts (not a node's `En`
// rejecting the request), and only once the list no longer names the
// member: a leg to a member still listed (a dead node discovery has not
// dropped yet) is left short, as before. A background refresh in flight is
// waited for: the call may have been routed by a list of any age.
func (c *Client) leftTheList(name string, err error) bool {
	if !errors.Is(err, ErrConnectionLost) || errors.Is(err, errServerRejected) || errors.Is(err, ErrWrongNode) {
		return false
	}
	c.awaitStaleRefresh()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ring == nil || c.closed {
		return false
	}
	_, listed := c.members[name]
	return !listed
}

// sendToAddedOwners is issue #2308's follow-up to a replica leg that
// answered `W`: that node no longer owns the key by its own view, so the
// list the call routed by is stale and an owner the current list names may
// never have been sent the write. It forces one refresh (single-flight and
// spaced like every forced refresh) and runs op against every owner of the
// refreshed list not in sent, awaiting them. One round: a leg that fails,
// `W` included, only counts in Stats().ReplicaWriteFailures. Nothing is sent
// once a later call has written the key (issue #2516): with
// FireAndForgetReplicas that call may already have been acknowledged by an
// added owner, which this older write would overwrite. The follow-up of a
// detached leg waits for a later call that has not been answered yet (one a
// call awaits does not, and counts as failed), and is checked again as
// its frame is written (connection.attemptRequest): a write that starts
// after that goes out behind it on the same connection.
func (c *Client) sendToAddedOwners(call *writeCall, slot *backgroundSlot, namespace, key []byte, sent *sentOwners, op func(conn *connection, admit func() bool) error) {
	c.maybeRefresh(true)
	added := sent.claim(c.ownerNames(namespace, key))
	var wg sync.WaitGroup
	for _, name := range added {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.followUp(call, slot, name, namespace, [][]byte{key}, func(only []int, admit func() bool) []int {
				err := c.applyReconnecting(name, func(conn *connection) error { return op(conn, admit) })
				if errors.Is(err, errNotAdmitted) {
					return only
				}
				if err != nil {
					c.stats.replicaWriteFailures.Add(1)
				}
				return nil
			})
		}()
	}
	wg.Wait()
}

// ── バッチ操作 (issues #128/#150/#151) ───────────────────────────────

// GetMany returns every requested key's value as a string in one round
// trip per owner (batched get) instead of one round trip per key — see
// GetManyBytes for the raw-bytes form this wraps, including its
// wrong-node and partial-result contract, which applies here unchanged.
func (c *Client) GetMany(keys []string) (map[string]string, error) {
	raw, err := c.GetManyBytes(keys)
	if raw == nil {
		return nil, err
	}
	values := make(map[string]string, len(raw))
	for key, value := range raw {
		values[key] = string(value)
	}
	return values, err
}

// GetManyBytes returns every requested key's raw value in one round
// trip per owner (batched get, docs/protocol.html#multi) — a missing
// key is simply absent from the returned map, never an error, the same
// "a miss is not an error" contract GetBytes itself has. keys must be
// non-empty.
//
// A batch never fails as a whole, and it survives an unreachable owner
// the way a single GetBytes does: a key whose owner cannot be reached at
// the connection level (a dead node, a certificate this client cannot
// verify) is read from its next owner in rank order (see multiGetPass),
// so with replication the batch still resolves. If some keys are still
// wrong-node after one bounded refresh-and-retry (the same policy
// GetBytes' own withClusterRetry applies, generalized to a per-key
// roster instead of an all-or-nothing retry), the returned map holds
// every key that DID resolve, paired with ErrWrongNode, rather than
// discarding a mostly-successful batch over a handful of stale
// placements. If some keys' every owner was unreachable, the map holds
// the keys that did resolve, paired with the last connection error
// (ErrConnectionLost) — a connection loss is never reported as
// ErrWrongNode. In single-node/proxy mode a `W` propagates immediately,
// exactly as GetBytes' own single-mode behavior does — there is no ring
// to refresh against.
//
// Larger batches are transparently split into more than one `m`
// sub-frame per owner (batch chunking, see maxBatchKeys) — callers
// never need to think about this.
func (c *Client) GetManyBytes(keys []string) (map[string][]byte, error) {
	return c.getManyNS(nil, keys)
}

// getManyNS is GetManyBytes scoped to namespace — the internal entry
// point a *Namespace handle's GetMany/GetManyBytes forward to, mirroring
// getBytesNS.
func (c *Client) getManyNS(namespace []byte, keys []string) (map[string][]byte, error) {
	if len(keys) == 0 {
		return nil, invalidArgument("nanocached: GetMany/GetManyBytes requires at least one key")
	}
	// A repeated key is read once: a batched read is a set query (the
	// result is a map), and sending every copy would retain one reply
	// per copy — 20,000 copies of one key naming a large value is 50
	// frames and hundreds of MB of replies for 60 KB of request.
	keys = dedupeKeys(keys)
	keyBytes := make([][]byte, len(keys))
	for i, key := range keys {
		if err := validateKey(namespace, key); err != nil {
			return nil, err
		}
		keyBytes[i] = []byte(key)
	}
	if err := c.beforeOperation(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	single := c.ring == nil
	c.mu.Unlock()

	values := make(map[string][]byte, len(keys))
	// Cumulative decompressed bytes across this whole response — see
	// maxMultiGetDecompressedBytes. Threaded through both cluster passes so
	// the bound spans the entire batch, not one pass.
	var decompressed int64

	if single {
		entries, _, chunkErr := c.multiGetChunked("", namespace, keyBytes)
		for i, entry := range entries {
			if !entry.ok {
				continue
			}
			value, decErr := c.maybeDecompress(entry.value)
			if decErr != nil {
				return values, decErr
			}
			// The cumulative budget only applies when compression is
			// actually enabled — with it off, maybeDecompress is a no-op
			// and the per-response read size already bounds this path.
			if c.compress {
				decompressed += int64(len(value))
				if decompressed > maxMultiGetDecompressedBytes {
					return values, decompressionFailed(
						"cumulative decompressed size of this GetMany response exceeds the " +
							"maximum — possible decompression bomb across the batch")
				}
			}
			values[keys[i]] = value
		}
		if chunkErr != nil {
			return values, chunkErr
		}
		if multiAnyWrongNode(entries) {
			return values, ErrWrongNode
		}
		return values, nil
	}

	outcome, err := c.multiGetPass(namespace, keys, keyBytes, values, nil, false, &decompressed)
	if err != nil {
		return values, err
	}
	lastError := outcome.lastError
	if len(outcome.wrongNode) > 0 || len(outcome.unreachable) > 0 {
		// One bounded refresh-and-retry, as before, over everything still
		// unresolved: a `W` is stale routing the refresh fixes; a key
		// whose every owner was unreachable gets one more walk of its
		// (possibly re-ranked) owners, which is what the old same-primary
		// retry amounted to for it.
		c.maybeRefresh(true)
		pending := append(outcome.wrongNode, outcome.unreachable...)
		outcome, err = c.multiGetPass(namespace, keys, keyBytes, values, pending, true, &decompressed)
		if err != nil {
			return values, err
		}
		if outcome.lastError != nil {
			lastError = outcome.lastError
		}
	}
	if len(outcome.wrongNode) > 0 {
		return values, ErrWrongNode
	}
	if len(outcome.unreachable) > 0 {
		// Nothing answered `W` for these keys: every owner of each was
		// unreachable, on both passes. That is a connection loss, reported
		// the way the single-node branch reports a mid-batch one — the
		// keys that did resolve in the map, the last connection error
		// alongside — exactly as read() returns for a single key.
		if lastError == nil {
			lastError = connectionLost("no owner is reachable for these keys", nil)
		}
		return values, lastError
	}
	return values, nil
}

// multiFrameHeaderSlack conservatively bounds the `m`/`o` header bytes
// that aren't already counted per entry by multiGetEntryCost/
// multiSetEntryCost below: the marker+space, decimal namespace-length
// and entry-count fields (at most 3 digits each — maxBatchKeys caps the
// count at 400), an optional TTL (up to 11 bytes: a space plus a
// negative int64's worst case), the optional tag field (a space plus up
// to 10 digits for a uint32), and the trailing newline. 64 bytes leaves
// comfortable headroom over that worst case (issue #222).
const multiFrameHeaderSlack = 64

// decimalDigits returns how many bytes strconv.AppendInt would write
// for a non-negative n, without actually building the string — used to
// size a chunk's header honestly (batch chunking's cumulative-bytes
// bound, issue #222) to match appendMultiGetFrame/appendMultiSetFrame's
// own decimal length fields.
func decimalDigits(n int) int {
	digits := 1
	for n >= 10 {
		n /= 10
		digits++
	}
	return digits
}

// multiGetEntryCost is the wire bytes one more key adds to an `m` frame
// per appendMultiGetFrame: a separating space, that key's decimal
// length field, and the key bytes themselves.
func multiGetEntryCost(key []byte) int {
	return 1 + decimalDigits(len(key)) + len(key)
}

// multiSetEntryCost is multiGetEntryCost's write-side twin, matching
// appendMultiSetFrame: two separating spaces, the key's and value's
// decimal length fields, and the key and value bytes themselves.
func multiSetEntryCost(key, value []byte) int {
	return 2 + decimalDigits(len(key)) + decimalDigits(len(value)) + len(key) + len(value)
}

// multiGetChunked issues one or more `m` sub-frames against slot for
// keys — already grouped to one owner (or the single/proxy target) by
// the caller — splitting into sub-frames bounded by both maxBatchKeys
// and maxRequestBytes (batch chunking, issue #222): a chunk stops
// growing as soon as either the next key would push its count past
// maxBatchKeys or its cumulative wire size (namespace, once, plus each
// included key's multiGetEntryCost, plus multiFrameHeaderSlack) past
// maxRequestBytes, so no reply header risks exceeding
// maxHeaderLineLength and no request frame risks the server's own
// MAX_REQUEST_SIZE. A chunk's first key is always included regardless
// of the byte budget — validateKey already guarantees any single
// namespace+key fits under maxRequestBytes on its own. Always returns
// len(keys) entries: a chunk that fails outright (a connection-level
// failure, not a per-key `W`) leaves its keys' entries at the zero
// value (a clean miss) and that chunk's error is returned alongside,
// with resolved — the index its chunk started at — telling the caller
// how many leading entries are real answers (len(keys) on success);
// everything from resolved onward still needs another owner or a retry,
// exactly like a per-key WrongNode.
func (c *Client) multiGetChunked(slot string, namespace []byte, keys [][]byte) (entries []multiEntry, resolved int, err error) {
	entries = make([]multiEntry, len(keys))
	budget := maxRequestBytes - len(namespace) - multiFrameHeaderSlack
	for start := 0; start < len(keys); {
		end := start
		total := 0
		for end < len(keys) && end-start < maxBatchKeys {
			cost := multiGetEntryCost(keys[end])
			if end > start && total+cost > budget {
				break
			}
			total += cost
			end++
		}
		var chunkEntries []multiEntry
		err := c.applyReconnecting(slot, func(conn *connection) error {
			var opErr error
			chunkEntries, opErr = conn.multiGetNS(namespace, keys[start:end])
			return opErr
		})
		if err != nil {
			return entries, start, err
		}
		copy(entries[start:end], chunkEntries)
		start = end
	}
	return entries, len(keys), nil
}

// multiGetOutcome is what one multiGetPass leaves unresolved: the
// indices left without an answer by a per-key `W`, the indices whose every
// owner was unreachable, and the last connection-level error seen (nil
// when there was none).
type multiGetOutcome struct {
	wrongNode   []int
	unreachable []int
	lastError   error
}

// multiGetPass runs one pass of GetManyBytes' cluster routing, with the
// same owner fallback a single Get has (read). The given indices (every
// key, when retryIndices is nil — the initial pass — or just the keys a
// previous pass left unresolved) are grouped by their current owner and
// one (possibly chunked) `m` exchange is dispatched per owner
// concurrently; hits are spliced into values. A key whose owner answered
// a per-key `W` is done for this pass: that is stale routing, and the
// caller's refresh is the answer, exactly as read() returns ErrWrongNode
// rather than trying the next owner. In the pass after the refresh
// (afterRefresh) it moves on to its next owner instead, as in read(), and
// counts as `W` only once no owner answered. A key whose owner group failed at
// the connection level — a dead or unreachable node, a certificate this
// client cannot verify, a possibly idle-closed connection;
// indistinguishable, the stance read() takes — is sent to its *next*
// owner in rank order, the same walk read() does for one key, until an
// owner answers or the key has run out of owners. On a chunked group
// only the keys from the failing chunk onward move on (the hits earlier
// chunks returned are kept). Keys with no owners at all (an empty ring
// view) count as `W`: a refresh may populate it. Called once for the
// initial pass and once more, if needed, after a single force refresh —
// see getManyNS. The returned error is a client-side decompression
// failure only (Config.Compress mismatch) — never a routing outcome, so
// it aborts the batch immediately rather than feeding into the retry
// pass.
func (c *Client) multiGetPass(
	namespace []byte, keys []string, keyBytes [][]byte,
	values map[string][]byte, retryIndices []int, afterRefresh bool, decompressed *int64,
) (multiGetOutcome, error) {
	pending := retryIndices
	if pending == nil {
		pending = make([]int, len(keys))
		for i := range keys {
			pending[i] = i
		}
	}
	failed := make(map[int][]string, len(pending))
	refused := make(map[int]bool)
	var outcome multiGetOutcome
	var spliceErr error

	type legResult struct {
		owner        string
		groupIndices []int
		entries      []multiEntry
		err          error
		resolved     int
	}

	for len(pending) > 0 {
		groups := make(map[string][]int)
		for _, idx := range pending {
			owners := c.ownerNames(namespace, keyBytes[idx])
			next := slices.IndexFunc(owners, func(name string) bool { return !slices.Contains(failed[idx], name) })
			switch {
			case len(owners) == 0 || (next < 0 && refused[idx]):
				outcome.wrongNode = append(outcome.wrongNode, idx)
			case next < 0:
				outcome.unreachable = append(outcome.unreachable, idx)
			default:
				groups[owners[next]] = append(groups[owners[next]], idx)
			}
		}
		pending = nil

		results := make([]legResult, 0, len(groups))
		var mu sync.Mutex
		var wg sync.WaitGroup
		wg.Add(len(groups))
		for owner, groupIndices := range groups {
			go func(owner string, groupIndices []int) {
				defer wg.Done()
				groupKeys := make([][]byte, len(groupIndices))
				for i, idx := range groupIndices {
					groupKeys[i] = keyBytes[idx]
				}
				entries, resolved, err := c.multiGetChunked(owner, namespace, groupKeys)
				mu.Lock()
				results = append(results, legResult{owner, groupIndices, entries, err, resolved})
				mu.Unlock()
			}(owner, groupIndices)
		}
		wg.Wait()

		// Splicing runs on this goroutine, serialized across every owner
		// group: once the cumulative decompression budget is crossed, the
		// remaining entries (in this and other groups) skip decompressing
		// rather than each allocating another value first. The budget
		// only applies when compression is enabled — with it off,
		// maybeDecompress is a no-op and *decompressed never advances, so
		// this check never trips.
		for _, result := range results {
			for i := 0; i < result.resolved; i++ {
				idx := result.groupIndices[i]
				entry := result.entries[i]
				switch {
				case entry.wrongNode && afterRefresh:
					refused[idx] = true
					failed[idx] = append(failed[idx], result.owner)
					pending = append(pending, idx)
				case entry.wrongNode:
					outcome.wrongNode = append(outcome.wrongNode, idx)
				case entry.ok:
					if *decompressed > maxMultiGetDecompressedBytes {
						continue
					}
					value, decErr := c.maybeDecompress(entry.value)
					if decErr != nil {
						if spliceErr == nil {
							spliceErr = decErr
						}
						continue
					}
					if c.compress {
						// Charge the current entry before checking so the
						// entry that actually crosses the cap is caught
						// (and excluded) rather than slipping through.
						*decompressed += int64(len(value))
						if *decompressed > maxMultiGetDecompressedBytes {
							if spliceErr == nil {
								spliceErr = decompressionFailed(
									"cumulative decompressed size of this GetMany response " +
										"exceeds the maximum — possible decompression bomb " +
										"across the batch")
							}
							continue
						}
					}
					values[keys[idx]] = value
				}
			}
			if result.err != nil {
				outcome.lastError = result.err
				for _, idx := range result.groupIndices[result.resolved:] {
					failed[idx] = append(failed[idx], result.owner)
					pending = append(pending, idx)
					if errors.Is(result.err, ErrClosed) {
						delete(refused, idx)
					}
				}
			}
		}
	}
	return outcome, spliceErr
}

// maybeDecompress is GetBytes' own decompression step (see getBytesNS),
// generalized so GetManyBytes' per-entry splicing can share it: a no-op
// when Config.Compress is off.
func (c *Client) maybeDecompress(value []byte) ([]byte, error) {
	if !c.compress {
		return value, nil
	}
	return decompressValue(value, c.inflate)
}

// multiAnyWrongNode reports whether any entry carries a per-key `W` —
// shared by GetManyBytes' and SetManyBytes' single-mode paths, which
// (like GetBytes/SetBytes) have no ring to refresh against, so a
// wrong-node answer propagates immediately rather than feeding a retry
// pass.
func multiAnyWrongNode(entries []multiEntry) bool {
	for _, entry := range entries {
		if entry.wrongNode {
			return true
		}
	}
	return false
}

// SetMany stores every value in values in one round trip per involved
// node (batched set) instead of one round trip per key — see
// SetManyBytes for the raw-bytes form this wraps, including its
// wrong-node and replication contract, which applies here unchanged.
// ttlSeconds is shared by the whole batch, not per key (one real caller
// of a batched set — Django's set_many, cache-manager's mset — already
// passes one TTL per call).
func (c *Client) SetMany(values map[string]string, ttlSeconds int64) (map[string]bool, error) {
	raw := make(map[string][]byte, len(values))
	for key, value := range values {
		raw[key] = []byte(value)
	}
	return c.SetManyBytes(raw, ttlSeconds)
}

// SetManyBytes stores every raw value in values in one round trip per
// involved node (batched set, docs/protocol.html#multi). ttlSeconds is
// a whole number of seconds shared by the whole batch; 0 means no
// expiry, negative is rejected. values must be non-empty. Transparently
// compresses values at or above Config.CompressionThreshold when
// Config.Compress is enabled, exactly like SetBytes.
//
// Within one batch, the same node can be a key's primary and another
// key's replica at once — it receives exactly one `o` sub-frame either
// way, and only its answer for the keys it is primary for decides that
// key's outcome; a replica-held key's failure or `W` is
// logged-and-swallowed into Stats().ReplicaWriteFailures, exactly like
// SetBytes' own replica legs (write/fanReplicas). A batch never fails
// as a whole: if some keys' primaries are still wrong-node after one
// bounded refresh-and-retry, SetManyBytes returns ErrWrongNode — every
// other key in the batch was still stored; a key whose primary could
// not be reached at all on both passes (no `W` was ever received)
// returns ErrConnectionLost (wrapped, naming how many keys) instead,
// with the returned map still naming every key whose primary did
// acknowledge. In single-node/proxy mode a
// `W` propagates immediately, exactly as SetBytes' own single-mode
// behavior does.
//
// The returned map always reports every key from values that was
// confirmed stored in this call — mirroring GetManyBytes' returned
// values map, which is always populated from whatever chunks/legs
// actually completed regardless of whether err is nil. On full success
// every key in values is present in the map; on error (including a
// connection failure partway through a chunked batch, issue #411) the
// map reflects exactly what was actually persisted, so callers never
// have to guess whether "nothing" or "some" of the batch made it
// through.
//
// Larger batches are transparently split into more than one `o`
// sub-frame per node (batch chunking, see maxBatchKeys); a connection
// failure on a later sub-frame no longer discards earlier sub-frames'
// confirmed writes from the returned map (issue #411).
func (c *Client) SetManyBytes(values map[string][]byte, ttlSeconds int64) (map[string]bool, error) {
	return c.setManyNS(nil, values, ttlSeconds)
}

// setManyNS is SetManyBytes scoped to namespace — the internal entry
// point a *Namespace handle's SetMany/SetManyBytes forward to, mirroring
// setBytesNS.
func (c *Client) setManyNS(namespace []byte, values map[string][]byte, ttlSeconds int64) (map[string]bool, error) {
	if len(values) == 0 {
		return nil, invalidArgument("nanocached: SetMany/SetManyBytes requires at least one key")
	}
	if ttlSeconds < 0 {
		return nil, invalidArgument(fmt.Sprintf("nanocached: ttlSeconds must not be negative, got %d", ttlSeconds))
	}

	keys := make([]string, 0, len(values))
	keyBytes := make([][]byte, 0, len(values))
	valueBytes := make([][]byte, 0, len(values))
	for key, value := range values {
		if err := validateKeyAndValue(namespace, key, len(value)); err != nil {
			return nil, err
		}
		keys = append(keys, key)
		keyBytes = append(keyBytes, []byte(key))
		outgoing := value
		if c.compress {
			outgoing = compressValue(value, c.compressionThreshold)
		}
		valueBytes = append(valueBytes, outgoing)
	}
	if err := c.beforeOperation(); err != nil {
		return nil, err
	}

	wireTTL := int64(-1) // no expiry
	if ttlSeconds > 0 {
		wireTTL = ttlSeconds
	}

	c.mu.Lock()
	single := c.ring == nil
	c.mu.Unlock()

	stored := make(map[string]bool, len(keys))

	if single {
		entries, err := c.multiSetChunked("", namespace, keyBytes, valueBytes, wireTTL, batchAdmission{})
		for i, entry := range entries {
			if entry.ok {
				stored[keys[i]] = true
			}
		}
		if err != nil {
			return stored, err
		}
		if multiAnyWrongNode(entries) {
			return stored, ErrWrongNode
		}
		return stored, nil
	}

	// Which owners acknowledged which key, shared across both passes so
	// the retry sends only the legs that failed: a key whose primary leg
	// failed used to be re-sent to every owner after the refresh,
	// including the replica that had already stored it — duplicate
	// traffic, and a chance to re-apply an older value over a newer
	// concurrent write. (A detached fire-and-forget replica leg is not
	// tracked: its outcome may not be known when the retry runs.)
	call := c.beginWrite(namespace, keyBytes...)
	defer call.end()
	acknowledged := &ackTracker{owners: map[int]map[string]bool{}, unreachable: map[int]bool{}, primaryStored: map[int]bool{}, primaryLost: map[int]bool{}, passesDone: make(chan struct{})}
	// The owners each key has been sent to, across both passes and every
	// leg, detached ones included (issue #2308).
	sent := make([]*sentOwners, len(keys))
	for i := range sent {
		sent[i] = newSentOwners(nil)
	}
	// The keys an awaited replica leg refused, followed up once the passes
	// are over and before the call returns, whatever it returns: only those
	// whose primary stored them.
	var refused []int
	defer func() {
		if followed := acknowledged.followedUp(refused); len(followed) > 0 {
			c.sendKeysToAddedOwners(call, nil, namespace, followed, keyBytes, valueBytes, wireTTL, sent)
		}
	}()
	// Releases the detached legs' follow-ups, on every way out (issue #2308).
	defer func() {
		call.settleKeys(func() map[string]bool { return acknowledged.written(keys) })
		close(acknowledged.passesDone)
	}()
	retry := c.multiSetPass(call, namespace, keys, keyBytes, valueBytes, wireTTL, nil, stored, acknowledged, sent, &refused)
	if len(retry) == 0 {
		return stored, nil
	}
	c.maybeRefresh(true)
	retry = c.multiSetPass(call, namespace, keys, keyBytes, valueBytes, wireTTL, retry, stored, acknowledged, sent, &refused)
	if len(retry) == 0 {
		return stored, nil
	}
	// A key is still unresolved after the retry pass. Only a real `W`
	// from its primary is a wrong-node outcome; a primary that could not
	// be reached at the connection level on both passes (the leg's
	// connection closed or timed out, no `W` ever received) is a
	// connection failure and is reported as one — a caller that reacts
	// to ErrWrongNode by refreshing and retrying must not do that for a
	// dead node, and one that logs the message must not be told the node
	// answered. stored already names every key whose primary did
	// acknowledge.
	for _, idx := range retry {
		if !acknowledged.isUnreachable(idx) {
			return stored, ErrWrongNode
		}
	}
	cause := acknowledged.primaryFailure()
	if cause == nil {
		cause = connectionLost("no owner is reachable for these keys", nil)
	}
	return stored, fmt.Errorf("nanocached: SetMany could not reach the primary of %d of %d keys: %w", len(retry), len(keys), cause)
}

// ackTracker records, per key index, the owner names whose `o` leg
// acknowledged the key — see setManyNS — plus which primaries' latest
// outcome was a connection failure rather than a `W` (unreachable), which
// decide what setManyNS returns once the retry pass is exhausted.
type ackTracker struct {
	mu             sync.Mutex
	owners         map[int]map[string]bool
	unreachable    map[int]bool
	lastPrimaryErr error
	// primaryStored holds the keys a primary stored, in either pass: only
	// those are followed up when a replica refused them. A key whose
	// primary failed both passes was not written, and the caller may retry
	// it; a follow-up after a later list change could land after that
	// retry.
	primaryStored map[int]bool
	// primaryLost holds the keys whose primary may have stored them although
	// no answer said so.
	primaryLost map[int]bool
	// passesDone is closed once SetManyBytes's passes are over (issue
	// #2308): a detached leg a replica refused waits for it to follow up.
	passesDone chan struct{}
}

func (a *ackTracker) markStored(idx int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.primaryStored[idx] = true
}

func (a *ackTracker) markLost(idx int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.primaryLost[idx] = true
}

// written returns the keys a primary stored or may have stored.
func (a *ackTracker) written(keys []string) map[string]bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	written := make(map[string]bool, len(a.primaryStored))
	for idx := range a.primaryStored {
		written[keys[idx]] = true
	}
	for idx := range a.primaryLost {
		written[keys[idx]] = true
	}
	return written
}

// followedUp returns the keys of refused whose primary stored them: the
// ones a replica's refusal is followed up for.
func (a *ackTracker) followedUp(refused []int) []int {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []int
	for _, idx := range refused {
		if a.primaryStored[idx] {
			out = append(out, idx)
		}
	}
	return out
}

func (a *ackTracker) markPrimary(idx int, wrongNode bool, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if wrongNode {
		delete(a.unreachable, idx)
		return
	}
	a.unreachable[idx] = true
	a.lastPrimaryErr = err
}

func (a *ackTracker) isUnreachable(idx int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.unreachable[idx]
}

func (a *ackTracker) primaryFailure() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastPrimaryErr
}

func (a *ackTracker) add(idx int, name string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	owners := a.owners[idx]
	if owners == nil {
		owners = map[string]bool{}
		a.owners[idx] = owners
	}
	owners[name] = true
}

func (a *ackTracker) has(idx int, name string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.owners[idx][name]
}

// dedupeKeys returns keys with repeats removed, first occurrence kept.
func dedupeKeys(keys []string) []string {
	seen := make(map[string]struct{}, len(keys))
	distinct := keys[:0:0]
	for _, key := range keys {
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		distinct = append(distinct, key)
	}
	return distinct
}

// multiSetChunked is multiGetChunked's write-side twin: one or more `o`
// sub-frames against slot for keys/values (already grouped to one
// owner, or the single/proxy target), split into sub-frames bounded by
// both maxBatchKeys and maxRequestBytes the same way (batch chunking,
// issue #222), using multiSetEntryCost in place of multiGetEntryCost so
// the cumulative byte tracking also counts each value. Always returns
// len(keys) entries; a chunk that fails outright leaves its keys'
// entries at the zero value and that chunk's error is returned
// alongside.
func (c *Client) multiSetChunked(slot string, namespace []byte, keys, values [][]byte, ttlSeconds int64, admission batchAdmission) ([]multiEntry, error) {
	entries := make([]multiEntry, len(keys))
	maxKeys := maxKeysPerOYChunk(namespace)
	budget := maxRequestBytes - len(namespace) - multiFrameHeaderSlack
	for start := 0; start < len(keys); {
		end := start
		total := 0
		for end < len(keys) && end-start < maxKeys {
			cost := multiSetEntryCost(keys[end], values[end])
			if end > start && total+cost > budget {
				break
			}
			total += cost
			end++
		}
		positions := admission.withoutOvertaken(keys, start, end, entries)
		if len(positions) == 0 {
			start = end
			continue
		}
		chunkKeys, chunkValues := pick(keys, positions), pick(values, positions)
		var chunkEntries []multiEntry
		err := c.applyReconnecting(slot, func(conn *connection) error {
			var opErr error
			chunkEntries, opErr = conn.multiSetNS(namespace, chunkKeys, chunkValues, ttlSeconds, admission.admits(chunkKeys))
			if mayHaveWritten(opErr) {
				for _, i := range positions {
					entries[i].lost = true
				}
			}
			return opErr
		})
		if errors.Is(err, errNotAdmitted) && admission.anyOvertaken(chunkKeys) {
			continue
		}
		if err != nil {
			return entries, err
		}
		for i, entry := range chunkEntries {
			entry.lost = entries[positions[i]].lost && !entry.ok
			entries[positions[i]] = entry
		}
		start = end
	}
	return entries, nil
}

// multiSetPass runs one pass of SetManyBytes' cluster routing: for
// every key still needing resolution (every key, when retryIndices is
// nil, or just what a previous pass left unresolved), build one
// sub-batch per **owner name across every rank** — not just primaries,
// unlike multiGetPass — because within one batch the same node can be
// primary for one key and a replica for another (see SetManyBytes' own
// doc comment); each owner therefore gets exactly one `o` sub-frame
// covering every key it holds in any role. Only a leg's *primary* keys
// can end up in the returned retry list; a leg's replica-held keys are
// logged-and-swallowed into Stats().ReplicaWriteFailures instead,
// mirroring fanReplicas' stance for single-key Set. A leg that is a
// pure replica for every key it holds is eligible for
// Config.FireAndForgetReplicas, exactly like a single-key replica
// write — see runMultiSetLeg. stored is spliced with every key this
// pass confirms as actually persisted on its primary (issue #411),
// mirroring multiGetPass's own values splicing; a fire-and-forget
// replica leg never touches it, since such a leg by construction holds
// no primary key.
func (c *Client) multiSetPass(
	call *writeCall, namespace []byte, keys []string, keyBytes, valueBytes [][]byte, ttlSeconds int64,
	retryIndices []int, stored map[string]bool, acknowledged *ackTracker,
	sent []*sentOwners, refused *[]int,
) []int {
	indices := retryIndices
	if indices == nil {
		indices = make([]int, len(keys))
		for i := range keys {
			indices[i] = i
		}
	}

	type ownerBatch struct {
		indices   []int
		isPrimary []bool
	}
	owners := make(map[string]*ownerBatch)
	var retry []int
	for _, idx := range indices {
		names := c.ownerNames(namespace, keyBytes[idx])
		if len(names) == 0 {
			retry = append(retry, idx)
			continue
		}
		sent[idx].add(names)
		for rank, name := range names {
			// An owner that already acknowledged this key in an earlier
			// pass is not sent it again. If the refresh between the
			// passes promoted it to the key's primary (the old primary
			// left the roster), the key is stored on its primary now and
			// is reported so: the earlier pass recorded that owner's
			// acknowledgement as a replica's.
			if acknowledged.has(idx, name) {
				if rank == 0 && stored != nil {
					stored[keys[idx]] = true
					acknowledged.markStored(idx)
				}
				continue
			}
			batch := owners[name]
			if batch == nil {
				batch = &ownerBatch{}
				owners[name] = batch
			}
			batch.indices = append(batch.indices, idx)
			batch.isPrimary = append(batch.isPrimary, rank == 0)
		}
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, batch := range owners {
		pureReplica := true
		for _, isPrimary := range batch.isPrimary {
			if isPrimary {
				pureReplica = false
				break
			}
		}

		if c.fireAndForgetReplicas && pureReplica {
			select {
			case c.backgroundReplicaSem <- struct{}{}:
				// Same Add-under-c.mu-with-a-closed-recheck ordering
				// fanReplicas itself uses, guaranteeing every Add
				// happens-before Close()'s Wait.
				c.mu.Lock()
				if !c.closed {
					c.backgroundReplicaWG.Add(1)
					c.mu.Unlock()
					// The values are the caller's own slices unless they were
					// compressed, and this leg can still be queued when
					// SetManyBytes returns and the caller reuses them: it
					// sends copies, made before the goroutine starts. (The
					// keys are encoded from the map's strings, so they are
					// already private.)
					legValues := valueBytes
					if !c.compress {
						legValues = make([][]byte, len(valueBytes))
						for _, idx := range batch.indices {
							legValues[idx] = bytes.Clone(valueBytes[idx])
						}
					}
					call.retain()
					go func(name string, batch *ownerBatch, legValues [][]byte) {
						defer c.backgroundReplicaWG.Done()
						slot := &backgroundSlot{c: c}
						defer slot.free()
						defer call.release()
						var refused []int
						c.runMultiSetLeg(namespace, name, batch.indices, batch.isPrimary,
							keys, keyBytes, legValues, ttlSeconds, &mu, nil, nil, nil, sent, &refused, call)
						// Issue #2308: after the passes, so the claim sees
						// what the retry pass sent and does not send it
						// again, and only the keys whose primary stored them.
						if len(refused) > 0 && c.settledUnlessClosing(acknowledged.passesDone) {
							if followed := acknowledged.followedUp(refused); len(followed) > 0 {
								c.sendKeysToAddedOwners(call, slot, namespace, followed, keyBytes, legValues, ttlSeconds, sent)
							}
						}
					}(name, batch, legValues)
					continue
				}
				c.mu.Unlock()
				<-c.backgroundReplicaSem
			default:
			}
		}

		wg.Add(1)
		go func(name string, batch *ownerBatch) {
			defer wg.Done()
			c.runMultiSetLeg(namespace, name, batch.indices, batch.isPrimary,
				keys, keyBytes, valueBytes, ttlSeconds, &mu, &retry, stored, acknowledged, sent, refused, call)
		}(name, batch)
	}
	wg.Wait()
	return retry
}

// runMultiSetLeg dispatches one owner's `o` sub-batch and applies its
// result under mu: only primary-held keys can end up appended to
// *retry (retry is nil for a detached fire-and-forget replica leg,
// which by construction — see multiSetPass's pureReplica check — holds
// no primary key at all, so there is nothing for it to retry). Every
// replica-held key's failure or `W` is counted in
// Stats().ReplicaWriteFailures instead of affecting the caller's
// result, mirroring fanReplicas' own stance for single-key Set, and the
// keys it answered `W` are followed up (sendKeysToAddedOwners, issue
// #2308), like its unanswered keys when the leg failed on an owner the
// list has since dropped (issue #2332), after both passes: by SetManyBytes for an awaited leg, by the
// detached leg's goroutine for a detached one, and only for a key whose
// primary stored it (ackTracker.followedUp).
//
// A connection-level failure partway through this leg's (possibly
// chunked, see multiSetChunked) sub-batch is handled key by key rather
// than failing the whole leg: multiSetChunked always returns
// len(indices) entries, with the ones from chunks that never got a
// response left at the zero value (entry.ok == false, same as an
// explicit `W`) — so entries[i].ok alone tells whether that key was
// actually confirmed stored, independent of whether err is nil (issue
// #411; previously a connection failure on chunk N>1 discarded chunks
// 1..N-1's already-confirmed results here, both losing that
// information and overcounting Stats().ReplicaWriteFailures for
// replica-held keys that had, in fact, already succeeded).
func (c *Client) runMultiSetLeg(
	namespace []byte, name string, indices []int, isPrimary []bool,
	keys []string, keyBytes, valueBytes [][]byte, ttlSeconds int64,
	mu *sync.Mutex, retry *[]int, stored map[string]bool, acknowledged *ackTracker,
	sent []*sentOwners, refusedOut *[]int, call *writeCall,
) {
	groupKeys := make([][]byte, len(indices))
	groupValues := make([][]byte, len(indices))
	for i, idx := range indices {
		groupKeys[i] = keyBytes[idx]
		groupValues[i] = valueBytes[idx]
	}
	entries, err := c.multiSetChunked(name, namespace, groupKeys, groupValues, ttlSeconds, call.batchLegTo(name, namespace))
	// Issue #2332: a leg failed by the refresh that dropped this owner
	// counts its unanswered replica keys (those of chunks never sent
	// included) as refused.
	left := err != nil && c.leftTheList(name, err)

	// The keys this owner refused as a replica (issue #2308), handed back
	// through refusedOut and followed up once both passes are over: by
	// SetManyBytes for an awaited leg, by its own goroutine for a detached
	// one. Earlier, a key whose primary was retried would reach the added
	// owner twice, the retry pass not knowing of the follow-up's
	// acknowledgement.
	var refused []int
	mu.Lock()
	defer mu.Unlock()
	defer func() { *refusedOut = append(*refusedOut, refused...) }()
	for i, idx := range indices {
		if entries[i].ok {
			if acknowledged != nil {
				acknowledged.add(idx, name)
			}
			if isPrimary[i] && stored != nil {
				stored[keys[idx]] = true
				acknowledged.markStored(idx)
			}
			continue
		}
		if !isPrimary[i] {
			c.stats.replicaWriteFailures.Add(1)
			// An `O` entry is `S` or `W`: one that is neither was never
			// answered.
			if entries[i].wrongNode || left {
				refused = append(refused, idx)
			}
			continue
		}
		// A primary position with no answer at all (the leg's connection
		// failed before this chunk was answered) is unreachable; one that
		// answered `W` is not — see ackTracker.
		if acknowledged != nil {
			acknowledged.markPrimary(idx, entries[i].wrongNode, err)
			if entries[i].lost {
				acknowledged.markLost(idx)
			}
		}
		if retry != nil {
			*retry = append(*retry, idx)
		}
	}
}

// Incr atomically adds delta to key's stored counter value and returns
// the result; ok is false when the key is missing or expired (the same
// "not found" shape GetBytes returns). delta may be negative — Decr is
// just Incr with delta negated, there is no separate wire opcode. Returns
// ErrNotNumeric (matched with errors.Is) when the stored value isn't a
// signed decimal int64, or applying delta would overflow one.
//
// INCR is exactly as volatile as Set: LRU eviction and TTL expiry reclaim
// an incremented value like any other entry, so this is a fit for rate
// limiting or approximate counters, not durable counts (billing,
// inventory).
//
// In a cluster, only the key's primary owner actually runs the increment;
// replicas receive the primary's literal resulting value (as an ordinary
// Set) rather than replaying the increment themselves — see incr's own
// doc comment for why.
//
// Incr/Decr are at-least-once, not exactly-once (issue #225): unlike
// Get/Set/Delete, INCR is not idempotent, so it is never resent once its
// request may have reached the primary — a connection failure at that
// point returns ErrConnectionLost instead of silently retrying, since
// resending could double-apply delta. The request is only retried
// (transparently, via a redial) when it provably never left this
// process — e.g. a connection that went idle and was closed by the
// server before this call reused it. A caller that gets
// ErrConnectionLost from Incr/Decr cannot tell whether the increment was
// applied; the caller must decide whether to retry (accepting a possible
// double-apply) or treat the outcome as unknown.
//
// Incompatible with Config.Compress (issue #321): returns
// ErrCompressIncompatible immediately, before any I/O, on a client
// constructed with Compress enabled — see ErrCompressIncompatible.
func (c *Client) Incr(key string, delta int64) (value int64, ok bool, err error) {
	return c.incrNS(nil, key, delta)
}

// Decr is Incr with delta negated — a thin convenience wrapper; it sends
// exactly the same `i` wire opcode as Incr, never a separate one. Returns
// ErrInvalidArgument (issue #182) for delta == math.MinInt64, which has
// no valid int64 negation — see negateDecrDelta. Also incompatible with
// Config.Compress (issue #321) — see Incr.
func (c *Client) Decr(key string, delta int64) (value int64, ok bool, err error) {
	negated, err := negateDecrDelta(delta)
	if err != nil {
		return 0, false, err
	}
	return c.incrNS(nil, key, negated)
}

// negateDecrDelta negates delta for Decr (shared by *Client and
// *Namespace), rejecting math.MinInt64 (issue #182): two's complement has
// no positive int64 large enough to represent |math.MinInt64|
// (math.MaxInt64 is one short), so negating it silently wraps back to
// math.MinInt64 itself — turning a decrement into the largest possible
// increment instead of failing loudly. Caught here, before any I/O,
// mirroring the Java and Rust SDKs' own rejection of this value.
func negateDecrDelta(delta int64) (int64, error) {
	if delta == math.MinInt64 {
		return 0, invalidArgument("nanocached: decr delta must not be math.MinInt64, which has no valid int64 negation")
	}
	return -delta, nil
}

// incrNS is Incr scoped to namespace — the internal (namespace, key)
// entry point a *Namespace handle's Incr/Decr forward to, mirroring
// getBytesNS/setBytesNS/deleteNS.
func (c *Client) incrNS(namespace []byte, key string, delta int64) (value int64, ok bool, err error) {
	if c.compress {
		return 0, false, ErrCompressIncompatible
	}
	if err := validateKey(namespace, key); err != nil {
		return 0, false, err
	}
	if err := c.beforeOperationOnFreshList(); err != nil {
		return 0, false, err
	}
	keyBytes := []byte(key)
	call := c.beginWrite(namespace, keyBytes)
	defer call.end()
	err = c.withClusterRetryNonIdempotent(func() error {
		v, o, incrErr := c.incr(call, namespace, keyBytes, delta)
		value, ok = v, o
		return incrErr
	})
	call.settle(ok || call.unsure)
	return value, ok, err
}

// incr drives Incr/Decr's routing (issue #129) — deliberately NOT
// writeWith()'s "run the same op against every owner" pattern. INCR runs
// against the primary owner ONLY; only once that succeeds is the
// primary's literal resulting value (+ TTL) fanned out to the remaining
// owners as an ordinary Set (fanReplicas — the same best-effort,
// fire-and-forget-aware machinery writeWith() itself uses for its replica
// legs). Replaying `i` on a replica instead would let it drift from the
// primary — e.g. an earlier replica-leg write silently dropped (client-side
// replication swallows replica failures by design), or the replica
// separately evicting and resetting the key — whereas forwarding the
// absolute result keeps every replica byte-identical to the primary
// (server.rs's own migration/decommission-handoff logic follows the same
// rule). A miss (`N`) or a not-numeric/overflow answer (`T`) is returned
// as-is without touching any replica — nothing was written.
func (c *Client) incr(call *writeCall, namespace, key []byte, delta int64) (value int64, ok bool, err error) {
	var raw []byte
	var ttlSeconds int64
	primaryOp := call.tracked(func(conn *connection) error {
		r, t, o, incrErr := conn.incrNS(namespace, key, delta)
		raw, ttlSeconds, ok = r, t, o
		return incrErr
	})

	c.mu.Lock()
	single := c.ring == nil
	c.mu.Unlock()

	var primaryErr error
	if single {
		primaryErr = c.applyNonIdempotent("", primaryOp)
	} else {
		names := c.ownerNames(namespace, key)
		if len(names) == 0 {
			return 0, false, connectionLost("no owner is reachable for this key", nil)
		}
		call.primary = names[0]
		primaryErr = c.applyNonIdempotent(names[0], primaryOp)
		if primaryErr == nil && ok {
			call.reached(names[0])
			call.settle(true)
			c.fanReplicas(call, namespace, key, newSentOwners(names), names[1:], func(conn *connection, admit func() bool) error {
				return conn.setNS(namespace, key, raw, ttlSeconds, admit)
			}).finish(true)
		}
	}
	if primaryErr != nil || !ok {
		return 0, ok, primaryErr
	}

	value, err = parseIncrValue(raw)
	return value, ok, err
}

// parseIncrValue parses an `I` response's <value> body — decimal ASCII
// int64, the same grammar as the request's own <delta> (appendIncrFrame)
// — into the value Incr/Decr return. A parse failure here means the
// server's own response violated its own wire contract; wrapped as
// ErrProtocol exactly like any other malformed frame.
func parseIncrValue(raw []byte) (int64, error) {
	value, err := parseCounterValue(string(raw))
	if err != nil {
		return 0, protocolError(fmt.Sprintf("invalid incr value in response: %q", raw))
	}
	return value, nil
}

// clearNS drops every entry in namespace across every node — the same
// internal entry point a *Namespace handle's Clear forwards to (issue
// #106). A nil/empty namespace clears the default namespace; it is never
// rejected, matching getBytesNS/setBytesNS/deleteNS's own namespace("")
// rule. A namespace so large it alone would exceed maxRequestBytes is
// rejected client-side (issue #228) — a clear frame carries no key, so
// unlike validateKey/validateKeyAndValue there is nothing else to bound
// it against.
func (c *Client) clearNS(namespace []byte) error {
	if err := validateNamespaceForClear(namespace); err != nil {
		return err
	}
	if err := c.beforeOperationOnFreshList(); err != nil {
		return err
	}
	call := c.beginClear(func(written string) bool { return written == string(namespace) })
	defer call.end()
	return c.clearFanout(call, func(conn *connection, admit func() bool) error {
		return conn.clear(namespace, admit)
	})
}

// ClearAll drops every namespace across every node, the default one
// included (issue #106's `F`). Unlike Get/Set/Delete this touches the
// whole keyspace at once, so there is no Namespace-scoped equivalent
// beyond Namespace.Clear (one namespace) — see clearFanout for the
// fan-out and failure semantics both share.
func (c *Client) ClearAll() error {
	if err := c.beforeOperationOnFreshList(); err != nil {
		return err
	}
	call := c.beginClear(func(string) bool { return true })
	defer call.end()
	return c.clearFanout(call, func(conn *connection, admit func() bool) error {
		return conn.clearAll(admit)
	})
}

// clearFanout runs op (a `c`/`F` request already bound to its namespace
// or lack thereof) against every node the client currently knows about.
// Unlike Get/Set/Delete a clear isn't key-addressed — there's no HRW
// owner ranking to pick a primary/replica split from, no `W` ever
// answers, and a namespace's keys are spread over every member node by
// rendezvous hashing — so it fans out to the whole membership rather
// than a per-key owner list (docs/protocol.html's "c / F"). In single
// mode there is only ever the one node to send it to.
//
// Success requires every node to ack `C`. On any failure (connection
// error, no/invalid ack, timeout) the node list is refreshed once — the
// same refresh path W / a dead primary uses elsewhere — and every node
// of the *refreshed* list (which may differ: a node can have joined or
// left) is retried once more. Because clear is idempotent, replaying it
// against nodes that already succeeded in the first round is harmless. A
// second round of failures raises ErrConnectionLost naming the
// still-failing node(s) — this must never silently succeed on a partial
// clear, so unlike replica writes there is no swallowing here.
func (c *Client) clearFanout(call *writeCall, op func(conn *connection, admit func() bool) error) error {
	c.mu.Lock()
	single := c.ring == nil
	c.mu.Unlock()
	if single {
		return c.applyReconnecting("", func(conn *connection) error { return op(conn, nil) })
	}

	if failed := c.clearRound(call, op); len(failed) > 0 {
		c.maybeRefresh(true)
		if failed := c.clearRound(call, op); len(failed) > 0 {
			sort.Strings(failed)
			return connectionLost(
				fmt.Sprintf("clear failed on node(s): %s", strings.Join(failed, ", ")), nil)
		}
	}
	return nil
}

// clearRound sends op to every currently known member concurrently (each
// leg gets applyReconnecting's own one-shot redial-and-retry, exactly
// like a replica write leg), returning the names of the ones that still
// failed after that — nil on full success.
func (c *Client) clearRound(call *writeCall, op func(conn *connection, admit func() bool) error) []string {
	c.mu.Lock()
	names := make([]string, 0, len(c.members))
	for name := range c.members {
		names = append(names, name)
	}
	c.mu.Unlock()

	var mu sync.Mutex
	var failed []string
	var wg sync.WaitGroup
	wg.Add(len(names))
	for _, name := range names {
		go func(name string) {
			defer wg.Done()
			if err := c.applyReconnecting(name, func(conn *connection) error { return op(conn, call.legTo(name)) }); err != nil {
				mu.Lock()
				failed = append(failed, name)
				mu.Unlock()
			}
		}(name)
	}
	wg.Wait()
	return failed
}

// ── namespaces (issue #105) ──────────────────────────────────────────

// Namespace is a lightweight handle scoping Get/GetBytes/Set/SetBytes/
// Delete/Clear to one namespace: the same key name in two different
// namespaces — or in a namespace versus the default, unnamespaced
// keyspace — names two independent cache entries (docs/protocol.html's
// "g / s / d — namespaced get, set, delete" and "c / F — clear a
// namespace, flush everything"). Obtained from Client.Namespace.
//
// A Namespace does no networking of its own and holds no connections: it
// is cheap to create, shares the Client's connections, and every method
// simply forwards to the Client's own internal (namespace, key) entry
// points (getBytesNS/setBytesNS/deleteNS/clearNS) — routing (HRW over
// (ns,key), see hashring.go), replication fan-out, hedged reads, W
// refresh-and-retry, response tags, and value compression all apply
// exactly as they do to the Client's own namespace-less methods. It
// becomes invalid — every method returns ErrClosed — the moment the
// underlying Client is closed; a Namespace has no Close of its own to
// call. Safe for concurrent use, like Client itself.
type Namespace struct {
	client    *Client
	namespace []byte
	name      string
}

// Namespace returns a handle scoping every operation to ns (issue #105).
// ns is UTF-8 encoded. ns == "" returns a handle equivalent to the
// Client itself — legacy G/S/D frames, the same key placement as before
// namespaces existed — so namespace("") is never rejected; it exists so
// callers that generically pick a namespace at runtime don't need a
// special case for "no namespace".
func (c *Client) Namespace(ns string) *Namespace {
	return &Namespace{client: c, namespace: []byte(ns), name: ns}
}

// Name returns the namespace this handle scopes operations to (empty
// for the default namespace) — surfaced for the framework adapters
// layered on top of namespaces (issues #107/#108), which need to know
// which namespace a handle they were given addresses.
func (n *Namespace) Name() string { return n.name }

// Get returns key's value, within this namespace, as a string; ok is
// false when the key is missing. See Client.Get.
func (n *Namespace) Get(key string) (value string, ok bool, err error) {
	raw, ok, err := n.GetBytes(key)
	if err != nil || !ok {
		return "", ok, err
	}
	return string(raw), true, nil
}

// GetBytes returns key's raw value within this namespace; ok is false
// when the key is missing. See Client.GetBytes.
func (n *Namespace) GetBytes(key string) (value []byte, ok bool, err error) {
	return n.client.getBytesNS(n.namespace, key)
}

// GetWithToken returns key's raw value together with a CasToken, within
// this namespace. See Client.GetWithToken.
func (n *Namespace) GetWithToken(key string) (value []byte, token CasToken, ok bool, err error) {
	return n.client.getBytesWithTokenNS(n.namespace, key)
}

// Set stores the string value under key within this namespace. See
// Client.Set.
func (n *Namespace) Set(key, value string, ttlSeconds int64) error {
	return n.SetBytes(key, []byte(value), ttlSeconds)
}

// SetBytes stores the raw value under key within this namespace. See
// Client.SetBytes.
func (n *Namespace) SetBytes(key string, value []byte, ttlSeconds int64) error {
	return n.client.setBytesNS(n.namespace, key, value, ttlSeconds)
}

// Delete removes key within this namespace, reporting whether it existed
// before this call. See Client.Delete.
func (n *Namespace) Delete(key string) (existed bool, err error) {
	return n.client.deleteNS(n.namespace, key)
}

// GetMany returns every requested key's value, within this namespace,
// as a string. See Client.GetMany.
func (n *Namespace) GetMany(keys []string) (map[string]string, error) {
	raw, err := n.GetManyBytes(keys)
	if raw == nil {
		return nil, err
	}
	values := make(map[string]string, len(raw))
	for key, value := range raw {
		values[key] = string(value)
	}
	return values, err
}

// GetManyBytes returns every requested key's raw value within this
// namespace. See Client.GetManyBytes.
func (n *Namespace) GetManyBytes(keys []string) (map[string][]byte, error) {
	return n.client.getManyNS(n.namespace, keys)
}

// SetMany stores every value under its key within this namespace. See
// Client.SetMany.
func (n *Namespace) SetMany(values map[string]string, ttlSeconds int64) (map[string]bool, error) {
	raw := make(map[string][]byte, len(values))
	for key, value := range values {
		raw[key] = []byte(value)
	}
	return n.SetManyBytes(raw, ttlSeconds)
}

// SetManyBytes stores every raw value under its key within this
// namespace. See Client.SetManyBytes.
func (n *Namespace) SetManyBytes(values map[string][]byte, ttlSeconds int64) (map[string]bool, error) {
	return n.client.setManyNS(n.namespace, values, ttlSeconds)
}

// Incr atomically adds delta to key's stored counter value within this
// namespace and returns the result; ok is false when the key is missing.
// See Client.Incr, including its Config.Compress incompatibility
// (issue #321).
func (n *Namespace) Incr(key string, delta int64) (value int64, ok bool, err error) {
	return n.client.incrNS(n.namespace, key, delta)
}

// Decr is Incr with delta negated, within this namespace. See Client.Decr.
func (n *Namespace) Decr(key string, delta int64) (value int64, ok bool, err error) {
	negated, err := negateDecrDelta(delta)
	if err != nil {
		return 0, false, err
	}
	return n.client.incrNS(n.namespace, key, negated)
}

// Clear drops every entry in this namespace across every node (issue
// #106) — see Client.ClearAll to flush every namespace at once, default
// included. namespace("")'s Clear clears the default namespace; it is
// never rejected.
func (n *Namespace) Clear() error {
	return n.client.clearNS(n.namespace)
}

// PutIfAbsent stores value under key within this namespace only if the
// key is currently absent. See Client.PutIfAbsent.
func (n *Namespace) PutIfAbsent(key string, value []byte, ttlSeconds int64) (bool, error) {
	return n.client.putIfAbsentNS(n.namespace, key, value, ttlSeconds)
}

// ReplaceIfPresent stores value under key within this namespace only if
// the key currently holds any value. See Client.ReplaceIfPresent.
func (n *Namespace) ReplaceIfPresent(key string, value []byte, ttlSeconds int64) (bool, error) {
	return n.client.replaceIfPresentNS(n.namespace, key, value, ttlSeconds)
}

// Replace stores newValue under key within this namespace only if the
// key's current content digest matches token. See Client.Replace.
func (n *Namespace) Replace(key string, token CasToken, newValue []byte, ttlSeconds int64) (bool, error) {
	return n.client.replaceNS(n.namespace, key, token, newValue, ttlSeconds)
}

// DeleteIfMatches removes key within this namespace only if its current
// content digest matches token. See Client.DeleteIfMatches.
func (n *Namespace) DeleteIfMatches(key string, token CasToken) (bool, error) {
	return n.client.deleteIfMatchesNS(n.namespace, key, token)
}

// Close is idempotent; later Get/Set/Delete return ErrClosed. Calling
// Close a second time is harmless but warns to stderr — it usually
// signals the caller lost track of this client's lifecycle.
func (c *Client) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		fmt.Fprintln(os.Stderr, "nanocached: close() called again on an already-closed client")
		return
	}
	c.closed = true
	close(c.stopKeepalive)
	close(c.closing)
	c.mu.Unlock()
	// Fire-and-forget replica writes: give background replica writes (if any) a chance
	// to finish before their connections are torn out from under them.
	// Bounded by maxInFlightBackgroundReplicaWrites, so this is a short
	// wait in practice.
	c.backgroundReplicaWG.Wait()
	// Hedged reads: same drain contract for hedging's losing legs (issue
	// #64) — left running to completion rather than cancelled (see
	// readHedged), so Close() waits for them too before tearing down
	// connections out from under them.
	c.hedgedReadsWG.Wait()
	// issue #192: wait for the keepalive goroutine to actually exit (it
	// observes c.stopKeepalive above and returns), not just for it to be
	// signalled — otherwise teardown() below could close a connection
	// while a ping against it is still in flight.
	c.keepaliveWG.Wait()
	c.teardown()
}

func (c *Client) teardown() {
	// Issue #1214: close outside c.mu. A TLS connection's close sends a
	// close_notify alert with a write deadline of up to 5 s, so a peer
	// that stopped reading would otherwise hold every Client operation
	// (all of which take c.mu to route) for that long.
	c.mu.Lock()
	toClose := make([]*connection, 0, len(c.members)+1)
	if c.single != nil {
		toClose = append(toClose, c.single)
	}
	for _, m := range c.members {
		toClose = append(toClose, m.connection)
	}
	toClose = append(toClose, c.retiring...)
	c.retiring = nil
	c.mu.Unlock()
	for _, open := range toClose {
		open.close()
	}
}

// ── ルーティングと複製 ────────────────────────────────────────────

func (c *Client) beforeOperation() error {
	if c.IsClosed() {
		return ErrClosed
	}
	c.refreshIfStale()
	return nil
}

func (c *Client) beforeTouch(ttlSeconds int64) error {
	if ttlSeconds == 0 {
		return c.beforeOperationOnFreshList()
	}
	return c.beforeOperation()
}

func (c *Client) beforeOperationOnFreshList() error {
	if c.IsClosed() {
		return ErrClosed
	}
	c.maybeRefresh(false)
	return nil
}

// withClusterRetry runs the operation; on a W answer (stale routing) or a
// connection-level failure that exhausted the current ranking (e.g. the
// key's primary died), it forces a node-list refresh and retries the
// whole operation once against the fresh ranking. The retry window for a
// dead node is therefore bounded by discovery's liveness timeout. A
// second failure after a fresh refresh propagates.
//
// Only for an idempotent operation (Get/Set/Delete/Clear/batched
// get-set) — replaying the whole operation, `i`/`k`/`x` included, is not
// safe; see withClusterRetryNonIdempotent below (issue #225).
func (c *Client) withClusterRetry(operation func() error) error {
	err := operation()
	if err == nil || (!errors.Is(err, ErrWrongNode) && !errors.Is(err, ErrConnectionLost)) {
		return err
	}
	c.mu.Lock()
	clustered := c.ring != nil
	c.mu.Unlock()
	if !clustered {
		return err
	}
	c.maybeRefresh(true)
	return operation()
}

// withClusterRetryNonIdempotent is withClusterRetry's counterpart for
// Incr/Decr, PutIfAbsent/ReplaceIfPresent/Replace, and DeleteIfMatches
// (issue #225). A stale-routing failure (ErrWrongNode) is retried exactly
// like withClusterRetry's own — the primary flatly rejected the request
// without acting on it, so nothing was applied and replaying after a
// refresh is safe. A connection-level failure (ErrConnectionLost) only
// retries the whole operation — which re-picks the primary from a
// refreshed ranking and would resend `i`/`k`/`x` — when it is also
// marked errRequestNotSent: applyNonIdempotent already gave the request
// one safe redial-and-retry at the connection layer, so an
// ErrConnectionLost still carrying that marker here means even the
// retried attempt never reached the wire (e.g. the redial itself
// failed), and trying again after a full node-list refresh remains safe.
// Once the marker is gone — the request may have reached and been
// executed by the primary — retrying here would risk exactly the same
// double-apply this whole issue is about, so it is surfaced as-is.
func (c *Client) withClusterRetryNonIdempotent(operation func() error) error {
	err := operation()
	if err == nil {
		return err
	}
	retryable := errors.Is(err, ErrWrongNode) ||
		(errors.Is(err, ErrConnectionLost) && errors.Is(err, errRequestNotSent))
	if !retryable {
		return err
	}
	c.mu.Lock()
	clustered := c.ring != nil
	c.mu.Unlock()
	if !clustered {
		return err
	}
	c.maybeRefresh(true)
	return operation()
}

// ownerNames returns (namespace, key)'s owners in rank order (issue
// #105: HRW routing takes the namespace into account — see
// hashRing.OwnersNS). A nil/empty namespace routes exactly as before
// namespaces existed.
func (c *Client) ownerNames(namespace, key []byte) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ring == nil {
		return nil
	}
	return c.ring.OwnersNS(namespace, key, c.replication)
}

// applyReconnecting runs op against the slot's connection, retrying once
// on a connection-level failure: a socket only learns of a peer FIN (e.g.
// the server's 60s idle timeout) on I/O, so lazy reconnect-on-use means
// the failed request poisons the connection, the redial replaces it, and
// the operation runs again. Safe because Get/Set/Delete (and Clear/
// ClearAll, and the multi-get/multi-set chunks) are idempotent — op may
// genuinely run twice against the server. slot is "" in single mode.
//
// Do NOT use this for a non-idempotent op (Incr/Decr, PutIfAbsent/
// ReplaceIfPresent/Replace, DeleteIfMatches) — see applyNonIdempotent
// below (issue #225), which retries only when the request provably never
// reached the server.
//
// A malformed/unexpected response frame (ErrProtocol) poisons the
// connection exactly the same way a genuine I/O failure does (see
// connection.poison and readLoop) — only the error TYPE surfaced to a
// caller differs between the two, not the "this connection is dead,
// discard it" mechanics — so it gets the same retry-via-redial treatment
// here as ErrConnectionLost.
func (c *Client) applyReconnecting(slot string, op func(*connection) error) error {
	conn, err := c.slotConnection(slot)
	if err != nil {
		return err
	}
	if err := op(conn); err != nil {
		if !errors.Is(err, ErrConnectionLost) && !errors.Is(err, ErrProtocol) {
			return err
		}
		// A request timeout is not the idle-FIN case this retry exists
		// for: the peer accepted the frame and simply never answered
		// within the request deadline, so a redial-and-resend would most
		// likely stall for another full deadline — see errRequestTimedOut.
		if errors.Is(err, errRequestTimedOut) {
			return err
		}
		// An `En` is the node refusing the request itself (a command it
		// does not know, one too large or malformed): the same frame on a
		// fresh connection is refused the same way.
		if errors.Is(err, errServerRejected) {
			return err
		}
		conn, redialErr := c.slotConnection(slot)
		if redialErr != nil {
			return redialErr
		}
		return op(conn)
	}
	return nil
}

// applyNonIdempotent is applyReconnecting's counterpart for Incr/Decr,
// PutIfAbsent/ReplaceIfPresent/Replace, and DeleteIfMatches (issue #225):
// their `i`/`k`/`x` frames are not safe to resend once the server may
// already have executed them — a resent increment would double-apply its
// delta, and a resent CAS that had already succeeded would come back as
// a mismatch. It retries via redial exactly like applyReconnecting
// (covering the same idle-FIN case its doc comment describes), but ONLY
// when connection.attemptRequest classified the failure as
// errRequestNotSent (see errors.go) — the request's bytes never left
// this process, so the server never had a chance to run it. Once a
// request's frame has actually been written, any later failure
// (ErrConnectionLost or ErrProtocol) is returned to the caller as-is:
// the operation may already be applied at the primary, so this
// deliberately does not retry — see Incr/Replace/DeleteIfMatches' own
// doc comments for the resulting at-least-once caveat. A failure to obtain
// a connection at all — a dial that failed, on the first attempt or on the
// redial — wrote no frame, so it is marked errRequestNotSent too (as
// applyExpiring does): withClusterRetryNonIdempotent then refreshes the
// node list and reroutes instead of surfacing a dial error for a primary
// that discovery has already dropped.
func (c *Client) applyNonIdempotent(slot string, op func(*connection) error) error {
	conn, err := c.slotConnection(slot)
	if err != nil {
		return notSentIfLost(err)
	}
	if err := op(conn); err != nil {
		if !errors.Is(err, errRequestNotSent) || errors.Is(err, errRequestTimedOut) {
			return err
		}
		conn, redialErr := c.slotConnection(slot)
		if redialErr != nil {
			return notSentIfLost(redialErr)
		}
		return op(conn)
	}
	return nil
}

// applyExpiring is applyNonIdempotent's counterpart for a touch with
// ttlSeconds == 0 (issue #901): that touch expires the entry, so a resend
// after the node already applied it (reply lost) would find the key gone —
// Touch would answer false for a key that existed and GetAndTouch would
// report a miss and lose the value the first attempt consumed. It resends
// exactly as applyNonIdempotent does (only a request marked
// errRequestNotSent, once, after a redial), and additionally marks a
// failure to obtain a connection at all — a dial that failed, a slot that
// is gone — as not sent: no frame was written, so a retry after a node-list
// refresh stays safe, which withClusterRetryNonIdempotent and
// multiTouchPass key on. An `En` is not marked: the node refused the
// request.
func (c *Client) applyExpiring(slot string, op func(*connection) error) error {
	conn, err := c.slotConnection(slot)
	if err != nil {
		return notSentIfLost(err)
	}
	if err := op(conn); err != nil {
		if !errors.Is(err, errRequestNotSent) || errors.Is(err, errRequestTimedOut) {
			return err
		}
		conn, redialErr := c.slotConnection(slot)
		if redialErr != nil {
			return notSentIfLost(redialErr)
		}
		return op(conn)
	}
	return nil
}

// notSentIfLost marks a connection-level failure that happened before any
// frame was written (see applyExpiring) as errRequestNotSent, leaving every
// other error as it was.
func notSentIfLost(err error) error {
	if errors.Is(err, ErrConnectionLost) && !errors.Is(err, errRequestNotSent) {
		return notSent(err)
	}
	return err
}

// read drives the owner walk and error policy; op returns its outcome
// directly (rather than writing into variables the caller captured) so
// that readHedged below can run several legs concurrently without racing
// on shared state. An ErrWrongNode ends the walk, so that the caller
// refreshes the node list; afterRefresh (the retry on the refreshed list)
// moves on to the next owner instead: a node restarted on the address of
// the owner the list still names answers `W` while a replica holds the key.
func (c *Client) read(namespace, key []byte, afterRefresh bool, op func(*connection) ([]byte, bool, error)) (value []byte, ok bool, askedFirst string, err error) {
	c.mu.Lock()
	single := c.ring == nil
	c.mu.Unlock()
	if single {
		value, ok, err = c.readFromOwner("", op)
		return value, ok, "", err
	}

	names := c.ownerNames(namespace, key)
	if len(names) == 0 {
		return nil, false, "", connectionLost("no owner is reachable for this key", nil)
	}
	if c.readHedgeAfter > 0 && len(names) > 1 {
		value, ok, err = c.readHedged(names, afterRefresh, op)
		return value, ok, names[0], err
	}

	// Owners in rank order; fall through only when an owner gave no
	// answer — a replica hedges against a dead holder, not a miss.
	var lastError error
	for _, name := range names {
		v, o, err := c.readFromOwner(name, op)
		if err == nil {
			return v, o, names[0], nil
		}
		if errors.Is(err, ErrWrongNode) && !afterRefresh {
			return nil, false, names[0], err
		}
		if !errors.Is(lastError, ErrWrongNode) || errors.Is(err, ErrClosed) {
			lastError = err
		}
	}
	return nil, false, names[0], lastError
}

// readFromOwner runs op against one owner slot via applyReconnecting
// (reconnecting once on a connection-level failure), returning its
// outcome directly. Used both by read()'s sequential walk and by each
// concurrent leg of readHedged, so every caller gets its own private
// value/ok/err rather than writing into state shared across goroutines.
func (c *Client) readFromOwner(slot string, op func(*connection) ([]byte, bool, error)) (value []byte, ok bool, err error) {
	err = c.applyReconnecting(slot, func(conn *connection) error {
		var opErr error
		value, ok, opErr = op(conn)
		return opErr
	})
	return value, ok, err
}

// readHedged implements hedged reads (issue #64): one slow — not dead —
// owner otherwise bounds every read that touches it at its full RTT,
// since the sequential walk in read() only moves on to the next owner
// when the current one *fails*. Here the read starts at the primary
// (names[0]); if it hasn't answered within readHedgeAfter the same read
// is also sent to the next owner (and so on, one more owner per
// interval, until every owner is in flight). The first answer decides:
//
//   - a hit (ok==true) from any owner is final;
//   - the primary's answer (names[0]) is final even when it's a miss —
//     a replica's miss is merely provisional (it may simply lack the
//     copy) and does not finalize the read on its own;
//   - a connection-level failure (or any error other than ErrWrongNode)
//     hedges onward immediately (no wait for the interval, even while
//     other legs are still in flight) and is remembered as the last
//     error;
//   - ErrWrongNode propagates exactly as read()'s sequential path does,
//     and afterRefresh hedges onward like a failure.
//
// If every owner answers with a miss or fails, but at least one
// non-primary owner's answer was a clean miss, the read is accepted as a
// miss overall — mirroring the Python SDK exactly (there is no positive
// evidence the key exists on any owner that actually answered). Only when
// no owner ever produced even a provisional miss does the last error
// propagate.
//
// An owner with hedgeSuspectLateLegs late legs outstanding is tried last
// (demoteSilentOwners), while the primary stays the owner whose miss is
// final.
//
// Losing legs are never cancelled — cancelling mid-write would poison a
// shared connection (see connection.request) — they run to completion
// detached, their outcome discarded, tracked on hedgedReadsWG so Close()
// waits for them exactly like a fire-and-forget replica write.
func (c *Client) readHedged(names []string, afterRefresh bool, op func(*connection) ([]byte, bool, error)) (value []byte, ok bool, err error) {
	type legResult struct {
		index int
		value []byte
		ok    bool
		err   error
	}

	// A miss is final only from the key's primary, which is tracked by
	// name: names below may put a silent owner last.
	primaryName := names[0]
	names = c.demoteSilentOwners(names)

	results := make(chan legResult, len(names))
	// legState[i] is 0 while leg i runs, 1 once it has been counted as late,
	// 2 when it has finished; the swap on finish and the CAS on counting
	// make exactly one of them responsible for the count.
	legState := make([]atomic.Int32, len(names))
	// detachState[i] is the same for the detached count
	// (hedgedReadsDetached): 0 while leg i runs attached to this read, 1
	// once the read returned and left it running, 2 when it has finished.
	detachState := make([]atomic.Int32, len(names))
	// start registers a leg on hedgedReadsWG and launches it, reporting
	// whether it actually started. c.closed is rechecked under c.mu
	// immediately before the Add — Close() flips closed under the same
	// lock before it ever calls hedgedReadsWG.Wait(), so this guarantees
	// every Add happens-before that Wait (mirrors the identical guard on
	// backgroundReplicaWG in writeWithValue() and tryReadRepair()); without it, a
	// leg starting exactly as Close() observes the counter at zero could
	// race sync.WaitGroup's Add/Wait and panic. A refused start fails the
	// read with ErrClosed, exactly what any operation racing Close() gets,
	// for a hedge leg as for the primary leg (as in the other SDKs): the
	// legs already in flight are left to finishHedge, and Close() drains
	// them. No new work starts on connections teardown is about to close.
	start := func(index int) bool {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return false
		}
		c.hedgedReadsWG.Add(1)
		c.mu.Unlock()
		go func() {
			defer c.hedgedReadsWG.Done()
			v, o, e := c.readFromOwner(names[index], op)
			if legState[index].Swap(2) == 1 {
				c.releaseLateHedgeLeg(names[index])
			}
			if detachState[index].Swap(2) == 1 {
				c.hedgedReadsDetached.Add(-1)
			}
			results <- legResult{index: index, value: v, ok: o, err: e}
		}()
		return true
	}

	// finishHedge decides what happens to a hedged read's still-pending
	// losing legs once its outcome is decided (issue #276), mirroring the
	// Python SDK's resolve_losers: under maxInFlightHedgeReadLosers legs
	// already left running by reads that returned (hedgedReadsDetached —
	// the legs of reads still in flight are not accumulation and do not
	// count, so a burst of concurrent reads cannot by itself force every
	// read to wait for its slow loser) they're simply left running, and
	// counted there until they finish: hedgedReadsWG already tracks them
	// for Close() to drain. At or past the cap, this call instead blocks
	// here draining their results off the channel before returning, so a
	// client issuing many concurrent hedged reads against a slow owner
	// can't accumulate an unbounded number of detached legs. The results
	// themselves are discarded either way — a loser's outcome was never
	// going to be used.
	finishHedge := func(pending, started int) {
		if pending == 0 {
			return
		}
		if int(c.hedgedReadsDetached.Load()) < maxInFlightHedgeReadLosers {
			for i := 0; i < started; i++ {
				if detachState[i].CompareAndSwap(0, 1) {
					c.hedgedReadsDetached.Add(1)
				}
			}
			return
		}
		for i := 0; i < pending; i++ {
			<-results
		}
	}

	if !start(0) {
		return nil, false, ErrClosed
	}
	pending := 1
	nextIndex := 1
	var lastError error
	replicaMissed := false

	// tryStartNext starts the next owner, if any remain. It reports false
	// only when the start was refused because the client is closing; the
	// read then returns ErrClosed (see start).
	tryStartNext := func() bool {
		if nextIndex >= len(names) {
			return true
		}
		if !start(nextIndex) {
			return false
		}
		pending++
		nextIndex++
		return true
	}

	for pending > 0 {
		// The hedge interval is waited out while there is another owner
		// to start, and once more for a leg not yet counted as late — the
		// last owner started has no owner after it, but its silence
		// counts like any other's. With every owner started and every leg
		// counted, only the legs are waited for.
		needTimer := nextIndex < len(names)
		for i := 0; !needTimer && i < nextIndex; i++ {
			needTimer = legState[i].Load() == 0
		}
		var timer *time.Timer
		var timeout <-chan time.Time
		if needTimer {
			timer = time.NewTimer(c.readHedgeAfter)
			timeout = timer.C
		}

		select {
		case res := <-results:
			if timer != nil {
				timer.Stop()
			}
			pending--
			switch {
			case res.err != nil:
				if errors.Is(res.err, ErrWrongNode) && !afterRefresh {
					// Remaining legs, if any, are left running (or, past
					// maxInFlightHedgeReadLosers, awaited synchronously
					// right here) by finishHedge — see its doc comment.
					finishHedge(pending, nextIndex)
					return nil, false, res.err
				}
				if !errors.Is(lastError, ErrWrongNode) || errors.Is(res.err, ErrClosed) {
					lastError = res.err
				}
				// A failed leg is replaced by the next owner, if any,
				// right away, even while other legs (a silent primary)
				// are still in flight.
				if !tryStartNext() {
					finishHedge(pending, nextIndex)
					return nil, false, ErrClosed
				}
			case res.ok || names[res.index] == primaryName:
				finishHedge(pending, nextIndex)
				return res.value, res.ok, nil
			default:
				// A non-primary clean miss: provisional only.
				replicaMissed = true
			}
			if pending == 0 && !tryStartNext() {
				return nil, false, ErrClosed
			}
		case <-timeout:
			// The hedge interval elapsed with no answer: every leg still
			// running is late; then one more owner, if any, without
			// waiting for the legs already in flight.
			for i := 0; i < nextIndex; i++ {
				if legState[i].CompareAndSwap(0, 1) {
					c.addLateHedgeLeg(names[i])
				}
			}
			if !tryStartNext() {
				finishHedge(pending, nextIndex)
				return nil, false, ErrClosed
			}
		}
	}

	if replicaMissed {
		return nil, false, nil
	}
	if lastError == nil {
		lastError = connectionLost("no owner is reachable for this key", nil)
	}
	return nil, false, lastError
}

// demoteSilentOwners returns names with the owners that have stopped
// answering (hedgeSuspectLateLegs late legs outstanding) moved to the end,
// order otherwise kept, in a new slice. names itself is returned unchanged
// when none, or all, of the owners are in that state: with no healthy owner
// to prefer there is nothing to reorder.
func (c *Client) demoteSilentOwners(names []string) []string {
	if c.lateHedgeTotal.Load() <= 0 {
		return names
	}
	c.lateHedgeMu.Lock()
	var silent map[string]bool
	for _, n := range names {
		if c.lateHedgeLegs[n] >= hedgeSuspectLateLegs {
			if silent == nil {
				silent = make(map[string]bool)
			}
			silent[n] = true
		}
	}
	c.lateHedgeMu.Unlock()
	if len(silent) == 0 || len(silent) == len(names) {
		return names
	}
	ordered := make([]string, 0, len(names))
	for _, n := range names {
		if !silent[n] {
			ordered = append(ordered, n)
		}
	}
	for _, n := range names {
		if silent[n] {
			ordered = append(ordered, n)
		}
	}
	return ordered
}

// addLateHedgeLeg counts one more late leg for the node.
func (c *Client) addLateHedgeLeg(name string) {
	c.lateHedgeMu.Lock()
	if c.lateHedgeLegs == nil {
		c.lateHedgeLegs = make(map[string]int32)
	}
	if n := c.lateHedgeLegs[name] + 1; n == 0 {
		delete(c.lateHedgeLegs, name)
	} else {
		c.lateHedgeLegs[name] = n
	}
	c.lateHedgeMu.Unlock()
	c.lateHedgeTotal.Add(1)
}

// releaseLateHedgeLeg removes the count addLateHedgeLeg added once the leg
// has finished, however it finished.
func (c *Client) releaseLateHedgeLeg(name string) {
	c.lateHedgeMu.Lock()
	if c.lateHedgeLegs == nil {
		c.lateHedgeLegs = make(map[string]int32)
	}
	if n := c.lateHedgeLegs[name] - 1; n == 0 {
		delete(c.lateHedgeLegs, name)
	} else {
		c.lateHedgeLegs[name] = n
	}
	c.lateHedgeMu.Unlock()
	c.lateHedgeTotal.Add(-1)
}

// writeValue is writeWith, under applyReconnecting, for an op that sends the caller's own value bytes
// (callerValue, nil when the op builds its own): op's third argument is what
// the leg must send in place of them, a private copy for a replica leg that
// may outlive this call — see fanReplicasValue. It is nil when op should use
// its own value.
func (c *Client) writeValue(call *writeCall, namespace, key, callerValue []byte, op func(conn *connection, primary bool, value []byte, admit func() bool) error) error {
	return c.writeWithValue(call, namespace, key, callerValue, op, c.applyReconnecting, false)
}

// writeWith runs op against every owner of the key; op's second argument
// reports whether this leg is the primary, whose outcome alone decides
// the operation's result — replica legs run on their own goroutines, so
// an op that captures outer variables must only write them when primary.
// The caller chooses the primary leg's send policy:
// applyReconnecting (resend after a connection loss, for an
// idempotent op) or applyExpiring (resend only a request that was never
// sent, for a touch that expires the entry — issue #901). The replica legs
// always keep applyReconnecting: a replica's outcome never decides the
// result, and replaying a delete or a touch there is harmless.
//
// replicasAfterPrimary (a delete, or a touch with ttlSeconds == 0, issue #934) sends the
// replica legs only once the primary has answered, the way Incr's result
// fan-out does, instead of concurrently with it. The plain `t ... 0` expires
// the entry on whoever receives it, so a replica touched before the primary
// failed or answered `W` would have consumed the value a reroute — which
// makes that replica the primary and asks it for the `G` form — then reports
// as a miss. A primary that could not be reached, or answered `W`, returns
// its error with no replica touched; the retry layer reroutes the whole
// operation, which runs this same shape again. The replicas are the key's
// other owners on the ring in force when the primary answered.
func (c *Client) writeWith(
	call *writeCall, namespace, key []byte,
	op func(conn *connection, primary bool, admit func() bool) error,
	applyPrimary func(slot string, op func(*connection) error) error,
	replicasAfterPrimary bool,
) error {
	return c.writeWithValue(call, namespace, key, nil, func(conn *connection, primary bool, _ []byte, admit func() bool) error {
		return op(conn, primary, admit)
	},
		applyPrimary, replicasAfterPrimary)
}

// writeWithValue is writeWith for an op that may send the caller's own value
// bytes — see writeValue.
func (c *Client) writeWithValue(
	call *writeCall, namespace, key, callerValue []byte,
	op func(conn *connection, primary bool, value []byte, admit func() bool) error,
	applyPrimary func(slot string, op func(*connection) error) error,
	replicasAfterPrimary bool,
) error {
	c.mu.Lock()
	single := c.ring == nil
	c.mu.Unlock()
	primaryOp := call.tracked(func(conn *connection) error { return op(conn, true, nil, call.legTo(call.primary)) })
	if single {
		return applyPrimary("", primaryOp)
	}

	names := c.ownerNames(namespace, key)
	if len(names) == 0 {
		return connectionLost("no owner is reachable for this key", nil)
	}
	call.primary = names[0]

	if replicasAfterPrimary {
		if err := applyPrimary(names[0], primaryOp); err != nil {
			return err
		}
		call.settle(true)
		others := c.ownersExcept(namespace, key, names[0])
		sent := newSentOwners(append([]string{names[0]}, others...))
		c.fanReplicasValue(call, namespace, key, sent, others, callerValue, func(conn *connection, value []byte, admit func() bool) error { return op(conn, false, value, admit) }).finish(true)
		return nil
	}

	// Fan out to the replicas concurrently with the primary write — see
	// fanReplicas for the failure/fire-and-forget semantics both this and
	// Incr's post-success result fan-out (issue #129) share.
	fan := c.fanReplicasValue(call, namespace, key, newSentOwners(names), names[1:], callerValue, func(conn *connection, value []byte, admit func() bool) error { return op(conn, false, value, admit) })
	// Deferred so a panicking primary leg still releases the detached legs.
	primaryOK := false
	defer func() { fan.finish(primaryOK) }()
	err := applyPrimary(names[0], primaryOp)
	primaryOK = err == nil
	if primaryOK {
		call.settle(true)
	}
	return err
}

// ownersExcept returns (namespace, key)'s owners on the ring in force now,
// without the node that already answered as primary (issue #934).
func (c *Client) ownersExcept(namespace, key []byte, answered string) []string {
	var rest []string
	for _, name := range c.ownerNames(namespace, key) {
		if name != answered {
			rest = append(rest, name)
		}
	}
	return rest
}

// fanReplicas runs op against every name in replicas (a key's non-primary
// owners) concurrently, without waiting for them — the returned
// *sync.WaitGroup lets the caller decide when (or whether) to wait. A
// failing leg never fails the caller's operation (client-side
// replication) and is counted in Stats().ReplicaWriteFailures so operators
// can spot silently degrading replication: a dead replica leaves the key
// under-replicated until the next node-list refresh, and one that answers
// `W` gets the follow-up described below.
//
// With FireAndForgetReplicas, up to maxInFlightBackgroundReplicaWrites legs
// run detached in the background instead — tracked on backgroundReplicaWG
// so Close() still drains them, but never added to the returned WaitGroup,
// so a caller that waits on it returns as soon as the legs it *is* waiting
// for are done (fire-and-forget replica writes). Past that cap, a leg
// falls back to the synchronous path below, exactly as with the option
// off.
//
// Shared by writeWith() (issue #105's replicated Set/Delete, which runs op
// concurrently with the primary leg) and incr()'s post-success result
// fan-out (issue #129's Incr/Decr, which calls this only after the primary
// already succeeded — see incr's own doc comment for why it fans out the
// literal result via Set instead of replaying `i`).
func (c *Client) fanReplicas(call *writeCall, namespace, key []byte, sent *sentOwners, replicas []string, op func(conn *connection, admit func() bool) error) *replicaFanout {
	return c.fanReplicasValue(call, namespace, key, sent, replicas, nil, func(conn *connection, _ []byte, admit func() bool) error { return op(conn, admit) })
}

// fanReplicasValue is fanReplicas for an op that sends the caller's own
// bytes, callerValue (nil when it sends none). A leg the call waits for reads
// those bytes while the call is still running, so op is handed nil and uses
// callerValue as it is. A detached leg can still be queued behind another
// write on its connection when the call returns and the caller reuses its
// slice, so it is handed a copy, made here before the goroutine starts and
// shared by every detached leg of this call.
//
// A leg that answers `W` (issue #2308), or fails with a connection error
// on a member the list no longer names (issue #2332, see leftTheList), is
// followed up with the same op
// once the primary's outcome is known (finish) and only if it succeeded: a
// detached one by its own goroutine, an awaited one by finish itself. sent holds every owner this call has sent
// the write to.
func (c *Client) fanReplicasValue(call *writeCall, namespace, key []byte, sent *sentOwners, replicas []string, callerValue []byte, op func(conn *connection, value []byte, admit func() bool) error) *replicaFanout {
	fan := &replicaFanout{c: c, call: call, namespace: namespace, key: key, sent: sent,
		op: func(conn *connection, admit func() bool) error { return op(conn, nil, admit) }, settled: make(chan struct{})}
	replicaWrite := func(replica string, value []byte, slot *backgroundSlot) {
		legOp := func(conn *connection, admit func() bool) error { return op(conn, value, admit) }
		if err := c.applyReconnecting(replica, func(conn *connection) error { return legOp(conn, call.legTo(replica)) }); err != nil && !errors.Is(err, errNotAdmitted) {
			c.stats.replicaWriteFailures.Add(1)
			// A connection error on a member the list has since dropped
			// stands in for its `W` (issue #2332).
			if errors.Is(err, ErrWrongNode) || c.leftTheList(replica, err) {
				if slot != nil {
					// Once the primary has answered, and not when it
					// failed: the retry reaches the added owners itself.
					if c.settledUnlessClosing(fan.settled) && fan.primaryOK.Load() {
						c.sendToAddedOwners(call, slot, namespace, key, sent, legOp)
					}
				} else {
					fan.refused.Store(true)
				}
			}
		}
	}
	var detachedValue []byte

	for _, name := range replicas {
		if c.fireAndForgetReplicas {
			select {
			case c.backgroundReplicaSem <- struct{}{}:
				// Register the background leg under c.mu, rechecking
				// c.closed: Close() sets c.closed under the same lock and
				// only then calls backgroundReplicaWG.Wait(), so this
				// ordering guarantees every Add happens-before that Wait.
				// Without it, a leg racing Close can call Add(1) just as
				// Wait() observes the counter at zero — which Go panics on
				// ("Add called concurrently with Wait"), crashing the
				// process. If Close already won, fall back to the
				// synchronous path so the write still completes.
				c.mu.Lock()
				if !c.closed {
					c.backgroundReplicaWG.Add(1)
					c.mu.Unlock()
					if callerValue != nil && detachedValue == nil {
						detachedValue = bytes.Clone(callerValue)
					}
					call.retain()
					go func(replica string, value []byte) {
						defer c.backgroundReplicaWG.Done()
						slot := &backgroundSlot{c: c}
						defer slot.free()
						defer call.release()
						replicaWrite(replica, value, slot)
					}(name, detachedValue)
					continue
				}
				c.mu.Unlock()
				<-c.backgroundReplicaSem
			default:
			}
		}

		fan.wg.Add(1)
		go func(replica string) {
			defer fan.wg.Done()
			replicaWrite(replica, nil, nil)
		}(name)
	}
	return fan
}

// ── 遅延再接続 ────────────────────────────────────────────────────

func (c *Client) slotConnection(slot string) (*connection, error) {
	_, current, err := c.snapshotSlot(slot)
	if err != nil {
		return nil, err
	}
	if !current.isClosed() {
		return current, nil
	}

	// Concurrent requests finding the same dead connection share one
	// dial: the first caller redials, the rest wait then reuse.
	c.redialMu.Lock()
	gate, ok := c.redialGates[slot]
	if !ok {
		gate = &sync.Mutex{}
		c.redialGates[slot] = gate
	}
	c.redialMu.Unlock()

	gate.Lock()
	defer gate.Unlock()

	address, current, err := c.snapshotSlot(slot)
	if err != nil {
		return nil, err
	}
	if !current.isClosed() {
		return current, nil
	}

	// A request whose connection Close() poisoned lands here to redial: it
	// must fail as closed at once, not spend a connect deadline dialing a
	// node only to have the post-dial check below discard the result.
	if c.IsClosed() {
		return nil, ErrClosed
	}

	// Per-address reconnect cooldown (see Client.redialCooldowns' own doc
	// comment): an address whose dial just failed stays "down" for
	// reconnectCooldown, so a burst of requests routed to it — or one
	// request every keep-alive tick — fails immediately with the same
	// error the dial itself produced, instead of each paying another full
	// connectDeadline in turn.
	c.redialCooldownMu.Lock()
	cooldown, onCooldown := c.redialCooldowns[address]
	c.redialCooldownMu.Unlock()
	if onCooldown && time.Now().Before(cooldown.until) {
		return nil, cooldown.err
	}

	fresh, dialedAddress, err := c.dialSlot(slot, address)
	if err != nil {
		if c.reconnectCooldown > 0 {
			c.armRedialCooldown(address, err)
		}
		return nil, err
	}
	c.redialCooldownMu.Lock()
	delete(c.redialCooldowns, address)
	c.redialCooldownMu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		// Close() ran while we were dialing (issue #10): installing this
		// connection now would leak it past teardown.
		fresh.close()
		return nil, ErrClosed
	}
	if slot == "" {
		c.single = fresh
		// In proxy mode dialedAddress may differ from address — a
		// failover to another proxy (see dialSlot) — so this must be
		// re-recorded, not just address, or the next redial would target
		// the proxy that was just abandoned.
		c.singleAddress = dialedAddress
		return fresh, nil
	}
	if m, ok := c.members[slot]; ok {
		if !m.connection.isClosed() {
			fresh.close()
			return m.connection, nil
		}
		m.connection = fresh
		return fresh, nil
	}
	fresh.close()
	return nil, connectionLost(slot+" left the cluster while reconnecting", nil)
}

func (c *Client) snapshotSlot(slot string) (string, *connection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot == "" {
		return c.singleAddress, c.single, nil
	}
	m, ok := c.members[slot]
	if !ok {
		return "", nil, connectionLost(slot+" has no open connection", nil)
	}
	return m.address, m.connection, nil
}

// dialSlot dials slot's current address, exactly as a plain redial always
// has — except in proxy mode's single slot (slot == ""), where a failed
// redial to the same proxy falls over to a freshly re-fetched, randomly
// chosen other one instead of simply propagating the dial error (issue
// #122's reconnect-on-loss: "first retry the same proxy ... if that
// fails, re-fetch Q from discovery and pick another"). Cluster-mode slots
// need no such fallback — the per-key owner walk in read()/writeWith()
// already fails over to a different member when one is dead; proxy mode
// has no such second member to fall over to on its own, hence this.
// Returns the address actually dialed, which the caller installs as the
// slot's new address — in proxy mode's failover case that can differ
// from address.
func (c *Client) dialSlot(slot, address string) (conn *connection, dialedAddress string, err error) {
	conn, err = c.openNodeConnection(address)
	if err == nil {
		return conn, address, nil
	}
	if slot != "" || !c.viaProxy {
		return nil, "", err
	}
	return c.reconnectAnotherProxy(address)
}

// reconnectAnotherProxy re-fetches the proxy roster from discovery and
// connects to one at random (dialRandomProxy), preferring a proxy other
// than deadAddress — the one that just failed to redial — when the fresh
// roster offers a choice; deadAddress may simply have been dropped from
// discovery's roster too, in which case every candidate is already
// "other". When discovery can't be reached (or reports no proxies) either,
// the result is a plain ErrConnectionLost naming deadAddress — the
// original dial error is not attached, since fetchProxyList reports only
// success or failure.
func (c *Client) reconnectAnotherProxy(deadAddress string) (*connection, string, error) {
	proxies, ok := c.fetchProxyList()
	if !ok || len(proxies) == 0 {
		return nil, "", connectionLost("proxy "+deadAddress+" is unreachable", nil)
	}

	// Issue #486 (the Go side of Java/.NET's issue #296 prune): in proxy
	// mode refreshNodeList — the only other place cooldown entries are
	// dropped — never runs, and once the client fails over, the dead
	// proxy's address is never dialed by this client again, so its entry
	// would sit in redialCooldowns for the client's whole lifetime — one
	// per proxy the tier has ever autoscaled away. A fresh roster is
	// exactly the set of addresses that can still be dialed; keep only
	// those.
	c.retainRedialCooldowns(proxies)

	candidates := proxies
	if len(proxies) > 1 {
		other := make([]discoveredNode, 0, len(proxies)-1)
		for _, p := range proxies {
			if p.Address != deadAddress {
				other = append(other, p)
			}
		}
		if len(other) > 0 {
			candidates = other
		}
	}
	conn, address, err := c.dialRandomProxy(candidates)
	if err != nil {
		// A failed dial of a candidate may be a handshake failure, and
		// names that candidate. The other protocol errors (a roster
		// entry that no longer identifies as a proxy, no proxies
		// registered) are not about a handshake, but they are cured the
		// same way, so they stay a lost connection that was never used
		// with a message that says what happened.
		if address != "" {
			err = handshakeFailureAsLost(address, err)
		} else if errors.Is(err, ErrProtocol) {
			err = notSent(connectionLost("nanocached: no proxy to reconnect to", err))
		}
		return nil, "", err
	}
	return conn, address, nil
}

// handshakeFailureAsLost is for a failure to open a connection that a
// request was waiting for (a redial, a reconnect to another proxy): a
// protocol error raised while the handshake was still running (an address
// that answers `A` with something that is not a handshake reply, such as a
// web server's HTTP 400) becomes a lost connection that was never used, as
// for a dead address or an address that is no longer a node. No request
// frame exists at that point, and a node-list refresh cures an address
// that discovery has since dropped, which withClusterRetry and
// withClusterRetryNonIdempotent only attempt for ErrConnectionLost. Every
// other error is returned as it was. Never apply this to an error from an
// established connection: there a protocol error comes after a request was
// written. The first Connect does not use it (its errors are returned as
// they are). A discovery server at the address that answers `L` with `B`
// is no longer a node either, and becomes the same lost connection.
func handshakeFailureAsLost(address string, err error) error {
	if errors.Is(err, ErrDiscoveryBusy) {
		return notSent(connectionLost("nanocached: "+address+" no longer identifies as a cache node", nil))
	}
	if !errors.Is(err, ErrProtocol) {
		return err
	}
	return notSent(connectionLost("nanocached: "+address+" did not complete the handshake", err))
}

// armRedialCooldown records a failed dial of address (see redialCooldown),
// and, so the map can never grow past the set of addresses that failed
// within the last reconnectCooldown regardless of which code path dials
// (issue #486), drops every entry whose window has already passed — an
// expired entry is inert (checked against time.Now on every read) and
// would otherwise only be removed by a successful redial of that exact
// address or by a node-list refresh, neither of which proxy mode has.
func (c *Client) armRedialCooldown(address string, err error) {
	now := time.Now()
	c.redialCooldownMu.Lock()
	defer c.redialCooldownMu.Unlock()
	for other, cooldown := range c.redialCooldowns {
		if other != address && !now.Before(cooldown.until) {
			delete(c.redialCooldowns, other)
		}
	}
	c.redialCooldowns[address] = redialCooldown{until: now.Add(c.reconnectCooldown), err: err}
}

// retainRedialCooldowns drops every cooldown entry whose address is not in
// roster — see reconnectAnotherProxy (issue #486).
func (c *Client) retainRedialCooldowns(roster []discoveredNode) {
	live := make(map[string]struct{}, len(roster))
	for _, entry := range roster {
		live[entry.Address] = struct{}{}
	}
	c.redialCooldownMu.Lock()
	defer c.redialCooldownMu.Unlock()
	for address := range c.redialCooldowns {
		if _, ok := live[address]; !ok {
			delete(c.redialCooldowns, address)
		}
	}
}

func (c *Client) openNodeConnection(address string) (*connection, error) {
	result, err := connectAndIdentify(address, c.authSecret(), c.tlsConfig)
	if err != nil {
		return nil, handshakeFailureAsLost(address, err)
	}
	if result.conn == nil {
		// Not a protocol error: the address was reachable but is not (or no
		// longer) the node it was listed as, which a node-list refresh
		// cures — so it must read as a lost connection that was never
		// used, the way a dead address does. withClusterRetry and
		// withClusterRetryNonIdempotent refresh and reroute only on that.
		// The cooldown entry armed from this error carries the same type.
		return nil, notSent(connectionLost(
			"nanocached: "+address+" no longer identifies as a cache node", nil))
	}
	if c.IsClosed() {
		_ = result.conn.Close()
		return nil, ErrClosed
	}
	return c.trackedConnection(result.conn, result.tagged), nil
}

// ── ノードリスト更新 ──────────────────────────────────────────────

func (c *Client) refreshIfStale() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.ring == nil || c.staleRefresh != nil || time.Since(c.lastFetch) < nodeListStaleAfter {
		return
	}
	ended := make(chan struct{})
	c.staleRefresh = ended
	go func() {
		defer func() {
			c.mu.Lock()
			c.staleRefresh = nil
			c.mu.Unlock()
			close(ended)
		}()
		c.maybeRefresh(false)
	}()
}

func (c *Client) awaitStaleRefresh() {
	c.mu.Lock()
	ended := c.staleRefresh
	c.mu.Unlock()
	if ended == nil {
		return
	}
	select {
	case <-ended:
	case <-c.closing:
	}
}

func (c *Client) addressesFromLastAnswered() iter.Seq2[int, Address] {
	return func(yield func(int, Address) bool) {
		first := int(c.preferredAddress.Load())
		for offset := range c.addresses {
			index := (first + offset) % len(c.addresses)
			if c.IsClosed() || !yield(index, c.addresses[index]) {
				return
			}
		}
	}
}

func (c *Client) maybeRefresh(force bool) {
	c.mu.Lock()
	// A closed client never refreshes: Close() does not wait for an
	// operation already in flight, and a multi-key one whose leg failed
	// would otherwise run its forced refresh anyway — a discovery round trip
	// (up to the connect timeout) and dials of new nodes after Close().
	skip := c.closed || c.ring == nil || (!force && time.Since(c.lastFetch) < nodeListStaleAfter)
	// When the caller decided to refresh: a forced refresh that *started*
	// after this moment and completes while this caller waits for the
	// gate serves it too. One that started earlier does not — it fetched
	// the roster from before the failure this caller is reacting to, so
	// retrying on it would fail again (issue #1247).
	observed := time.Now()
	c.mu.Unlock()
	if skip {
		return
	}

	// A caller that has to queue behind another refresh waited out a
	// refresh that was in flight when it arrived.
	waited := false
	if !c.refreshMu.TryLock() {
		waited = true
		c.refreshMu.Lock()
	}
	defer c.refreshMu.Unlock()
	c.mu.Lock()
	// Single-flight: N callers that hit a dead node at the same time
	// used to run N refreshes one after another behind the gate, each a
	// full fetch against discovery (5 s each when discovery is slow), and
	// the last caller waited for all of them. A forced caller now reuses
	// a refresh that started after it observed its failure.
	// Checked again under the gate for a caller that queued behind a
	// refresh while Close() ran.
	skip = c.closed || (!force && time.Since(c.lastFetch) < nodeListStaleAfter) || (force && !c.lastFetchStarted.Before(observed))
	// Minimum interval between forced refreshes (issue #1531). A caller that
	// found the gate free and a refresh finished within the window reuses
	// it: the roster it installed is the freshest discovery will hand out at
	// this rate. A caller that waited behind an older refresh cannot (that
	// refresh began before its failure), so its follow-up starts once the
	// window has passed; the callers queued behind it then find a refresh
	// that started after their failure and share it.
	var wait time.Duration
	if force && !skip {
		wait = forcedRefreshMinInterval - time.Since(c.lastRefreshEnd)
	}
	c.mu.Unlock()
	if skip {
		return
	}
	if wait > 0 {
		if !waited {
			return
		}
		time.Sleep(wait)
		if c.IsClosed() {
			return
		}
	}
	c.refreshNodeList()
	c.mu.Lock()
	c.lastRefreshEnd = time.Now()
	c.mu.Unlock()
}

func (c *Client) refreshNodeList() {
	c.mu.Lock()
	c.lastFetchStarted = time.Now()
	c.mu.Unlock()
	nodes, replication, ok := c.fetchNodeList()
	nodes = dedupeDiscoveredNodes(nodes)

	// Issue #1214: connections of nodes that left the roster are closed
	// after c.mu is released (this defer is registered first, so it runs
	// last): a TLS close can block for up to 5 s writing close_notify to a
	// peer that stopped reading, and every Client operation needs c.mu.
	var dropped []*connection
	defer func() {
		for _, stale := range dropped {
			stale.closeAfterUnrepeatableReplies()
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastFetch = time.Now()
	if !ok {
		// Every configured address was unreachable, still warming up, no
		// longer a discovery server, or knows no live nodes: keep the
		// last-known list rather than erroring Get/Set/Delete over what
		// may be a transient hiccup. Silent by design — counted in
		// Stats().RefreshFailures instead of a log line on every stale
		// check.
		c.stats.refreshFailures.Add(1)
		return
	}
	if c.ring == nil {
		return
	}

	fresh := make(map[string]*member, len(nodes))
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Name)
		if existing, present := c.members[node.Name]; present {
			existing.address = node.Address
			fresh[node.Name] = existing
			delete(c.members, node.Name)
			continue
		}
		// Newly listed nodes are dialed lazily on first use
		// (slotConnection), keeping this refresh free of network I/O
		// under the lock.
		fresh[node.Name] = &member{address: node.Address, connection: deadConnection()}
	}
	// Nodes no longer listed: retire their connections.
	for _, gone := range c.members {
		dropped = append(dropped, gone.connection)
	}
	c.retiring = append(slices.DeleteFunc(c.retiring, (*connection).isClosed), dropped...)

	c.members = fresh
	c.ring = newHashRing(names)
	c.replication = replication

	// Node names are per-process UUIDs; departed nodes' redial gates
	// would otherwise accumulate forever (issue #12).
	c.redialMu.Lock()
	for slot := range c.redialGates {
		if slot == "" {
			continue
		}
		if _, live := fresh[slot]; !live {
			delete(c.redialGates, slot)
		}
	}
	c.redialMu.Unlock()

	// Same rationale for the per-address reconnect cooldowns: an address
	// whose owning node has left the cluster would otherwise leave its
	// cooldown entry behind forever in a churny deployment where nodes get
	// a fresh IP:port on every restart (issue #96).
	liveAddresses := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		liveAddresses[node.Address] = struct{}{}
	}
	c.redialCooldownMu.Lock()
	for address := range c.redialCooldowns {
		if _, live := liveAddresses[address]; !live {
			delete(c.redialCooldowns, address)
		}
	}
	c.redialCooldownMu.Unlock()
}

// fetchNodeList walks every configured address (discovery HA); ok=false
// means keep the last-known list.
func (c *Client) fetchNodeList() ([]discoveredNode, int, bool) {
	for index, addr := range c.addressesFromLastAnswered() {
		result, err := connectAndIdentify(addr.String(), c.authSecret(), c.tlsConfig)
		if err != nil {
			continue
		}
		if result.conn != nil {
			_ = result.conn.Close()
			continue
		}
		if len(result.nodes) == 0 {
			continue
		}
		replication, err := result.nodeReplication()
		if err != nil {
			continue
		}
		c.preferredAddress.Store(int64(index))
		return result.nodes, replication, true
	}
	return nil, 0, false
}

// ── keep-alive ────────────────────────────────────────────────────

func (c *Client) startKeepalive(interval time.Duration) {
	c.keepaliveWG.Add(1)
	go func() {
		defer c.keepaliveWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		// Issue #1894: a round no longer waits for its pings — a ping to a
		// half-open node blocks for the whole request timeout, and joining
		// it started every later round that much late. Outstanding pings
		// are joined only on the way out, so Close() still never tears a
		// connection down under a ping in flight (issue #192).
		var pings sync.WaitGroup
		defer pings.Wait()
		var inFlight sync.Map
		for {
			select {
			case <-c.stopKeepalive:
				return
			case <-ticker.C:
			}

			c.mu.Lock()
			connections := make([]*connection, 0, len(c.members)+1)
			if c.single != nil {
				connections = append(connections, c.single)
			}
			for _, m := range c.members {
				connections = append(connections, m.connection)
			}
			c.mu.Unlock()

			pingIdleConnections(connections, interval, &pings, &inFlight)
		}
	}()
}

// pingIdleConnections starts a keepalive probe on every idle connection
// in connections, one goroutine per connection so a slow or hung node
// doesn't hold up the rest (issue #192), and returns without waiting for
// them (issue #1894): each ping is added to pings, and inFlight holds the
// connections whose ping hasn't returned, which later rounds skip so a
// hung node costs one pending request rather than one per tick.
// Extracted from startKeepalive's loop body so it can be driven directly,
// with a controlled connection order, in tests.
func pingIdleConnections(connections []*connection, interval time.Duration, pings *sync.WaitGroup, inFlight *sync.Map) {
	for _, conn := range connections {
		// Issue #1894: skip only a connection used within the last half
		// interval. Skipping every one idle for less than a full interval
		// left a connection used just after a tick unpinged until almost
		// two intervals — the server's 60s idle limit — so any tick drift
		// or late round let the server close it.
		if conn.isClosed() || conn.idle() < interval/2 {
			continue // dead ones stay lazy; busy ones don't need a ping
		}
		if _, pending := inFlight.LoadOrStore(conn, struct{}{}); pending {
			continue // its last ping is still waiting on a hung node
		}
		pings.Add(1)
		go func(conn *connection) {
			defer pings.Done()
			defer inFlight.Delete(conn)
			// Any parseable reply proves liveness — N, or W from a
			// non-owner — and resets the server's idle timer.
			_, _, _ = conn.get(keepaliveKey)
		}(conn)
	}
}
