using System.Collections.Concurrent;
using System.Globalization;
using System.Net.Security;
using System.Runtime.ExceptionServices;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json.Serialization;

namespace Nanocached;

/// <summary>
/// The public client. An address list names either a single
/// nanocached-node or discovery server(s) fronting a cluster —
/// <see cref="ConnectAsync(Options, CancellationToken)"/> finds out from the server's own handshake
/// response (the server type in the auth response), so calling code is identical either way.
///
/// Cluster mode implements client-side replication client-side replication: writes fan
/// out to each key's top-R owners (the primary's result decides; a dead
/// replica never fails a write), reads ask the primary and fall over to
/// the next owner only when the holder is unreachable. Dead connections
/// are redialed lazily on use (with one transparent retry — a socket only
/// learns of a peer FIN on I/O; the retry is skipped for the non-idempotent
/// counter and compare-and-set operations once the request may have been
/// sent, see issue #225), and a keep-alive that is always on holds
/// connections open across the server's 60s idle timeout.
///
/// Thread-safe. Requests are pipelined per connection; concurrent
/// callers share it.
/// </summary>
public sealed class NanocachedClient : IDisposable, IAsyncDisposable
{
    /// <summary>Options for <see cref="ConnectAsync(Options, CancellationToken)"/>.</summary>
    public sealed class Options
    {
        /// <summary>Targets to try, in order — a one-element list is the
        /// single-target case. Everything is either a single
        /// nanocached-node or a discovery replica (discovery HA) fronting a
        /// cluster; both the initial connect and every later node-list
        /// refresh walk this list until one yields a working target.</summary>
        public List<(string Host, int Port)> Addresses { get; } = new();

        /// <summary>Shared secret matching NANOCACHED_AUTH_SECRET on the
        /// server. An empty string is the same as none, matching the
        /// other SDKs: sent literally, an empty secret would reach the
        /// wire as an explicit zero-length secret, which the server
        /// rejects and closes the connection for without replying —
        /// turning what should be "no auth configured" into an opaque
        /// <see cref="ConnectionLostException"/>. System.Text.Json leaves it
        /// out when it writes the options, and still reads it.</summary>
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWriting)]
        public string? AuthSecret { get; set; }

        /// <summary>Connect over TLS. Defaults to the platform/system
        /// trust store; set <see cref="Ca"/> for a private CA. A set
        /// <see cref="Ca"/> with this false is rejected by
        /// <see cref="ConnectAsync(Options, CancellationToken)"/> (issue #488).</summary>
        public bool Tls { get; set; }

        /// <summary>Path to a PEM file of trusted root certificate(s),
        /// replacing the default trust store. Only meaningful when
        /// <see cref="Tls"/> is true; an unreadable or unparseable file is
        /// a connect-time error.</summary>
        public string? Ca { get; set; }

        /// <summary>Transparently compress values above
        /// <see cref="CompressionThreshold"/> on set and decompress them
        /// on get/getBytes (value compression). Off by default. <b>Every
        /// client that reads or writes a given set of keys must agree on
        /// this setting</b> — it is a per-keyspace format decision, not a
        /// per-client preference; take care before
        /// enabling this against an existing keyspace another client may
        /// still touch with <see cref="Compress"/> off.</summary>
        public bool Compress { get; set; }

        /// <summary>Values shorter than this (in bytes) are never
        /// compressed — the per-value overhead of attempting it outweighs
        /// the savings. Only meaningful when <see cref="Compress"/> is
        /// true. Default 256. Negative is rejected by
        /// <see cref="ConnectAsync(Options, CancellationToken)"/>.</summary>
        public int CompressionThreshold { get; set; } = 256;

        /// <summary>Let SetAsync/DeleteAsync return as soon as the primary
        /// owner acks, letting replica legs finish in the background
        /// instead of waiting for them too (fire-and-forget replica writes). Off by
        /// default. Unlike <see cref="Compress"/>, this is a pure
        /// latency/durability trade for this client's own writes — it
        /// carries no wire format and needs no agreement with other
        /// clients.</summary>
        public bool FireAndForgetReplicas { get; set; }

        /// <summary>On a clean miss (the key's first-reached owner reports
        /// it missing), probe the remaining owners before accepting that,
        /// and repair the primary in the background if one still has the
        /// value (read repair). Off by default. Costs extra reads
        /// only on the misses this actually applies to.</summary>
        public bool ReadRepair { get; set; }

        /// <summary>Send the same read to the next owner as well once the
        /// current wait has been silent for this long — first the primary,
        /// then (if still no answer) each further owner in turn, one more
        /// per interval, until every owner is in flight (Hedged reads). A
        /// slow-but-alive owner otherwise bounds every read that touches it
        /// at its full round trip, since the sequential read path only
        /// moves on to the next owner when the current one *fails*.
        /// <c>null</c> (the default) is off. Applies only when a ring is
        /// known and the key has at least 2 owners; with a single copy
        /// there is nobody to hedge to.
        ///
        /// <para>The first answer decides: a hit from any owner is final;
        /// a miss is final only from the primary — a replica's miss is
        /// provisional (it may simply lack the copy), so the primary is
        /// still waited for and hedging never turns a hit into a miss. A
        /// failure (connection-level, or any SDK exception other than
        /// <see cref="WrongNodeException"/>) hedges onward immediately,
        /// with no wait; a <see cref="WrongNodeException"/> from any owner
        /// propagates exactly as the non-hedged read path's does. The
        /// losing leg of a hedge is never cancelled — cancelling mid-write
        /// could desync a connection — but is left to finish detached and
        /// drained by <see cref="Close"/>, the same as a fire-and-forget
        /// replica write. Writes are unaffected. Rejected as invalid
        /// unless positive or if it exceeds 365 days.</para></summary>
        public TimeSpan? ReadHedgeAfter { get; set; }

        /// <summary>How long, after a reconnect dial to an address fails,
        /// that address is treated as still down — a call routed to it
        /// during this window fails immediately with the original dial
        /// error instead of paying another full connect timeout redialing
        /// an address that just proved unreachable. Default 1 second. Keep
        /// well under <c>NodeListStaleAfter</c> (30s) so a node that
        /// genuinely recovers isn't shut out for long.
        ///
        /// <para><see cref="TimeSpan.Zero"/> means "use the default"
        /// (1 second), not "disable it" — this field already carries its
        /// own default value above, so zero is only ever seen here when a
        /// caller explicitly sets it back to zero, matching the Go SDK's
        /// zero-value <c>Config.ReconnectCooldown</c> and the Rust SDK's
        /// <c>Duration::ZERO</c>. To disable the cooldown entirely — every
        /// request that finds an address's connection dead pays its own
        /// full dial attempt instead of reusing a cached failure — set
        /// <see cref="DisableReconnectCooldown"/> instead (the Go SDK's
        /// equivalent is a negative <c>Config.ReconnectCooldown</c>; Rust's
        /// and Java's is their own <c>disableReconnectCooldown()</c>).
        /// Rejected as invalid if set negative; use
        /// <see cref="DisableReconnectCooldown"/> to disable, not a
        /// negative value.</para></summary>
        public TimeSpan ReconnectCooldown { get; set; } = TimeSpan.FromMilliseconds(1000);

        /// <summary>Disables the per-address reconnect cooldown entirely:
        /// every request that finds an address's connection dead pays its
        /// own full dial attempt instead of reusing a cached failure. See
        /// <see cref="ReconnectCooldown"/> for what the cooldown is. Off
        /// by default.</summary>
        public bool DisableReconnectCooldown { get; set; }

        /// <summary>SDK proxy mode (issue #122): route through one
        /// <c>nanocached-proxy</c> — chosen at random from the fleet
        /// discovery currently knows about, via its <c>Q</c> roster —
        /// instead of connecting directly to every owner of a key. A
        /// proxy looks exactly like a single node that owns every key
        /// (full <c>G</c>/<c>S</c>/<c>D</c>, never <c>W</c>), so once
        /// connected this client is in its ordinary single-connection
        /// mode: no ring, no per-node connections, and no hedged reads —
        /// there is nobody else to hedge to, so a configured
        /// <see cref="ReadHedgeAfter"/> together with
        /// <see cref="ViaProxy"/> is rejected by
        /// <see cref="ConnectAsync(Options, CancellationToken)"/> (issue #488). Namespaces, clear/clear-all, tags,
        /// keep-alive, and compression all work unchanged over the one
        /// connection.
        ///
        /// <para>Only meaningful when every configured
        /// <see cref="Addresses"/> entry is a discovery server: if the
        /// first reachable one instead identifies as a cache node — the
        /// same identify handshake every other mode uses — <see cref="ConnectAsync(Options, CancellationToken)"/>
        /// fails fast with a clear error rather than silently pinning to
        /// that node as non-proxy single mode would. An empty proxy
        /// roster, or every listed proxy being unreachable, is the SDK's
        /// ordinary connect error.</para>
        ///
        /// <para>On reconnect, the SDK first retries the same proxy (it
        /// may simply have restarted); only when that also fails does it
        /// re-fetch the roster from discovery and fail over to another
        /// proxy chosen at random — reusing the same lazy
        /// reconnect-on-use plumbing every other mode uses, not a second
        /// mechanism. Off by default.</para></summary>
        public bool ViaProxy { get; set; }
    }

    /// <summary>
    /// Point-in-time snapshot returned by <see cref="Stats"/>: counters
    /// for failures this client swallows by design instead of surfacing
    /// to the caller — a dead replica leg on a write (client-side replication,
    /// Fire-and-forget replica writes), a failed background repair of the primary
    /// after read-repair found a value on another owner (read repair),
    /// a failed node-list refresh attempt or per-node reconnect
    /// during one, and (issue #125) every retryable-error status <c>R</c>
    /// a connection received, whether it was transparently retried away or
    /// ultimately raised <see cref="RetryableException"/>. None of these
    /// ever fail an operation by themselves — an <c>R</c> retry only fails
    /// the call after 3 straight attempts (see
    /// <see cref="RetryableException"/>) — so this is purely observability:
    /// an operator who only watches for thrown exceptions can still notice
    /// replication silently degrading, a node-list refresh stuck failing,
    /// or an upstream (e.g. behind a proxy) degrading before it ever
    /// surfaces as a hard failure.
    /// </summary>
    public sealed record ClientStats
    {
        /// <summary>Replica writes (client-side replication, fire-and-forget) that failed.</summary>
        public long ReplicaWriteFailures { get; init; }

        /// <summary>Read-repair write-backs to the primary that failed.</summary>
        public long ReadRepairFailures { get; init; }

        /// <summary>Node-list refresh attempts or per-node reconnects that failed.</summary>
        public long RefreshFailures { get; init; }

        /// <summary>Every <c>R</c> (transient-failure) response received.</summary>
        public long TransientRetries { get; init; }

        /// <summary>Programming bugs (an unexpected exception, never an
        /// expected failure, which the counters above already count) that
        /// escaped a background replica write or a read-repair task, as in
        /// the Java SDK's <c>backgroundWriteBugs</c>. Must never increase:
        /// it exists so a bug in this SDK's background handling cannot
        /// vanish silently.</summary>
        public long BackgroundWriteBugs { get; init; }
    }

    // The server rejects (and drops the connection for) any request frame
    // over MAX_REQUEST_SIZE (src/server.rs), 1 MiB — a hard cap on the
    // *whole* frame, header included. Validating key/value length against
    // that exact number would still let a caller build a frame that trips
    // it once the "G "/"S "/"D "/lengths/ttl/tag header text and framing
    // are added, so this constant carries headroom for that header —
    // comfortably more than any header this SDK ever writes (audit finding
    // D2). 256 bytes, standardized across every SDK (Go/Rust's original
    // value; Java's and TypeScript's headroom constants match). Catching
    // an oversize request here, before it ever reaches Connection, avoids
    // the confusing alternative of the server silently closing the
    // connection with no response (see request_is_too_large in server.rs
    // — an over-limit frame gets no reply at all).
    private const int MaxRequestBytes = 1024 * 1024 - 256;

    // issue #151 — batched get/set: bounds how many keys GetManyAsync/
    // GetManyBytesAsync/SetManyAsync/SetManyBytesAsync pack into a single
    // `m`/`o` sub-frame per owner before splitting into more than one
    // (batch chunking) — a reply header must fit every key's/value's
    // decimal length field plus separators. Same value the Go/TypeScript/
    // Python/Java SDKs use.
    private const int MaxBatchKeys = 400;

    // issue #222: MaxBatchKeys alone bounds a sub-frame's key COUNT, not
    // its byte size — ValidateKey/ValidateKeyAndValue only check one pair
    // at a time, so 400 individually-valid pairs (e.g. 400 x 5 KiB values)
    // can still sum past MaxRequestBytes once packed into one `m`/`o`
    // frame. The server enforces MAX_REQUEST_SIZE on the whole frame
    // (request_is_too_large, src/server.rs) and just closes the
    // connection with no response, turning what should be a clear
    // validation error into a confusing ConnectionLost/WrongNode. This is
    // the per-entry allowance for the `m`/`o` header's decimal length
    // field(s) for one key (`MultiGetHeaderAllowance`) — " <key-len>" — or
    // one key and one value (`MultiSetHeaderAllowance`) — " <key-len>
    // <value-len>" — used below to track a running byte total per
    // sub-frame alongside the key count. 12 bytes per length field is
    // generous headroom (leading space + up to 10 decimal digits, more
    // than int.MaxValue ever needs, plus one spare byte) — deliberately
    // not tight, since undercounting here reproduces the exact bug this
    // fixes.
    private const int MultiGetHeaderAllowance = 12;

    // The node rejects an `o`/`y` frame whose namespace length x key count
    // exceeds 64 MiB (`En`, then it closes the connection, failing every
    // other request in flight on it). Keys per such chunk are therefore
    // capped at floor(64 MiB / namespace length); a namespace is at most
    // 1 MiB, so at least 64 keys fit.
    private const long MaxNamespaceTimesKeys = 64L * 1024 * 1024;

    private static int MaxKeysPerNamespaceFrame(int namespaceLength) =>
        namespaceLength == 0 ? MaxBatchKeys : (int)Math.Min(MaxBatchKeys, MaxNamespaceTimesKeys / namespaceLength);

    private const int MultiSetHeaderAllowance = 24;

    private static readonly TimeSpan NodeListStaleAfter = TimeSpan.FromSeconds(30);
    // The shortest time between the end of one node-list refresh and the
    // start of the next forced one. While discovery still lists a dead node
    // every operation routed to it fails and forces a refresh that installs
    // the same list; without a floor a sequential caller opens one
    // discovery connection per failed operation.
    internal static readonly TimeSpan ForcedRefreshMinInterval = TimeSpan.FromMilliseconds(200);
    // Reserved by the SDKs so a real application key can never collide
    // with it: a GET refreshes the pinged key's server-side LRU recency,
    // which is exactly why collision would matter — an app using key
    // {0x00} would previously have had its recency silently refreshed on
    // every keep-alive tick. The leading 0x00 also keeps this out of any
    // plausible printable-string keyspace.
    private static readonly byte[] KeepaliveKey =
        new byte[] { 0x00 }.Concat(Encoding.ASCII.GetBytes("nanocached-keepalive")).ToArray();

    // issue #105 — first-class namespaces: the default namespace every
    // GetAsync/SetAsync/DeleteAsync overload without an explicit namespace
    // routes through. Never reaches the wire as an explicit zero-length
    // namespace — Connection maps this back to the legacy G/S/D frames,
    // byte-for-byte (see Connection's GetAsync(byte[], byte[]) doc
    // comment) — so every pre-#105 call site keeps working unchanged.
    private static readonly byte[] EmptyNamespace = Array.Empty<byte>();

    // TTL a read-repair write uses (read repair), in whole seconds —
    // the protocol's TTL unit throughout (see SetAsync's ttlSeconds). The
    // original TTL isn't recoverable from a GET response, and repairing
    // with TTL 0 (no expiry) would permanently resurrect data that was
    // legitimately expiring; 60s bounds the overshoot instead — an
    // immortal key just gets re-repaired on a later miss. Cross-SDK
    // policy decision, applied identically across all SDKs.
    private const long ReadRepairTtlSeconds = 60;

    // Issue #2006: how long a read repair waits, after a replica hit,
    // before it rechecks both owners. The wait is the round trip of the
    // primary read that missed, clamped to this range: a delete is
    // primary-first, so its replica legs land about one round trip after
    // the primary stopped holding the key, and a repair written in that
    // gap would put the deleted value back on the primary. The floor
    // covers a writer farther from the primary than this reader; the
    // ceiling keeps the background permit the repair holds short. Same
    // rule in every SDK.
    private static readonly TimeSpan ReadRepairRecheckMin = TimeSpan.FromMilliseconds(5);
    private static readonly TimeSpan ReadRepairRecheckMax = TimeSpan.FromMilliseconds(50);

    private sealed class Member
    {
        internal Member(string address, Connection? connection)
        {
            Address = address;
            Connection = connection;
        }

        internal string Address { get; set; }

        /// <summary>The member's current connection — <c>null</c> for a
        /// member that discovery listed but that this client could not
        /// reach when it bootstrapped (issue #67): it stays routable (the
        /// ring already includes it — membership comes from discovery,
        /// unchanged), so a request for one of its keys fails over the
        /// same way it would after a mid-life node death, and the next
        /// request after the reconnect cooldown redials it (see
        /// <see cref="SlotConnectionAsync"/>).</summary>
        internal Connection? Connection { get; set; }
    }

    // Process-global: how many open sockets exist right now for a given
    // connect target ("host:port"), across every NanocachedClient instance
    // in this process. Purely a programming-error guard (issue #12) — it
    // never affects behavior, only whether connect()/close() warn. Mirrors
    // sdk/typescript/src/client.ts's openTargets.
    private static readonly ConcurrentDictionary<string, int> OpenTargets = new();

    private static bool HasOpenTarget(string key) =>
        OpenTargets.TryGetValue(key, out int count) && count > 0;

    private static void IncrementOpenTarget(string key) =>
        OpenTargets.AddOrUpdate(key, 1, (_, count) => count + 1);

    private static void DecrementOpenTarget(string key) =>
        OpenTargets.AddOrUpdate(key, 0, (_, count) => Math.Max(0, count - 1));

    /// <summary>Upper bound for <see cref="Options.ReadHedgeAfter"/>: one
    /// year, the same bound the Java SDK puts on its duration options.</summary>
    private static readonly TimeSpan MaxReadHedgeAfter = TimeSpan.FromDays(365);

    /// <summary>The longest delay <see cref="Task.Delay(TimeSpan, CancellationToken)"/>
    /// takes (uint.MaxValue - 1 ms, ~49.7 days); a longer one throws
    /// ArgumentOutOfRangeException. A hedge interval beyond it is capped to
    /// this, which is indistinguishable from never hedging.</summary>
    private static readonly TimeSpan MaxTaskDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly object _stateLock = new();
    private readonly SemaphoreSlim _refreshGate = new(1, 1);
    private TaskCompletionSource? _staleRefresh;
    private int _preferredAddress;
    private readonly Dictionary<string, SemaphoreSlim> _redialGates = new();
    private readonly List<(string Host, int Port)> _addresses;
    private readonly byte[]? _authSecret;
    private readonly SslClientAuthenticationOptions? _tls;
    private readonly bool _compress;
    /// <summary>This client's share of in-flight DEFLATE output — see
    /// <see cref="Compression.MaxInflightDecompressedBytes"/>.</summary>
    private readonly Compression.InflateBudget _inflateBudget = new(Compression.MaxInflightDecompressedBytes);
    private readonly int _compressionThreshold;
    private readonly bool _fireAndForgetReplicas;
    private readonly bool _readRepair;
    // SDK proxy mode (issue #122): true routes _single through
    // DialProxyWithFailoverAsync instead of the plain DialWithCooldownAsync
    // every other single-connection client uses — see that method's doc
    // comment for the retry-then-refetch reconnect flow this gates.
    private readonly bool _viaProxy;
    // Resolved from Options.ReconnectCooldown/DisableReconnectCooldown:
    // null means disabled (Options.DisableReconnectCooldown was set); a
    // caller-specified TimeSpan.Zero resolves to DefaultReconnectCooldown
    // (see Options.ReconnectCooldown's doc comment) — never stored here as
    // literal zero, so DialWithCooldownAsync never has to special-case it.
    private readonly TimeSpan? _reconnectCooldown;
    private static readonly TimeSpan DefaultReconnectCooldown = TimeSpan.FromMilliseconds(1000);
    /// <summary>Per-address reconnect cooldown (see
    /// <see cref="Options.ReconnectCooldown"/>): the address of the most
    /// recently failed dial, and how long it stays "down" before another
    /// dial to it is attempted. Keyed by address, not slot — a member's
    /// slot (node name) can be reassigned to a different address by a
    /// refresh, but the address itself is what's actually unreachable.
    /// Mirrors TypeScript's reconnectCooldowns.</summary>
    // Deadlines are Stopwatch timestamps (see MonotonicNow): the wall
    // clock stepping back (an NTP correction, a VM restore) must not keep
    // an address failing fast for the size of the step.
    private readonly ConcurrentDictionary<string, (long Until, Exception Error)> _reconnectCooldowns = new();
    // Fire-and-forget replica writes: bounds in-flight background replica writes and
    // lets Close() drain them before tearing down connections.
    private readonly SemaphoreSlim _backgroundReplicaPermits;
    // The permit count _backgroundReplicaPermits was built with, captured
    // so Close() can acquire exactly all of them even if a test mutates
    // the static MaxInFlightBackgroundReplicaWrites afterwards.
    private readonly int _backgroundReplicaPermitCount;
    private readonly SemaphoreSlim _waitingFollowUpPermits = new(MaxWaitingFollowUps, MaxWaitingFollowUps);
    private readonly WriteOrder _writes = new();
    // TryReadRepairAsync's background primary-repair write
    // (read repair) draws from the same pool — one combined cap,
    // like every other SDK — so Close() drains it the same way.
    private readonly TimeSpan? _readHedgeAfter;
    // Hedge legs (Hedged reads) still running after a read has already
    // returned via a different leg (the losers): never cancelled —
    // cancelling mid-write could desync a connection (see Connection's own
    // doc comment on why no CancellationToken ever reaches the stream) —
    // left to finish detached, and drained by Close() exactly like
    // _backgroundReplicaPermits' pool is. Bounded at
    // MaxInFlightHedgeLoserLegs (issue #276): past that many legs left
    // running by reads that returned (_detachedHedgeLegs), ReadHedgedAsync
    // awaits its own remaining losers synchronously instead of leaving
    // them detached here.
    private readonly ConcurrentDictionary<Task, byte> _hedgedReads = new();
    // How many of _hedgedReads a read left running after it returned: the
    // legs MaxInFlightHedgeLoserLegs bounds. The rest belong to reads still
    // in flight, whose number is the read concurrency, not accumulation.
    private int _detachedHedgeLegs;
    // Serializes a hedge leg's "check _closed, then register" (StartLeg)
    // against Close()'s "observe the set empty, then stop draining" (issue
    // #91). Without it a leg could be registered — and dialed against a
    // connection Teardown() is closing — after the drain had already found
    // the set empty. Held only briefly on both sides (never across a leg's
    // own await), so it doesn't serialize the reads themselves.
    private readonly object _hedgedReadsLock = new();
    // Per owner, the hedge legs that were still unanswered when the hedge
    // interval elapsed and have not finished since (see DemoteSilentOwners).
    // An entry is removed when its count reaches 0; _lateHedgeTotal lets a
    // read skip the lock while no owner has any.
    private readonly Dictionary<string, int> _lateHedgeLegs = new();
    private readonly object _lateHedgeLock = new();
    private int _lateHedgeTotal;
    private readonly CancellationTokenSource _lifetime = new();
    // Completed by Close() (issue #2342): a detached replica follow-up still
    // waiting for its primary's answer stops waiting and sends nothing. Not
    // _lifetime's token: Teardown() disposes that source.
    private readonly TaskCompletionSource _closing = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Observability for failures this client swallows by design — see
    // Stats(). Interlocked because they're incremented from whichever
    // thread happens to hit the swallow site (foreground calls,
    // background replica writes, the keep-alive loop's redials).
    private long _replicaWriteFailures;
    private long _readRepairFailures;
    private long _refreshFailures;
    // An unexpected exception that escaped a background replica write or
    // read-repair task (issue #2194) — see ClientStats.BackgroundWriteBugs.
    private long _backgroundWriteBugs;
    // issue #125 — retryable-error status R: every R any connection this
    // client owns has received, whether transparently retried away or
    // ultimately surfaced as RetryableException — see NewConnection's
    // onTransientRetry callback and ClientStats.TransientRetries.
    private long _transientRetries;

    private volatile bool _closed;
    // 0 = open, 1 = closed. Gates Close() with Interlocked.Exchange the
    // same way Connection._closedFlag does: the volatile _closed alone
    // gives visibility but not atomicity, so two concurrent Close() calls
    // could both pass a plain check and both run the teardown body.
    private int _closeCalled;
    private Connection? _single;
    private string? _singleAddress;
    private readonly Dictionary<string, Member> _members = new();
    private readonly List<Connection> _retiring = new();
    private HashRing? _ring;
    private int _replication = 1;
    // A Stopwatch timestamp, not a DateTime: on a monotonic clock a
    // backward step of the wall clock cannot make the list look fresh for
    // the size of the step (Python's time.monotonic(), Java's nanoTime()).
    private long _lastFetch = MonotonicNow();
    // When the current or last refresh began, and when the last one
    // finished (null before the first): a forced refresh only reuses one
    // that began after the failure it reacts to, and keeps
    // ForcedRefreshMinInterval from the end of the last (issue #1583).
    private long _lastRefreshStarted = long.MinValue;
    private long? _lastRefreshEnd;

    /// <summary>The monotonic clock the reconnect cooldown and the
    /// node-list staleness are measured on: <see cref="System.Diagnostics.Stopwatch"/>
    /// ticks, compared with <see cref="Elapsed"/> and advanced with
    /// <see cref="Plus"/>.</summary>
    private static long MonotonicNow() => System.Diagnostics.Stopwatch.GetTimestamp();

    private static TimeSpan Elapsed(long since) => System.Diagnostics.Stopwatch.GetElapsedTime(since);

    /// <summary><paramref name="timestamp"/> moved forward by <paramref
    /// name="by"/>, saturating rather than overflowing for a span far
    /// beyond any deadline this client sets.</summary>
    private static long Plus(long timestamp, TimeSpan by)
    {
        double ticks = by.TotalSeconds * System.Diagnostics.Stopwatch.Frequency;
        if (ticks >= long.MaxValue - timestamp) return long.MaxValue;
        return timestamp + (long)ticks;
    }

    // The address that answered connect() — a node's own address in
    // single mode, the winning discovery server's address in cluster
    // mode. Fixed for the client's lifetime; keys every socket this
    // client ever opens in OpenTargets (mirrors TS's `this.url`).
    private string? _targetKey;

    private NanocachedClient(Options options)
    {
        _addresses = options.Addresses.ToList();
        // Empty is the same as none (see Options.AuthSecret's doc comment)
        // — matches the other SDKs.
        _authSecret = string.IsNullOrEmpty(options.AuthSecret) ? null : Encoding.UTF8.GetBytes(options.AuthSecret);
        _tls = BuildTlsOptions(options);
        _compress = options.Compress;
        _compressionThreshold = options.CompressionThreshold;
        _fireAndForgetReplicas = options.FireAndForgetReplicas;
        _viaProxy = options.ViaProxy;
        _backgroundReplicaPermitCount = MaxInFlightBackgroundReplicaWrites;
        _backgroundReplicaPermits = new SemaphoreSlim(_backgroundReplicaPermitCount, _backgroundReplicaPermitCount);
        _readRepair = options.ReadRepair;
        // Validated to <= MaxReadHedgeAfter by ConnectAsync; Task.Delay cannot
        // wait that long (it throws above ~49.7 days), so cap what the hedge
        // timer is given.
        _readHedgeAfter = options.ReadHedgeAfter is TimeSpan hedge && hedge > MaxTaskDelay
            ? MaxTaskDelay
            : options.ReadHedgeAfter;
        _reconnectCooldown = options.DisableReconnectCooldown
            ? null
            : options.ReconnectCooldown == TimeSpan.Zero
                ? DefaultReconnectCooldown
                : options.ReconnectCooldown;
    }

    /// <summary>Builds the internal TLS options for every dial this client
    /// makes. <c>null</c> means plaintext. <see cref="Options.Ca"/> is
    /// silently ignored when <see cref="Options.Tls"/> is false; an
    /// unreadable/unparseable CA file when true is a connect-time
    /// error.</summary>
    private static SslClientAuthenticationOptions? BuildTlsOptions(Options options)
    {
        if (!options.Tls) return null;
        if (options.Ca is null) return new SslClientAuthenticationOptions();

        X509Certificate2Collection roots;
        try
        {
            roots = new X509Certificate2Collection();
            roots.ImportFromPemFile(options.Ca);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException or CryptographicException)
        {
            throw new NanocachedException(
                $"nanocached: could not read CA file {options.Ca}: {error.Message}", error);
        }

        return new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = (_, certificate, presented, sslPolicyErrors) =>
            {
                if (certificate is null) return false;

                // D1: SslStream already checked the presented certificate's
                // identity against SslClientAuthenticationOptions.TargetHost
                // (set to the dialed host in Identify.OpenAsync) before
                // calling this callback — a name mismatch is reported here,
                // not thrown, precisely so a callback like this one gets a
                // chance to override it. The custom chain build below only
                // ever re-validates the *trust* leg (does this leaf chain to
                // our private CA?); it says nothing about whether the leaf
                // was issued to the host we actually connected to. Without
                // this check, any certificate this private CA ever issued —
                // for any hostname — would be accepted for every host,
                // silently defeating hostname verification. Only the
                // trust-chain error is ours to override; a name mismatch (or
                // no certificate at all) stays fatal.
                if ((sslPolicyErrors & SslPolicyErrors.RemoteCertificateNameMismatch) != 0
                    || (sslPolicyErrors & SslPolicyErrors.RemoteCertificateNotAvailable) != 0)
                {
                    return false;
                }

                using var chain = new X509Chain();
                chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                chain.ChainPolicy.CustomTrustStore.Clear();
                chain.ChainPolicy.CustomTrustStore.AddRange(roots);
                chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                // The certificate must be valid for TLS server use. SslStream's
                // own validation asks for this, but this custom chain replaces
                // it, and an empty ApplicationPolicy accepts any extended key
                // usage — so a client-auth or code-signing certificate the
                // private CA issued for the same IP would pass. A certificate
                // with no EKU extension is valid for any use and still passes;
                // rustls and the JDK refuse the same wrong-purpose leaf.
                chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.1"));
                // The intermediates the server sent in the handshake, so a
                // leaf issued through a subordinate CA (a private CA's usual
                // shape) chains up to the root in Ca. They go in ExtraStore,
                // never into the trust store: a presented intermediate is a
                // link to verify, not an anchor. Without this the build
                // stopped at PartialChain whenever Ca held only the root,
                // while Java and Rust accepted the same setup.
                if (presented is not null)
                {
                    foreach (X509ChainElement element in presented.ChainElements)
                    {
                        chain.ChainPolicy.ExtraStore.Add(element.Certificate);
                    }
                }
                using var leaf = new X509Certificate2(certificate);
                return chain.Build(leaf);
            },
        };
    }

    /// <summary>Connects. Cancelling <paramref name="cancellationToken"/> abandons
    /// the wait with <see cref="OperationCanceledException"/>; a client that
    /// finishes connecting after that is closed, never leaked. See
    /// <see cref="Cancellation"/> for what cancellation means on a call.</summary>
    public static Task<NanocachedClient> ConnectAsync(Options options, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<NanocachedClient>(cancellationToken);
        }
        Task<NanocachedClient> work = ConnectCoreAsync(options);
        if (!cancellationToken.CanBeCanceled || work.IsCompleted)
        {
            return work;
        }
        var result = new TaskCompletionSource<NanocachedClient>(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationTokenRegistration registration =
            cancellationToken.Register(() => result.TrySetCanceled(cancellationToken));
        work.ContinueWith(
            finished =>
            {
                registration.Dispose();
                if (finished.IsCompletedSuccessfully)
                {
                    // Nobody is waiting any more: close the client rather than leak it.
                    if (!result.TrySetResult(finished.Result)) finished.Result.Close();
                }
                else if (finished.IsFaulted)
                {
                    result.TrySetException(finished.Exception!.InnerExceptions);
                }
                else
                {
                    result.TrySetCanceled();
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return result.Task;
    }

    private static async Task<NanocachedClient> ConnectCoreAsync(Options options)
    {
        if (options.Addresses.Count == 0)
        {
            throw new ArgumentException(
                "nanocached: connect() needs a non-empty addresses list", nameof(options));
        }
        if (options.ReconnectCooldown < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "nanocached: ReconnectCooldown must not be negative; set DisableReconnectCooldown "
                + "instead of a negative value to disable it");
        }
        if (options.CompressionThreshold < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                $"nanocached: CompressionThreshold must not be negative, got {options.CompressionThreshold}");
        }
        if (options.ReadHedgeAfter is TimeSpan hedgeAfter && hedgeAfter <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "nanocached: ReadHedgeAfter must be a positive duration");
        }
        // Without an upper bound a huge value passed connect and then made
        // every hedged read throw a raw ArgumentOutOfRangeException from
        // Task.Delay after leg 0 had started. A year is far past any useful
        // interval and is the bound the Java SDK uses for the same option.
        if (options.ReadHedgeAfter is TimeSpan hedgeAfterMax && hedgeAfterMax > MaxReadHedgeAfter)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                $"nanocached: ReadHedgeAfter must not exceed {MaxReadHedgeAfter.TotalDays:0} days, got {hedgeAfterMax}");
        }
        // Issue #488: an option that can have no effect in this
        // configuration is a misconfiguration, not something to ignore
        // quietly.
        if (options.ViaProxy && options.ReadHedgeAfter is not null)
        {
            throw new ArgumentException(
                "nanocached: ReadHedgeAfter has no effect with ViaProxy (a proxy connection has no replicas to hedge to); unset one of them",
                nameof(options));
        }
        if (options.Ca is not null && !options.Tls)
        {
            throw new ArgumentException(
                "nanocached: Ca is only used when Tls is true; enable Tls or unset Ca", nameof(options));
        }

        var client = new NanocachedClient(options);

        // Walk the addresses until one yields a working target; an
        // address that is unreachable, warming up (B, discovery HA), or knows
        // no live nodes is skipped — the next replica may do better.
        Exception? lastError = null;
        foreach (var (host, port) in client._addresses)
        {
            string key = $"{host}:{port}";
            // Only meaningful for a single configured address: with
            // multiple addresses, another client instance legitimately
            // holding connections to the same address makes this
            // heuristic false-positive (issue #12).
            if (client._addresses.Count == 1 && HasOpenTarget(key))
            {
                Console.Error.WriteLine(
                    $"nanocached: connect() called for {key} while a previous connection to it "
                    + "is still open — was close() forgotten?");
            }

            Identify.Result identified;
            try
            {
                identified = await Identify
                    .ConnectAndIdentifyAsync(host, port, client._authSecret, client._tls, options.ViaProxy)
                    .ConfigureAwait(false);
            }
            // AuthenticationException (a TLS certificate/handshake failure) is
            // not an IOException, so it needs naming here: an address whose
            // handshake fails is an unreachable address — try the next one,
            // like the other SDKs. It stays the thrown error if it is the
            // last one: a rejected certificate is a configuration error, and
            // a single-address connect surfaces it as the original exception.
            // A failed dial of the other kinds — refused, unresolvable, reset
            // or closed mid-handshake — becomes this SDK's own
            // ConnectionLostException (the original as InnerException, and
            // in the message), the shape every redial already throws
            // (OpenNodeConnectionAsync), so a `catch (NanocachedException)`
            // covers a connect that found no address reachable. The SDK's
            // own errors (a refused secret, a busy discovery server, a
            // malformed reply) are kept as they are.
            catch (Exception error) when (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or AuthenticationException)
            {
                // A seed that answers the handshake as no cache node (not
                // even with a handshake reply) is the plain configuration
                // error connect has always reported; the internal type is
                // for the redial and refresh paths.
                lastError = error is IOException or System.Net.Sockets.SocketException
                    ? new ConnectionLostException(
                        $"nanocached: could not connect to {key}: {error.Message}", error, requestNotSent: true)
                    : error is NotACacheNodeException
                        ? new NanocachedException(error.Message)
                        : error;
                continue;
            }

            try
            {
                switch (identified)
                {
                    // SDK proxy mode (issue #122): a configured address
                    // that identifies as a plain cache node is a
                    // configuration error, not a target to pin to the way
                    // non-proxy mode's NodeTarget case below does — ViaProxy
                    // only ever makes sense against discovery addresses.
                    // Fatal (not "try the next address"): every other
                    // configured address is presumably the same kind of
                    // mistake.
                    case Identify.NodeTarget node when options.ViaProxy:
                        node.Stream.Dispose();
                        throw new NanocachedException(
                            $"nanocached: ViaProxy requires discovery addresses, but {host}:{port} "
                            + "identifies as a cache node");

                    case Identify.NodeTarget node:
                        if (client._addresses.Count > 1)
                        {
                            Console.Error.WriteLine(
                                $"nanocached: {host}:{port} is a cache node, so this client is pinned "
                                + $"to that single server — the {client._addresses.Count - 1} remaining "
                                + "address(es) will not be used. Point addresses at discovery servers "
                                + "for cluster routing and failover.");
                        }
                        client._targetKey = key;
                        client._preferredAddress = client._addresses.IndexOf((host, port));
                        client._single = client.NewConnection(node.Stream, node.Tagged);
                        client._singleAddress = key;
                        client.StartKeepAlive();
                        return client;

                    // SDK proxy mode: an empty roster is exactly like an
                    // empty node list above — try the next discovery
                    // seed, another discovery replica may know of proxies
                    // this one hasn't heard announced yet.
                    case Identify.ProxyListTarget proxies when proxies.Proxies.Count == 0:
                        lastError = new NanocachedException(
                            $"nanocached: no proxies registered with discovery at {host}:{port}");
                        continue;

                    case Identify.ProxyListTarget proxies:
                        client._targetKey = key;
                        client._preferredAddress = client._addresses.IndexOf((host, port));
                        await client.OpenProxyAsync(proxies.Proxies).ConfigureAwait(false);
                        client.StartKeepAlive();
                        return client;

                    case Identify.ClusterTarget cluster when cluster.Nodes.Count == 0:
                        lastError = new NanocachedException(
                            $"nanocached: no live nodes registered with the discovery server at {host}:{port}");
                        continue;

                    case Identify.ClusterTarget cluster:
                        client._targetKey = key;
                        client._preferredAddress = client._addresses.IndexOf((host, port));
                        await client.OpenClusterAsync(cluster).ConfigureAwait(false);
                        client.StartKeepAlive();
                        return client;
                }
            }
            catch
            {
                client.Teardown();
                throw;
            }
        }

        throw lastError ?? new NanocachedException("nanocached: could not connect to any address");
    }

    /// <summary>Wraps a freshly identified node stream into a tracked
    /// <see cref="Connection"/>: increments <see cref="OpenTargets"/> for
    /// this client's <see cref="_targetKey"/> now, and decrements it
    /// exactly once whenever this connection eventually closes — however
    /// that happens (client.Close(), a refresh reconciling a departed
    /// node, a dead-connection replacement, or discarding a redial that
    /// raced a concurrent Close()).</summary>
    private Connection NewConnection(Stream stream, bool tagged)
    {
        string key = _targetKey!;
        IncrementOpenTarget(key);
        return new Connection(
            stream, tagged, () => DecrementOpenTarget(key), () => Interlocked.Increment(ref _transientRetries));
    }

    /// <summary>Dials every node discovery listed, concurrently. A node
    /// that can't be reached (issue #67: typically one that just died and
    /// discovery hasn't evicted yet — its liveness window is seconds long,
    /// and every key is still served by another owner when R &gt; 1) is
    /// installed without a connection and with its reconnect cooldown
    /// armed (<see cref="ArmReconnectCooldown"/>), exactly the state a
    /// member is in after dying mid-life, so requests for its keys fail
    /// over per request instead of the whole <see cref="ConnectAsync"/>
    /// failing. Only a cluster with <em>no</em> reachable node fails,
    /// with the last such dial error.</summary>
    private async Task OpenClusterAsync(Identify.ClusterTarget cluster)
    {
        List<DiscoveredNode> nodes = DedupeDiscoveredNodes(cluster.Nodes);
        var outcomes = await DialNodesAsync(nodes).ConfigureAwait(false);

        Exception? lastError = null;
        string? lastNonNodeAddress = null;
        Exception? fatal = null;
        int reachable = 0;
        foreach (var (node, connection, error) in outcomes)
        {
            if (connection is not null)
            {
                _members[node.Name] = new Member(node.Address, connection);
                reachable++;
                continue;
            }

            // A listed node that answers the handshake with a non-handshake
            // reply (an HTTP server that reused the address), or as
            // discovery/proxy (an IP reused by another process), is a dead
            // member like a refused dial, as in the other SDKs: the
            // redial path treats the same answer as a lost connection
            // that was never sent.
            if (error is ConnectionLostException or AuthenticationFailedException)
            {
                Exception dead = error is NotACacheNodeException { IsUnexpectedReply: false }
                    ? NotACacheNodeException.NeverIdentified(node.Address)
                    : error;
                _members[node.Name] = new Member(node.Address, null);
                ArmReconnectCooldown(node.Address, dead);
                lastError = dead;
                lastNonNodeAddress = error is NotACacheNodeException { IsUnexpectedReply: false } ? node.Address : null;
            }
            else
            {
                fatal ??= error;
            }
        }

        if (fatal is not null)
        {
            ExceptionDispatchInfo.Capture(fatal).Throw();
        }

        if (reachable == 0)
        {
            if (lastError is NotACacheNodeException notANode)
            {
                // No node reachable and the last failure was a non-node
                // answer: the plain exception, never the internal type. A
                // discovery/proxy answer keeps the configuration error's
                // text; a garbage handshake keeps its own message.
                throw new NanocachedException(lastNonNodeAddress is null
                    ? notANode.Message
                    : $"nanocached: discovery server returned a non-node address: {lastNonNodeAddress}");
            }
            ExceptionDispatchInfo.Capture(lastError!).Throw();
        }

        _ring = new HashRing(nodes.Select(node => node.Name).ToList());
        _replication = cluster.Replication;
    }

    /// <summary>Bound on how many of a roster's nodes are dialed at once by
    /// <see cref="DialNodesAsync"/>. A discovery roster can list up to
    /// <c>MaxNodeCount</c> (65536) nodes, and dialing them all at the same
    /// instant would open that many sockets and handshakes in one burst; the
    /// Java SDK caps its bootstrap dialers the same way
    /// (<c>MAX_BOOTSTRAP_DIALER_THREADS</c>). Internal and mutable only so
    /// tests can shrink it.</summary>
    internal static int MaxConcurrentDials = 64;

    /// <summary>Dials every node in <paramref name="nodes"/> with at most
    /// <see cref="MaxConcurrentDials"/> dials in flight, and gathers every
    /// outcome — a dial never throws out of here, whatever it fails with,
    /// so one bad node can neither fault the round nor orphan the
    /// connections its siblings already opened (they come back in the
    /// result for the caller to install or close). Shared by bootstrap
    /// (<see cref="OpenClusterAsync"/>) and refresh
    /// (<see cref="RefreshNodeListAsync"/>); results are in input
    /// order.</summary>
    private async Task<(DiscoveredNode Node, Connection? Connection, Exception? Error)[]> DialNodesAsync(
        IReadOnlyList<DiscoveredNode> nodes)
    {
        using var slots = new SemaphoreSlim(Math.Max(1, MaxConcurrentDials));

        async Task<(DiscoveredNode Node, Connection? Connection, Exception? Error)> DialNodeAsync(
            DiscoveredNode node)
        {
            await slots.WaitAsync().ConfigureAwait(false);
            try
            {
                return (node, await OpenNodeConnectionAsync(node.Address).ConfigureAwait(false), null);
            }
            catch (Exception error)
            {
                return (node, null, error);
            }
            finally
            {
                slots.Release();
            }
        }

        return await Task.WhenAll(nodes.Select(DialNodeAsync)).ConfigureAwait(false);
    }

    /// <summary>Drops repeated node names from discovery's raw list,
    /// first occurrence winning (issue #461, mirroring the Go SDK's
    /// <c>dedupeDiscoveredNodes</c> from issue #389). Without this, a
    /// duplicated name in the roster gets dialed and installed into
    /// <see cref="_members"/> twice: the second
    /// <c>_members[node.Name] = ...</c> write silently overwrites the
    /// first, leaking its connection (never closed, invisible to
    /// <see cref="Close"/> and <see cref="Stats"/>) — and dialing it
    /// twice in the first place is wasted, racy work. Called once, up
    /// front, by both <see cref="OpenClusterAsync"/> and
    /// <see cref="RefreshNodeListAsync"/> so every use of the roster
    /// downstream already sees unique names.</summary>
    private static List<DiscoveredNode> DedupeDiscoveredNodes(IReadOnlyList<DiscoveredNode> nodes)
    {
        var seen = new HashSet<string>(nodes.Count);
        var deduped = new List<DiscoveredNode>(nodes.Count);
        foreach (DiscoveredNode node in nodes)
        {
            if (seen.Add(node.Name))
            {
                deduped.Add(node);
            }
        }
        return deduped;
    }

    /// <summary>SDK proxy mode (issue #122): connects to exactly one of
    /// <paramref name="proxies"/>, picked at random (spreads a fleet of
    /// clients over the proxy fleet), failing over through the rest in
    /// random order on a dial failure. Leaves the client in its ordinary
    /// single-connection mode (<see cref="_ring"/> stays <c>null</c>) —
    /// a proxy owns every key, so there is no ring to build. Throws the
    /// last dial error when every proxy in the roster is unreachable,
    /// exactly like <see cref="OpenClusterAsync"/> does when every node
    /// is.</summary>
    private async Task OpenProxyAsync(IReadOnlyList<DiscoveredNode> proxies)
    {
        (Connection connection, string address) connected;
        try
        {
            connected = await ConnectToAnyProxyAsync(proxies).ConfigureAwait(false);
        }
        catch (NotACacheNodeException notAProxy)
        {
            // The initial connect reports a listed non-node as the plain
            // configuration error it is, as OpenClusterAsync does; the
            // internal type is for the reconnect failover, which routes on
            // it, and never reaches a caller.
            throw new NanocachedException(notAProxy.Message);
        }
        _single = connected.connection;
        _singleAddress = connected.address;
    }

    /// <summary>Shared by the initial SDK proxy mode connect
    /// (<see cref="OpenProxyAsync"/>) and reconnect failover
    /// (<see cref="DialProxyWithFailoverAsync"/>) — reusing one
    /// dial-and-pick routine rather than building it twice. Dials every
    /// proxy in <paramref name="proxies"/>, in a fresh random order each
    /// call (<see cref="ShuffleProxies"/>), and returns the first that
    /// connects — the same <see cref="OpenNodeConnectionAsync"/> a
    /// cluster node dial uses, since a proxy identifies exactly like one.
    /// Throws the last dial error when none connect, and
    /// <see cref="AlreadyClosedException"/> instead of dialing a further
    /// proxy once the client is closed.</summary>
    private async Task<(Connection Connection, string Address)> ConnectToAnyProxyAsync(
        IReadOnlyList<DiscoveredNode> proxies, bool throughCooldown = false)
    {
        Exception? lastError = null;
        foreach (DiscoveredNode proxy in ShuffleProxies(proxies))
        {
            if (_closed) throw new AlreadyClosedException();
            try
            {
                // A failover dials through the per-address cooldown (issue
                // #2168): a proxy that just failed is skipped with its
                // stored error, and one that fails now is put in cooldown.
                Connection connection = throughCooldown
                    ? await DialWithCooldownAsync(proxy.Address).ConfigureAwait(false)
                    : await OpenNodeConnectionAsync(proxy.Address).ConfigureAwait(false);
                return (connection, proxy.Address);
            }
            catch (Exception error) when (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException)
            {
                lastError = error;
            }
        }
        if (_closed) throw new AlreadyClosedException();
        throw lastError ?? new ConnectionLostException("nanocached: no proxy is reachable");
    }

    /// <summary>Fisher-Yates over a copy of <paramref name="proxies"/> —
    /// never mutates the roster the caller passed in.
    /// <see cref="Random.Shared"/> is thread-safe, so this needs no
    /// synchronization of its own even though several clients (or several
    /// concurrent redials on this one client) may shuffle at once.</summary>
    private static List<DiscoveredNode> ShuffleProxies(IReadOnlyList<DiscoveredNode> proxies)
    {
        var shuffled = proxies.ToList();
        for (int i = shuffled.Count - 1; i > 0; i--)
        {
            int j = Random.Shared.Next(i + 1);
            (shuffled[i], shuffled[j]) = (shuffled[j], shuffled[i]);
        }
        return shuffled;
    }

    // ── 公開 API ──────────────────────────────────────────────────

    /// <summary>How many nodes hold each key (client-side replication) — 1 against a single node.</summary>
    public int Replication => _ring is not null ? _replication : 1;

    public bool IsClosed => _closed;

    /// <summary>
    /// A snapshot of counters for failures this client swallows by
    /// design (client-side replication / fire-and-forget replica writes's replica-leg writes, read repair's
    /// read-repair, and node-list refresh) — see <see cref="ClientStats"/>
    /// for exactly what each counts. Nothing here ever fails an
    /// operation; this exists purely so an operator can detect
    /// replication silently degrading or a node-list refresh that is
    /// stuck failing.
    /// </summary>
    public ClientStats Stats() => new()
    {
        ReplicaWriteFailures = Interlocked.Read(ref _replicaWriteFailures),
        ReadRepairFailures = Interlocked.Read(ref _readRepairFailures),
        RefreshFailures = Interlocked.Read(ref _refreshFailures),
        TransientRetries = Interlocked.Read(ref _transientRetries),
        BackgroundWriteBugs = Interlocked.Read(ref _backgroundWriteBugs),
    };

    /// <summary>
    /// issue #105 — first-class namespaces: a lightweight handle scoping
    /// every get/set/delete to <paramref name="namespaceBytes"/> — the same
    /// key name in two namespaces is two independent entries (namespaces).
    /// Cheap: shares this client's connections, and nothing is dialed or
    /// allocated beyond the small wrapper itself. Forwards every call to
    /// this client's own internal (namespace, key) methods rather than
    /// duplicating any networking, so routing (HRW over (ns, key)),
    /// replication fan-out, hedged reads, <c>W</c> refresh-and-retry,
    /// response tags, and compression all behave exactly as calling this
    /// client directly does.
    ///
    /// <para><see cref="Namespace(string)"/> called with <c>""</c> (the
    /// empty namespace) returns a handle equivalent to this client itself
    /// — it sends the legacy <c>G</c>/<c>S</c>/<c>D</c> frames,
    /// byte-for-byte, and hashes exactly as an un-namespaced key always
    /// has. The handle is invalid once this client is closed: every method
    /// then throws the same <see cref="AlreadyClosedException"/> this
    /// client's own methods raise.</para>
    /// </summary>
    public NanocachedNamespace Namespace(byte[] namespaceBytes) => new(this, namespaceBytes);

    /// <summary>As <see cref="Namespace(byte[])"/>, with
    /// <paramref name="namespaceName"/> UTF-8 encoded.</summary>
    public NanocachedNamespace Namespace(string namespaceName) => Namespace(Utf8(namespaceName, "namespace"));

    // Strict — never silently replaces a malformed byte with U+FFFD; a
    // non-UTF-8 value raises DecoderFallbackException instead.
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>The UTF-8 encoding every <c>string</c> key, namespace
    /// and value overload uses. <c>Encoding.UTF8.GetBytes</c> silently
    /// replaces a lone surrogate (half of a UTF-16 pair with no partner)
    /// with U+FFFD, so <c>"x\uD800"</c> and <c>"x\uFFFD"</c> would
    /// address the same cache entry and a read under one key would
    /// return the other's value. A string that is not well-formed
    /// UTF-16 is rejected instead, the way every other caller mistake
    /// is.</summary>
    private static byte[] Utf8(string text, string what)
    {
        try
        {
            return StrictUtf8.GetBytes(text);
        }
        catch (EncoderFallbackException error)
        {
            throw new ArgumentException(
                $"nanocached: {what} is not well-formed UTF-16 (a lone surrogate at index {error.Index} "
                + "cannot be encoded as UTF-8)", what, error);
        }
    }

    public Task<string?> GetAsync(string key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<string?>(cancellationToken)
        : Cancellation.Abandonable(GetAsync(EmptyNamespace, key), cancellationToken);

    /// <summary>Returns the value decoded as UTF-8, or <c>null</c> when
    /// the key is missing. A value that is not valid UTF-8 raises
    /// <see cref="System.Text.DecoderFallbackException"/> — use
    /// <see cref="GetBytesAsync(byte[], CancellationToken)"/> for the raw bytes instead.</summary>
    public Task<string?> GetAsync(byte[] key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<string?>(cancellationToken)
        : Cancellation.Abandonable(GetAsync(EmptyNamespace, OwnReadKey(key, cancellationToken)), cancellationToken);

    /// <summary>issue #105: as <see cref="GetAsync(string, CancellationToken)"/>, scoped to
    /// <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to, rather than
    /// duplicating this client's networking.</summary>
    internal Task<string?> GetAsync(byte[] namespaceBytes, string key) =>
        GetAsync(namespaceBytes, Utf8(key, "key"));

    /// <summary>issue #105: as <see cref="GetAsync(byte[], CancellationToken)"/>, scoped to
    /// <paramref name="namespaceBytes"/>.</summary>
    internal async Task<string?> GetAsync(byte[] namespaceBytes, byte[] key)
    {
        byte[]? value = await GetBytesAsync(namespaceBytes, key).ConfigureAwait(false);
        return value is null ? null : StrictUtf8.GetString(value);
    }

    public Task<byte[]?> GetBytesAsync(string key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<byte[]?>(cancellationToken)
        : Cancellation.Abandonable(GetBytesAsync(EmptyNamespace, key), cancellationToken);

    /// <summary>Returns the raw value, or <c>null</c> when the key is
    /// missing. Transparently decompresses when <c>Compress</c> is
    /// enabled (value compression). With <c>ReadRepair</c>, a clean miss
    /// probes the remaining owners before being accepted as final
    /// (read repair).</summary>
    public Task<byte[]?> GetBytesAsync(byte[] key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<byte[]?>(cancellationToken)
        : Cancellation.Abandonable(GetBytesAsync(EmptyNamespace, OwnReadKey(key, cancellationToken)), cancellationToken);

    /// <summary>issue #105: as <see cref="GetBytesAsync(string, CancellationToken)"/>, scoped
    /// to <paramref name="namespaceBytes"/>.</summary>
    internal Task<byte[]?> GetBytesAsync(byte[] namespaceBytes, string key) =>
        GetBytesAsync(namespaceBytes, Utf8(key, "key"));

    /// <summary>issue #105: as <see cref="GetBytesAsync(byte[], CancellationToken)"/>, scoped
    /// to <paramref name="namespaceBytes"/> — this is the internal method
    /// <see cref="NanocachedNamespace"/> forwards to, rather than
    /// duplicating this client's networking.</summary>
    internal async Task<byte[]?> GetBytesAsync(byte[] namespaceBytes, byte[] key)
    {
        byte[]? value = await GetRawBytesAsync(namespaceBytes, key).ConfigureAwait(false);
        return value is null || !_compress ? value : Compression.DecompressValue(value, _inflateBudget);
    }

    /// <summary>Issue #1872: a read whose clean miss may be read-repaired
    /// also writes — <see cref="TryReadRepairAsync"/> sends the key to the
    /// primary — so an abandoned read must not keep reading a key array the
    /// caller may reuse after the cancellation (it would "repair" whatever
    /// key the buffer holds by then on its primary, with the replicas' copy
    /// and a <see cref="ReadRepairTtlSeconds"/> TTL). The caller's
    /// <c>byte[]</c> key is therefore owned (<see cref="Cancellation.Own"/>)
    /// at call time when read repair can run; otherwise an abandoned read
    /// only returns a value nobody awaits and the copy is skipped.</summary>
    internal byte[] OwnReadKey(byte[] key, CancellationToken cancellationToken) =>
        _readRepair && _ring is not null ? Cancellation.Own(key, cancellationToken) : key;

    /// <summary>The shared read path behind <see cref="GetBytesAsync(byte[], byte[])"/>
    /// and <see cref="GetWithTokenAsync(byte[], byte[])"/> (issue #141): the
    /// value's EXACT WIRE BYTES, before this client's own decompression
    /// step — a compression-enabled client never decompresses server-side,
    /// so these are the same bytes a <c>k</c>/<c>x</c>'s condition is
    /// evaluated against, and hashing anything else would silently
    /// produce a digest the server can never match.</summary>
    private async Task<byte[]?> GetRawBytesAsync(byte[] namespaceBytes, byte[] key)
    {
        ValidateKey(namespaceBytes, key);
        BeforeOperation();
        long started = System.Diagnostics.Stopwatch.GetTimestamp();
        bool afterRefresh = false;
        (byte[]? value, string? askedFirst) = await WithClusterRetryAsync(() =>
        {
            bool isRetry = afterRefresh;
            afterRefresh = true;
            return ReadAsync(namespaceBytes, key, connection => connection.GetAsync(namespaceBytes, key), isRetry);
        }).ConfigureAwait(false);
        if (value is null && _readRepair && _ring is not null)
        {
            TimeSpan elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
            TimeSpan recheckAfter = elapsed < ReadRepairRecheckMin ? ReadRepairRecheckMin
                : elapsed > ReadRepairRecheckMax ? ReadRepairRecheckMax
                : elapsed;
            value = await TryReadRepairAsync(namespaceBytes, key, askedFirst, recheckAfter).ConfigureAwait(false);
        }
        return value;
    }

    public Task<(string Value, string Token)?> GetWithTokenAsync(string key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<(string Value, string Token)?>(cancellationToken)
        : Cancellation.Abandonable(GetWithTokenAsync(EmptyNamespace, key), cancellationToken);

    /// <summary>issue #141 — compare-and-set: as <see cref="GetAsync(string, CancellationToken)"/>,
    /// but also returns a content digest ("CAS token") for the value, for
    /// use with <see cref="ReplaceAsync(string, string, string, long, CancellationToken)"/> or
    /// <see cref="DeleteIfMatchesAsync(string, string, CancellationToken)"/> — the same
    /// not-found convention (<c>null</c>) as a plain <c>GetAsync</c> miss.
    /// The digest is computed from the exact wire bytes (see
    /// <see cref="ContentDigest"/>'s doc comment), so it is always the one
    /// the server itself would compute, even with <c>Compress</c>
    /// enabled.</summary>
    public Task<(string Value, string Token)?> GetWithTokenAsync(byte[] key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<(string Value, string Token)?>(cancellationToken)
        : Cancellation.Abandonable(GetWithTokenAsync(EmptyNamespace, OwnReadKey(key, cancellationToken)), cancellationToken);

    /// <summary>issue #141: as <see cref="GetWithTokenAsync(string, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<(string Value, string Token)?> GetWithTokenAsync(byte[] namespaceBytes, string key) =>
        GetWithTokenAsync(namespaceBytes, Utf8(key, "key"));

    /// <summary>issue #141: as <see cref="GetWithTokenAsync(byte[], CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task<(string Value, string Token)?> GetWithTokenAsync(byte[] namespaceBytes, byte[] key)
    {
        byte[]? raw = await GetRawBytesAsync(namespaceBytes, key).ConfigureAwait(false);
        if (raw is null) return null;
        string token = ContentDigest(raw);
        byte[] value = _compress ? Compression.DecompressValue(raw, _inflateBudget) : raw;
        return (StrictUtf8.GetString(value), token);
    }

    public Task<(byte[] Value, string Token)?> GetBytesWithTokenAsync(string key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<(byte[] Value, string Token)?>(cancellationToken)
        : Cancellation.Abandonable(GetBytesWithTokenAsync(EmptyNamespace, key), cancellationToken);

    /// <summary>issue #141: as <see cref="GetWithTokenAsync(byte[], CancellationToken)"/>, but
    /// returns the raw (decompressed) value instead of decoding it as
    /// UTF-8 — the <see cref="GetBytesAsync(byte[], CancellationToken)"/> counterpart to
    /// <see cref="GetWithTokenAsync(byte[], CancellationToken)"/>.</summary>
    public Task<(byte[] Value, string Token)?> GetBytesWithTokenAsync(byte[] key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<(byte[] Value, string Token)?>(cancellationToken)
        : Cancellation.Abandonable(GetBytesWithTokenAsync(EmptyNamespace, OwnReadKey(key, cancellationToken)), cancellationToken);

    /// <summary>issue #141: as <see cref="GetBytesWithTokenAsync(string, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<(byte[] Value, string Token)?> GetBytesWithTokenAsync(byte[] namespaceBytes, string key) =>
        GetBytesWithTokenAsync(namespaceBytes, Utf8(key, "key"));

    /// <summary>issue #141: as <see cref="GetBytesWithTokenAsync(byte[], CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task<(byte[] Value, string Token)?> GetBytesWithTokenAsync(byte[] namespaceBytes, byte[] key)
    {
        byte[]? raw = await GetRawBytesAsync(namespaceBytes, key).ConfigureAwait(false);
        if (raw is null) return null;
        string token = ContentDigest(raw);
        byte[] value = _compress ? Compression.DecompressValue(raw, _inflateBudget) : raw;
        return (value, token);
    }

    /// <summary>read repair: probes the remaining owners of
    /// <paramref name="key"/> — every owner but <paramref name="askedFirst"/>,
    /// the node the read that missed took for the primary — in
    /// rank order, for a value. The first one that has it wins: its value
    /// is returned, and — detached, not awaited, but bounded and tracked
    /// via <see cref="_backgroundReplicaPermits"/> — the same pool that
    /// bounds replica writes, one combined cap —
    /// that same value repairs the true primary in the background (unless
    /// it is the primary that has it: a refresh during the read promoted
    /// it), with
    /// TTL <see cref="ReadRepairTtlSeconds"/> (the original TTL can't be
    /// recovered from a GET, and TTL 0 would permanently resurrect
    /// already-expired data). Every failure along the way (connection
    /// lost, WrongNode, another miss) is swallowed; nothing here may turn
    /// an already-accepted miss into an error. A failure repairing the
    /// primary specifically is counted via <see cref="Stats"/>'s
    /// <c>ReadRepairFailures</c>.
    ///
    /// Issue #2006: the repair is not written straight away. The
    /// background task first waits <paramref name="recheckAfter"/> (the
    /// primary read's round trip, clamped), then re-reads the primary,
    /// which must still answer a clean miss, and then the replica that hit,
    /// which must still return the same bytes. Only then is the repair
    /// written; any other outcome (a hit or a different value, <c>W</c>, an
    /// error, <see cref="Close"/> meanwhile) skips it without counting a
    /// failure. A delete that raced the read has by then reached the
    /// replica, so its value is not written back.</summary>
    private async Task<byte[]?> TryReadRepairAsync(
        byte[] namespaceBytes, byte[] key, string? askedFirst, TimeSpan recheckAfter)
    {
        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        if (names.Count == 0) return null;
        foreach (string name in names.Where(name => name != askedFirst))
        {
            byte[]? value;
            try
            {
                value = await ApplyReconnectingAsync(name, connection => connection.GetAsync(namespaceBytes, key))
                    .ConfigureAwait(false);
            }
            catch (Exception)
            {
                continue;
            }
            if (value is null) continue;

            if (name != names[0] && _backgroundReplicaPermits.Wait(0))
            {
                string primary = names[0];
                // The repair runs after this call has returned (thread-pool
                // queue, or the primary's redial), so it must not close over
                // the caller's own arrays: `value` is the very byte[] the
                // caller gets back when compression is off, and the
                // namespace / key may be reused at once. Always copied --
                // read repair is asynchronous whether or not
                // FireAndForgetReplicas is set, so OwnedForBackgroundLegs
                // (which keys off that option) does not apply. Taken only
                // past the permit check, so a skipped repair costs nothing.
                byte[] repairNamespace = (byte[])namespaceBytes.Clone();
                byte[] repairKey = (byte[])key.Clone();
                byte[] repairValue = (byte[])value.Clone();
                string replica = name;
                Task background = Task.Run(async () =>
                {
                    await Task.Delay(recheckAfter).ConfigureAwait(false);
                    if (_closed) return;
                    try
                    {
                        // The replica is re-read last: a racing delete
                        // reaches it last.
                        byte[]? primaryNow = await ApplyReconnectingAsync(
                            primary, connection => connection.GetAsync(repairNamespace, repairKey)).ConfigureAwait(false);
                        if (primaryNow is not null) return;
                        byte[]? replicaNow = await ApplyReconnectingAsync(
                            replica, connection => connection.GetAsync(repairNamespace, repairKey)).ConfigureAwait(false);
                        if (replicaNow is null || !replicaNow.AsSpan().SequenceEqual(repairValue)) return;
                    }
                    catch (Exception error) when (error is NanocachedException or IOException
                        or System.Net.Sockets.SocketException or ObjectDisposedException)
                    {
                        return; // the recheck failed: skip the repair, it is not a failed write
                    }
                    try
                    {
                        await ResendOnceIfNotSentAsync(
                            primary,
                            connection => connection.ReadRepairAsync(
                                repairNamespace, repairKey, repairValue, ReadRepairTtlSeconds))
                            .ConfigureAwait(false);
                    }
                    catch (Exception error) when (error is NanocachedException or IOException
                        or System.Net.Sockets.SocketException or ObjectDisposedException)
                    {
                        // Swallowed by design — see the doc comment; now
                        // counted via Stats().ReadRepairFailures. Narrowed
                        // to the connection layer's own failure types, so
                        // a programming bug here (e.g. a
                        // NullReferenceException) propagates instead of
                        // being treated identically to a dead primary.
                        // OperationCanceledException is deliberately not
                        // caught here either — it propagates too.
                        Interlocked.Increment(ref _readRepairFailures);
                        if (error is WrongNodeException) await MaybeRefreshAsync(force: true).ConfigureAwait(false);
                    }
                });
                // Bounded and tracked (fire-and-forget replica writes's mechanism,
                // reused here — the one shared pool, so replica legs and
                // repairs together never exceed
                // MaxInFlightBackgroundReplicaWrites): past the cap,
                // Wait(0) above just fails and this
                // particular repair is skipped rather than queued — a
                // missed repair is harmless, so there is no synchronous
                // fallback to await here the way replica writes have.
                _ = background.ContinueWith(
                    completed =>
                    {
                        // D3: the try/catch inside `background` already
                        // swallows every expected failure and counts a
                        // failed write-back via ReadRepairFailures — this
                        // observes whatever *escaped* that (a real bug; the
                        // deliberately uncaught OperationCanceledException
                        // from Close() cancels the task instead of faulting
                        // it). Reading .Exception marks it observed (a
                        // faulted background Task's exception would
                        // otherwise vanish silently — no logger callback
                        // exists in this SDK to hand it to instead), and it
                        // is counted as a bug, not as a failed write-back
                        // (issue #2194, as in Java).
                        if (completed.Exception is not null)
                        {
                            Interlocked.Increment(ref _backgroundWriteBugs);
                        }
                        _backgroundReplicaPermits.Release();
                    },
                    TaskScheduler.Default);
            }
            return value;
        }
        return null;
    }

    // ── batched get/set (issue #151) ─────────────────────────────────
    // m/o — see docs/protocol.html#multi. Every requested key's owner is
    // still resolved via HashRing/OwnerNames, exactly like a single
    // GetBytesAsync/SetAsync: GetManyBytesAsync groups keys by primary
    // owner and issues one `m` sub-frame per owner (batch chunking splits
    // an over-MaxBatchKeys or over-MaxRequestBytes group further, issue
    // #222); SetManyBytesAsync
    // groups by every owner across every rank, since one batch's keys
    // can place the same node as primary for one key and a replica for
    // another. A batch never fails as a whole (docs/protocol.html#multi):
    // GetManyBytesAsync returns every key that resolved, throwing
    // PartialWrongNodeException<T> (carrying that partial dictionary)
    // only if some keys are still wrong-node after one bounded
    // refresh-and-retry — the same policy GetBytesAsync's own
    // WithClusterRetryAsync applies, generalized to a per-key roster
    // instead of an all-or-nothing retry. SetManyBytesAsync has nothing
    // to return on success, so it just throws a plain WrongNodeException
    // on the same condition.

    /// <summary>As <see cref="GetManyBytesAsync(IReadOnlyList{string}, CancellationToken)"/>,
    /// decoding every hit as UTF-8.</summary>
    public Task<Dictionary<string, string>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<Dictionary<string, string>>(cancellationToken)
        : Cancellation.Abandonable(GetManyAsync(EmptyNamespace, keys), cancellationToken);

    /// <summary>issue #105: as <see cref="GetManyAsync(IReadOnlyList{string}, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal async Task<Dictionary<string, string>> GetManyAsync(byte[] namespaceBytes, IReadOnlyList<string> keys)
    {
        try
        {
            return DecodeMany(await GetManyBytesAsync(namespaceBytes, keys).ConfigureAwait(false));
        }
        catch (PartialWrongNodeException<Dictionary<string, byte[]>> partial)
        {
            throw new PartialWrongNodeException<Dictionary<string, string>>(DecodePartial(partial.PartialValues));
        }
        catch (PartialConnectionLostException<Dictionary<string, byte[]>> partial)
        {
            throw new PartialConnectionLostException<Dictionary<string, string>>(
                DecodePartial(partial.PartialValues), partial.InnerException!, partial.Message);
        }
    }

    private static Dictionary<string, string> DecodeMany(Dictionary<string, byte[]> raw)
    {
        var values = new Dictionary<string, string>(raw.Count);
        foreach ((string key, byte[] value) in raw)
        {
            values[key] = StrictUtf8.GetString(value);
        }
        return values;
    }

    /// <summary>Decodes the values a partial-result exception carries.
    /// Decoding is as strict as the success path's, but a stored value
    /// need not be valid UTF-8 (nothing on the write side enforces it), and
    /// a <see cref="DecoderFallbackException"/> thrown here would replace
    /// the wrong-node or connection-loss exception the caller needs, along
    /// with every other value already resolved. So a value the strict
    /// decoder rejects is left out rather than handed back with
    /// replacement characters (a cache must never return a value it did
    /// not store); the <c>...BytesAsync</c> variants still have the exact
    /// bytes.</summary>
    private static Dictionary<string, string> DecodePartial(Dictionary<string, byte[]> raw)
    {
        var values = new Dictionary<string, string>(raw.Count);
        foreach ((string key, byte[] value) in raw)
        {
            try
            {
                values[key] = StrictUtf8.GetString(value);
            }
            catch (DecoderFallbackException)
            {
                continue;
            }
        }
        return values;
    }

    /// <summary>Returns every requested key's raw value in one round trip
    /// per owner (batched get, docs/protocol.html#multi) — a missing key
    /// is simply absent from the returned dictionary, never an error, the
    /// same "a miss is not an error" contract <see cref="GetBytesAsync(byte[], CancellationToken)"/>
    /// itself has. <paramref name="keys"/> must be non-empty.
    ///
    /// <para>A batch never fails as a whole, and it survives an
    /// unreachable owner the way a single <see cref="GetBytesAsync(byte[], CancellationToken)"/>
    /// does: a key whose owner cannot be reached at the connection level
    /// (a dead node, a certificate this client cannot verify) is read
    /// from its next owner in rank order (see <see cref="MultiGetPassAsync"/>),
    /// so with replication the batch still resolves. If some keys are
    /// still wrong-node after one bounded refresh-and-retry, throws
    /// <see cref="PartialWrongNodeException{T}"/> whose
    /// <c>PartialValues</c> holds every key that DID resolve, rather than
    /// discarding a mostly-successful batch over a handful of stale
    /// placements. If some keys' every owner was unreachable, throws
    /// <see cref="PartialConnectionLostException{T}"/> (its
    /// <c>PartialValues</c> the keys that did resolve, its
    /// <c>InnerException</c> the last connection error), or the bare
    /// connection error when nothing resolved — a connection loss is
    /// never reported as a wrong-node answer. In single-node/proxy mode a
    /// <c>W</c> propagates immediately, exactly as
    /// <see cref="GetBytesAsync(byte[], CancellationToken)"/>'s own single-mode behavior does
    /// — there is no ring to refresh against.</para>
    ///
    /// <para>Larger batches are transparently split into more than one
    /// <c>m</c> sub-frame per owner (batch chunking, see
    /// <see cref="MaxBatchKeys"/> and, issue #222,
    /// <see cref="MaxRequestBytes"/>) — callers never need to think about
    /// this.</para></summary>
    public Task<Dictionary<string, byte[]>> GetManyBytesAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<Dictionary<string, byte[]>>(cancellationToken)
        : Cancellation.Abandonable(GetManyBytesAsync(EmptyNamespace, keys), cancellationToken);

    /// <summary>issue #105: as <see cref="GetManyBytesAsync(IReadOnlyList{string}, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task<Dictionary<string, byte[]>> GetManyBytesAsync(byte[] namespaceBytes, IReadOnlyList<string> keys)
    {
        if (keys.Count == 0)
        {
            throw new ArgumentException(
                "nanocached: GetManyAsync/GetManyBytesAsync requires at least one key", nameof(keys));
        }
        // A key that appears more than once is fetched once (the result
        // is a dictionary anyway). Without this, a list of many copies
        // of one key sent one `m` frame per 400 copies and retained
        // every frame's reply until the call returned, so about 60 KB of
        // request could hold hundreds of MB of replies.
        var distinct = new HashSet<string>(keys.Count);
        foreach (string key in keys)
        {
            if (!distinct.Add(key))
            {
                keys = keys.Distinct().ToList();
                break;
            }
        }
        var keyBytes = new byte[keys.Count][];
        for (int i = 0; i < keys.Count; i++)
        {
            byte[] bytes = Utf8(keys[i], "key");
            ValidateKey(namespaceBytes, bytes);
            keyBytes[i] = bytes;
        }
        BeforeOperation();

        var values = new Dictionary<string, byte[]>(keys.Count);
        // Cumulative decompressed bytes across this whole response — see
        // DecompressForBatch. A shared one-element holder so the bound
        // spans both cluster passes, not one pass.
        long[] budget = { 0 };

        if (_ring is null)
        {
            List<Connection.MultiEntry> entries;
            try
            {
                entries = await MultiGetChunkedAsync(null, namespaceBytes, keyBytes).ConfigureAwait(false);
            }
            catch (ChunkedBatchInterruptedException partial)
            {
                // issue #411: a later chunk's connection failure survived
                // the built-in reconnect — don't discard the earlier
                // chunks' already-decoded hits, carry them instead.
                var partialValues = new Dictionary<string, byte[]>(partial.CompletedEntries.Count);
                for (int i = 0; i < partial.CompletedEntries.Count; i++)
                {
                    Connection.MultiEntry entry = partial.CompletedEntries[i];
                    if (entry.Ok) partialValues[keys[i]] = DecompressForBatch(entry.Value!, budget);
                }
                throw new PartialConnectionLostException<Dictionary<string, byte[]>>(
                    partialValues, partial.InnerException!);
            }
            bool wrongNode = false;
            for (int i = 0; i < entries.Count; i++)
            {
                Connection.MultiEntry entry = entries[i];
                if (entry.Ok)
                {
                    values[keys[i]] = DecompressForBatch(entry.Value!, budget);
                }
                else if (entry.WrongNode)
                {
                    wrongNode = true;
                }
            }
            if (wrongNode) throw new PartialWrongNodeException<Dictionary<string, byte[]>>(values);
            return values;
        }

        (List<int> stillWrongNode, List<int> stillUnreachable, Exception? lastError) =
            await MultiGetPassAsync(namespaceBytes, keys, keyBytes, values, null, false, budget).ConfigureAwait(false);
        if (stillWrongNode.Count > 0 || stillUnreachable.Count > 0)
        {
            // One bounded refresh-and-retry, as before, over everything
            // still unresolved: a `W` is stale routing the refresh fixes;
            // a key whose every owner was stillUnreachable gets one more walk
            // of its (possibly re-ranked) owners, which is what the old
            // same-primary retry amounted to for it.
            await MaybeRefreshAsync(force: true).ConfigureAwait(false);
            stillWrongNode.AddRange(stillUnreachable);
            (stillWrongNode, stillUnreachable, Exception? secondError) =
                await MultiGetPassAsync(namespaceBytes, keys, keyBytes, values, stillWrongNode, true, budget).ConfigureAwait(false);
            lastError = secondError ?? lastError;
        }
        if (stillWrongNode.Count > 0) throw new PartialWrongNodeException<Dictionary<string, byte[]>>(values);
        if (stillUnreachable.Count > 0)
        {
            // Nothing answered `W` for these keys: every owner of each was
            // stillUnreachable, on both passes. That is a connection loss,
            // reported the way the single-node branch reports a mid-batch
            // one — with whatever did resolve attached — or as the bare
            // connection error when nothing resolved, exactly as ReadAsync
            // throws for a single key. A ChunkedBatchInterruptedException
            // is internal: its entries were already applied in the pass,
            // so only the connection error it wraps goes to the caller.
            Exception cause = lastError is ChunkedBatchInterruptedException interrupted
                ? interrupted.InnerException!
                : lastError ?? new ConnectionLostException("nanocached: no owner is reachable for these keys");
            if (values.Count > 0)
            {
                throw new PartialConnectionLostException<Dictionary<string, byte[]>>(
                    values, cause,
                    $"nanocached: could not reach any owner of {stillUnreachable.Count} of {keys.Count} keys: "
                    + cause.Message);
            }
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(cause).Throw();
        }
        return values;
    }

    /// <summary><c>Compress</c>'s decompression step (see
    /// <see cref="GetBytesAsync(byte[], byte[])"/>), generalized so
    /// <see cref="GetManyBytesAsync(byte[], IReadOnlyList{string})"/>'s
    /// per-entry splicing can share it: a no-op when <c>Compress</c> is
    /// off.</summary>
    private byte[] MaybeDecompress(byte[] value) => _compress ? Compression.DecompressValue(value, _inflateBudget) : value;

    /// <summary>Decompresses one hit value for a <c>GetMany</c> batch and
    /// charges its decompressed size against the response's cumulative
    /// budget (issue #386). <see cref="Compression.DecompressValue(byte[], Compression.InflateBudget?)"/>
    /// already caps a single value; this bounds the whole response so a
    /// batch of highly compressible values can't amplify that per-value
    /// cap into gigabytes of allocation. Locked on the budget holder
    /// because <see cref="RunMultiGetLegAsync"/> runs one leg per owner
    /// concurrently: once the budget is crossed, remaining entries (in
    /// this and other legs) fail before decompressing rather than each
    /// allocating another value first — peak allocation is therefore the
    /// budget plus one value per concurrent leg.
    ///
    /// <para>The budget only applies when <c>Compress</c> is actually
    /// enabled (issue #410b) — with it off, <see cref="MaybeDecompress"/>
    /// is a no-op and the per-response read size already bounds this path
    /// on its own, so charging it here would just be an undocumented
    /// total-batch cap on uncompressed batches. And the current entry is
    /// charged before the cap is checked (issue #410a) so the entry that
    /// actually crosses it is caught — and excluded — rather than
    /// slipping through, which matters most when it is the last hit in
    /// the response.</para></summary>
    private byte[] DecompressForBatch(byte[] raw, long[] budget)
    {
        lock (budget)
        {
            byte[] value = MaybeDecompress(raw);
            if (_compress)
            {
                budget[0] += value.Length;
                if (budget[0] > Compression.MaxMultiGetDecompressedBytes)
                {
                    throw new DecompressionException(
                        "nanocached: cumulative decompressed size of this GetMany response " +
                        "exceeds the maximum — possible decompression bomb across the batch");
                }
            }
            return value;
        }
    }

    private sealed class TouchedDecompressionBudget
    {
        public long Inflated { get; set; }

        public long Returned { get; set; }
    }

    private byte[]? DecompressTouchedOrLeaveOut(byte[] raw, TouchedDecompressionBudget budget)
    {
        if (!_compress) return raw;
        if (budget.Inflated >= Compression.MaxGetManyAndTouchInflatedBytes) return null;
        byte[] value;
        try
        {
            value = Compression.DecompressValue(raw, _inflateBudget);
        }
        catch (DecompressionException leftOut)
        {
            budget.Inflated += leftOut.InflatedBytes;
            return null;
        }
        budget.Inflated += value.Length;
        if (budget.Returned + value.Length > Compression.MaxMultiGetDecompressedBytes) return null;
        budget.Returned += value.Length;
        return value;
    }

    /// <summary>
    /// issue #411 — internal signal only, never seen outside this file.
    /// Thrown by <see cref="MultiGetChunkedAsync"/>/
    /// <see cref="MultiSetChunkedAsync"/> when a chunk's connection failure
    /// (surviving <see cref="ApplyReconnectingAsync{T}"/>'s own built-in
    /// redial-and-retry) interrupts a chunked call after at least one
    /// earlier chunk of THAT call already completed. <see cref="CompletedEntries"/>
    /// holds those chunks' entries, in request order, corresponding 1:1 to
    /// the prefix of whatever key/value arrays the failing
    /// <see cref="MultiGetChunkedAsync"/>/<see cref="MultiSetChunkedAsync"/>
    /// call was given — <see cref="GetManyBytesAsync(byte[], IReadOnlyList{string})"/>/
    /// <see cref="SetManyBytesAsync(byte[], IReadOnlyDictionary{string, byte[]}, long)"/>'s
    /// single-mode branch and <see cref="RunMultiSetLegAsync"/> (cluster
    /// mode) each translate this into whatever "partial success" means for
    /// their own public contract (a <see cref="PartialConnectionLostException{T}"/>
    /// for the single-mode callers; per-key retry/replica-failure
    /// bookkeeping for the cluster leg runner) instead of losing it. Never
    /// thrown when the very first chunk is the one that fails — there is
    /// nothing to attach yet, so a bare connection-layer exception
    /// propagates unchanged in that case, exactly as before this fix.
    /// </summary>
    private sealed class ChunkedBatchInterruptedException : Exception
    {
        public IReadOnlyList<Connection.MultiEntry> CompletedEntries { get; }

        /// <summary>issue #901: how many leading keys of the call the
        /// failed request may have reached the node with — 0 unless it was
        /// an expiring (<c>ttl == 0</c>) touch whose frame may have been
        /// applied, in which case the unresolved keys below this index
        /// must not be resent.</summary>
        public int SentEnd { get; }

        public ChunkedBatchInterruptedException(
            IReadOnlyList<Connection.MultiEntry> completedEntries, Exception inner, int sentEnd = 0)
            : base(inner.Message, inner)
        {
            CompletedEntries = completedEntries;
            SentEnd = sentEnd;
        }
    }

    /// <summary>Issues one or more <c>m</c> sub-frames against
    /// <paramref name="slot"/>'s connection (<c>null</c> for the
    /// single/proxy target) — already grouped to one owner by the caller
    /// — splitting so a sub-frame never exceeds <see cref="MaxBatchKeys"/>
    /// keys OR (issue #222) <see cref="MaxRequestBytes"/> of cumulative
    /// namespace+key wire bytes (batch chunking), whichever comes first.
    /// A single key always fits on its own — <see cref="ValidateKey"/>
    /// already guarantees that — so the byte bound only ever closes a
    /// chunk early, never drops an entry.
    ///
    /// <para>issue #411: when a chunk after the first one fails at the
    /// connection level (surviving <see cref="ApplyReconnectingAsync{T}"/>'s
    /// own redial-and-retry), throws <see cref="ChunkedBatchInterruptedException"/>
    /// carrying every earlier chunk's already-completed entries instead of
    /// discarding them — see that type's doc comment. A first-chunk
    /// failure has nothing to attach yet, so it propagates as the bare
    /// underlying exception, unchanged.</para></summary>
    private Task<List<Connection.MultiEntry>> MultiGetChunkedAsync(
        string? slot, byte[] namespaceBytes, byte[][] keys) =>
        MultiKeysChunkedAsync(
            slot, namespaceBytes, keys, (connection, chunk) => connection.MultiGetAsync(namespaceBytes, chunk));

    /// <summary><see cref="MultiGetChunkedAsync"/>'s chunking over any
    /// key-list command: <paramref name="send"/> issues one sub-frame for
    /// the chunk it is given (issue #871: <c>y</c> shares <c>m</c>'s
    /// chunking, since both carry only keys).</summary>
    private async Task<List<Connection.MultiEntry>> MultiKeysChunkedAsync(
        string? slot, byte[] namespaceBytes, byte[][] keys,
        Func<Connection, IReadOnlyList<byte[]>, Task<List<Connection.MultiEntry>>> send,
        bool expiring = false, int maxKeys = MaxBatchKeys, WriteOrder.BatchAdmission? admission = null)
    {
        var entries = new List<Connection.MultiEntry>(new Connection.MultiEntry[keys.Length]);
        int start = 0;
        while (start < keys.Length)
        {
            long total = namespaceBytes.Length + MultiGetHeaderAllowance + keys[start].Length;
            int end = start + 1;
            while (end < keys.Length && end - start < maxKeys)
            {
                long next = MultiGetHeaderAllowance + keys[end].Length;
                if (total + next > MaxRequestBytes) break;
                total += next;
                end++;
            }
            int[] positions = WithoutOvertaken(keys, start, end, admission, entries);
            if (positions.Length == 0)
            {
                start = end;
                continue;
            }
            byte[][] chunk = Pick(keys, positions);
            List<Connection.MultiEntry> chunkEntries;
            try
            {
                chunkEntries = expiring
                    ? await ApplyReconnectingUnlessSentAsync(
                        slot, connection => send(connection, chunk)).ConfigureAwait(false)
                    : await ApplyReconnectingAsync(
                        slot, connection => send(connection, chunk)).ConfigureAwait(false);
            }
            catch (NotAdmittedException) when (chunk.Any(key => admission!.Overtaken(key)))
            {
                continue;
            }
            catch (UnsafeToReplayException sent)
            {
                // issue #901: an expiring touch whose frame may have been
                // applied. The failed chunk's keys must not be resent;
                // later chunks were never sent.
                throw new ChunkedBatchInterruptedException(entries.GetRange(0, start), sent.Unwrap(), end);
            }
            catch (Exception error) when (start > 0 && (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or ObjectDisposedException))
            {
                throw new ChunkedBatchInterruptedException(entries.GetRange(0, start), error);
            }
            for (int i = 0; i < positions.Length; i++)
            {
                entries[positions[i]] = chunkEntries[i];
            }
            start = end;
        }
        return entries;
    }

    private static int[] WithoutOvertaken(
        byte[][] keys, int start, int end, WriteOrder.BatchAdmission? admission, List<Connection.MultiEntry> entries)
    {
        var positions = new List<int>(end - start);
        for (int i = start; i < end; i++)
        {
            if (admission?.Overtaken(keys[i]) == true) entries[i] = Connection.MultiEntry.Stored();
            else positions.Add(i);
        }
        return positions.ToArray();
    }

    private static byte[][] Pick(byte[][] items, int[] positions) =>
        Array.ConvertAll(positions, position => items[position]);

    /// <summary>One pass of <see cref="GetManyBytesAsync(byte[], IReadOnlyList{string})"/>'s
    /// cluster routing, with the same owner fallback a single
    /// <c>Get</c> has (<see cref="ReadAsync{T}"/>). The given indices
    /// (every key, when <paramref name="retryIndices"/> is <c>null</c> —
    /// the initial pass — or just the keys a previous pass left
    /// unresolved) are grouped by their current owner and one (possibly
    /// chunked) <c>m</c> exchange is dispatched per owner concurrently;
    /// hits are spliced into <paramref name="values"/>. A key whose owner
    /// answered a per-key <c>W</c> is done for this pass: that is stale
    /// routing, and the caller's refresh is the answer, exactly as
    /// <see cref="ReadAsync{T}"/> rethrows a <see cref="WrongNodeException"/>
    /// rather than trying the next owner. In the pass after the refresh
    /// (<paramref name="afterRefresh"/>) it moves on to its next owner
    /// instead, as in <see cref="ReadAsync{T}"/>, and ends the pass on a
    /// <c>W</c> only once no owner answered. A key whose owner group failed
    /// at the connection level — a dead or unreachable node, a
    /// certificate this client cannot verify, a possibly idle-closed
    /// connection; indistinguishable, the stance <see cref="ReadAsync{T}"/>
    /// takes — is sent to its <em>next</em> owner in rank order, the same
    /// walk <see cref="ReadAsync{T}"/> does for one key, until an owner
    /// answers or the key has run out of owners. On a chunked group only
    /// the keys from the failing chunk onward move on (issue #411 / #485;
    /// the hits earlier chunks returned are kept).
    ///
    /// <para>Returns the indices that ended the pass on a <c>W</c>, the
    /// indices whose every owner was unreachable, and the last
    /// connection-level error seen (<c>null</c> when there was none).
    /// Keys with no owners at all (an empty ring view) count as <c>W</c>:
    /// a refresh may populate it. Called once for the initial pass and
    /// once more, if needed, after a single forced refresh.</para></summary>
    private async Task<(List<int> WrongNode, List<int> Unreachable, Exception? LastError)> MultiGetPassAsync(
        byte[] namespaceBytes, IReadOnlyList<string> keys, byte[][] keyBytes,
        Dictionary<string, byte[]> values, List<int>? retryIndices, bool afterRefresh, long[] budget)
    {
        List<int> pending = retryIndices is null ? Enumerable.Range(0, keys.Count).ToList() : new List<int>(retryIndices);
        var failed = new Dictionary<int, List<string>>();
        var refused = new HashSet<int>();
        var wrongNode = new List<int>();
        var unreachable = new List<int>();
        Exception? lastError = null;

        void MoveOn(IEnumerable<int> indices, string owner)
        {
            foreach (int idx in indices)
            {
                if (!failed.TryGetValue(idx, out List<string>? tried)) failed[idx] = tried = new List<string>();
                tried.Add(owner);
                pending.Add(idx);
            }
        }

        while (pending.Count > 0)
        {
            var groups = new Dictionary<string, List<int>>();
            foreach (int idx in pending)
            {
                IReadOnlyList<string> owners = OwnerNames(namespaceBytes, keyBytes[idx]);
                if (owners.Count == 0)
                {
                    wrongNode.Add(idx);
                }
                else if (owners.FirstOrDefault(name => !(failed.TryGetValue(idx, out List<string>? tried)
                    && tried.Contains(name))) is not string owner)
                {
                    (refused.Contains(idx) ? wrongNode : unreachable).Add(idx);
                }
                else
                {
                    if (!groups.TryGetValue(owner, out List<int>? group))
                    {
                        group = new List<int>();
                        groups[owner] = group;
                    }
                    group.Add(idx);
                }
            }
            pending = new List<int>();

            var legs = new List<(string Owner, Task<MultiGetLegResult> Leg)>(groups.Count);
            foreach ((string owner, List<int> groupIndices) in groups)
            {
                Task<MultiGetLegResult> leg = RunMultiGetLegAsync(namespaceBytes, owner, groupIndices, keys, keyBytes, values, budget);
                Cancellation.ObserveFault(leg);
                legs.Add((owner, leg));
            }
            foreach ((string owner, Task<MultiGetLegResult> leg) in legs)
            {
                MultiGetLegResult result = await leg.ConfigureAwait(false);
                if (afterRefresh)
                {
                    refused.UnionWith(result.WrongNode);
                    MoveOn(result.WrongNode, owner);
                }
                else
                {
                    wrongNode.AddRange(result.WrongNode);
                }
                if (result.Error is null) continue;
                lastError = result.Error;
                if ((lastError as ChunkedBatchInterruptedException)?.InnerException is AlreadyClosedException
                    || lastError is AlreadyClosedException)
                {
                    refused.ExceptWith(result.Unresolved);
                }
                MoveOn(result.Unresolved, owner);
            }
        }
        return (wrongNode, unreachable, lastError);
    }

    /// <summary>What one owner group's <c>m</c> exchange left behind
    /// (<see cref="RunMultiGetLegAsync"/>): the indices that answered
    /// <c>W</c>, the indices the group never resolved because of a
    /// connection-level failure (the whole group when its first chunk
    /// failed, the tail from the failing chunk onward otherwise), and
    /// that failure (<c>null</c> when the group completed).</summary>
    private readonly record struct MultiGetLegResult(List<int> WrongNode, List<int> Unresolved, Exception? Error);

    /// <summary>One owner group's <c>m</c> exchange: hits are spliced into
    /// <paramref name="values"/> (a client-side <c>Compress</c> mismatch
    /// propagates, aborting the batch immediately — never fed into the
    /// retry pass, since it isn't a routing outcome); a per-key <c>W</c>
    /// is reported as such; a connection-level failure (indistinguishable
    /// from a possibly-idle-closed connection, same stance
    /// <see cref="ApplyReconnectingAsync{T}"/>'s own callers take
    /// elsewhere) reports whatever the group's chunk(s) never resolved so
    /// <see cref="MultiGetPassAsync"/> can send those keys to their next
    /// owner — the whole group when its first chunk failed, only the tail
    /// from the failing chunk onward when an earlier chunk had already
    /// succeeded (issue #411 / #485; those hits are kept, as the multi-set
    /// leg and the other SDKs do).</summary>
    private async Task<MultiGetLegResult> RunMultiGetLegAsync(
        byte[] namespaceBytes, string owner, List<int> groupIndices,
        IReadOnlyList<string> keys, byte[][] keyBytes, Dictionary<string, byte[]> values,
        long[] budget)
    {
        var groupKeys = new byte[groupIndices.Count][];
        for (int i = 0; i < groupIndices.Count; i++)
        {
            groupKeys[i] = keyBytes[groupIndices[i]];
        }

        IReadOnlyList<Connection.MultiEntry> entries;
        // issue #485: how many leading entries are real results. Equal to
        // the group size on success; on a ChunkedBatchInterruptedException
        // it is the count of entries the chunks before the failing one
        // already fetched, and everything from there on moves to the next
        // owner untouched.
        int resolved;
        Exception? error = null;
        try
        {
            entries = await MultiGetChunkedAsync(owner, namespaceBytes, groupKeys).ConfigureAwait(false);
            resolved = entries.Count;
        }
        catch (ChunkedBatchInterruptedException partial)
        {
            // issue #411 / #485: a chunk after the first failed at the
            // connection level (surviving the built-in redial) — keep the
            // earlier chunks' hits; only the unresolved tail moves on.
            entries = partial.CompletedEntries;
            resolved = entries.Count;
            error = partial;
        }
        catch (NanocachedException first)
        {
            // The first chunk itself failed: nothing resolved, the whole
            // group moves on to its next owner.
            return new MultiGetLegResult(new List<int>(), new List<int>(groupIndices), first);
        }

        var wrongNode = new List<int>();
        for (int i = 0; i < resolved; i++)
        {
            int idx = groupIndices[i];
            Connection.MultiEntry entry = entries[i];
            if (entry.WrongNode)
            {
                wrongNode.Add(idx);
            }
            else if (entry.Ok)
            {
                // Under lock: multiple owner legs run concurrently and
                // Dictionary isn't thread-safe for concurrent writers.
                lock (values)
                {
                    values[keys[idx]] = DecompressForBatch(entry.Value!, budget);
                }
            }
        }
        return new MultiGetLegResult(wrongNode, groupIndices.GetRange(resolved, groupIndices.Count - resolved), error);
    }

    /// <summary><paramref name="ttlSeconds"/> of 0 (the default) means no expiry.</summary>
    public Task SetAsync(string key, string value, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled(cancellationToken)
        : Cancellation.Abandonable(SetAsync(EmptyNamespace, key, value, ttlSeconds), cancellationToken);

    /// <summary><paramref name="ttlSeconds"/> of 0 (the default) means no
    /// expiry. Transparently compresses values at or above
    /// <c>CompressionThreshold</c> when <c>Compress</c> is enabled
    /// (value compression).</summary>
    public Task SetAsync(byte[] key, byte[] value, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled(cancellationToken)
        : Cancellation.Abandonable(SetAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), Cancellation.Own(value, cancellationToken), ttlSeconds), cancellationToken);

    /// <summary>issue #105: as <see cref="SetAsync(string, string, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task SetAsync(byte[] namespaceBytes, string key, string value, long ttlSeconds = 0) =>
        SetAsync(namespaceBytes, Utf8(key, "key"), Utf8(value, "value"), ttlSeconds);

    /// <summary>issue #105: as <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task SetAsync(byte[] namespaceBytes, byte[] key, byte[] value, long ttlSeconds = 0)
    {
        if (ttlSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ttlSeconds), $"nanocached: ttlSeconds must be non-negative, got {ttlSeconds}");
        }
        ValidateKeyAndValue(namespaceBytes, key, value);
        byte[] outgoing = _compress ? Compression.CompressValue(value, _compressionThreshold) : value;
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        // Compression may hand the caller's array back (a value below the
        // threshold is sent as is), so the copy is by identity, not by option.
        if (ReferenceEquals(outgoing, value)) outgoing = OwnedForBackgroundLegs(outgoing);
        BeforeOperation();
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: true);
        await SettlingClusterRetryAsync<object?>(call, async () =>
        {
            await WriteAsync<object?>(call, namespaceBytes, key, async (connection, admit) =>
            {
                await connection.SetAsync(namespaceBytes, key, outgoing, ttlSeconds, admit).ConfigureAwait(false);
                return null;
            }).ConfigureAwait(false);
            return null;
        }).ConfigureAwait(false);
    }

    public Task<bool> DeleteAsync(string key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(DeleteAsync(EmptyNamespace, key), cancellationToken);

    /// <summary>Returns whether the key existed before this call.
    ///
    /// <para>In a cluster the other owners are sent their delete only after
    /// the primary has answered, not alongside it (as for a touch with TTL
    /// 0), so a primary that cannot be reached or answers <c>W</c> is
    /// rerouted while the surviving owner still holds the entry. When the
    /// primary still cannot be reached after that retry, the other owners
    /// are sent the delete before the <see cref="ConnectionLostException"/>
    /// is thrown.</para></summary>
    public Task<bool> DeleteAsync(byte[] key, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(DeleteAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken)), cancellationToken);

    /// <summary>issue #105: as <see cref="DeleteAsync(string, CancellationToken)"/>, scoped to
    /// <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<bool> DeleteAsync(byte[] namespaceBytes, string key) =>
        DeleteAsync(namespaceBytes, Utf8(key, "key"));

    /// <summary>issue #105: as <see cref="DeleteAsync(byte[], CancellationToken)"/>, scoped to
    /// <paramref name="namespaceBytes"/>. Returns whether the key existed
    /// before this call.</summary>
    internal async Task<bool> DeleteAsync(byte[] namespaceBytes, byte[] key)
    {
        ValidateKey(namespaceBytes, key);
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        BeforeOperation();
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: true);
        try
        {
            return await WithClusterRetryAsync(
                () => WriteAsync(
                    call, namespaceBytes, key,
                    (connection, admit) => connection.DeleteAsync(namespaceBytes, key, admit), primaryFirst: true))
                .ConfigureAwait(false);
        }
        catch (ConnectionLostException) when (_ring is not null)
        {
            // Issue #2007: a primary that is dead but still listed (until
            // discovery's liveness timeout) fails the retry after the forced
            // refresh too, so the primary-first fan-out never sent the other
            // owners theirs. A read falling back to them would then return
            // the deleted value, and one of them would be promoted with it.
            // A delete is safe to apply at any time, so they get it now, all
            // at once and awaited, before the error is rethrown; the caller
            // still gets the error, so the bool keeps meaning what the
            // primary answered. A W or any other error leaves them alone.
            call.Settle(wrote: true);
            await ApplyOnOtherOwnersAsync(
                call, namespaceBytes, key, (connection, admit) => connection.DeleteAsync(namespaceBytes, key, admit))
                .ConfigureAwait(false);
            throw;
        }
        catch (Exception error)
        {
            SettleFailed(call, error);
            throw;
        }
    }

    // ── Touch (issue #825) ───────────────────────────────────────────

    /// <summary>Replaces the TTL of an existing entry in place, without
    /// rewriting its value (issue #825), and returns whether the key
    /// existed: <c>false</c> for a missing or expired key, which a touch
    /// never creates. <paramref name="ttlSeconds"/> is counted from the
    /// moment the node receives the request and has no default:
    /// <c>null</c> removes the TTL, 0 expires the entry at once (the
    /// opposite of <see cref="SetAsync(string, string, long, CancellationToken)"/>, where 0
    /// means no expiry), and a negative value throws
    /// <see cref="ArgumentOutOfRangeException"/> before any I/O.
    ///
    /// <para>Unlike INCR and the compare-and-set family a touch is
    /// idempotent, so a request whose reply was lost is retried like
    /// get/set/delete are, never thrown as
    /// <see cref="ConnectionLostException"/> — with one exception (issue
    /// #901): 0 expires the entry, so a resend after the node already
    /// applied it would answer <c>false</c> for a key that existed. With
    /// <paramref name="ttlSeconds"/> 0 the request is retried only when it
    /// provably never reached the wire (a wrong-node answer, a failed dial,
    /// a connection already known dead); a connection lost after it was
    /// sent throws <see cref="ConnectionLostException"/>, as Incr does, and
    /// the entry may or may not have expired. In a cluster it goes to every
    /// owner, like a set, and the primary's answer is returned. With
    /// <paramref name="ttlSeconds"/> 0 (issue #934) the other owners are sent
    /// theirs only after the primary has answered, not alongside it, so a
    /// primary that cannot be reached or answers <c>W</c> is rerouted while
    /// the surviving owner still holds the entry; those legs therefore run
    /// outside the pipelined-order guarantee, as the retry paths do. When
    /// the primary's reply is lost after the request was sent (issue
    /// #2056), the other owners are sent the touch before the
    /// <see cref="ConnectionLostException"/> is thrown. A primary still
    /// unreachable after the retry was never sent it, so no other owner is
    /// touched either (issue #2142): a resend once discovery has dropped
    /// the primary still finds the entry. Throws
    /// <see cref="ServerTooOldException"/> against a node that predates the
    /// command.</para></summary>
    public Task<bool> TouchAsync(string key, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(TouchAsync(EmptyNamespace, key, ttlSeconds), cancellationToken);

    /// <summary>As <see cref="TouchAsync(string, long?, CancellationToken)"/>.</summary>
    public Task<bool> TouchAsync(byte[] key, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(TouchAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), ttlSeconds), cancellationToken);

    /// <summary>issue #105: as <see cref="TouchAsync(string, long?, CancellationToken)"/>, scoped to
    /// <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<bool> TouchAsync(byte[] namespaceBytes, string key, long? ttlSeconds) =>
        TouchAsync(namespaceBytes, Utf8(key, "key"), ttlSeconds);

    /// <summary>issue #105: as <see cref="TouchAsync(byte[], long?, CancellationToken)"/>, scoped to
    /// <paramref name="namespaceBytes"/>.</summary>
    internal async Task<bool> TouchAsync(byte[] namespaceBytes, byte[] key, long? ttlSeconds)
    {
        ValidateTouchTtl(ttlSeconds);
        ValidateKey(namespaceBytes, key);
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        await BeforeTouchAsync(ttlSeconds).ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: ttlSeconds == 0);
        bool replaySafe = ttlSeconds != 0;
        try
        {
            return await SettlingClusterRetryAsync(
                call,
                () => WriteAsync(
                    call, namespaceBytes, key,
                    (connection, admit) => connection.TouchAsync(
                        namespaceBytes, key, ttlSeconds, admit, unrepeatable: !replaySafe),
                    (connection, admit) => connection.TouchAsync(namespaceBytes, key, ttlSeconds, admit),
                    replaySafe: replaySafe, primaryFirst: !replaySafe))
                .ConfigureAwait(false);
        }
        catch (UnsafeToReplayException error)
        {
            // issue #901: the touch may already have been applied and
            // expired the key — surface the connection loss, never resend.
            await ExpireOnOtherOwnersAsync(call, namespaceBytes, key).ConfigureAwait(false);
            throw error.Unwrap();
        }
    }

    /// <summary>Issue #2056: the primary leg of a touch with a TTL of 0
    /// was sent and its reply lost (<see cref="UnsafeToReplayException"/>,
    /// the <see cref="ConnectionLostException.RequestNotSent"/> boundary
    /// Incr/CAS use), so the primary may have expired the entry. The
    /// deferred fan-out of <see cref="WriteAsync{T}"/> never sent the
    /// other owners theirs, so a read falling back to them would return
    /// the value the caller expired, and one of them would be promoted
    /// with it. They get the plain touch now, all at once and awaited
    /// (even with <c>FireAndForgetReplicas</c>), before the caller's error
    /// is thrown; a failed leg counts in <c>ReplicaWriteFailures</c>. The
    /// same rule as a delete's (issue #2007). Nothing to do outside a
    /// cluster.
    ///
    /// <para>Not called for a primary leg that was never sent (issue
    /// #2142: the primary is dead but still listed, so the retry's dial
    /// failed too): nothing was expired, the caller gets a not-sent
    /// <see cref="ConnectionLostException"/>, and the resend it invites,
    /// once discovery has dropped the primary, must still find the value
    /// on the replica.</para></summary>
    private async Task ExpireOnOtherOwnersAsync(WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key)
    {
        if (_ring is null) return;
        await ApplyOnOtherOwnersAsync(
            call, namespaceBytes, key, (connection, admit) => connection.TouchAsync(namespaceBytes, key, 0, admit))
            .ConfigureAwait(false);
    }

    /// <summary>Reads a value and replaces its TTL in one step (issue
    /// #825); <c>null</c> on a miss, which creates nothing. See
    /// <see cref="TouchAsync(string, long?, CancellationToken)"/> for
    /// <paramref name="ttlSeconds"/>. Decoded as strict UTF-8, like
    /// <see cref="GetAsync(string, CancellationToken)"/>.
    ///
    /// <para>A read that writes: it goes to the key's primary like a write
    /// (one refresh and retry on a wrong-node answer or a connection
    /// failure; no hedging, and no fallback to a replica on a miss) and the
    /// other owners are sent the plain touch, so a replica is never the
    /// only owner touched. It counts as a read on the primary, which makes
    /// the entry the most recently used.</para>
    ///
    /// <para>With <paramref name="ttlSeconds"/> 0 a connection lost after
    /// the request was sent throws <see cref="ConnectionLostException"/>
    /// instead of being resent (issue #901): the node may have expired the
    /// entry and consumed its value, and a resend would report a miss.</para></summary>
    public Task<string?> GetAndTouchAsync(string key, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<string?>(cancellationToken)
        : Cancellation.Abandonable(GetAndTouchAsync(EmptyNamespace, key, ttlSeconds), cancellationToken);

    /// <summary>As <see cref="GetAndTouchAsync(string, long?, CancellationToken)"/>.</summary>
    public Task<string?> GetAndTouchAsync(byte[] key, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<string?>(cancellationToken)
        : Cancellation.Abandonable(GetAndTouchAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), ttlSeconds), cancellationToken);

    internal Task<string?> GetAndTouchAsync(byte[] namespaceBytes, string key, long? ttlSeconds) =>
        GetAndTouchAsync(namespaceBytes, Utf8(key, "key"), ttlSeconds);

    internal async Task<string?> GetAndTouchAsync(byte[] namespaceBytes, byte[] key, long? ttlSeconds)
    {
        byte[]? value = await GetAndTouchBytesAsync(namespaceBytes, key, ttlSeconds).ConfigureAwait(false);
        return value is null ? null : StrictUtf8.GetString(value);
    }

    /// <summary>The raw-bytes companion to
    /// <see cref="GetAndTouchAsync(string, long?, CancellationToken)"/>: no decoding.
    /// Transparently decompresses when <c>Compress</c> is enabled.</summary>
    public Task<byte[]?> GetAndTouchBytesAsync(string key, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<byte[]?>(cancellationToken)
        : Cancellation.Abandonable(GetAndTouchBytesAsync(EmptyNamespace, key, ttlSeconds), cancellationToken);

    /// <summary>As <see cref="GetAndTouchBytesAsync(string, long?, CancellationToken)"/>.</summary>
    public Task<byte[]?> GetAndTouchBytesAsync(byte[] key, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<byte[]?>(cancellationToken)
        : Cancellation.Abandonable(GetAndTouchBytesAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), ttlSeconds), cancellationToken);

    internal Task<byte[]?> GetAndTouchBytesAsync(byte[] namespaceBytes, string key, long? ttlSeconds) =>
        GetAndTouchBytesAsync(namespaceBytes, Utf8(key, "key"), ttlSeconds);

    internal async Task<byte[]?> GetAndTouchBytesAsync(byte[] namespaceBytes, byte[] key, long? ttlSeconds)
    {
        ValidateTouchTtl(ttlSeconds);
        ValidateKey(namespaceBytes, key);
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        await BeforeTouchAsync(ttlSeconds).ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: ttlSeconds == 0);
        bool replaySafe = ttlSeconds != 0;
        byte[]? raw;
        try
        {
            raw = await SettlingClusterRetryAsync(call, () => WriteAsync(
                call, namespaceBytes, key,
                (connection, admit) => connection.GetAndTouchAsync(
                    namespaceBytes, key, ttlSeconds, admit, unrepeatable: !replaySafe),
                // A replica is sent the plain touch: it has no value to return,
                // and `G` there would only move the value over the wire for nothing.
                (connection, admit) => connection.TouchAsync(namespaceBytes, key, ttlSeconds, admit),
                replaySafe, primaryFirst: !replaySafe))
                .ConfigureAwait(false);
        }
        catch (UnsafeToReplayException error)
        {
            // issue #901: the value may already have been consumed by the
            // node — surface the connection loss, never resend.
            await ExpireOnOtherOwnersAsync(call, namespaceBytes, key).ConfigureAwait(false);
            throw error.Unwrap();
        }
        return raw is null || !_compress ? raw : Compression.DecompressValue(raw, _inflateBudget);
    }

    private static void ValidateTouchTtl(long? ttlSeconds)
    {
        if (ttlSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ttlSeconds),
                $"nanocached: ttlSeconds must not be negative (pass null to remove the TTL), got {ttlSeconds}");
        }
    }

    // ── Batched touch (issue #871) ───────────────────────────────────

    /// <summary>Batched <see cref="TouchAsync(string, long?, CancellationToken)"/> (issue
    /// #871): replaces the TTL of every key in <paramref name="keys"/> in
    /// place, one round trip per involved node, and returns each key's
    /// outcome — <c>true</c> if it existed, <c>false</c> for a missing or
    /// expired key, which a touch never creates. <paramref name="keys"/>
    /// must be non-empty; a key given more than once is touched once.
    /// <paramref name="ttlSeconds"/> is one TTL for the whole batch and
    /// means what it means for <see cref="TouchAsync(string, long?, CancellationToken)"/>:
    /// <c>null</c> removes it, 0 expires the keys at once, and a negative
    /// value throws <see cref="ArgumentOutOfRangeException"/> before any
    /// I/O.
    ///
    /// <para>Like <c>TouchAsync</c> it is idempotent, so a request whose
    /// reply was lost is retried — except with <paramref name="ttlSeconds"/>
    /// 0 (issue #901), where a primary whose connection fails after the
    /// frame may have been applied is not resent: its keys are reported as
    /// that connection failure instead of being read as missing, every
    /// other key having been touched. In a cluster it goes to every owner
    /// of a key, the primary's answer being the key's. A replica's failure
    /// or <c>W</c> is counted in <c>Stats().ReplicaWriteFailures</c> and
    /// never fails the batch; a <c>W</c> is followed up on the owners a
    /// refreshed node list adds (issue #2308). Larger batches are transparently split into
    /// more than one <c>y</c> sub-frame per node (see
    /// <see cref="MaxBatchKeys"/>). If some keys' primaries are still
    /// wrong-node after one bounded refresh-and-retry this throws a plain
    /// <see cref="WrongNodeException"/>, and a key whose primary could not
    /// be reached on both passes throws that connection failure — every
    /// other key was still touched, and since a touch is idempotent the
    /// whole batch may simply be sent again, so nothing partial is
    /// attached. Throws <see cref="ServerTooOldException"/> against a node
    /// that predates the command. With <paramref name="ttlSeconds"/> 0
    /// (issue #934) the sub-frames of the other owners are sent in one
    /// fan-out after the primaries have answered, for the keys they
    /// answered, so a primary that must be rerouted has expired nothing on
    /// its replicas; that fan-out runs outside the pipelined-order
    /// guarantee, as the retry paths do. The keys whose primary reply was
    /// lost after the send are sent to their other owners too before the
    /// error is thrown; a key whose primary was never sent the touch is
    /// sent to no other owner.</para>
    ///
    /// <para><b>With <paramref name="ttlSeconds"/> 0 the batch is not
    /// simply resendable (issue #938)</b>: the keys of the failure are the
    /// ones not confirmed, and that list includes keys whose frame was
    /// sent and whose outcome is unknown — the node may already have
    /// expired them. Those keys must not be sent again (a second
    /// touch would find them gone and report them missing); treat each as
    /// "possibly expired".</para></summary>
    public Task<Dictionary<string, bool>> TouchManyAsync(IReadOnlyList<string> keys, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<Dictionary<string, bool>>(cancellationToken)
        : Cancellation.Abandonable(TouchManyAsync(EmptyNamespace, keys, ttlSeconds), cancellationToken);

    /// <summary>issue #871: as <see cref="TouchManyAsync(IReadOnlyList{string}, long?, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal async Task<Dictionary<string, bool>> TouchManyAsync(
        byte[] namespaceBytes, IReadOnlyList<string> keys, long? ttlSeconds)
    {
        (List<string> distinct, byte[][] keyBytes) = PrepareTouchBatch(namespaceBytes, keys, ttlSeconds);
        await BeforeTouchAsync(ttlSeconds).ConfigureAwait(false);
        MultiTouchOutcome outcome = await MultiTouchAsync(namespaceBytes, keyBytes, ttlSeconds, get: false)
            .ConfigureAwait(false);
        if (outcome.Unresolved.Count > 0)
        {
            if (outcome.Rejected is not null) ExceptionDispatchInfo.Capture(outcome.Rejected).Throw();
            if (outcome.WrongNode) throw new WrongNodeException();
            ThrowUnreachable(outcome.Cause);
        }
        var touched = new Dictionary<string, bool>(distinct.Count);
        for (int i = 0; i < distinct.Count; i++)
        {
            touched[distinct[i]] = outcome.Answers[i]!.Value.Ok;
        }
        return touched;
    }

    /// <summary>Batched <see cref="GetAndTouchAsync(string, long?, CancellationToken)"/>
    /// (issue #871): reads the values of <paramref name="keys"/> and
    /// replaces their TTL in one step, one round trip per involved node.
    /// A miss is absent from the result, creates nothing and is not an
    /// error. See <see cref="TouchManyAsync(IReadOnlyList{string}, long?, CancellationToken)"/>
    /// for <paramref name="ttlSeconds"/>. Decoded as strict UTF-8, like
    /// <see cref="GetManyAsync(IReadOnlyList{string}, CancellationToken)"/>.
    ///
    /// <para>A read that writes, as <c>GetAndTouchAsync</c> is: each key
    /// goes to its primary in the <c>G</c> form, with no hedging and no
    /// fallback to a replica on a miss, and its other owners are sent the
    /// plain touch, so a replica is never the only owner touched. It
    /// counts as a read on the primary, which makes the entries the most
    /// recently used. A value the node had no room for in its reply (16
    /// MiB per frame) is left out and left untouched, so it reads as a
    /// miss here.</para>
    ///
    /// <para>Failures follow <see cref="GetManyAsync(IReadOnlyList{string}, CancellationToken)"/>:
    /// keys still wrong-node after one bounded refresh-and-retry throw
    /// <see cref="PartialWrongNodeException{T}"/>, and keys whose primary
    /// was unreachable on both passes throw
    /// <see cref="PartialConnectionLostException{T}"/> (the bare
    /// connection error when nothing resolved), each carrying the keys
    /// that did resolve. Unlike <c>GetManyAsync</c> a key is not tried on
    /// its next owner when its primary is down — a replica's answer would
    /// leave the primary untouched. With <paramref name="ttlSeconds"/> 0 a
    /// primary whose connection fails after the frame may have been applied
    /// is not resent (issue #901): it may have expired and consumed its
    /// values already, so those keys throw at once instead of reading as
    /// misses. The keys the exception leaves out of
    /// <c>PartialValues</c> then include ones whose frame was sent and
    /// whose outcome is unknown (issue #938): they must not be fetched
    /// again with a TTL of 0 — a second attempt would find them already
    /// expired and read them as misses, their values gone — so keep the
    /// hits already in <c>PartialValues</c> and treat the rest as
    /// possibly expired. Against a node that predates <c>y</c> it throws
    /// <see cref="ServerTooOldException"/> — in a cluster, when other
    /// primaries had already answered, its subclass
    /// <see cref="PartialServerTooOldException{T}"/> carrying their hits
    /// (with a TTL of 0 those values are consumed and would otherwise be
    /// lost).</para></summary>
    public Task<Dictionary<string, string>> GetManyAndTouchAsync(IReadOnlyList<string> keys, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<Dictionary<string, string>>(cancellationToken)
        : Cancellation.Abandonable(GetManyAndTouchAsync(EmptyNamespace, keys, ttlSeconds), cancellationToken);

    /// <summary>issue #871: as <see cref="GetManyAndTouchAsync(IReadOnlyList{string}, long?, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task<Dictionary<string, string>> GetManyAndTouchAsync(
        byte[] namespaceBytes, IReadOnlyList<string> keys, long? ttlSeconds)
    {
        try
        {
            Dictionary<string, byte[]> raw = await GetManyAndTouchBytesAsync(namespaceBytes, keys, ttlSeconds).ConfigureAwait(false);
            // issue #1947: a TTL of 0 has already consumed every hit, so a
            // value that is not valid UTF-8 is left out (as DecodePartial
            // does) rather than throwing away the rest with it.
            return ttlSeconds == 0 ? DecodePartial(raw) : DecodeMany(raw);
        }
        catch (PartialWrongNodeException<Dictionary<string, byte[]>> partial)
        {
            throw new PartialWrongNodeException<Dictionary<string, string>>(DecodePartial(partial.PartialValues));
        }
        catch (PartialServerTooOldException<Dictionary<string, byte[]>> partial)
        {
            throw new PartialServerTooOldException<Dictionary<string, string>>(
                DecodePartial(partial.PartialValues), partial.InnerException!);
        }
        catch (PartialConnectionLostException<Dictionary<string, byte[]>> partial)
        {
            throw new PartialConnectionLostException<Dictionary<string, string>>(
                DecodePartial(partial.PartialValues), partial.InnerException!, partial.Message);
        }
    }

    /// <summary>The raw-bytes companion to
    /// <see cref="GetManyAndTouchAsync(IReadOnlyList{string}, long?, CancellationToken)"/>: no
    /// decoding. Transparently decompresses when <c>Compress</c> is
    /// enabled. Failures are <see cref="PartialWrongNodeException{T}"/> and
    /// <see cref="PartialConnectionLostException{T}"/>, as for
    /// <see cref="GetManyBytesAsync(IReadOnlyList{string}, CancellationToken)"/>.
    /// With a TTL of 0 the values returned decompress to at most 256 MiB
    /// in total; one that does not fit is left out and a later one that
    /// fits is returned, until the call has decompressed 512 MiB, left-out
    /// values included, after which the remaining values are left out.</summary>
    public Task<Dictionary<string, byte[]>> GetManyAndTouchBytesAsync(IReadOnlyList<string> keys, long? ttlSeconds, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<Dictionary<string, byte[]>>(cancellationToken)
        : Cancellation.Abandonable(GetManyAndTouchBytesAsync(EmptyNamespace, keys, ttlSeconds), cancellationToken);

    /// <summary>issue #871: as <see cref="GetManyAndTouchBytesAsync(IReadOnlyList{string}, long?, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task<Dictionary<string, byte[]>> GetManyAndTouchBytesAsync(
        byte[] namespaceBytes, IReadOnlyList<string> keys, long? ttlSeconds)
    {
        (List<string> distinct, byte[][] keyBytes) = PrepareTouchBatch(namespaceBytes, keys, ttlSeconds);
        await BeforeTouchAsync(ttlSeconds).ConfigureAwait(false);
        MultiTouchOutcome outcome = await MultiTouchAsync(namespaceBytes, keyBytes, ttlSeconds, get: true)
            .ConfigureAwait(false);

        // One decompression budget for the whole response — see
        // DecompressForBatch.
        long[] budget = { 0 };
        var touched = new TouchedDecompressionBudget();
        var values = new Dictionary<string, byte[]>(distinct.Count);
        for (int i = 0; i < distinct.Count; i++)
        {
            Connection.MultiEntry? answer = outcome.Answers[i];
            if (answer is { Ok: true })
            {
                if (ttlSeconds != 0)
                {
                    values[distinct[i]] = DecompressForBatch(answer.Value.Value!, budget);
                    continue;
                }
                // issue #1947: a TTL of 0 has already expired every hit on
                // all owners, so one that fails to decompress (or exceeds
                // the budget) is left out and the rest still returned.
                byte[]? value = DecompressTouchedOrLeaveOut(answer.Value.Value!, touched);
                if (value is not null) values[distinct[i]] = value;
            }
        }
        if (outcome.Unresolved.Count == 0) return values;
        if (outcome.Rejected is not null)
        {
            // The hits other primaries returned ride along (issue #924): a
            // TTL of 0 consumed them.
            if (values.Count == 0) ExceptionDispatchInfo.Capture(outcome.Rejected).Throw();
            throw new PartialServerTooOldException<Dictionary<string, byte[]>>(values, outcome.Rejected.InnerException!);
        }
        if (outcome.WrongNode) throw new PartialWrongNodeException<Dictionary<string, byte[]>>(values);
        // No primary answered `W` for these keys: each one's primary was
        // unreachable on both passes. That is a connection loss, reported
        // with whatever did resolve attached — or as the bare connection
        // failure when nothing resolved, as GetManyBytesAsync does.
        Exception cause = outcome.Cause ?? new ConnectionLostException("nanocached: no owner is reachable for these keys");
        if (values.Count == 0) ExceptionDispatchInfo.Capture(cause).Throw();
        throw new PartialConnectionLostException<Dictionary<string, byte[]>>(
            values, cause,
            $"nanocached: could not reach the primary of {outcome.Unresolved.Count} of {distinct.Count} keys: {cause.Message}");
    }

    [System.Diagnostics.CodeAnalysis.DoesNotReturn]
    private static void ThrowUnreachable(Exception? cause) =>
        ExceptionDispatchInfo.Capture(
            cause ?? new ConnectionLostException("nanocached: no owner is reachable for these keys")).Throw();

    /// <summary>Validation shared by the batched touches: the TTL, at
    /// least one key, every key's size — all before any I/O — and the
    /// batch's distinct keys (first occurrence wins), with their bytes.</summary>
    private static (List<string> Distinct, byte[][] KeyBytes) PrepareTouchBatch(
        byte[] namespaceBytes, IReadOnlyList<string> keys, long? ttlSeconds)
    {
        ValidateTouchTtl(ttlSeconds);
        if (keys.Count == 0)
        {
            throw new ArgumentException(
                "nanocached: TouchManyAsync/GetManyAndTouchAsync/GetManyAndTouchBytesAsync requires at least one key",
                nameof(keys));
        }
        var distinct = new List<string>(keys.Count);
        var seen = new HashSet<string>(keys.Count);
        foreach (string key in keys)
        {
            if (seen.Add(key)) distinct.Add(key);
        }
        var keyBytes = new byte[distinct.Count][];
        for (int i = 0; i < distinct.Count; i++)
        {
            byte[] bytes = Utf8(distinct[i], "key");
            ValidateKey(namespaceBytes, bytes);
            keyBytes[i] = bytes;
        }
        return (distinct, keyBytes);
    }

    /// <summary>What one batched touch ended with, over its distinct keys:
    /// <c>Answers[i]</c> is the primary's answer for key <c>i</c>,
    /// <c>null</c> for an unresolved one; <c>Unresolved</c> the positions
    /// (ascending) that never got one; <c>WrongNode</c> whether any of
    /// them last answered <c>W</c> rather than failing at the connection
    /// level; <c>Cause</c> the last primary-leg failure; <c>Rejected</c>
    /// the <see cref="ServerTooOldException"/> of a primary that predates
    /// <c>y</c>, if there was one.</summary>
    private readonly record struct MultiTouchOutcome(
        Connection.MultiEntry?[] Answers, List<int> Unresolved, bool WrongNode, Exception? Cause,
        ServerTooOldException? Rejected);

    /// <summary>One key's replica fan-out (issue #2308): what a follow-up
    /// to a replica leg that answered <c>W</c> needs. Its sent set is
    /// every owner the call has sent the write to, shared by all its legs
    /// (detached ones included): a follow-up claims an added owner by adding
    /// it, so two replicas that both answered <c>W</c> do not both send to
    /// it. <see cref="Refused"/> is set by an awaited leg; the caller follows
    /// up once the primary has answered. A detached leg awaits
    /// <see cref="PrimaryOk"/> and follows up only if it is true: a failed
    /// primary is retried over the refreshed list, which reaches the added
    /// owners itself. The caller settles it on every path, or a detached leg
    /// would wait until <see cref="Close"/> (issue #2342).</summary>
    internal sealed class ReplicaFanout
    {
        public readonly WriteOrder.WriteCall Call;
        private readonly HashSet<string> _sent;
        private readonly TaskCompletionSource<bool> _primaryOk =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _refused;

        public ReplicaFanout(WriteOrder.WriteCall call, IEnumerable<string> sent, bool? primaryOk = null)
        {
            Call = call;
            _sent = new HashSet<string>(sent);
            if (primaryOk is bool ok) Settle(ok);
        }

        public bool Refused
        {
            get => _refused;
            set => _refused = value;
        }

        public Task<bool> PrimaryOk => _primaryOk.Task;

        public bool PrimarySucceeded => _primaryOk.Task.IsCompletedSuccessfully && _primaryOk.Task.Result;

        public void Settle(bool ok) => _primaryOk.TrySetResult(ok);

        public void AddSent(IEnumerable<string> names)
        {
            lock (_sent)
            {
                foreach (string name in names) _sent.Add(name);
            }
        }

        /// <summary>Claims <paramref name="name"/>: true if no leg of the
        /// call has sent the write to it yet.</summary>
        public bool Claim(string name)
        {
            lock (_sent) return _sent.Add(name);
        }
    }

    /// <summary>What a batched write needs for issue #2308's follow-up:
    /// the owners each position has been sent to (detached legs included;
    /// a follow-up claims an added owner by adding it), and the positions
    /// an awaited replica leg answered <c>W</c> for, followed up once the
    /// passes are over. <see cref="PassesDone"/> completes then, on every
    /// way out: a detached leg that a replica refused waits for it, so its
    /// claim sees what the retry pass sent and does not send it
    /// again.
    ///
    /// <para>Only what <see cref="FollowedUp"/> keeps is sent (issue
    /// #2343): a refused position whose primary answered it, on every way
    /// out, the error path included. A position whose primary did not
    /// answer was not written (or is still unresolved), and a follow-up
    /// could land after the caller's own retry of it. A cancelled call is
    /// not treated apart: cancelling only abandons the caller's wait (see
    /// <see cref="Cancellation"/>), the passes and the retry pass still run,
    /// and a cancelled single-key write still follows up too.</para></summary>
    private abstract class BatchFollowUp
    {
        public readonly WriteOrder.WriteCall Call;
        private readonly Dictionary<int, HashSet<string>> _sent = new();
        private readonly HashSet<int> _replicaRefused = new();
        private readonly TaskCompletionSource _passesDone = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected BatchFollowUp(WriteOrder.WriteCall call) => Call = call;

        public Task PassesDone => _passesDone.Task;

        public void EndPasses()
        {
            bool[] wrote;
            lock (this) wrote = Enumerable.Range(0, Call.KeyCount).Select(PrimaryMayHaveWritten).ToArray();
            Call.Settle(idx => wrote[idx]);
            _passesDone.TrySetResult();
        }

        /// <summary>Whether the primary of position <paramref name="idx"/>
        /// answered it in either pass; called under <c>lock (this)</c>.</summary>
        protected abstract bool PrimaryAnswered(int idx);

        protected virtual bool PrimaryMayHaveWritten(int idx) => PrimaryAnswered(idx);

        /// <summary>Of <paramref name="refused"/>, the positions to follow
        /// up once the passes are over: those whose primary answered.</summary>
        public List<int> FollowedUp(IEnumerable<int> refused)
        {
            lock (this) return refused.Where(PrimaryAnswered).ToList();
        }

        public void MarkSent(int idx, string owner) => Claim(idx, owner);

        /// <summary>Claims <paramref name="owner"/> for position
        /// <paramref name="idx"/>: true if the call has not sent it that key
        /// yet.</summary>
        public bool Claim(int idx, string owner)
        {
            lock (_sent)
            {
                if (!_sent.TryGetValue(idx, out HashSet<string>? owners))
                {
                    owners = new HashSet<string>();
                    _sent[idx] = owners;
                }
                return owners.Add(owner);
            }
        }

        public void AddRefused(IEnumerable<int> positions)
        {
            lock (_replicaRefused)
            {
                foreach (int idx in positions) _replicaRefused.Add(idx);
            }
        }

        public List<int> Refused()
        {
            lock (_replicaRefused) return _replicaRefused.OrderBy(idx => idx).ToList();
        }
    }

    /// <summary>What a batched touch's legs learn across its two passes;
    /// legs run concurrently, so every member is used under
    /// <c>lock (this)</c>.</summary>
    private sealed class MultiTouchState : BatchFollowUp
    {
        public MultiTouchState(WriteOrder.WriteCall call) : base(call)
        {
        }

        /// <summary>The primary touched the key or reported it missing, or
        /// (an expiring touch only) the frame was sent and its reply lost:
        /// the key may have expired there, and the replica fan-out expires
        /// it on the other owners too, so a refused one is followed up like
        /// an answered one. A <c>W</c>, an <c>En</c> or a failure before
        /// sending is not an answer.</summary>
        protected override bool PrimaryAnswered(int idx) => Results.ContainsKey(idx) || Lost.Contains(idx);

        public readonly Dictionary<int, Connection.MultiEntry> Results = new();
        /// <summary>issue #934: for a <c>ttl == 0</c> call, the owner whose
        /// answer is in <see cref="Results"/> for each position — the node
        /// the deferred replica fan-out must not send the touch to
        /// again.</summary>
        public readonly Dictionary<int, string> Answerer = new();
        public readonly HashSet<int> WrongNode = new();
        /// <summary>issue #901: positions a <c>ttl == 0</c> call must not
        /// resend — their primary leg failed after the frame may have been
        /// applied, so a resend would report them missing (and, with
        /// <c>get</c>, lose the values it consumed).</summary>
        public readonly HashSet<int> Lost = new();
        /// <summary>Issue #2056: each position in <see cref="Lost"/> with
        /// the primary that lost it — the deferred fan-out sends their
        /// other owners the touch too, awaited. A position whose primary
        /// leg was never sent is not here (issue #2142): nothing was
        /// expired, and the resend must still find the value.</summary>
        public readonly Dictionary<int, string> Failed = new();
        public Exception? LastCause;
        /// <summary>Issue #2142: the failure that put a position in
        /// <see cref="Lost"/>, kept apart from <see cref="LastCause"/> so a
        /// later not-sent failure (another primary unreachable in the
        /// retry pass) cannot make the batch's error claim nothing was
        /// sent.</summary>
        public Exception? LostCause;
        public ServerTooOldException? Rejected;
    }

    /// <summary>One (owner, form) sub-batch of a batched touch: the keys it
    /// carries and, per key, whether the owner is that key's primary.
    /// <c>Get</c> is the <c>G</c> form, used only for primary-held keys.</summary>
    private sealed class TouchLeg
    {
        public readonly string Owner;
        public readonly bool Get;
        public readonly List<int> Indices = new();
        public readonly List<bool> IsPrimary = new();

        public TouchLeg(string owner, bool get)
        {
            Owner = owner;
            Get = get;
        }
    }

    private async Task<MultiTouchOutcome> MultiTouchAsync(
        byte[] namespaceBytes, byte[][] keyBytes, long? ttlSeconds, bool get)
    {
        var answers = new Connection.MultiEntry?[keyBytes.Length];

        if (_ring is null)
        {
            // Single/proxy mode: no ring to refresh against, so a `W` or a
            // failure ends the batch as it is, as in GetManyBytesAsync.
            IReadOnlyList<Connection.MultiEntry?> entries;
            Exception? failure = null;
            try
            {
                entries = (await MultiTouchChunkedAsync(null, namespaceBytes, keyBytes, ttlSeconds, get, holdsPrimaryKeys: true)
                    .ConfigureAwait(false)).Select(entry => (Connection.MultiEntry?)entry).ToList();
            }
            catch (ChunkedBatchInterruptedException partial)
            {
                entries = partial.CompletedEntries.Select(entry => (Connection.MultiEntry?)entry).ToList();
                failure = partial.InnerException;
            }
            catch (Exception error) when (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or ObjectDisposedException)
            {
                entries = Array.Empty<Connection.MultiEntry?>();
                failure = error;
            }
            var unresolved = new List<int>();
            bool wrongNode = false;
            for (int i = 0; i < keyBytes.Length; i++)
            {
                Connection.MultiEntry? entry = i < entries.Count ? entries[i] : null;
                if (entry is null)
                {
                    unresolved.Add(i);
                }
                else if (entry.Value.WrongNode)
                {
                    wrongNode = true;
                    unresolved.Add(i);
                }
                else
                {
                    answers[i] = entry;
                }
            }
            return new MultiTouchOutcome(
                answers, unresolved, wrongNode && failure is null, failure, failure as ServerTooOldException);
        }

        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, keyBytes, writes: ttlSeconds == 0);
        var state = new MultiTouchState(call);
        List<int> retry;
        // A detached leg's follow-up waits for the passes to end (issue
        // #2308): they end on every way out, so none waits for ever.
        try
        {
            retry = await MultiTouchPassAsync(namespaceBytes, keyBytes, ttlSeconds, get, null, state)
                .ConfigureAwait(false);
            // An `En` is a final answer from that node (a server that predates
            // `y`): a refresh and a second pass would only ask it again, so the
            // outcome is returned as it stands (issue #902).
            if (retry.Count > 0 && state.Rejected is null)
            {
                // One bounded refresh-and-retry over everything a primary left
                // unresolved: a `W` is stale routing the refresh fixes, a
                // primary that could not be reached gets a fresh view of who
                // the owners are. A touch is idempotent, so the keys go to
                // every owner of the fresh ring again.
                await MaybeRefreshAsync(force: true).ConfigureAwait(false);
                retry = await MultiTouchPassAsync(namespaceBytes, keyBytes, ttlSeconds, get, retry, state)
                    .ConfigureAwait(false);
            }
        }
        catch (Exception error) when (error is not NanocachedException)
        {
            call.Settle(wrote: true);
            throw;
        }
        finally
        {
            state.EndPasses();
        }
        // issue #934: with a TTL of 0 the two passes sent the primary's
        // sub-frames only. Now that every primary has answered or been
        // given up on, expire the copies on the other owners — once, on
        // the ring in force now, for the keys a primary answered and
        // (issue #2056) those whose primary leg was sent and lost — not
        // those whose primary leg never left (issue #2142).
        if (ttlSeconds == 0)
        {
            await MultiTouchReplicaFanOutAsync(namespaceBytes, keyBytes, state).ConfigureAwait(false);
        }
        // Issue #2308: what an awaited replica leg refused goes to the
        // owners the refreshed list adds, before any outcome is reported.
        await SendTouchKeysToAddedOwnersAsync(
                namespaceBytes, state.FollowedUp(state.Refused()), keyBytes, ttlSeconds, state, slot: null)
            .ConfigureAwait(false);
        lock (state)
        {
            foreach ((int idx, Connection.MultiEntry entry) in state.Results) answers[idx] = entry;
            // A key that was sent and lost its connection is a connection
            // failure, whatever the others did (issue #901).
            retry.AddRange(state.Lost);
            retry.Sort();
            return new MultiTouchOutcome(
                answers, retry, state.Lost.Count == 0 && retry.Any(state.WrongNode.Contains),
                state.LostCause ?? state.LastCause, state.Rejected);
        }
    }

    /// <summary>issue #934 — the replica fan-out of a <c>ttl == 0</c>
    /// batched touch, run after both primary-only passes: every key whose
    /// primary answered (<c>S</c>/<c>V</c>, or <c>N</c> — an <c>N</c>
    /// primary may still have a replica copy through fire-and-forget
    /// replication, and the caller's intent is expire-everywhere) is sent
    /// the plain touch on each of its other owners of the ring in force
    /// now, grouped into one leg per owner. A key still <c>W</c> or
    /// rejected gets no replica leg: a reroute or the caller must still
    /// find the value on the surviving owner. A replica's failure is
    /// counted in <see cref="_replicaWriteFailures"/> and never fails the
    /// batch.
    ///
    /// <para>Issue #2056: a key whose primary chunk was sent and its reply
    /// lost (<c>state.Lost</c>) is sent the touch on its other owners too,
    /// as a delete is (issue #2007): the primary may have expired it, and
    /// otherwise a read falling back to them returns the value the caller
    /// expired, and one of them is promoted with it. Those legs are
    /// awaited even with <c>FireAndForgetReplicas</c>, so they have been
    /// answered when the caller gets the error. A key whose primary chunk
    /// never left (still unreachable after the refresh — a dead primary
    /// discovery still lists) gets no leg (issue #2142): nothing was
    /// expired, and the resend the not-sent error invites must still find
    /// the value.</para>
    ///
    /// <para>These legs run after the primary answered, outside the
    /// pipelined-order guarantee, the same class as the retry
    /// paths.</para></summary>
    private async Task MultiTouchReplicaFanOutAsync(
        byte[] namespaceBytes, byte[][] keyBytes, MultiTouchState state)
    {
        var answeredLegs = new Dictionary<string, TouchLeg>();
        var failedLegs = new Dictionary<string, TouchLeg>();
        (int Idx, string Skip, bool Failed)[] targets;
        lock (state)
        {
            targets = state.Results.Keys.Select(idx => (idx, state.Answerer[idx], false))
                .Concat(state.Failed.Select(p => (p.Key, p.Value, true)))
                .OrderBy(t => t.Item1)
                .ToArray();
        }
        foreach ((int idx, string skip, bool failed) in targets)
        {
            Dictionary<string, TouchLeg> legs = failed ? failedLegs : answeredLegs;
            foreach (string name in OwnerNames(namespaceBytes, keyBytes[idx]))
            {
                if (name == skip) continue;
                if (!legs.TryGetValue(name, out TouchLeg? leg))
                {
                    leg = new TouchLeg(name, get: false);
                    legs[name] = leg;
                }
                leg.Indices.Add(idx);
                leg.IsPrimary.Add(false);
                state.MarkSent(idx, name);
            }
        }
        await Task.WhenAll(
            answeredLegs.Count == 0
                ? Task.CompletedTask
                : RunTouchLegsAsync(namespaceBytes, answeredLegs.Values, keyBytes, 0, new List<int>(), state),
            failedLegs.Count == 0
                ? Task.CompletedTask
                : RunTouchLegsAsync(
                    namespaceBytes, failedLegs.Values, keyBytes, 0, new List<int>(), state, allowBackground: false))
            .ConfigureAwait(false);
    }

    /// <summary>One or more <c>y</c> sub-frames against <paramref name="slot"/>'s
    /// connection, chunked like <c>m</c> (see
    /// <see cref="MultiKeysChunkedAsync"/>).</summary>
    private Task<List<Connection.MultiEntry>> MultiTouchChunkedAsync(
        string? slot, byte[] namespaceBytes, byte[][] keys, long? ttlSeconds, bool get,
        WriteOrder.BatchAdmission? admission = null, bool holdsPrimaryKeys = false) =>
        MultiKeysChunkedAsync(
            slot, namespaceBytes, keys,
            (connection, chunk) => connection.MultiTouchAsync(
                namespaceBytes, chunk, ttlSeconds, get, admission is null ? null : () => admission.Check(chunk),
                unrepeatable: holdsPrimaryKeys && ttlSeconds == 0),
            expiring: ttlSeconds == 0, maxKeys: MaxKeysPerNamespaceFrame(namespaceBytes.Length), admission);

    /// <summary>One pass of <see cref="MultiTouchAsync"/>'s cluster
    /// routing: every key still needing resolution (every key when
    /// <paramref name="retryIndices"/> is <c>null</c>, or just what the
    /// previous pass left unresolved) is sent to <b>every owner</b>, in
    /// one leg per (owner, form): with <paramref name="get"/> a key's
    /// primary gets it in the <c>G</c> form and every other owner in the
    /// plain one, without it every owner gets the plain form — so a node
    /// holding some keys as primary and others as replica gets one frame
    /// in the second case and two in the first. Only the primary's answer
    /// is recorded in <paramref name="state"/>; a replica's failure or
    /// <c>W</c> is counted in <see cref="_replicaWriteFailures"/>, as in
    /// <see cref="RunMultiSetLegAsync"/>. A leg that holds no key as
    /// primary is eligible for <c>FireAndForgetReplicas</c>, exactly like
    /// a single-key replica write.
    ///
    /// <para>Returns the positions whose primary answered <c>W</c> or
    /// could not be reached (a key with no owners at all counts as
    /// <c>W</c>: a refresh may populate the ring).</para>
    ///
    /// <para>With <paramref name="ttlSeconds"/> 0 (issue #934) only the
    /// primary-role sub-frames are sent here; the other owners get theirs
    /// afterwards, from <see cref="MultiTouchReplicaFanOutAsync"/>, once
    /// the primaries have answered — a primary that is unreachable or
    /// answers <c>W</c> is rerouted with no replica yet expired.</para></summary>
    private async Task<List<int>> MultiTouchPassAsync(
        byte[] namespaceBytes, byte[][] keyBytes, long? ttlSeconds, bool get, List<int>? retryIndices,
        MultiTouchState state)
    {
        bool primaryOnly = ttlSeconds == 0;
        List<int> indices = retryIndices ?? Enumerable.Range(0, keyBytes.Length).ToList();

        var legs = new Dictionary<string, TouchLeg>();
        var retry = new List<int>();
        foreach (int idx in indices)
        {
            IReadOnlyList<string> names = OwnerNames(namespaceBytes, keyBytes[idx]);
            if (names.Count == 0)
            {
                lock (state) state.WrongNode.Add(idx);
                retry.Add(idx);
                continue;
            }
            for (int rank = 0; rank < (primaryOnly ? 1 : names.Count); rank++)
            {
                bool form = get && rank == 0;
                string id = (form ? "G" : "P") + names[rank];
                if (!legs.TryGetValue(id, out TouchLeg? leg))
                {
                    leg = new TouchLeg(names[rank], form);
                    legs[id] = leg;
                }
                leg.Indices.Add(idx);
                leg.IsPrimary.Add(rank == 0);
                state.MarkSent(idx, names[rank]);
            }
        }

        await RunTouchLegsAsync(namespaceBytes, legs.Values, keyBytes, ttlSeconds, retry, state)
            .ConfigureAwait(false);
        return retry;
    }

    /// <summary>Runs <paramref name="legs"/> concurrently and drains them
    /// all; a pure-replica leg is eligible for <c>FireAndForgetReplicas</c>.
    /// Shared by <see cref="MultiTouchPassAsync"/> and
    /// <see cref="MultiTouchReplicaFanOutAsync"/>.</summary>
    private async Task RunTouchLegsAsync(
        byte[] namespaceBytes, IEnumerable<TouchLeg> legs, byte[][] keyBytes, long? ttlSeconds, List<int> retry,
        MultiTouchState state, bool allowBackground = true)
    {
        var running = new List<Task>();
        foreach (TouchLeg leg in legs)
        {
            bool pureReplica = !leg.IsPrimary.Contains(true);
            BackgroundSlot? slot = allowBackground && pureReplica ? TryTakeBackgroundSlot() : null;
            async Task RunLegAsync()
            {
                List<int> refused = await RunMultiTouchLegAsync(namespaceBytes, leg, keyBytes, ttlSeconds, retry, state)
                    .ConfigureAwait(false);
                if (slot is null)
                {
                    state.AddRefused(refused);
                    return;
                }
                // Issue #2308: as a detached multi-set leg, once the passes
                // are over.
                if (refused.Count == 0) return;
                if (!await SettledUnlessClosedAsync(state.PassesDone).ConfigureAwait(false)) return;
                await SendTouchKeysToAddedOwnersAsync(
                        namespaceBytes, state.FollowedUp(refused), keyBytes, ttlSeconds, state, slot)
                    .ConfigureAwait(false);
            }

            // Fire-and-forget replica writes: mirrors MultiSetPassAsync's
            // own branch. A pure-replica leg holds no primary key, so it
            // has nothing to put in `retry`.
            if (slot is not null)
            {
                state.Call.Retain();
                Task backgroundLeg = Task.Run(RunLegAsync);
                _ = backgroundLeg.ContinueWith(
                    completed =>
                    {
                        // Expected failures are counted inside the leg; an
                        // exception escaping it is a bug (issue #2194).
                        if (completed.Exception is not null)
                        {
                            Interlocked.Increment(ref _backgroundWriteBugs);
                        }
                        state.Call.Release();
                        slot.Free();
                    },
                    TaskScheduler.Default);
                continue;
            }

            running.Add(RunLegAsync());
        }

        // Always drain every leg, even after one has already failed.
        Exception? legBug = null;
        foreach (Task leg in running)
        {
            try
            {
                await leg.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                legBug = error;
            }
        }
        if (legBug is not null) ExceptionDispatchInfo.Capture(legBug).Throw();
    }

    /// <summary>Dispatches one <see cref="TouchLeg"/> (via
    /// <see cref="MultiTouchChunkedAsync"/>) and applies its result: only a
    /// primary-held position can end up in <paramref name="retry"/>; every
    /// replica-held position's failure or <c>W</c> is counted in
    /// <see cref="_replicaWriteFailures"/> instead, mirroring
    /// <see cref="ApplyLegOutcomeAsync"/>. A connection failure for the whole
    /// leg is treated the same way, position by position, since the same
    /// sub-frame can carry both primary- and replica-held keys; when a
    /// chunk after the first failed (issue #411) only the positions from
    /// it onward are unresolved. <paramref name="retry"/> is shared by
    /// every concurrently-running leg, so every access is under
    /// <c>lock (retry)</c>. Returns the replica-held positions this owner
    /// answered <c>W</c> for (issue #2308), and the unanswered ones when
    /// the leg failed on a member the list has since dropped (issue
    /// #2332).</summary>
    private async Task<List<int>> RunMultiTouchLegAsync(
        byte[] namespaceBytes, TouchLeg leg, byte[][] keyBytes, long? ttlSeconds, List<int> retry,
        MultiTouchState state)
    {
        var groupKeys = new byte[leg.Indices.Count][];
        for (int i = 0; i < leg.Indices.Count; i++)
        {
            groupKeys[i] = keyBytes[leg.Indices[i]];
        }

        IReadOnlyList<Connection.MultiEntry?> entries;
        Exception? failure = null;
        int sentEnd = 0;
        try
        {
            entries = (await MultiTouchChunkedAsync(
                leg.Owner, namespaceBytes, groupKeys, ttlSeconds, leg.Get, state.Call.BatchLegTo(leg.Owner, namespaceBytes),
                holdsPrimaryKeys: leg.IsPrimary.Contains(true))
                .ConfigureAwait(false)).Select(entry => (Connection.MultiEntry?)entry).ToList();
        }
        catch (ChunkedBatchInterruptedException partial)
        {
            entries = partial.CompletedEntries.Select(entry => (Connection.MultiEntry?)entry).ToList();
            failure = partial.InnerException;
            sentEnd = partial.SentEnd;
        }
        catch (Exception error) when (error is NanocachedException or IOException
            or System.Net.Sockets.SocketException or ObjectDisposedException)
        {
            // Swallowed by design (client-side replication) for
            // replica-held keys; only a primary-held key's failure feeds
            // the retry pass. Narrowed to the connection layer's own
            // failure types, so a genuine programming bug propagates
            // instead of being treated like a dead owner.
            entries = Array.Empty<Connection.MultiEntry?>();
            failure = error;
        }
        if (failure is not null && leg.IsPrimary.Contains(true))
        {
            lock (state)
            {
                state.LastCause = failure;
                if (failure is ServerTooOldException tooOld) state.Rejected = tooOld;
            }
        }

        bool leftTheList = failure is not null && await LeftTheListAsync(leg.Owner, failure).ConfigureAwait(false);
        var refused = new List<int>();
        for (int i = 0; i < leg.Indices.Count; i++)
        {
            int idx = leg.Indices[i];
            Connection.MultiEntry? entry = i < entries.Count ? entries[i] : null;
            bool answered = entry is not null && !entry.Value.WrongNode;
            if (!leg.IsPrimary[i])
            {
                if (!answered) Interlocked.Increment(ref _replicaWriteFailures);
                // Issue #2332: a key the leg left unanswered because a
                // refresh dropped its member is followed up like a refusal.
                if (entry is not null ? entry.Value.WrongNode : leftTheList) refused.Add(idx);
            }
            else if (answered)
            {
                lock (state)
                {
                    state.Results[idx] = entry!.Value;
                    state.Answerer[idx] = leg.Owner;
                }
            }
            else
            {
                lock (state)
                {
                    if (entry is null) state.WrongNode.Remove(idx);
                    else state.WrongNode.Add(idx);
                    if (entry is null && i < sentEnd)
                    {
                        // issue #901: sent, then the connection was lost.
                        state.Lost.Add(idx);
                        state.Failed[idx] = leg.Owner;
                        state.LostCause = failure;
                        continue;
                    }
                }
                lock (retry) retry.Add(idx);
            }
        }
        return refused;
    }

    public Task SetManyAsync(IReadOnlyDictionary<string, string> values, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled(cancellationToken)
        : Cancellation.Abandonable(SetManyAsync(EmptyNamespace, values, ttlSeconds), cancellationToken);

    /// <summary>issue #105: as <see cref="SetManyAsync(IReadOnlyDictionary{string, string}, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task SetManyAsync(byte[] namespaceBytes, IReadOnlyDictionary<string, string> values, long ttlSeconds = 0)
    {
        var raw = new Dictionary<string, byte[]>(values.Count);
        foreach ((string key, string value) in values)
        {
            raw[key] = Utf8(value, "value");
        }
        return SetManyBytesAsync(namespaceBytes, raw, ttlSeconds);
    }

    /// <summary>Stores every raw value in <paramref name="values"/> in one
    /// round trip per involved node (batched set,
    /// docs/protocol.html#multi). <paramref name="ttlSeconds"/> of 0 (the
    /// default) means no expiry, shared by the whole batch — not per key,
    /// since every real caller of a batched set (Django's
    /// <c>set_many</c>, cache-manager's <c>mset</c>) already passes one
    /// TTL per call. <paramref name="values"/> must be non-empty.
    /// Transparently compresses values at or above
    /// <c>CompressionThreshold</c> when <c>Compress</c> is enabled,
    /// exactly like <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>.
    ///
    /// <para>Within one batch, the same node can be a key's primary and
    /// another key's replica at once — it receives exactly one <c>o</c>
    /// sub-frame either way, and only its answer for the keys it is
    /// primary for decides that key's outcome; a replica-held key's
    /// failure or <c>W</c> is counted in
    /// <c>Stats().ReplicaWriteFailures</c>, exactly like
    /// <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>'s own replica legs
    /// (<see cref="WriteAsync{T}"/>), and a <c>W</c> is followed up on the
    /// owners a refreshed node list adds (issue #2308). A batch never fails as a whole: if
    /// some keys' primaries are still wrong-node after one bounded
    /// refresh-and-retry, this throws <see cref="WrongNodeException"/> —
    /// every other key in the batch was still stored. In
    /// single-node/proxy mode a <c>W</c> propagates immediately, exactly
    /// as <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>'s own single-mode
    /// behavior does.</para>
    ///
    /// <para>Larger batches are transparently split into more than one
    /// <c>o</c> sub-frame per node (batch chunking, see
    /// <see cref="MaxBatchKeys"/> and, issue #222,
    /// <see cref="MaxRequestBytes"/>).</para></summary>
    public Task SetManyBytesAsync(IReadOnlyDictionary<string, byte[]> values, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled(cancellationToken)
        : Cancellation.Abandonable(SetManyBytesAsync(EmptyNamespace, Cancellation.OwnValues(values, cancellationToken), ttlSeconds), cancellationToken);

    /// <summary>issue #105: as <see cref="SetManyBytesAsync(IReadOnlyDictionary{string, byte[]}, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal async Task SetManyBytesAsync(
        byte[] namespaceBytes, IReadOnlyDictionary<string, byte[]> values, long ttlSeconds = 0)
    {
        if (values.Count == 0)
        {
            throw new ArgumentException(
                "nanocached: SetManyAsync/SetManyBytesAsync requires at least one key", nameof(values));
        }
        if (ttlSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ttlSeconds), $"nanocached: ttlSeconds must be non-negative, got {ttlSeconds}");
        }

        var keys = new List<string>(values.Count);
        var keyBytes = new byte[values.Count][];
        var valueBytes = new byte[values.Count][];
        int i = 0;
        foreach ((string key, byte[] original) in values)
        {
            byte[] kb = Utf8(key, "key");
            ValidateKeyAndValue(namespaceBytes, kb, original);
            keys.Add(key);
            keyBytes[i] = kb;
            valueBytes[i] = _compress ? Compression.CompressValue(original, _compressionThreshold) : original;
            // Issue #1256: a fire-and-forget replica leg reads valueBytes
            // after this call has returned, so the caller's own array (what
            // compression hands back for a value under the threshold) is
            // copied. The keys were encoded just above and are ours already.
            if (ReferenceEquals(valueBytes[i], original)) valueBytes[i] = OwnedForBackgroundLegs(original);
            i++;
        }
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        BeforeOperation();

        if (_ring is null)
        {
            List<Connection.MultiEntry> entries;
            try
            {
                entries = await MultiSetChunkedAsync(
                    null, namespaceBytes, keyBytes, valueBytes, ttlSeconds).ConfigureAwait(false);
            }
            catch (ChunkedBatchInterruptedException partial)
            {
                // issue #411: a later chunk's connection failure survived
                // the built-in reconnect — don't discard the keys the
                // earlier chunks already confirmed stored.
                var confirmed = new HashSet<string>();
                for (int idx = 0; idx < partial.CompletedEntries.Count; idx++)
                {
                    if (partial.CompletedEntries[idx].Ok) confirmed.Add(keys[idx]);
                }
                throw new PartialConnectionLostException<HashSet<string>>(confirmed, partial.InnerException!);
            }
            foreach (Connection.MultiEntry entry in entries)
            {
                if (entry.WrongNode) throw new WrongNodeException();
            }
            return;
        }

        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, keyBytes, writes: true);
        var tracker = new MultiSetTracker(call);
        try
        {
            await SetManyPassesAsync(namespaceBytes, keys, keyBytes, valueBytes, ttlSeconds, tracker)
                .ConfigureAwait(false);
        }
        catch (Exception error) when (error is not NanocachedException)
        {
            call.Settle(wrote: true);
            throw;
        }
        finally
        {
            // Issue #2308: what a replica refused goes to the owners the
            // refreshed list adds once the passes are over, whichever way
            // they ended, before the call returns or throws; detached legs
            // follow up on their own once they see the passes end.
            tracker.EndPasses();
            // Only the keys whose primary stored them (issue #2343), on
            // the error path too.
            await SendSetKeysToAddedOwnersAsync(
                namespaceBytes, tracker.FollowedUp(tracker.Refused()), keyBytes, valueBytes, ttlSeconds, tracker,
                slot: null)
                .ConfigureAwait(false);
        }
    }

    /// <summary>The passes of a cluster SetMany: the first over every key,
    /// a forced refresh and a second over the keys whose primary did not
    /// store them, then the error for what is still unresolved.</summary>
    private async Task SetManyPassesAsync(
        byte[] namespaceBytes, List<string> keys, byte[][] keyBytes, byte[][] valueBytes, long ttlSeconds,
        MultiSetTracker tracker)
    {
        List<int> retry = await MultiSetPassAsync(namespaceBytes, keys, keyBytes, valueBytes, ttlSeconds, null, tracker)
            .ConfigureAwait(false);
        if (retry.Count == 0) return;
        await MaybeRefreshAsync(force: true).ConfigureAwait(false);
        retry = await MultiSetPassAsync(namespaceBytes, keys, keyBytes, valueBytes, ttlSeconds, retry, tracker)
            .ConfigureAwait(false);
        if (retry.Count == 0) return;
        // A key is still unresolved after the retry pass. Only a real `W`
        // from its primary is a wrong-node outcome; a primary that could
        // not be reached at the connection level on both passes (the
        // leg's connection closed or timed out, no `W` ever received) is
        // a connection failure and is reported as one, with the keys
        // whose primary did acknowledge attached — a caller that reacts
        // to WrongNodeException by refreshing and retrying must not do
        // that for a dead node, and one that logs the message must not
        // be told the node answered.
        if (retry.Any(idx => !tracker.PrimaryUnreachable.Contains(idx))) throw new WrongNodeException();
        Exception cause = tracker.LastPrimaryFailure ?? new ConnectionLostException("nanocached: no owner is reachable for these keys");
        var acknowledgedKeys = new HashSet<string>(tracker.PrimaryAcknowledged.Select(idx => keys[idx]));
        throw new PartialConnectionLostException<HashSet<string>>(
            acknowledgedKeys, cause,
            $"nanocached: could not reach the primary of {retry.Count} of {keys.Count} keys: {cause.Message}");
    }

    /// <summary>What one <see cref="SetManyBytesAsync(byte[], IReadOnlyDictionary{string, byte[]}, long)"/>
    /// call learns across its two <see cref="MultiSetPassAsync"/> passes.
    /// <see cref="Acknowledged"/> records, per position, every owner (by
    /// name) that answered <c>S</c> for it, so the retry pass sends a
    /// position only to the owners that have not acknowledged it yet — a
    /// key whose primary leg failed used to be re-sent to every owner
    /// after the refresh, including a replica that had already stored it,
    /// which was duplicate traffic and a chance to re-apply an older
    /// value over a newer concurrent write. <see cref="PrimaryUnreachable"/>
    /// holds the positions whose primary leg's latest outcome was a
    /// connection failure rather than a <c>W</c>;
    /// <see cref="PrimaryAcknowledged"/> the positions whose primary
    /// stored them; <see cref="PrimaryLost"/> those it may have stored
    /// although no answer said so. Legs run concurrently, so every member is
    /// used under <c>lock (this)</c>.</summary>
    private sealed class MultiSetTracker : BatchFollowUp
    {
        public MultiSetTracker(WriteOrder.WriteCall call) : base(call)
        {
        }

        public readonly Dictionary<int, HashSet<string>> Acknowledged = new();
        public readonly HashSet<int> PrimaryUnreachable = new();
        public readonly HashSet<int> PrimaryAcknowledged = new();
        public readonly HashSet<int> PrimaryLost = new();
        public Exception? LastPrimaryFailure;

        /// <summary>The primary stored the key.</summary>
        protected override bool PrimaryAnswered(int idx) => PrimaryAcknowledged.Contains(idx);

        protected override bool PrimaryMayHaveWritten(int idx) => PrimaryAnswered(idx) || PrimaryLost.Contains(idx);

        public bool IsAcknowledged(int idx, string owner)
        {
            lock (this)
            {
                return Acknowledged.TryGetValue(idx, out HashSet<string>? owners) && owners.Contains(owner);
            }
        }

        public void Acknowledge(int idx, string owner)
        {
            lock (this)
            {
                if (!Acknowledged.TryGetValue(idx, out HashSet<string>? owners))
                {
                    owners = new HashSet<string>();
                    Acknowledged[idx] = owners;
                }
                owners.Add(owner);
            }
        }
    }

    /// <summary><see cref="MultiGetChunkedAsync"/>'s write-side twin: one
    /// or more <c>o</c> sub-frames against <paramref name="slot"/>'s
    /// connection, split so a sub-frame never exceeds
    /// <see cref="MaxBatchKeys"/> pairs OR (issue #222)
    /// <see cref="MaxRequestBytes"/> of cumulative namespace+key+value
    /// wire bytes, the same way — a single pair always fits on its own,
    /// since <see cref="ValidateKeyAndValue"/> already guarantees
    /// that.
    ///
    /// <para>issue #411: as <see cref="MultiGetChunkedAsync"/>, throws
    /// <see cref="ChunkedBatchInterruptedException"/> instead of the bare
    /// connection failure when a chunk after the first one fails at the
    /// connection level, carrying every earlier chunk's already-completed
    /// entries.</para>
    ///
    /// <para><paramref name="mayHaveStored"/> is given the bounds of each
    /// chunk whose request may have been applied although its attempt
    /// failed, a later successful attempt included.</para></summary>
    private async Task<List<Connection.MultiEntry>> MultiSetChunkedAsync(
        string? slot, byte[] namespaceBytes, byte[][] keys, byte[][] values, long ttlSeconds,
        WriteOrder.BatchAdmission? admission = null, Action<int, int>? mayHaveStored = null)
    {
        var entries = new List<Connection.MultiEntry>(new Connection.MultiEntry[keys.Length]);
        int maxKeys = MaxKeysPerNamespaceFrame(namespaceBytes.Length);
        int start = 0;
        while (start < keys.Length)
        {
            long total = namespaceBytes.Length + MultiSetHeaderAllowance + keys[start].Length + values[start].Length;
            int end = start + 1;
            while (end < keys.Length && end - start < maxKeys)
            {
                long next = MultiSetHeaderAllowance + keys[end].Length + values[end].Length;
                if (total + next > MaxRequestBytes) break;
                total += next;
                end++;
            }
            int[] positions = WithoutOvertaken(keys, start, end, admission, entries);
            if (positions.Length == 0)
            {
                start = end;
                continue;
            }
            byte[][] keyChunk = Pick(keys, positions);
            byte[][] valueChunk = Pick(values, positions);
            List<Connection.MultiEntry> chunkEntries;
            try
            {
                chunkEntries = await ApplyReconnectingAsync(slot, async connection =>
                {
                    try
                    {
                        return await connection.MultiSetAsync(
                                namespaceBytes, keyChunk, valueChunk, ttlSeconds,
                                admission is null ? null : () => admission.Check(keyChunk))
                            .ConfigureAwait(false);
                    }
                    catch (Exception error) when (MayHaveWritten(error))
                    {
                        mayHaveStored?.Invoke(start, end);
                        throw;
                    }
                }).ConfigureAwait(false);
            }
            catch (NotAdmittedException) when (keyChunk.Any(key => admission!.Overtaken(key)))
            {
                continue;
            }
            catch (Exception error) when (start > 0 && (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or ObjectDisposedException))
            {
                throw new ChunkedBatchInterruptedException(entries.GetRange(0, start), error);
            }
            for (int i = 0; i < positions.Length; i++)
            {
                entries[positions[i]] = chunkEntries[i];
            }
            start = end;
        }
        return entries;
    }

    /// <summary>One owner's key/IsPrimary membership across one
    /// <see cref="MultiSetPassAsync"/> call — see that method's own doc
    /// comment for why a key can appear here with <c>IsPrimary</c> false:
    /// the same node can be primary for one key in the batch and a
    /// replica for another.</summary>
    private sealed class OwnerBatch
    {
        public readonly List<int> Indices = new();
        public readonly List<bool> IsPrimary = new();
    }

    /// <summary>One pass of <see cref="SetManyBytesAsync(byte[], IReadOnlyDictionary{string, byte[]}, long)"/>'s
    /// cluster routing: for every key still needing resolution (every
    /// key, when <paramref name="retryIndices"/> is <c>null</c>, or just
    /// what a previous pass left unresolved), build one sub-batch per
    /// <b>owner name across every rank</b> — not just primaries, unlike
    /// <see cref="MultiGetPassAsync"/> — because within one batch the
    /// same node can be primary for one key and a replica for another;
    /// each owner therefore gets exactly one <c>o</c> sub-frame covering
    /// every key it holds in any role. Only a leg's <em>primary</em> keys
    /// can end up in the returned retry list; a leg's replica-held keys
    /// are logged-and-swallowed into <see cref="_replicaWriteFailures"/>
    /// instead, mirroring <see cref="WriteAsync{T}"/>'s stance for
    /// single-key set. A leg that is a pure replica for every key it
    /// holds is eligible for <c>FireAndForgetReplicas</c>, exactly like a
    /// single-key replica write — see
    /// <see cref="RunMultiSetLegAsync"/>.</summary>
    private async Task<List<int>> MultiSetPassAsync(
        byte[] namespaceBytes, List<string> keys, byte[][] keyBytes, byte[][] valueBytes,
        long ttlSeconds, List<int>? retryIndices, MultiSetTracker tracker)
    {
        List<int> indices = retryIndices ?? Enumerable.Range(0, keys.Count).ToList();

        var owners = new Dictionary<string, OwnerBatch>();
        var retry = new List<int>();
        foreach (int idx in indices)
        {
            IReadOnlyList<string> names = OwnerNames(namespaceBytes, keyBytes[idx]);
            if (names.Count == 0)
            {
                retry.Add(idx);
                continue;
            }
            for (int rank = 0; rank < names.Count; rank++)
            {
                // An owner that already stored this position on the
                // previous pass is not sent it again (see MultiSetTracker).
                if (tracker.IsAcknowledged(idx, names[rank]))
                {
                    // If the refresh between the passes promoted this
                    // owner to the key's primary (the old primary left the
                    // roster), the key is stored on its primary now and is
                    // reported so: the earlier pass recorded the
                    // acknowledgement as a replica's (issue #2174, as in
                    // the Python, Go and TypeScript SDKs).
                    if (rank == 0)
                    {
                        lock (tracker) tracker.PrimaryAcknowledged.Add(idx);
                    }
                    continue;
                }
                if (!owners.TryGetValue(names[rank], out OwnerBatch? batch))
                {
                    batch = new OwnerBatch();
                    owners[names[rank]] = batch;
                }
                batch.Indices.Add(idx);
                batch.IsPrimary.Add(rank == 0);
                tracker.MarkSent(idx, names[rank]);
            }
        }

        var legs = new List<Task>();
        foreach ((string name, OwnerBatch batch) in owners)
        {
            // A fire-and-forget leg's outcome is never waited for, so it
            // records nothing in the tracker: the retry pass (if any)
            // sends that owner its positions again, as before.
            bool pureReplica = !batch.IsPrimary.Contains(true);
            BackgroundSlot? slot = pureReplica ? TryTakeBackgroundSlot() : null;
            async Task RunLegAsync()
            {
                List<int> refused = await RunMultiSetLegAsync(
                    namespaceBytes, name, batch, keyBytes, valueBytes, ttlSeconds, retry, slot is null ? tracker : null,
                    tracker.Call)
                    .ConfigureAwait(false);
                if (slot is null)
                {
                    tracker.AddRefused(refused);
                    return;
                }
                // Issue #2308: a detached leg follows up what it refused
                // itself, once the passes are over, so its claim sees what
                // the retry pass sent.
                if (refused.Count == 0) return;
                if (!await SettledUnlessClosedAsync(tracker.PassesDone).ConfigureAwait(false)) return;
                await SendSetKeysToAddedOwnersAsync(
                        namespaceBytes, tracker.FollowedUp(refused), keyBytes, valueBytes, ttlSeconds, tracker, slot)
                    .ConfigureAwait(false);
            }

            // Fire-and-forget replica writes: with FireAndForgetReplicas,
            // up to MaxInFlightBackgroundReplicaWrites legs run in the
            // background instead of being waited for below — mirrors
            // WriteAsync's own fire-and-forget branch exactly, including
            // its Close()-race fallback.
            if (slot is not null)
            {
                tracker.Call.Retain();
                Task backgroundLeg = Task.Run(RunLegAsync);
                _ = backgroundLeg.ContinueWith(
                    completed =>
                    {
                        // Expected failures are counted inside the leg; an
                        // exception escaping it is a bug (issue #2194).
                        if (completed.Exception is not null)
                        {
                            Interlocked.Increment(ref _backgroundWriteBugs);
                        }
                        tracker.Call.Release();
                        slot.Free();
                    },
                    TaskScheduler.Default);
                continue;
            }

            legs.Add(RunLegAsync());
        }

        Exception? legBug = null;
        foreach (Task leg in legs)
        {
            try
            {
                await leg.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                legBug = error;
            }
        }
        if (legBug is not null) ExceptionDispatchInfo.Capture(legBug).Throw();
        return retry;
    }

    /// <summary>Dispatches one owner's <c>o</c> sub-batch (via
    /// <see cref="MultiSetChunkedAsync"/>) and applies its result to
    /// <paramref name="retry"/>/<see cref="_replicaWriteFailures"/>: only
    /// primary-held keys can end up appended to <paramref name="retry"/>;
    /// every replica-held key's failure or <c>W</c> is counted in
    /// <see cref="_replicaWriteFailures"/> instead, mirroring
    /// <see cref="WriteAsync{T}"/>'s own stance for single-key set. A
    /// connection-level failure for the whole leg is treated the same
    /// way, key by key, since the SAME sub-frame can carry both primary-
    /// and replica-held keys and a transport failure doesn't distinguish
    /// between them. <paramref name="retry"/> is shared by every
    /// concurrently-running owner leg, so every access is under
    /// <c>lock (retry)</c>.</summary>
    private async Task<List<int>> RunMultiSetLegAsync(
        byte[] namespaceBytes, string name, OwnerBatch batch, byte[][] keyBytes, byte[][] valueBytes,
        long ttlSeconds, List<int> retry, MultiSetTracker? tracker, WriteOrder.WriteCall call)
    {
        var groupKeys = new byte[batch.Indices.Count][];
        var groupValues = new byte[batch.Indices.Count][];
        for (int i = 0; i < batch.Indices.Count; i++)
        {
            int idx = batch.Indices[i];
            groupKeys[i] = keyBytes[idx];
            groupValues[i] = valueBytes[idx];
        }

        List<Connection.MultiEntry> entries;
        try
        {
            entries = await MultiSetChunkedAsync(
                name, namespaceBytes, groupKeys, groupValues, ttlSeconds, call.BatchLegTo(name, namespaceBytes),
                (start, end) =>
                {
                    if (tracker is null) return;
                    lock (tracker)
                    {
                        for (int i = start; i < end; i++)
                        {
                            if (batch.IsPrimary[i]) tracker.PrimaryLost.Add(batch.Indices[i]);
                        }
                    }
                }).ConfigureAwait(false);
        }
        catch (ChunkedBatchInterruptedException partial)
        {
            // issue #411: a later chunk's connection failure used to mark
            // this WHOLE leg — including keys an earlier chunk of the SAME
            // leg already confirmed stored — as failed for both the retry
            // list and ReplicaWriteFailures, overcounting failures for keys
            // that actually succeeded. Apply each already-completed key's
            // real result instead, and fall back to the old whole-failure
            // treatment only for the keys that were never attempted (the
            // chunk that failed, or a later one still queued behind it).
            var outcomes = new Connection.MultiEntry?[batch.Indices.Count];
            for (int i = 0; i < partial.CompletedEntries.Count; i++) outcomes[i] = partial.CompletedEntries[i];
            return await ApplyLegOutcomeAsync(name, batch, outcomes, retry, tracker, partial.InnerException!)
                .ConfigureAwait(false);
        }
        catch (Exception error) when (error is NanocachedException or IOException
            or System.Net.Sockets.SocketException or ObjectDisposedException)
        {
            // Swallowed by design (client-side replication) for
            // replica-held keys — see the class doc comment above; only a
            // primary-held key's failure feeds the retry pass. Narrowed
            // to the connection layer's own failure types, so a genuine
            // programming bug propagates instead of being treated like a
            // dead owner.
            return await ApplyLegOutcomeAsync(name, batch, new Connection.MultiEntry?[batch.Indices.Count], retry, tracker, error)
                .ConfigureAwait(false);
        }

        var resolved = new Connection.MultiEntry?[batch.Indices.Count];
        for (int i = 0; i < entries.Count; i++) resolved[i] = entries[i];
        return await ApplyLegOutcomeAsync(name, batch, resolved, retry, tracker, null)
                .ConfigureAwait(false);
    }

    /// <summary>Shared by <see cref="RunMultiSetLegAsync"/>'s three
    /// outcomes (a clean multi-set reply, a total connection failure, and
    /// a chunked partial failure): a <c>null</c> entry (every position, on
    /// a total failure; only the positions from the failing chunk onward,
    /// on a partial one) is treated exactly like a <c>W</c> — unresolved.
    /// Only a primary-held unresolved position is appended to
    /// <paramref name="retry"/>; a replica-held one is counted into
    /// <see cref="_replicaWriteFailures"/> instead. A position with a real
    /// <c>S</c> answer is recorded as acknowledged by this owner in
    /// <paramref name="tracker"/> (when there is one — a fire-and-forget
    /// leg passes <c>null</c>) so the retry pass skips it. Returns the
    /// replica-held positions this owner answered <c>W</c> for (issue
    /// #2308); a connection failure is not a refusal unless the list no
    /// longer names <paramref name="owner"/>, when the unanswered ones are
    /// returned too (issue #2332, <see cref="LeftTheListAsync"/>).</summary>
    private async Task<List<int>> ApplyLegOutcomeAsync(
        string owner, OwnerBatch batch, Connection.MultiEntry?[] entries, List<int> retry,
        MultiSetTracker? tracker, Exception? cause)
    {
        bool leftTheList = cause is not null && await LeftTheListAsync(owner, cause).ConfigureAwait(false);
        var refused = new List<int>();
        lock (retry)
        {
            for (int i = 0; i < batch.Indices.Count; i++)
            {
                Connection.MultiEntry? entry = entries[i];
                int idx = batch.Indices[i];
                bool primary = batch.IsPrimary[i];
                bool unresolved = entry is null || entry.Value.WrongNode;
                if (!unresolved)
                {
                    if (tracker is not null)
                    {
                        tracker.Acknowledge(idx, owner);
                        if (primary)
                        {
                            lock (tracker) tracker.PrimaryAcknowledged.Add(idx);
                        }
                    }
                    continue;
                }
                if (primary)
                {
                    if (tracker is not null)
                    {
                        lock (tracker)
                        {
                            if (entry is null)
                            {
                                tracker.PrimaryUnreachable.Add(idx);
                                tracker.LastPrimaryFailure = cause;
                            }
                            else
                            {
                                tracker.PrimaryUnreachable.Remove(idx);
                            }
                        }
                    }
                    retry.Add(idx);
                }
                else
                {
                    Interlocked.Increment(ref _replicaWriteFailures);
                    if (entry is not null || leftTheList) refused.Add(idx);
                }
            }
        }
        return refused;
    }

    // ── incr / decr (issue #129) ─────────────────────────────────

    public Task<long?> IncrAsync(string key, long delta, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<long?>(cancellationToken)
        : Cancellation.Abandonable(IncrAsync(EmptyNamespace, key, delta), cancellationToken);

    /// <summary>issue #129: increments the counter stored at
    /// <paramref name="key"/> by <paramref name="delta"/> (a negative
    /// delta decrements — there is no separate decrement opcode; see
    /// <see cref="DecrAsync(byte[], long, CancellationToken)"/>) and returns its new value, or
    /// <c>null</c> when the key is missing or expired — the same
    /// not-found convention <see cref="GetAsync(byte[], CancellationToken)"/> uses. Throws
    /// <see cref="NotNumericException"/> when the stored value isn't an
    /// integer INCR can operate on, or applying the delta would overflow a
    /// signed 64-bit integer.
    ///
    /// <para><b>Exactly as volatile as <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/></b>:
    /// LRU eviction and TTL expiry reclaim an incremented value like any
    /// other entry. Good for rate limiting or approximate counters, not
    /// for durable counts (billing, inventory).</para>
    ///
    /// <para>Cluster replication: unlike <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>/
    /// <see cref="DeleteAsync(byte[], CancellationToken)"/>, which send the identical write to
    /// every owner, only the primary owner ever runs the increment — a
    /// successful result is forwarded to the replicas as an ordinary
    /// <c>Set</c> of the literal new value instead of replaying the delta
    /// on each of them, which would let a replica drift from the primary
    /// (e.g. after an earlier dropped replica write, or an independent
    /// eviction). See <see cref="IncrPrimaryThenReplicateAsync"/> for the
    /// full mechanics.</para>
    ///
    /// <para><b>At-least-once on a lost connection (issue #225)</b>: unlike
    /// <see cref="GetAsync(byte[], CancellationToken)"/>/<see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>/
    /// <see cref="DeleteAsync(byte[], CancellationToken)"/> — which are idempotent, so this
    /// SDK's built-in redial-and-retry-once always resends them — Incr is
    /// NOT idempotent, so the redial-and-retry only ever resends this
    /// request when the connection is known to have died before the
    /// request frame could be written at all (e.g. the server's idle
    /// timeout closed it first). If the request frame was fully written
    /// and only the reply never arrived, the primary may already have
    /// applied the increment; this method throws
    /// <see cref="ConnectionLostException"/> in that case instead of
    /// silently double-applying it. A caller that needs to know for certain
    /// whether an Incr landed after seeing this exception should read the
    /// counter back rather than assume either outcome.</para>
    ///
    /// <para><b>Incompatible with <c>Compress</c> (issue #321)</b>: throws
    /// <see cref="CompressionIncompatibleException"/> immediately, before
    /// any I/O, when this client was constructed with <c>Compress</c>
    /// enabled — an incremented value can't safely round-trip through
    /// compression. Disable <c>Compress</c> or use a separate client for
    /// counters.</para></summary>
    public Task<long?> IncrAsync(byte[] key, long delta, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<long?>(cancellationToken)
        : Cancellation.Abandonable(IncrAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), delta), cancellationToken);

    /// <summary>issue #129: as <see cref="IncrAsync(string, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<long?> IncrAsync(byte[] namespaceBytes, string key, long delta) =>
        IncrAsync(namespaceBytes, Utf8(key, "key"), delta);

    /// <summary>issue #129: as <see cref="IncrAsync(byte[], long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — this is the internal
    /// method <see cref="NanocachedNamespace"/> forwards to, rather than
    /// duplicating this client's networking.</summary>
    internal async Task<long?> IncrAsync(byte[] namespaceBytes, byte[] key, long delta)
    {
        if (_compress)
        {
            throw new CompressionIncompatibleException();
        }
        ValidateKey(namespaceBytes, key);
        // Issue #1256: the replica leg reads these after the call returned.
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        await BeforeOperationOnFreshListAsync().ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: true);
        try
        {
            return await SettlingClusterRetryAsync(call, () => IncrPrimaryThenReplicateAsync(call, namespaceBytes, key, delta))
                .ConfigureAwait(false);
        }
        catch (UnsafeToReplayException error)
        {
            // issue #225: the primary's request may already have been
            // applied — surface the connection loss, never replay it.
            throw error.Unwrap();
        }
    }

    /// <summary>issue #182: <see cref="IncrAsync(string, long, CancellationToken)"/> with
    /// <paramref name="delta"/> negated — never a different wire op. Same
    /// at-least-once-on-a-lost-connection caveat as
    /// <see cref="IncrAsync(byte[], long, CancellationToken)"/> (issue #225): not idempotent,
    /// so a connection lost after the request frame was already fully
    /// written throws <see cref="ConnectionLostException"/> rather than
    /// risk decrementing twice. Also throws
    /// <see cref="CompressionIncompatibleException"/> when <c>Compress</c>
    /// is enabled, for the same reason <see cref="IncrAsync(byte[], long, CancellationToken)"/>
    /// does (issue #321).</summary>
    public Task<long?> DecrAsync(string key, long delta, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<long?>(cancellationToken)
        : Cancellation.Abandonable(IncrAsync(key, NegateDecrDelta(delta), CancellationToken.None), cancellationToken);

    /// <summary>issue #129: <see cref="IncrAsync(byte[], long, CancellationToken)"/> with
    /// <paramref name="delta"/> negated — never a different wire op;
    /// <c>i</c>'s own signed delta already covers decrementing. issue
    /// #182: delegates the negation to <see cref="NegateDecrDelta"/>,
    /// which rejects <see cref="long.MinValue"/> rather than silently
    /// wrapping it back to itself. See <see cref="IncrAsync(byte[], long, CancellationToken)"/>'s
    /// doc comment for the at-least-once-on-a-lost-connection caveat
    /// (issue #225) this inherits.</summary>
    public Task<long?> DecrAsync(byte[] key, long delta, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<long?>(cancellationToken)
        : Cancellation.Abandonable(IncrAsync(Cancellation.Own(key, cancellationToken), NegateDecrDelta(delta), CancellationToken.None), cancellationToken);

    internal Task<long?> DecrAsync(byte[] namespaceBytes, string key, long delta) =>
        IncrAsync(namespaceBytes, key, NegateDecrDelta(delta));

    internal Task<long?> DecrAsync(byte[] namespaceBytes, byte[] key, long delta) =>
        IncrAsync(namespaceBytes, key, NegateDecrDelta(delta));

    /// <summary>issue #182: shared negation guard for every
    /// <c>DecrAsync</c> overload above. <see cref="long.MinValue"/> has no
    /// corresponding positive <see cref="long"/> value in two's
    /// complement (<see cref="long.MaxValue"/> is one short of
    /// <c>|long.MinValue|</c>), so negating it wraps back to
    /// <see cref="long.MinValue"/> itself — silently turning a decrement
    /// into the largest possible increment. Rejecting it client-side,
    /// before any I/O, mirrors the Java and Rust SDKs' own rejection of
    /// this value.</summary>
    private static long NegateDecrDelta(long delta)
    {
        if (delta == long.MinValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(delta),
                "nanocached: decr delta must not be long.MinValue, which has no valid long negation");
        }
        return -delta;
    }

    /// <summary>issue #129 — the part that's easy to get subtly wrong: runs
    /// <c>i</c> against the key's PRIMARY owner only, awaits its reply,
    /// then — only on success — fans that literal result out to the
    /// remaining owners as an ordinary <c>Set</c> (the same wire op and
    /// framing <see cref="WriteAsync{T}"/>'s replica legs use), never by
    /// resending <c>i</c> to a replica. Forwarding the primary's absolute
    /// result keeps every replica byte-identical to it; replaying the
    /// increment on each replica independently could let a replica drift
    /// (e.g. if an earlier replica-leg write was dropped after a transient
    /// failure, or the replica separately evicted and reset the key) —
    /// the same reasoning the node's own migration/decommission-handoff
    /// logic uses server-side.
    ///
    /// <para>A miss (<c>N</c>) or not-numeric result (<c>T</c>) is
    /// returned/thrown directly, without touching any replica — nothing
    /// was written, so there is nothing to forward. A dead or
    /// disagreeing replica leg is swallowed exactly like
    /// <see cref="WriteAsync{T}"/>'s own replica legs — counted via
    /// <see cref="Stats"/>'s <c>ReplicaWriteFailures</c>, the same
    /// counter, not a new one — and, with <see cref="Options.FireAndForgetReplicas"/>,
    /// drawn from the same bounded background pool
    /// (<see cref="_backgroundReplicaPermits"/>) those legs already
    /// share with read-repair. The primary leg's own <c>W</c> or
    /// connection-level failure propagates up to
    /// <see cref="WithClusterRetryAsync{T}"/>'s caller, which refreshes
    /// the node list and retries this whole method once — since nothing
    /// is replicated until AFTER the primary succeeds, that retry only
    /// ever redoes the primary leg in practice, never a replay of an
    /// already-forwarded replica write.</para></summary>
    private async Task<long?> IncrPrimaryThenReplicateAsync(
        WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key, long delta)
    {
        if (_ring is null)
        {
            var single = await ApplyReconnectingNotIdempotentAsync(
                null, connection => connection.IncrAsync(namespaceBytes, key, delta)).ConfigureAwait(false);
            return single?.Value;
        }

        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        if (names.Count == 0)
        {
            throw new ConnectionLostException("nanocached: no owner is reachable for this key");
        }

        call.Primary = names[0];
        var primaryResult = await ApplyReconnectingNotIdempotentAsync(
            names[0], RecordingAttempts(call, connection => connection.IncrAsync(namespaceBytes, key, delta))).ConfigureAwait(false);
        if (primaryResult is not null) call.Reached(names[0]);
        call.Settle(wrote: primaryResult is not null);
        if (primaryResult is null) return null;

        (long value, long ttlSeconds) = primaryResult.Value;
        byte[] valueBytes = Encoding.ASCII.GetBytes(value.ToString(CultureInfo.InvariantCulture));

        // The primary already succeeded by this point, so — unlike
        // WriteAsync, which must reconcile a possibly-failed primary
        // against a replica-leg bug — there is nothing to reconcile here:
        // every failure ReplicateToOwnersAsync can produce is already
        // swallowed and counted inside it.
        await ReplicateToOwnersAsync(
            call, namespaceBytes, key, names,
            (connection, admit) => connection.SetAsync(namespaceBytes, key, valueBytes, ttlSeconds, admit))
            .ConfigureAwait(false);

        return value;
    }

    /// <summary>Shared replica fan-out for the "primary evaluates, then
    /// forwards the literal result" pattern used by <see cref="IncrPrimaryThenReplicateAsync"/>
    /// (issue #129) and <see cref="CasPrimaryThenReplicateAsync"/>/
    /// <see cref="RemoveIfMatchesPrimaryThenReplicateAsync"/> (issue #141):
    /// runs <paramref name="replicate"/> against each of <paramref
    /// name="names"/> but the first (the primary, which the caller ran
    /// separately and successfully). Every expected failure (a dead
    /// replica, a lost socket) is swallowed and counted via
    /// <see cref="Stats"/>'s <c>ReplicaWriteFailures</c> (a <c>W</c> also
    /// gets a follow-up, issue #2308) — the same
    /// counter <see cref="WriteAsync{T}"/>'s own replica legs use, not a
    /// new one — since the primary already succeeded and a replica gap is
    /// healed by the next node-list refresh, not by failing an already-
    /// completed write. With <see cref="Options.FireAndForgetReplicas"/>,
    /// up to <see cref="MaxInFlightBackgroundReplicaWrites"/> legs run in
    /// the background instead of being awaited here, sharing the one pool
    /// <see cref="WriteAsync{T}"/>'s own replica legs and read-repair
    /// draw from.</summary>
    private async Task ReplicateToOwnersAsync(
        WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key, IReadOnlyList<string> names,
        ReplicaSend replicate)
    {
        // The primary has already succeeded, so a replica's W is followed
        // up whatever happens next (issue #2308).
        var fan = new ReplicaFanout(call, names, primaryOk: true);
        var replicaWrites = new List<Task>();
        foreach (string name in names.Skip(1))
        {
            // Fire-and-forget replica writes: mirrors WriteAsync's own
            // background-pool logic exactly, sharing the same permit pool
            // — past the cap, or with the option off, a leg just runs on
            // the synchronous path below instead.
            if (TryTakeBackgroundSlot() is { } slot)
            {
                call.Retain();
                Task background = Task.Run(
                    () => ReplicaLegAsync(name, replicate, fan, slot, namespaceBytes, key));
                _ = background.ContinueWith(
                    completed =>
                    {
                        // Expected failures are counted inside the leg; an
                        // exception escaping it is a bug (issue #2194).
                        if (completed.Exception is not null)
                        {
                            Interlocked.Increment(ref _backgroundWriteBugs);
                        }
                        call.Release();
                        slot.Free();
                    },
                    TaskScheduler.Default);
                continue;
            }

            replicaWrites.Add(ReplicaLegAsync(name, replicate, fan, slot: null, namespaceBytes, key));
        }

        foreach (Task replicaWrite in replicaWrites)
        {
            await replicaWrite.ConfigureAwait(false);
        }
        await FinishReplicaWritesAsync(fan, namespaceBytes, key, replicate).ConfigureAwait(false);
    }

    // ── compare-and-set (issue #141) ─────────────────────────────

    /// <summary>issue #141 — compare-and-set: SHA-256 of <paramref
    /// name="value"/>, truncated to the first 16 bytes (128 bits),
    /// lowercase-hex-encoded (32 characters) — the digest ("CAS token")
    /// the server computes over a key's exact stored bytes. Public and
    /// pure so a caller that already holds a value can compute its
    /// expected digest without a prior read — see
    /// <see cref="ReplaceAsync(byte[], string, byte[], long, CancellationToken)"/>'s doc
    /// comment for why that shortcut is only safe when the caller's own
    /// serialization reproduces the stored bytes exactly, unlike the
    /// always-correct read-then-write-back path via
    /// <see cref="GetWithTokenAsync(byte[], CancellationToken)"/>. Computed identically by
    /// the server and every SDK; pinned by a fixed cross-language test
    /// vector (see NanocachedClientTests).</summary>
    public static string ContentDigest(byte[] value)
    {
        byte[] hash = SHA256.HashData(value);
        return Convert.ToHexString(hash, 0, 16).ToLowerInvariant();
    }

    internal const string CondAbsent = "A";
    private const string CondPresent = "P";

    public Task<bool> PutIfAbsentAsync(string key, string value, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(PutIfAbsentAsync(EmptyNamespace, key, value, ttlSeconds), cancellationToken);

    /// <summary>issue #141 — <c>add</c>/<c>putIfAbsent</c>: stores
    /// <paramref name="value"/> only if <paramref name="key"/> is
    /// currently absent (including lazily expired). Returns <c>true</c>
    /// when stored, <c>false</c> when the key already existed — a
    /// condition mismatch is a normal boolean outcome, never an
    /// exception, the same idiom <see cref="DeleteAsync(byte[], CancellationToken)"/> uses.
    ///
    /// <para><b>Not a distributed lock</b>: LRU eviction can still reclaim
    /// the key exactly as it would after a plain <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>
    /// — if a key used as a lock is evicted under memory pressure, a
    /// second caller's <c>PutIfAbsentAsync</c> succeeds while the first
    /// caller still believes it holds the lock. See
    /// docs/protocol.html#cas.</para>
    ///
    /// <para>Cluster replication: only the key's primary owner evaluates
    /// the condition; on success the SDK forwards the literal value to the
    /// remaining owners as an ordinary <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>,
    /// never by replaying <c>k</c> on a replica — see
    /// <see cref="IncrAsync(byte[], long, CancellationToken)"/>'s doc comment for why that
    /// matters.</para>
    ///
    /// <para><b>At-least-once on a lost connection (issue #225)</b>: like
    /// <see cref="IncrAsync(byte[], long, CancellationToken)"/>, CAS is NOT idempotent — a
    /// mismatch response and an already-succeeded response mean different
    /// things, so blindly replaying it after a redial could report an
    /// already-successful CAS as a mismatch. The redial-and-retry this SDK
    /// builds in for <see cref="GetAsync(byte[], CancellationToken)"/>/<see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>/
    /// <see cref="DeleteAsync(byte[], CancellationToken)"/> only ever resends this request
    /// when the connection is known to have died before the request frame
    /// could be written at all; if the frame was fully written and only
    /// the reply was lost, this method throws
    /// <see cref="ConnectionLostException"/> instead of guessing. The same
    /// caveat applies to <see cref="ReplaceIfPresentAsync(byte[], byte[], long, CancellationToken)"/>,
    /// <see cref="ReplaceAsync(byte[], string, byte[], long, CancellationToken)"/>, and
    /// <see cref="DeleteIfMatchesAsync(byte[], string, CancellationToken)"/>, which all share
    /// this same primary-then-replicate path.</para></summary>
    public Task<bool> PutIfAbsentAsync(byte[] key, byte[] value, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(PutIfAbsentAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), Cancellation.Own(value, cancellationToken), ttlSeconds), cancellationToken);

    /// <summary>issue #141: as <see cref="PutIfAbsentAsync(string, string, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<bool> PutIfAbsentAsync(byte[] namespaceBytes, string key, string value, long ttlSeconds = 0) =>
        PutIfAbsentAsync(namespaceBytes, Utf8(key, "key"), Utf8(value, "value"), ttlSeconds);

    /// <summary>issue #141: as <see cref="PutIfAbsentAsync(byte[], byte[], long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal Task<bool> PutIfAbsentAsync(byte[] namespaceBytes, byte[] key, byte[] value, long ttlSeconds = 0) =>
        CasAsync(namespaceBytes, key, value, CondAbsent, ttlSeconds);

    public Task<bool> ReplaceIfPresentAsync(string key, string value, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(ReplaceIfPresentAsync(EmptyNamespace, key, value, ttlSeconds), cancellationToken);

    /// <summary>issue #141 — the two-argument <c>replace(key, value)</c>:
    /// stores <paramref name="value"/> only if <paramref name="key"/>
    /// currently holds any (unexpired) value, whatever it is. Returns
    /// <c>true</c> when replaced, <c>false</c> when the key was absent —
    /// see <see cref="PutIfAbsentAsync(byte[], byte[], long, CancellationToken)"/>'s doc
    /// comment for the shared not-a-lock caveat and replication
    /// rule.</summary>
    public Task<bool> ReplaceIfPresentAsync(byte[] key, byte[] value, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(ReplaceIfPresentAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), Cancellation.Own(value, cancellationToken), ttlSeconds), cancellationToken);

    /// <summary>issue #141: as <see cref="ReplaceIfPresentAsync(string, string, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<bool> ReplaceIfPresentAsync(byte[] namespaceBytes, string key, string value, long ttlSeconds = 0) =>
        ReplaceIfPresentAsync(namespaceBytes, Utf8(key, "key"), Utf8(value, "value"), ttlSeconds);

    /// <summary>issue #141: as <see cref="ReplaceIfPresentAsync(byte[], byte[], long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>.</summary>
    internal Task<bool> ReplaceIfPresentAsync(byte[] namespaceBytes, byte[] key, byte[] value, long ttlSeconds = 0) =>
        CasAsync(namespaceBytes, key, value, CondPresent, ttlSeconds);

    public Task<bool> ReplaceAsync(string key, string token, string newValue, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(ReplaceAsync(EmptyNamespace, key, token, newValue, ttlSeconds), cancellationToken);

    /// <summary>issue #141 — the three-argument <c>replace(key, old, new)</c>:
    /// stores <paramref name="newValue"/> only if <paramref name="key"/>
    /// holds an unexpired value whose content digest equals <paramref
    /// name="token"/> exactly (32-character lowercase hex — see
    /// <see cref="ContentDigest"/>). Returns <c>true</c> when replaced,
    /// <c>false</c> on a digest mismatch (including a since-deleted key).
    ///
    /// <para><paramref name="token"/> is ordinarily obtained from a real
    /// prior <see cref="GetWithTokenAsync(byte[], CancellationToken)"/> — that path is always
    /// correct. Reconstructing a digest via <see cref="ContentDigest"/>
    /// from a value the caller already holds (skipping the read) is only
    /// correct if that reconstruction produces byte-identical bytes to
    /// what the server actually stores — true within one client sharing
    /// one serializer/compressor, not guaranteed across languages or
    /// mismatched <c>Compress</c> settings (the same caveat memcached's
    /// own value-based CAS has).</para>
    ///
    /// <para>See <see cref="PutIfAbsentAsync(byte[], byte[], long, CancellationToken)"/>'s
    /// doc comment for the shared not-a-lock caveat, replication rule, and
    /// — since ReplaceAsync is CAS, not idempotent — the
    /// at-least-once-on-a-lost-connection caveat (issue #225).</para></summary>
    public Task<bool> ReplaceAsync(byte[] key, string token, byte[] newValue, long ttlSeconds = 0, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(ReplaceAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), token, Cancellation.Own(newValue, cancellationToken), ttlSeconds), cancellationToken);

    /// <summary>issue #141: as <see cref="ReplaceAsync(string, string, string, long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<bool> ReplaceAsync(byte[] namespaceBytes, string key, string token, string newValue, long ttlSeconds = 0) =>
        ReplaceAsync(namespaceBytes, Utf8(key, "key"), token, Utf8(newValue, "value"), ttlSeconds);

    /// <summary>issue #141: as <see cref="ReplaceAsync(byte[], string, byte[], long, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>. issue #223: validates
    /// <paramref name="token"/> before it ever reaches the wire — see
    /// <see cref="ValidateToken"/>.</summary>
    internal Task<bool> ReplaceAsync(byte[] namespaceBytes, byte[] key, string token, byte[] newValue, long ttlSeconds = 0)
    {
        ValidateToken(token);
        return CasAsync(namespaceBytes, key, newValue, token, ttlSeconds);
    }

    public Task<bool> DeleteIfMatchesAsync(string key, string token, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(DeleteIfMatchesAsync(EmptyNamespace, key, token), cancellationToken);

    /// <summary>issue #141 — the two-argument <c>remove(key, old)</c>:
    /// removes <paramref name="key"/> only if its current stored value's
    /// content digest equals <paramref name="token"/> exactly. Returns
    /// <c>true</c> when removed, <c>false</c> on a digest mismatch or a
    /// missing key — see <see cref="ReplaceAsync(byte[], string, byte[], long, CancellationToken)"/>'s
    /// doc comment for how to obtain <paramref name="token"/>.
    ///
    /// <para>Cluster replication: only the primary owner evaluates the
    /// digest; on success the SDK forwards the removal to the remaining
    /// owners as an ordinary <see cref="DeleteAsync(byte[], CancellationToken)"/>, never by
    /// replaying <c>x</c> on a replica.</para>
    ///
    /// <para><b>At-least-once on a lost connection (issue #225)</b>: unlike
    /// <see cref="DeleteAsync(byte[], CancellationToken)"/>, this is a conditional remove, not
    /// idempotent — a mismatch and an already-succeeded removal mean
    /// different things. The built-in redial-and-retry only ever resends
    /// this request when the connection is known to have died before the
    /// request frame could be written at all; if the frame was fully
    /// written and only the reply was lost, this method throws
    /// <see cref="ConnectionLostException"/> instead of reporting a
    /// possibly-already-successful removal as a mismatch. See
    /// <see cref="PutIfAbsentAsync(byte[], byte[], long, CancellationToken)"/>'s doc comment
    /// for the same caveat shared by every CAS method.</para></summary>
    public Task<bool> DeleteIfMatchesAsync(byte[] key, string token, CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
        ? Task.FromCanceled<bool>(cancellationToken)
        : Cancellation.Abandonable(DeleteIfMatchesAsync(EmptyNamespace, Cancellation.Own(key, cancellationToken), token), cancellationToken);

    /// <summary>issue #141: as <see cref="DeleteIfMatchesAsync(string, string, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/> — the internal method
    /// <see cref="NanocachedNamespace"/> forwards to.</summary>
    internal Task<bool> DeleteIfMatchesAsync(byte[] namespaceBytes, string key, string token) =>
        DeleteIfMatchesAsync(namespaceBytes, Utf8(key, "key"), token);

    /// <summary>issue #141: as <see cref="DeleteIfMatchesAsync(byte[], string, CancellationToken)"/>,
    /// scoped to <paramref name="namespaceBytes"/>. issue #223: validates
    /// <paramref name="token"/> before it ever reaches the wire — see
    /// <see cref="ValidateToken"/>.</summary>
    internal async Task<bool> DeleteIfMatchesAsync(byte[] namespaceBytes, byte[] key, string token)
    {
        ValidateToken(token);
        ValidateKey(namespaceBytes, key);
        // Issue #1256: the replica leg reads these after the call returned.
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        await BeforeOperationOnFreshListAsync().ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: true);
        try
        {
            return await SettlingClusterRetryAsync(
                call, () => RemoveIfMatchesPrimaryThenReplicateAsync(call, namespaceBytes, key, token))
                .ConfigureAwait(false);
        }
        catch (UnsafeToReplayException error)
        {
            // issue #225: same reasoning as IncrAsync — the primary's
            // removal may already have been applied.
            throw error.Unwrap();
        }
    }

    /// <summary>issue #141: as <see cref="IncrAsync(byte[], byte[], long)"/>
    /// but for <c>k</c> — validates, compresses (reusing
    /// <see cref="SetAsync(byte[], byte[], byte[], long)"/>'s exact
    /// encode step, so a subsequent plain <see cref="GetAsync(byte[], CancellationToken)"/>
    /// from any client can always decompress it), and runs the
    /// primary-evaluates-then-replicates driver.</summary>
    private async Task<bool> CasAsync(byte[] namespaceBytes, byte[] key, byte[] value, string cond, long ttlSeconds)
    {
        if (ttlSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ttlSeconds), $"nanocached: ttlSeconds must be non-negative, got {ttlSeconds}");
        }
        ValidateKeyAndValue(namespaceBytes, key, value);
        byte[] outgoing = _compress ? Compression.CompressValue(value, _compressionThreshold) : value;
        // Issue #1256: the replica leg reads these after the call returned;
        // the value only when compression left it the caller's own array.
        namespaceBytes = OwnedForBackgroundLegs(namespaceBytes);
        key = OwnedForBackgroundLegs(key);
        if (ReferenceEquals(outgoing, value)) outgoing = OwnedForBackgroundLegs(outgoing);
        await BeforeOperationOnFreshListAsync().ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginWrite(namespaceBytes, new[] { key }, writes: true);
        try
        {
            return await SettlingClusterRetryAsync(
                call, () => CasPrimaryThenReplicateAsync(call, namespaceBytes, key, outgoing, cond, ttlSeconds))
                .ConfigureAwait(false);
        }
        catch (UnsafeToReplayException error)
        {
            // issue #225: same reasoning as IncrAsync — the primary's CAS
            // may already have been applied (PutIfAbsentAsync/
            // ReplaceIfPresentAsync/ReplaceAsync all funnel through here).
            throw error.Unwrap();
        }
    }

    /// <summary>issue #141 — mirrors <see cref="IncrPrimaryThenReplicateAsync"/>
    /// exactly: runs <c>k</c> against the key's PRIMARY owner only —
    /// <paramref name="value"/> here is already the outgoing (possibly
    /// compressed) wire bytes — then, only on success, forwards that same
    /// literal value to the remaining owners as an ordinary <c>Set</c>,
    /// never by replaying <c>k</c> on a replica (which could evaluate
    /// <paramref name="cond"/> against a possibly-different copy and reach
    /// a different outcome).</summary>
    private async Task<bool> CasPrimaryThenReplicateAsync(
        WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key, byte[] value, string cond, long ttlSeconds)
    {
        if (_ring is null)
        {
            return await ApplyReconnectingNotIdempotentAsync(
                null, connection => connection.CasAsync(namespaceBytes, key, value, cond, ttlSeconds))
                .ConfigureAwait(false);
        }

        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        if (names.Count == 0)
        {
            throw new ConnectionLostException("nanocached: no owner is reachable for this key");
        }

        call.Primary = names[0];
        bool stored = await ApplyReconnectingNotIdempotentAsync(
            names[0], RecordingAttempts(call, connection => connection.CasAsync(namespaceBytes, key, value, cond, ttlSeconds)))
            .ConfigureAwait(false);
        if (stored) call.Reached(names[0]);
        call.Settle(wrote: stored);
        if (!stored) return false;

        await ReplicateToOwnersAsync(
            call, namespaceBytes, key, names,
            (connection, admit) => connection.SetAsync(namespaceBytes, key, value, ttlSeconds, admit))
            .ConfigureAwait(false);
        return true;
    }

    /// <summary>issue #141 — mirrors <see cref="CasPrimaryThenReplicateAsync"/>
    /// for <c>x</c>: runs the digest-conditioned remove against the
    /// primary owner only, then — only on success — forwards the removal
    /// to the remaining owners as an ordinary <c>Delete</c>, never by
    /// replaying <c>x</c> on a replica.</summary>
    private async Task<bool> RemoveIfMatchesPrimaryThenReplicateAsync(
        WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key, string digest)
    {
        if (_ring is null)
        {
            return await ApplyReconnectingNotIdempotentAsync(
                null, connection => connection.RemoveIfMatchesAsync(namespaceBytes, key, digest))
                .ConfigureAwait(false);
        }

        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        if (names.Count == 0)
        {
            throw new ConnectionLostException("nanocached: no owner is reachable for this key");
        }

        call.Primary = names[0];
        bool removed = await ApplyReconnectingNotIdempotentAsync(
            names[0], RecordingAttempts(call, connection => connection.RemoveIfMatchesAsync(namespaceBytes, key, digest)))
            .ConfigureAwait(false);
        if (removed) call.Reached(names[0]);
        call.Settle(wrote: removed);
        if (!removed) return false;

        await ReplicateToOwnersAsync(
            call, namespaceBytes, key, names,
            (connection, admit) => connection.DeleteAsync(namespaceBytes, key, admit))
            .ConfigureAwait(false);
        return true;
    }

    /// <summary>issue #106: drops every entry in <paramref name="namespaceBytes"/>
    /// (empty clears the default namespace — not rejected, see
    /// <see cref="NanocachedNamespace"/>'s doc comment on
    /// <c>Namespace("")</c>). The internal method
    /// <see cref="NanocachedNamespace.ClearAsync(CancellationToken)"/> forwards to.</summary>
    internal async Task ClearAsync(byte[] namespaceBytes)
    {
        await BeforeOperationOnFreshListAsync().ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginClear(namespaceBytes);
        await ClearFanOutWithRetryAsync(call, (connection, admit) => connection.ClearAsync(namespaceBytes, admit))
            .ConfigureAwait(false);
    }

    /// <summary>issue #106: drops every namespace, the default one
    /// included — the client-side equivalent of the server's <c>F</c>.
    /// Per the issue, deliberately not named "flush" to keep the public
    /// API's vocabulary to get/set/delete/clear.</summary>
    public Task ClearAllAsync(CancellationToken cancellationToken = default) =>
        cancellationToken.IsCancellationRequested
            ? Task.FromCanceled(cancellationToken)
            : Cancellation.Abandonable(ClearAllCoreAsync(), cancellationToken);

    private async Task ClearAllCoreAsync()
    {
        await BeforeOperationOnFreshListAsync().ConfigureAwait(false);
        using WriteOrder.WriteCall call = BeginClear(null);
        await ClearFanOutWithRetryAsync(call, (connection, admit) => connection.ClearAllAsync(admit))
            .ConfigureAwait(false);
    }

    /// <summary>
    /// issue #106: a clear/flush is never key-addressed (docs/protocol.html's
    /// "c / F" section — no <c>W</c> ever, so <see cref="WithClusterRetryAsync{T}"/>'s
    /// single-key retry doesn't apply), so it fans out to <em>every</em>
    /// node in the client's current node list concurrently, the same way
    /// <see cref="WriteAsync{T}"/> fans a replicated write out to a key's
    /// owners. Success requires every node to have acked <c>C</c>: on any
    /// failure the node list is refreshed once (the same refresh path
    /// <see cref="WithClusterRetryAsync{T}"/> uses for a stale ring) and
    /// the clear is retried against every node of the <em>refreshed</em>
    /// list — not just the ones that failed, since a refresh can also
    /// reassign which node owns which share. A node still failing after
    /// that retry fails the whole call — a clear must never silently
    /// leave a namespace partially cleared — but the operation is
    /// idempotent, so a caller can simply retry it.
    ///
    /// <para>Single/standalone mode (<see cref="_ring"/> is <c>null</c>)
    /// has only the one connected node, so there is nothing to fan out to
    /// or refresh: <paramref name="op"/> just runs against it directly,
    /// through the same lazy-reconnect path every other operation
    /// uses.</para>
    /// </summary>
    private async Task ClearFanOutWithRetryAsync(WriteOrder.WriteCall call, ReplicaSend op)
    {
        if (_ring is null)
        {
            await ApplyReconnectingAsync<object?>(null, async connection =>
            {
                await op(connection, null).ConfigureAwait(false);
                return null;
            }).ConfigureAwait(false);
            return;
        }

        List<string> names;
        lock (_stateLock) { names = _members.Keys.ToList(); }

        IReadOnlyList<(string Name, Exception Error)> failures =
            await ClearFanOutAsync(call, names, op).ConfigureAwait(false);
        if (failures.Count == 0) return;

        await MaybeRefreshAsync(force: true).ConfigureAwait(false);
        lock (_stateLock) { names = _members.Keys.ToList(); }

        failures = await ClearFanOutAsync(call, names, op).ConfigureAwait(false);
        if (failures.Count > 0)
        {
            string detail = string.Join(
                ", ", failures.Select(failure => $"{failure.Name} ({failure.Error.Message})"));
            throw new ConnectionLostException($"nanocached: clear failed on node(s): {detail}");
        }
    }

    /// <summary>Runs <paramref name="op"/> against every node in
    /// <paramref name="names"/> concurrently (fan-out — see
    /// <see cref="ClearFanOutWithRetryAsync"/>), through the same
    /// lazy-reconnect path a replica write uses. Returns the nodes that
    /// failed, paired with why, instead of throwing — the caller decides
    /// whether a first-pass failure warrants a refresh-and-retry or, on a
    /// second pass, is fatal.</summary>
    private async Task<IReadOnlyList<(string Name, Exception Error)>> ClearFanOutAsync(
        WriteOrder.WriteCall call, IReadOnlyList<string> names, ReplicaSend op)
    {
        async Task<(string Name, Exception Error)?> RunAsync(string name)
        {
            try
            {
                await ApplyReconnectingAsync<object?>(name, async connection =>
                {
                    await op(connection, call.LegTo(name)).ConfigureAwait(false);
                    return null;
                }).ConfigureAwait(false);
                return null;
            }
            catch (Exception error) when (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or ObjectDisposedException)
            {
                // Narrowed the same way ReplicaWriteAsync's swallow site is
                // (client-side replication): a dead/unreachable node here
                // is exactly the case this fan-out's refresh-and-retry
                // exists for, not a programming bug — that still
                // propagates. OperationCanceledException (Close() racing
                // this) is deliberately not caught either, matching the
                // other swallow sites.
                return (name, error);
            }
        }

        (string Name, Exception Error)?[] outcomes =
            await Task.WhenAll(names.Select(RunAsync)).ConfigureAwait(false);
        return outcomes.Where(outcome => outcome is not null).Select(outcome => outcome!.Value).ToList();
    }

    /// <summary>Rejects an empty key, or a (namespace, key) pair so large
    /// that a bare <c>"g "</c>/<c>"G "</c>/<c>"d "</c>/<c>"D "</c> header
    /// plus the namespace and key alone would already risk tripping the
    /// server's MAX_REQUEST_SIZE (audit finding D2) — checked
    /// synchronously, before any connection is touched, mirroring
    /// <see cref="SetAsync(byte[], byte[], long, CancellationToken)"/>'s ttlSeconds check.
    /// issue #105: the namespace counts toward the same budget as the key
    /// — the wire imposes no separate limit on it, so neither does this
    /// (the empty namespace contributes 0 bytes, so this is
    /// byte-identical to the pre-namespace check).</summary>
    private static void ValidateKey(byte[] namespaceBytes, byte[] key)
    {
        if (key.Length == 0)
        {
            throw new ArgumentException("nanocached: key must not be empty", nameof(key));
        }
        long total = (long)namespaceBytes.Length + key.Length;
        if (total > MaxRequestBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(key),
                namespaceBytes.Length == 0
                    ? $"nanocached: key is {key.Length} bytes, which exceeds the {MaxRequestBytes}-byte "
                      + "request limit (the server accepts requests of up to 1 MiB)"
                    : $"nanocached: namespace ({namespaceBytes.Length} bytes) + key ({key.Length} bytes) = "
                      + $"{total} bytes, which exceeds the {MaxRequestBytes}-byte request limit (the server "
                      + "accepts requests of up to 1 MiB)");
        }
    }

    /// <summary>As <see cref="ValidateKey(byte[], byte[])"/>, plus rejects a
    /// namespace+key+value combination too large for a single
    /// <c>s</c>/<c>S</c> request to have any chance of fitting under the
    /// server's MAX_REQUEST_SIZE (audit finding D2). Checked against the
    /// caller-supplied value, before compression — compression only ever
    /// shrinks what actually goes on the wire, so this is the conservative
    /// (never falsely permissive) side to check.</summary>
    private static void ValidateKeyAndValue(byte[] namespaceBytes, byte[] key, byte[] value)
    {
        ValidateKey(namespaceBytes, key);
        long total = (long)namespaceBytes.Length + key.Length + value.Length;
        if (total > MaxRequestBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(value),
                namespaceBytes.Length == 0
                    ? $"nanocached: key ({key.Length} bytes) + value ({value.Length} bytes) = {total} bytes, "
                      + $"which exceeds the {MaxRequestBytes}-byte request limit (the server "
                      + "accepts requests of up to 1 MiB)"
                    : $"nanocached: namespace ({namespaceBytes.Length} bytes) + key ({key.Length} bytes) + "
                      + $"value ({value.Length} bytes) = {total} bytes, which exceeds the "
                      + $"{MaxRequestBytes}-byte request limit (the server accepts requests of up to 1 MiB)");
        }
    }

    /// <summary>issue #223: rejects a caller-supplied CAS <paramref
    /// name="token"/> that isn't exactly 32 lowercase hex characters —
    /// mirrors Java's <c>validateToken</c>. <see cref="CasAsync(byte[], byte[], byte[], string, long)"/>'s
    /// wire encoding embeds <c>cond</c> (the <c>k</c> frame's condition
    /// field, and the <c>x</c> frame's digest) as a bare, non-length-
    /// prefixed field terminated by a newline — an unvalidated token
    /// (e.g. one forwarded from external input) could contain <c>\n</c>
    /// and smuggle an extra pipelined request onto the connection. Only
    /// called on the real digest path (<see cref="ReplaceAsync(byte[], byte[], string, byte[], long)"/>,
    /// <see cref="DeleteIfMatchesAsync(byte[], byte[], string)"/>) —
    /// never on the internal <see cref="CondAbsent"/>/<see cref="CondPresent"/>
    /// sentinels, which are fixed, safe constants, not caller
    /// input.</summary>
    private static void ValidateToken(string token)
    {
        bool valid = token is { Length: 32 };
        if (valid)
        {
            foreach (char c in token)
            {
                if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))
                {
                    valid = false;
                    break;
                }
            }
        }
        if (!valid)
        {
            throw new ArgumentException(
                "nanocached: token must be a 32-character lowercase hex digest "
                    + "(from ContentDigest/GetWithTokenAsync), got: " + (token ?? "null"),
                nameof(token));
        }
    }

    /// <summary>Idempotent; later operations throw <see cref="AlreadyClosedException"/>.
    /// A second call warns to stderr instead of erroring — usually a sign
    /// the caller lost track of this instance's lifecycle.</summary>
    public void Close()
    {
        if (Interlocked.Exchange(ref _closeCalled, 1) != 0)
        {
            Console.Error.WriteLine("nanocached: close() called again on an already-closed client");
            return;
        }
        _closed = true;
        _closing.TrySetResult();
        _lifetime.Cancel();
        // Fire-and-forget replica writes: give background replica writes a chance to
        // finish before their connections are torn out from under them.
        // Acquiring every permit — rather than snapshotting the task set —
        // closes the registration race: a WriteAsync that passed its
        // _closed check before this call can still be about to start a
        // background leg, and a snapshot taken in that window would miss
        // it. Once all permits are held here no new leg can start
        // (Wait(0) fails, so the leg falls back to the synchronous path),
        // and each permit is only released after its leg completed, or
        // once its leg holds a waiting permit, drained next.
        // Bounded by the permit count, so this is a short wait in
        // practice.
        for (int i = 0; i < _backgroundReplicaPermitCount; i++)
        {
            _backgroundReplicaPermits.Wait();
        }
        for (int i = 0; i < MaxWaitingFollowUps; i++)
        {
            _waitingFollowUpPermits.Wait();
        }
        // Hedged reads: every losing leg still running is already tracked
        // in _hedgedReads (added when started, before any await) — drained
        // here the same way the background replica writes above are,
        // before Teardown() below tears out the connections those legs are
        // still reading from. Each task is removed from the set by this
        // loop itself, not left to its own completion callback, so a leg
        // that finishes concurrently with this drain can't be waited on
        // twice or looked up after it's already gone. A leg's own
        // completion callback may also remove it between the emptiness
        // check and the lookup, so the lookup itself must tolerate an
        // empty set (First() threw here — v0.3.0 .NET SDK).
        //
        // The emptiness check + removal is taken under _hedgedReadsLock
        // (issue #91): _closed was set above, and StartLeg checks _closed
        // under the same lock before registering, so once this observes the
        // set empty while holding the lock no further leg can be added — a
        // racing StartLeg would see _closed and throw. The blocking await
        // happens outside the lock so it never blocks a (doomed) StartLeg.
        while (true)
        {
            Task? leg;
            lock (_hedgedReadsLock)
            {
                leg = _hedgedReads.Keys.FirstOrDefault();
                if (leg is null)
                {
                    break;
                }
                _hedgedReads.TryRemove(leg, out _);
            }
            try
            {
                leg.GetAwaiter().GetResult();
            }
            catch
            {
                // Already the caller's or lastError's concern (whichever
                // read started this leg observed or discarded its outcome
                // already); Close() only needs to wait it out, not surface
                // it again.
            }
        }
        Teardown();
    }

    public void Dispose() => Close();

    /// <summary>As <see cref="Close"/>, run on the thread pool so that waiting for
    /// background replica writes and hedged reads to finish does not block the
    /// caller&#39;s thread or synchronization context.</summary>
    public ValueTask DisposeAsync() => new(Task.Run(Close));

    private void Teardown()
    {
        // D4: Cancel() alone never released the CancellationTokenSource
        // itself — only cancelling the tokens issued from it — so every
        // Close()/failed-connect Teardown() leaked one. Cancel() first
        // (idempotent, and a no-op if Close() already called it above) so
        // a token still in flight observes cancellation before the source
        // beneath it goes away.
        _lifetime.Cancel();
        _lifetime.Dispose();
        lock (_stateLock)
        {
            _single?.Close();
            foreach (Member member in _members.Values) member.Connection?.Close();
            foreach (Connection retiring in _retiring) retiring.Close();
            _retiring.Clear();
        }
    }

    // ── ルーティングと複製 ────────────────────────────────────────

    private void BeforeOperation()
    {
        if (_closed) throw new AlreadyClosedException();
        if (_ring is null || Elapsed(_lastFetch) < NodeListStaleAfter) return;
        if (Volatile.Read(ref _staleRefresh) is not null) return;
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (Interlocked.CompareExchange(ref _staleRefresh, ended, null) is not null) return;
        _ = Task.Run(async () =>
        {
            try
            {
                await MaybeRefreshAsync(force: false).ConfigureAwait(false);
            }
            finally
            {
                Volatile.Write(ref _staleRefresh, null);
                ended.SetResult();
            }
        });
    }

    private Task BeforeTouchAsync(long? ttlSeconds)
    {
        if (ttlSeconds == 0) return BeforeOperationOnFreshListAsync();
        BeforeOperation();
        return Task.CompletedTask;
    }

    private async Task BeforeOperationOnFreshListAsync()
    {
        if (_closed) throw new AlreadyClosedException();
        await MaybeRefreshAsync(force: false).ConfigureAwait(false);
    }

    private IEnumerable<(int Index, string Host, int Port)> AddressesFromLastAnswered()
    {
        int first = Volatile.Read(ref _preferredAddress);
        for (int offset = 0; offset < _addresses.Count && !_closed; offset++)
        {
            int index = (first + offset) % _addresses.Count;
            yield return (index, _addresses[index].Host, _addresses[index].Port);
        }
    }

    /// <summary>
    /// Runs the operation; on a <c>W</c> answer (stale routing) or a
    /// connection-level failure that exhausted the current ranking (e.g.
    /// the key's primary died), forces a node-list refresh and retries the
    /// whole operation once against the fresh ranking. The retry window
    /// for a dead node is therefore bounded by discovery's liveness
    /// timeout. A second failure after a fresh refresh propagates.
    /// </summary>
    private async Task<T> WithClusterRetryAsync<T>(Func<Task<T>> operation)
    {
        try
        {
            return await operation().ConfigureAwait(false);
        }
        // An `En` is final (issue #2230): the node would refuse the same
        // request again after the refresh.
        catch (Exception error) when (error is WrongNodeException
            or ConnectionLostException and not ServerRejectedException)
        {
            if (_ring is null) throw;
            await MaybeRefreshAsync(force: true).ConfigureAwait(false);
            return await operation().ConfigureAwait(false);
        }
    }

    private async Task<T> SettlingClusterRetryAsync<T>(WriteOrder.WriteCall call, Func<Task<T>> operation)
    {
        try
        {
            return await WithClusterRetryAsync(operation).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            SettleFailed(call, error);
            throw;
        }
    }

    private static void SettleFailed(WriteOrder.WriteCall call, Exception error) =>
        call.Settle(call.MayHaveWritten || error is not (NanocachedException or UnsafeToReplayException));

    internal static Func<Connection, Task<T>> RecordingAttempts<T>(
        WriteOrder.WriteCall call, Func<Connection, Task<T>> op) => async connection =>
        {
            try
            {
                return await op(connection).ConfigureAwait(false);
            }
            catch (Exception error) when (MayHaveWritten(error))
            {
                call.MayHaveWritten = true;
                if (call.Primary is { } primary) call.Reached(primary);
                throw;
            }
        };

    private static bool MayHaveWritten(Exception error) => error switch
    {
        ServerRejectedException => false,
        ConnectionLostException lost => !lost.RequestNotSent,
        NanocachedException => false,
        _ => true,
    };

    /// <summary>issue #105: (namespace, key) routes to owners via
    /// <see cref="HashRing.Owners(ReadOnlySpan{byte}, ReadOnlySpan{byte}, int)"/>
    /// — the empty namespace routes identically to the pre-namespace
    /// single-key form.</summary>
    private IReadOnlyList<string> OwnerNames(byte[] namespaceBytes, byte[] key)
    {
        lock (_stateLock)
        {
            return _ring!.Owners(namespaceBytes, key, _replication);
        }
    }

    /// <summary>
    /// Runs <paramref name="op"/> against the slot's connection, retrying
    /// once on a connection-level failure: a socket only learns of a peer
    /// FIN (e.g. the server's 60s idle timeout) on I/O, so lazy
    /// reconnect-on-use means the failed request poisons the connection,
    /// the redial replaces it, and the operation runs again. Safe because
    /// get/set/delete/clear are all idempotent — replaying one after a
    /// redial can never do anything worse than replaying it does anyway.
    ///
    /// <para>issue #225: NOT used for the primary leg of Incr/CAS/
    /// RemoveIfMatches — those are not idempotent (replaying a fully-sent
    /// Incr double-applies it; replaying a fully-sent CAS/conditional-delete
    /// can report an already-successful op as a mismatch). See
    /// <see cref="ApplyReconnectingNotIdempotentAsync{T}"/>.</para>
    /// </summary>
    private async Task<T> ApplyReconnectingAsync<T>(string? slot, Func<Connection, Task<T>> op)
    {
        try
        {
            return await op(await SlotConnectionAsync(slot).ConfigureAwait(false)).ConfigureAwait(false);
        }
        // A request timeout is not the idle-FIN case this retry exists
        // for: the peer accepted the frame and simply never answered
        // within the request deadline, so a redial-and-resend would most
        // likely stall for another full deadline (a replica that stopped
        // reading made a cluster SetAsync take twice the request timeout)
        // and would re-send a write the peer may still apply. The timeout
        // is surfaced as-is instead.
        //
        // An `En` is the node refusing this request itself (a command it
        // does not know, one too large or malformed; issue #2230, as in
        // Go and Rust): the same frame on a fresh connection is refused
        // the same way, so it is surfaced as it is. The requests pipelined
        // behind it fail as not sent (a plain ConnectionLostException)
        // and keep this retry.
        catch (ConnectionLostException error) when (!error.TimedOut && error is not ServerRejectedException)
        {
            return await op(await SlotConnectionAsync(slot).ConfigureAwait(false)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// issue #225 — internal marker exception: wraps a
    /// <see cref="ConnectionLostException"/> that must never be replayed,
    /// not even by <see cref="WithClusterRetryAsync{T}"/>'s own broader
    /// refresh-and-retry. Thrown only by
    /// <see cref="ApplyReconnectingNotIdempotentAsync{T}"/>, specifically so
    /// it passes UNCAUGHT through <see cref="WithClusterRetryAsync{T}"/>'s
    /// <c>catch (... or ConnectionLostException)</c> — that catch would
    /// otherwise retry the whole operation (refresh the ring, call the
    /// delegate again) exactly as blindly as the bug this issue fixes.
    /// Every public entry point whose primary leg can throw this
    /// (<see cref="IncrAsync(byte[], byte[], long)"/>, the private
    /// <c>CasAsync</c>, <see cref="DeleteIfMatchesAsync(byte[], byte[], string)"/>)
    /// unwraps it back to the inner <see cref="ConnectionLostException"/>
    /// before it can ever reach a caller — nothing outside this file ever
    /// sees this type.
    /// </summary>
    private sealed class UnsafeToReplayException : Exception
    {
        private readonly ConnectionLostException _inner;

        internal UnsafeToReplayException(ConnectionLostException inner) : base(inner.Message, inner)
        {
            _inner = inner;
        }

        internal ConnectionLostException Unwrap() => _inner;
    }

    /// <summary>
    /// issue #225 — the non-idempotent counterpart to
    /// <see cref="ApplyReconnectingAsync{T}"/>, used only for the primary
    /// leg of Incr/CAS/RemoveIfMatches (<see cref="IncrPrimaryThenReplicateAsync"/>,
    /// <see cref="CasPrimaryThenReplicateAsync"/>,
    /// <see cref="RemoveIfMatchesPrimaryThenReplicateAsync"/> — never the
    /// replica legs those forward as ordinary Set/Delete, which stay on the
    /// plain idempotent-safe method above). Blindly redialing and resending
    /// on ANY connection-level failure — what
    /// <see cref="ApplyReconnectingAsync{T}"/> does — is unsafe here: if the
    /// primary already applied the operation and only the reply was lost,
    /// replaying it double-applies an Incr, or turns an already-successful
    /// CAS/conditional-delete into a false mismatch.
    ///
    /// <para>Connection distinguishes the two failure shapes via
    /// <see cref="ConnectionLostException.RequestNotSent"/>: true means the
    /// request frame failed to write at all — the idle-FIN case, where the
    /// connection was already dead and the peer never received so much as a
    /// partial frame — so redialing and resending is exactly as safe as it
    /// is for Get/Set/Delete, and this method retries once, just like
    /// <see cref="ApplyReconnectingAsync{T}"/> does. False (the default on
    /// every other <see cref="ConnectionLostException"/> — a lost reply
    /// after a fully-written frame, a request timeout, a stream desync)
    /// means the request may already have reached the peer: this method
    /// does not retry, and wraps the exception in
    /// <see cref="UnsafeToReplayException"/> so
    /// <see cref="WithClusterRetryAsync{T}"/>'s own broader retry can't
    /// replay it either — the caller unwraps it back to the plain
    /// <see cref="ConnectionLostException"/> this SDK's exception contract
    /// promises.</para>
    /// </summary>
    private async Task<T> ApplyReconnectingNotIdempotentAsync<T>(string? slot, Func<Connection, Task<T>> op)
    {
        try
        {
            return await ResendOnceIfNotSentAsync(slot, op).ConfigureAwait(false);
        }
        catch (ConnectionLostException error) when (!error.RequestNotSent)
        {
            throw new UnsafeToReplayException(error);
        }
    }

    private async Task<T> ResendOnceIfNotSentAsync<T>(string? slot, Func<Connection, Task<T>> op)
    {
        try
        {
            return await op(await SlotConnectionAsync(slot).ConfigureAwait(false)).ConfigureAwait(false);
        }
        catch (ConnectionLostException error) when (error.RequestNotSent)
        {
            return await op(await SlotConnectionAsync(slot).ConfigureAwait(false)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// issue #901 — <see cref="ApplyReconnectingNotIdempotentAsync{T}"/>
    /// for a touch whose TTL expires the entry: a resend after the node
    /// applied it would find the key gone. The same
    /// <see cref="ConnectionLostException.RequestNotSent"/> boundary as
    /// Incr/CAS; the one difference is that a failure which is itself
    /// proof that nothing was sent (a redial that failed too) is thrown
    /// plain, so <see cref="WithClusterRetryAsync{T}"/> may still refresh
    /// and route around the dead node, as it always could. Anything that
    /// may have reached the node stays an <see cref="UnsafeToReplayException"/>,
    /// which the caller unwraps.
    /// </summary>
    private async Task<T> ApplyReconnectingUnlessSentAsync<T>(string? slot, Func<Connection, Task<T>> op)
    {
        try
        {
            return await ApplyReconnectingNotIdempotentAsync(slot, op).ConfigureAwait(false);
        }
        catch (UnsafeToReplayException error) when (error.Unwrap().RequestNotSent)
        {
            throw error.Unwrap();
        }
    }

    /// <summary>Asks the key's owners in rank order. A
    /// <see cref="WrongNodeException"/> ends the walk, so that the caller
    /// refreshes the node list; <paramref name="afterRefresh"/> (the retry on
    /// the refreshed list) moves on to the next owner instead: a node
    /// restarted on the address of the owner the list still names answers
    /// <c>W</c> while a replica holds the key.</summary>
    private async Task<(T Value, string? AskedFirst)> ReadAsync<T>(
        byte[] namespaceBytes, byte[] key, Func<Connection, Task<T>> op, bool afterRefresh)
    {
        if (_ring is null)
        {
            return (await ApplyReconnectingAsync(null, op).ConfigureAwait(false), null);
        }

        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        if (_readHedgeAfter is TimeSpan hedgeAfter && names.Count > 1)
        {
            return (await ReadHedgedAsync(op, names, hedgeAfter, afterRefresh).ConfigureAwait(false), names[0]);
        }

        // Owners in rank order; fall through only when an owner gave no
        // answer — a replica hedges against a dead holder, not a miss.
        Exception? lastError = null;
        foreach (string name in names)
        {
            try
            {
                return (await ApplyReconnectingAsync(name, op).ConfigureAwait(false), names[0]);
            }
            catch (WrongNodeException) when (!afterRefresh)
            {
                throw;
            }
            catch (Exception error) when (error is NanocachedException)
            {
                // A Close() racing this read is included here (issue #47
                // item 4, superseding issue #12's fail-fast): keep
                // walking the remaining owners like Rust/Python/TS do.
                // Every later owner throws AlreadyClosedException too, so
                // the caller still surfaces it via lastError — the walk
                // just no longer takes a different path than the other
                // SDKs in the same race.
                if (lastError is not WrongNodeException || error is AlreadyClosedException) lastError = error;
            }
        }
        throw lastError
              ?? new ConnectionLostException("nanocached: no owner is reachable for this key");
    }

    /// <summary>
    /// Hedged reads (<see cref="Options.ReadHedgeAfter"/>): a slow — not
    /// dead — owner otherwise bounds every read that touches it at its
    /// full round trip, since <see cref="ReadAsync{T}"/>'s sequential path
    /// only moves on to the next owner when the current one *fails*. Here
    /// the read starts at the primary, and if no answer has arrived within
    /// <paramref name="hedgeAfter"/> the same read is also sent to the next
    /// owner (and so on, one more owner per interval, until every owner is
    /// in flight); the first answer decides:
    ///
    /// <list type="bullet">
    /// <item>a hit from any owner is final;</item>
    /// <item>a miss is final only from the primary — a replica's miss is
    /// provisional (it may simply lack the copy) and the primary is still
    /// waited for, so hedging never turns a hit into a miss; it is
    /// accepted only once every owner has answered or failed;</item>
    /// <item>a failure (connection-level, or any
    /// <see cref="NanocachedException"/> other than
    /// <see cref="WrongNodeException"/>) hedges onward immediately, with
    /// no wait, even while other legs are still in flight;</item>
    /// <item><see cref="WrongNodeException"/> propagates as in
    /// <see cref="ReadAsync{T}"/>, and with <paramref name="afterRefresh"/>
    /// hedges onward like a failure.</item>
    /// </list>
    ///
    /// The losing legs are never cancelled — cancelling mid-write could
    /// desync a connection (see <see cref="Connection"/>'s own doc
    /// comment) — but are left to finish detached in
    /// <see cref="_hedgedReads"/>, their outcome observed, and drained by
    /// <see cref="Close"/>.
    /// </summary>
    private async Task<T> ReadHedgedAsync<T>(
        Func<Connection, Task<T>> op, IReadOnlyList<string> names, TimeSpan hedgeAfter, bool afterRefresh)
    {
        // The primary is tracked by name: DemoteSilentOwners may move it away
        // from index 0, and only its miss is final.
        string primary = names[0];
        names = DemoteSilentOwners(names);
        var legIndex = new Dictionary<Task<T>, int>();
        // Legs already counted as late, so each is counted once.
        var lateCounted = new HashSet<Task<T>>();

        Task<T> StartLeg(int index)
        {
            // Check _closed and register under _hedgedReadsLock so this
            // can't interleave with Close()'s drain observing the set empty
            // (issue #91): Close() sets _closed before its drain takes this
            // lock, so a leg that finds _closed here must not start — it
            // would dial against connections Teardown() is about to close
            // and never be awaited. A leg that passes the check is in
            // _hedgedReads before the lock is released, so the drain's next
            // locked snapshot sees it.
            lock (_hedgedReadsLock)
            {
                if (_closed) throw new AlreadyClosedException();
                Task<T> task = ApplyReconnectingAsync(names[index], op);
                legIndex[task] = index;
                _hedgedReads[task] = 0;
                task.ContinueWith(
                completed =>
                {
                    // Retrieves the outcome so a losing leg's exception —
                    // this method's own caller only ever inspects the leg
                    // that decided the read — never surfaces as an
                    // unobserved task exception; then leaves _hedgedReads
                    // exactly the way it found this leg once it's done,
                    // whether that happens while this method is still
                    // running (removed explicitly below instead) or long
                    // after it has already returned.
                    _ = completed.Exception;
                    _hedgedReads.TryRemove(task, out _);
                },
                    TaskScheduler.Default);
                return task;
            }
        }

        var pending = new HashSet<Task<T>> { StartLeg(0) };
        int nextIndex = 1;
        Exception? lastError = null;
        bool replicaMissed = false;

        while (pending.Count > 0)
        {
            Task<T> completed;
            // The hedge interval is waited out while there is another owner
            // to start, and once more for a leg not yet counted as late —
            // the last owner started has no owner after it, but its silence
            // counts like any other's. With every owner started and every
            // leg counted, only the legs are waited for.
            bool uncounted = false;
            foreach (Task<T> leg in pending)
            {
                if (!lateCounted.Contains(leg)) { uncounted = true; break; }
            }
            if (nextIndex < names.Count || uncounted)
            {
                using var cts = new CancellationTokenSource();
                Task timer = Task.Delay(hedgeAfter, cts.Token);
                var waitable = new List<Task>(pending) { timer };
                Task winner = await Task.WhenAny(waitable).ConfigureAwait(false);
                if (winner == timer)
                {
                    // Hedge interval elapsed with no answer: every leg still
                    // unanswered is late, which is what marks its owner as
                    // silent; then one more owner, if any.
                    foreach (Task<T> leg in pending)
                    {
                        if (lateCounted.Add(leg)) CountLateLeg(names[legIndex[leg]], leg);
                    }
                    if (nextIndex < names.Count)
                    {
                        pending.Add(StartLeg(nextIndex));
                        nextIndex++;
                    }
                    continue;
                }
                cts.Cancel();
                completed = (Task<T>)winner;
            }
            else
            {
                completed = await Task.WhenAny(pending).ConfigureAwait(false);
            }
            pending.Remove(completed);

            int index = legIndex[completed];
            T value;
            try
            {
                value = await completed.ConfigureAwait(false);
            }
            catch (WrongNodeException) when (!afterRefresh)
            {
                // Remaining legs are already tracked in _hedgedReads (added
                // when started, above); issue #276: past
                // MaxInFlightHedgeLoserLegs concurrently detached legs,
                // leave the rest awaited synchronously here instead before
                // this propagates exactly as ReadAsync's own
                // WrongNodeException does.
                await ResolveHedgeLosersAsync(pending).ConfigureAwait(false);
                throw;
            }
            catch (Exception error) when (error is NanocachedException)
            {
                if (lastError is not WrongNodeException || error is AlreadyClosedException) lastError = error;
                if (nextIndex < names.Count)
                {
                    // A failed leg is replaced by the next owner right
                    // away, even while other legs (a silent primary) are
                    // still in flight, not after waiting out the rest of
                    // the interval.
                    pending.Add(StartLeg(nextIndex));
                    nextIndex++;
                }
                continue;
            }

            if (value is not null || names[index] == primary)
            {
                await ResolveHedgeLosersAsync(pending).ConfigureAwait(false);
                return value;
            }

            // A replica's miss is provisional — it may simply lack the
            // copy — so hedging never turns a hit into a miss: only the
            // primary's own miss is accepted as final.
            replicaMissed = true;
            if (pending.Count == 0 && nextIndex < names.Count)
            {
                pending.Add(StartLeg(nextIndex));
                nextIndex++;
            }
        }

        if (replicaMissed) return default!;
        throw lastError ?? new ConnectionLostException("nanocached: no owner is reachable for this key");
    }

    /// <summary>Moves owners that have stopped answering to the end of
    /// <paramref name="names"/>, keeping the relative order of both groups:
    /// an owner with at least <see cref="HedgeSuspectLateLegs"/> late hedge
    /// legs outstanding is one whose reads are mostly being answered by its
    /// replica anyway, so the replica is asked first. The order is left
    /// alone when no owner or every owner is in that state: with none there
    /// is nothing to demote, and with all of them the primary's position
    /// still decides which answer is final.</summary>
    internal IReadOnlyList<string> DemoteSilentOwners(IReadOnlyList<string> names)
    {
        if (Volatile.Read(ref _lateHedgeTotal) == 0) return names;
        int threshold = HedgeSuspectLateLegs;
        var answering = new List<string>(names.Count);
        var silent = new List<string>();
        lock (_lateHedgeLock)
        {
            foreach (string name in names)
            {
                if (_lateHedgeLegs.TryGetValue(name, out int late) && late >= threshold)
                {
                    silent.Add(name);
                }
                else
                {
                    answering.Add(name);
                }
            }
        }
        if (silent.Count == 0 || answering.Count == 0) return names;
        answering.AddRange(silent);
        return answering;
    }

    /// <summary>Counts <paramref name="leg"/> as late for
    /// <paramref name="name"/> until it completes. The release is a
    /// continuation, so it runs exactly once whether the leg is still
    /// running, finishes right now, or has already finished.</summary>
    private void CountLateLeg(string name, Task leg)
    {
        lock (_lateHedgeLock)
        {
            _lateHedgeLegs[name] = _lateHedgeLegs.GetValueOrDefault(name) + 1;
            _lateHedgeTotal++;
        }
        leg.ContinueWith(
            _ =>
            {
                lock (_lateHedgeLock)
                {
                    int late = _lateHedgeLegs[name];
                    if (late <= 1) _lateHedgeLegs.Remove(name);
                    else _lateHedgeLegs[name] = late - 1;
                    _lateHedgeTotal--;
                }
            },
            TaskScheduler.Default);
    }

    internal int LateHedgeLegsOf(string name)
    {
        lock (_lateHedgeLock) return _lateHedgeLegs.GetValueOrDefault(name);
    }

    internal int LateHedgeLegsTotal => Volatile.Read(ref _lateHedgeTotal);

    /// <summary>Hedge legs left running by reads that have returned and
    /// not yet finished — what <see cref="MaxInFlightHedgeLoserLegs"/>
    /// bounds. For tests.</summary>
    internal int DetachedHedgeLegs => Volatile.Read(ref _detachedHedgeLegs);

    internal void SetLateHedgeLegsForTest(string name, int count)
    {
        lock (_lateHedgeLock)
        {
            _lateHedgeTotal += count - _lateHedgeLegs.GetValueOrDefault(name);
            if (count <= 0) _lateHedgeLegs.Remove(name);
            else _lateHedgeLegs[name] = count;
        }
    }

    /// <summary>issue #276: <paramref name="tasks"/> is this read's own
    /// remaining legs once it has already decided its outcome via a
    /// different leg — normally left running detached in
    /// <see cref="_hedgedReads"/> for <see cref="Close"/> to eventually
    /// drain (they're already registered there, added by
    /// <c>StartLeg</c>, and self-remove via their own continuation), and
    /// counted in <see cref="_detachedHedgeLegs"/> until they finish. But
    /// past <see cref="MaxInFlightHedgeLoserLegs"/> legs already left
    /// running that way — the legs of reads still in flight are not
    /// accumulation and do not count, so a burst of concurrent reads
    /// cannot by itself force every read to wait for its slow loser — the
    /// rest are pulled out of the registry and awaited right here
    /// instead, the same "fall back to synchronous" shape
    /// <see cref="MaxInFlightBackgroundReplicaWrites"/> uses past its own
    /// cap, so a client issuing many concurrent hedged reads against a
    /// slow owner can't accumulate unbounded background legs. Outcomes
    /// are ignored either way: a loser's result was never going to be
    /// used.</summary>
    private async Task ResolveHedgeLosersAsync<T>(HashSet<Task<T>> tasks)
    {
        if (tasks.Count == 0) return;
        if (Volatile.Read(ref _detachedHedgeLegs) < MaxInFlightHedgeLoserLegs)
        {
            foreach (Task<T> task in tasks)
            {
                if (task.IsCompleted) continue;
                Interlocked.Increment(ref _detachedHedgeLegs);
                // Runs exactly once, right away if the leg finished between
                // the check and here.
                _ = task.ContinueWith(
                    _ => Interlocked.Decrement(ref _detachedHedgeLegs),
                    TaskScheduler.Default);
            }
            return;
        }
        foreach (Task<T> task in tasks)
        {
            _hedgedReads.TryRemove(task, out _);
        }
        await Task.WhenAll(tasks.Select(async task =>
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch
            {
                // Ignored — see doc comment above.
            }
        })).ConfigureAwait(false);
    }

    /// <summary>Issue #1203: with <c>FireAndForgetReplicas</c>, a replica
    /// leg of <see cref="WriteAsync{T}"/> runs after the call has returned
    /// and reads the arrays its operation captured. A byte[] caller that
    /// reuses or overwrites its buffers by then would make the replica
    /// store (or delete, or touch) a different key or value, so the arrays
    /// are copied once, at call time, before the first await. Without
    /// fire-and-forget every leg is awaited inside the call, and nothing is
    /// copied.</summary>
    private byte[] OwnedForBackgroundLegs(byte[] array) =>
        _fireAndForgetReplicas ? (byte[])array.Clone() : array;

    internal int TrackedWriteKeys => _writes.TrackedKeys;

    internal WriteOrder.WriteCall BeginWrite(byte[] namespaceBytes, byte[][] keys, bool writes) =>
        _fireAndForgetReplicas ? _writes.Begin(namespaceBytes, keys, writes) : new WriteOrder.WriteCall();

    private WriteOrder.WriteCall BeginClear(byte[]? namespaceBytes) =>
        _fireAndForgetReplicas ? _writes.BeginClear(namespaceBytes) : new WriteOrder.WriteCall();

    internal delegate Task ReplicaSend(Connection connection, Func<bool>? admit);

    internal BackgroundSlot? TryTakeBackgroundSlot() =>
        _fireAndForgetReplicas && _backgroundReplicaPermits.Wait(0)
            ? new BackgroundSlot(_backgroundReplicaPermits, _waitingFollowUpPermits)
            : null;

    internal sealed class BackgroundSlot
    {
        private readonly SemaphoreSlim _waiting;
        private SemaphoreSlim _held;

        public BackgroundSlot(SemaphoreSlim running, SemaphoreSlim waiting)
        {
            _held = running;
            _waiting = waiting;
        }

        public bool Park()
        {
            lock (this)
            {
                if (_held == _waiting) return true;
                if (!_waiting.Wait(0)) return false;
                _held.Release();
                _held = _waiting;
                return true;
            }
        }

        public void Free()
        {
            lock (this) _held.Release();
        }
    }

    /// <summary><paramref name="replicaOp"/> (issue #825) — when non-null —
    /// is sent to every non-primary owner, fire-and-forget legs included,
    /// instead of <paramref name="op"/>: only the primary's answer decides
    /// the result, so a get-and-touch asks just the primary for the value
    /// and sends the others the plain touch.</summary>
    private async Task<T> WriteAsync<T>(
        WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key,
        Func<Connection, Func<bool>?, Task<T>> op,
        ReplicaSend? replicaOp = null, bool replaySafe = true, bool primaryFirst = false)
    {
        // issue #901: with replaySafe false (a touch whose TTL expires the
        // entry) the primary leg is resent only when its request provably
        // never reached the wire; the replica legs keep the plain retry.
        //
        // issue #934: with primaryFirst (the same ttl == 0 touch, and a
        // delete) the replica legs are not sent alongside the primary but
        // only after it has answered, to the owners of the ring in force
        // then. A primary that cannot be reached, or answers W, is
        // rerouted by WithClusterRetryAsync with no replica touched — a
        // concurrent replica leg would already have expired or deleted the
        // copy the reroute needs (and, for get-and-touch, consumed the
        // value), so the reroute would answer a miss. These replica legs
        // run after the primary answered, outside the pipelined-order
        // guarantee, the same class as the retry paths.
        Func<Connection, Task<T>> primaryOp = RecordingAttempts(
            call, connection => op(connection, call.Primary is { } primary ? call.LegTo(primary) : null));

        if (_ring is null)
        {
            return replaySafe
                ? await ApplyReconnectingAsync(null, primaryOp).ConfigureAwait(false)
                : await ApplyReconnectingUnlessSentAsync(null, primaryOp).ConfigureAwait(false);
        }

        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        if (names.Count == 0)
        {
            throw new ConnectionLostException("nanocached: no owner is reachable for this key");
        }

        // What every non-primary owner is sent; a follow-up (issue #2308)
        // sends the same to an owner the refreshed list adds.
        ReplicaSend replicaSend = replicaOp ?? ((connection, admit) => op(connection, admit));

        // The owners are added as their legs launch (issue #2308).
        var fan = new ReplicaFanout(call, new[] { names[0] });
        call.Primary = names[0];

        // Fan out to the replicas concurrently with the primary write. The
        // primary's outcome decides; replica failures are swallowed by
        // design (client-side replication) — a dead or disagreeing replica leaves the key
        // under-replicated until the next node-list refresh, never fails
        // the write. Now counted via Stats().ReplicaWriteFailures. A
        // replica's W gets a follow-up instead (issue #2308).
        Task ReplicaWriteAsync(string name, BackgroundSlot? slot) =>
            ReplicaLegAsync(name, replicaSend, fan, slot, namespaceBytes, key);

        List<Task> StartReplicaWrites(IEnumerable<string> replicaNames)
        {
            var started = new List<Task>();
            List<string> launching = replicaNames.ToList();
            fan.AddSent(launching);
            foreach (string name in launching)
            {
                // Fire-and-forget replica writes: with FireAndForgetReplicas, up to
                // MaxInFlightBackgroundReplicaWrites legs run in the
                // background instead of being waited for below — past that
                // cap, further legs fall back to the synchronous path exactly
                // as with the option off.
                if (TryTakeBackgroundSlot() is { } slot)
                {
                    call.Retain();
                    Task background = Task.Run(() => ReplicaWriteAsync(name, slot));
                    _ = background.ContinueWith(
                        completed =>
                        {
                            // D3: ReplicaWriteAsync's own try/catch already
                            // swallows and counts every expected failure — this
                            // observes whatever escaped it (a real bug) instead
                            // of letting it vanish as an unobserved task
                            // exception, and counts it in BackgroundWriteBugs,
                            // not as a failed replica write (issue #2194).
                            if (completed.Exception is not null)
                            {
                                Interlocked.Increment(ref _backgroundWriteBugs);
                            }
                            call.Release();
                            slot.Free();
                        },
                        TaskScheduler.Default);
                    continue;
                }

                started.Add(ReplicaWriteAsync(name, slot: null));
            }
            return started;
        }

        if (primaryFirst)
        {
            // Throws (no replica touched) on W or a failure the primary's
            // retry policy does not resend: the caller's reroute / failure
            // rules apply.
            T answer;
            try
            {
                answer = replaySafe
                    ? await ApplyReconnectingAsync(names[0], primaryOp).ConfigureAwait(false)
                    : await ApplyReconnectingUnlessSentAsync(names[0], primaryOp).ConfigureAwait(false);
            }
            catch
            {
                fan.Settle(false);
                throw;
            }
            call.Settle(wrote: true);
            fan.Settle(true);

            // The primary answered: send the other owners theirs, on the
            // ring in force now. The node that answered is not sent the
            // request again.
            IEnumerable<string> others = OwnerNames(namespaceBytes, key).Where(name => name != names[0]);
            foreach (Task replicaWrite in StartReplicaWrites(others))
            {
                try
                {
                    await replicaWrite.ConfigureAwait(false);
                }
                catch (Exception outcome)
                {
                    // The primary already answered, so a replica-leg bug
                    // is only logged, as for a successful primary below.
                    Console.Error.WriteLine(
                        $"nanocached: a replica write raised an unexpected error: {outcome}");
                }
            }
            await FinishReplicaWritesAsync(fan, namespaceBytes, key, replicaSend).ConfigureAwait(false);
            return answer;
        }

        // The fan-out is settled on every way out (issue #2308): a detached
        // leg that a replica refused waits for it.
        List<Task> replicaWrites;
        try
        {
            replicaWrites = StartReplicaWrites(names.Skip(1));
        }
        catch
        {
            fan.Settle(false);
            throw;
        }

        // Run the primary and capture its outcome instead of just
        // `await`-ing it — a `finally { await Task.WhenAll(replicaWrites); }`
        // here would let an uncaught exception from a replica leg (a
        // genuine programming bug; every *expected* failure is already
        // caught inside ReplicaWriteAsync above) REPLACE the try block's
        // outcome: a successful primary write would come back as an
        // exception, or the primary's own real error would be silently
        // discarded in favor of the replica bug. Mirrors the TypeScript
        // SDK's writeToOwners (client.ts, ~767-789).
        T result = default!;
        Exception? primaryError = null;
        try
        {
            result = replaySafe
                ? await ApplyReconnectingAsync(names[0], primaryOp).ConfigureAwait(false)
                : await ApplyReconnectingUnlessSentAsync(names[0], primaryOp).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            primaryError = error;
        }
        if (primaryError is null) call.Settle(wrote: true);
        fan.Settle(primaryError is null);

        // Always drain every replica leg — for Close()'s tracking (issue
        // #12/#14) and so a genuine replica-leg bug doesn't linger
        // unobserved — but never let one override an already-successful
        // primary write: the write happened, so throwing here despite
        // that would misreport a completed write as failed. A replica bug
        // is only ever surfaced by throwing when the primary itself also
        // failed; only the first such bug is surfaced this way, same as
        // TypeScript — any further ones are just logged, same as a
        // successful primary's replica bugs always are.
        Exception? replicaBug = null;
        foreach (Task replicaWrite in replicaWrites)
        {
            try
            {
                await replicaWrite.ConfigureAwait(false);
            }
            catch (Exception outcome)
            {
                if (primaryError is not null && replicaBug is null)
                {
                    replicaBug = outcome;
                }
                else
                {
                    Console.Error.WriteLine(
                        $"nanocached: a replica write raised an unexpected error: {outcome}");
                }
            }
        }

        if (primaryError is not null)
        {
            // ExceptionDispatchInfo preserves the original stack trace —
            // without it, re-throwing an exception caught earlier and held
            // across the awaits above would show this rethrow as the
            // exception's origin instead of where it actually happened.
            ExceptionDispatchInfo.Capture(replicaBug ?? primaryError).Throw();
        }
        await FinishReplicaWritesAsync(fan, namespaceBytes, key, replicaSend).ConfigureAwait(false);
        return result;
    }

    /// <summary>One replica leg of a single-key write: sends
    /// <paramref name="send"/> to <paramref name="name"/>. A failure is
    /// swallowed by design (client-side replication) and counted via
    /// Stats().ReplicaWriteFailures, narrowed to the connection layer's own
    /// failure types so a programming bug is not treated like a dead
    /// replica; OperationCanceledException is deliberately not caught. A
    /// <c>W</c> also gets <see cref="FollowUpRefusedLegAsync"/> (issue
    /// #2308), and so does a connection failure on a member the list no
    /// longer names (issue #2332, <see cref="LeftTheListAsync"/>).</summary>
    private async Task ReplicaLegAsync(
        string name, ReplicaSend send, ReplicaFanout fan, BackgroundSlot? slot, byte[] namespaceBytes,
        byte[] key)
    {
        bool refused = false;
        try
        {
            await ApplyReconnectingAsync<object?>(name, async connection =>
            {
                await send(connection, fan.Call.LegTo(name)).ConfigureAwait(false);
                return null;
            }).ConfigureAwait(false);
        }
        catch (NotAdmittedException)
        {
            return;
        }
        catch (Exception error) when (error is NanocachedException or IOException
            or System.Net.Sockets.SocketException or ObjectDisposedException)
        {
            Interlocked.Increment(ref _replicaWriteFailures);
            refused = error is WrongNodeException
                || await LeftTheListAsync(name, error).ConfigureAwait(false);
        }
        if (refused) await FollowUpRefusedLegAsync(fan, slot, namespaceBytes, key, send).ConfigureAwait(false);
    }

    /// <summary>A replica leg of <paramref name="fan"/> answered <c>W</c>
    /// (issue #2308), or failed on a member the list has since dropped
    /// (issue #2332). An awaited leg only records it, for
    /// <see cref="FinishReplicaWritesAsync"/> once the primary has answered;
    /// a detached one waits for the primary here and follows up itself,
    /// unless the primary failed. The key and namespace are the call's own
    /// copies when legs can be detached (see
    /// <see cref="OwnedForBackgroundLegs"/>).</summary>
    private async Task FollowUpRefusedLegAsync(
        ReplicaFanout fan, BackgroundSlot? slot, byte[] namespaceBytes, byte[] key, ReplicaSend send)
    {
        if (slot is null)
        {
            fan.Refused = true;
            return;
        }
        if (await SettledUnlessClosedAsync(fan.PrimaryOk).ConfigureAwait(false) && fan.PrimarySucceeded)
        {
            await SendToAddedOwnersAsync(namespaceBytes, key, fan, send, slot).ConfigureAwait(false);
        }
    }

    /// <summary>Issue #2308's follow-up to the awaited replica legs of
    /// <paramref name="fan"/>, once the primary has answered: if one of them
    /// answered <c>W</c> and the primary succeeded, the write goes to the
    /// owners the refreshed list adds. Not run when the primary failed: the
    /// retry over the refreshed list reaches those owners itself, and
    /// following up as well would send them the write twice, the second copy
    /// possibly over a newer concurrent write.</summary>
    private Task FinishReplicaWritesAsync(
        ReplicaFanout fan, byte[] namespaceBytes, byte[] key, ReplicaSend send) =>
        fan.Refused && fan.PrimarySucceeded
            ? SendToAddedOwnersAsync(namespaceBytes, key, fan, send, slot: null)
            : Task.CompletedTask;

    /// <summary>Issue #2342: what a detached replica follow-up waits on
    /// before it sends (its primary's answer, or a batch's passes), cut short
    /// by <see cref="Close"/>. Close() drains the detached legs before it
    /// closes any connection, and closing them is what would fail a primary
    /// that has not answered, so a leg left waiting would hold Close() for
    /// the primary's whole request timeout. Returns whether to go on: only if
    /// <paramref name="settled"/> completed and Close() has not started (a
    /// closing client does not refresh, so the follow-up would send nothing
    /// anyway).</summary>
    private async Task<bool> SettledUnlessClosedAsync(Task settled)
    {
        if (!settled.IsCompleted && !_closed)
        {
            await Task.WhenAny(settled, _closing.Task).ConfigureAwait(false);
        }
        return settled.IsCompletedSuccessfully && !_closed;
    }

    /// <summary>Issue #2332: whether a replica leg to <paramref name="name"/>
    /// that failed with <paramref name="error"/> is followed up like one
    /// answered <c>W</c>. A refresh that drops a member fails the legs in
    /// flight on its connection that may be resent (and their redial finds
    /// the member gone); the member had left, so it would have answered
    /// <c>W</c>. Only a connection-level failure counts, not a node's
    /// <c>En</c> or other answer, and only once the list no longer names the
    /// member: a leg to a member still listed (a dead node discovery has not
    /// dropped yet) is left short, as before. Read under
    /// <see cref="_stateLock"/>: the refresh fails those legs and removes
    /// the departed member in one hold of that lock, so a leg it failed
    /// cannot see the member still listed here.</summary>
    private async Task<bool> LeftTheListAsync(string name, Exception error)
    {
        if (error is not (ConnectionLostException and not ServerRejectedException
            or IOException or System.Net.Sockets.SocketException or ObjectDisposedException))
        {
            return false;
        }
        if (Volatile.Read(ref _staleRefresh) is { } refresh)
        {
            await Task.WhenAny(refresh.Task, _closing.Task).ConfigureAwait(false);
        }
        lock (_stateLock) return !_members.ContainsKey(name);
    }

    /// <summary>Issue #2308: a replica leg answered <c>W</c>: the node no
    /// longer owns the key by its own view, so the list the call routed by
    /// is stale and an owner the current list has may never have been sent
    /// the write. Refreshes once (forced, with the usual single flight and
    /// minimum interval) and sends <paramref name="send"/> to every owner of
    /// the refreshed list <paramref name="fan"/> has not sent it to,
    /// claiming each. One round: a follow-up leg that fails, <c>W</c>
    /// included, only counts in ReplicaWriteFailures. Nothing is sent once a
    /// later call has written the key (issue #2516): with
    /// <c>FireAndForgetReplicas</c> an added owner may already have
    /// acknowledged that newer write, which this one would overwrite. The
    /// follow-up of a detached leg waits for a later call that has not been
    /// answered yet (one a call awaits does not, and counts as failed), and
    /// is checked again as its frame is written
    /// (<see cref="Connection"/>'s <c>SendOnceAsync</c>): a write that starts
    /// after that goes out behind it on the same connection. Never throws: an
    /// unexpected error is logged, like a replica leg's.</summary>
    internal async Task SendToAddedOwnersAsync(
        byte[] namespaceBytes, byte[] key, ReplicaFanout fan, ReplicaSend send, BackgroundSlot? slot)
    {
        try
        {
            await MaybeRefreshAsync(force: true).ConfigureAwait(false);
            List<string> added = OwnerNames(namespaceBytes, key).Where(fan.Claim).ToList();
            List<Task> legs = added.Select(name => FollowUpAsync(
                fan.Call, slot, name, namespaceBytes, new[] { key }, async (only, admit) =>
                {
                    try
                    {
                        await ApplyReconnectingAsync<object?>(name, async connection =>
                        {
                            await send(connection, admit).ConfigureAwait(false);
                            return null;
                        }).ConfigureAwait(false);
                    }
                    catch (NotAdmittedException)
                    {
                        return only;
                    }
                    catch (Exception error) when (error is NanocachedException or IOException
                        or System.Net.Sockets.SocketException or ObjectDisposedException)
                    {
                        Interlocked.Increment(ref _replicaWriteFailures);
                    }
                    return new List<int>();
                })).ToList();
            await AwaitFollowUpLegsAsync(legs).ConfigureAwait(false);
        }
        catch (Exception bug)
        {
            ReportFollowUpBug(bug);
        }
    }

    private async Task FollowUpAsync(
        WriteOrder.WriteCall call, BackgroundSlot? slot, string node, byte[] namespaceBytes, byte[][] keys,
        Func<List<int>, Func<bool>?, Task<List<int>>> send)
    {
        List<int> remaining = Enumerable.Range(0, keys.Length).ToList();
        if (!call.IsTracked)
        {
            await send(remaining, null).ConfigureAwait(false);
            return;
        }
        using var finished = new CancellationTokenSource();
        Task giveUp = Task.Delay(Connection.RequestTimeout, finished.Token);
        try
        {
            while (true)
            {
                (List<int> ready, remaining, Task wait) = call.SortFollowUp(namespaceBytes, keys, remaining);
                if (ready.Count > 0)
                {
                    byte[][] readyKeys = ready.Select(i => keys[i]).ToArray();
                    remaining.AddRange(
                        await send(ready, () => call.Admits(node, namespaceBytes, readyKeys)).ConfigureAwait(false));
                }
                if (remaining.Count == 0) return;
                if (ready.Count == 0 && slot?.Park() != true)
                {
                    Interlocked.Add(ref _replicaWriteFailures, remaining.Count);
                    return;
                }
                if (ready.Count == 0) await Task.WhenAny(wait, giveUp, _closing.Task).ConfigureAwait(false);
                if (_closed) return;
                if (giveUp.IsCompleted)
                {
                    Interlocked.Add(ref _replicaWriteFailures, remaining.Count);
                    return;
                }
            }
        }
        finally
        {
            finished.Cancel();
        }
    }

    /// <summary>Waits for every leg of a follow-up (issue #2308); a bug on
    /// one is logged, never thrown.</summary>
    private static async Task AwaitFollowUpLegsAsync(List<Task> legs)
    {
        foreach (Task leg in legs)
        {
            try
            {
                await leg.ConfigureAwait(false);
            }
            catch (Exception bug)
            {
                ReportFollowUpBug(bug);
            }
        }
    }

    /// <summary>A follow-up to a refused replica write (issue #2308) never
    /// fails the call: an unexpected error in one is logged, like a replica
    /// leg's.</summary>
    private static void ReportFollowUpBug(Exception bug) =>
        Console.Error.WriteLine($"nanocached: a replica write raised an unexpected error: {bug}");

    /// <summary>Sends <paramref name="send"/> to every owner of the key but
    /// the node the call last took for the primary (by name: a refresh may
    /// have dropped it and promoted another owner), concurrently and awaited (even with
    /// <c>FireAndForgetReplicas</c>), counting a failure in
    /// ReplicaWriteFailures: the other-owners write a delete's (issue
    /// #2007) or an expiring touch's (issue #2056) caller needs before its
    /// error is thrown. The primary failed, but the write goes to these
    /// owners whatever it answered, so a refusal is followed up regardless
    /// (issue #2308).</summary>
    private async Task ApplyOnOtherOwnersAsync(
        WriteOrder.WriteCall call, byte[] namespaceBytes, byte[] key, ReplicaSend send)
    {
        IReadOnlyList<string> names = OwnerNames(namespaceBytes, key);
        var fan = new ReplicaFanout(call, call.Primary is null ? names : names.Append(call.Primary), primaryOk: true);
        await Task.WhenAll(names.Where(name => name != call.Primary).Select(
            name => ReplicaLegAsync(name, send, fan, slot: null, namespaceBytes, key)))
            .ConfigureAwait(false);
        await FinishReplicaWritesAsync(fan, namespaceBytes, key, send).ConfigureAwait(false);
    }

    /// <summary><see cref="SendToAddedOwnersAsync"/> for the positions of a
    /// batched set a replica refused: one forced refresh for all of them,
    /// then each key to the owners of the refreshed list not yet sent it,
    /// grouped per added owner into <c>o</c> frames (chunked as usual),
    /// since a displaced replica refuses its whole share of a batch. Every
    /// key an owner does not store counts in ReplicaWriteFailures. A key a
    /// later call has written since is left out, as in
    /// <see cref="SendToAddedOwnersAsync"/>. Never throws.</summary>
    private async Task SendSetKeysToAddedOwnersAsync(
        byte[] namespaceBytes, List<int> refused, byte[][] keyBytes, byte[][] valueBytes,
        long ttlSeconds, BatchFollowUp batch, BackgroundSlot? slot)
    {
        if (refused.Count == 0) return;
        try
        {
            await MaybeRefreshAsync(force: true).ConfigureAwait(false);
            Dictionary<string, List<int>> byOwner = ClaimAddedOwners(namespaceBytes, refused, keyBytes, batch);
            List<Task> legs = byOwner.Select(group => FollowUpAsync(
                batch.Call, slot, group.Key, namespaceBytes, group.Value.Select(idx => keyBytes[idx]).ToArray(),
                async (positions, admit) =>
                {
                    byte[][] groupKeys = positions.Select(position => keyBytes[group.Value[position]]).ToArray();
                    byte[][] groupValues = positions.Select(position => valueBytes[group.Value[position]]).ToArray();
                    IReadOnlyList<Connection.MultiEntry> entries;
                    Exception? failure = null;
                    try
                    {
                        entries = await MultiSetChunkedAsync(
                            group.Key, namespaceBytes, groupKeys, groupValues, ttlSeconds,
                            WriteOrder.BatchAdmission.ForFollowUp(admit)).ConfigureAwait(false);
                    }
                    catch (ChunkedBatchInterruptedException partial)
                    {
                        entries = partial.CompletedEntries;
                        failure = partial.InnerException;
                    }
                    catch (Exception error) when (error is NanocachedException or IOException
                        or System.Net.Sockets.SocketException or ObjectDisposedException)
                    {
                        entries = Array.Empty<Connection.MultiEntry>();
                        failure = error;
                    }
                    var notAdmitted = new List<int>();
                    for (int i = 0; i < positions.Count; i++)
                    {
                        if (i < entries.Count && entries[i].Ok) continue;
                        if (i >= entries.Count && failure is NotAdmittedException) notAdmitted.Add(positions[i]);
                        else Interlocked.Increment(ref _replicaWriteFailures);
                    }
                    return notAdmitted;
                })).ToList();
            await AwaitFollowUpLegsAsync(legs).ConfigureAwait(false);
        }
        catch (Exception bug)
        {
            ReportFollowUpBug(bug);
        }
    }

    /// <summary><see cref="SendSetKeysToAddedOwnersAsync"/> for a batched
    /// touch: <c>y</c> frames, in the plain form, per added owner. Never
    /// throws.</summary>
    private async Task SendTouchKeysToAddedOwnersAsync(
        byte[] namespaceBytes, List<int> refused, byte[][] keyBytes, long? ttlSeconds,
        BatchFollowUp batch, BackgroundSlot? slot)
    {
        if (refused.Count == 0) return;
        try
        {
            await MaybeRefreshAsync(force: true).ConfigureAwait(false);
            Dictionary<string, List<int>> byOwner = ClaimAddedOwners(namespaceBytes, refused, keyBytes, batch);
            List<Task> legs = byOwner.Select(group => FollowUpAsync(
                batch.Call, slot, group.Key, namespaceBytes, group.Value.Select(idx => keyBytes[idx]).ToArray(),
                async (positions, admit) =>
                {
                    byte[][] groupKeys = positions.Select(position => keyBytes[group.Value[position]]).ToArray();
                    IReadOnlyList<Connection.MultiEntry> entries;
                    Exception? failure = null;
                    try
                    {
                        entries = await MultiTouchChunkedAsync(
                            group.Key, namespaceBytes, groupKeys, ttlSeconds, false,
                            WriteOrder.BatchAdmission.ForFollowUp(admit)).ConfigureAwait(false);
                    }
                    catch (ChunkedBatchInterruptedException partial)
                    {
                        entries = partial.CompletedEntries;
                        failure = partial.InnerException;
                    }
                    catch (Exception error) when (error is NanocachedException or IOException
                        or System.Net.Sockets.SocketException or ObjectDisposedException)
                    {
                        entries = Array.Empty<Connection.MultiEntry>();
                        failure = error;
                    }
                    var notAdmitted = new List<int>();
                    for (int i = 0; i < positions.Count; i++)
                    {
                        if (i < entries.Count && !entries[i].WrongNode) continue;
                        if (i >= entries.Count && failure is NotAdmittedException) notAdmitted.Add(positions[i]);
                        else Interlocked.Increment(ref _replicaWriteFailures);
                    }
                    return notAdmitted;
                })).ToList();
            await AwaitFollowUpLegsAsync(legs).ConfigureAwait(false);
        }
        catch (Exception bug)
        {
            ReportFollowUpBug(bug);
        }
    }

    /// <summary>The batch follow-up's claim (issue #2308), made after its
    /// refresh: maps each added owner of the refreshed list to
    /// the positions of <paramref name="refused"/> it gets, claiming each in
    /// <paramref name="batch"/> so that no other follow-up of the call sends
    /// it again.</summary>
    private Dictionary<string, List<int>> ClaimAddedOwners(
        byte[] namespaceBytes, IEnumerable<int> refused, byte[][] keyBytes, BatchFollowUp batch)
    {
        var byOwner = new Dictionary<string, List<int>>();
        foreach (int idx in refused.OrderBy(idx => idx))
        {
            foreach (string owner in OwnerNames(namespaceBytes, keyBytes[idx]))
            {
                if (!batch.Claim(idx, owner)) continue;
                if (!byOwner.TryGetValue(owner, out List<int>? group))
                {
                    group = new List<int>();
                    byOwner[owner] = group;
                }
                group.Add(idx);
            }
        }
        return byOwner;
    }

    // ── 遅延再接続 ────────────────────────────────────────────────

    private async Task<Connection> SlotConnectionAsync(string? slot)
    {
        (string slotKey, _, Connection? current) = SnapshotSlot(slot);
        // current is null for a member that bootstrapped without a
        // connection (issue #67) — treated exactly like an already-closed
        // one below: it just goes straight to dialing.
        if (current is not null && !current.IsClosed) return current;

        // Concurrent requests finding the same dead connection share one
        // dial: the first caller redials, the rest wait then reuse.
        SemaphoreSlim gate;
        lock (_stateLock)
        {
            if (!_redialGates.TryGetValue(slotKey, out gate!))
            {
                gate = new SemaphoreSlim(1, 1);
                _redialGates[slotKey] = gate;
            }
        }

        await gate.WaitAsync().ConfigureAwait(false);
        try
        {
            string address;
            (_, address, current) = SnapshotSlot(slot);
            if (current is not null && !current.IsClosed) return current;

            // Issue #1244: a request Close() poisoned in flight comes here
            // to redial; the closed checks after the dial would only drop
            // the new connection, after it had already been dialed and
            // identified against the node. Checked here, past the gate,
            // because the wait for the gate may have spanned a Close().
            if (_closed) throw new AlreadyClosedException();

            // SDK proxy mode (issue #122): the single connection's redial
            // gets an extra fallback a cluster member's never needs — see
            // DialProxyWithFailoverAsync's doc comment.
            Connection fresh = slot is null && _viaProxy
                ? await DialProxyWithFailoverAsync(address).ConfigureAwait(false)
                : await DialWithCooldownAsync(address).ConfigureAwait(false);
            return InstallRedialedConnection(slot, fresh);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>Installs <paramref name="fresh"/> — a connection this
    /// slot's redial just finished dialing — into <c>_single</c> or the
    /// named member, or discards it. Split out of
    /// <see cref="SlotConnectionAsync(string?)"/> so its guarded logic is
    /// independently testable (issue #330's regression test drives this
    /// directly, since forcing the underlying race deterministically from
    /// outside proved impractical — see that test's comment).</summary>
    private Connection InstallRedialedConnection(string? slot, Connection fresh)
    {
        lock (_stateLock)
        {
            if (_closed)
            {
                // Close() ran while we were reconnecting (issue #330):
                // mirrors RefreshNodeListAsync's/OpenNodeConnectionAsync's
                // same check — installing this connection now would leak
                // it and its read-loop task past Close() having already
                // returned.
                fresh.Close();
                throw new AlreadyClosedException();
            }
            if (slot is null)
            {
                _single = fresh;
            }
            else if (_members.TryGetValue(slot, out Member? member))
            {
                if (member.Connection is { IsClosed: false } installed)
                {
                    fresh.Close();
                    return installed;
                }
                member.Connection = fresh;
            }
            else
            {
                fresh.Close();
                // Not sent: the request was never written, it only found
                // its member gone (a refresh removed it while the redial
                // ran). Marked so the non-idempotent paths refresh and
                // reroute instead of reporting an outcome-unknown loss.
                throw new ConnectionLostException(
                    $"nanocached: {slot} left the cluster while reconnecting", requestNotSent: true);
            }
        }
        return fresh;
    }

    /// <summary>Redials <paramref name="address"/>, honoring the
    /// per-address reconnect cooldown (see <see cref="_reconnectCooldowns"/>):
    /// an address whose dial just failed stays "down" for
    /// <see cref="_reconnectCooldown"/>, so a burst of calls routed to it —
    /// or one call every keep-alive tick — fails immediately with the same
    /// error the dial itself produced, instead of each paying another full
    /// connect timeout in turn. Callers must hold the slot's redial
    /// gate.</summary>
    private async Task<Connection> DialWithCooldownAsync(string address)
    {
        if (_reconnectCooldowns.TryGetValue(address, out var cooldown) && MonotonicNow() < cooldown.Until)
        {
            throw cooldown.Error;
        }

        try
        {
            Connection connection = await OpenNodeConnectionAsync(address).ConfigureAwait(false);
            _reconnectCooldowns.TryRemove(address, out _);
            return connection;
        }
        catch (NanocachedException error)
        {
            ArmReconnectCooldown(address, error);
            throw;
        }
    }

    /// <summary>Arms the per-address reconnect cooldown (see
    /// <see cref="_reconnectCooldowns"/>) after a dial to
    /// <paramref name="address"/> failed with <paramref name="error"/> — used
    /// both by a lazy redial's own failed dial (<see cref="DialWithCooldownAsync"/>)
    /// and by <see cref="OpenClusterAsync"/> installing an unreachable
    /// member at bootstrap (issue #67), so a request that reaches it right
    /// after connect fails immediately with this same cached error instead
    /// of paying its own dial. A no-op when
    /// <see cref="Options.DisableReconnectCooldown"/> was set
    /// (<see cref="_reconnectCooldown"/> is <c>null</c>) — every request
    /// then pays its own full dial attempt instead of reusing a cached
    /// failure.</summary>
    private void ArmReconnectCooldown(string address, Exception error)
    {
        if (_reconnectCooldown is TimeSpan resolvedCooldown)
        {
            long now = MonotonicNow();
            // Issue #486: drop every entry whose window has already passed
            // while we're here — an expired entry is inert
            // (DialWithCooldownAsync checks the deadline on every read) and
            // would otherwise only go away on a successful redial of that
            // exact address or a node-list refresh, neither of which proxy
            // mode ever does. Keeps the map bounded by the addresses that
            // failed within the last cooldown, whichever code path dials.
            foreach (var pair in _reconnectCooldowns)
            {
                if (pair.Key != address && now >= pair.Value.Until)
                {
                    _reconnectCooldowns.TryRemove(pair.Key, out _);
                }
            }
            _reconnectCooldowns[address] = (Plus(now, resolvedCooldown), error);
        }
    }

    /// <summary>SDK proxy mode (issue #122) reconnect: first retries
    /// <paramref name="address"/> — the currently connected proxy, which
    /// may simply have restarted — through the ordinary
    /// <see cref="DialWithCooldownAsync"/> (same per-address cooldown as
    /// every other redial). Only when that also fails does this re-fetch
    /// the proxy roster from discovery (<see cref="FetchProxyListAsync"/>)
    /// and fail over to another proxy chosen at random
    /// (<see cref="ConnectToAnyProxyAsync"/> — the same dial-and-pick
    /// <see cref="OpenProxyAsync"/>'s initial connect uses, not a second
    /// mechanism). On success, <see cref="_singleAddress"/> is updated to
    /// the winner so the *next* redial retries the new proxy first, same
    /// as this one did. An empty roster is reported with a message naming
    /// the situation, same wording as <see cref="ConnectAsync(Options, CancellationToken)"/>'s
    /// own empty-roster error; every proxy in a non-empty roster being
    /// unreachable surfaces as the last dial error, same as any other
    /// connect failure.</summary>
    private async Task<Connection> DialProxyWithFailoverAsync(string address)
    {
        // Issue #2168: while the pinned proxy is in its cooldown, fail with
        // the stored error without contacting discovery, as the Python and
        // Go SDKs do. A failed failover re-arms the cooldown below, so the
        // roster is fetched (and the candidates dialed) at most once per
        // cooldown period during a proxy-tier outage, instead of once or
        // twice per request.
        if (_reconnectCooldowns.TryGetValue(address, out var cooldown) && MonotonicNow() < cooldown.Until)
        {
            throw cooldown.Error;
        }

        try
        {
            return await DialWithCooldownAsync(address).ConfigureAwait(false);
        }
        catch (NanocachedException sameProxyError)
        {
            (Connection connection, string newAddress) connected;
            try
            {
                IReadOnlyList<DiscoveredNode> proxies = await FetchProxyListAsync().ConfigureAwait(false);
                if (proxies.Count == 0)
                {
                    throw new ConnectionLostException(
                        "nanocached: no proxies registered with discovery", sameProxyError);
                }
                // The proxy that just failed is left out of the candidates
                // (issue #2201, as in Go), unless it is the only one: a
                // second dial of it costs a refused connection at best and
                // the connect timeout at worst.
                List<DiscoveredNode> others = proxies.Where(proxy => proxy.Address != address).ToList();
                connected = await ConnectToAnyProxyAsync(others.Count > 0 ? others : proxies, throughCooldown: true)
                    .ConfigureAwait(false);
            }
            catch (Exception failoverError) when (failoverError is NanocachedException or IOException
                or System.Net.Sockets.SocketException or AuthenticationException)
            {
                // Armed for the whole failover, not just the pinned
                // proxy's own dial, so the next request in this period
                // gets this error at once (Go arms it around its whole
                // slot dial the same way).
                ArmReconnectCooldown(address, failoverError);
                throw;
            }

            (Connection connection, string newAddress) = connected;
            lock (_stateLock) { _singleAddress = newAddress; }

            // Issue #296: MaybeRefreshAsync's own cooldown prune
            // (RefreshNodeListAsync) never runs in proxy mode — it
            // early-returns while _ring stays null forever — so the
            // entry ArmReconnectCooldown left behind for `address` above
            // (the same-proxy retry that just failed) would otherwise sit
            // in _reconnectCooldowns forever: this client's own redial
            // path never dials it again once _singleAddress has moved on.
            // Unconditional, not gated on newAddress != address: the
            // candidates are dialed through the cooldown, so `address`
            // (in cooldown since its dial above) cannot have won, and a
            // winner's own entry is already cleared by its dial.
            _reconnectCooldowns.TryRemove(address, out _);
            return connection;
        }
    }

    private (string SlotKey, string Address, Connection? Connection) SnapshotSlot(string? slot)
    {
        lock (_stateLock)
        {
            if (slot is null)
            {
                return ("", _singleAddress!, _single);
            }
            if (!_members.TryGetValue(slot, out Member? member))
            {
                // Not sent: no connection was ever picked for this request.
                // This request was routed by a ring read before a refresh
                // removed the member (RefreshNodeListAsync swaps members
                // and ring together, but a request may still hold the old
                // owner names), and a non-idempotent op must read this as
                // "refresh and reroute", not as a possibly-applied loss.
                throw new ConnectionLostException(
                    $"nanocached: {slot} has no open connection", requestNotSent: true);
            }
            return (slot, member.Address, member.Connection);
        }
    }

    private async Task<Connection> OpenNodeConnectionAsync(string address)
    {
        var (host, port) = Identify.SplitHostPort(address);
        Identify.Result identified;
        try
        {
            identified = await Identify
                .ConnectAndIdentifyAsync(host, port, _authSecret, _tls)
                .ConfigureAwait(false);
        }
        // AuthenticationException — a TLS certificate/handshake failure — is
        // not an IOException, but to every caller of this (bootstrap and
        // refresh dials, lazy redials, proxy failover) a node whose
        // handshake fails is simply a node that can't be connected to, the
        // same as the other SDKs treat it; the cause stays visible in the
        // message and InnerException.
        catch (Exception error) when (error is IOException or System.Net.Sockets.SocketException
            or AuthenticationException)
        {
            // A dial that failed sent nothing, so it is marked not-sent as
            // the first connect already does (issue #936): the not-sent
            // retry paths (Incr/CAS, an expiring touch, the batch touch)
            // may then refresh the roster and reroute instead of treating
            // the dead node as one that might have applied the request.
            // DialWithCooldownAsync replays this same object.
            throw new ConnectionLostException(
                $"nanocached: could not connect to {address}: {error.Message}", error, requestNotSent: true);
        }
        catch (Exception error) when (IsFailedDiscoveryReply(error))
        {
            throw new NotACacheNodeException(address);
        }

        if (identified is not Identify.NodeTarget node)
        {
            // Not sent, and a topology change the refresh-and-retry layer
            // heals (a reclaimed address now answering as discovery or a
            // proxy), so a ConnectionLostException like a refused dial; a
            // plain NanocachedException would be stored in the cooldown and
            // fail every operation on this member until the staleness refresh.
            throw new NotACacheNodeException(address);
        }
        if (_closed)
        {
            node.Stream.Dispose();
            throw new AlreadyClosedException();
        }
        return NewConnection(node.Stream, node.Tagged);
    }

    private static bool IsFailedDiscoveryReply(Exception error) =>
        error is NanocachedException and not (ConnectionLostException or AuthenticationFailedException);

    // ── ノードリスト更新 ──────────────────────────────────────────

    private async Task MaybeRefreshAsync(bool force)
    {
        // A closed client never refreshes: Close() does not wait for an
        // operation already in flight, and a multi-key one whose leg failed
        // would otherwise run its forced refresh anyway — a discovery round
        // trip (up to the connect timeout) and dials of new nodes after
        // Close().
        if (_closed || _ring is null) return;
        if (!force && Elapsed(_lastFetch) < NodeListStaleAfter) return;

        // Forced refreshes are single-flight: a forced caller that waited
        // for the gate while another refresh ran reuses that refresh
        // instead of running its own, provided that refresh STARTED after
        // the caller saw its failure (issue #1583). Without the
        // single-flight, N callers hitting the same dead node ran N full
        // refreshes one after another (each a discovery round trip, up to
        // the connect timeout when discovery is slow). A refresh that began
        // before the failure (say the 30 s staleness refresh, already past
        // its discovery read when the node died) installs the list that
        // still names the dead node, so it is waited out, not reused.
        //
        // Forced refreshes are also ForcedRefreshMinInterval apart, measured
        // from the END of the last refresh: while discovery still lists a
        // dead node every operation routed to it fails and forces one, and
        // each refresh opens a discovery connection. A caller that finds no
        // refresh running and one finished within the interval reuses it
        // (its retry still runs). One that waited out an older refresh may
        // not (that refresh began before its failure), so it sits out the
        // rest of the interval, still holding the gate, and runs a refresh
        // that the callers queued behind it then share. Staleness refreshes
        // are not throttled.
        long observed = MonotonicNow();
        bool waitedOutOlderRefresh = false;
        if (!await _refreshGate.WaitAsync(0).ConfigureAwait(false))
        {
            waitedOutOlderRefresh = true;
            await _refreshGate.WaitAsync().ConfigureAwait(false);
        }
        try
        {
            // Checked again under the gate for a caller that queued behind a
            // refresh while Close() ran.
            if (_closed) return;
            if (!force && Elapsed(_lastFetch) < NodeListStaleAfter) return;
            if (force)
            {
                if (_lastRefreshStarted >= observed) return;
                if (_lastRefreshEnd is long end)
                {
                    TimeSpan remaining = ForcedRefreshMinInterval - Elapsed(end);
                    if (remaining > TimeSpan.Zero)
                    {
                        if (!waitedOutOlderRefresh) return;
                        await Task.Delay(remaining).ConfigureAwait(false);
                        if (_closed) return;
                    }
                }
            }
            try
            {
                await RefreshNodeListAsync().ConfigureAwait(false);
            }
            finally
            {
                // A refresh that throws is still a refresh that ran: the
                // next forced caller keeps the interval from its end.
                _lastRefreshEnd = MonotonicNow();
            }
        }
        finally
        {
            _refreshGate.Release();
        }
    }

    private async Task RefreshNodeListAsync()
    {
        _lastRefreshStarted = MonotonicNow();
        Identify.ClusterTarget? cluster = await FetchNodeListAsync().ConfigureAwait(false);
        if (cluster is null)
        {
            _lastFetch = MonotonicNow();
            // One failure per refresh that produced no usable node list
            // (every address unreachable, an empty roster or a node-target
            // answer), as the Go and Rust SDKs count it.
            Interlocked.Increment(ref _refreshFailures);
            return;
        }

        // Dedupe first (issue #461): a duplicated name in cluster.Nodes
        // would otherwise crash ToDictionary below with an
        // ArgumentException (this is meant to be a best-effort, silent
        // refresh — every get/set/delete calls in via MaybeRefreshAsync,
        // so that exception would propagate out of ordinary operations),
        // and would separately let a brand-new duplicated name be queued
        // into toOpen twice, whose second dial-and-install overwrites
        // (leaks) the first.
        List<DiscoveredNode> nodes = DedupeDiscoveredNodes(cluster.Nodes);

        var byName = nodes.ToDictionary(node => node.Name);
        // Only reads here: the departed members are removed, the moved
        // addresses updated and the ring swapped together after the dials
        // below (issue #2197, as in Java). Removing departed members first
        // left the old ring routing to a member that was gone for the
        // whole dial phase (up to the connect timeout), so a request in
        // that window failed with "has no open connection".
        List<DiscoveredNode> toOpen;
        lock (_stateLock)
        {
            toOpen = nodes.Where(node => !_members.ContainsKey(node.Name)).ToList();
        }

        // Dial every newly discovered node concurrently (issue #227), at
        // most MaxConcurrentDials at a time: this runs under
        // _refreshGate, so a serial foreach here would block
        // refreshes/retries for N × connect-timeout on a scale-out of N
        // nodes. Every dial outcome is gathered first (DialNodesAsync never
        // throws, so one node failing — a bad TLS certificate included —
        // can't fault the round and orphan its siblings' connections), then
        // results are installed under one lock — mirroring OpenClusterAsync.
        var outcomes = await DialNodesAsync(toOpen).ConfigureAwait(false);

        lock (_stateLock)
        {
            if (_closed)
            {
                // Close() ran while we were dialing (issue #10):
                // installing these sockets now would leak them.
                foreach (var (_, connection, _) in outcomes)
                {
                    connection?.Close();
                }
                return;
            }

            _retiring.RemoveAll(retiring => retiring.IsClosed);
            foreach (string name in _members.Keys.Where(name => !byName.ContainsKey(name)).ToList())
            {
                Member departed = _members[name];
                if (departed.Connection is { } leaving)
                {
                    leaving.CloseAfterUnrepeatableReplies();
                    if (!leaving.IsClosed) _retiring.Add(leaving);
                }
                _members.Remove(name);
                // Node names are per-process UUIDs; a departed node's
                // redial gate would otherwise leak forever (issue #12).
                _redialGates.Remove(name);
                // Same leak, same reason, for the per-address cooldown map:
                // a departed node's address is never reused, so its cooldown
                // entry (if any) would otherwise linger forever (issue #96).
                _reconnectCooldowns.TryRemove(departed.Address, out _);
            }

            foreach (DiscoveredNode node in nodes)
            {
                if (_members.TryGetValue(node.Name, out Member? existing))
                {
                    existing.Address = node.Address;
                }
            }

            foreach (var (node, connection, error) in outcomes)
            {
                if (connection is not null)
                {
                    _members[node.Name] = new Member(node.Address, connection);
                    continue;
                }

                // Install the just-discovered node with a null connection and
                // arm its cooldown, rather than leaving it out of the ring
                // (issue #67, matching OpenClusterAsync and the Go/Rust SDKs).
                // The HashRing ranks by the full candidate set, so dropping a
                // new node on a transient dial failure would make this
                // client's primary/replica choice for keys near it disagree
                // with every peer that DID reach it until the next refresh;
                // keeping it means its keys fail over per request instead. The
                // failure is still silent to the caller (refresh is best-effort)
                // and counted via Stats().RefreshFailures.
                _members[node.Name] = new Member(node.Address, null);
                // Refresh is best-effort and a cooldown error is rethrown to
                // callers routed to this node, so it must be a connection-level
                // SDK exception, whatever the dial actually threw.
                ArmReconnectCooldown(node.Address, error as NanocachedException
                    ?? new ConnectionLostException(
                        $"nanocached: could not connect to {node.Address}: {error!.Message}", error));
            }

            _ring = new HashRing(_members.Keys.ToList());
            _replication = cluster.Replication;
            _lastFetch = MonotonicNow();
        }
    }

    /// <summary>Walks every configured address (discovery HA); <c>null</c>
    /// means keep the last-known list.</summary>
    private async Task<Identify.ClusterTarget?> FetchNodeListAsync()
    {
        foreach (var (index, host, port) in AddressesFromLastAnswered())
        {
            try
            {
                Identify.Result identified = await Identify
                    .ConnectAndIdentifyAsync(host, port, _authSecret, _tls)
                    .ConfigureAwait(false);
                switch (identified)
                {
                    case Identify.ClusterTarget cluster when cluster.Nodes.Count > 0:
                        Volatile.Write(ref _preferredAddress, index);
                        return cluster;
                    case Identify.ClusterTarget:
                        continue;
                    case Identify.NodeTarget node:
                        node.Stream.Dispose();
                        continue;
                }
            }
            catch (Exception error) when (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or AuthenticationException)
            {
                // Silent by design — refresh is opportunistic/best-effort
                // and must never fail the caller's operation, consistent
                // with client-side replication's eventual-consistency model. The next
                // refresh retries; counted via Stats().RefreshFailures.
            }
        }
        return null;
    }

    /// <summary>SDK proxy mode (issue #122): as <see cref="FetchNodeListAsync"/>,
    /// but walks <see cref="_addresses"/> for a discovery server willing
    /// to answer <c>Q</c> instead of <c>L</c>. Used by
    /// <see cref="DialProxyWithFailoverAsync"/>'s reconnect fallback; the
    /// initial connect fetches <c>Q</c> directly in
    /// <see cref="ConnectAsync(Options, CancellationToken)"/>'s own loop instead, since that
    /// first fetch also needs the loop's own per-address bookkeeping
    /// (<c>_targetKey</c>, the forgotten-close warning). An address that
    /// identifies as a plain cache node is skipped like an unreachable one,
    /// as in the other SDKs (issue #2172): the initial connect already
    /// rejected a ViaProxy pointed at nodes, so here it is an address that
    /// was reclaimed since. When no address yields a roster, the failure is
    /// a not-sent <see cref="ConnectionLostException"/> carrying the last
    /// error, never the raw socket, TLS or I/O exception: the request that
    /// is redialing was never written.</summary>
    private async Task<IReadOnlyList<DiscoveredNode>> FetchProxyListAsync()
    {
        Exception? lastError = null;
        bool sawEmptyRoster = false;
        foreach (var (index, host, port) in AddressesFromLastAnswered())
        {
            Identify.Result identified;
            try
            {
                identified = await Identify
                    .ConnectAndIdentifyAsync(host, port, _authSecret, _tls, viaProxy: true)
                    .ConfigureAwait(false);
            }
            catch (Exception error) when (error is NanocachedException or IOException
                or System.Net.Sockets.SocketException or AuthenticationException)
            {
                lastError = error is NotACacheNodeException
                    ? new NanocachedException(error.Message)
                    : error;
                continue;
            }

            switch (identified)
            {
                case Identify.NodeTarget node:
                    node.Stream.Dispose();
                    lastError = new NanocachedException(
                        $"nanocached: ViaProxy requires discovery addresses, but {host}:{port} "
                        + "identifies as a cache node");
                    continue;

                // An empty roster is not an answer: this replica may have
                // just restarted and not heard its proxies re-register yet,
                // so ask the next address, as ConnectAsync does.
                case Identify.ProxyListTarget proxies when proxies.Proxies.Count == 0:
                    sawEmptyRoster = true;
                    continue;

                case Identify.ProxyListTarget proxies:
                    Volatile.Write(ref _preferredAddress, index);
                    return proxies.Proxies;
            }
        }
        Interlocked.Increment(ref _refreshFailures);
        // Some address answered, with no proxies: hand back the empty list
        // so the caller reports it with the same-proxy dial error attached.
        if (sawEmptyRoster) return Array.Empty<DiscoveredNode>();
        throw new ConnectionLostException(
            "nanocached: could not fetch the proxy roster from any discovery address"
            + (lastError is null ? "" : $": {lastError.Message}"),
            lastError!, requestNotSent: true);
    }

    // ── keep-alive ────────────────────────────────────────────────

    // Always on, with an internal interval (issue #27): half the
    // server's 60s idle timeout. Each tick pings every connection idle
    // for at least half an interval (issue #1894), so a healthy
    // connection goes at most 1.5 intervals (45s) without traffic — 15s
    // short of the server's cutoff. Internal and mutable only so tests
    // can shorten it.
    internal static TimeSpan KeepAliveInterval = TimeSpan.FromSeconds(30);

    // Fire-and-forget replica writes: bounds how many replica writes a single client
    // may have running in the background at once when
    // FireAndForgetReplicas is enabled — once the cap is reached, further
    // replica legs fall back to running synchronously, the same as with
    // the option off. Internal and mutable only so tests can shrink it,
    // mirroring KeepAliveInterval. Read once per constructor call, so
    // tests must set it before ConnectAsync().
    internal static int MaxInFlightBackgroundReplicaWrites = 32;

    private const int MaxWaitingFollowUps = 32;

    // Hedged reads (Hedged reads), amended by issue #276: bounds how many
    // losing hedge legs may be left running detached in _hedgedReads at
    // once — past the cap, ReadHedgedAsync awaits the remaining losers
    // synchronously right there instead of leaving them detached, the
    // same "fall back to synchronous" shape MaxInFlightBackgroundReplicaWrites
    // uses past its own cap. Checked against _hedgedReads directly (not a
    // separate SemaphoreSlim, since legs must always be started for
    // correctness — only whether a decided read's losers stay detached is
    // gated) — a client issuing many concurrent hedged reads against a
    // slow owner can't accumulate unbounded background legs. Internal and
    // mutable only so tests can shrink it, mirroring
    // MaxInFlightBackgroundReplicaWrites.
    //
    // 256, well above HedgeSuspectLateLegs times the replication factor: a
    // cap this low used to be the only thing standing between a read and a
    // stopped owner, and every read past it waited for that owner's request
    // timeout. Now an owner that has stopped answering is moved to the end of
    // the order first (see DemoteSilentOwners), so the cap only binds when
    // every owner of a key is slow.
    internal static int MaxInFlightHedgeLoserLegs = 256;

    // An owner with this many hedge legs that were still unanswered when the
    // hedge interval elapsed is treated as having stopped answering and is
    // asked last (see DemoteSilentOwners). Counts legs that are late, not
    // merely in flight: a burst of concurrent reads to an owner that answers
    // within the interval has many in flight and none late, while one whose
    // round trip is longer than the interval is demoted by concurrency
    // alone, which only changes the order its replicas are tried in.
    // Internal and mutable only so tests can lower it.
    internal static int HedgeSuspectLateLegs = 32;


    private void StartKeepAlive()
    {
        TimeSpan every = KeepAliveInterval;

        CancellationToken token = _lifetime.Token;
        var pingsInFlight = new ConcurrentDictionary<Connection, byte>();
        _ = Task.Run(async () =>
        {
            using var timer = new PeriodicTimer(every);
            while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false))
            {
                List<Connection> connections;
                lock (_stateLock)
                {
                    connections = _single is not null
                        ? new List<Connection> { _single }
                        // A member with no connection (issue #67: still
                        // unreachable since bootstrap, or between deaths)
                        // stays lazy — nothing here to ping, redialed on
                        // its next real use.
                        : _members.Values.Select(member => member.Connection).OfType<Connection>().ToList();
                }
                // Pings run concurrently, one task per idle connection, and
                // are not joined here (issue #192, as fixed in the Go SDK):
                // a half-open node can hold its ping for the whole request
                // timeout (30s), and awaiting it in line would delay the
                // ping to every other member until ~60s idle — exactly the
                // server's idle limit. A connection whose previous ping is
                // still in flight is skipped, so a hung node costs one
                // pending request per timeout window rather than one per tick.
                foreach (Connection connection in connections)
                {
                    // Issue #1894: skip only a connection used within the
                    // last half interval. Skipping every one idle for less
                    // than a full interval left a connection used just
                    // after a tick unpinged until almost two intervals —
                    // the server's 60s idle limit — so any tick drift let
                    // the server close it.
                    if (connection.IsClosed || connection.Idle < every / 2) continue;
                    if (!pingsInFlight.TryAdd(connection, 0)) continue;
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            // Any parseable reply proves liveness — N, or W
                            // from a non-owner — and resets the idle timer.
                            await connection.GetAsync(KeepaliveKey).ConfigureAwait(false);
                        }
                        catch (Exception)
                        {
                            // Keep-alive failures never surface; use redials lazily.
                        }
                        finally
                        {
                            pingsInFlight.TryRemove(connection, out _);
                        }
                    }, CancellationToken.None);
                }
            }
        }, token);
    }
}
