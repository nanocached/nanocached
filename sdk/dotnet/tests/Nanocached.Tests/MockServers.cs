using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace Nanocached.Tests;

/// <summary>
/// In-process stand-ins for nanocached-node and nanocached-discovery,
/// speaking just enough of the wire protocol for client tests to run over
/// real TCP without the Rust binaries. Mirrors the other SDKs' mocks.
/// </summary>
public sealed class MockNode : IDisposable
{
    public ConcurrentDictionary<string, byte[]> Store { get; } = new();
    public int ConnectionCount => _connectionCount;
    public int OpenConnectionCount => _clients.Count;
    public int GetCount => _getCount;

    /// <summary>The TTL (whole seconds; 0 if omitted on the wire) from
    /// the most recent S request this server received.</summary>
    public long LastSetTtl => _lastSetTtl;

    /// <summary>issue #105 — first-class namespaces: how many lowercase
    /// g/s/d (namespaced) requests this server has received — lets a test
    /// prove that <c>Namespace("")</c> sends the legacy G/S/D frames,
    /// byte-for-byte, rather than the namespaced form with an empty
    /// namespace length.</summary>
    public int NamespacedRequestCount => _namespacedRequestCount;

    /// <summary>issue #106: how many <c>c</c> (clear-one-namespace)
    /// requests this server has received — lets a fan-out test assert
    /// every node in a cluster was actually reached.</summary>
    public int ClearRequestCount => _clearRequestCount;

    /// <summary>issue #106: how many <c>F</c> (flush-everything)
    /// requests this server has received.</summary>
    public int ClearAllRequestCount => _clearAllRequestCount;

    /// <summary>issue #129: how many <c>i</c> (incr) requests this server
    /// has received — the critical assertion for cluster replication
    /// tests: a replica must see this stay 0 while a Set frame carries the
    /// primary's literal result, never replaying the increment itself.</summary>
    public int IncrRequestCount => _incrRequestCount;

    /// <summary>issue #129: the exact header line (everything up to, not
    /// including, the trailing '\n') of the most recent <c>i</c> request
    /// this server received — lets a test assert the wire frame's exact
    /// shape (namespace length, key length, delta, and — on a tagged
    /// connection — the tag), the same role <see cref="LastAuthHeader"/>
    /// plays for <c>A</c>.</summary>
    public string? LastIncrHeader => _lastIncrHeader;
    private volatile string? _lastIncrHeader;

    /// <summary>issue #141 — compare-and-set: how many <c>k</c> requests
    /// this server has received — the critical assertion for cluster
    /// replication tests, mirroring <see cref="IncrRequestCount"/>: a
    /// replica must see this stay 0 while a Set frame carries the
    /// primary's literal result, never replaying the CAS itself.</summary>
    public int CasRequestCount => _casRequestCount;

    /// <summary>issue #141: how many <c>x</c> (CAS delete) requests this
    /// server has received — the <see cref="CasRequestCount"/> counterpart
    /// for the digest-conditioned remove.</summary>
    public int CasDeleteRequestCount => _casDeleteRequestCount;

    /// <summary>issue #141: the exact header line (everything up to, not
    /// including, the trailing '\n') of the most recent <c>k</c> request
    /// this server received.</summary>
    public string? LastCasHeader => _lastCasHeader;
    private volatile string? _lastCasHeader;

    /// <summary>issue #141: the exact header line of the most recent
    /// <c>x</c> request this server received.</summary>
    public string? LastCasDeleteHeader => _lastCasDeleteHeader;
    private volatile string? _lastCasDeleteHeader;

    /// <summary>issue #151: how many <c>m</c> (multi-get) requests this
    /// server has received.</summary>
    public int MultiGetRequestCount => _multiGetRequestCount;
    private int _multiGetRequestCount;

    /// <summary>issue #151: how many <c>o</c> (multi-set) requests this
    /// server has received.</summary>
    public int MultiSetRequestCount => _multiSetRequestCount;
    private int _multiSetRequestCount;

    /// <summary>How many <c>S</c> (default-namespace set) requests this
    /// server has received, answered or not.</summary>
    public int SetRequestCount => _setRequestCount;
    private int _setRequestCount;

    /// <summary>How long every <c>o</c> reply is held back; 0 is no
    /// delay.</summary>
    private volatile int _multiSetDelayMillis;

    /// <summary>The total number of key/value pairs carried by every
    /// <c>o</c> frame received — lets a test prove a batched set sent
    /// each key to a node exactly once, where a frame count alone
    /// cannot.</summary>
    public int MultiSetKeyCount => _multiSetKeyCount;
    private int _multiSetKeyCount;

    /// <summary>issue #222: the namespace+key byte total (the same wire
    /// bytes <c>MultiGetChunkedAsync</c>'s cumulative-bytes bound counts)
    /// of every <c>m</c> request this server has received, in arrival
    /// order — lets a test assert a batch-chunking split actually
    /// happened by inspecting each sub-frame's real size, rather than
    /// just its count.</summary>
    public IReadOnlyList<long> MultiGetFrameBytes => _multiGetFrameBytes.ToArray();
    private readonly ConcurrentQueue<long> _multiGetFrameBytes = new();

    /// <summary>issue #222: the namespace+key+value byte total of every
    /// <c>o</c> request this server has received, in arrival order — the
    /// <see cref="MultiGetFrameBytes"/> counterpart for multi-set.</summary>
    public IReadOnlyList<long> MultiSetFrameBytes => _multiSetFrameBytes.ToArray();
    private readonly ConcurrentQueue<long> _multiSetFrameBytes = new();

    private readonly TcpListener _listener;
    private readonly ConcurrentDictionary<TcpClient, bool> _clients = new();
    private readonly byte[]? _requiredSecret;
    /// <summary>Speak echoed response tags: acknowledge `A ... T` with `OnT\n` and echo
    /// tags on that connection's replies. Off by default so the bulk of
    /// the suite keeps exercising the legacy untagged path.</summary>
    private readonly bool _supportTags;
    /// <summary>Behave like a legacy pre-tag server: an extended `A ... T`
    /// (or `A ... T R`) is a parse error — close the connection without
    /// replying.</summary>
    private readonly bool _closeOnExtendedAuth;
    /// <summary>issue #125: behave like a server that understands `T` but
    /// predates the `R` capability token — accepts a plain `A ... T`
    /// exactly like <see cref="_supportTags"/> would, but treats the
    /// longer `A ... T R` as a parse error and closes without replying.
    /// Exercises the SDK's middle fallback stage (extended-with-R ->
    /// extended-tags-only). Requires <see cref="_supportTags"/> to also be
    /// set, or there is no `T`-only form for the SDK to fall back
    /// to.</summary>
    private readonly bool _closeOnRetryableAuth;
    /// <summary>issue #125: the exact `A` header line (everything up to,
    /// not including, the trailing '\n' — the secret bytes that follow are
    /// never part of it) this mock most recently received, letting a test
    /// assert the probe form a connect actually sent (e.g. `"A 1 T R"`).
    /// Volatile: written on the mock's own accept-loop thread, read from
    /// the test thread after the SDK call that triggered it has already
    /// completed.</summary>
    public string? LastAuthHeader => _lastAuthHeader;
    private volatile string? _lastAuthHeader;
    private int _connectionCount;
    private int _getCount;
    private int _wrongNodeReplies;
    private int _wrongTagReplies;
    private int _swallowedGets;
    private int _malformedValueReplies;
    private int _storedToGetReplies;
    private int _wrongNodeOnSetReplies;
    private int _extraByteOnSetReplies;
    private volatile int _setDelayMillis;
    private volatile int _getDelayMillis;
    private volatile int _authDelayMillis;
    private volatile bool _silent;
    private long _lastSetTtl;
    private int _namespacedRequestCount;
    private int _clearRequestCount;
    private int _clearAllRequestCount;
    private int _failClearReplies;
    private int _incrRequestCount;
    private int _casRequestCount;
    private int _casDeleteRequestCount;
    /// <summary>issue #129: the TTL (whole seconds; 0 if none) each stored
    /// entry currently carries, keyed the same way <see cref="Store"/> is
    /// — recorded on every S/s and consulted (never modified — INCR never
    /// changes a key's TTL) by <c>i</c> so its <c>I</c> reply can report
    /// the entry's remaining TTL, the same way a real node would.</summary>
    private readonly ConcurrentDictionary<string, long> _ttls = new();
    /// <summary>issue #125: how many of the NEXT data requests (any of
    /// G/S/D/g/s/d/c/F) get answered `R` (tagged correctly for the
    /// connection they arrived on) instead of their normal reply — set via
    /// <see cref="AnswerRetryableTimes"/>.</summary>
    private int _retryableReplies;
    /// <summary>J1/D1: when set, every accepted connection is wrapped in
    /// an <see cref="SslStream"/> presenting this certificate before the
    /// A/G/S/D protocol loop runs — everything past the handshake is
    /// identical to a plain MockNode, since <see cref="ServeAsync"/> only
    /// ever talks to a generic <see cref="Stream"/>.</summary>
    private readonly X509Certificate2? _serverCertificate;
    /// <summary>Intermediate CA certificates sent after the leaf in the
    /// handshake, the way a server deployed under a subordinate CA sends
    /// them; <c>null</c> sends the leaf alone.</summary>
    private readonly X509Certificate2Collection? _serverIntermediates;

    public MockNode(
        string? requiredSecret = null,
        bool supportTags = false,
        bool closeOnExtendedAuth = false,
        bool closeOnRetryableAuth = false,
        X509Certificate2? serverCertificate = null,
        int port = 0,
        X509Certificate2Collection? serverIntermediates = null)
    {
        _requiredSecret = requiredSecret is null ? null : Encoding.UTF8.GetBytes(requiredSecret);
        _supportTags = supportTags;
        _closeOnExtendedAuth = closeOnExtendedAuth;
        _closeOnRetryableAuth = closeOnRetryableAuth;
        _serverCertificate = serverCertificate;
        _serverIntermediates = serverIntermediates;
        // port = 0 (the default) picks any free port, as before; a
        // caller that needs to revive a node on a specific, previously
        // advertised address (issue #67's redial-after-cooldown test)
        // passes the exact port instead.
        _listener = new TcpListener(IPAddress.Loopback, port);
        _listener.Start();
        _ = AcceptLoopAsync();
    }

    /// <summary>D1: a node that speaks TLS, presenting <paramref
    /// name="serverCertificate"/>.</summary>
    public static MockNode WithTls(X509Certificate2 serverCertificate) =>
        new(serverCertificate: serverCertificate);

    /// <summary>A TLS node whose leaf was issued through <paramref
    /// name="intermediates"/>, which it sends along in the handshake.</summary>
    public static MockNode WithTls(X509Certificate2 serverCertificate, X509Certificate2Collection intermediates) =>
        new(serverCertificate: serverCertificate, serverIntermediates: intermediates);

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public string Address => $"127.0.0.1:{Port}";

    public void AnswerWrongNodeOnce() => Interlocked.Increment(ref _wrongNodeReplies);

    /// <summary>Queue a one-off reply for the next G request on a tagged
    /// connection that echoes the WRONG tag (the request's tag + 1) — the
    /// desync a pre-tag stream misalignment would produce.</summary>
    public void AnswerWrongTagOnce() => Interlocked.Increment(ref _wrongTagReplies);

    /// <summary>Swallow the next G request entirely (no reply) — the
    /// off-by-one stream desync where every later response answers the
    /// previous request.</summary>
    public void SwallowGetOnce() => Interlocked.Increment(ref _swallowedGets);

    /// <summary>Queue a one-off garbage V header for the next G request —
    /// <paramref name="body"/> replaces the length field verbatim (default
    /// a plain non-digit "x"; issue #462's strict-parse tests pass a
    /// specific rejected form like "+5" or " 5" instead).</summary>
    public void AnswerMalformedValueOnce(string body = "x")
    {
        _malformedValueBody = body;
        Interlocked.Increment(ref _malformedValueReplies);
    }
    private volatile string _malformedValueBody = "x";

    /// <summary>Answer the next G/g request with <paramref name="reply"/>
    /// written verbatim instead of the real response — for a header the
    /// node never emits, such as <c>V1\nx</c> with no space after the
    /// marker.</summary>
    public void AnswerRawToGetOnce(string reply) => _rawGetReply = reply;
    private volatile string? _rawGetReply;

    /// <summary>Answer the next incr with this exact body instead of the
    /// real new value — for the strict-parse tests (a `+` sign or
    /// whitespace the node never emits).</summary>
    public void AnswerIncrBodyOnce(string body) => _rawIncrBody = body;
    private volatile string? _rawIncrBody;

    /// <summary>Reply <c>S</c> to the next G — a well-formed frame of the
    /// wrong kind, as a desynced (off-by-one) stream would produce.</summary>
    public void AnswerStoredToGetOnce() => Interlocked.Increment(ref _storedToGetReplies);

    /// <summary>Reply <c>W</c> to the next S specifically (not G/D) — for
    /// tests that need a node to keep answering GET normally while a
    /// later SET against it (e.g. a read-repair write) fails.</summary>
    /// <summary>Issue #2006: runs <paramref name="action"/> once, right
    /// after the next plain <c>G</c> hit has been answered — a delete's
    /// replica leg (or another write) landing just after a read-repair
    /// probe, before the client's background recheck.</summary>
    public void AfterNextGetHit(Action action) => Interlocked.Exchange(ref _afterNextGetHit, action);
    private Action? _afterNextGetHit;

    public void AnswerWrongNodeOnSetOnce() => Interlocked.Increment(ref _wrongNodeOnSetReplies);

    /// <summary>Queue a one-off malformed reply to the next S on an
    /// untagged connection: <c>S1\n</c> instead of the well-formed
    /// two-byte <c>S\n</c> — an extra byte between the marker and the
    /// trailing '\n', as if the server had (bogusly) tagged this reply on
    /// a connection that never asked for tags. Regression coverage for
    /// the untagged fast path's trailing-byte validation
    /// (Connection.cs's ExpectLfAsync).</summary>
    public void AnswerExtraByteOnSetOnce() => Interlocked.Increment(ref _extraByteOnSetReplies);

    /// <summary>Holds every future S reply for <paramref name="millis"/>
    /// first — for tests proving a caller isn't blocked on a slow replica
    /// leg (fire-and-forget replica writes).</summary>
    public void DelaySets(int millis) => _setDelayMillis = millis;

    /// <summary>Holds every future <c>o</c> reply for
    /// <paramref name="millis"/> first.</summary>
    public void DelayMultiSets(int millis) => _multiSetDelayMillis = millis;

    /// <summary>issue #125: the next <paramref name="count"/> data requests
    /// this node receives (any of G/S/D/g/s/d/c/F, in arrival order, across
    /// however many connections) are answered <c>R</c> — tagged correctly
    /// when the connection they arrive on is tagged — instead of their
    /// normal reply.</summary>
    public void AnswerRetryableTimes(int count) => Interlocked.Add(ref _retryableReplies, count);

    /// <summary>issue #106: makes the next <c>c</c>/<c>F</c> request this
    /// node receives fail at the connection level — the request is read
    /// (so the TCP stream stays well-formed) but the connection is then
    /// closed instead of answered <c>C</c>, giving the client an
    /// immediate <see cref="ConnectionLostException"/> rather than a
    /// 30-second request-timeout wait. This is what a client's
    /// fan-out-and-retry (<see cref="NanocachedClient.ClearAllAsync"/>'s
    /// doc comment) needs to see a node fail.</summary>
    public void FailClearOnce() => Interlocked.Increment(ref _failClearReplies);

    /// <summary>issue #411: from the <paramref name="n"/>-th <c>m</c>
    /// (multi-get) request onward (1-based, counted across every
    /// connection this node has ever accepted — same node-level counter as
    /// <see cref="MultiGetRequestCount"/>), fail at the connection level
    /// instead of replying: the frame is read (so the TCP stream stays
    /// well-formed) and the connection is then closed, mirroring
    /// <see cref="FailClearOnce"/>'s failure shape but STICKY — every
    /// request numbered <paramref name="n"/> or higher fails this way, not
    /// just one, so a test can prove a chunked batch's first
    /// <paramref name="n"/> - 1 sub-frames succeed and then BOTH the
    /// sub-frame that dies AND the SDK's own built-in
    /// reconnect-and-retry's resend of it (a fresh connection, but still
    /// counted by this same node-level counter) fail — the scenario where
    /// the connection failure actually escapes to the caller instead of
    /// being transparently absorbed by the retry.</summary>
    public void FailMultiGetFromRequestOnward(int n) => _failMultiGetFromRequest = n;
    private int _failMultiGetFromRequest = int.MaxValue;

    /// <summary>issue #411: the <c>o</c> (multi-set) counterpart of
    /// <see cref="FailMultiGetFromRequestOnward"/>.</summary>
    public void FailMultiSetFromRequestOnward(int n) => _failMultiSetFromRequest = n;
    private int _failMultiSetFromRequest = int.MaxValue;

    /// <summary>Drops the connection instead of answering the next
    /// multi-set.</summary>
    public void FailMultiSetOnce() => Interlocked.Increment(ref _failMultiSets);
    private int _failMultiSets;

    /// <summary>issue #225: makes the next <c>i</c> request that would
    /// otherwise succeed apply its increment to the store (mutating state
    /// exactly as a real node would) and then close the connection
    /// WITHOUT replying — the "primary already applied it, only the reply
    /// was lost" case the client's non-idempotent retry guard must never
    /// replay. Mirrors <see cref="FailClearOnce"/>'s connection-level
    /// failure injection, but after the mutation instead of before
    /// it.</summary>
    public void FailIncrAfterApplyOnce() => Interlocked.Increment(ref _failIncrAfterApplyReplies);
    private int _failIncrAfterApplyReplies;

    /// <summary>issue #825: every <c>t</c> (touch) header line received
    /// verbatim (e.g. <c>"t 0 3 30 G"</c>), in arrival order — lets a test
    /// assert the exact frame (ttl field, <c>G</c>, tag) and which node got
    /// which form.</summary>
    public IReadOnlyList<string> TouchFrames => _touchFrames.ToArray();
    private readonly ConcurrentQueue<string> _touchFrames = new();

    /// <summary>issue #825: the TTL (whole seconds) a stored entry
    /// currently carries, or <c>null</c> for none — keyed like
    /// <see cref="Store"/>; for the default namespace, <paramref name="namespaceBytes"/>
    /// is empty.</summary>
    public long? TtlOf(byte[] namespaceBytes, byte[] key) =>
        _ttls.TryGetValue(KeyOf(namespaceBytes, key), out long ttl) && ttl > 0 ? ttl : null;

    /// <summary>issue #825: the <see cref="FailIncrAfterApplyOnce"/>
    /// counterpart for <c>t</c>: the touch is applied, then the connection
    /// closes without a reply. A touch is idempotent, so the client
    /// resends it.</summary>
    public void FailTouchAfterApplyOnce() => Interlocked.Increment(ref _failTouchAfterApplyReplies);
    private int _failTouchAfterApplyReplies;

    /// <summary>Every <c>D</c>/<c>d</c> (delete) frame received, whatever
    /// it was answered — lets a test assert which owners were sent one.</summary>
    public int DeleteRequestCount => _deleteRequestCount;
    private int _deleteRequestCount;

    /// <summary>The <see cref="DelayTouches"/> counterpart for
    /// <c>D</c>/<c>d</c>: hold every delete for <paramref name="millis"/>
    /// after it was counted and before it is applied and answered.</summary>
    public void DelayDeletes(int millis) => _deleteDelayMillis = millis;
    private volatile int _deleteDelayMillis;

    /// <summary>issue #825: from now on answer every <c>t</c> like a node
    /// that predates it — <c>En</c>, then close the connection.</summary>
    public void RejectTouchLikeAnOldServer() => _rejectTouch = true;
    private volatile bool _rejectTouch;
    private volatile int _touchDelayMillis;

    /// <summary>issue #934: hold every <c>t</c>/<c>y</c> frame for
    /// <paramref name="millis"/> after it was logged and before it is
    /// applied and answered, so a test can look at what the other nodes
    /// have seen while this one has not answered yet. A <c>t</c> that
    /// <see cref="RejectTouchLikeAnOldServer"/> rejects is held the same
    /// way before its rejection.</summary>
    public void DelayTouches(int millis) => _touchDelayMillis = millis;
    private volatile string _rejectTouchReply = "En\n";

    /// <summary>issue #939: like <see cref="RejectTouchLikeAnOldServer"/>
    /// (answers, then closes the connection) but with an arbitrary reply
    /// line instead of <c>En</c> — <c>{tag}</c> is replaced by the
    /// request's tag field (<c> 7</c>, empty when untagged). The proxy's
    /// outcome-unknown answer is <c>E{tag}\n</c>.</summary>
    public void RejectTouchWith(string reply)
    {
        _rejectTouchReply = reply;
        _rejectTouch = true;
    }

    /// <summary>issue #871: one received <c>y</c> (batched touch) frame —
    /// the namespace, the keys in frame order, the TTL (<c>null</c> when
    /// the field was omitted) and whether the <c>G</c> flag was set.</summary>
    public sealed record MultiTouchFrame(string Namespace, IReadOnlyList<string> Keys, long? Ttl, bool Get);

    /// <summary>issue #871: every <c>y</c> frame received, in arrival
    /// order — lets a test assert how a batch was split and which node got
    /// which form.</summary>
    public IReadOnlyList<MultiTouchFrame> MultiTouchFrames => _multiTouchFrames.ToArray();
    private readonly ConcurrentQueue<MultiTouchFrame> _multiTouchFrames = new();

    /// <summary>issue #871: from now on answer every <c>y</c> like a node
    /// that knows <c>t</c> but predates <c>y</c> — <c>En</c>, then close the
    /// connection.</summary>
    public void RejectMultiTouchLikeAnOldServer() => _rejectMultiTouch = true;
    private volatile bool _rejectMultiTouch;

    /// <summary>issue #871: from the n-th <c>y</c> frame on (1-based), close
    /// the connection instead of replying — for good, so the client's own
    /// redial-and-resend fails too. <see cref="FailMultiGetFromRequestOnward"/>'s
    /// twin.</summary>
    public void FailMultiTouchFromRequestOnward(int n) => _failMultiTouchFromRequest = n;
    private int _failMultiTouchFromRequest = int.MaxValue;
    private int _multiTouchRequestCount;

    /// <summary>issue #871: the next <c>y</c> reply reports exactly
    /// <paramref name="count"/> roster entries whatever the request's key
    /// count (issue #181's desync, for <c>y</c>).</summary>
    public void AnswerMultiTouchWithEntryCountOnce(int count) => _multiTouchBadCount = count;
    private int _multiTouchBadCount = -1;

    /// <summary>issue #225: the <see cref="FailIncrAfterApplyOnce"/>
    /// counterpart for <c>k</c> (CAS).</summary>
    public void FailCasAfterApplyOnce() => Interlocked.Increment(ref _failCasAfterApplyReplies);
    private int _failCasAfterApplyReplies;

    /// <summary>Holds every future G reply for <paramref name="millis"/>
    /// first — for hedged-reads tests proving a caller isn't bounded by a
    /// slow owner (Hedged reads).</summary>
    public void DelayGets(int millis) => _getDelayMillis = millis;

    /// <summary>Holds every future accepted A (auth/identify) reply for
    /// <paramref name="millis"/> first — issue #227: for tests proving a
    /// client dialing several newly discovered nodes on a refresh does so
    /// concurrently (Task.WhenAll) rather than one dial's connect time
    /// per node.</summary>
    public void DelayAuth(int millis) => _authDelayMillis = millis;

    /// <summary>Makes this node a half-open server from this point on: it
    /// still accepts and completes the A handshake, and still reads every
    /// request frame off the wire (so the TCP stream stays well-formed),
    /// but never writes a reply — regression coverage for the request
    /// timeout (issue #42), mirroring the Go suite's hook of the same
    /// name.</summary>
    public void GoSilentAfterHandshake() => _silent = true;

    /// <summary>From now on, close every connection on its <c>A</c>
    /// handshake without replying (until <see cref="AcceptHandshakes"/>),
    /// so a dial to this node fails while <see cref="ConnectionCount"/>
    /// still counts it.</summary>
    public void RefuseHandshakes() => _refuseHandshakes = true;

    public void AcceptHandshakes() => _refuseHandshakes = false;
    private volatile bool _refuseHandshakes;

    /// <summary>Server-side FIN on every open connection, like the idle timeout.</summary>
    public void DropConnections()
    {
        foreach (TcpClient client in _clients.Keys) client.Close();
    }

    public void Dispose()
    {
        DropConnections();
        _listener.Stop();
    }

    internal static string KeyOf(byte[] key) => Convert.ToBase64String(key);

    /// <summary>issue #141 — compare-and-set: this mock's own
    /// implementation of the digest algorithm docs/protocol.html#cas
    /// specifies — SHA-256 truncated to the first 16 bytes, lowercase hex
    /// — so it can evaluate a 32-character-hex <c>&lt;cond&gt;</c> exactly
    /// as a real node would. Deliberately a second, independent
    /// implementation from <see cref="NanocachedClient.ContentDigest"/>
    /// (not shared code) — the cluster CAS tests below only prove anything
    /// if the mock and the SDK could disagree.</summary>
    internal static string ComputeDigest(byte[] value)
    {
        byte[] hash = SHA256.HashData(value);
        return Convert.ToHexString(hash, 0, 16).ToLowerInvariant();
    }

    /// <summary>issue #105 — first-class namespaces: the store key for a
    /// namespaced entry, distinct from every unnamespaced <see cref="KeyOf(byte[])"/>
    /// key (the "ns:" prefix can never collide with a bare base64 key,
    /// which contains only base64 alphabet characters) and from every
    /// other namespace's entries — the same key name in two namespaces
    /// (plus the default namespace) is three independent store entries.
    /// The empty namespace maps to the same store key as
    /// <see cref="KeyOf(byte[])"/>, matching the wire rule that an empty
    /// namespace addresses the default namespace.</summary>
    internal static string KeyOf(byte[] namespaceBytes, byte[] key) =>
        namespaceBytes.Length == 0
            ? KeyOf(key)
            : $"ns:{Convert.ToBase64String(namespaceBytes)}:{Convert.ToBase64String(key)}";

    private async Task AcceptLoopAsync()
    {
        try
        {
            while (true)
            {
                TcpClient client = await _listener.AcceptTcpClientAsync();
                Interlocked.Increment(ref _connectionCount);
                _clients[client] = true;
                _ = ServeAsync(client);
            }
        }
        catch (Exception)
        {
            // Listener stopped — normal shutdown.
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        try
        {
            Stream stream = client.GetStream();
            if (_serverCertificate is not null)
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: false);
                if (_serverIntermediates is null)
                {
                    await ssl.AuthenticateAsServerAsync(_serverCertificate, clientCertificateRequired: false,
                        checkCertificateRevocation: false);
                }
                else
                {
                    await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                    {
                        ServerCertificateContext = SslStreamCertificateContext.Create(
                            _serverCertificate, _serverIntermediates, offline: true),
                        ClientCertificateRequired = false,
                        CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
                    });
                }
                stream = ssl;
            }
            // Echoed response tags: set when this connection's `A ... T` was
            // acknowledged — its requests then carry a trailing tag the
            // replies must echo.
            bool tagged = false;
            while (true)
            {
                string[] parts = (await Wire.ReadLineAsync(stream)).Split(' ');
                // On a tagged connection every request's last header field
                // is its tag, echoed back as each reply's own last field.
                string tag = tagged ? $" {parts[^1]}" : "";

                switch (parts[0])
                {
                    case "A":
                    {
                        // issue #125: record the exact header line (minus
                        // the secret bytes, which follow separately) so a
                        // test can assert the probe form a connect
                        // actually sent — before any close-without-reply
                        // branch below, since those are exactly the forms
                        // a test needs to see were tried.
                        _lastAuthHeader = string.Join(' ', parts);

                        if (_refuseHandshakes)
                        {
                            client.Close();
                            return;
                        }
                        if (parts.Length > 2 && _closeOnExtendedAuth)
                        {
                            client.Close();
                            return;
                        }
                        // issue #125: predates the R token specifically —
                        // `A <len> T R` (4 fields) is a parse error, but
                        // `A <len> T` (3 fields, or fewer) is fine.
                        if (parts.Length > 3 && _closeOnRetryableAuth)
                        {
                            client.Close();
                            return;
                        }

                        byte[] secret = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        bool accepted = _requiredSecret is null
                            ? secret.Length > 0
                            : secret.AsSpan().SequenceEqual(_requiredSecret);
                        tagged = accepted && _supportTags && parts.Length > 2 && parts[2] == "T";
                        if (accepted && _authDelayMillis > 0)
                        {
                            await Task.Delay(_authDelayMillis);
                        }
                        await Wire.WriteAsync(stream, accepted ? (tagged ? "OnT\n" : "On\n") : "En\n");
                        if (!accepted) return;
                        break;
                    }
                    case "G":
                    {
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        Interlocked.Increment(ref _getCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (_getDelayMillis > 0)
                        {
                            await Task.Delay(_getDelayMillis);
                        }
                        if (TakeOne(ref _swallowedGets))
                        {
                            break;
                        }
                        if (tagged && TakeOne(ref _wrongTagReplies))
                        {
                            await Wire.WriteAsync(stream, $"N {int.Parse(parts[^1]) + 1}\n");
                            break;
                        }
                        if (Interlocked.Exchange(ref _rawGetReply, null) is string rawGetReply)
                        {
                            await Wire.WriteAsync(stream, rawGetReply);
                            break;
                        }
                        if (TakeMalformedValue())
                        {
                            await Wire.WriteAsync(stream, $"V {_malformedValueBody}\n");
                            break;
                        }
                        if (TakeOne(ref _storedToGetReplies))
                        {
                            await Wire.WriteAsync(stream, $"S{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                        }
                        else if (Store.TryGetValue(KeyOf(key), out byte[]? value))
                        {
                            await Wire.WriteAsync(stream, $"V {value.Length}{tag}\n");
                            await stream.WriteAsync(value);
                            Interlocked.Exchange(ref _afterNextGetHit, null)?.Invoke();
                        }
                        else
                        {
                            await Wire.WriteAsync(stream, $"N{tag}\n");
                        }
                        break;
                    }
                    case "S":
                    {
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] value = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        // The TTL, when present, is the field after the
                        // two lengths (omitted on the wire means "no
                        // expiry", i.e. 0); on a tagged connection the tag
                        // sits after it as the last field.
                        int ttlFieldCount = parts.Length - (tagged ? 4 : 3);
                        _lastSetTtl = ttlFieldCount > 0 ? long.Parse(parts[3]) : 0;
                        Interlocked.Increment(ref _setRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (_setDelayMillis > 0)
                        {
                            await Task.Delay(_setDelayMillis);
                        }
                        if (!tagged && TakeOne(ref _extraByteOnSetReplies))
                        {
                            await Wire.WriteAsync(stream, "S1\n");
                            break;
                        }
                        if (TakeOne(ref _wrongNodeOnSetReplies) || TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                        }
                        else
                        {
                            Store[KeyOf(key)] = value;
                            _ttls[KeyOf(key)] = _lastSetTtl;
                            await Wire.WriteAsync(stream, $"S{tag}\n");
                        }
                        break;
                    }
                    case "D":
                    {
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        Interlocked.Increment(ref _deleteRequestCount);
                        if (_deleteDelayMillis > 0) await Task.Delay(_deleteDelayMillis);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                        }
                        else
                        {
                            await Wire.WriteAsync(stream, Store.TryRemove(KeyOf(key), out _) ? $"D{tag}\n" : $"N{tag}\n");
                        }
                        break;
                    }
                    // issue #105 — first-class namespaces: the lowercase
                    // g/s/d frames gain one leading <namespace-length>
                    // header field, and the namespace bytes lead the body
                    // ahead of the key (and, for s, the value). Otherwise
                    // identical to G/S/D above, including every injected
                    // failure mode this mock supports — a namespaced
                    // client test can reuse the same hooks.
                    case "g":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        Interlocked.Increment(ref _getCount);
                        Interlocked.Increment(ref _namespacedRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (_getDelayMillis > 0)
                        {
                            await Task.Delay(_getDelayMillis);
                        }
                        if (TakeOne(ref _swallowedGets))
                        {
                            break;
                        }
                        if (tagged && TakeOne(ref _wrongTagReplies))
                        {
                            await Wire.WriteAsync(stream, $"N {int.Parse(parts[^1]) + 1}\n");
                            break;
                        }
                        if (Interlocked.Exchange(ref _rawGetReply, null) is string rawGetReply)
                        {
                            await Wire.WriteAsync(stream, rawGetReply);
                            break;
                        }
                        if (TakeMalformedValue())
                        {
                            await Wire.WriteAsync(stream, $"V {_malformedValueBody}\n");
                            break;
                        }
                        if (TakeOne(ref _storedToGetReplies))
                        {
                            await Wire.WriteAsync(stream, $"S{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                        }
                        else if (Store.TryGetValue(KeyOf(namespaceBytes, key), out byte[]? value))
                        {
                            await Wire.WriteAsync(stream, $"V {value.Length}{tag}\n");
                            await stream.WriteAsync(value);
                        }
                        else
                        {
                            await Wire.WriteAsync(stream, $"N{tag}\n");
                        }
                        break;
                    }
                    case "s":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        byte[] value = await Wire.ReadExactlyAsync(stream, int.Parse(parts[3]));
                        Interlocked.Increment(ref _namespacedRequestCount);
                        // Field layout: "s <ns-len> <key-len> <val-len>
                        // [<ttl>] [<tag>]" — one more leading field than
                        // legacy S, so the baseline field counts (no ttl)
                        // are 4/5 instead of 3/4.
                        int ttlFieldCount = parts.Length - (tagged ? 5 : 4);
                        _lastSetTtl = ttlFieldCount > 0 ? long.Parse(parts[4]) : 0;
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (_setDelayMillis > 0)
                        {
                            await Task.Delay(_setDelayMillis);
                        }
                        if (TakeOne(ref _wrongNodeOnSetReplies) || TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                        }
                        else
                        {
                            Store[KeyOf(namespaceBytes, key)] = value;
                            _ttls[KeyOf(namespaceBytes, key)] = _lastSetTtl;
                            await Wire.WriteAsync(stream, $"S{tag}\n");
                        }
                        break;
                    }
                    case "i":
                    {
                        // issue #129 — always namespaced (no legacy
                        // uppercase form): `i <ns-len> <key-len> <delta>[ <tag>]\n`.
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        long delta = long.Parse(parts[3], CultureInfo.InvariantCulture);
                        _lastIncrHeader = string.Join(' ', parts);
                        Interlocked.Increment(ref _incrRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                            break;
                        }

                        string storeKey = KeyOf(namespaceBytes, key);
                        if (!Store.TryGetValue(storeKey, out byte[]? existing))
                        {
                            await Wire.WriteAsync(stream, $"N{tag}\n");
                            break;
                        }
                        if (!long.TryParse(
                                Encoding.ASCII.GetString(existing), NumberStyles.Integer,
                                CultureInfo.InvariantCulture, out long current))
                        {
                            await Wire.WriteAsync(stream, $"T{tag}\n");
                            break;
                        }

                        long updated;
                        try
                        {
                            updated = checked(current + delta);
                        }
                        catch (OverflowException)
                        {
                            await Wire.WriteAsync(stream, $"T{tag}\n");
                            break;
                        }

                        byte[] updatedBytes = Encoding.ASCII.GetBytes(
                            updated.ToString(CultureInfo.InvariantCulture));
                        Store[storeKey] = updatedBytes;
                        // issue #225: the increment is already applied to
                        // Store above — closing here (instead of replying)
                        // simulates the primary succeeding but the reply
                        // never reaching the client, the exact case the
                        // client's non-idempotent retry guard must not
                        // replay.
                        if (TakeOne(ref _failIncrAfterApplyReplies))
                        {
                            return;
                        }
                        // TTL is unaffected by an increment — only reported.
                        long ttlSeconds = _ttls.TryGetValue(storeKey, out long ttl) ? ttl : 0;
                        string ttlField = ttlSeconds > 0 ? $" {ttlSeconds}" : "";
                        string? rawBody = Interlocked.Exchange(ref _rawIncrBody, null);
                        if (rawBody is not null)
                        {
                            updatedBytes = Encoding.ASCII.GetBytes(rawBody);
                        }
                        await Wire.WriteAsync(stream, $"I {updatedBytes.Length}{ttlField}{tag}\n");
                        await stream.WriteAsync(updatedBytes);
                        break;
                    }
                    case "k":
                    {
                        // issue #141 — compare-and-set: always namespaced
                        // (no legacy uppercase form): `k <ns-len> <key-len>
                        // <val-len> <cond> [<ttl-seconds>][ <tag>]\n<ns><key><value>`.
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        byte[] value = await Wire.ReadExactlyAsync(stream, int.Parse(parts[3]));
                        string cond = parts[4];
                        // Field layout mirrors "s": baseline (no ttl) is 5
                        // fields (k, ns-len, key-len, val-len, cond), 6
                        // with a tag.
                        int ttlFieldCount = parts.Length - (tagged ? 6 : 5);
                        long ttlSeconds = ttlFieldCount > 0
                            ? long.Parse(parts[5], CultureInfo.InvariantCulture)
                            : 0;
                        _lastCasHeader = string.Join(' ', parts);
                        Interlocked.Increment(ref _casRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeOne(ref _wrongNodeOnSetReplies) || TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                            break;
                        }

                        string storeKey = KeyOf(namespaceBytes, key);
                        bool matches = cond switch
                        {
                            "A" => !Store.ContainsKey(storeKey),
                            "P" => Store.ContainsKey(storeKey),
                            _ => Store.TryGetValue(storeKey, out byte[]? existing)
                                && ComputeDigest(existing) == cond,
                        };
                        if (!matches)
                        {
                            await Wire.WriteAsync(stream, $"N{tag}\n");
                            break;
                        }
                        Store[storeKey] = value;
                        _ttls[storeKey] = ttlSeconds;
                        // issue #225: same "applied, then close without
                        // replying" injection as FailIncrAfterApplyOnce,
                        // for CAS's primary-then-replicate path.
                        if (TakeOne(ref _failCasAfterApplyReplies))
                        {
                            return;
                        }
                        await Wire.WriteAsync(stream, $"S{tag}\n");
                        break;
                    }
                    case "x":
                    {
                        // issue #141: `x <ns-len> <key-len> <cond>[ <tag>]\n<ns><key>`
                        // — <cond> here is always a digest.
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        string digest = parts[3];
                        _lastCasDeleteHeader = string.Join(' ', parts);
                        Interlocked.Increment(ref _casDeleteRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                            break;
                        }

                        string storeKey = KeyOf(namespaceBytes, key);
                        bool matches = Store.TryGetValue(storeKey, out byte[]? existing)
                            && ComputeDigest(existing) == digest;
                        if (!matches)
                        {
                            await Wire.WriteAsync(stream, $"N{tag}\n");
                            break;
                        }
                        Store.TryRemove(storeKey, out _);
                        await Wire.WriteAsync(stream, $"D{tag}\n");
                        break;
                    }
                    case "d":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        Interlocked.Increment(ref _deleteRequestCount);
                        if (_deleteDelayMillis > 0) await Task.Delay(_deleteDelayMillis);
                        Interlocked.Increment(ref _namespacedRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                        }
                        else
                        {
                            await Wire.WriteAsync(
                                stream,
                                Store.TryRemove(KeyOf(namespaceBytes, key), out _) ? $"D{tag}\n" : $"N{tag}\n");
                        }
                        break;
                    }
                    // issue #151 — batched get/set: always namespaced (no
                    // legacy uppercase form), like INCR/CAS. This whole
                    // received frame answers W uniformly when
                    // TakeWrongNode() is armed, since a real node never
                    // owns some-but-not-all of a frame's keys the client
                    // itself already grouped by owner.
                    case "m":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        int n = int.Parse(parts[2], CultureInfo.InvariantCulture);
                        var keys = new byte[n][];
                        for (int i = 0; i < n; i++)
                        {
                            keys[i] = await Wire.ReadExactlyAsync(stream, int.Parse(parts[3 + i], CultureInfo.InvariantCulture));
                        }
                        int multiGetRequestNumber = Interlocked.Increment(ref _multiGetRequestCount);
                        if (_getDelayMillis > 0)
                        {
                            await Task.Delay(_getDelayMillis);
                        }
                        // issue #222: namespace + every key's bytes — the
                        // same total MultiGetChunkedAsync's cumulative
                        // bound tracks, minus its header allowance.
                        _multiGetFrameBytes.Enqueue(namespaceBytes.Length + keys.Sum(k => (long)k.Length));
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #411: frame consumed (stream stays
                        // well-formed), connection then dropped instead of
                        // answered — see FailMultiGetFromRequestOnward's
                        // doc comment.
                        if (multiGetRequestNumber >= _failMultiGetFromRequest)
                        {
                            return;
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }

                        bool wrongNode = TakeWrongNode();
                        var header = new StringBuilder("M ").Append(n);
                        using var body = new MemoryStream();
                        for (int i = 0; i < n; i++)
                        {
                            if (wrongNode)
                            {
                                header.Append(" W");
                                continue;
                            }
                            if (Store.TryGetValue(KeyOf(namespaceBytes, keys[i]), out byte[]? value))
                            {
                                header.Append(' ').Append(value.Length);
                                body.Write(value);
                            }
                            else
                            {
                                header.Append(" -");
                            }
                        }
                        header.Append(tag).Append('\n');
                        await Wire.WriteAsync(stream, header.ToString());
                        await stream.WriteAsync(body.ToArray());
                        break;
                    }
                    case "o":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        int n = int.Parse(parts[2], CultureInfo.InvariantCulture);
                        var keyLens = new int[n];
                        var valueLens = new int[n];
                        for (int i = 0; i < n; i++)
                        {
                            keyLens[i] = int.Parse(parts[3 + i * 2], CultureInfo.InvariantCulture);
                            valueLens[i] = int.Parse(parts[4 + i * 2], CultureInfo.InvariantCulture);
                        }
                        int fixedFieldCount = 3 + n * 2;
                        int ttlFieldCount = parts.Length - fixedFieldCount - (tagged ? 1 : 0);
                        long ttlSeconds = ttlFieldCount > 0
                            ? long.Parse(parts[fixedFieldCount], CultureInfo.InvariantCulture)
                            : 0;
                        var keys = new byte[n][];
                        var values = new byte[n][];
                        for (int i = 0; i < n; i++)
                        {
                            keys[i] = await Wire.ReadExactlyAsync(stream, keyLens[i]);
                            values[i] = await Wire.ReadExactlyAsync(stream, valueLens[i]);
                        }
                        int multiSetRequestNumber = Interlocked.Increment(ref _multiSetRequestCount);
                        Interlocked.Add(ref _multiSetKeyCount, n);
                        // issue #222: namespace + every key's and value's
                        // bytes — the same total MultiSetChunkedAsync's
                        // cumulative bound tracks, minus its header
                        // allowance.
                        _multiSetFrameBytes.Enqueue(
                            namespaceBytes.Length + keys.Sum(k => (long)k.Length) + values.Sum(v => (long)v.Length));
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #411: frame consumed (stream stays
                        // well-formed), connection then dropped instead of
                        // answered — see FailMultiSetFromRequestOnward's
                        // doc comment.
                        if (multiSetRequestNumber >= _failMultiSetFromRequest || TakeOne(ref _failMultiSets))
                        {
                            return;
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }

                        if (_multiSetDelayMillis > 0)
                        {
                            await Task.Delay(_multiSetDelayMillis);
                        }
                        bool wrongNode = TakeWrongNode();
                        var header = new StringBuilder("O ").Append(n);
                        for (int i = 0; i < n; i++)
                        {
                            if (wrongNode)
                            {
                                header.Append(" W");
                            }
                            else
                            {
                                string storeKey = KeyOf(namespaceBytes, keys[i]);
                                Store[storeKey] = values[i];
                                _ttls[storeKey] = ttlSeconds;
                                header.Append(" S");
                            }
                        }
                        header.Append(tag).Append('\n');
                        await Wire.WriteAsync(stream, header.ToString());
                        break;
                    }
                    // issue #106: c/F never have a legacy uppercase
                    // counterpart (they postdate namespaces) and are
                    // never key-addressed, so — unlike g/s/d above —
                    // there is no wrong-node injection here; W is never a
                    // valid reply to either. FailClearOnce() is this
                    // mock's stand-in for a node that fails a clear at
                    // the connection level (closing instead of replying),
                    // for the client's fan-out-and-retry to react to.
                    case "c":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        Interlocked.Increment(ref _clearRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeOne(ref _failClearReplies))
                        {
                            return;
                        }
                        // Mirrors KeyOf(byte[], byte[])'s "ns:" store-key
                        // convention: the empty namespace shares the plain
                        // (unnamespaced) keyspace, so dropping it here must
                        // spare every "ns:"-prefixed entry, and dropping a
                        // named namespace must spare everything else.
                        string? prefix = namespaceBytes.Length == 0
                            ? null
                            : $"ns:{Convert.ToBase64String(namespaceBytes)}:";
                        foreach (string storeKey in Store.Keys)
                        {
                            bool inThisNamespace = prefix is null
                                ? !storeKey.StartsWith("ns:", StringComparison.Ordinal)
                                : storeKey.StartsWith(prefix, StringComparison.Ordinal);
                            if (inThisNamespace)
                            {
                                Store.TryRemove(storeKey, out _);
                            }
                        }
                        await Wire.WriteAsync(stream, $"C{tag}\n");
                        break;
                    }
                    // issue #825 — `t <ns-len> <key-len>[ <ttl>][ G][ <tag>]\n`,
                    // always namespaced. A miss answers `N` and never
                    // creates the key; ttl 0 expires the entry at once; no
                    // ttl field removes the TTL. Without `G` the reply is
                    // `S`; with it `V <len>[ <ttl-now-in-effect>][ <tag>]`.
                    case "t":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        byte[] key = await Wire.ReadExactlyAsync(stream, int.Parse(parts[2]));
                        _touchFrames.Enqueue(string.Join(' ', parts));
                        if (_rejectTouch)
                        {
                            // A delay holds the rejection too, so a test
                            // can pipeline a request behind it first.
                            if (_touchDelayMillis > 0) await Task.Delay(_touchDelayMillis);
                            await Wire.WriteAsync(stream, _rejectTouchReply.Replace("{tag}", tag));
                            return;
                        }
                        long? ttlSeconds = null;
                        bool withValue = false;
                        for (int i = 3; i < parts.Length - (tagged ? 1 : 0); i++)
                        {
                            if (parts[i] == "G") withValue = true;
                            else ttlSeconds = long.Parse(parts[i], CultureInfo.InvariantCulture);
                        }
                        if (_touchDelayMillis > 0) await Task.Delay(_touchDelayMillis);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeWrongNode())
                        {
                            await Wire.WriteAsync(stream, $"W{tag}\n");
                            break;
                        }
                        string storeKey = KeyOf(namespaceBytes, key);
                        if (!Store.TryGetValue(storeKey, out byte[]? existing))
                        {
                            await Wire.WriteAsync(stream, $"N{tag}\n");
                            break;
                        }
                        if (ttlSeconds == 0)
                        {
                            Store.TryRemove(storeKey, out _);
                            _ttls.TryRemove(storeKey, out _);
                        }
                        else
                        {
                            _ttls[storeKey] = ttlSeconds ?? 0;
                        }
                        if (TakeOne(ref _failTouchAfterApplyReplies))
                        {
                            return; // applied, but the ack never arrives
                        }
                        if (!withValue)
                        {
                            await Wire.WriteAsync(stream, $"S{tag}\n");
                        }
                        else
                        {
                            string ttlField = ttlSeconds is > 0 ? $" {ttlSeconds}" : "";
                            await Wire.WriteAsync(stream, $"V {existing.Length}{ttlField}{tag}\n");
                            await stream.WriteAsync(existing);
                        }
                        break;
                    }
                    // issue #871 — batched touch: `y <ns-len> <n> <key-len-1>
                    // ... <key-len-n> [<ttl>] [G] [<tag>]`, always
                    // namespaced. One TTL for the whole batch; no ttl field
                    // removes the TTL, 0 expires the keys at once. Plain:
                    // `Y <n> S|N|W ...`; with `G`: `m`'s `M` reply for the
                    // keys touched. Like `m`/`o`, TakeWrongNode() answers
                    // the whole frame `W`.
                    case "y":
                    {
                        byte[] namespaceBytes = await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                        int n = int.Parse(parts[2], CultureInfo.InvariantCulture);
                        var keys = new byte[n][];
                        for (int i = 0; i < n; i++)
                        {
                            keys[i] = await Wire.ReadExactlyAsync(stream, int.Parse(parts[3 + i], CultureInfo.InvariantCulture));
                        }
                        long? ttlSeconds = null;
                        bool withValue = false;
                        for (int i = 3 + n; i < parts.Length - (tagged ? 1 : 0); i++)
                        {
                            if (parts[i] == "G") withValue = true;
                            else ttlSeconds = long.Parse(parts[i], CultureInfo.InvariantCulture);
                        }
                        int multiTouchRequestNumber = Interlocked.Increment(ref _multiTouchRequestCount);
                        _multiTouchFrames.Enqueue(new MultiTouchFrame(
                            Encoding.UTF8.GetString(namespaceBytes),
                            keys.Select(k => Encoding.UTF8.GetString(k)).ToArray(), ttlSeconds, withValue));
                        if (_rejectTouch || _rejectMultiTouch)
                        {
                            await Wire.WriteAsync(stream, _rejectTouchReply.Replace("{tag}", tag));
                            return;
                        }
                        if (_touchDelayMillis > 0) await Task.Delay(_touchDelayMillis);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        if (multiTouchRequestNumber >= _failMultiTouchFromRequest)
                        {
                            return;
                        }
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        bool wrongNode = TakeWrongNode();
                        var tokens = new List<string>(n);
                        var hits = new List<byte[]?>(n);
                        for (int i = 0; i < n; i++)
                        {
                            if (wrongNode)
                            {
                                tokens.Add("W");
                                hits.Add(null);
                                continue;
                            }
                            string storeKey = KeyOf(namespaceBytes, keys[i]);
                            if (!Store.TryGetValue(storeKey, out byte[]? existing))
                            {
                                tokens.Add(withValue ? "-" : "N");
                                hits.Add(null);
                                continue;
                            }
                            if (ttlSeconds == 0)
                            {
                                Store.TryRemove(storeKey, out _);
                                _ttls.TryRemove(storeKey, out _);
                            }
                            else
                            {
                                _ttls[storeKey] = ttlSeconds ?? 0;
                            }
                            tokens.Add(withValue ? existing.Length.ToString(CultureInfo.InvariantCulture) : "S");
                            hits.Add(withValue ? existing : null);
                        }
                        if (TakeOne(ref _failTouchAfterApplyReplies))
                        {
                            return; // applied, but the ack never arrives
                        }
                        int badCount = Interlocked.Exchange(ref _multiTouchBadCount, -1);
                        if (badCount >= 0)
                        {
                            while (tokens.Count > badCount)
                            {
                                tokens.RemoveAt(tokens.Count - 1);
                                hits.RemoveAt(hits.Count - 1);
                            }
                            while (tokens.Count < badCount)
                            {
                                tokens.Add(withValue ? "-" : "N");
                                hits.Add(null);
                            }
                        }
                        var reply = new StringBuilder(withValue ? "M " : "Y ").Append(tokens.Count);
                        foreach (string token in tokens) reply.Append(' ').Append(token);
                        reply.Append(tag).Append('\n');
                        await Wire.WriteAsync(stream, reply.ToString());
                        foreach (byte[]? hit in hits)
                        {
                            if (hit is not null) await stream.WriteAsync(hit);
                        }
                        break;
                    }
                    case "F":
                    {
                        Interlocked.Increment(ref _clearAllRequestCount);
                        if (_silent)
                        {
                            break; // half-open: frame consumed, never answered
                        }
                        // issue #125: answered before any other
                        // failure-injection check — a retryable-status test
                        // doesn't need to reason about interaction with the
                        // rest of this mock's hooks.
                        if (TakeOne(ref _retryableReplies))
                        {
                            await Wire.WriteAsync(stream, $"R{tag}\n");
                            break;
                        }
                        if (TakeOne(ref _failClearReplies))
                        {
                            return;
                        }
                        Store.Clear();
                        await Wire.WriteAsync(stream, $"C{tag}\n");
                        break;
                    }
                    default:
                        return;
                }
            }
        }
        catch (Exception)
        {
            // Connection closed — normal end of a mock session.
        }
        finally
        {
            _clients.TryRemove(client, out _);
            client.Close();
        }
    }

    private static bool TakeOne(ref int counter)
    {
        while (true)
        {
            int pending = counter;
            if (pending == 0) return false;
            if (Interlocked.CompareExchange(ref counter, pending - 1, pending) == pending)
            {
                return true;
            }
        }
    }

    private bool TakeMalformedValue()
    {
        while (true)
        {
            int pending = _malformedValueReplies;
            if (pending == 0) return false;
            if (Interlocked.CompareExchange(ref _malformedValueReplies, pending - 1, pending) == pending)
            {
                return true;
            }
        }
    }

    private bool TakeWrongNode()
    {
        while (true)
        {
            int pending = _wrongNodeReplies;
            if (pending == 0) return false;
            if (Interlocked.CompareExchange(ref _wrongNodeReplies, pending - 1, pending) == pending)
            {
                return true;
            }
        }
    }
}

public sealed class MockDiscovery : IDisposable
{
    public volatile bool WarmingUp;

    /// <summary>Every accepted connection, including the client's
    /// bootstrap one — lets a test count the refreshes a client actually
    /// ran.</summary>
    public int ConnectionCount => _connectionCount;
    private int _connectionCount;

    /// <summary>When positive, every <c>L</c> after the first
    /// connection's is answered only after this many milliseconds — a
    /// discovery server that is slow once the client is up, so a test can
    /// tell N serialized refreshes (N delays) from one shared refresh.</summary>
    public volatile int LaterListDelayMillis;

    private readonly TcpListener _listener;
    private readonly int _replication;
    private volatile IReadOnlyList<(string Name, string Address)> _nodes;
    // SDK proxy mode (issue #122): the roster `Q` serves — separate from
    // _nodes (what `L` serves), since a proxy is a different kind of
    // registration on the wire (Y, not J/P) even though a mock "proxy" is
    // just a MockNode like any other.
    private volatile IReadOnlyList<(string Name, string Address)> _proxies =
        Array.Empty<(string, string)>();

    /// <summary>When set, every accepted connection is wrapped in an
    /// <see cref="SslStream"/> presenting this certificate before the
    /// protocol loop runs — the way <see cref="MockNode"/> does — for
    /// clusters whose client dials discovery over TLS too.</summary>
    private readonly X509Certificate2? _serverCertificate;

    public MockDiscovery(
        IReadOnlyList<(string Name, string Address)> nodes, int replication = 1,
        X509Certificate2? serverCertificate = null)
    {
        _nodes = nodes;
        _serverCertificate = serverCertificate;
        _replication = replication;
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        _ = AcceptLoopAsync();
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void SetNodes(IReadOnlyList<(string Name, string Address)> nodes) => _nodes = nodes;

    /// <summary>SDK proxy mode: replaces the roster `Q` serves — lets a
    /// test change which proxies discovery knows about mid-test (e.g. a
    /// reconnect-failover test dropping a dead one), mirroring
    /// <see cref="SetNodes"/>.</summary>
    public void SetProxies(IReadOnlyList<(string Name, string Address)> proxies) => _proxies = proxies;

    /// <summary>When set, an L request gets this exact text instead of
    /// the normally generated frame — for tests that need to claim
    /// things about the node list a real registry couldn't (an
    /// over-the-cap count, a malformed header, an entry whose declared
    /// length would blow the aggregate response cap) without actually
    /// having to hold that much node data in memory.</summary>
    public string? RawListResponse { get; set; }

    public void Dispose() => _listener.Stop();

    private async Task AcceptLoopAsync()
    {
        try
        {
            while (true)
            {
                TcpClient client = await _listener.AcceptTcpClientAsync();
                Interlocked.Increment(ref _connectionCount);
                _ = ServeAsync(client);
            }
        }
        catch (Exception)
        {
            // Listener stopped — normal shutdown.
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        try
        {
            Stream stream = client.GetStream();
            if (_serverCertificate is not null)
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: false);
                await ssl.AuthenticateAsServerAsync(_serverCertificate, clientCertificateRequired: false,
                    checkCertificateRevocation: false);
                stream = ssl;
            }
            while (true)
            {
                string[] parts = (await Wire.ReadLineAsync(stream)).Split(' ');
                if (parts[0] == "A")
                {
                    await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                    await Wire.WriteAsync(stream, "Od\n");
                }
                else if (parts[0] == "L")
                {
                    if (WarmingUp)
                    {
                        await Wire.WriteAsync(stream, "B\n");
                        return;
                    }
                    if (RawListResponse is not null)
                    {
                        await Wire.WriteAsync(stream, RawListResponse);
                        return;
                    }
                    int delay = _connectionCount > 1 ? LaterListDelayMillis : 0;
                    if (delay > 0) await Task.Delay(delay);
                    IReadOnlyList<(string Name, string Address)> snapshot = _nodes;
                    var frame = new StringBuilder($"N {snapshot.Count} {_replication}\n");
                    foreach (var (name, address) in snapshot)
                    {
                        frame.Append($"{name.Length} {address.Length}\n{name}{address}\n");
                    }
                    await Wire.WriteAsync(stream, frame.ToString());
                }
                else if (parts[0] == "Q")
                {
                    // SDK proxy mode (issue #122): same startup-grace `B`
                    // and entry shape as `L`, but no replication field —
                    // a proxy owns every key, so R means nothing to it.
                    if (WarmingUp)
                    {
                        await Wire.WriteAsync(stream, "B\n");
                        return;
                    }
                    IReadOnlyList<(string Name, string Address)> snapshot = _proxies;
                    var frame = new StringBuilder($"N {snapshot.Count}\n");
                    foreach (var (name, address) in snapshot)
                    {
                        frame.Append($"{name.Length} {address.Length}\n{name}{address}\n");
                    }
                    await Wire.WriteAsync(stream, frame.ToString());
                }
                else
                {
                    return;
                }
            }
        }
        catch (Exception)
        {
            // Connection closed — normal end of a mock session.
        }
        finally
        {
            client.Close();
        }
    }
}

/// <summary>
/// D1 test support: throwaway self-signed TLS certificates, generated
/// entirely with the BCL's own <see cref="CertificateRequest"/> API — no
/// external TLS/crypto test dependency this SDK doesn't otherwise need,
/// and no dependency on an external `openssl`/`keytool`-style binary
/// being on PATH. Each certificate is self-signed and used as its own
/// trust anchor, mirroring how a real deployment's private CA is passed
/// to <c>Options.Ca</c>.
/// </summary>
internal static class Tls
{
    /// <summary>Builds a self-signed certificate for <paramref
    /// name="commonName"/> whose Subject Alternative Name is exactly
    /// <paramref name="sanDnsName"/> (if set) and/or <paramref
    /// name="sanIpAddress"/> (if set) — these are exactly what .NET's
    /// hostname verification (issue D1) checks the connected-to host
    /// against.</summary>
    internal static X509Certificate2 GenerateSelfSigned(
        string commonName, string? sanDnsName = null, IPAddress? sanIpAddress = null)
    {
        using RSA rsa = RSA.Create(2048);
        var request = new CertificateRequest(
            $"CN={commonName}", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);

        var sanBuilder = new SubjectAlternativeNameBuilder();
        if (sanDnsName is not null) sanBuilder.AddDnsName(sanDnsName);
        if (sanIpAddress is not null) sanBuilder.AddIpAddress(sanIpAddress);
        request.CertificateExtensions.Add(sanBuilder.Build());
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));

        X509Certificate2 cert = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(3650));

        // Round-tripped through a PFX export/import: a certificate fresh
        // off CreateSelfSigned carries an *ephemeral* private key that
        // SslStream's server-side AuthenticateAsServerAsync can't
        // reliably use on every platform — re-importing gives it a normal
        // (if still in-memory/exportable) key.
        return X509CertificateLoader.LoadPkcs12(
            cert.Export(X509ContentType.Pfx), password: null,
            X509KeyStorageFlags.Exportable);
    }

    /// <summary>A private CA's usual shape: a self-signed root, an
    /// intermediate it issued, and a server leaf (for <paramref
    /// name="sanIpAddress"/>) the intermediate issued. The leaf carries
    /// its private key; the root and intermediate are returned without
    /// theirs, as a server would hold them.</summary>
    internal static (X509Certificate2 Root, X509Certificate2 Intermediate, X509Certificate2 Leaf) GenerateChain(
        IPAddress sanIpAddress, string rootName = "nanocached test root",
        string[]? leafExtendedKeyUsages = null)
    {
        using RSA rootKey = RSA.Create(2048);
        var rootRequest = new CertificateRequest(
            $"CN={rootName}", rootKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        rootRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        rootRequest.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        rootRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(rootRequest.PublicKey, false));
        DateTimeOffset notBefore = DateTimeOffset.UtcNow.AddDays(-1);
        DateTimeOffset notAfter = DateTimeOffset.UtcNow.AddDays(3650);
        using X509Certificate2 rootWithKey = rootRequest.CreateSelfSigned(notBefore, notAfter);

        using RSA intermediateKey = RSA.Create(2048);
        var intermediateRequest = new CertificateRequest(
            $"CN={rootName} intermediate", intermediateKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        intermediateRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, true, 0, true));
        intermediateRequest.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        intermediateRequest.CertificateExtensions.Add(
            new X509SubjectKeyIdentifierExtension(intermediateRequest.PublicKey, false));
        intermediateRequest.CertificateExtensions.Add(
            X509AuthorityKeyIdentifierExtension.CreateFromCertificate(rootWithKey, true, false));
        using X509Certificate2 intermediateWithKey = intermediateRequest
            .Create(rootWithKey, notBefore, notAfter.AddDays(-1), Serial(2))
            .CopyWithPrivateKey(intermediateKey);

        using RSA leafKey = RSA.Create(2048);
        var leafRequest = new CertificateRequest(
            $"CN={sanIpAddress}", leafKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var san = new SubjectAlternativeNameBuilder();
        san.AddIpAddress(sanIpAddress);
        leafRequest.CertificateExtensions.Add(san.Build());
        leafRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        leafRequest.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        // null = serverAuth (a normal server certificate); an empty array =
        // no extended key usage extension at all (valid for any use).
        string[] ekuOids = leafExtendedKeyUsages ?? new[] { "1.3.6.1.5.5.7.3.1" };
        if (ekuOids.Length > 0)
        {
            var ekus = new OidCollection();
            foreach (string oid in ekuOids) ekus.Add(new Oid(oid));
            leafRequest.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(ekus, false));
        }
        leafRequest.CertificateExtensions.Add(
            X509AuthorityKeyIdentifierExtension.CreateFromCertificate(intermediateWithKey, true, false));
        using X509Certificate2 leafWithKey = leafRequest
            .Create(intermediateWithKey, notBefore, notAfter.AddDays(-2), Serial(3))
            .CopyWithPrivateKey(leafKey);

        // Same PFX round trip as GenerateSelfSigned, for the same reason.
        X509Certificate2 leaf = X509CertificateLoader.LoadPkcs12(
            leafWithKey.Export(X509ContentType.Pfx), password: null, X509KeyStorageFlags.Exportable);
        X509Certificate2 root = X509CertificateLoader.LoadCertificate(rootWithKey.Export(X509ContentType.Cert));
        X509Certificate2 intermediate = X509CertificateLoader.LoadCertificate(
            intermediateWithKey.Export(X509ContentType.Cert));
        return (root, intermediate, leaf);
    }

    private static byte[] Serial(byte value) => new byte[] { 0x01, value };

    /// <summary>Writes just the public certificate (no private key) as a
    /// PEM file — the same shape <c>Options.Ca</c> expects from a real
    /// private CA's root certificate.</summary>
    internal static string WritePemCertificate(X509Certificate2 certificate)
    {
        string path = Path.Combine(Path.GetTempPath(), $"nanocached-test-ca-{Guid.NewGuid():N}.pem");
        File.WriteAllText(path, certificate.ExportCertificatePem());
        return path;
    }
}

internal static class Wire
{
    internal static async Task<string> ReadLineAsync(Stream stream)
    {
        var line = new StringBuilder();
        var single = new byte[1];
        while (true)
        {
            await stream.ReadExactlyAsync(single);
            if (single[0] == (byte)'\n') return line.ToString();
            line.Append((char)single[0]);
        }
    }

    internal static async Task<byte[]> ReadExactlyAsync(Stream stream, int length)
    {
        var data = new byte[length];
        await stream.ReadExactlyAsync(data);
        return data;
    }

    internal static Task WriteAsync(Stream stream, string text) =>
        stream.WriteAsync(Encoding.ASCII.GetBytes(text)).AsTask();

    private static readonly object DeadPortLock = new();
    private static readonly HashSet<int> HandedOutPorts = new();
    private static int _nextDeadPort = 20000;

    /// <summary>
    /// A loopback port nothing in this process will listen on: the address
    /// of a dead node, or of one the test itself revives later.
    ///
    /// Taken from 20000-20999, below the range listen(0) draws from (Linux
    /// 32768-60999, macOS 49152-65535). A bound-and-released port 0 is not
    /// enough: xUnit runs test classes in parallel and every mock listens on
    /// port 0, so a mock another test starts can land on the released port
    /// before this test dials it, and the "dead" address then answers as a
    /// live discovery server or node (CI once failed
    /// RefreshPurgesCooldownsForDepartedAddresses with "no longer
    /// identifies as a cache node"). Each candidate is bind-probed
    /// (something else on the machine may hold it) and recorded, so two
    /// calls in one run never return the same port.
    /// </summary>
    internal static int DeadNodePort()
    {
        lock (DeadPortLock)
        {
            for (int tried = 0; tried < 1000; tried++)
            {
                int candidate = _nextDeadPort;
                _nextDeadPort = candidate == 20999 ? 20000 : candidate + 1;
                if (HandedOutPorts.Contains(candidate)) continue;
                var listener = new TcpListener(IPAddress.Loopback, candidate);
                try
                {
                    listener.Start();
                }
                catch (SocketException)
                {
                    continue;
                }
                listener.Stop();
                HandedOutPorts.Add(candidate);
                return candidate;
            }
        }
        throw new InvalidOperationException("no free port in 20000-20999 for a dead mock node");
    }
}
