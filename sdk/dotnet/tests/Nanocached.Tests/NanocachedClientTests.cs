using System.Net;
using System.Reflection;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Xunit;

namespace Nanocached.Tests;

/// <summary>Tests that dial a node share process-wide settings with tests that
/// change them: <c>Identify.ConnectDeadline</c> and
/// <c>NanocachedClient.MaxConcurrentDials</c> are statics, and several tests
/// shorten them for a while. xUnit runs different test classes in parallel,
/// so a test that shortened the deadline to 100 ms made a dial in another
/// class (one whose mock answers after 300 ms) time out and fail. Every
/// class that dials, and so every class that can see or change those
/// statics, belongs to this one collection and so runs one test at a
/// time.</summary>
public static class DialSettings
{
    public const string CollectionName = "process-wide dial settings";
}

[Collection(DialSettings.CollectionName)]
public class NanocachedClientTests
{
    private static readonly string[] Names =
    {
        "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
        "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
    };

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static NanocachedClient.Options SingleAddress(string host, int port) =>
        new() { Addresses = { (host, port) } };

    private static NanocachedClient.Options ManyAddresses(params (string Host, int Port)[] addresses)
    {
        var options = new NanocachedClient.Options();
        foreach (var address in addresses) options.Addresses.Add(address);
        return options;
    }

    private static async Task<string> CaptureStderrAsync(Func<Task> action)
    {
        TextWriter original = Console.Error;
        var captured = new StringWriter();
        Console.SetError(captured);
        try
        {
            await action();
        }
        finally
        {
            Console.SetError(original);
        }
        return captured.ToString();
    }

    private static int CountOccurrences(string haystack, string needle) =>
        haystack.Split(needle, StringSplitOptions.None).Length - 1;

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"timed out waiting for {what}");
            await Task.Delay(5);
        }
    }

    // ── 単一ノード ────────────────────────────────────────────────

    [Fact]
    public async Task RoundTripsSetGetDelete()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("greeting", "hello");
        Assert.Equal("hello", await client.GetAsync("greeting"));
        Assert.Equal(Bytes("hello"), await client.GetBytesAsync("greeting"));
        Assert.True(await client.DeleteAsync("greeting"));
        Assert.Null(await client.GetAsync("greeting"));
        Assert.Null(await client.GetBytesAsync("greeting"));
        Assert.False(await client.DeleteAsync("greeting"));
        Assert.Equal(1, client.Replication);
    }

    [Fact]
    public async Task GetBytesRoundTripsRawByteValues()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        byte[] value = { 0, 1, 2, 254, 255 };
        await client.SetAsync(Bytes("k"), value);
        Assert.Equal(value, await client.GetBytesAsync("k"));
        Assert.Equal(value, await client.GetBytesAsync(Bytes("k")));
    }

    [Fact]
    public async Task GetRejectsANonUtf8ValueButGetBytesReturnsItRaw()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        byte[] invalid = { 0xFF, 0xFE, 0x00 };
        node.Store[MockNode.KeyOf(Bytes("bad"))] = invalid;

        await Assert.ThrowsAsync<DecoderFallbackException>(() => client.GetAsync("bad"));
        Assert.Equal(invalid, await client.GetBytesAsync("bad"));
    }

    [Fact]
    public async Task TtlZeroMeansNoExpiryAndNegativeTtlIsRejectedSynchronously()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v", 60);
        await client.SetAsync("no-expiry", "v"); // ttlSeconds defaults to 0
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => client.SetAsync(Bytes("k"), Bytes("v"), -1));
        // The rejected set must not have poisoned the connection.
        Assert.Equal("v", await client.GetAsync("k"));
    }

    // Audit finding D2: an empty key, or a key+value pair large enough to
    // risk the server's MAX_REQUEST_SIZE (src/server.rs, 1 MiB), must be
    // rejected synchronously (into the returned Task, before any bytes
    // reach the connection) — exactly like the ttlSeconds check above.
    [Fact]
    public async Task RejectsEmptyKeysOnGetSetDelete()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        byte[] emptyKey = Array.Empty<byte>();
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetAsync(emptyKey));
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetBytesAsync(emptyKey));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SetAsync(emptyKey, Bytes("v")));
        await Assert.ThrowsAsync<ArgumentException>(() => client.DeleteAsync(emptyKey));
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetAsync(""));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SetAsync("", "v"));
        await Assert.ThrowsAsync<ArgumentException>(() => client.DeleteAsync(""));

        // Rejected client-side, before any request frame — no second
        // connection beyond the initial ConnectAsync() above.
        Assert.Equal(1, node.ConnectionCount);
    }

    [Fact]
    public async Task RejectsOversizeKeyOrKeyPlusValueBeforeTouchingTheConnection()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        // Warm the connection up first so ConnectionCount below only
        // reflects that, not the rejections.
        await client.SetAsync("warm", "up");
        int connectionsBeforeRejections = node.ConnectionCount;

        byte[] oversizeKey = new byte[1024 * 1024];
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.GetAsync(oversizeKey));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.DeleteAsync(oversizeKey));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.SetAsync(oversizeKey, Bytes("v")));

        // A modest key with a value large enough to push key+value over
        // the limit must be rejected too.
        byte[] smallKey = Bytes("k");
        byte[] oversizeValue = new byte[1024 * 1024];
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.SetAsync(smallKey, oversizeValue));

        Assert.Equal(connectionsBeforeRejections, node.ConnectionCount);
        Assert.Equal("up", await client.GetAsync("warm"));
    }

    [Fact]
    public async Task PipelinesConcurrentRequestsOnOneConnection()
    {
        // Same shape as the TypeScript SDK's own pipelining test: N
        // concurrent requests on a single connection, each independently
        // verified to round-trip its own value (request pipelining) — a
        // bug in matching responses to the right caller in send order
        // would show up as swapped or wrong values here.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        const int n = 20;
        await Task.WhenAll(Enumerable.Range(0, n).Select(i => client.SetAsync($"key-{i}", $"value-{i}")));

        string?[] values = await Task.WhenAll(Enumerable.Range(0, n).Select(i => client.GetAsync($"key-{i}")));
        for (int i = 0; i < n; i++)
        {
            Assert.Equal($"value-{i}", values[i]);
        }
    }

    [Fact]
    public async Task Authenticates()
    {
        using var node = new MockNode(requiredSecret: "s3cret");

        using (NanocachedClient client = await NanocachedClient.ConnectAsync(
                   new NanocachedClient.Options { Addresses = { ("127.0.0.1", node.Port) }, AuthSecret = "s3cret" }))
        {
            await client.SetAsync("k", "v");
            Assert.Equal("v", await client.GetAsync("k"));
        }

        // Both shapes are matchable as AuthenticationFailedException
        // (issue #47 item 5), not just by message.
        AuthenticationFailedException missing = await Assert.ThrowsAsync<AuthenticationFailedException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port)));
        Assert.Contains("requires authentication", missing.Message);

        AuthenticationFailedException wrong = await Assert.ThrowsAsync<AuthenticationFailedException>(
            () => NanocachedClient.ConnectAsync(
                new NanocachedClient.Options { Addresses = { ("127.0.0.1", node.Port) }, AuthSecret = "wrong" }));
        Assert.Contains("authentication failed", wrong.Message);
    }

    [Fact]
    public async Task EmptyAuthSecretBehavesAsNoSecret()
    {
        // Regression: AuthSecret = "" used to be sent literally, reaching
        // the wire as an explicit zero-length secret ("A 0\n") — which a
        // real server rejects (and this mock's `secret.Length > 0` check
        // mirrors) as EmptySecret and closes the connection without
        // replying, turning what should be "no auth configured" into an
        // opaque AuthenticationFailedException/ConnectionLostException.
        // An empty AuthSecret must behave exactly like a null one.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new NanocachedClient.Options { Addresses = { ("127.0.0.1", node.Port) }, AuthSecret = "" });

        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
    }

    [Fact]
    public async Task WrongNodePropagatesInSingleMode()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        node.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(() => client.GetAsync("k"));
    }

    [Fact]
    public async Task RejectsUseAfterClose()
    {
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        client.Close();
        client.Close(); // idempotent
        Assert.True(client.IsClosed);
        await Assert.ThrowsAsync<AlreadyClosedException>(() => client.GetAsync("k"));
    }

    // Audit finding D4: Close() cancelled `_lifetime` but never disposed
    // it, leaking the CancellationTokenSource. Reflection is the only way
    // to reach the private field; disposal is observed indirectly by the
    // ObjectDisposedException a disposed CancellationTokenSource's own
    // members throw.
    [Fact]
    public async Task CloseDisposesTheLifetimeCancellationTokenSource()
    {
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        FieldInfo lifetimeField = typeof(NanocachedClient)
            .GetField("_lifetime", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var lifetime = (CancellationTokenSource)lifetimeField.GetValue(client)!;

        client.Close();

        Assert.Throws<ObjectDisposedException>(() => lifetime.Token);
    }

    [Fact]
    public async Task WarnsOnceWhenCloseIsCalledASecondTime()
    {
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        string output = await CaptureStderrAsync(async () =>
        {
            client.Close();
            client.Close();
            await Task.CompletedTask;
        });

        Assert.Equal(
            1, CountOccurrences(output, "nanocached: close() called again on an already-closed client"));
    }

    [Fact]
    public async Task WarnsWhenConnectAsyncIsCalledAgainForAStillOpenSingleAddress()
    {
        using var node = new MockNode();
        using NanocachedClient first = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedClient? second = null;
        string output = await CaptureStderrAsync(async () =>
        {
            second = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        });

        using (second)
        {
            Assert.Contains(
                $"nanocached: connect() called for 127.0.0.1:{node.Port} while a previous connection "
                + "to it is still open — was close() forgotten?",
                output);
        }
    }

    [Fact]
    public async Task DoesNotWarnAboutAForgottenCloseForMultiAddressConfigs()
    {
        // Legitimate concurrent clients against the same discovery replica
        // must not false-positive (issue #12).
        using var node = new MockNode();
        using var discovery = new MockDiscovery(new[] { (Names[0], node.Address) });
        int dead = Wire.DeadNodePort();

        using NanocachedClient first = await NanocachedClient.ConnectAsync(
            ManyAddresses(("127.0.0.1", dead), ("127.0.0.1", discovery.Port)));

        NanocachedClient? second = null;
        string output = await CaptureStderrAsync(async () =>
        {
            second = await NanocachedClient.ConnectAsync(
                ManyAddresses(("127.0.0.1", dead), ("127.0.0.1", discovery.Port)));
        });

        using (second)
        {
            Assert.DoesNotContain("forgotten", output);
        }
    }

    // ── 遅延再接続と keep-alive ───────────────────────────────────

    [Fact]
    public async Task AMalformedValueLengthPoisonsTheConnectionAndRetriesTransparently()
    {
        // Regression for issue #8: a garbage V header must be
        // connection-classified so the built-in redial-and-retry-once
        // makes the same call succeed, never serving stray bytes.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.AnswerMalformedValueOnce();
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task AnIncrBodyWithASignOrWhitespaceIsRejectedAsAProtocolError()
    {
        // Tenth-pass follow-up (2026-09-04): every wire integer is parsed
        // with NumberStyles.None (the incr body: AllowLeadingSign, for a
        // negative counter) and the invariant culture, matching the
        // encode side and the node's own digits-only grammar. The default
        // int/long.TryParse accepted a leading `+`, surrounding whitespace
        // and thousands-free but culture-dependent forms.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("n", "1");
        Assert.Equal(2L, await client.IncrAsync("n", 1));

        // issue #462: every rejected shape a wire integer must reject —
        // leading '+', leading/trailing whitespace, '_' digit grouping,
        // an exponent, and the empty body.
        foreach (string body in new[] { "+3", " 4", "4 ", "1_000", "1e2", "" })
        {
            node.AnswerIncrBodyOnce(body);
            await Assert.ThrowsAsync<ConnectionLostException>(() => client.IncrAsync("n", 1));
        }

        // A plain negative body is still a number, and leading zeros are
        // allowed (the node's own grammar imposes no such restriction).
        node.AnswerIncrBodyOnce("-5");
        Assert.Equal(-5L, await client.IncrAsync("n", 1));

        node.AnswerIncrBodyOnce("007");
        Assert.Equal(7L, await client.IncrAsync("n", 1));
    }

    [Fact]
    public async Task AWireLengthWithALeadingPlusSignOrOtherNonDigitsPoisonsTheConnection()
    {
        // issue #462: the V length field (and every other non-counter
        // wire integer, all parsed the same way) must reject a leading
        // '+', leading/trailing whitespace, '_' digit grouping, and an
        // exponent — never silently coerce "+5" into 5 — poisoning the
        // connection exactly like the generic-garbage case
        // AMalformedValueLengthPoisonsTheConnectionAndRetriesTransparently
        // above, so the built-in redial-and-retry-once heals it.
        //
        // " 5" and "5 " are the important cases here: ReadLineAsync used
        // to call a blanket .Trim() on the whole response header line,
        // which silently absorbed leading/trailing whitespace padding a
        // malicious server put around the line's first/last field before
        // Split(' ') and int.TryParse(NumberStyles.None) ever saw it —
        // e.g. "V 5 \n" parsed as a clean length of 5 instead of being
        // rejected. ReadLineAsync now strips only the one mandatory
        // delimiter space right after the marker, never more, so this
        // padding reaches Split/TryParse intact and is rejected exactly
        // like any other non-digit byte.
        foreach (string body in new[] { "+5", " 5", "5 ", "1_000", "1e2", "" })
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

            await client.SetAsync("k", "v");
            node.AnswerMalformedValueOnce(body);
            Assert.Equal("v", await client.GetAsync("k"));
            Assert.Equal(2, node.ConnectionCount);
        }
    }

    [Fact]
    public async Task AHeaderWithNoSpaceAfterTheMarkerPoisonsTheConnection()
    {
        // The space after the marker is mandatory: `V1\nx` is not the
        // one-byte hit `V 1\nx`. It poisons the connection like any other
        // malformed header, and the idempotent get is retried on a new one.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.AnswerRawToGetOnce("V1\nx");
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task AMismatchedResponseKindPoisonsTheConnection()
    {
        // A well-formed response of the wrong kind (`S` answering a G)
        // means the request/response streams are off by one; reusing the
        // connection would answer every later request with the previous
        // one's response. The mismatch poisons the connection, and the
        // connection-classified error is healed by the built-in
        // redial-and-retry-once — never by reusing the desynced stream.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.AnswerStoredToGetOnce();
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task AnExtraByteAfterAnUntaggedResponseMarkerPoisonsTheConnectionAndRetriesTransparently()
    {
        // Regression: the untagged fast path (S/D/N/W) used to read the
        // trailing byte with ReadByteAsync() and discard it unchecked
        // instead of verifying it is '\n' — a byte other than '\n' here
        // means the streams are desynced (e.g. the server tagged a
        // response, "S1\n", on a connection that never asked for tags)
        // and every later response would be misaligned too. Mirrors
        // Java's expectLf() (Connection.java:492-498). The
        // connection-classified error is healed by the built-in
        // redial-and-retry-once, exactly like
        // AMismatchedResponseKindPoisonsTheConnection.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        node.AnswerExtraByteOnSetOnce();
        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task ConnectingToASilentServerFailsWithinTheDeadline()
    {
        // A server that accepts the TCP connection but never answers the
        // handshake (a blackholed address behaves the same way) must fail
        // the connect within the deadline instead of hanging.
        var silent = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        silent.Start();
        int port = ((System.Net.IPEndPoint)silent.LocalEndpoint).Port;
        TimeSpan original = Identify.ConnectDeadline;
        Identify.ConnectDeadline = TimeSpan.FromMilliseconds(100);
        try
        {
            await Assert.ThrowsAsync<ConnectionLostException>(
                () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", port)));
        }
        finally
        {
            Identify.ConnectDeadline = original;
            silent.Stop();
        }
    }

    [Fact]
    public async Task RepeatedTlsHandshakeFailuresEachFailPromptlyWithoutLeaking()
    {
        // Regression: OpenAsync's catch block used to call only
        // socket.Dispose() on a failed TLS handshake, leaving the
        // SslStream/NetworkStream wrapping it undisposed — so repeated
        // failed handshakes accumulated undisposed streams. There's no
        // clean outside observation of stream disposal, so this proves
        // the fix's externally visible contract instead: many failed
        // handshakes against the same never-TLS-speaking listener each
        // fail promptly and independently, with no hang or crash from
        // accumulating undisposed streams.
        var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        int port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
        _ = AcceptAndCloseForeverAsync(listener);

        try
        {
            for (int i = 0; i < 20; i++)
            {
                await Assert.ThrowsAnyAsync<Exception>(() => NanocachedClient.ConnectAsync(new NanocachedClient.Options
                {
                    Addresses = { ("127.0.0.1", port) },
                    Tls = true,
                }));
            }
        }
        finally
        {
            listener.Stop();
        }
    }

    private static async Task AcceptAndCloseForeverAsync(System.Net.Sockets.TcpListener listener)
    {
        while (true)
        {
            System.Net.Sockets.TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync();
            }
            catch
            {
                return;
            }
            _ = Task.Run(async () =>
            {
                try
                {
                    // Not a valid TLS record — the client's handshake fails.
                    await client.GetStream().WriteAsync(new byte[] { 0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28 });
                }
                catch
                {
                    // The client may have already given up.
                }
                finally
                {
                    client.Close();
                }
            });
        }
    }

    [Fact]
    public async Task TransparentlyReconnectsAfterAServerFin()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.DropConnections();
        await Task.Delay(50); // let the FIN land
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task AServerFinWhileARequestIsInFlightSurfacesAsConnectionLost()
    {
        // The FIN lands *after* the request was written but before its
        // reply: the read loop hits end-of-stream with a waiter pending.
        // That waiter must get a ConnectionLostException (the README's
        // "every failure extends NanocachedException" contract, and what
        // the retry layer redials on) — not the raw EndOfStreamException.
        var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        await client.SetAsync("k", "v");
        node.GoSilentAfterHandshake();

        Task<string?> inFlight = client.GetAsync("k");
        await Task.Delay(50); // the G frame is on the wire, unanswered
        node.Dispose(); // FIN on the pending connection; nothing left to redial

        await Assert.ThrowsAsync<ConnectionLostException>(() => inFlight);
    }

    [Fact]
    public async Task ReconnectCooldownSkipsARedialToAKnownDeadAddress()
    {
        var node = new MockNode();
        int port = node.Port;
        var options = SingleAddress("127.0.0.1", port);
        // Timing: a wide cooldown window and fast-rejection bound keep this from flaking on loaded CI runners
        // (xUnit runs the other test classes in parallel with this one).
        options.ReconnectCooldown = TimeSpan.FromMilliseconds(1000);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);

        await client.SetAsync("k", "v");
        node.Dispose();
        await Task.Delay(50); // let the FIN land, as TransparentlyReconnectsAfterAServerFin does

        // Nothing listens on `port` anymore, so this redial fails fast
        // with a connection-refused error and starts the cooldown window
        // for that address.
        var firstError = await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAsync("k"));

        // A listener now sits on the same port and answers immediately
        // with bytes the identify handshake rejects outright —
        // deliberately not a bare close/reset (the shape that triggers
        // ConnectAndIdentifyAsync's legacy-server fallback redial,
        // Identify.cs), so each dial against it fails after exactly one
        // connection, letting `connections` below tell "cooldown skipped
        // the dial" apart from "cooldown let it through" unambiguously.
        int connections = 0;
        var garbage = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, port);
        garbage.Start();
        _ = AcceptAndAnswerGarbageAsync(garbage, () => Interlocked.Increment(ref connections));

        try
        {
            // Still within the cooldown window: rejects with the cached
            // failure — the very same exception instance — near-instantly,
            // without dialing the listener at all.
            DateTime started = DateTime.UtcNow;
            var secondError = await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAsync("k"));
            TimeSpan elapsed = DateTime.UtcNow - started;
            Assert.True(elapsed < TimeSpan.FromMilliseconds(500),
                $"expected a cooldown-fast rejection, took {elapsed.TotalMilliseconds}ms");
            Assert.Equal(0, connections);
            Assert.Same(firstError, secondError);

            // Once the cooldown window has passed, the address is dialed
            // again, this time reaching the listener.
            await Task.Delay(1200);
            // A handshake reply that is no reply at all is a never-sent
            // ConnectionLostException like a refused dial, so the retry
            // layers refresh and reroute instead of caching a plain error.
            var thirdError = await Assert.ThrowsAnyAsync<ConnectionLostException>(() => client.GetAsync("k"));
            Assert.Contains("unexpected response to A", thirdError.Message);
            Assert.True(thirdError.RequestNotSent);
            Assert.Equal(1, connections);
        }
        finally
        {
            garbage.Stop();
        }
    }

    [Fact]
    public async Task RejectsANegativeReconnectCooldown()
    {
        // Cross-SDK contract (mirrors Rust/Go): a negative
        // ReconnectCooldown is invalid — DisableReconnectCooldown is the
        // only supported way to disable the cooldown.
        var options = SingleAddress("127.0.0.1", Wire.DeadNodePort());
        options.ReconnectCooldown = TimeSpan.FromMilliseconds(-1);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => NanocachedClient.ConnectAsync(options));
    }

    [Fact]
    public async Task ARefusedConnectIsAConnectionLostExceptionWithTheSocketErrorInside()
    {
        int dead = Wire.DeadNodePort();
        var error = await Assert.ThrowsAsync<ConnectionLostException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", dead)));
        Assert.IsType<System.Net.Sockets.SocketException>(error.InnerException);
        Assert.Contains($"127.0.0.1:{dead}", error.Message);
    }

    [Fact]
    public async Task ANodeAtItsConnectionLimitIsReportedBusyOnTheFirstDial()
    {
        // A node over --max-connections answers a bare `B\n` and closes:
        // two bytes, not the three-byte identity. Seen for what it is on
        // the first probe — not retried with the lesser `A` forms the way
        // a close-before-reply door-slam is.
        var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        int dials = 0;
        var serving = Task.Run(async () =>
        {
            while (true)
            {
                System.Net.Sockets.TcpClient accepted;
                try
                {
                    accepted = await listener.AcceptTcpClientAsync();
                }
                catch (ObjectDisposedException)
                {
                    return;
                }
                catch (System.Net.Sockets.SocketException)
                {
                    return;
                }
                catch (InvalidOperationException)
                {
                    // Stop() ran while this loop was draining the previous
                    // dial: the next accept finds the listener not listening.
                    return;
                }
                Interlocked.Increment(ref dials);
                using (accepted)
                {
                    var stream = accepted.GetStream();
                    await Wire.WriteAsync(stream, "B\n");
                    // Wait (bounded) for the client to hang up before closing: a close
                    // with the client's identify frame still unread is a reset on Linux,
                    // and a reset discards the B it is queued behind.
                    using var drain = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    var sink = new byte[256];
                    try
                    {
                        while (await stream.ReadAsync(sink, drain.Token) > 0)
                        {
                        }
                    }
                    catch (OperationCanceledException)
                    {
                    }
                    catch (System.IO.IOException)
                    {
                    }
                }
            }
        });
        try
        {
            var error = await Assert.ThrowsAsync<ConnectionLostException>(
                () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", port)));
            Assert.Contains("connection limit", error.Message);
            Assert.Equal(1, Volatile.Read(ref dials));
        }
        finally
        {
            listener.Stop();
            await serving;
        }
    }

    [Fact]
    public async Task ZeroReconnectCooldownMeansTheDefaultNotDisabled()
    {
        // Cross-SDK contract change: TimeSpan.Zero used to disable the
        // cooldown entirely; it now means "use the default" (1s), matching
        // the Go SDK's zero-value Config.ReconnectCooldown and the Rust
        // SDK's Duration::ZERO. Same shape as
        // ReconnectCooldownSkipsARedialToAKnownDeadAddress, but with an
        // explicit TimeSpan.Zero standing in for "unset".
        var node = new MockNode();
        int port = node.Port;
        var options = SingleAddress("127.0.0.1", port);
        options.ReconnectCooldown = TimeSpan.Zero;
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);

        await client.SetAsync("k", "v");
        node.Dispose();
        await Task.Delay(50); // let the FIN land

        var firstError = await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAsync("k"));

        int connections = 0;
        var garbage = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, port);
        garbage.Start();
        _ = AcceptAndAnswerGarbageAsync(garbage, () => Interlocked.Increment(ref connections));
        try
        {
            // Still within the (default, ~1s) cooldown window: rejects
            // with the cached failure near-instantly, without dialing the
            // listener at all — proving zero resolved to the default
            // instead of disabling the cooldown.
            var secondError = await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAsync("k"));
            Assert.Equal(0, connections);
            Assert.Same(firstError, secondError);
        }
        finally
        {
            garbage.Stop();
        }
    }

    [Fact]
    public async Task DisableReconnectCooldownRedialsEveryTime()
    {
        // Options.DisableReconnectCooldown is this SDK's equivalent of
        // Rust's disable_reconnect_cooldown() / Java's
        // disableReconnectCooldown() / Go's negative
        // Config.ReconnectCooldown: every request that finds the
        // connection dead pays its own full dial attempt instead of
        // reusing a cached failure.
        var node = new MockNode();
        int port = node.Port;
        var options = SingleAddress("127.0.0.1", port);
        options.DisableReconnectCooldown = true;
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);

        await client.SetAsync("k", "v");
        node.Dispose();
        await Task.Delay(50); // let the FIN land

        int connections = 0;
        var garbage = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, port);
        garbage.Start();
        _ = AcceptAndAnswerGarbageAsync(garbage, () => Interlocked.Increment(ref connections));
        try
        {
            // Unlike the cooldown-enabled case, each call dials again —
            // no cooldown window is ever recorded.
            // A request on a dead connection redials once more (a
            // never-sent failure is retried like any dial failure), so
            // each call pays two dials.
            await Assert.ThrowsAnyAsync<ConnectionLostException>(() => client.GetAsync("k"));
            await Assert.ThrowsAnyAsync<ConnectionLostException>(() => client.GetAsync("k"));
            Assert.Equal(4, connections);
        }
        finally
        {
            garbage.Stop();
        }
    }

    private static async Task AcceptAndAnswerGarbageAsync(System.Net.Sockets.TcpListener listener, Action onAccepted)
    {
        // Accepted sockets are held open until the listener is stopped,
        // not disposed right after answering: closing them immediately
        // races the client's own `A` frame write, which on Linux then
        // fails with EPIPE (a ConnectionLostException) before the client
        // ever reads the garbage — whereas these tests want the
        // deterministic "unexpected response to A" protocol rejection
        // (a plain NanocachedException) on every dial.
        var held = new List<System.Net.Sockets.TcpClient>();
        while (true)
        {
            System.Net.Sockets.TcpClient accepted;
            try
            {
                accepted = await listener.AcceptTcpClientAsync();
            }
            catch
            {
                foreach (var client in held) client.Dispose();
                return;
            }
            held.Add(accepted);
            onAccepted();
            try
            {
                await accepted.GetStream().WriteAsync(Bytes("XXX"));
            }
            catch
            {
                // The client may have already given up.
            }
        }
    }

    [Fact]
    public async Task KeepAlivePingsAnIdleConnection()
    {
        // Keep-alive is always on with an internal interval (issue #27);
        // the internal field exists only so tests can shorten it.
        TimeSpan defaultInterval = NanocachedClient.KeepAliveInterval;
        NanocachedClient.KeepAliveInterval = TimeSpan.FromMilliseconds(40);
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

            await WaitForAsync(() => node.GetCount >= 2, "keep-alive pings");
            Assert.Equal(1, node.ConnectionCount);
        }
        finally
        {
            NanocachedClient.KeepAliveInterval = defaultInterval;
        }
    }

    [Fact]
    public async Task KeepAlivePingsAConnectionIdleForMoreThanHalfTheInterval()
    {
        // Issue #1894: a tick skipped every connection idle for less than a
        // full interval, so one used just after a tick went almost two
        // intervals — the server's 60s idle limit — before its ping.
        TimeSpan defaultInterval = NanocachedClient.KeepAliveInterval;
        TimeSpan interval = TimeSpan.FromMilliseconds(300);
        NanocachedClient.KeepAliveInterval = interval;
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

            await WaitForAsync(() => node.GetCount >= 1, "the first keep-alive ping");
            // Used just after that tick, so the next one finds it idle for
            // more than half an interval but less than a full one.
            await client.SetAsync("k", "v");
            DateTime deadline = DateTime.UtcNow + interval * 1.5;
            while (node.GetCount < 2)
            {
                Assert.True(DateTime.UtcNow < deadline, "no keep-alive ping at the next tick");
                await Task.Delay(5);
            }
        }
        finally
        {
            NanocachedClient.KeepAliveInterval = defaultInterval;
        }
    }

    [Fact]
    public async Task ARequestToAHalfOpenServerFailsWithinTheTimeoutInsteadOfHanging()
    {
        // Regression (issue #42): a server that completes the A handshake
        // but then never answers a G/S/D used to hang Get/Set/Delete
        // forever — there was no in-flight request timeout at all. The
        // internal field exists only so tests can shorten it.
        TimeSpan defaultTimeout = Connection.RequestTimeout;
        Connection.RequestTimeout = TimeSpan.FromMilliseconds(150);
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
            await client.SetAsync("k", "v");
            node.GoSilentAfterHandshake();

            var started = System.Diagnostics.Stopwatch.StartNew();
            // A request timeout is surfaced as-is: the client's retry
            // layer does not redial and resend after one (the peer is
            // reachable and simply not answering), so this settles after
            // one window.
            var error = await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAsync("k"));
            Assert.Contains("request timed out", error.Message);
            Assert.True(started.ElapsedMilliseconds < 2_000,
                $"GetAsync took {started.ElapsedMilliseconds}ms, want well under 2s");
        }
        finally
        {
            Connection.RequestTimeout = defaultTimeout;
        }
    }

    [Fact]
    public async Task SteadyNewRequestsDoNotPostponeHalfOpenDetection()
    {
        // The deadline is progress-based: new sends must not extend it
        // while an older request is still waiting (mirrors the Go SDK's
        // regression test of the same name).
        TimeSpan defaultTimeout = Connection.RequestTimeout;
        Connection.RequestTimeout = TimeSpan.FromMilliseconds(200);
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
            await client.SetAsync("k", "v");
            node.GoSilentAfterHandshake();

            // New requests keep arriving well inside every deadline
            // window (once the connection is poisoned they just fail
            // fast).
            using var stop = new CancellationTokenSource();
            Task ticker = Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await Task.Delay(50, stop.Token).ContinueWith(_ => { });
                    try { await client.GetAsync("more"); }
                    catch (Exception) { /* expected once poisoned */ }
                }
            });
            try
            {
                var started = System.Diagnostics.Stopwatch.StartNew();
                var error = await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAsync("k"));
                Assert.Contains("request timed out", error.Message);
                Assert.True(started.ElapsedMilliseconds < 2_000,
                    $"GetAsync took {started.ElapsedMilliseconds}ms, want well under 2s");
            }
            finally
            {
                stop.Cancel();
                await ticker;
            }
        }
        finally
        {
            Connection.RequestTimeout = defaultTimeout;
        }
    }

    // Issue #1895: a watchdog that fires before the deadline (the runtime
    // timer clock can run ahead of TickCount64 on Windows) must re-arm for
    // the remaining time, not return and leave the request hanging.
    [Fact]
    public async Task AnEarlyWatchdogFireStillTimesTheRequestOut()
    {
        TimeSpan defaultTimeout = Connection.RequestTimeout;
        Connection.RequestTimeout = TimeSpan.FromMilliseconds(500);
        try
        {
            var stream = new FailingReadStream(); // never answers
            var connection = new Connection(stream);

            Task<byte[]?> pending = connection.GetAsync(Bytes("k"));
            connection.FireWatchdogEarlyForTest();
            Assert.False(pending.IsCompleted);

            Task finished = await Task.WhenAny(pending, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.Same(pending, finished);
            ConnectionLostException lost = await Assert.ThrowsAsync<ConnectionLostException>(() => pending);
            Assert.True(lost.TimedOut);
        }
        finally
        {
            Connection.RequestTimeout = defaultTimeout;
        }
    }

    [Fact]
    public async Task CloseFiresOnClosedExactlyOnceUnderConcurrency()
    {
        // Regression: the old "if (_closed) return; _closed = true;"
        // check-then-set let concurrent Close() calls both pass the
        // check, double-firing onClosed and corrupting the open-target
        // counter it decrements. Interlocked.Exchange makes the gate
        // atomic instead.
        using var node = new MockNode();
        using var raw = new System.Net.Sockets.TcpClient();
        await raw.ConnectAsync("127.0.0.1", node.Port);

        int closedCount = 0;
        var connection = new Connection(raw.GetStream(), onClosed: () => Interlocked.Increment(ref closedCount));

        await Task.WhenAll(Enumerable.Range(0, 50).Select(_ => Task.Run(connection.Close)));

        Assert.Equal(1, closedCount);
    }

    // Issue #1217: a read that fails with something other than an I/O error
    // must poison the connection and fail the waiting request at once, not
    // leave it for the 30 s request watchdog.
    [Fact]
    public async Task AnUnexpectedExceptionInTheReadLoopFailsThePendingRequestAndClosesTheConnection()
    {
        var stream = new FailingReadStream();
        var connection = new Connection(stream);

        Task<byte[]?> pending = connection.GetAsync(Bytes("k"));
        stream.FailReads(new InvalidOperationException("synthetic parser bug"));

        Task finished = await Task.WhenAny(pending, Task.Delay(TimeSpan.FromSeconds(5)));
        Assert.Same(pending, finished);
        ConnectionLostException lost = await Assert.ThrowsAsync<ConnectionLostException>(() => pending);
        Assert.IsType<InvalidOperationException>(lost.InnerException);
        Assert.True(connection.IsClosed);
    }

    [Fact]
    public async Task AnUnexpectedExceptionInTheReadLoopClosesAnIdleConnection()
    {
        var stream = new FailingReadStream();
        var connection = new Connection(stream);

        stream.FailReads(new InvalidOperationException("synthetic parser bug"));

        await WaitForAsync(() => connection.IsClosed, "the connection to be poisoned");
    }

    // Accepts writes, blocks reads until told to fail them.
    private sealed class FailingReadStream : Stream
    {
        private readonly TaskCompletionSource _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Exception? _error;

        public void FailReads(Exception error)
        {
            _error = error;
            _failure.TrySetResult();
        }

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await _failure.Task.ConfigureAwait(false);
            throw _error!;
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) { }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;
    }

    // ── addresses ─────────────────────────────────────────────────

    [Fact]
    public async Task RejectsAMissingTarget()
    {
        await Assert.ThrowsAsync<ArgumentException>(
            () => NanocachedClient.ConnectAsync(new NanocachedClient.Options()));
    }

    [Fact]
    public async Task FailsOverToTheSecondAddress()
    {
        using var node = new MockNode();
        using var discovery = new MockDiscovery(new[] { (Names[0], node.Address) });
        int dead = Wire.DeadNodePort();

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ManyAddresses(("127.0.0.1", dead), ("127.0.0.1", discovery.Port)));
        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
    }

    [Fact]
    public async Task SkipsAWarmingUpAddress()
    {
        using var node = new MockNode();
        using var warming = new MockDiscovery(new[] { (Names[0], node.Address) });
        using var healthy = new MockDiscovery(new[] { (Names[0], node.Address) });
        warming.WarmingUp = true;

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ManyAddresses(("127.0.0.1", warming.Port), ("127.0.0.1", healthy.Port)));
        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
    }

    [Fact]
    public async Task RaisesBusyWhenEveryAddressIsWarming()
    {
        using var first = new MockDiscovery(Array.Empty<(string, string)>());
        using var second = new MockDiscovery(Array.Empty<(string, string)>());
        first.WarmingUp = true;
        second.WarmingUp = true;

        await Assert.ThrowsAsync<DiscoveryBusyException>(
            () => NanocachedClient.ConnectAsync(
                ManyAddresses(("127.0.0.1", first.Port), ("127.0.0.1", second.Port))));
    }

    // ── discovery response limits ────────────────────────────────

    [Fact]
    public async Task RejectsANodeCountBeyondTheMaximum()
    {
        // Regression: `N 2000000001 3` used to drive
        // `new List<DiscoveredNode>(count)` straight from the wire — a
        // multi-gigabyte allocation from an untrusted server. The header
        // alone must be rejected before any entry is read.
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.RawListResponse = "N 2000000001 3\n";

        NanocachedException error = await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", discovery.Port)));
        Assert.Contains("node count", error.Message);
    }

    [Fact]
    public async Task RejectsANodeListResponseBeyondTheAggregateCap()
    {
        // Regression: a within-cap node count can still declare an
        // absurd per-entry name/address length. A single entry near the
        // 16 MiB aggregate cap must be rejected before its body is even
        // read — otherwise a malicious server could make the client
        // allocate gigabytes without ever sending that many bytes.
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        const int hugeNameLength = 20 * 1024 * 1024; // > 16 MiB alone
        discovery.RawListResponse = $"N 1 1\n{hugeNameLength} 0\n";

        NanocachedException error = await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", discovery.Port)));
        Assert.Contains("exceeds", error.Message);
    }

    [Fact]
    public async Task RejectsAMalformedNodeCountHeader()
    {
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.RawListResponse = "N x 1\n";

        await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", discovery.Port)));
    }

    [Fact]
    public async Task RejectsAMalformedNodeEntryLengthHeader()
    {
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.RawListResponse = "N 1 1\nx y\n";

        await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", discovery.Port)));
    }

    [Fact]
    public async Task RejectsAMalformedNodeAddressPort()
    {
        using var discovery = new MockDiscovery(new[] { (Names[0], "127.0.0.1:notaport") });

        NanocachedException error = await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", discovery.Port)));
        Assert.Contains("invalid node address", error.Message);
    }

    // ── バッチ get/set (issue #151) ──────────────────────────────

    [Fact]
    public async Task GetManyReturnsHitsAndOmitsMisses()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("a", "1");
        await client.SetAsync("b", "2");
        Dictionary<string, string> values = await client.GetManyAsync(new[] { "a", "b", "missing" });
        Assert.Equal(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }, values);
        Assert.Equal(1, node.MultiGetRequestCount);
    }

    // issue #386: the per-value decompression cap alone lets a batch
    // amplify it by the key count (batch x 64 MiB from one small wire
    // reply); the cumulative budget must abort the batch instead. The cap
    // is lowered so the test doesn't allocate the real 256 MiB bound. The
    // budget only applies when Compress is enabled (issue #410b).
    [Fact]
    public async Task GetManyCapsCumulativeDecompressedBytesAcrossTheBatch()
    {
        long saved = Compression.MaxMultiGetDecompressedBytes;
        Compression.MaxMultiGetDecompressedBytes = 4;
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));

            await client.SetAsync("a", "12345678");
            await client.SetAsync("b", "12345678");
            DecompressionException error = await Assert.ThrowsAsync<DecompressionException>(
                () => client.GetManyAsync(new[] { "a", "b" }));
            Assert.Contains("across the batch", error.Message);
            // A single-key read is untouched by the batch bound.
            Assert.Equal("12345678", await client.GetAsync("a"));
        }
        finally
        {
            Compression.MaxMultiGetDecompressedBytes = saved;
        }
    }

    // issue #410a: the cumulative budget used to be checked BEFORE
    // charging the current entry, so the entry that actually crosses the
    // cap always slipped through uncaught — and if it was the last hit in
    // the response, the guard never fired at all. Only one key here, so
    // the crossing entry is necessarily the last (and only) one;
    // charge-then-check must still catch it.
    [Fact]
    public async Task GetManyBudgetCatchesTheCrossingEntryEvenWhenLast()
    {
        long saved = Compression.MaxMultiGetDecompressedBytes;
        Compression.MaxMultiGetDecompressedBytes = 1;
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));

            await client.SetAsync("a", "12");
            await Assert.ThrowsAsync<DecompressionException>(() => client.GetManyAsync(new[] { "a" }));
        }
        finally
        {
            Compression.MaxMultiGetDecompressedBytes = saved;
        }
    }

    // issue #410b: the budget used to be charged and enforced even when
    // the client has compression disabled, so a large uncompressed batch
    // could fail with a misleading "decompression bomb" error. The budget
    // is lowered far below what this batch would need if it were
    // (wrongly) charged.
    [Fact]
    public async Task GetManyDoesNotChargeTheBudgetWhenCompressIsDisabled()
    {
        long saved = Compression.MaxMultiGetDecompressedBytes;
        Compression.MaxMultiGetDecompressedBytes = 1;
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

            await client.SetAsync("a", "12345678");
            await client.SetAsync("b", "12345678");
            Dictionary<string, string> values = await client.GetManyAsync(new[] { "a", "b" });
            Assert.Equal(
                new Dictionary<string, string> { ["a"] = "12345678", ["b"] = "12345678" }, values);
        }
        finally
        {
            Compression.MaxMultiGetDecompressedBytes = saved;
        }
    }

    [Fact]
    public async Task GetManyBytesRoundTripsRawByteValues()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        byte[] value = { 0, 1, 2, 254, 255 };
        await client.SetAsync(Bytes("raw"), value);
        Dictionary<string, byte[]> values = await client.GetManyBytesAsync(new[] { "raw" });
        Assert.Equal(value, values["raw"]);
    }

    [Fact]
    public async Task GetManyRejectsAnEmptyKeyList()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await Assert.ThrowsAsync<ArgumentException>(() => client.GetManyAsync(Array.Empty<string>()));
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetManyBytesAsync(Array.Empty<string>()));
    }

    [Fact]
    public async Task SetManyStoresEveryPairAndGetManyReadsThemBack()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetManyAsync(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" });
        Dictionary<string, string> values = await client.GetManyAsync(new[] { "a", "b", "c" });
        Assert.Equal(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" }, values);
        Assert.Equal(1, node.MultiSetRequestCount);
    }

    [Fact]
    public async Task SetManyAndTouchManyKeepNamespaceTimesKeysWithin64MiB()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        // 170,000 B x 400 keys is over 64 MiB (the node answers En and closes);
        // floor(64 MiB / 170,000) = 394 keys fit in one frame.
        string ns = new('n', 170_000);
        var values = new Dictionary<string, string>();
        for (int i = 0; i < 400; i++) values[$"k{i}"] = "v";
        var nsClient = client.Namespace(ns);

        await nsClient.SetManyAsync(values);
        Assert.Equal(2, node.MultiSetRequestCount);
        Assert.Equal(400, node.MultiSetKeyCount);

        var touched = await nsClient.TouchManyAsync(values.Keys.ToList(), 60);
        Assert.Equal(400, touched.Count);
        var frames = node.MultiTouchFrames;
        Assert.Equal(2, frames.Count);
        Assert.All(frames, frame => Assert.True((long)frame.Namespace.Length * frame.Keys.Count <= 64L * 1024 * 1024));
    }

    [Fact]
    public async Task SetManyTtlZeroMeansNoExpiryAndNegativeIsRejected()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetManyAsync(new Dictionary<string, string> { ["k"] = "v" }, 0);
        Assert.Equal("v", await client.GetAsync("k"));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => client.SetManyAsync(new Dictionary<string, string> { ["k"] = "v" }, -1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => client.SetManyBytesAsync(new Dictionary<string, byte[]> { ["k"] = Bytes("v") }, -1));
    }

    [Fact]
    public async Task SetManyRejectsAnEmptyValueDictionary()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await Assert.ThrowsAsync<ArgumentException>(
            () => client.SetManyAsync(new Dictionary<string, string>()));
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.SetManyBytesAsync(new Dictionary<string, byte[]>()));
    }

    [Fact]
    public async Task BatchedGetSetAreScopedByNamespace()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace ns = client.Namespace("tenant-a");
        await ns.SetManyAsync(new Dictionary<string, string> { ["k"] = "namespaced" });
        await client.SetManyAsync(new Dictionary<string, string> { ["k"] = "default" });
        Assert.Equal(new Dictionary<string, string> { ["k"] = "namespaced" }, await ns.GetManyAsync(new[] { "k" }));
        Assert.Equal(new Dictionary<string, string> { ["k"] = "default" }, await client.GetManyAsync(new[] { "k" }));
    }

    // Issue #1182: the handle owns a private copy of its namespace, on the
    // way in and on the way out.
    [Fact]
    public async Task NamespaceHandleIsNotAffectedByCallerMutatingItsBytes()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        byte[] input = Encoding.UTF8.GetBytes("tenant-a");
        NanocachedNamespace ns = client.Namespace(input);
        Array.Clear(input); // reuse the buffer after handing it over
        byte[] exposed = ns.NamespaceBytes;
        Array.Clear(exposed); // scribble on what the getter returned

        Assert.Equal("tenant-a", ns.Namespace);
        Assert.Equal(Encoding.UTF8.GetBytes("tenant-a"), ns.NamespaceBytes);
        await ns.SetAsync("k", "v", 0);
        Assert.Equal("v", await client.Namespace("tenant-a").GetAsync("k"));
    }

    [Fact]
    public async Task WrongNodePropagatesForBatchedOpsInSingleMode()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        node.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<PartialWrongNodeException<Dictionary<string, byte[]>>>(
            () => client.GetManyBytesAsync(new[] { "a", "b" }));
        node.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(
            () => client.SetManyAsync(new Dictionary<string, string> { ["a"] = "1" }));
    }

    [Fact]
    public async Task MultiGetResponseExceedingTheCumulativeByteBoundPoisonsTheConnection()
    {
        // Regression for issue #207 (follow-up to #179, fixed for Java in
        // PR #201): each M entry's own declared length is already bounded
        // by MaxValueLength, but nothing used to bound the SUM of entry
        // sizes across an entire reply — a node answering a 400-key
        // multi-get with 400 x 2 MiB hits could force hundreds of MB of
        // allocation from one reply. Shrinking the internal bound to 3
        // bytes lets this trip it over a loopback socket instead of moving
        // tens of MB: "a" is a 2-byte hit (running total 2, within bound),
        // "b" is another 2-byte hit (running total 4, over bound) — the
        // client must reject before ever reading "b"'s body off the wire.
        long defaultBound = Connection.MaxMultiGetResponseBytes;
        Connection.MaxMultiGetResponseBytes = 3;
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

            await client.SetAsync("a", "xy");
            await client.SetAsync("b", "zw");

            // The client's retry layer redials once after the first
            // failure (ApplyReconnectingAsync); the redialed connection
            // hits the same oversized reply from the same store contents,
            // so this settles as a ConnectionLostException either way —
            // matching ARequestToAHalfOpenServerFailsWithinTheTimeoutInsteadOfHanging's
            // reasoning for a bound that keeps tripping on redial.
            var error = await Assert.ThrowsAsync<ConnectionLostException>(
                () => client.GetManyAsync(new[] { "a", "b" }));
            Assert.Contains("exceeds", error.Message);

            // Both the original and the redialed connection attempt got
            // poisoned by the same desync, one connection each.
            Assert.Equal(2, node.ConnectionCount);
        }
        finally
        {
            Connection.MaxMultiGetResponseBytes = defaultBound;
        }
    }

    [Fact]
    public async Task TheReadLoopHasClosedTheConnectionAtTheMomentItFailsTheWaiter()
    {
        // The deterministic form of the loop test below: instead of racing
        // the thread hand-off many times, observe IsClosed on the read
        // loop's own thread, right before it releases the waiter. With
        // Close() moved after TrySetException this sees false every run.
        long defaultBound = Connection.MaxMultiGetResponseBytes;
        Connection.MaxMultiGetResponseBytes = 3;
        Connection? target = null;
        bool? closedWhenFailing = null;
        Connection.BeforeFailingWaiterForTest = connection =>
        {
            if (ReferenceEquals(connection, target)) closedWhenFailing = connection.IsClosed;
        };
        try
        {
            using var node = new MockNode();
            using (NanocachedClient seed = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port)))
            {
                await seed.SetAsync("a", "xy");
                await seed.SetAsync("b", "zw");
            }
            byte[][] keys = { Encoding.UTF8.GetBytes("a"), Encoding.UTF8.GetBytes("b") };
            using var raw = new System.Net.Sockets.TcpClient();
            await raw.ConnectAsync("127.0.0.1", node.Port);
            target = new Connection(raw.GetStream());
            await Assert.ThrowsAsync<ConnectionLostException>(() => target.MultiGetAsync(Array.Empty<byte>(), keys));
            Assert.True(closedWhenFailing, "the read loop failed the waiter before marking the connection closed");
        }
        finally
        {
            Connection.BeforeFailingWaiterForTest = null;
            Connection.MaxMultiGetResponseBytes = defaultBound;
        }
    }

    [Fact]
    public async Task AReadFailureMarksTheConnectionClosedBeforeItsWaiterSeesTheFailure()
    {
        // The read loop fails the oldest waiter with the read's own reason
        // and then closes the connection. The waiter's continuation runs on
        // another thread, and the client's redial step reads IsClosed first
        // — so IsClosed must already be true by the time the waiter can
        // observe the failure, or the retry reuses the dying connection and
        // is rejected by Close()'s drain with the generic "connection
        // closed" instead (this is what the flaky message in
        // MultiGetResponseExceedingTheCumulativeByteBoundPoisonsTheConnection
        // was). Checked here on a bare Connection, many times, since the
        // window is a thread hand-off.
        long defaultBound = Connection.MaxMultiGetResponseBytes;
        Connection.MaxMultiGetResponseBytes = 3;
        try
        {
            using var node = new MockNode();
            using (NanocachedClient seed = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port)))
            {
                await seed.SetAsync("a", "xy");
                await seed.SetAsync("b", "zw");
            }
            byte[][] keys = { Encoding.UTF8.GetBytes("a"), Encoding.UTF8.GetBytes("b") };
            for (int i = 0; i < 50; i++)
            {
                using var raw = new System.Net.Sockets.TcpClient();
                await raw.ConnectAsync("127.0.0.1", node.Port);
                var connection = new Connection(raw.GetStream());
                ConnectionLostException error = await Assert.ThrowsAsync<ConnectionLostException>(
                    () => connection.MultiGetAsync(Array.Empty<byte>(), keys));
                Assert.True(connection.IsClosed, $"iteration {i}: the waiter saw the failure before the connection was marked closed");
                Assert.Contains("exceeds", error.Message);
            }
        }
        finally
        {
            Connection.MaxMultiGetResponseBytes = defaultBound;
        }
    }

    [Fact]
    public async Task MultiGetResponseJustUnderTheCumulativeByteBoundStillSucceeds()
    {
        // Companion to MultiGetResponseExceedingTheCumulativeByteBoundPoisonsTheConnection:
        // a reply whose cumulative size stays under the (shrunk) bound
        // must round-trip normally, proving the check doesn't reject
        // legitimate replies.
        long defaultBound = Connection.MaxMultiGetResponseBytes;
        Connection.MaxMultiGetResponseBytes = 5;
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

            await client.SetAsync("a", "xy");
            await client.SetAsync("b", "zw");

            Dictionary<string, string> values = await client.GetManyAsync(new[] { "a", "b" });
            Assert.Equal(new Dictionary<string, string> { ["a"] = "xy", ["b"] = "zw" }, values);
            Assert.Equal(1, node.ConnectionCount);
        }
        finally
        {
            Connection.MaxMultiGetResponseBytes = defaultBound;
        }
    }

    [Fact]
    public async Task GetManyBytesAsyncHandlesAFullBatchHitHeavyMultiGetHeaderOverTheOldHeaderLineCap()
    {
        // Regression for issue #273: Connection.MaxHeaderLineLength used to
        // be 1024, but an `M` reply's header carries one length token per
        // requested key on its single line. A full MaxBatchKeys (400)
        // multi-get where every key hits therefore packs 400 tokens onto
        // one line — here each ~500-byte value's token (" 500", 4 bytes)
        // alone sums past 1024 (400 x 4 = 1600, plus the "M 400" prefix),
        // which used to trip ReadLineAsync's old cap partway through a
        // perfectly valid reply and poison the connection with
        // ConnectionLostException. This must round-trip cleanly instead.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        var rng = new Random(273);
        var values = new Dictionary<string, byte[]>();
        for (int i = 0; i < 400; i++)
        {
            var bytes = new byte[500];
            rng.NextBytes(bytes);
            values[$"k{i}"] = bytes;
        }

        await client.SetManyBytesAsync(values);

        Dictionary<string, byte[]> roundTripped = await client.GetManyBytesAsync(values.Keys.ToList());

        Assert.Equal(values.Count, roundTripped.Count);
        foreach ((string key, byte[] expected) in values)
        {
            Assert.Equal(expected, roundTripped[key]);
        }
    }

    [Fact]
    public async Task SetManyBytesAsyncSplitsByCumulativeBytesWhenIndividuallyValidPairsSumPastTheCap()
    {
        // Regression for issue #222: batch chunking used to split a
        // sub-frame purely on key count (MaxBatchKeys, 400), never on
        // cumulative size. Three ~600 KB values are each comfortably under
        // the 1 MiB-ish MaxRequestBytes cap on their own (ValidateKeyAndValue
        // passes each individually), but any two of them summed together
        // already exceed it once packed into one `o` frame — before this
        // fix, all three would have gone out as a single frame far over
        // the server's real MAX_REQUEST_SIZE, which the server rejects by
        // silently closing the connection (no response), surfacing to the
        // caller as a confusing ConnectionLost/WrongNode instead of a
        // clean round trip.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        var rng = new Random(222);
        var values = new Dictionary<string, byte[]>();
        for (int i = 0; i < 3; i++)
        {
            var bytes = new byte[600_000];
            rng.NextBytes(bytes);
            values[$"k{i}"] = bytes;
        }

        await client.SetManyBytesAsync(values);

        // Two ~600 KB values already exceed the cap, so each pair had to
        // go out on its own — proving the split actually happened, not
        // just counting frames but checking each sub-frame's real
        // namespace+key+value total stayed under 1 MiB.
        Assert.True(
            node.MultiSetRequestCount > 1,
            $"expected more than one `o` sub-frame for 3 x 600 KB values, got {node.MultiSetRequestCount}");
        foreach (long frameBytes in node.MultiSetFrameBytes)
        {
            Assert.True(frameBytes < 1024 * 1024, $"sub-frame carried {frameBytes} bytes, expected under 1 MiB");
        }

        Dictionary<string, byte[]> roundTripped = await client.GetManyBytesAsync(values.Keys.ToList());
        Assert.Equal(values.Count, roundTripped.Count);
        foreach ((string key, byte[] expected) in values)
        {
            Assert.Equal(expected, roundTripped[key]);
        }
    }

    [Fact]
    public async Task GetManyAsyncSplitsByCumulativeBytesForLargeKeys()
    {
        // GetManyChunkedAsync's counterpart to the SetMany test above: keys
        // large enough that two of them summed exceed MaxRequestBytes, even
        // though each is individually valid (ValidateKey passes each key
        // alone). Values are small so the response side (issue #207's own
        // bound) never factors in — this exercises only the request-side
        // chunking this issue fixes.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        var rng = new Random(223);
        var keys = new List<string>();
        var expected = new Dictionary<string, string>();
        for (int i = 0; i < 3; i++)
        {
            var keyBytes = new byte[600_000];
            rng.NextBytes(keyBytes);
            // Keep the key printable-ish and unique by prefixing an index;
            // the wire treats a key as opaque bytes either way. UTF-8
            // round-trips arbitrary bytes above 0x7F as replacement
            // characters, so restrict to ASCII to keep the key stable
            // across the encode the client performs internally.
            for (int b = 0; b < keyBytes.Length; b++) keyBytes[b] = (byte)(keyBytes[b] & 0x7F);
            string key = $"k{i}-" + Encoding.ASCII.GetString(keyBytes);
            keys.Add(key);
            expected[key] = $"v{i}";
            await client.SetAsync(key, $"v{i}");
        }

        Dictionary<string, string> result = await client.GetManyAsync(keys);

        Assert.True(
            node.MultiGetRequestCount > 1,
            $"expected more than one `m` sub-frame for 3 x ~600 KB keys, got {node.MultiGetRequestCount}");
        foreach (long frameBytes in node.MultiGetFrameBytes)
        {
            Assert.True(frameBytes < 1024 * 1024, $"sub-frame carried {frameBytes} bytes, expected under 1 MiB");
        }
        Assert.Equal(expected, result);
    }

    [Fact]
    public async Task GetManyBytesAsyncThrowsPartialConnectionLostExceptionWhenALaterChunkFailsAfterAnEarlierOneSucceeded()
    {
        // Regression for issue #411: MultiGetChunkedAsync used to let a
        // later chunk's connection failure (surviving the SDK's own
        // built-in reconnect-and-retry, ApplyReconnectingAsync) fault the
        // whole call, silently discarding whatever earlier chunks had
        // already resolved. Two ~600 KB keys force exactly two `m`
        // sub-frames (same sizing as GetManyAsyncSplitsByCumulativeBytesForLargeKeys
        // above); the first sub-frame (key0) succeeds, and the second
        // (key1) fails at the connection level on BOTH its original
        // attempt and the built-in redial's retry, so the failure actually
        // escapes instead of being transparently absorbed.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        var rng = new Random(411);
        string MakeKey(int i)
        {
            var keyBytes = new byte[600_000];
            rng.NextBytes(keyBytes);
            for (int b = 0; b < keyBytes.Length; b++) keyBytes[b] = (byte)(keyBytes[b] & 0x7F);
            return $"k{i}-" + Encoding.ASCII.GetString(keyBytes);
        }
        string key0 = MakeKey(0);
        string key1 = MakeKey(1);
        await client.SetAsync(key0, "v0");
        await client.SetAsync(key1, "v1");

        node.FailMultiGetFromRequestOnward(2);

        PartialConnectionLostException<Dictionary<string, byte[]>> error =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, byte[]>>>(
                () => client.GetManyBytesAsync(new[] { key0, key1 }));

        Assert.True(
            node.MultiGetRequestCount >= 3,
            $"expected chunk 2's original attempt plus its redial retry (>= 3 total `m` requests), got {node.MultiGetRequestCount}");
        // The exact opposite of a bare exception implying total failure:
        // key0's chunk really did succeed, and that must survive.
        Assert.Single(error.PartialValues);
        Assert.Equal(Encoding.UTF8.GetBytes("v0"), error.PartialValues[key0]);
        Assert.False(error.PartialValues.ContainsKey(key1));
        Assert.IsType<ConnectionLostException>(error.InnerException);
    }

    [Fact]
    public async Task GetManyBytesAsyncKeepsAnEarlierChunksHitsWhenALaterChunkFailsInClusterMode()
    {
        // Issue #485: in cluster mode RunMultiGetLegAsync used to discard
        // the chunks an owner had already answered when a later chunk
        // failed at the connection level, and resend the whole group —
        // which, against a node that keeps failing, meant the
        // already-fetched hits never reached the caller. The leg must keep
        // the resolved prefix and move only the tail on. Two ~600 KB keys
        // with the same primary force exactly two `m` sub-frames on that
        // node; from its 2nd `m` request onward the node fails (stickily,
        // so the built-in redial and the retry pass fail too). With R=1
        // the tail has no other owner, so the batch ends with a
        // connection-loss error — not a wrong-node one, nothing answered
        // `W` — carrying key0's value.
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        var rng = new Random(485);
        string MakeKey(int i)
        {
            var keyBytes = new byte[600_000];
            rng.NextBytes(keyBytes);
            for (int b = 0; b < keyBytes.Length; b++) keyBytes[b] = (byte)(keyBytes[b] & 0x7F);
            return $"k{i}-" + Encoding.ASCII.GetString(keyBytes);
        }
        var keys = new List<string>();
        for (int i = 0; keys.Count < 2; i++)
        {
            string candidate = MakeKey(i);
            if (OwnersOf(candidate)[0] == Names[0]) keys.Add(candidate);
        }
        string key0 = keys[0];
        string key1 = keys[1];
        await client.SetAsync(key0, "v0");
        await client.SetAsync(key1, "v1");

        MockNode primary = cluster.Nodes[Names[0]];
        primary.FailMultiGetFromRequestOnward(2);

        PartialConnectionLostException<Dictionary<string, byte[]>> error =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, byte[]>>>(
                () => client.GetManyBytesAsync(new[] { key0, key1 }));

        // chunk 1 (key0) answered; every later `m` — chunk 2, its redial,
        // and the retry pass's resend of the tail — failed.
        Assert.True(primary.MultiGetRequestCount >= 3, $"got {primary.MultiGetRequestCount} `m` requests");
        Assert.Equal(Encoding.UTF8.GetBytes("v0"), error.PartialValues[key0]);
        Assert.False(error.PartialValues.ContainsKey(key1));
        Assert.NotNull(error.InnerException);
    }

    [Fact]
    public async Task SetManyBytesAsyncThrowsPartialConnectionLostExceptionWhenALaterChunkFailsAfterAnEarlierOneSucceeded()
    {
        // SetMany counterpart to the GetMany regression above. Two ~600 KB
        // values force exactly two `o` sub-frames (same sizing as
        // SetManyBytesAsyncSplitsByCumulativeBytesWhenIndividuallyValidPairsSumPastTheCap
        // above, with 2 items instead of 3 so the split is deterministic);
        // the first sub-frame (k0) is actually stored before the second
        // (k1) fails at the connection level on both its original attempt
        // and the built-in redial's retry.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        var rng = new Random(411);
        var value0 = new byte[600_000];
        var value1 = new byte[600_000];
        rng.NextBytes(value0);
        rng.NextBytes(value1);
        var values = new Dictionary<string, byte[]> { ["k0"] = value0, ["k1"] = value1 };

        node.FailMultiSetFromRequestOnward(2);

        PartialConnectionLostException<HashSet<string>> error =
            await Assert.ThrowsAsync<PartialConnectionLostException<HashSet<string>>>(
                () => client.SetManyBytesAsync(values));

        Assert.True(
            node.MultiSetRequestCount >= 3,
            $"expected chunk 2's original attempt plus its redial retry (>= 3 total `o` requests), got {node.MultiSetRequestCount}");
        // The exact opposite of a bare exception implying total failure:
        // k0's chunk really did land on the server, and that must survive.
        Assert.Single(error.PartialValues);
        Assert.Contains("k0", error.PartialValues);
        Assert.DoesNotContain("k1", error.PartialValues);
        Assert.IsType<ConnectionLostException>(error.InnerException);
        Assert.True(node.Store.ContainsKey(MockNode.KeyOf(Bytes("k0"))));
        Assert.False(node.Store.ContainsKey(MockNode.KeyOf(Bytes("k1"))));
    }

    [Fact]
    public async Task SetManyBytesAsyncClusterLegDoesNotOvercountReplicaWriteFailuresWhenALaterChunkFailsAfterAnEarlierOneSucceeded()
    {
        // Regression for issue #411's cluster-mode counterpart:
        // RunMultiSetLegAsync used to treat a whole leg's connection
        // failure as EVERY key in that leg failing — for both the retry
        // list (primary-held keys) and ReplicaWriteFailures
        // (replica-held keys) — even when an earlier chunk of that SAME
        // leg had already completed. Two ~600 KB values that both
        // replicate onto the same node force that node's leg into two `o`
        // sub-frames; the first (key0) actually lands, and only the
        // second (key1) fails at the connection level (on both its
        // original attempt and the built-in redial's retry). Before this
        // fix, ReplicaWriteFailures would count 2 (both keys); the fix
        // must count only 1 (just key1, the one that genuinely failed).
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        string replicaName = Names[1];
        var keys = new List<string>();
        for (int i = 0; keys.Count < 2; i++)
        {
            Assert.True(i < 10_000, $"could not find 2 keys replicating onto {replicaName}");
            string candidate = $"leg-key-{i}";
            if (OwnersOf(candidate)[1] == replicaName) keys.Add(candidate);
        }
        string key0 = keys[0], key1 = keys[1];

        var rng = new Random(411);
        var value0 = new byte[600_000];
        var value1 = new byte[600_000];
        rng.NextBytes(value0);
        rng.NextBytes(value1);
        var values = new Dictionary<string, byte[]> { [key0] = value0, [key1] = value1 };

        MockNode replicaNode = cluster.Nodes[replicaName];
        replicaNode.FailMultiSetFromRequestOnward(2);

        // Both keys' primaries are healthy, so — mirroring
        // ADeadReplicaDoesNotFailWrites' own stance that a dead/failing
        // replica never fails a write — the batch as a whole succeeds
        // despite the replica leg's mid-batch connection failure.
        await client.SetManyBytesAsync(values);

        Assert.Equal(1, client.Stats().ReplicaWriteFailures);
        Assert.True(replicaNode.Store.ContainsKey(MockNode.KeyOf(Bytes(key0))));
        Assert.False(replicaNode.Store.ContainsKey(MockNode.KeyOf(Bytes(key1))));
    }

    // ── クラスタと複製 ────────────────────────────────────────────

    private sealed record Cluster(
        IReadOnlyDictionary<string, MockNode> Nodes, MockDiscovery Discovery) : IDisposable
    {
        public void Dispose()
        {
            Discovery.Dispose();
            foreach (MockNode node in Nodes.Values) node.Dispose();
        }
    }

    private static Cluster StartCluster(int replication)
    {
        var nodeA = new MockNode();
        var nodeB = new MockNode();
        var nodes = new Dictionary<string, MockNode> { [Names[0]] = nodeA, [Names[1]] = nodeB };
        var discovery = new MockDiscovery(
            nodes.Select(pair => (pair.Key, pair.Value.Address)).ToList(), replication);
        return new Cluster(nodes, discovery);
    }

    private static IReadOnlyList<string> OwnersOf(string key) =>
        new HashRing(Names).Owners(Bytes(key), 2);

    [Fact]
    public async Task RoutesAndReadsItsOwnWrites()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        for (int i = 0; i < 50; i++) await client.SetAsync($"key-{i}", $"value-{i}");
        for (int i = 0; i < 50; i++)
        {
            Assert.Equal($"value-{i}", await client.GetAsync($"key-{i}"));
        }

        int[] sizes = cluster.Nodes.Values.Select(node => node.Store.Count).ToArray();
        Assert.Equal(50, sizes.Sum());
        Assert.All(sizes, size => Assert.True(size > 0));
    }

    [Fact]
    public async Task WrongNodeTriggersRefreshAndOneRetry()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        await client.SetAsync("some-key", "v");
        MockNode owner = cluster.Nodes[new HashRing(Names).Route(Bytes("some-key"))];

        owner.AnswerWrongNodeOnce();
        Assert.Equal("v", await client.GetAsync("some-key"));

        owner.AnswerWrongNodeOnce();
        owner.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(() => client.GetAsync("some-key"));
    }

    [Fact]
    public async Task FansWritesOutToEveryOwner()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        Assert.Equal(2, client.Replication);

        for (int i = 0; i < 20; i++) await client.SetAsync($"key-{i}", "v");
        for (int i = 0; i < 20; i++)
        {
            string stored = MockNode.KeyOf(Bytes($"key-{i}"));
            foreach (var (name, node) in cluster.Nodes)
            {
                Assert.True(node.Store.ContainsKey(stored), $"key-{i} missing from {name}");
            }
        }
    }

    [Fact]
    public async Task ReadsFailOverWhenThePrimaryDies()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        await client.SetAsync("survives", "still here");
        cluster.Nodes[OwnersOf("survives")[0]].Dispose();
        await Task.Delay(50);

        Assert.Equal("still here", await client.GetAsync("survives"));
    }

    [Fact]
    public async Task GetManyReadsFromTheNextOwnerWhenAPrimaryIsUnreachable()
    {
        // A primary that cannot be reached at the connection level (here a
        // closed port; in the field a dead node, or a certificate this
        // client cannot verify) must not fail the keys it owns: with R=2
        // the replica holds them, and a single GetAsync would already have
        // fallen over to it. Discovery is left as it is — the client's
        // ring still names the dead node as primary.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        var values = new Dictionary<string, string>();
        for (int i = 0; i < 24; i++) values[$"key-{i}"] = $"value-{i}";
        await client.SetManyAsync(values);
        string dead = Names[0];
        Assert.Contains(values.Keys, key => OwnersOf(key)[0] == dead);
        cluster.Nodes[dead].Dispose();
        await Task.Delay(50); // let the FIN land

        Dictionary<string, string> got = await client.GetManyAsync(values.Keys.ToList());
        Assert.Equal(values, got);
    }

    [Fact]
    public async Task GetManyReportsAnUnreachableOwnerAsAConnectionLossNotWrongNode()
    {
        // R=1: the only owner of some keys is gone. Nothing answered `W`,
        // so the error must not be the wrong-node one; the keys the live
        // node owns are still returned, attached to the exception.
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        var values = new Dictionary<string, string>();
        for (int i = 0; i < 24; i++) values[$"key-{i}"] = $"value-{i}";
        await client.SetManyAsync(values);
        string dead = Names[0];
        string live = Names[1];
        Dictionary<string, string> liveValues = values
            .Where(pair => new HashRing(Names).Owners(Bytes(pair.Key), 1)[0] == live)
            .ToDictionary(pair => pair.Key, pair => pair.Value);
        Assert.True(liveValues.Count > 0 && liveValues.Count < values.Count, "both nodes must own some keys");
        cluster.Nodes[dead].Dispose();
        await Task.Delay(50); // let the FIN land

        PartialConnectionLostException<Dictionary<string, string>> error =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, string>>>(
                () => client.GetManyAsync(values.Keys.ToList()));
        Assert.IsNotAssignableFrom<WrongNodeException>(error);
        Assert.Equal(liveValues, error.PartialValues);
        Assert.NotNull(error.InnerException);
    }

    [Fact]
    public async Task ADeadReplicaDoesNotFailWrites()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        IReadOnlyList<string> owners = OwnersOf("written-anyway");
        cluster.Nodes[owners[1]].Dispose();
        await Task.Delay(50);

        await client.SetAsync("written-anyway", "v");
        Assert.True(cluster.Nodes[owners[0]].Store.ContainsKey(MockNode.KeyOf(Bytes("written-anyway"))));
        Assert.Equal("v", await client.GetAsync("written-anyway"));
    }

    [Fact]
    public async Task WritesRouteAroundADeadPrimaryOnceDiscoveryDropsIt()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "written-after-primary-death";
        IReadOnlyList<string> owners = OwnersOf(key);

        // The primary dies AND discovery has already noticed: the first
        // write attempt fails on the dead primary, forcing a refresh that
        // re-ranks onto the survivor, and the retry succeeds.
        cluster.Nodes[owners[0]].Dispose();
        cluster.Discovery.SetNodes(new[] { (owners[1], cluster.Nodes[owners[1]].Address) });
        await Task.Delay(50);

        await client.SetAsync(key, "v");
        Assert.Equal("v", await client.GetAsync(key));
    }

    [Fact]
    public async Task FansDeletesOutToEveryOwner()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        await client.SetAsync("gone-everywhere", "v");
        Assert.True(await client.DeleteAsync("gone-everywhere"));
        string stored = MockNode.KeyOf(Bytes("gone-everywhere"));
        foreach (MockNode node in cluster.Nodes.Values)
        {
            Assert.False(node.Store.ContainsKey(stored));
        }
    }

    // ── クラスタでのバッチ get/set (issue #151) ─────────────────────

    [Fact]
    public async Task BatchedGetSetRouteAcrossOwnersAndReassembleInCallerOrder()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        var keys = new List<string>();
        var values = new Dictionary<string, string>();
        for (int i = 0; i < 20; i++)
        {
            keys.Add($"key-{i}");
            values[$"key-{i}"] = $"value-{i}";
        }
        await client.SetManyAsync(values);
        Assert.Equal(values, await client.GetManyAsync(keys));

        int totalStored = cluster.Nodes.Values.Sum(node => node.Store.Count);
        Assert.Equal(20, totalStored);
        Assert.All(cluster.Nodes.Values, node => Assert.False(node.Store.IsEmpty));
    }

    [Fact]
    public async Task BatchedWritesFanOutToEveryOwnerWhenReplicated()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        var values = new Dictionary<string, string>();
        for (int i = 0; i < 10; i++) values[$"key-{i}"] = "v";
        await client.SetManyAsync(values);
        foreach (string key in values.Keys)
        {
            string stored = MockNode.KeyOf(Bytes(key));
            foreach (var (name, node) in cluster.Nodes)
            {
                Assert.True(node.Store.ContainsKey(stored), $"{key} missing from {name}");
            }
        }
        Assert.Equal(values.Count, (await client.GetManyAsync(values.Keys.ToList())).Count);
    }

    [Fact]
    public async Task ADeadReplicaDoesNotFailABatchedWrite()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        IReadOnlyList<string> owners = OwnersOf("written-anyway");
        cluster.Nodes[owners[1]].Dispose();
        await Task.Delay(50);

        await client.SetManyAsync(new Dictionary<string, string> { ["written-anyway"] = "v" });
        Assert.True(cluster.Nodes[owners[0]].Store.ContainsKey(MockNode.KeyOf(Bytes("written-anyway"))));
        Assert.Equal(
            new Dictionary<string, string> { ["written-anyway"] = "v" },
            await client.GetManyAsync(new[] { "written-anyway" }));
    }

    [Fact]
    public async Task BatchedGetWrongNodeTriggersRefreshAndOneRetry()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        await client.SetManyAsync(new Dictionary<string, string> { ["some-key"] = "v" });
        MockNode owner = cluster.Nodes[new HashRing(Names).Route(Bytes("some-key"))];

        owner.AnswerWrongNodeOnce();
        Assert.Equal(
            new Dictionary<string, string> { ["some-key"] = "v" },
            await client.GetManyAsync(new[] { "some-key" }));

        owner.AnswerWrongNodeOnce();
        owner.AnswerWrongNodeOnce();
        PartialWrongNodeException<Dictionary<string, byte[]>> failure =
            await Assert.ThrowsAsync<PartialWrongNodeException<Dictionary<string, byte[]>>>(
                () => client.GetManyBytesAsync(new[] { "some-key" }));
        Assert.Empty(failure.PartialValues);
    }

    [Fact]
    public async Task BatchedSetWrongNodeTriggersRefreshAndOneRetry()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        MockNode owner = cluster.Nodes[new HashRing(Names).Route(Bytes("some-key"))];

        owner.AnswerWrongNodeOnce();
        await client.SetManyAsync(new Dictionary<string, string> { ["some-key"] = "v" });
        Assert.Equal(
            new Dictionary<string, string> { ["some-key"] = "v" },
            await client.GetManyAsync(new[] { "some-key" }));

        owner.AnswerWrongNodeOnce();
        owner.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(
            () => client.SetManyAsync(new Dictionary<string, string> { ["some-key"] = "v2" }));
    }

    // ── incr / decr (issue #129) ─────────────────────────────────

    [Fact]
    public async Task IncrOnAMissingKeyReturnsNull()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        // Same not-found convention as GetAsync's miss (null, not an
        // exception) — INCR never creates a counter from nothing.
        Assert.Null(await client.IncrAsync("missing", 1));
        // The request still reached the node exactly once.
        Assert.Equal(1, node.IncrRequestCount);
    }

    [Fact]
    public async Task IncrOnANonNumericStoredValueThrowsNotNumeric()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("greeting", "hello");
        await Assert.ThrowsAsync<NotNumericException>(() => client.IncrAsync("greeting", 1));
        // Untouched — a not-numeric INCR must not have mutated the entry.
        Assert.Equal("hello", await client.GetAsync("greeting"));
    }

    [Fact]
    public async Task ASuccessfulIncrReturnsTheNewValue()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "10");
        Assert.Equal(13, await client.IncrAsync("counter", 3));
        Assert.Equal(10, await client.IncrAsync("counter", -3));
        Assert.Equal("10", await client.GetAsync("counter"));
    }

    [Fact]
    public async Task DecrWithAPositiveAmountMatchesIncrWithTheEquivalentNegativeDelta()
    {
        using var nodeA = new MockNode();
        using var nodeB = new MockNode();
        using NanocachedClient clientA = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", nodeA.Port));
        using NanocachedClient clientB = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", nodeB.Port));

        await clientA.SetAsync("counter", "100");
        await clientB.SetAsync("counter", "100");

        long? viaDecr = await clientA.DecrAsync("counter", 7);
        long? viaNegativeIncr = await clientB.IncrAsync("counter", -7);

        Assert.Equal(viaNegativeIncr, viaDecr);
        Assert.Equal(93, viaDecr);
        // DecrAsync sends the same "i" opcode with a negated delta, never
        // a different wire op.
        Assert.Equal("i 0 7 -7", nodeA.LastIncrHeader);
    }

    [Fact]
    public async Task DecrRejectsLongMinValueDeltaWithoutTouchingTheWire()
    {
        // issue #182: long.MinValue has no valid positive long negation
        // (two's complement wraps it back to itself), so a naive -delta
        // would silently turn Decr(long.MinValue) into an Incr by +2^63
        // instead of failing. Assert it is rejected before any "i" frame
        // is sent.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "100");
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.DecrAsync("counter", long.MinValue));
        Assert.Equal(0, node.IncrRequestCount);

        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("counter", "100");
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ns.DecrAsync("counter", long.MinValue));
        Assert.Equal(0, node.IncrRequestCount);
    }

    [Fact]
    public async Task IncrFrameIsExactlyTheWireGrammarNamespacedAndAlwaysIncludingNamespaceLength()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "1");
        await client.IncrAsync("counter", 41);
        // Default (empty) namespace still carries an explicit namespace
        // length of 0 on the wire — "i" has no legacy uppercase form to
        // fall back to.
        Assert.Equal("i 0 7 41", node.LastIncrHeader);

        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("counter", "1");
        await ns.IncrAsync("counter", -5);
        Assert.Equal("i 5 7 -5", node.LastIncrHeader);
    }

    [Fact]
    public async Task IncrFrameCarriesTheTagOnATaggedConnection()
    {
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "1");
        await client.IncrAsync("counter", 2);
        // "i <ns-len> <key-len> <delta> <tag>" — the tag is the trailing
        // header field, exactly like every other request on a tagged
        // connection.
        string[] fields = node.LastIncrHeader!.Split(' ');
        Assert.Equal(5, fields.Length);
        Assert.Equal(new[] { "i", "0", "7", "2" }, fields[..4]);
        Assert.True(uint.TryParse(fields[4], out _));
    }

    [Fact]
    public async Task IncrOnAnEntryWithATtlRoundTripsThatTtlAndNeverChangesIt()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "1", ttlSeconds: 60);
        Assert.Equal(2, await client.IncrAsync("counter", 1));
        Assert.Equal(60, node.LastSetTtl);
    }

    [Fact]
    public async Task IncrPropagatesNotNumericOnATaggedConnection()
    {
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("greeting", "hello");
        await Assert.ThrowsAsync<NotNumericException>(() => client.IncrAsync("greeting", 1));
    }

    [Fact]
    public async Task WrongNodeOnIncrPropagatesInSingleMode()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        node.AnswerWrongNodeOnce();
        // No discovery/ring to refresh from in single mode, same as
        // WrongNodePropagatesInSingleMode for Get.
        await Assert.ThrowsAsync<WrongNodeException>(() => client.IncrAsync("counter", 1));
    }

    [Fact]
    public async Task IncrIsRetriedAfterAServerFinBeforeTheRequestWasEverSent()
    {
        // issue #225: the connection died BEFORE this Incr's frame could be
        // written at all (the idle-FIN case, same setup as
        // TransparentlyReconnectsAfterAServerFin) — nothing reached the
        // server, so redialing and resending is exactly as safe as it is
        // for Get/Set/Delete, and the client's built-in retry-once must
        // still heal it transparently.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "10");
        node.DropConnections();
        await Task.Delay(50); // let the FIN land

        Assert.Equal(13, await client.IncrAsync("counter", 3));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task IncrIsNeverReplayedWhenThePrimaryAppliedItButTheReplyWasLost()
    {
        // issue #225 — the actual bug: the server received the `i` request,
        // applied it (mutating its store), and only then closed the
        // connection instead of replying. A blind redial-and-retry (the
        // idempotent Get/Set/Delete policy) would double-apply this
        // increment. The client must instead surface ConnectionLostException
        // and leave the counter incremented exactly once.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("counter", "10");
        node.FailIncrAfterApplyOnce();

        await Assert.ThrowsAsync<ConnectionLostException>(() => client.IncrAsync("counter", 3));

        // Exactly one `i` reached the server — proving the client never
        // attempted a replay.
        Assert.Equal(1, node.IncrRequestCount);
        // Reconnects lazily on the next call — the counter was applied
        // exactly once by the failed attempt above, never replayed.
        Assert.Equal("13", await client.GetAsync("counter"));
    }

    [Fact]
    public async Task IncrThroughTheOuterClusterRetryIsNeverReplayedEither()
    {
        // issue #225: in cluster mode (a real ring, unlike the single-mode
        // tests above), a WrongNodeException OR a ConnectionLostException
        // out of the primary leg is normally caught by WithClusterRetryAsync,
        // which force-refreshes the ring and runs the WHOLE operation
        // again — exactly the right thing for a stale-routing WrongNode,
        // but exactly the same double-apply risk as the inner
        // ApplyReconnectingAsync retry if it fired on a
        // possibly-already-applied Incr too. This proves that OUTER layer
        // is gated the same way: the primary applies the increment, then
        // drops the connection instead of replying, and the whole
        // IncrAsync call must still surface ConnectionLostException without
        // WithClusterRetryAsync re-running IncrPrimaryThenReplicateAsync
        // (which would send a second `i` and double-apply it).
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "outer-retry-counter";
        await client.SetAsync(key, "10");
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        primary.FailIncrAfterApplyOnce();

        await Assert.ThrowsAsync<ConnectionLostException>(() => client.IncrAsync(key, 3));

        // If WithClusterRetryAsync had replayed the whole call, this would
        // be 2 (and the stored value "16" instead of "13").
        Assert.Equal(1, primary.IncrRequestCount);
        Assert.Equal("13", await client.GetAsync(key));
    }

    [Fact]
    public async Task OnlyThePrimaryEverRunsIncrReplicasReceiveTheResultAsAnOrdinarySet()
    {
        // The single most important test for issue #129: replaying the
        // increment on a replica (instead of forwarding the primary's
        // literal result) would let that replica drift from the primary.
        // Seeding both owners with the SAME starting value means a buggy
        // implementation that mistakenly replays "i" on the replica would
        // still land on the same final byte value here — so the real
        // proof isn't the stored value, it's that the replica's own
        // IncrRequestCount stays exactly 0.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-counter";
        await client.SetAsync(key, "10");
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.Equal(15, await client.IncrAsync(key, 5));

        Assert.Equal(1, primary.IncrRequestCount);
        Assert.Equal(0, replica.IncrRequestCount);

        string storeKey = MockNode.KeyOf(Bytes(key));
        Assert.Equal(Bytes("15"), primary.Store[storeKey]);
        Assert.Equal(Bytes("15"), replica.Store[storeKey]);
    }

    [Fact]
    public async Task IncrReplicationForwardsTheResultingTtlToTheReplicaViaSet()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "ttl-counter";
        await client.SetAsync(key, "1", ttlSeconds: 45);
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.Equal(2, await client.IncrAsync(key, 1));

        // Verified via the replica's own recorded state, not the
        // primary's — this is what proves the TTL actually rode along on
        // the replica-leg Set frame.
        Assert.Equal(45, replica.LastSetTtl);
    }

    [Fact]
    public async Task AMissedIncrTouchesNoReplicaAtAll()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "never-set";
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.Null(await client.IncrAsync(key, 1));

        Assert.Equal(1, primary.IncrRequestCount);
        Assert.Equal(0, replica.IncrRequestCount);
        Assert.False(replica.Store.ContainsKey(MockNode.KeyOf(Bytes(key))));
    }

    [Fact]
    public async Task NamespacedIncrRoutesByNamespaceAndKeyAndReplicatesTheResultOnly()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        byte[] namespaceBytes = Bytes("users");
        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("counter", "1");

        IReadOnlyList<string> owners = new HashRing(Names).Owners(namespaceBytes, Bytes("counter"), 2);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.Equal(2, await ns.IncrAsync("counter", 1));
        Assert.Equal(1, primary.IncrRequestCount);
        Assert.Equal(0, replica.IncrRequestCount);
        Assert.Equal(Bytes("2"), replica.Store[MockNode.KeyOf(namespaceBytes, Bytes("counter"))]);
    }

    [Fact]
    public async Task IncrDecrRejectCompressionBeforeAnyIo()
    {
        // issue #321: incr/decr forwards the primary's literal ASCII
        // result to replicas without a marker byte, while a
        // Compress-enabled client always tries to decompress on Get — so
        // reading an incremented key back is guaranteed to fail. Reject
        // up front instead, before the request ever reaches the wire.
        using var node = new MockNode();
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));

        await Assert.ThrowsAsync<CompressionIncompatibleException>(() => client.IncrAsync("counter", 1));
        await Assert.ThrowsAsync<CompressionIncompatibleException>(() => client.DecrAsync("counter", 1));

        NanocachedNamespace ns = client.Namespace("users");
        await Assert.ThrowsAsync<CompressionIncompatibleException>(() => ns.IncrAsync("counter", 1));
        await Assert.ThrowsAsync<CompressionIncompatibleException>(() => ns.DecrAsync("counter", 1));

        Assert.Equal(0, node.IncrRequestCount);
    }

    // ── compare-and-set (issue #141) ─────────────────────────────

    [Fact]
    public void ContentDigestMatchesThePinnedCrossLanguageVector()
    {
        // SHA-256 of the UTF-8 bytes "nanocached-cas-vector" truncated to
        // the first 16 bytes, lowercase hex — pinned identically into the
        // Rust server and every SDK. A mismatch here means CAS silently
        // breaks across languages.
        Assert.Equal(
            "36287141940ca57acbd7695ccdde9d43",
            NanocachedClient.ContentDigest(Bytes("nanocached-cas-vector")));
    }

    [Fact]
    public async Task PutIfAbsentSucceedsOnlyWhenTheKeyIsMissing()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        Assert.True(await client.PutIfAbsentAsync("k", "v1"));
        Assert.Equal("v1", await client.GetAsync("k"));

        // Already present — a condition mismatch is a normal boolean
        // outcome, never an exception, and must not overwrite the
        // existing value.
        Assert.False(await client.PutIfAbsentAsync("k", "v2"));
        Assert.Equal("v1", await client.GetAsync("k"));
        Assert.Equal(2, node.CasRequestCount);
    }

    [Fact]
    public async Task ReplaceIfPresentSucceedsOnlyWhenTheKeyExists()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        Assert.False(await client.ReplaceIfPresentAsync("k", "v1"));
        Assert.Null(await client.GetAsync("k"));

        await client.SetAsync("k", "v1");
        Assert.True(await client.ReplaceIfPresentAsync("k", "v2"));
        Assert.Equal("v2", await client.GetAsync("k"));
    }

    [Fact]
    public async Task ReplaceSucceedsOnlyWhenTheDigestMatchesExactly()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v1");
        var got = await client.GetWithTokenAsync("k");
        Assert.NotNull(got);
        Assert.Equal("v1", got!.Value.Value);

        // A stale/reconstructed digest that doesn't match the current
        // stored bytes is a mismatch, not an exception.
        Assert.False(await client.ReplaceAsync("k", NanocachedClient.ContentDigest(Bytes("not-v1")), "v2"));
        Assert.Equal("v1", await client.GetAsync("k"));

        Assert.True(await client.ReplaceAsync("k", got.Value.Token, "v2"));
        Assert.Equal("v2", await client.GetAsync("k"));
    }

    [Fact]
    public async Task ReplaceIsRetriedAfterAServerFinBeforeTheRequestWasEverSent()
    {
        // issue #225: same idle-FIN setup as
        // IncrIsRetriedAfterAServerFinBeforeTheRequestWasEverSent — nothing
        // reached the server, so the built-in retry-once must still heal
        // it transparently for CAS too.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v1");
        string token = NanocachedClient.ContentDigest(Bytes("v1"));
        node.DropConnections();
        await Task.Delay(50); // let the FIN land

        Assert.True(await client.ReplaceAsync("k", token, "v2"));
        Assert.Equal("v2", await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task ReplaceIsNeverReplayedWhenThePrimaryAppliedItButTheReplyWasLost()
    {
        // issue #225 — the actual bug, for CAS: the server received the
        // `k` request, applied it (mutating its store), and only then
        // closed the connection instead of replying `S`. A blind
        // redial-and-retry would resend the same digest-conditioned write;
        // since the stored value already changed, a replay could either
        // fail as a spurious mismatch or, with a self-matching new value,
        // silently re-apply — either way the client must not guess. It
        // must surface ConnectionLostException and leave the value
        // replaced exactly once.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v1");
        string token = NanocachedClient.ContentDigest(Bytes("v1"));
        node.FailCasAfterApplyOnce();

        await Assert.ThrowsAsync<ConnectionLostException>(() => client.ReplaceAsync("k", token, "v2"));

        // Exactly one `k` reached the server — proving the client never
        // attempted a replay.
        Assert.Equal(1, node.CasRequestCount);
        // Reconnects lazily on the next call — the value was replaced
        // exactly once by the failed attempt above, never replayed.
        Assert.Equal("v2", await client.GetAsync("k"));
    }

    [Fact]
    public async Task ReplaceThroughTheOuterClusterRetryIsNeverReplayedEither()
    {
        // issue #225: the CAS counterpart of
        // IncrThroughTheOuterClusterRetryIsNeverReplayedEither — proves
        // WithClusterRetryAsync's own force-refresh-and-retry (not just the
        // inner ApplyReconnectingAsync-style redial) is also gated: the
        // primary applies the CAS, then drops the connection instead of
        // replying, and the whole ReplaceAsync call must surface
        // ConnectionLostException without re-running
        // CasPrimaryThenReplicateAsync a second time.
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "outer-retry-cas";
        await client.SetAsync(key, "v1");
        string token = NanocachedClient.ContentDigest(Bytes("v1"));
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        primary.FailCasAfterApplyOnce();

        await Assert.ThrowsAsync<ConnectionLostException>(() => client.ReplaceAsync(key, token, "v2"));

        // If WithClusterRetryAsync had replayed the whole call, this would
        // be 2, and the second (replayed) `k` would fail as a mismatch
        // against the already-updated stored value.
        Assert.Equal(1, primary.CasRequestCount);
        Assert.Equal("v2", await client.GetAsync(key));
    }

    [Fact]
    public async Task DeleteIfMatchesSucceedsOnlyWhenTheDigestMatchesExactly()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v1");
        string wrongToken = NanocachedClient.ContentDigest(Bytes("not-v1"));
        Assert.False(await client.DeleteIfMatchesAsync("k", wrongToken));
        Assert.Equal("v1", await client.GetAsync("k"));

        var got = await client.GetWithTokenAsync("k");
        Assert.NotNull(got);
        Assert.True(await client.DeleteIfMatchesAsync("k", got!.Value.Token));
        Assert.Null(await client.GetAsync("k"));

        // A missing key is also a mismatch, never an exception.
        Assert.False(await client.DeleteIfMatchesAsync("k", got.Value.Token));
    }

    [Fact]
    public async Task GetWithTokenOnAMissingKeyReturnsNull()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        Assert.Null(await client.GetWithTokenAsync("missing"));
        Assert.Null(await client.GetBytesWithTokenAsync("missing"));
    }

    [Fact]
    public async Task CasFrameIsExactlyTheWireGrammarForEachConditionForm()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        // A — putIfAbsent, no ttl.
        await client.PutIfAbsentAsync("k1", "v1");
        Assert.Equal("k 0 2 2 A", node.LastCasHeader);

        // P — the two-argument replace(key, value), with a ttl.
        await client.SetAsync("k2", "v1");
        await client.ReplaceIfPresentAsync("k2", "v2", ttlSeconds: 30);
        Assert.Equal("k 0 2 2 P 30", node.LastCasHeader);

        // A 32-character hex digest — the three-argument replace(key, old, new).
        await client.SetAsync("k3", "v1");
        string token = NanocachedClient.ContentDigest(Bytes("v1"));
        await client.ReplaceAsync("k3", token, "v2");
        Assert.Equal($"k 0 2 2 {token}", node.LastCasHeader);

        // x — the two-argument remove(key, old); <cond> here is always a digest.
        await client.SetAsync("k4", "v1");
        string token4 = NanocachedClient.ContentDigest(Bytes("v1"));
        await client.DeleteIfMatchesAsync("k4", token4);
        Assert.Equal($"x 0 2 {token4}", node.LastCasDeleteHeader);
    }

    [Fact]
    public async Task CasFrameIsAlwaysNamespaced()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.PutIfAbsentAsync("k", "v");
        // Default (empty) namespace still carries an explicit namespace
        // length of 0 on the wire — "k"/"x" have no legacy uppercase form
        // to fall back to, like "i".
        Assert.Equal("k 0 1 1 A", node.LastCasHeader);

        NanocachedNamespace ns = client.Namespace("users");
        await ns.PutIfAbsentAsync("k", "v");
        Assert.Equal("k 5 1 1 A", node.LastCasHeader);
    }

    // issue #223: a caller-supplied CAS token is embedded into the "k"/"x"
    // headers as a bare, non-length-prefixed field — an unvalidated token
    // (e.g. forwarded from external input) could contain '\n' and smuggle
    // an extra pipelined request onto the connection. ReplaceAsync and
    // DeleteIfMatchesAsync (and the NanocachedNamespace wrapper, which
    // shares the same internal entry point) must reject a malformed token
    // synchronously, before any frame is built — mirroring the ttl/empty-key
    // checks above and Java's validateToken.
    [Fact]
    public async Task RejectsMalformedCasTokensBeforeBuildingAnyFrame()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v1");
        string validToken = NanocachedClient.ContentDigest(Bytes("v1"));

        // Uppercase hex is not accepted — the digest is always lowercase.
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.ReplaceAsync("k", validToken.ToUpperInvariant(), "v2"));
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.DeleteIfMatchesAsync("k", validToken.ToUpperInvariant()));

        // Wrong length (short and long).
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.ReplaceAsync("k", validToken[..31], "v2"));
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.DeleteIfMatchesAsync("k", validToken + "a"));

        // An embedded newline — the actual header-injection vector.
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.ReplaceAsync("k", "a\nS 0 0\n" + new string('a', 24), "v2"));
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.DeleteIfMatchesAsync("k", "a\nS 0 0\n" + new string('a', 24)));

        // Empty token.
        await Assert.ThrowsAsync<ArgumentException>(() => client.ReplaceAsync("k", "", "v2"));
        await Assert.ThrowsAsync<ArgumentException>(() => client.DeleteIfMatchesAsync("k", ""));

        // Rejected client-side, before any request frame — the value is
        // untouched and no extra request reached the connection.
        Assert.Equal("v1", await client.GetAsync("k"));
        Assert.Equal(1, node.ConnectionCount);
    }

    [Fact]
    public async Task RejectsMalformedCasTokensOnTheNamespaceWrapper()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        NanocachedNamespace ns = client.Namespace("users");

        await ns.SetAsync("k", "v1");

        await Assert.ThrowsAsync<ArgumentException>(() => ns.ReplaceAsync("k", "not-hex", "v2"));
        await Assert.ThrowsAsync<ArgumentException>(() => ns.DeleteIfMatchesAsync("k", "not-hex"));
    }

    [Fact]
    public async Task CasFrameCarriesTheTagOnATaggedConnection()
    {
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.PutIfAbsentAsync("k", "v");
        string[] fields = node.LastCasHeader!.Split(' ');
        Assert.Equal(6, fields.Length);
        Assert.Equal(new[] { "k", "0", "1", "1", "A" }, fields[..5]);
        Assert.True(uint.TryParse(fields[5], out _));

        await client.SetAsync("k2", "v");
        string token = NanocachedClient.ContentDigest(Bytes("v"));
        await client.DeleteIfMatchesAsync("k2", token);
        fields = node.LastCasDeleteHeader!.Split(' ');
        Assert.Equal(5, fields.Length);
        Assert.Equal(new[] { "x", "0", "2", token }, fields[..4]);
        Assert.True(uint.TryParse(fields[4], out _));
    }

    [Fact]
    public async Task WrongNodeOnCasPropagatesInSingleMode()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        node.AnswerWrongNodeOnce();
        // No discovery/ring to refresh from in single mode, same as
        // WrongNodeOnIncrPropagatesInSingleMode.
        await Assert.ThrowsAsync<WrongNodeException>(() => client.PutIfAbsentAsync("k", "v"));
    }

    [Fact]
    public async Task WrongNodeOnCasDeletePropagatesInSingleMode()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        node.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(
            () => client.DeleteIfMatchesAsync("k", NanocachedClient.ContentDigest(Bytes("v"))));
    }

    [Fact]
    public async Task GetWithTokenComputesTheDigestFromTheRawWireBytesNotTheDecompressedValue()
    {
        // The critical compression correctness point: with Compress
        // enabled, the server never decompresses — it only ever sees the
        // marker-prefixed wire bytes — so the digest MUST be computed over
        // those exact bytes, not the plaintext GetAsync ultimately
        // returns, or a real server could never match it.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port, 64));

        string value = new('x', 1000);
        await client.SetAsync("k", value);

        byte[] raw = node.Store[MockNode.KeyOf(Bytes("k"))];
        Assert.Equal(0x01, raw[0]); // actually stored compressed

        var got = await client.GetWithTokenAsync("k");
        Assert.NotNull(got);
        Assert.Equal(value, got!.Value.Value);
        Assert.Equal(NanocachedClient.ContentDigest(raw), got.Value.Token);

        // End-to-end: a k frame conditioned on this token must succeed
        // against the mock's own from-scratch digest computation over the
        // same raw bytes — proof the two sides actually agree, not just
        // that this SDK's own math is self-consistent.
        Assert.True(await client.ReplaceAsync("k", got.Value.Token, "new-value"));
        Assert.Equal("new-value", await client.GetAsync("k"));
    }

    [Fact]
    public async Task OnlyThePrimaryEverRunsCasReplicasReceiveTheResultAsAnOrdinarySet()
    {
        // The single most important test for issue #141's `k` op:
        // replaying the CAS on a replica (instead of forwarding the
        // primary's literal result) could let that replica evaluate the
        // digest condition against its own, independently-diverged copy
        // and reach a DIFFERENT outcome than the primary just did. Seeding
        // the two owners with DIFFERENT existing values makes this
        // concrete: a buggy replay-based implementation would find the
        // replica's own value doesn't match the digest and leave it
        // untouched — only forwarding the primary's literal result forces
        // both copies identical, and CasRequestCount proves the replica
        // was never asked to evaluate anything at all.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key";
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        string storeKey = MockNode.KeyOf(Bytes(key));
        primary.Store[storeKey] = Bytes("old-primary");
        replica.Store[storeKey] = Bytes("old-replica"); // deliberately different

        string token = NanocachedClient.ContentDigest(Bytes("old-primary"));
        Assert.True(await client.ReplaceAsync(key, token, "new-value"));

        Assert.Equal(1, primary.CasRequestCount);
        Assert.Equal(0, replica.CasRequestCount);

        Assert.Equal(Bytes("new-value"), primary.Store[storeKey]);
        Assert.Equal(Bytes("new-value"), replica.Store[storeKey]);
    }

    [Fact]
    public async Task AMismatchedCasTouchesNoReplicaAtAll()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "already-there";
        await client.SetAsync(key, "v1");
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        // putIfAbsent against an existing key is a mismatch — nothing was
        // written, so there is nothing to forward.
        Assert.False(await client.PutIfAbsentAsync(key, "v2"));

        Assert.Equal(1, primary.CasRequestCount);
        Assert.Equal(0, replica.CasRequestCount);
        Assert.Equal(Bytes("v1"), replica.Store[MockNode.KeyOf(Bytes(key))]);
    }

    [Fact]
    public async Task OnlyThePrimaryEverRunsCasDeleteReplicasReceiveAnOrdinaryDelete()
    {
        // As above, for `x`: seeding the replica with a value that would
        // NOT match the digest condition proves the replica is never
        // asked to evaluate it — only the primary's success is ever
        // forwarded, as an ordinary Delete.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key-2";
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        string storeKey = MockNode.KeyOf(Bytes(key));
        primary.Store[storeKey] = Bytes("old-primary");
        replica.Store[storeKey] = Bytes("old-replica"); // deliberately different

        string token = NanocachedClient.ContentDigest(Bytes("old-primary"));
        Assert.True(await client.DeleteIfMatchesAsync(key, token));

        Assert.Equal(1, primary.CasDeleteRequestCount);
        Assert.Equal(0, replica.CasDeleteRequestCount);

        Assert.False(primary.Store.ContainsKey(storeKey));
        Assert.False(replica.Store.ContainsKey(storeKey));
    }

    [Fact]
    public async Task AMissedCasDeleteTouchesNoReplicaAtAll()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "never-set";
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.False(await client.DeleteIfMatchesAsync(key, NanocachedClient.ContentDigest(Bytes("v"))));

        Assert.Equal(1, primary.CasDeleteRequestCount);
        Assert.Equal(0, replica.CasDeleteRequestCount);
    }

    [Fact]
    public async Task NamespacedCasRoutesByNamespaceAndKeyAndReplicatesTheResultOnly()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        byte[] namespaceBytes = Bytes("users");
        NanocachedNamespace ns = client.Namespace("users");

        IReadOnlyList<string> owners = new HashRing(Names).Owners(namespaceBytes, Bytes("k"), 2);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.True(await ns.PutIfAbsentAsync("k", "v1"));
        Assert.Equal(1, primary.CasRequestCount);
        Assert.Equal(0, replica.CasRequestCount);
        Assert.Equal(Bytes("v1"), replica.Store[MockNode.KeyOf(namespaceBytes, Bytes("k"))]);

        var got = await ns.GetWithTokenAsync("k");
        Assert.NotNull(got);
        Assert.True(await ns.DeleteIfMatchesAsync("k", got!.Value.Token));
        Assert.Equal(1, primary.CasDeleteRequestCount);
        Assert.Equal(0, replica.CasDeleteRequestCount);
        Assert.False(replica.Store.ContainsKey(MockNode.KeyOf(namespaceBytes, Bytes("k"))));
    }

    // ── namespaces (issue #105) ──────────────────────────────────

    [Fact]
    public async Task NamespaceIsolatesEntriesWithTheSameKeyName()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace users = client.Namespace("users");
        NanocachedNamespace orders = client.Namespace("orders");

        await users.SetAsync("k", "from users");
        await orders.SetAsync("k", "from orders");
        await client.SetAsync("k", "from default");

        // Same key name, three independent entries: the default
        // namespace and each of the two named ones.
        Assert.Equal("from users", await users.GetAsync("k"));
        Assert.Equal("from orders", await orders.GetAsync("k"));
        Assert.Equal("from default", await client.GetAsync("k"));
        Assert.Equal(3, node.Store.Count);

        Assert.True(await users.DeleteAsync("k"));
        Assert.Null(await users.GetAsync("k"));
        // Deleting from "users" must not touch the other two namespaces.
        Assert.Equal("from orders", await orders.GetAsync("k"));
        Assert.Equal("from default", await client.GetAsync("k"));
    }

    [Fact]
    public async Task NamespaceAcceptsRawBytesIncludingNonUtf8()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        byte[] binaryNamespace = { 0xff, 0x00, 0x10 };
        NanocachedNamespace ns = client.Namespace(binaryNamespace);
        Assert.Equal(binaryNamespace, ns.NamespaceBytes);

        await ns.SetAsync(Bytes("k"), Bytes("v"));
        Assert.Equal(Bytes("v"), await ns.GetBytesAsync(Bytes("k")));
        Assert.True(await ns.DeleteAsync(Bytes("k")));
        Assert.Null(await ns.GetBytesAsync(Bytes("k")));
    }

    [Fact]
    public async Task EmptyNamespaceIsEquivalentToTheRootClientAndSendsLegacyFrames()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace root = client.Namespace("");
        Assert.Equal("", root.Namespace);
        Assert.Empty(root.NamespaceBytes);

        await root.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k")); // same store entry as the root client
        Assert.True(await root.DeleteAsync("k"));
        Assert.Null(await client.GetAsync("k"));

        // Namespace("") never reaches the wire as an explicit
        // zero-length-namespace g/s/d frame — it is byte-for-byte the
        // legacy G/S/D form (docs/protocol.html's namespaces section).
        Assert.Equal(0, node.NamespacedRequestCount);
    }

    [Fact]
    public async Task NonEmptyNamespaceUsesTheNamespacedFrames()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("k", "v");
        Assert.Equal("v", await ns.GetAsync("k"));
        Assert.True(await ns.DeleteAsync("k"));

        Assert.Equal(3, node.NamespacedRequestCount); // one g/s/d frame apiece
    }

    [Fact]
    public async Task NamespacedSetWithTtlRoundTripsOnATaggedConnection()
    {
        // Exercises the tagged form of the namespaced s frame with a TTL
        // present: "s <ns-len> <key-len> <val-len> <ttl> <tag>\n<ns><key><value>".
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("k", "v", ttlSeconds: 60);
        Assert.Equal(60, node.LastSetTtl);
        Assert.Equal("v", await ns.GetAsync("k"));
        Assert.True(await ns.DeleteAsync("k"));
    }

    [Fact]
    public async Task NamespaceHandleThrowsAfterTheOwningClientCloses()
    {
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        NanocachedNamespace ns = client.Namespace("users");
        client.Close();

        await Assert.ThrowsAsync<AlreadyClosedException>(() => ns.GetAsync("k"));
        await Assert.ThrowsAsync<AlreadyClosedException>(() => ns.SetAsync("k", "v"));
        await Assert.ThrowsAsync<AlreadyClosedException>(() => ns.DeleteAsync("k"));
    }

    [Fact]
    public async Task NamespacedKeysRouteByNamespaceAndKeyTogether()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        byte[] namespaceBytes = Bytes("users");
        NanocachedNamespace users = client.Namespace("users");
        for (int i = 0; i < 50; i++) await users.SetAsync($"key-{i}", $"value-{i}");
        for (int i = 0; i < 50; i++)
        {
            Assert.Equal($"value-{i}", await users.GetAsync($"key-{i}"));
        }

        // Routed by HRW over (namespace, key) — the same ring the un-
        // namespaced tests above pin, but with the namespace mixed into
        // the key-side hash, so this lands on whichever owner
        // HashRing.Owners(ns, key, ...) picks, not the un-namespaced key's
        // owner.
        var ring = new HashRing(Names);
        for (int i = 0; i < 50; i++)
        {
            byte[] key = Bytes($"key-{i}");
            string owner = ring.Owners(namespaceBytes, key, 1)[0];
            Assert.True(cluster.Nodes[owner].Store.ContainsKey(MockNode.KeyOf(namespaceBytes, key)));
        }
    }

    [Fact]
    public async Task NamespacedWrongNodeTriggersRefreshAndOneRetryRoutedByNamespaceAndKey()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        byte[] namespaceBytes = Bytes("users");
        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("some-key", "v");
        MockNode owner = cluster.Nodes[new HashRing(Names).Route(namespaceBytes, Bytes("some-key"))];

        owner.AnswerWrongNodeOnce();
        Assert.Equal("v", await ns.GetAsync("some-key"));

        owner.AnswerWrongNodeOnce();
        owner.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(() => ns.GetAsync("some-key"));
    }

    // ── clear / clearAll (issue #106) ────────────────────────────

    [Fact]
    public async Task NamespacedClearRemovesOnlyThatNamespaceLeavingOthersAndTheDefaultIntact()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace users = client.Namespace("users");
        NanocachedNamespace orders = client.Namespace("orders");
        await users.SetAsync("k", "from users");
        await orders.SetAsync("k", "from orders");
        await client.SetAsync("k", "from default");

        await users.ClearAsync();

        Assert.Null(await users.GetAsync("k"));
        Assert.Equal("from orders", await orders.GetAsync("k"));
        Assert.Equal("from default", await client.GetAsync("k"));
        Assert.Equal(1, node.ClearRequestCount);
    }

    [Fact]
    public async Task ClearOnTheEmptyNamespaceHandleClearsTheDefaultNamespaceAndIsNotRejected()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace root = client.Namespace("");
        await client.SetAsync("k", "v");

        // Namespace("").ClearAsync() must not be rejected — it sends
        // `c 0\n` (docs/protocol.html's "c / F" section), clearing the
        // default namespace exactly as client.ClearAsync() itself would.
        await root.ClearAsync();

        Assert.Null(await client.GetAsync("k"));
        Assert.Equal(1, node.ClearRequestCount);
    }

    [Fact]
    public async Task ClearAllEmptiesEveryNamespaceIncludingTheDefaultOne()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace users = client.Namespace("users");
        await users.SetAsync("k", "from users");
        await client.SetAsync("k", "from default");

        await client.ClearAllAsync();

        Assert.Null(await users.GetAsync("k"));
        Assert.Null(await client.GetAsync("k"));
        Assert.Equal(1, node.ClearAllRequestCount);
        Assert.Empty(node.Store);
    }

    [Fact]
    public async Task ClearAndClearAllRoundTripOnATaggedConnection()
    {
        // Exercises the tagged forms "c <ns-len> <tag>\n<ns>" and
        // "F <tag>\n" — the response parser must learn C's tagged shape
        // (same as S/D/N/W) alongside the untagged tests above.
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        NanocachedNamespace ns = client.Namespace("users");
        await ns.SetAsync("k", "v");
        await ns.ClearAsync();
        Assert.Null(await ns.GetAsync("k"));

        await client.SetAsync("k", "v");
        await client.ClearAllAsync();
        Assert.Null(await client.GetAsync("k"));
    }

    [Fact]
    public async Task ClearAllFansOutToEveryNodeRegardlessOfReplicationFactor()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        // Replication 1: each key lands on exactly one of the two nodes —
        // clear is never key-addressed, so it must still reach both.
        for (int i = 0; i < 20; i++) await client.SetAsync($"key-{i}", "v");

        await client.ClearAllAsync();

        foreach (MockNode node in cluster.Nodes.Values)
        {
            Assert.Equal(1, node.ClearAllRequestCount);
            Assert.Empty(node.Store);
        }
    }

    [Fact]
    public async Task NamespacedClearFansOutToEveryNode()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        NanocachedNamespace users = client.Namespace("users");
        for (int i = 0; i < 20; i++) await users.SetAsync($"key-{i}", "v");

        await users.ClearAsync();

        foreach (MockNode node in cluster.Nodes.Values)
        {
            Assert.Equal(1, node.ClearRequestCount);
        }
        for (int i = 0; i < 20; i++)
        {
            Assert.Null(await users.GetAsync($"key-{i}"));
        }
    }

    [Fact]
    public async Task AClearThatFailsOnOneNodeIsRefreshedAndRetriedOnceThenSucceeds()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        MockNode flaky = cluster.Nodes[Names[0]];
        // Two queued failures: the first absorbs the fan-out's own
        // attempt, the second absorbs the lazy reconnect-on-use retry
        // ApplyReconnectingAsync already does at the connection level
        // (SlotConnectionAsync) — only once *both* are exhausted does the
        // failure reach the outer fan-out, which then refreshes the node
        // list once and retries against *every* node of the refreshed
        // list (not just the one that failed), succeeding once the mock
        // has nothing left queued.
        flaky.FailClearOnce();
        flaky.FailClearOnce();

        await client.ClearAllAsync(); // must not throw

        Assert.Equal(3, flaky.ClearAllRequestCount); // 2 failures + the retry pass
        Assert.Equal(2, cluster.Nodes[Names[1]].ClearAllRequestCount); // first pass + retry pass
    }

    [Fact]
    public async Task AClearThatKeepsFailingRaisesAnErrorNamingTheNode()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        string deadName = Names[0];
        // Dies but discovery hasn't evicted it yet — its own membership
        // list is unchanged, so refresh still finds it and the retry
        // reaches the same dead node again.
        cluster.Nodes[deadName].Dispose();

        ConnectionLostException error = await Assert.ThrowsAsync<ConnectionLostException>(
            () => client.ClearAllAsync());
        Assert.Contains(deadName, error.Message);
    }

    [Fact]
    public async Task ClearAndClearAllThrowAfterClose()
    {
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        NanocachedNamespace ns = client.Namespace("users");
        client.Close();

        await Assert.ThrowsAsync<AlreadyClosedException>(() => ns.ClearAsync());
        await Assert.ThrowsAsync<AlreadyClosedException>(() => client.ClearAllAsync());
    }

    [Fact]
    public async Task ARedialCompletedAfterCloseIsDiscardedRatherThanInstalled()
    {
        // Issue #330: once a slot's redial dial completes, the code that
        // installs the freshly dialed connection into
        // _single/member.Connection must recheck _closed first —
        // otherwise a Close() that raced the (possibly slow) dial would
        // leak that connection and its background read-loop task past
        // Close() having already returned. Mirrors RefreshNodeListAsync's
        // and OpenNodeConnectionAsync's own identical rechecks for the
        // same shape of race.
        //
        // Unit-level fallback, not a true end-to-end race repro: the
        // window this fix closes is the gap between
        // OpenNodeConnectionAsync's OWN _closed check (which every dial
        // path already passes through first, and which — being
        // synchronous with the code below it, no further await in
        // between — already throws AlreadyClosedException for any close
        // that lands during the dial itself) and the install step a few
        // statements later. Empirically, racing Close() against a
        // MockNode-delayed dial (via DelayAuth), even by hundreds of
        // milliseconds, is always intercepted by that earlier check
        // first, well before reaching the install step — so no external
        // timing can land in the actual (sub-microsecond) gap this fix
        // guards. Given that, the install step was split out into
        // InstallRedialedConnection (NanocachedClient.cs) specifically so
        // it can be driven directly here: a real, legitimately-dialed
        // connection is obtained first (while _closed is still false, so
        // OpenNodeConnectionAsync's own check is not involved at all),
        // then _closed is flipped, then InstallRedialedConnection is
        // invoked with that connection — exercising exactly the branch
        // this fix added, in isolation. Reverting the fix (removing the
        // _closed check from InstallRedialedConnection) makes this test
        // fail: the connection would be installed into _single and
        // returned instead of being closed and rejected.
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        FieldInfo singleField = typeof(NanocachedClient)
            .GetField("_single", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var originalConnection = (Connection)singleField.GetValue(client)!;

        // A real, independent dial to the same node, made while _closed
        // is still false — entirely outside SlotConnectionAsync/
        // InstallRedialedConnection, so it stands in for "the redial
        // already finished dialing" without tripping
        // OpenNodeConnectionAsync's own check.
        MethodInfo dialWithCooldownAsync = typeof(NanocachedClient)
            .GetMethod("DialWithCooldownAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var dialTask = (Task<Connection>)dialWithCooldownAsync.Invoke(client, new object?[] { node.Address })!;
        Connection fresh = await dialTask;

        FieldInfo closedField = typeof(NanocachedClient)
            .GetField("_closed", BindingFlags.NonPublic | BindingFlags.Instance)!;
        closedField.SetValue(client, true);

        MethodInfo installRedialedConnection = typeof(NanocachedClient)
            .GetMethod("InstallRedialedConnection", BindingFlags.NonPublic | BindingFlags.Instance)!;

        var thrown = Assert.Throws<TargetInvocationException>(
            () => installRedialedConnection.Invoke(client, new object?[] { null, fresh }));
        Assert.IsType<AlreadyClosedException>(thrown.InnerException);

        // fresh must never have been installed: _single still refers to
        // the original connection, unchanged, and fresh was torn down
        // rather than leaked.
        var afterInvoke = (Connection?)singleField.GetValue(client);
        Assert.Same(originalConnection, afterInvoke);
        Assert.True(fresh.IsClosed);
    }

    // ── fire-and-forget レプリカ書き込み (fire-and-forget replica writes) ──────────

    // A "did it wait for the mock's delay" assertion can't compare the
    // measured elapsed time against the delay exactly: Task.Delay's timer
    // tick and Stopwatch.ElapsedMilliseconds's truncation can each shave a
    // little off, so an 80ms delay can be observed as under 80ms. Slack
    // the lower bound by this much rather than asserting on the boundary;
    // still miles away from the ~0ms an immediate return would show.
    private const long TimingToleranceMillis = 20;

    [Fact]
    public async Task ByDefaultAWriteStillWaitsForTheReplicaLeg()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].DelaySets(80);

        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        await client.SetAsync("k", "v");
        Assert.True(stopwatch.ElapsedMilliseconds >= 80 - TimingToleranceMillis, "SetAsync should have waited for the replica");
    }

    [Fact]
    public async Task FireAndForgetReplicasReturnsAsSoonAsThePrimaryAcks()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].DelaySets(200);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            FireAndForgetReplicas = true,
        });

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        await client.SetAsync("k", "v");
        Assert.True(stopwatch.ElapsedMilliseconds < 200, "SetAsync should not have waited for the replica");

        string stored = MockNode.KeyOf(Bytes("k"));
        await WaitForAsync(
            () => cluster.Nodes[owners[1]].Store.ContainsKey(stored),
            "the background write to land on the replica");
    }

    // Issue #1244: a retry that Close() poisoned in flight is rejected
    // before it dials, not after the node has already seen a new connection.
    [Fact]
    public async Task ARedialAfterCloseIsRejectedWithoutDialingTheNode()
    {
        using var node = new MockNode();
        NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        client.Close();
        int connectionsBefore = node.ConnectionCount;

        MethodInfo slotConnection = typeof(NanocachedClient)
            .GetMethod("SlotConnectionAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var redial = (Task<Connection>)slotConnection.Invoke(client, new object?[] { null })!;
        await Assert.ThrowsAsync<AlreadyClosedException>(() => redial);

        // An accepted connection is counted as soon as the node accepts it;
        // give a (wrongly) dialed one time to arrive.
        await Task.Delay(200);
        Assert.Equal(connectionsBefore, node.ConnectionCount);
    }

    // Issue #1203: a background replica leg must not read the caller's
    // key/value arrays after the call has returned. The replica's
    // connection is closed and its node stalls the handshake, so the leg
    // only builds its frame once the redial finishes - well after the
    // caller has reused its buffers.
    [Theory]
    [InlineData("set")]
    [InlineData("delete")]
    [InlineData("touch")]
    public async Task FireAndForgetReplicaLegsDoNotReadTheCallersBuffersAfterTheCallReturns(string op)
    {
        using Cluster cluster = StartCluster(replication: 2);
        string replicaName = OwnersOf("k")[1];
        MockNode replica = cluster.Nodes[replicaName];
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            FireAndForgetReplicas = true,
        });
        string stored = MockNode.KeyOf(Bytes("k"));
        if (op != "set")
        {
            await client.SetAsync("k", "v", 100);
            await WaitForAsync(() => replica.Store.ContainsKey(stored), "the seed to reach the replica");
        }

        var closed = new Connection(new ThrowingStream());
        closed.Close();
        ReplaceMemberConnection(client, replicaName, closed);
        replica.DelayAuth(400);

        byte[] key = Bytes("k");
        byte[] value = Bytes("v");
        switch (op)
        {
            case "set": await client.SetAsync(key, value, 100); break;
            case "delete": await client.DeleteAsync(key); break;
            default: await client.TouchAsync(key, 77); break;
        }
        Array.Clear(key); // the caller reuses its buffers
        Array.Clear(value);

        switch (op)
        {
            case "set":
                await WaitForAsync(() => !replica.Store.IsEmpty, "the replica to receive the write");
                Assert.True(replica.Store.TryGetValue(stored, out byte[]? got), "the replica holds the original key");
                Assert.Equal(Bytes("v"), got);
                break;
            case "delete":
                await WaitForAsync(() => !replica.Store.ContainsKey(stored), "the replica to delete the key");
                break;
            default:
                await WaitForAsync(() => replica.TtlOf(Array.Empty<byte>(), Bytes("k")) == 77, "the replica to touch the key");
                break;
        }
    }

    [Fact]
    public async Task FireAndForgetReplicasFallsBackToSynchronousPastTheCap()
    {
        int defaultCap = NanocachedClient.MaxInFlightBackgroundReplicaWrites;
        NanocachedClient.MaxInFlightBackgroundReplicaWrites = 2;
        try
        {
            using Cluster cluster = StartCluster(replication: 2);
            IReadOnlyList<string> owners = OwnersOf("k");
            cluster.Nodes[owners[1]].DelaySets(150);

            using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
                FireAndForgetReplicas = true,
            });

            Task<long>[] tasks = Enumerable.Range(0, 3).Select(async _ =>
            {
                var stopwatch = System.Diagnostics.Stopwatch.StartNew();
                await client.SetAsync("k", "v");
                return stopwatch.ElapsedMilliseconds;
            }).ToArray();
            long[] elapsed = await Task.WhenAll(tasks);

            Assert.True(elapsed.Any(ms => ms >= 150 - TimingToleranceMillis), $"expected at least one call to fall back to synchronous, got [{string.Join(",", elapsed)}]");
            Assert.True(elapsed.Any(ms => ms < 150), $"expected at least one call to return fast, got [{string.Join(",", elapsed)}]");
        }
        finally
        {
            NanocachedClient.MaxInFlightBackgroundReplicaWrites = defaultCap;
        }
    }

    [Fact]
    public async Task CloseDrainsInFlightBackgroundReplicaWrites()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].DelaySets(80);

        NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            FireAndForgetReplicas = true,
        });

        await client.SetAsync("k", "v");
        client.Close(); // should block until the still-in-flight replica write lands

        string stored = MockNode.KeyOf(Bytes("k"));
        Assert.True(
            cluster.Nodes[owners[1]].Store.ContainsKey(stored),
            "Close() returned before the background replica write finished");
    }

    // ── read repair (read repair) ────────────────────────────

    [Fact]
    public async Task ByDefaultACleanMissOnThePrimaryIsNotRepaired()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");

        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        Assert.Null(await client.GetBytesAsync("k"));
        Assert.False(cluster.Nodes[owners[0]].Store.ContainsKey(MockNode.KeyOf(Bytes("k"))));
    }

    [Fact]
    public async Task FindsAValueOnAReplicaAndRepairsThePrimary()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        Assert.Equal(Bytes("from-replica"), await client.GetBytesAsync("k"));

        string stored = MockNode.KeyOf(Bytes("k"));
        await WaitForAsync(
            () => cluster.Nodes[owners[0]].Store.ContainsKey(stored),
            "the primary to be repaired");
        // The original TTL can't be recovered from a GET; a repair must
        // not use TTL 0 (no expiry), which would permanently resurrect
        // already-expired data — see ReadRepairTtlSeconds.
        Assert.Equal(60, cluster.Nodes[owners[0]].TtlOf(Bytes(""), Bytes("k")));
    }

    // Issue #1289: read repair is always asynchronous, and the repair write
    // used the caller's namespace/key arrays and the very byte[] returned to
    // the caller. The primary's connection is dropped while the replica is
    // still holding its reply, so the repair has to redial (the node stalls
    // the handshake) and only builds its frame well after the caller has
    // reused its buffers.
    [Fact]
    public async Task TheReadRepairWriteBackDoesNotReadTheCallersBuffersAfterTheCallReturns()
    {
        using Cluster cluster = StartCluster(replication: 2);
        byte[] namespaceBytes = Bytes("tenant");
        byte[] key = Bytes("k");
        IReadOnlyList<string> owners = new HashRing(Names).Owners(namespaceBytes, key, 2);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];
        string stored = MockNode.KeyOf(namespaceBytes, key);
        replica.Store[stored] = Bytes("from-replica");

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });
        replica.DelayGets(300);
        primary.DelayAuth(600);

        Task<byte[]?> read = client.GetBytesAsync(namespaceBytes, key);
        // The replica has the request and is sitting on its reply: the
        // primary has already answered its miss, so dropping its connection
        // now leaves the repair with nothing to write on.
        await WaitForAsync(() => replica.GetCount >= 1, "the replica to receive the read");
        primary.DropConnections();
        await Task.Delay(100); // the client's read loop sees the FIN well before the replica answers
        byte[] value = (await read)!;
        Assert.Equal(Bytes("from-replica"), value);

        Array.Fill(key, (byte)'z'); // the caller reuses its buffers
        Array.Fill(namespaceBytes, (byte)'Y');
        Array.Fill(value, (byte)'X');

        await WaitForAsync(() => !primary.Store.IsEmpty, "the primary to be repaired");
        Assert.True(primary.Store.TryGetValue(stored, out byte[]? got),
            $"the primary holds the original namespace and key, got {string.Join(",", primary.Store.Keys)}");
        Assert.Equal(Bytes("from-replica"), got);
    }

    // Issue #1872: with ReadRepair a read also writes — a clean miss on the
    // primary is repaired from a replica — but a byte[] key was copied at
    // call time only for writes. A read cancelled while the primary sat on
    // its miss kept the caller's array; once the caller reused it for
    // another key the abandoned read "repaired" that key on its primary,
    // which was never asked, with the replicas' copy and a 60 s TTL.
    [Fact]
    public async Task AnAbandonedReadDoesNotRepairTheKeyTheCallersReusedBufferHolds()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> ownersOne = OwnersOf("key-one");
        IReadOnlyList<string> ownersTwo = OwnersOf("key-two");
        string storedTwo = MockNode.KeyOf(Bytes("key-two"));
        cluster.Nodes[ownersTwo[1]].Store[storedTwo] = Bytes("stale");

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });
        cluster.Nodes[ownersOne[0]].DelayGets(300);

        byte[] buffer = Bytes("key-one");
        using var cts = new CancellationTokenSource();
        Task<byte[]?> read = client.GetBytesAsync(buffer, cts.Token);
        cts.CancelAfter(50);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
        Bytes("key-two").CopyTo(buffer, 0); // the caller reuses its buffer

        // Well past the primary's 300 ms miss and the repair it triggers.
        await Task.Delay(1000);
        Assert.False(cluster.Nodes[ownersTwo[0]].Store.ContainsKey(storedTwo),
            "the abandoned read repaired the key the reused buffer now holds");
    }

    [Fact]
    public async Task ReadRepairRechecksEachOwnerOnceBeforeRepairing()
    {
        // Regression: TryReadRepairAsync used to re-probe every owner,
        // including the primary that the normal read path had already
        // just probed for a clean miss — a redundant GET against a
        // connection that's about to be repaired anyway.
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        Assert.Equal(Bytes("from-replica"), await client.GetBytesAsync("k"));

        // Issue #2006: before writing, the background repair rechecks the
        // primary once (still a miss) and the replica once (same bytes),
        // so each owner ends with exactly two GETs: never a third.
        string stored = MockNode.KeyOf(Bytes("k"));
        await WaitForAsync(
            () => cluster.Nodes[owners[0]].Store.ContainsKey(stored),
            "the primary to be repaired");
        Assert.Equal(2, cluster.Nodes[owners[0]].GetCount);
        Assert.Equal(2, cluster.Nodes[owners[1]].GetCount);
    }

    // Issue #2006: a delete is primary-first, so for about one round trip
    // the primary misses while the replica still has the key. A read-repair
    // read in that window used to write the deleted value back to the
    // primary for 60 s. The replica's copy now changes right after it
    // answered the probe, before the background recheck.
    [Theory]
    [InlineData("deleted")]
    [InlineData("changed")]
    [InlineData("primary-has-it")]
    public async Task AReadRepairIsNotWrittenWhenTheOwnersChangedBeforeTheRecheck(string change)
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];
        string stored = MockNode.KeyOf(Bytes("k"));
        replica.Store[stored] = Bytes("from-replica");
        replica.AfterNextGetHit(() =>
        {
            switch (change)
            {
                case "deleted": replica.Store.TryRemove(stored, out _); break;
                case "changed": replica.Store[stored] = Bytes("newer"); break;
                default: primary.Store[stored] = Bytes("fresh"); break;
            }
        });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        // The read itself still returns what the replica had.
        Assert.Equal(Bytes("from-replica"), await client.GetBytesAsync("k"));
        // The recheck has run once the primary saw its second GET (and, when
        // the primary still misses, the replica its second); give the
        // decision after it time to land.
        DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(2);
        while (!(primary.GetCount >= 2 && (change == "primary-has-it" || replica.GetCount >= 2))
            && DateTime.UtcNow < deadline)
        {
            await Task.Delay(5);
        }
        await Task.Delay(200);
        if (change == "primary-has-it")
        {
            Assert.Equal(Bytes("fresh"), primary.Store[stored]);
        }
        else
        {
            Assert.False(primary.Store.ContainsKey(stored), "the repair was written anyway");
        }
        Assert.Equal(0, client.Stats().ReadRepairFailures);
    }

    [Fact]
    public async Task ASetAcknowledgedDuringTheReplicaRecheckIsNotOverwrittenByTheRepair()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];
        string stored = MockNode.KeyOf(Bytes("k"));
        replica.Store[stored] = Bytes("old");
        replica.AfterNextGetHit(() => replica.DelayGets(300));

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        Assert.Equal("old", await client.GetAsync("k"));
        await WaitForAsync(() => replica.GetCount == 2, "the recheck to read the replica");
        await client.SetAsync("k", "new");
        client.Close();

        Assert.Equal(Bytes("new"), primary.Store[stored]);
        Assert.Equal(0, client.Stats().ReadRepairFailures);
    }

    [Fact]
    public async Task StaysACleanMissWhenNoOwnerHasTheValue()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        Assert.Null(await client.GetBytesAsync("nowhere"));
    }

    // ── Stats() と catch の絞り込み ─────────────────────────────────

    [Fact]
    public async Task ADeadReplicaIncrementsReplicaWriteFailures()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Dispose();
        await Task.Delay(50);

        Assert.Equal(0, client.Stats().ReplicaWriteFailures);
        await client.SetAsync("k", "v");
        Assert.Equal(1, client.Stats().ReplicaWriteFailures);
    }

    [Fact]
    public async Task AFailedPrimaryRepairIncrementsReadRepairFailures()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");
        cluster.Nodes[owners[0]].AnswerWrongNodeOnSetOnce();

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        Assert.Equal(Bytes("from-replica"), await client.GetBytesAsync("k"));

        await WaitForAsync(() => client.Stats().ReadRepairFailures > 0, "the failed repair to be counted");
        Assert.False(cluster.Nodes[owners[0]].Store.ContainsKey(MockNode.KeyOf(Bytes("k"))));
    }

    [Fact]
    public async Task ARepairRefusedByAFormerPrimaryRefreshesTheNodeList()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");
        cluster.Nodes[owners[0]].AnswerWrongNodeOnSetOnce();

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });
        TimeSpan pastTheForcedRefreshInterval = TimeSpan.FromMilliseconds(250);
        await Task.Delay(pastTheForcedRefreshInterval);
        int fetches = cluster.Discovery.ConnectionCount;

        Assert.Equal("from-replica", await client.GetAsync("k"));
        await WaitForAsync(
            () => cluster.Discovery.ConnectionCount == fetches + 1, "the refused repair to refresh the node list");
        Assert.Equal(1, client.Stats().ReadRepairFailures);
    }

    [Fact]
    public async Task ARepairWhoseReplyIsLostIsAReadRepairFailureNotABackgroundBug()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");
        cluster.Nodes[owners[0]].FailCasAfterApplyOnce();

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });

        Assert.Equal(Bytes("from-replica"), await client.GetBytesAsync("k"));

        await WaitForAsync(
            () => client.Stats().ReadRepairFailures + client.Stats().BackgroundWriteBugs > 0,
            "the lost reply to be counted");
        Assert.Equal(1, client.Stats().ReadRepairFailures);
        Assert.Equal(0, client.Stats().BackgroundWriteBugs);
    }

    [Fact]
    public async Task AnExceptionEscapingAReadRepairIsABackgroundBugNotAReadRepairFailure()
    {
        // Issue #2194: ReadRepairFailures counts failed write-backs only. An
        // unexpected exception escaping the repair task (here the primary's
        // connection is swapped, right after the replica's hit, for one whose
        // stream throws InvalidOperationException, so the repair's recheck of
        // the primary throws it) is a bug, counted in BackgroundWriteBugs as
        // the Java SDK does.
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[1]].Store[MockNode.KeyOf(Bytes("k"))] = Bytes("from-replica");

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadRepair = true,
        });
        cluster.Nodes[owners[1]].AfterNextGetHit(
            () => ReplaceMemberConnection(client, owners[0], new Connection(new ThrowingStream())));

        Assert.Equal(Bytes("from-replica"), await client.GetBytesAsync("k"));

        await WaitForAsync(() => client.Stats().BackgroundWriteBugs > 0, "the escaped exception to be counted");
        Assert.Equal(0, client.Stats().ReadRepairFailures);
        Assert.False(cluster.Nodes[owners[0]].Store.ContainsKey(MockNode.KeyOf(Bytes("k"))));
    }

    [Fact]
    public async Task AnUnreachableAddressDuringRefreshIncrementsRefreshFailures()
    {
        using Cluster cluster = StartCluster(replication: 1);
        int deadPort = Wire.DeadNodePort();

        // The dead address is tried first on every address walk, so both
        // the initial connect (which falls over to the real discovery
        // server) and every later refresh attempt it and fail first.
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ManyAddresses(("127.0.0.1", deadPort), ("127.0.0.1", cluster.Discovery.Port)));

        const string key = "written-after-primary-death";
        IReadOnlyList<string> owners = OwnersOf(key);

        // Force a node-list refresh (as in WritesRouteAroundADeadPrimaryOnceDiscoveryDropsIt):
        // the primary dies, discovery already knows, so the first write
        // attempt fails and forces a refresh that walks _addresses —
        // hitting deadPort before the real discovery server.
        cluster.Nodes[owners[0]].Dispose();
        cluster.Discovery.SetNodes(new[] { (owners[1], cluster.Nodes[owners[1]].Address) });
        await Task.Delay(50);

        await client.SetAsync(key, "v");
        Assert.Equal("v", await client.GetAsync(key));
        // The refresh produced a usable list (the real discovery server
        // answered after the dead address), so it is not a failure.
        Assert.Equal(0, client.Stats().RefreshFailures);
    }

    // A minimal Stream whose writes throw a plain programming-error
    // exception (not a connection failure) — for regression-testing that
    // the narrowed swallow-site catches let such bugs propagate instead
    // of treating them the same as a dead replica.
    private sealed class ThrowingStream : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush() { }

        public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public override int Read(byte[] buffer, int offset, int count) => 0;

        // Never completes — this stream is never actually read from in
        // the regression test; only the write side needs to misbehave.
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            new(new TaskCompletionSource<int>().Task);

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw Bug();

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
            throw Bug();

        private static InvalidOperationException Bug() =>
            new("nanocached test: synthetic programming-error bug, not a connection failure");
    }

    // Swaps a connected cluster member's live connection for one wired to
    // ThrowingStream. Member and its Connection property are private/
    // internal, so this reaches them via reflection — the only way to
    // inject a fault below the public API for this regression test.
    private static void ReplaceMemberConnection(NanocachedClient client, string name, Connection connection)
    {
        FieldInfo membersField = typeof(NanocachedClient)
            .GetField("_members", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var members = (System.Collections.IDictionary)membersField.GetValue(client)!;
        object member = members[name]!;
        PropertyInfo connectionProperty = member.GetType()
            .GetProperty("Connection", BindingFlags.NonPublic | BindingFlags.Instance)!;
        connectionProperty.SetValue(member, connection);
    }

    [Fact]
    public async Task ANonConnectionExceptionOnASynchronousReplicaLegIsLoggedButDoesNotFailASuccessfulPrimaryWrite()
    {
        // Regression for WriteAsync's primary/replica join (issue: audit
        // finding — a `finally { await Task.WhenAll(replicaWrites); }`
        // let an uncaught replica-leg bug REPLACE the try block's outcome,
        // turning a successful primary write into a thrown exception).
        // The catch-narrowing at the replica-write swallow site
        // (ReplicaWriteAsync) still only catches the connection layer's
        // own failure types, so a programming bug — here, a stubbed
        // connection whose stream throws InvalidOperationException on
        // write — still escapes it and must not be silently dropped
        // (counted identically to a dead replica's
        // Stats().ReplicaWriteFailures); but since the primary write
        // already succeeded, SetAsync must report success, with the bug
        // only logged to stderr. Mirrors the TypeScript SDK's
        // writeToOwners (client.ts, ~767-789) and the Python SDK's
        // equivalent _warn() path.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        string replica = OwnersOf("k")[1];
        ReplaceMemberConnection(client, replica, new Connection(new ThrowingStream()));

        string output = await CaptureStderrAsync(async () => await client.SetAsync("k", "v"));

        Assert.Contains("nanocached: a replica write raised an unexpected error", output);
        Assert.Equal(0, client.Stats().ReplicaWriteFailures);
        Assert.Equal("v", await client.GetAsync("k"));
    }

    [Fact]
    public async Task WhenThePrimaryFailsAndAReplicaLegBugsTooTheReplicaBugIsThrown()
    {
        // Second of the three finally-join combinations (see the test
        // above and the one below): primary failure AND a replica leg
        // that throws a non-SDK exception (a programming bug, not one of
        // the connection-layer failure types ReplicaWriteAsync already
        // swallows) — the bug must win, since the primary write itself
        // never landed anywhere and this is the only signal that
        // something is badly wrong with the replica leg too.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[0]].Dispose(); // the primary dies
        await Task.Delay(50); // let the FIN land
        ReplaceMemberConnection(client, owners[1], new Connection(new ThrowingStream()));

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.SetAsync("k", "v"));
    }

    [Fact]
    public async Task WhenThePrimaryFailsAndReplicasAreFineThePrimarysOwnErrorPropagates()
    {
        // Third combination: primary failure with no replica bug (the
        // replica leg is healthy) — the primary's own error must
        // propagate, not be masked or replaced.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        IReadOnlyList<string> owners = OwnersOf("k");
        cluster.Nodes[owners[0]].Dispose(); // the primary dies; the replica stays healthy
        await Task.Delay(50); // let the FIN land

        await Assert.ThrowsAsync<ConnectionLostException>(() => client.SetAsync("k", "v"));
    }

    // Audit finding D3: when the failing replica leg instead runs in the
    // background (FireAndForgetReplicas), the same InvalidOperationException
    // now escapes ReplicaWriteAsync's own try/catch (it isn't one of the
    // connection-layer types that swallows) inside a fire-and-forget
    // Task.Run — there is no caller awaiting it to observe the fault.
    // Before the fix, the ContinueWith only released the semaphore, so
    // this fault was never read: exactly an *unobserved* Task exception,
    // which the .NET runtime reports via
    // TaskScheduler.UnobservedTaskException once the faulted Task is
    // finalized. This proves the fix actually reads `completed.Exception`
    // (nothing is ever raised as unobserved) and still counts the failure
    // via Stats(), in BackgroundWriteBugs (issue #2194).
    [Fact]
    public async Task AnEscapedExceptionOnAFireAndForgetReplicaLegIsObservedNotLeaked()
    {
        var unobserved = new List<Exception>();
        void OnUnobserved(object? _, UnobservedTaskExceptionEventArgs args)
        {
            unobserved.Add(args.Exception);
            args.SetObserved();
        }
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            using Cluster cluster = StartCluster(replication: 2);
            using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
                FireAndForgetReplicas = true,
            });

            string replica = OwnersOf("k")[1];
            ReplaceMemberConnection(client, replica, new Connection(new ThrowingStream()));

            Assert.Equal(0, client.Stats().BackgroundWriteBugs);
            // The primary write still succeeds; the replica leg's bug is
            // backgrounded, so this must not throw.
            await client.SetAsync("k", "v");
            await WaitForAsync(
                () => client.Stats().BackgroundWriteBugs > 0, "the escaped replica exception to be counted");
            // Issue #2194: a bug, not a failed replica write.
            Assert.Equal(0, client.Stats().ReplicaWriteFailures);

            // Force finalization: an exception left genuinely unobserved
            // (the pre-fix behavior) only gets reported by the runtime
            // once the faulted Task is collected.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
        Assert.Empty(unobserved);
    }

    // Issue #1256: as for the single-key writes, the background replica leg
    // of a batched set and of the primary-then-replicate operations (incr,
    // the CAS family) must not read the caller's arrays after the call has
    // returned. The replica's connection is closed and its node stalls the
    // handshake, so the leg builds its frame only after the caller has
    // zeroed its buffers.
    [Theory]
    [InlineData("setmany")]
    [InlineData("incr")]
    [InlineData("putifabsent")]
    [InlineData("deleteifmatches")]
    public async Task FireAndForgetReplicaLegsOfBatchAndCasOpsDoNotReadTheCallersBuffersAfterTheCallReturns(string op)
    {
        using Cluster cluster = StartCluster(replication: 2);
        string replicaName = OwnersOf("k")[1];
        MockNode replica = cluster.Nodes[replicaName];
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            FireAndForgetReplicas = true,
        });
        string stored = MockNode.KeyOf(Bytes("k"));
        string token = "";
        if (op is "incr" or "deleteifmatches")
        {
            await client.SetAsync("k", "5");
            await WaitForAsync(() => replica.Store.ContainsKey(stored), "the seed to reach the replica");
            token = (await client.GetBytesWithTokenAsync("k"))!.Value.Token;
        }

        var closed = new Connection(new ThrowingStream());
        closed.Close();
        ReplaceMemberConnection(client, replicaName, closed);
        replica.DelayAuth(400);

        byte[] key = Bytes("k");
        byte[] value = Bytes("v");
        switch (op)
        {
            case "setmany":
                await client.SetManyBytesAsync(new Dictionary<string, byte[]> { ["k"] = value }, 100);
                break;
            case "incr": Assert.Equal(6L, await client.IncrAsync(key, 1)); break;
            case "putifabsent": Assert.True(await client.PutIfAbsentAsync(key, value, 100)); break;
            default: Assert.True(await client.DeleteIfMatchesAsync(key, token)); break;
        }
        Array.Clear(key); // the caller reuses its buffers
        Array.Clear(value);

        switch (op)
        {
            case "deleteifmatches":
                await WaitForAsync(() => !replica.Store.ContainsKey(stored), "the replica to delete the key");
                break;
            default:
                byte[] expected = Bytes(op == "incr" ? "6" : "v");
                await WaitForAsync(
                    () => replica.Store.TryGetValue(stored, out byte[]? got) && got.AsSpan().SequenceEqual(expected),
                    "the replica to receive the write under the original key");
                break;
        }
    }

    // ── Touch / get-and-touch (issue #825) ──────────────────────────

    [Fact]
    public async Task TouchFramesCarryTheTtlAndTheGetFlag()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        await client.TouchAsync("k", 30);
        await client.TouchAsync("k", null);
        await client.GetAndTouchAsync("k", 45);
        await client.GetAndTouchAsync("k", null);
        await client.Namespace("tenant").TouchAsync("k", 7);

        Assert.Equal(
            new[] { "t 0 1 30", "t 0 1", "t 0 1 45 G", "t 0 1 G", "t 6 1 7" },
            node.TouchFrames);
    }

    [Fact]
    public async Task TouchReplacesTheTtlInPlaceAndNeverCreatesAKey()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        byte[] none = Array.Empty<byte>();

        await client.SetAsync("k", "v", 100);
        Assert.Equal(100, node.TtlOf(none, Bytes("k")));

        Assert.True(await client.TouchAsync("k", 30));
        Assert.Equal(30, node.TtlOf(none, Bytes("k")));
        Assert.Equal("v", await client.GetAsync("k"));

        Assert.True(await client.TouchAsync("k", null));
        Assert.Null(node.TtlOf(none, Bytes("k")));

        Assert.False(await client.TouchAsync("missing", 30));
        Assert.Null(await client.GetAsync("missing"));

        // 0 expires the entry at once — the opposite of SetAsync, where 0 means no expiry.
        Assert.True(await client.TouchAsync("k", 0));
        Assert.Null(await client.GetAsync("k"));
    }

    [Fact]
    public async Task GetAndTouchReturnsTheValueAndMissesWithoutCreatingAnything()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        byte[] none = Array.Empty<byte>();

        await client.SetAsync("k", "value", 100);
        Assert.Equal("value", await client.GetAndTouchAsync("k", 30));
        Assert.Equal(30, node.TtlOf(none, Bytes("k")));
        Assert.Equal(Bytes("value"), await client.GetAndTouchBytesAsync("k", null));
        Assert.Null(node.TtlOf(none, Bytes("k")));

        Assert.Null(await client.GetAndTouchAsync("missing", 30));
        Assert.Null(await client.GetAndTouchBytesAsync("missing", 30));
        Assert.False(node.Store.ContainsKey(MockNode.KeyOf(Bytes("missing"))));
    }

    [Fact]
    public async Task TouchIsScopedToItsNamespace()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        NanocachedNamespace tenant = client.Namespace("tenant");

        await tenant.SetAsync("k", "in-tenant", 100);
        await client.SetAsync("k", "in-default", 100);

        Assert.True(await tenant.TouchAsync("k", 5));
        Assert.Equal("in-tenant", await tenant.GetAndTouchAsync("k", 6));
        Assert.Equal(Bytes("in-tenant"), await tenant.GetAndTouchBytesAsync("k", 7));
        Assert.False(await tenant.TouchAsync("only-default", 5));

        Assert.Equal(7, node.TtlOf(Bytes("tenant"), Bytes("k")));
        Assert.Equal(100, node.TtlOf(Array.Empty<byte>(), Bytes("k")));
    }

    [Fact]
    public async Task GetAndTouchDecompressesWhenCompressionIsEnabled()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));

        string value = string.Concat(Enumerable.Repeat("compressible ", 200));
        await client.SetAsync("k", value);
        Assert.Equal(value, await client.GetAndTouchAsync("k", 30));
    }

    [Fact]
    public async Task TouchRejectsAnInvalidTtlBeforeAnyIo()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.TouchAsync("k", -1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.TouchAsync("k", long.MinValue));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.GetAndTouchAsync("k", -1));
        Assert.Empty(node.TouchFrames);
    }

    [Fact]
    public async Task TouchWorksOnATaggedConnection()
    {
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v", 100);
        Assert.True(await client.TouchAsync("k", 30));
        Assert.Equal("v", await client.GetAndTouchAsync("k", 40));
        Assert.False(await client.TouchAsync("missing", 5));
        Assert.Equal(40, node.TtlOf(Array.Empty<byte>(), Bytes("k")));
        Assert.Equal(3, node.TouchFrames.Count);
    }

    [Fact]
    public async Task AnOldServerIsReportedAsServerTooOldAndTheClientStaysUsable()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.RejectTouchLikeAnOldServer();
        await Assert.ThrowsAsync<ServerTooOldException>(() => client.TouchAsync("k", 30));
        await Assert.ThrowsAsync<ServerTooOldException>(() => client.GetAndTouchAsync("k", 30));
        Assert.Equal("v", await client.GetAsync("k"));
    }

    [Fact]
    public async Task TouchAppliedButAcknowledgementLostIsResentUnlikeIncr()
    {
        // A touch is idempotent, so a lost reply is resent like get/set/
        // delete — where INCR throws ConnectionLostException instead.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v", 100);
        node.FailTouchAfterApplyOnce();
        Assert.True(await client.TouchAsync("k", 30));
        Assert.Equal(2, node.TouchFrames.Count);

        await client.SetAsync("counter", "10");
        node.FailIncrAfterApplyOnce();
        await Assert.ThrowsAsync<ConnectionLostException>(() => client.IncrAsync("counter", 5));
    }

    // Issue #901: ttl 0 expires the entry, so a resend after the node applied
    // it (reply lost) finds the key gone.

    [Fact]
    public async Task AnExpiringTouchWhoseReplyWasLostIsNotResent()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        const string key = "shared-key";
        MockNode primary = cluster.Nodes[new HashRing(Names).Owners(Encoding.UTF8.GetBytes(key), 2)[0]];

        await client.SetAsync(key, "payload", 100);
        primary.FailTouchAfterApplyOnce();
        await Assert.ThrowsAsync<ConnectionLostException>(() => client.TouchAsync(key, 0));
        Assert.Single(primary.TouchFrames); // the applied touch was not sent again
    }

    [Fact]
    public async Task AnExpiringGetAndTouchWhoseReplyWasLostIsNotResent()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        const string key = "shared-key";
        MockNode primary = cluster.Nodes[new HashRing(Names).Owners(Encoding.UTF8.GetBytes(key), 2)[0]];

        await client.SetAsync(key, "payload", 100);
        primary.FailTouchAfterApplyOnce();
        await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAndTouchAsync(key, 0));
        Assert.Single(primary.TouchFrames);
    }

    [Fact]
    public async Task AnExpiringTouchOnASingleNodeIsNotResentAfterALostReply()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "payload", 100);
        node.FailTouchAfterApplyOnce();
        await Assert.ThrowsAsync<ConnectionLostException>(() => client.GetAndTouchAsync("k", 0));
        Assert.Single(node.TouchFrames);
    }

    [Fact]
    public async Task AnExpiringTouchStillRetriesARequestThatWasNeverSent()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        const string key = "shared-key";
        MockNode primary = cluster.Nodes[new HashRing(Names).Owners(Encoding.UTF8.GetBytes(key), 2)[0]];

        await client.SetAsync(key, "payload", 100);
        primary.AnswerWrongNodeOnce();
        Assert.Equal("payload", await client.GetAndTouchAsync(key, 0));
        Assert.Equal(2, primary.TouchFrames.Count); // the W answer was followed by one resend

        await client.SetAsync(key, "payload", 100);
        primary.AnswerWrongNodeOnce();
        Assert.True(await client.TouchAsync(key, 0));
        Assert.Equal(4, primary.TouchFrames.Count);
    }

    [Fact]
    public async Task ATouchThatRemovesTheTtlIsStillResentAfterALostReply()
    {
        // Only ttl 0 changed: null (remove the TTL) is not "expire now".
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v", 100);
        node.FailTouchAfterApplyOnce();
        Assert.True(await client.TouchAsync("k", null));
        Assert.Equal(2, node.TouchFrames.Count);
    }

    // A touch fans out to every owner like a set; get-and-touch asks the
    // primary alone for the value.

    [Fact]
    public async Task TouchGoesToEveryOwner()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key";
        await client.SetAsync(key, "v", 100);

        Assert.True(await client.TouchAsync(key, 30));

        foreach (string owner in OwnersOf(key))
        {
            MockNode node = cluster.Nodes[owner];
            Assert.Equal(new[] { "t 0 10 30" }, node.TouchFrames);
            Assert.Equal(30, node.TtlOf(Array.Empty<byte>(), Bytes(key)));
        }
    }

    [Fact]
    public async Task GetAndTouchSendsGToThePrimaryOnlyAndThePlainTouchToReplicas()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key";
        await client.SetAsync(key, "v", 100);
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];

        Assert.Equal("v", await client.GetAndTouchAsync(key, 30));

        Assert.Equal(new[] { "t 0 10 30 G" }, primary.TouchFrames);
        Assert.Equal(new[] { "t 0 10 30" }, replica.TouchFrames);
        Assert.Equal(30, replica.TtlOf(Array.Empty<byte>(), Bytes(key)));
    }

    [Fact]
    public async Task GetAndTouchDoesNotFallBackToAReplicaOnAPrimaryMiss()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key";
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        MockNode replica = cluster.Nodes[owners[1]];
        // Only the replica holds the value.
        replica.Store[MockNode.KeyOf(Bytes(key))] = Bytes("v");

        Assert.Null(await client.GetAndTouchAsync(key, 30));

        Assert.Equal(new[] { "t 0 10 30 G" }, primary.TouchFrames);
        Assert.Equal(new[] { "t 0 10 30" }, replica.TouchFrames); // the replica is never asked for the value
    }

    [Fact]
    public async Task TouchRecoversFromAWrongNodeAnswer()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key";
        await client.SetAsync(key, "v", 100);
        MockNode primary = cluster.Nodes[OwnersOf(key)[0]];
        primary.AnswerWrongNodeOnce();

        Assert.True(await client.TouchAsync(key, 30));
        Assert.Equal("v", await client.GetAndTouchAsync(key, 31));
        Assert.True(primary.TouchFrames.Count >= 2, "the touch was re-sent after the refresh");
    }

    [Fact]
    public async Task AReplicaThatPredatesTouchDoesNotFailThePrimarysAnswer()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));

        const string key = "shared-key";
        await client.SetAsync(key, "v", 100);
        IReadOnlyList<string> owners = OwnersOf(key);
        MockNode primary = cluster.Nodes[owners[0]];
        cluster.Nodes[owners[1]].RejectTouchLikeAnOldServer();

        Assert.True(await client.TouchAsync(key, 30));
        Assert.Equal("v", await client.GetAndTouchAsync(key, 40));
        Assert.Equal(40, primary.TtlOf(Array.Empty<byte>(), Bytes(key)));
        Assert.True(client.Stats().ReplicaWriteFailures > 0);
    }

    // ── Batched touch / get-and-touch (issue #871) ───────────────────

    private static List<string> KeysWhosePrimaryIs(string name, int count)
    {
        var keys = new List<string>();
        for (int i = 0; keys.Count < count; i++)
        {
            string key = "batch-" + i;
            if (OwnersOf(key)[0] == name) keys.Add(key);
        }
        return keys;
    }

    private static Dictionary<string, string> ValuesFor(IEnumerable<string> keys) =>
        keys.ToDictionary(key => key, key => "value of " + key);

    /// <summary>A frame as <c>namespace|k1,k2|ttl|get</c> (<c>-</c> for no TTL), comparable by value.</summary>
    private static string Describe(MockNode.MultiTouchFrame frame) =>
        $"{frame.Namespace}|{string.Join(',', frame.Keys)}|{(frame.Ttl?.ToString() ?? "-")}|{(frame.Get ? "G" : "P")}";

    private static IEnumerable<MockNode.MultiTouchFrame> FramesWithGet(MockNode node, bool get) =>
        node.MultiTouchFrames.Where(frame => frame.Get == get);

    [Fact]
    public async Task BatchTouchFramesCarryTheTtlAndTheGetFlag()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        var keys = new[] { "a", "bb" };

        await client.TouchManyAsync(keys, 30);
        await client.TouchManyAsync(keys, null);
        await client.GetManyAndTouchAsync(keys, 45);
        await client.GetManyAndTouchBytesAsync(keys, null);
        await client.Namespace("tenant").TouchManyAsync(keys, 7);

        Assert.Equal(
            new[] { "|a,bb|30|P", "|a,bb|-|P", "|a,bb|45|G", "|a,bb|-|G", "tenant|a,bb|7|P" },
            node.MultiTouchFrames.Select(Describe).ToArray());
    }

    [Fact]
    public async Task TouchManyReportsEachKeyAndNeverCreatesOne()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        byte[] none = Array.Empty<byte>();
        await client.SetAsync("a", "1", 100);
        await client.SetAsync("b", "2", 100);

        Dictionary<string, bool> touched = await client.TouchManyAsync(new[] { "a", "missing", "b" }, 30);
        Assert.Equal(new Dictionary<string, bool> { ["a"] = true, ["missing"] = false, ["b"] = true }, touched);
        Assert.Equal(30, node.TtlOf(none, Bytes("a")));
        Assert.Equal(30, node.TtlOf(none, Bytes("b")));
        Assert.False(node.Store.ContainsKey(MockNode.KeyOf(Bytes("missing"))));

        await client.TouchManyAsync(new[] { "a" }, null);
        Assert.Null(node.TtlOf(none, Bytes("a")));

        // 0 expires at once — the opposite of SetAsync, where 0 means no expiry.
        Assert.Equal(
            new Dictionary<string, bool> { ["a"] = true, ["b"] = true },
            await client.TouchManyAsync(new[] { "a", "b" }, 0));
        Assert.Null(await client.GetAsync("a"));
        Assert.Null(await client.GetAsync("b"));
    }

    [Fact]
    public async Task GetManyAndTouchReturnsTheHitsAndSetsTheTtl()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        byte[] none = Array.Empty<byte>();
        await client.SetAsync("a", "one", 100);
        await client.SetAsync("b", "two", 100);

        Assert.Equal(
            new Dictionary<string, string> { ["a"] = "one", ["b"] = "two" },
            await client.GetManyAndTouchAsync(new[] { "a", "missing", "b" }, 30));
        Assert.Equal(30, node.TtlOf(none, Bytes("a")));
        Assert.False(node.Store.ContainsKey(MockNode.KeyOf(Bytes("missing"))));

        Dictionary<string, byte[]> raw = await client.GetManyAndTouchBytesAsync(new[] { "a", "missing" }, 40);
        Assert.Equal(new[] { "a" }, raw.Keys.ToArray());
        Assert.Equal(Bytes("one"), raw["a"]);
        Assert.Equal(40, node.TtlOf(none, Bytes("a")));

        await client.GetManyAndTouchBytesAsync(new[] { "a" }, null);
        Assert.Null(node.TtlOf(none, Bytes("a")));
    }

    [Fact]
    public async Task BatchTouchCollapsesDuplicateKeys()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        await client.SetAsync("a", "one", 100);
        await client.SetAsync("b", "two", 100);

        Assert.Equal(
            new Dictionary<string, bool> { ["a"] = true, ["b"] = true },
            await client.TouchManyAsync(new[] { "a", "b", "a" }, 30));
        Assert.Equal(
            new Dictionary<string, string> { ["a"] = "one", ["b"] = "two" },
            await client.GetManyAndTouchAsync(new[] { "a", "b", "a", "missing", "missing" }, 30));

        Assert.Equal(
            new[] { "|a,b|30|P", "|a,b,missing|30|G" },
            node.MultiTouchFrames.Select(Describe).ToArray());
    }

    [Fact]
    public async Task BatchTouchIsScopedToItsNamespace()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        NanocachedNamespace tenant = client.Namespace("tenant");
        await tenant.SetAsync("k", "in-tenant", 100);
        await client.SetAsync("k", "in-default", 100);

        Assert.Equal(
            new Dictionary<string, bool> { ["k"] = true, ["only-default"] = false },
            await tenant.TouchManyAsync(new[] { "k", "only-default" }, 5));
        Assert.Equal(
            new Dictionary<string, string> { ["k"] = "in-tenant" },
            await tenant.GetManyAndTouchAsync(new[] { "k", "only-default" }, 6));
        Assert.Equal(Bytes("in-tenant"), (await tenant.GetManyAndTouchBytesAsync(new[] { "k" }, 7))["k"]);

        Assert.Equal(7, node.TtlOf(Bytes("tenant"), Bytes("k")));
        Assert.Equal(100, node.TtlOf(Array.Empty<byte>(), Bytes("k"))); // the default keyspace was not touched
    }

    [Fact]
    public async Task GetManyAndTouchDecompressesWhenCompressionIsEnabled()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));

        string value = new('x', 2000);
        await client.SetAsync("k", value);
        Assert.Equal(
            new Dictionary<string, string> { ["k"] = value },
            await client.GetManyAndTouchAsync(new[] { "k" }, 30));
    }

    [Fact]
    public async Task GetManyAndTouchWithTtlZeroLeavesOutAnUndecompressableHit()
    {
        // issue #1947: a TTL of 0 consumed every hit, so one value that
        // fails to decompress must not throw the others away.
        using var node = new MockNode();
        using NanocachedClient plain = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
        await client.SetAsync("b", "x");
        await client.SetAsync("c", "y");
        await plain.SetAsync(Bytes("a"), Array.Empty<byte>()); // no compression marker

        Assert.Equal(
            new Dictionary<string, string> { ["b"] = "x", ["c"] = "y" },
            await client.GetManyAndTouchAsync(new[] { "a", "b", "c" }, 0));

        await client.SetAsync("b", "x");
        await plain.SetAsync(Bytes("a"), Array.Empty<byte>());
        Dictionary<string, byte[]> raw = await client.GetManyAndTouchBytesAsync(new[] { "a", "b" }, 0);
        Assert.Equal(new[] { "b" }, raw.Keys);

        // Any other TTL keeps the strict behavior.
        await plain.SetAsync(Bytes("a"), Array.Empty<byte>());
        await Assert.ThrowsAsync<DecompressionException>(() => client.GetManyAndTouchAsync(new[] { "a" }, 30));
    }

    private static async Task WithTouchLimits(long returned, long inflated, Func<Task> run)
    {
        long savedReturned = Compression.MaxMultiGetDecompressedBytes;
        long savedInflated = Compression.MaxGetManyAndTouchInflatedBytes;
        Compression.MaxMultiGetDecompressedBytes = returned;
        Compression.MaxGetManyAndTouchInflatedBytes = inflated;
        try
        {
            await run();
        }
        finally
        {
            Compression.MaxMultiGetDecompressedBytes = savedReturned;
            Compression.MaxGetManyAndTouchInflatedBytes = savedInflated;
        }
    }

    private static async Task<string[]> TouchedWithSizes(NanocachedClient client, params (string Key, int Size)[] sizes)
    {
        var values = sizes.ToDictionary(sized => sized.Key, sized => new string('v', sized.Size));
        await client.SetManyAsync(values);
        string[] keys = sizes.Select(sized => sized.Key).ToArray();
        Dictionary<string, string> touched = await client.GetManyAndTouchAsync(keys, 0);
        foreach ((string key, string value) in touched) Assert.Equal(values[key], value);
        return keys.Where(touched.ContainsKey).ToArray();
    }

    [Fact]
    public async Task GetManyAndTouchWithTtlZeroReturnsTheValuesThatFitAfterOneThatDoesNot()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
        await WithTouchLimits(1000, 100_000, async () =>
        {
            Assert.Equal(
                new[] { "a", "c", "e", "f" },
                await TouchedWithSizes(client, ("a", 600), ("b", 600), ("c", 300), ("d", 200), ("e", 100), ("f", 0)));
            Assert.Empty(node.Store);
        });
    }

    [Fact]
    public async Task GetManyAndTouchWithTtlZeroInflatesNothingMoreOnceItHasInflatedItsLimit()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
        await WithTouchLimits(1000, 1500, async () =>
        {
            Assert.Equal(
                new[] { "a", "c" },
                await TouchedWithSizes(client, ("a", 600), ("b", 600), ("c", 300), ("d", 1), ("e", 0)));
            Assert.Equal(
                new[] { "a" },
                await TouchedWithSizes(client, ("a", 600), ("b", 600), ("c", 600), ("d", 1)));
            Assert.Equal(
                new[] { "a", "c", "d" },
                await TouchedWithSizes(client, ("a", 600), ("b", 600), ("c", 299), ("d", 1)));
        });
    }

    [Fact]
    public async Task GetManyAndTouchWithTtlZeroCountsAFailedDecompressionAsInflatedOnly()
    {
        byte[] cutShort = Compression.CompressValue(Bytes(new string('v', 200_000)), 0)[..^1];
        using var node = new MockNode();
        using NanocachedClient plain = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
        var last = new Dictionary<string, string> { ["last"] = "v" };

        await client.SetAsync("last", "v");
        await plain.SetAsync(Bytes("first"), cutShort);
        await WithTouchLimits(100_000, 300_000, async () =>
            Assert.Equal(last, await client.GetManyAndTouchAsync(new[] { "first", "last" }, 0)));

        await client.SetAsync("last", "v");
        await plain.SetAsync(Bytes("first"), cutShort);
        await WithTouchLimits(100_000, 100_000, async () =>
            Assert.Empty(await client.GetManyAndTouchAsync(new[] { "first", "last" }, 0)));
    }

    [Fact]
    public async Task GetManyAndTouchWithAnotherTtlKeepsTheSingleBudget()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
        await client.SetManyAsync(new Dictionary<string, string>
        {
            ["a"] = new string('v', 600),
            ["b"] = new string('v', 600),
            ["c"] = "v",
        });
        await WithTouchLimits(1000, 100_000, async () =>
            await Assert.ThrowsAsync<DecompressionException>(
                () => client.GetManyAndTouchAsync(new[] { "a", "b", "c" }, 30)));
    }

    [Fact]
    public async Task GetManyAndTouchWithTtlZeroLeavesOutANonUtf8Hit()
    {
        // issue #1947: as above, for a value the strict UTF-8 decoder rejects.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        await client.SetAsync("b", "x");
        await client.SetAsync(Bytes("a"), new byte[] { 0xff, 0xfe });

        Assert.Equal(
            new Dictionary<string, string> { ["b"] = "x" },
            await client.GetManyAndTouchAsync(new[] { "a", "b" }, 0));

        await client.SetAsync(Bytes("a"), new byte[] { 0xff, 0xfe });
        await Assert.ThrowsAsync<DecoderFallbackException>(() => client.GetManyAndTouchAsync(new[] { "a" }, 30));
    }

    [Fact]
    public async Task BatchTouchRejectsBadArgumentsBeforeAnyIo()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        var keys = new[] { "k" };

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.TouchManyAsync(keys, -1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.GetManyAndTouchAsync(keys, -1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.GetManyAndTouchBytesAsync(keys, long.MinValue));
        await Assert.ThrowsAsync<ArgumentException>(() => client.TouchManyAsync(Array.Empty<string>(), 30));
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetManyAndTouchAsync(Array.Empty<string>(), 30));
        Assert.Empty(node.MultiTouchFrames);
    }

    [Fact]
    public async Task BatchTouchSplitsAtTheKeyLimit()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        List<string> keys = Enumerable.Range(0, 401).Select(i => "k" + i).ToList();
        await client.SetAsync("k0", "first");
        await client.SetAsync("k400", "last");

        Dictionary<string, bool> touched = await client.TouchManyAsync(keys, 30);
        Assert.Equal(401, touched.Count);
        Assert.True(touched["k0"]);
        Assert.True(touched["k400"]);
        Assert.False(touched["k1"]);
        Assert.Equal(new[] { 400, 1 }, node.MultiTouchFrames.Select(frame => frame.Keys.Count).ToArray());

        Assert.Equal(
            new Dictionary<string, string> { ["k0"] = "first", ["k400"] = "last" },
            await client.GetManyAndTouchAsync(keys, 30));
        Assert.Equal(new[] { 400, 1, 400, 1 }, node.MultiTouchFrames.Select(frame => frame.Keys.Count).ToArray());
    }

    [Fact]
    public async Task BatchTouchWorksOnATaggedConnection()
    {
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v", 100);
        Assert.Equal(
            new Dictionary<string, bool> { ["k"] = true, ["missing"] = false },
            await client.TouchManyAsync(new[] { "k", "missing" }, 30));
        Assert.Equal(
            new Dictionary<string, string> { ["k"] = "v" },
            await client.GetManyAndTouchAsync(new[] { "k", "missing" }, 40));
        Assert.Equal(40, node.TtlOf(Array.Empty<byte>(), Bytes("k")));
        Assert.Equal(2, node.MultiTouchFrames.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BatchTouchAgainstAnOldServerIsServerTooOldAndTheClientStaysUsable(bool predatesTouchToo)
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        await client.SetAsync("k", "v");
        if (predatesTouchToo) node.RejectTouchLikeAnOldServer();
        else node.RejectMultiTouchLikeAnOldServer();

        var keys = new[] { "k" };
        Assert.Equal("y", (await Assert.ThrowsAsync<ServerTooOldException>(() => client.TouchManyAsync(keys, 30))).Command);
        Assert.Equal("y", (await Assert.ThrowsAsync<ServerTooOldException>(() => client.GetManyAndTouchAsync(keys, 30))).Command);
        Assert.Equal("v", await client.GetAsync("k"));
        // The single-key touch keeps the `t` wording it always had.
        if (predatesTouchToo)
        {
            Assert.Equal("t", (await Assert.ThrowsAsync<ServerTooOldException>(() => client.TouchAsync("k", 30))).Command);
        }
        else
        {
            Assert.True(await client.TouchAsync("k", 30));
        }
    }

    [Fact]
    public async Task BatchTouchKeepsEarlierChunksWhenALaterChunkFails()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        List<string> keys = Enumerable.Range(0, 401).Select(i => "k" + i).ToList();
        await client.SetAsync("k0", "first-chunk-value");

        node.FailMultiTouchFromRequestOnward(2);
        PartialConnectionLostException<Dictionary<string, byte[]>> failure =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, byte[]>>>(
                () => client.GetManyAndTouchBytesAsync(keys, 30));
        Assert.Equal(new[] { "k0" }, failure.PartialValues.Keys.ToArray());
        Assert.Equal(Bytes("first-chunk-value"), failure.PartialValues["k0"]);

        // TouchMany carries no partial result: the whole batch is idempotent, send it again.
        ConnectionLostException bare = await Assert.ThrowsAsync<ConnectionLostException>(
            () => client.TouchManyAsync(keys, 30));
        Assert.False(bare.GetType().IsGenericType);
    }

    // Issue #1528: a stored value need not be valid UTF-8. Decoding the
    // partial values strictly threw DecoderFallbackException out of the
    // catch that was re-throwing the Partial* exception, so the caller lost
    // the exception and every other resolved value.
    [Fact]
    public async Task GetManyKeepsThePartialExceptionWhenAResolvedValueIsNotValidUtf8()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        List<string> keys = Enumerable.Range(0, 401).Select(i => "k" + i).ToList();
        await client.SetAsync(Bytes("k0"), new byte[] { 0xff, 0xfe, 0x80 });
        await client.SetAsync("k1", "text");

        node.FailMultiGetFromRequestOnward(2);
        PartialConnectionLostException<Dictionary<string, string>> failure =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, string>>>(
                () => client.GetManyAsync(keys));

        Assert.Equal(new Dictionary<string, string> { ["k1"] = "text" }, failure.PartialValues);
        Assert.NotNull(failure.InnerException);
    }

    [Fact]
    public async Task GetManyAndTouchKeepsThePartialExceptionWhenAResolvedValueIsNotValidUtf8()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        List<string> keys = Enumerable.Range(0, 401).Select(i => "k" + i).ToList();
        await client.SetAsync(Bytes("k0"), new byte[] { 0xff, 0xfe, 0x80 });
        await client.SetAsync("k1", "text");

        node.FailMultiTouchFromRequestOnward(2);
        PartialConnectionLostException<Dictionary<string, string>> failure =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, string>>>(
                () => client.GetManyAndTouchAsync(keys, 30));

        Assert.Equal(new Dictionary<string, string> { ["k1"] = "text" }, failure.PartialValues);
        Assert.NotNull(failure.InnerException);
    }

    [Fact]
    public async Task BatchTouchEndsOnAWholeFrameWrongNodeOnASingleNode()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        await client.SetAsync("k", "v", 100);

        node.AnswerWrongNodeOnce();
        await Assert.ThrowsAsync<WrongNodeException>(() => client.TouchManyAsync(new[] { "k" }, 30));

        node.AnswerWrongNodeOnce();
        PartialWrongNodeException<Dictionary<string, string>> failure =
            await Assert.ThrowsAsync<PartialWrongNodeException<Dictionary<string, string>>>(
                () => client.GetManyAndTouchAsync(new[] { "k" }, 30));
        Assert.Empty(failure.PartialValues);
        Assert.Equal(100, node.TtlOf(Array.Empty<byte>(), Bytes("k"))); // a wrong-node answer touches nothing
    }

    [Fact]
    public async Task ABatchTouchReplyWithTheWrongEntryCountIsNeverTrusted()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));
        await client.SetAsync("a", "1", 100);
        await client.SetAsync("b", "2", 100);
        await client.SetAsync("c", "3", 100);
        var keys = new[] { "a", "b", "c" };

        // The connection is dropped as desynced and the idempotent request
        // is sent again on a fresh one, so the caller sees the right
        // answer rather than a shifted one.
        node.AnswerMultiTouchWithEntryCountOnce(1);
        Assert.Equal(
            new Dictionary<string, bool> { ["a"] = true, ["b"] = true, ["c"] = true },
            await client.TouchManyAsync(keys, 30));
        Assert.Equal(2, node.MultiTouchFrames.Count);

        node.AnswerMultiTouchWithEntryCountOnce(2);
        Assert.Equal(
            new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" },
            await client.GetManyAndTouchAsync(keys, 31));
        Assert.Equal(4, node.MultiTouchFrames.Count);
    }

    [Fact]
    public async Task BatchTouchGoesToEveryOwnerAndGoesToThePrimaryInTheGetForm()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        MockNode nodeB = cluster.Nodes[Names[1]];
        List<string> primaryA = KeysWhosePrimaryIs(Names[0], 3);
        List<string> primaryB = KeysWhosePrimaryIs(Names[1], 3);
        List<string> all = primaryA.Concat(primaryB).ToList();
        Dictionary<string, string> values = ValuesFor(all);
        await client.SetManyAsync(values);

        var two = new[] { primaryA[0], primaryB[0] };
        Assert.Equal(
            new Dictionary<string, bool> { [two[0]] = true, [two[1]] = true },
            await client.TouchManyAsync(two, 30));
        foreach (MockNode node in new[] { nodeA, nodeB })
        {
            // One plain frame per node.
            MockNode.MultiTouchFrame frame = Assert.Single(node.MultiTouchFrames);
            Assert.False(frame.Get);
            Assert.Equal(2, frame.Keys.Count);
        }
        int framesBeforeA = nodeA.MultiTouchFrames.Count;
        int framesBeforeB = nodeB.MultiTouchFrames.Count;

        Assert.Equal(values, await client.GetManyAndTouchAsync(all, 40));
        // A node is the primary of some keys and a replica of the others,
        // so it gets the G frame for the first and a plain one for the second.
        Assert.Equal(2, nodeA.MultiTouchFrames.Count - framesBeforeA);
        Assert.Equal(2, nodeB.MultiTouchFrames.Count - framesBeforeB);
        Assert.Equal(primaryA, FramesWithGet(nodeA, true).Single().Keys);
        Assert.Equal(primaryB, FramesWithGet(nodeA, false).Last().Keys);
        Assert.Equal(primaryB, FramesWithGet(nodeB, true).Single().Keys);
        Assert.Equal(primaryA, FramesWithGet(nodeB, false).Last().Keys);
        foreach (string key in all)
        {
            Assert.Equal(40, nodeA.TtlOf(Array.Empty<byte>(), Bytes(key)));
            Assert.Equal(40, nodeB.TtlOf(Array.Empty<byte>(), Bytes(key)));
        }
    }

    [Fact]
    public async Task GetManyAndTouchDoesNotFallBackToAReplicaOnAPrimaryMiss()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode primary = cluster.Nodes[Names[0]];
        MockNode replica = cluster.Nodes[Names[1]];
        string key = KeysWhosePrimaryIs(Names[0], 1)[0];
        // Only the replica holds the value.
        replica.Store[MockNode.KeyOf(Bytes(key))] = Bytes("v");

        Assert.Empty(await client.GetManyAndTouchAsync(new[] { key }, 30));

        Assert.Single(FramesWithGet(primary, true));
        Assert.Empty(FramesWithGet(replica, true)); // the replica is never asked for the value
        Assert.Single(FramesWithGet(replica, false));
    }

    [Fact]
    public async Task BatchTouchRecoversFromAWrongNodeAnswer()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        List<string> all = KeysWhosePrimaryIs(Names[0], 3).Concat(KeysWhosePrimaryIs(Names[1], 3)).ToList();
        Dictionary<string, string> values = ValuesFor(all);
        await client.SetManyAsync(values);

        nodeA.AnswerWrongNodeOnce();
        Dictionary<string, bool> touched = await client.TouchManyAsync(all, 30);
        Assert.Equal(6, touched.Count);
        Assert.All(touched.Values, Assert.True);
        Assert.Equal(2, nodeA.MultiTouchFrames.Count); // the keys A answered W for were sent again

        nodeA.AnswerWrongNodeOnce();
        Assert.Equal(values, await client.GetManyAndTouchAsync(all, 31));
    }

    [Fact]
    public async Task BatchTouchStillWrongNodeAfterTheRetryThrowsWhatDidResolve()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        List<string> primaryA = KeysWhosePrimaryIs(Names[0], 3);
        List<string> primaryB = KeysWhosePrimaryIs(Names[1], 3);
        List<string> all = primaryA.Concat(primaryB).ToList();
        Dictionary<string, string> values = ValuesFor(all);
        await client.SetManyAsync(values);

        for (int i = 0; i < 8; i++) nodeA.AnswerWrongNodeOnce();
        WrongNodeException failure = await Assert.ThrowsAsync<WrongNodeException>(() => client.TouchManyAsync(all, 30));
        Assert.IsNotType<PartialWrongNodeException<Dictionary<string, string>>>(failure);

        PartialWrongNodeException<Dictionary<string, string>> partial =
            await Assert.ThrowsAsync<PartialWrongNodeException<Dictionary<string, string>>>(
                () => client.GetManyAndTouchAsync(all, 31));
        Assert.Equal(ValuesFor(primaryB), partial.PartialValues);
    }

    [Fact]
    public async Task ABatchTouchWhoseReplyWasLostIsSentAgain()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        List<string> keys = KeysWhosePrimaryIs(Names[0], 3);
        await client.SetManyAsync(ValuesFor(keys));

        nodeA.FailTouchAfterApplyOnce();
        Dictionary<string, bool> touched = await client.TouchManyAsync(keys, 30);
        Assert.All(touched.Values, Assert.True);
        Assert.Equal(2, nodeA.MultiTouchFrames.Count);
    }

    [Fact]
    public async Task AnExpiringBatchTouchWhoseReplyWasLostIsNotResent()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        List<string> all = KeysWhosePrimaryIs(Names[0], 3).Concat(KeysWhosePrimaryIs(Names[1], 3)).ToList();
        await client.SetManyAsync(ValuesFor(all));

        nodeA.FailTouchAfterApplyOnce();
        NanocachedException failure = await Assert.ThrowsAsync<ConnectionLostException>(
            () => client.TouchManyAsync(all, 0));
        Assert.IsNotType<WrongNodeException>(failure);
        Assert.Single(nodeA.MultiTouchFrames); // the applied frame was not sent again
    }

    [Fact]
    public async Task AnExpiringGetManyAndTouchWhoseReplyWasLostIsNotResent()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        List<string> keysB = KeysWhosePrimaryIs(Names[1], 3);
        List<string> all = KeysWhosePrimaryIs(Names[0], 3).Concat(keysB).ToList();
        await client.SetManyAsync(ValuesFor(all));

        nodeA.FailTouchAfterApplyOnce();
        PartialConnectionLostException<Dictionary<string, string>> failure =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, string>>>(
                () => client.GetManyAndTouchAsync(all, 0));
        Assert.Equal(ValuesFor(keysB), failure.PartialValues); // the other primary's hits are kept
        Assert.Single(nodeA.MultiTouchFrames);
    }

    [Fact]
    public async Task AnExpiringBatchTouchStillRetriesKeysThatWereNeverSent()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        List<string> all = KeysWhosePrimaryIs(Names[0], 3).Concat(KeysWhosePrimaryIs(Names[1], 3)).ToList();
        Dictionary<string, string> values = ValuesFor(all);
        await client.SetManyAsync(values);

        nodeA.AnswerWrongNodeOnce();
        Dictionary<string, bool> touched = await client.TouchManyAsync(all, 0);
        Assert.Equal(6, touched.Count);
        Assert.All(touched.Values, Assert.True);
        Assert.Equal(2, nodeA.MultiTouchFrames.Count); // the keys A answered W for were sent again

        await client.SetManyAsync(values);
        nodeA.AnswerWrongNodeOnce();
        Assert.Equal(values, await client.GetManyAndTouchAsync(all, 0));
    }

    [Fact]
    public async Task AReplicaThatPredatesBatchTouchIsCountedPerKeyAndDoesNotFailThePrimarysAnswer()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode primary = cluster.Nodes[Names[0]];
        MockNode replica = cluster.Nodes[Names[1]];
        List<string> keys = KeysWhosePrimaryIs(Names[0], 3);
        Dictionary<string, string> values = ValuesFor(keys);
        await client.SetManyAsync(values);
        replica.RejectMultiTouchLikeAnOldServer();
        long before = client.Stats().ReplicaWriteFailures;

        Assert.All((await client.TouchManyAsync(keys, 30)).Values, Assert.True);
        Assert.Equal(before + 3, client.Stats().ReplicaWriteFailures);
        Assert.Equal(values, await client.GetManyAndTouchAsync(keys, 40));
        Assert.Equal(before + 6, client.Stats().ReplicaWriteFailures);
        foreach (string key in keys)
        {
            Assert.Equal(40, primary.TtlOf(Array.Empty<byte>(), Bytes(key)));
        }
    }

    [Fact]
    public async Task APrimaryThatPredatesBatchTouchIsServerTooOldNotAConnectionFailure()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        // Keys of the healthy node resolve, so a rejection that went
        // unrecognised would surface as a partial connection failure.
        List<string> keys = KeysWhosePrimaryIs(Names[0], 2).Concat(KeysWhosePrimaryIs(Names[1], 2)).ToList();
        await client.SetManyAsync(ValuesFor(keys));
        cluster.Nodes[Names[0]].RejectMultiTouchLikeAnOldServer();

        Assert.Equal("y", (await Assert.ThrowsAsync<ServerTooOldException>(() => client.TouchManyAsync(keys, 30))).Command);
        // The healthy node's hits ride along (issue #924), so this is the subclass.
        Assert.Equal("y", (await Assert.ThrowsAnyAsync<ServerTooOldException>(() => client.GetManyAndTouchAsync(keys, 30))).Command);
    }

    [Fact]
    public async Task APrimaryThatPredatesBatchTouchHandsBackTheHitsOtherPrimariesReturned()
    {
        // GetManyAndTouch(ttl 0) consumes the values the other primaries
        // return, so an `En` from one primary must not throw them away.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        List<string> oldKeys = KeysWhosePrimaryIs(Names[0], 2);
        List<string> newKeys = KeysWhosePrimaryIs(Names[1], 2);
        List<string> keys = oldKeys.Concat(newKeys).ToList();
        await client.SetManyAsync(ValuesFor(keys));
        cluster.Nodes[Names[0]].RejectMultiTouchLikeAnOldServer();
        Dictionary<string, string> expected = ValuesFor(newKeys);

        var strings = await Assert.ThrowsAsync<PartialServerTooOldException<Dictionary<string, string>>>(
            () => client.GetManyAndTouchAsync(keys, 0));
        Assert.Equal("y", strings.Command);
        Assert.Equal(expected, strings.PartialValues);
        Assert.NotNull(strings.InnerException);
        // The TTL-0 call above consumed them: this is the loss.
        Assert.Empty(await client.GetManyAsync(newKeys));
        await client.SetManyAsync(ValuesFor(keys));

        var bytes = await Assert.ThrowsAsync<PartialServerTooOldException<Dictionary<string, byte[]>>>(
            () => client.GetManyAndTouchBytesAsync(keys, 30));
        Assert.Equal(expected.Keys.OrderBy(k => k), bytes.PartialValues.Keys.OrderBy(k => k));
        foreach (string key in newKeys) Assert.Equal(Bytes(expected[key]), bytes.PartialValues[key]);

        // A plain touch has nothing partial worth attaching, and a call where
        // nothing resolved elsewhere throws the bare error.
        await Assert.ThrowsAsync<ServerTooOldException>(() => client.TouchManyAsync(keys, 30));
        await Assert.ThrowsAsync<ServerTooOldException>(() => client.GetManyAndTouchAsync(oldKeys, 30));
    }

    [Fact]
    public async Task ABatchTouchAsksANodeThatPredatesYAtMostOnce()
    {
        // Issue #902: an `En` is final, so no refresh and second pass.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        List<string> oldKeys = KeysWhosePrimaryIs(Names[0], 2);
        List<string> keys = oldKeys.Concat(KeysWhosePrimaryIs(Names[1], 2)).ToList();
        await client.SetManyAsync(ValuesFor(keys));
        MockNode old = cluster.Nodes[Names[0]];
        old.RejectMultiTouchLikeAnOldServer();
        // The primary leg of the old node's own keys, in either form.
        int Asks(bool get) => old.MultiTouchFrames.Count(f => f.Get == get && f.Keys.Contains(oldKeys[0]));

        // At most one: a call that finds the connection the last `En` closed
        // already dead answers without sending anything.
        await Assert.ThrowsAsync<ServerTooOldException>(() => client.TouchManyAsync(keys, 30));
        Assert.True(Asks(false) <= 1);
        await Assert.ThrowsAnyAsync<ServerTooOldException>(() => client.GetManyAndTouchAsync(keys, 30));
        Assert.True(Asks(true) <= 1);
    }

    [Fact]
    public async Task BatchTouchReportsAnUnreachablePrimaryAsAConnectionFailureNotWrongNode()
    {
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        string dead = Names[0];
        List<string> deadKeys = KeysWhosePrimaryIs(dead, 3);
        List<string> liveKeys = KeysWhosePrimaryIs(Names[1], 3);
        List<string> all = deadKeys.Concat(liveKeys).ToList();
        Dictionary<string, string> values = ValuesFor(all);
        await client.SetManyAsync(values);
        cluster.Nodes[dead].Dispose();
        await Task.Delay(50); // let the FIN land

        NanocachedException touchFailure = await Assert.ThrowsAsync<ConnectionLostException>(
            () => client.TouchManyAsync(all, 30));
        Assert.IsNotType<WrongNodeException>(touchFailure);

        PartialConnectionLostException<Dictionary<string, string>> failure =
            await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, string>>>(
                () => client.GetManyAndTouchAsync(all, 30));
        Assert.Equal(ValuesFor(liveKeys), failure.PartialValues);
        Assert.IsAssignableFrom<ConnectionLostException>(failure.InnerException);
    }

    [Fact]
    public async Task BatchTouchGoesToTheOwnersOfANamespacedKey()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        NanocachedNamespace tenant = client.Namespace("tenant");
        var keys = new[] { "a", "b", "c", "d", "e", "f" };
        Dictionary<string, string> values = ValuesFor(keys);
        await tenant.SetManyAsync(values);

        Assert.Equal(values, await tenant.GetManyAndTouchAsync(keys, 30));
        Assert.All((await tenant.TouchManyAsync(keys, 31)).Values, Assert.True);
        foreach (MockNode node in cluster.Nodes.Values)
        {
            Assert.All(node.MultiTouchFrames, frame => Assert.Equal("tenant", frame.Namespace));
            foreach (string key in keys)
            {
                Assert.Equal(31, node.TtlOf(Bytes("tenant"), Bytes(key)));
            }
        }
    }

    [Fact]
    public async Task BatchTouchReachesAFireAndForgetReplicaInTheBackground()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            FireAndForgetReplicas = true,
        });
        MockNode replica = cluster.Nodes[Names[1]];
        List<string> keys = KeysWhosePrimaryIs(Names[0], 3);
        await client.SetManyAsync(ValuesFor(keys));
        // The replica's copy of the set is a background write too: a touch
        // that reaches the replica first finds nothing to touch, and the
        // set then lands without a TTL.
        await WaitForAsync(
            () => keys.All(key => replica.Store.ContainsKey(MockNode.KeyOf(Bytes(key)))),
            "the background set to land on the replica");

        Assert.All((await client.TouchManyAsync(keys, 30)).Values, Assert.True);
        await WaitForAsync(() => replica.MultiTouchFrames.Count > 0, "the background touch to reach the replica");
        foreach (string key in keys)
        {
            await WaitForAsync(() => replica.TtlOf(Array.Empty<byte>(), Bytes(key)) == 30, "the replica's TTL");
        }
    }

    // ── 値の圧縮 (value compression) ──────────────────────────────

    private static NanocachedClient.Options CompressingOptions(int port, int threshold = 256) =>
        new()
        {
            Addresses = { ("127.0.0.1", port) },
            Compress = true,
            CompressionThreshold = threshold,
        };

    [Fact]
    public async Task RejectsANegativeCompressionThreshold()
    {
        // A negative CompressionThreshold used to be accepted silently,
        // always compressing (Compression.CompressValue treats "shorter
        // than a negative threshold" as never true). Reject it up front,
        // like the other invalid-option checks in ConnectAsync.
        var options = CompressingOptions(Wire.DeadNodePort(), threshold: -1);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => NanocachedClient.ConnectAsync(options));
    }

    [Fact]
    public async Task WireFormatIsUntouchedWhenCompressIsOff()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        string value = new('x', 1000);
        await client.SetAsync("k", value);

        Assert.Equal(Bytes(value), node.Store[MockNode.KeyOf(Bytes("k"))]);
        Assert.Equal(value, await client.GetAsync("k"));
    }

    [Fact]
    public async Task CompressesAtOrAboveTheThresholdAndDecompressesBack()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port, 64));

        string value = new('x', 1000);
        await client.SetAsync("k", value);

        byte[] stored = node.Store[MockNode.KeyOf(Bytes("k"))];
        Assert.Equal(0x01, stored[0]);
        Assert.True(stored.Length < Bytes(value).Length);

        Assert.Equal(value, await client.GetAsync("k"));
        Assert.Equal(Bytes(value), await client.GetBytesAsync("k"));
    }

    [Fact]
    public async Task BelowThresholdValueIsPrefixedButNotCompressed()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));

        await client.SetAsync("k", "short");

        byte[] expected = new byte[] { 0x00 }.Concat(Bytes("short")).ToArray();
        Assert.Equal(expected, node.Store[MockNode.KeyOf(Bytes("k"))]);
        Assert.Equal("short", await client.GetAsync("k"));
    }

    [Fact]
    public async Task IncompressibleDataPassesThroughUnbloated()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port, 16));

        byte[] value = new byte[512];
        RandomNumberGenerator.Fill(value);

        await client.SetAsync(Bytes("k"), value);

        byte[] expected = new byte[] { 0x00 }.Concat(value).ToArray();
        Assert.Equal(expected, node.Store[MockNode.KeyOf(Bytes("k"))]);
        Assert.Equal(value, await client.GetBytesAsync("k"));
    }

    [Fact]
    public async Task ReadingALegacyValueWithCompressEnabledErrorsClearly()
    {
        using var node = new MockNode();

        // A legacy/uncompressed writer's value whose first byte happens to
        // collide with the DEFLATE marker (0x01) — value compression's
        // documented hazard of enabling Compress against a keyspace other
        // clients still touch without it. The remaining bytes are chosen
        // to reliably fail DEFLATE decoding (raw DEFLATE has no checksum,
        // so not every garbage body does — see CompressionTests' own
        // pinned test).
        node.Store[MockNode.KeyOf(Bytes("k"))] = new byte[] { 0x01, 0xFF, 0xFF, 0xFF, 0xFF };

        using NanocachedClient reader = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
        await Assert.ThrowsAsync<DecompressionException>(() => reader.GetBytesAsync("k"));
    }

    // ── response tags (echoed response tags) ───────────────────────────

    [Fact]
    public async Task PipelinesConcurrentRequestsOnATaggedConnection()
    {
        // Same shape as PipelinesConcurrentRequestsOnOneConnection, but
        // against a tag-supporting node — proves tagged requests/responses
        // round-trip correctly under concurrency, not just the untagged
        // wire format.
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        const int n = 20;
        await Task.WhenAll(Enumerable.Range(0, n).Select(i => client.SetAsync($"key-{i}", $"value-{i}")));

        string?[] values = await Task.WhenAll(Enumerable.Range(0, n).Select(i => client.GetAsync($"key-{i}")));
        for (int i = 0; i < n; i++)
        {
            Assert.Equal($"value-{i}", values[i]);
        }

        Assert.True(await client.DeleteAsync("key-0"));
        Assert.False(await client.DeleteAsync("key-0"));
    }

    [Fact]
    public async Task AWrongTagResponsePoisonsTheConnectionAndRetriesTransparently()
    {
        // A response echoing a tag other than the oldest pending request's
        // own tag means the streams are misaligned. The read loop must
        // catch this before handing the response to any caller, poison
        // the connection, and — like every other connection-classified
        // failure (see AMismatchedResponseKindPoisonsTheConnection) — the
        // built-in redial-and-retry-once heals it.
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        node.AnswerWrongTagOnce();
        Assert.Null(await client.GetAsync("k"));
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task ASwallowedResponseDesyncIsCaughtBeforeAnyCallerSeesWrongData()
    {
        // The exact misdelivery request pipelining left open: the server (as a
        // stand-in for any off-by-one stream corruption) never answers the
        // first GET, so the second GET's response arrives at the first
        // GET's pending slot. Without the echoed response tags tag check, the first
        // caller would receive the second's value as a plausible,
        // exception-free wrong answer — the classic desync. The tag check
        // must catch this before either caller sees anything wrong, and
        // this SDK's built-in redial-and-retry-once then transparently
        // heals both calls with their own correct results.
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");

        node.SwallowGetOnce();
        Task<string?> first = client.GetAsync("a");
        Task<string?> second = client.GetAsync("k");

        Assert.Null(await first);
        Assert.Equal("v", await second);
        Assert.Equal(2, node.ConnectionCount);
    }

    [Fact]
    public async Task FallsBackToTheUntaggedProtocolAgainstAPre0019Server()
    {
        // A genuinely pre-0019 server treats ANY extra field on A as a
        // parse error and closes without replying — both the `T R` probe
        // (issue #125) and the plain `T` one behind it — so the client
        // must fall all the way back to the bare `A <len>` form and run
        // untagged, transparently, with the same results.
        using var node = new MockNode(closeOnExtendedAuth: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
        // Three dials: the `T R` attempt the server slammed shut, then the
        // `T`-only attempt it slammed shut too, then the plain fallback
        // that stuck.
        Assert.Equal(3, node.ConnectionCount);
        Assert.Equal("A 1", node.LastAuthHeader);
    }

    // ── retryable-error status R (issue #125) ─────────────────────────

    [Fact]
    public async Task ProbesWithTaggedAndRetryableFirstAndTheMockRecordsIt()
    {
        // Every connect probes with the extended `A <len> T R` form first
        // — the mock, even one with no special R handling, just accepts it
        // (unrecognized trailing tokens are the server's problem, not
        // this test's) and records the exact header the SDK sent.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        Assert.Equal("A 1 T R", node.LastAuthHeader);
        Assert.Equal(1, node.ConnectionCount);
    }

    [Fact]
    public async Task FallsBackFromTheRetryableProbeToTaggedOnlyAgainstAServerThatPredatesR()
    {
        // A server that understands `T` but not the newer `R` token
        // (issue #125) treats the longer `A <len> T R` as a parse error
        // and closes without replying, same legacy-fallback signal as a
        // pre-0019 server closing on `T` — the client falls back exactly
        // one stage, to `A <len> T`, and the connection ends up tagged.
        using var node = new MockNode(supportTags: true, closeOnRetryableAuth: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
        // Two dials: the `T R` attempt the server slammed shut, then the
        // `T`-only fallback that stuck.
        Assert.Equal(2, node.ConnectionCount);
        Assert.Equal("A 1 T", node.LastAuthHeader);
    }

    [Fact]
    public async Task RRespondedOnceThenSuccessRetriesTransparentlyOnTheSameConnection()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.AnswerRetryableTimes(1);

        Assert.Equal("v", await client.GetAsync("k"));
        // Exactly one retry: the mock saw two G frames for this one call
        // (the R-answered attempt, then the one that succeeded), no new
        // connection was dialed, and the retry is counted exactly once.
        Assert.Equal(2, node.GetCount);
        Assert.Equal(1, node.ConnectionCount);
        Assert.Equal(1, client.Stats().TransientRetries);
    }

    [Fact]
    public async Task RRespondedThreeTimesRaisesRetryableExceptionButKeepsTheConnectionUsable()
    {
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "v");
        node.AnswerRetryableTimes(3);

        await Assert.ThrowsAsync<RetryableException>(() => client.GetAsync("k"));
        Assert.Equal(1, node.ConnectionCount);
        Assert.Equal(3, client.Stats().TransientRetries);

        // R is never a reason to close or redial: the same connection
        // must still serve a following operation correctly.
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(1, node.ConnectionCount);
    }

    [Fact]
    public async Task ATaggedRRepliesToTheRightInFlightRequestWhenPipelined()
    {
        // Whichever of these two concurrent GETs the mock happens to
        // answer R to first, the pairing must not be by luck: R carries
        // this connection's per-request tag exactly like every other
        // reply (Connection's shared tag-verifying read path), so it can
        // only ever retry the request it actually belongs to — the other,
        // untouched, in-flight GET must still resolve with its own
        // correct value.
        using var node = new MockNode(supportTags: true);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("a", "va");
        await client.SetAsync("b", "vb");

        node.AnswerRetryableTimes(1);
        Task<string?> first = client.GetAsync("a");
        Task<string?> second = client.GetAsync("b");

        string?[] results = await Task.WhenAll(first, second);
        Assert.Equal(new[] { "va", "vb" }, results);
        Assert.Equal(1, node.ConnectionCount);
        Assert.Equal(1, client.Stats().TransientRetries);
    }

    [Fact]
    public async Task ViaProxyRRespondedOnceThenSuccessRetriesTransparently()
    {
        // SDK proxy mode (issue #122): the R path works the same way over
        // the single proxy connection — one test is enough (per the
        // issue #125 spec), since Connection's retry loop doesn't know or
        // care whether it's talking to a node or a proxy.
        using var proxy = new MockNode();
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-1", proxy.Address) });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port));

        await client.SetAsync("k", "v");
        proxy.AnswerRetryableTimes(1);

        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(1, proxy.ConnectionCount);
        Assert.Equal(1, client.Stats().TransientRetries);
    }

    // ── TLS hostname verification (audit finding D1) ─────────────────
    //
    // Certificates are generated per-test with the BCL's own
    // CertificateRequest API (see MockServers.Tls) rather than a
    // bundled/pre-generated PEM: that keeps the certificate's
    // notBefore/notAfter always valid without a maintenance burden, and
    // needs no TLS/crypto test dependency this SDK doesn't otherwise
    // have.

    [Fact]
    public async Task TlsRejectsACertificateForADifferentHostname()
    {
        // A cert that is otherwise perfectly valid (self-signed, but
        // trusted directly via Ca) except its SAN names a host the client
        // never dialed. Before the D1 fix this was accepted outright — the
        // custom RemoteCertificateValidationCallback re-validated the
        // chain of trust but never looked at sslPolicyErrors, so it never
        // noticed SslStream had already flagged a name mismatch.
        using X509Certificate2 cert = Tls.GenerateSelfSigned("wrong-host", sanDnsName: "wrong.example.test");
        string pemPath = Tls.WritePemCertificate(cert);
        try
        {
            using MockNode node = MockNode.WithTls(cert);

            await Assert.ThrowsAsync<AuthenticationException>(() =>
                NanocachedClient.ConnectAsync(new NanocachedClient.Options
                {
                    Addresses = { ("127.0.0.1", node.Port) },
                    Tls = true,
                    Ca = pemPath,
                }));
        }
        finally
        {
            File.Delete(pemPath);
        }
    }

    [Fact]
    public async Task TlsAcceptsACertificateForTheMatchingHostname()
    {
        // The client dials "127.0.0.1"; .NET's hostname verification
        // checks a numeric host against the cert's iPAddress SAN entries
        // (RFC 2818), so the cert must carry one.
        using X509Certificate2 cert = Tls.GenerateSelfSigned("127.0.0.1", sanIpAddress: IPAddress.Loopback);
        string pemPath = Tls.WritePemCertificate(cert);
        try
        {
            using MockNode node = MockNode.WithTls(cert);

            using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", node.Port) },
                Tls = true,
                Ca = pemPath,
            });
            await client.SetAsync("k", "v");
            Assert.Equal("v", await client.GetAsync("k"));
        }
        finally
        {
            File.Delete(pemPath);
        }
    }

    [Fact]
    public async Task TlsAcceptsALeafIssuedThroughAnIntermediateWhenOnlyTheRootIsTrusted()
    {
        // A private CA's usual shape: Ca holds the root alone and the
        // server presents its leaf plus the intermediate that issued it.
        // The validation callback used to rebuild the chain from the leaf
        // by itself, never looking at the intermediates the server sent,
        // so the build stopped at PartialChain and the connect failed
        // while Java and Rust accepted the same setup.
        var (root, intermediate, leaf) = Tls.GenerateChain(IPAddress.Loopback);
        string pemPath = Tls.WritePemCertificate(root);
        try
        {
            using MockNode node = MockNode.WithTls(leaf, new X509Certificate2Collection { intermediate });

            using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", node.Port) },
                Tls = true,
                Ca = pemPath,
            });
            await client.SetAsync("k", "v");
            Assert.Equal("v", await client.GetAsync("k"));
        }
        finally
        {
            File.Delete(pemPath);
            root.Dispose();
            intermediate.Dispose();
            leaf.Dispose();
        }
    }

    [Fact]
    public async Task TlsRejectsAChainWhoseRootIsNotTheTrustedOne()
    {
        // The presented intermediate is a link to verify, not an anchor:
        // a complete chain under a different root is still refused when
        // Ca names another root.
        var (_, intermediate, leaf) = Tls.GenerateChain(IPAddress.Loopback);
        var (otherRoot, _, _) = Tls.GenerateChain(IPAddress.Loopback, rootName: "another root");
        string pemPath = Tls.WritePemCertificate(otherRoot);
        try
        {
            using MockNode node = MockNode.WithTls(leaf, new X509Certificate2Collection { intermediate });

            await Assert.ThrowsAsync<AuthenticationException>(() =>
                NanocachedClient.ConnectAsync(new NanocachedClient.Options
                {
                    Addresses = { ("127.0.0.1", node.Port) },
                    Tls = true,
                    Ca = pemPath,
                }));
        }
        finally
        {
            File.Delete(pemPath);
            otherRoot.Dispose();
            intermediate.Dispose();
            leaf.Dispose();
        }
    }

    private const string ServerAuthOid = "1.3.6.1.5.5.7.3.1";
    private const string ClientAuthOid = "1.3.6.1.5.5.7.3.2";
    private const string CodeSigningOid = "1.3.6.1.5.5.7.3.3";

    [Theory]
    [InlineData(ServerAuthOid)]
    [InlineData(ClientAuthOid + "," + ServerAuthOid)]
    [InlineData("")] // no EKU extension: valid for any use
    public async Task TlsAcceptsALeafValidForServerUse(string ekuList)
    {
        string[] leafEkus = ekuList.Length == 0 ? Array.Empty<string>() : ekuList.Split(',');
        var (root, intermediate, leaf) = Tls.GenerateChain(
            IPAddress.Loopback, leafExtendedKeyUsages: leafEkus);
        string pemPath = Tls.WritePemCertificate(root);
        try
        {
            using MockNode node = MockNode.WithTls(leaf, new X509Certificate2Collection { intermediate });

            using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", node.Port) },
                Tls = true,
                Ca = pemPath,
            });
            await client.SetAsync("k", "v");
            Assert.Equal("v", await client.GetAsync("k"));
        }
        finally
        {
            File.Delete(pemPath);
            root.Dispose();
            intermediate.Dispose();
            leaf.Dispose();
        }
    }

    [Theory]
    [InlineData(ClientAuthOid)]
    [InlineData(CodeSigningOid)]
    public async Task TlsRejectsALeafNotValidForServerUse(string ekuList)
    {
        string[] leafEkus = ekuList.Split(',');
        // With Options.Ca the SDK builds its own chain, and used to leave
        // ChainPolicy.ApplicationPolicy empty, so a certificate the private
        // CA had issued for client authentication (or code signing) was
        // accepted as a server certificate whenever its SAN matched the
        // dialed address. rustls and the JDK both refuse such a leaf.
        var (root, intermediate, leaf) = Tls.GenerateChain(
            IPAddress.Loopback, leafExtendedKeyUsages: leafEkus);
        string pemPath = Tls.WritePemCertificate(root);
        try
        {
            using MockNode node = MockNode.WithTls(leaf, new X509Certificate2Collection { intermediate });

            await Assert.ThrowsAsync<AuthenticationException>(() =>
                NanocachedClient.ConnectAsync(new NanocachedClient.Options
                {
                    Addresses = { ("127.0.0.1", node.Port) },
                    Tls = true,
                    Ca = pemPath,
                }));
        }
        finally
        {
            File.Delete(pemPath);
            root.Dispose();
            intermediate.Dispose();
            leaf.Dispose();
        }
    }

    // ── ヘッジ読み取り (Hedged reads, issue #64) ─────────────────────

    // Generous versus the FireAndForgetReplicas suite's 20ms — hedging's
    // own assertions straddle both a hedge interval and a mock delay in
    // the same test, so CI (ubuntu) gets more slack against scheduling
    // noise on either side.
    private const long HedgeTimingToleranceMillis = 40;

    // _hedgedReads is private; reached via reflection the same way
    // ReplaceMemberConnection above reaches _members — the only way to
    // assert, from outside, that a losing hedge leg was actually drained.
    private static List<Task> HedgedReads(NanocachedClient client)
    {
        FieldInfo field = typeof(NanocachedClient)
            .GetField("_hedgedReads", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var dictionary = (System.Collections.IDictionary)field.GetValue(client)!;
        var tasks = new List<Task>();
        foreach (System.Collections.DictionaryEntry entry in dictionary) tasks.Add((Task)entry.Key);
        return tasks;
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-10)]
    public async Task RejectsANonPositiveReadHedgeAfter(int millis)
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", 1) },
                ReadHedgeAfter = TimeSpan.FromMilliseconds(millis),
            }));
    }

    [Fact]
    public async Task ReadHedgeAfterIsBoundedAtConnect()
    {
        // Task.Delay throws ArgumentOutOfRangeException for a delay above
        // ~49.7 days, so an unbounded ReadHedgeAfter used to pass connect and
        // then make every hedged read throw a raw exception after leg 0 had
        // already started. The bound is the Java SDK's: one year; a value
        // Task.Delay cannot take (60 days here) must still read.
        using Cluster cluster = StartCluster(replication: 2);

        foreach (TimeSpan accepted in new[] { TimeSpan.FromDays(30), TimeSpan.FromDays(60), TimeSpan.FromDays(365) })
        {
            NanocachedClient ok = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
                ReadHedgeAfter = accepted,
            });
            try
            {
                await ok.SetAsync("k", "v");
                Assert.Equal("v", await ok.GetAsync("k"));
            }
            finally
            {
                ok.Close();
            }
        }

        foreach (TimeSpan tooLong in new[] { TimeSpan.FromDays(366), TimeSpan.MaxValue })
        {
            var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                NanocachedClient.ConnectAsync(new NanocachedClient.Options
                {
                    Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
                    ReadHedgeAfter = tooLong,
                }));
            Assert.Contains("ReadHedgeAfter", error.Message);
        }
    }

    [Fact]
    public async Task AHitFromTheReplicaWinsOverASlowPrimary()
    {
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        string primary = owners[0], replica = owners[1];

        NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromMilliseconds(50),
        });
        try
        {
            await client.SetAsync("k", "v");
            cluster.Nodes[primary].DelayGets(400);

            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            string? value = await client.GetAsync("k");
            stopwatch.Stop();

            Assert.Equal("v", value);
            Assert.True(stopwatch.ElapsedMilliseconds < 400 - HedgeTimingToleranceMillis,
                $"elapsed {stopwatch.ElapsedMilliseconds}ms should be well under the primary's 400ms delay");
            Assert.True(stopwatch.ElapsedMilliseconds >= 50 - HedgeTimingToleranceMillis,
                $"elapsed {stopwatch.ElapsedMilliseconds}ms should be at least the 50ms hedge interval");
            Assert.Equal(1, cluster.Nodes[replica].GetCount);
        }
        finally
        {
            client.Close();
        }
        // The slow primary's leg was left to finish, not cancelled, and
        // Close() drained it (waiting out its own 400ms delay).
        Assert.Empty(HedgedReads(client));
        Assert.Equal(1, cluster.Nodes[primary].GetCount);
    }

    [Fact]
    public async Task ReadHedgeFallsBackToSynchronousPastTheLoserLegCap()
    {
        // issue #276: MaxInFlightHedgeLoserLegs=0 means ResolveHedgeLosersAsync's
        // "_hedgedReads.Count < cap" check can never pass, so the losing
        // replica leg can never be left detached — the read must await it
        // synchronously before returning, the same "fall back to
        // synchronous" shape MaxInFlightBackgroundReplicaWrites uses past
        // its own cap (FireAndForgetReplicasFallsBackToSynchronousPastTheCap
        // above).
        int defaultCap = NanocachedClient.MaxInFlightHedgeLoserLegs;
        NanocachedClient.MaxInFlightHedgeLoserLegs = 0;
        try
        {
            using Cluster cluster = StartCluster(replication: 2);
            IReadOnlyList<string> owners = OwnersOf("k");
            string primary = owners[0], replica = owners[1];

            using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
                ReadHedgeAfter = TimeSpan.FromMilliseconds(20),
            });
            await client.SetAsync("k", "v");
            cluster.Nodes[primary].DelayGets(60);
            cluster.Nodes[replica].DelayGets(250);

            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            string? value = await client.GetAsync("k");
            stopwatch.Stop();

            Assert.Equal("v", value);
            Assert.True(stopwatch.ElapsedMilliseconds >= 250 - HedgeTimingToleranceMillis,
                $"elapsed {stopwatch.ElapsedMilliseconds}ms should have waited out the replica's own 250ms delay past the cap, not returned as soon as the primary answered at ~60ms");
            // The synchronously-awaited leg was pulled out of _hedgedReads
            // before being awaited, and never re-added, so nothing is left
            // for Close() to drain.
            Assert.Empty(HedgedReads(client));
        }
        finally
        {
            NanocachedClient.MaxInFlightHedgeLoserLegs = defaultCap;
        }
    }

    // The mock serves one connection's requests one after another, so a
    // primary that delays every answer holds all of its late legs: they
    // finish one delay apart, the first not before the delay is over.
    private const int LateHedgeAfterMillis = 200;
    private const int LatePrimaryDelayMillis = 1200;

    /// <summary>Restores the hedge tunables a test lowers.</summary>
    private sealed class HedgeTuning : IDisposable
    {
        private readonly int _cap = NanocachedClient.MaxInFlightHedgeLoserLegs;
        private readonly int _suspect = NanocachedClient.HedgeSuspectLateLegs;

        public void Dispose()
        {
            NanocachedClient.MaxInFlightHedgeLoserLegs = _cap;
            NanocachedClient.HedgeSuspectLateLegs = _suspect;
        }
    }

    /// <summary><paramref name="count"/> keys whose primary is
    /// <paramref name="primary"/> (replication 2 over two nodes).</summary>
    private static List<string> KeysWithPrimary(string primary, int count)
    {
        var keys = new List<string>();
        for (int i = 0; keys.Count < count; i++)
        {
            string key = $"late-{i}";
            if (OwnersOf(key)[0] == primary) keys.Add(key);
        }
        return keys;
    }

    private static async Task<NanocachedClient> ConnectHedging(Cluster cluster, int hedgeAfterMillis) =>
        await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromMilliseconds(hedgeAfterMillis),
        });

    /// <summary>Elapsed milliseconds of a fourth read after three reads that
    /// each left a late leg on the primary, with the threshold set to
    /// <paramref name="threshold"/>; also the primary's late legs.</summary>
    private static async Task<(long Elapsed, int Late)> FourthReadAfterThreeLateLegs(int threshold)
    {
        using var tuning = new HedgeTuning();
        NanocachedClient.HedgeSuspectLateLegs = threshold;
        using Cluster cluster = StartCluster(replication: 2);
        string primary = OwnersOf("late-0")[0];
        List<string> keys = KeysWithPrimary(primary, 4);
        using NanocachedClient client = await ConnectHedging(cluster, LateHedgeAfterMillis);
        foreach (string key in keys) await client.SetAsync(key, "v");
        cluster.Nodes[primary].DelayGets(LatePrimaryDelayMillis);
        for (int i = 0; i < 3; i++) Assert.Equal("v", await client.GetAsync(keys[i]));
        int late = client.LateHedgeLegsOf(primary);

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        Assert.Equal("v", await client.GetAsync(keys[3]));
        return (stopwatch.ElapsedMilliseconds, late);
    }

    [Fact]
    public async Task ASilentPrimaryIsTriedLastOnceItHasEnoughLateLegs()
    {
        (long elapsed, int late) = await FourthReadAfterThreeLateLegs(threshold: 3);
        Assert.Equal(3, late);
        Assert.True(elapsed < LateHedgeAfterMillis - HedgeTimingToleranceMillis,
            $"expected the replica's answer without the hedge interval, took {elapsed}ms");
    }

    [Fact]
    public async Task AnOwnerBelowTheThresholdIsStillAskedFirst()
    {
        (long elapsed, int late) = await FourthReadAfterThreeLateLegs(threshold: 4);
        Assert.Equal(3, late);
        Assert.True(elapsed >= LateHedgeAfterMillis - HedgeTimingToleranceMillis,
            $"three late legs are below the threshold of four, so the primary is asked first and the replica only after the hedge interval, took {elapsed}ms");
    }

    [Fact]
    public async Task AMissStillWaitsForTheDemotedPrimary()
    {
        using var tuning = new HedgeTuning();
        NanocachedClient.HedgeSuspectLateLegs = 2;
        using Cluster cluster = StartCluster(replication: 2);
        string primary = OwnersOf("late-0")[0];
        string replica = OwnersOf("late-0")[1];
        List<string> keys = KeysWithPrimary(primary, 3);
        using NanocachedClient client = await ConnectHedging(cluster, 50);
        await client.SetAsync(keys[0], "v");
        await client.SetAsync(keys[1], "v");
        cluster.Nodes[primary].DelayGets(300);
        Assert.Equal("v", await client.GetAsync(keys[0]));
        Assert.Equal("v", await client.GetAsync(keys[1]));
        Assert.Equal(2, client.LateHedgeLegsOf(primary));

        int replicaBefore = cluster.Nodes[replica].GetCount;
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        Assert.Null(await client.GetAsync(keys[2]));
        stopwatch.Stop();

        Assert.Equal(replicaBefore + 1, cluster.Nodes[replica].GetCount);
        Assert.True(stopwatch.ElapsedMilliseconds >= 300 - HedgeTimingToleranceMillis,
            $"the primary's answer is still waited for, took {stopwatch.ElapsedMilliseconds}ms");
    }

    [Fact]
    public async Task DemotingKeepsTheOrderWhenNoOwnerOrEveryOwnerIsSilent()
    {
        using var tuning = new HedgeTuning();
        NanocachedClient.HedgeSuspectLateLegs = 2;
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client = await ConnectHedging(cluster, 50);
        IReadOnlyList<string> names = new[] { "a", "b", "c" };

        Assert.Same(names, client.DemoteSilentOwners(names));

        client.SetLateHedgeLegsForTest("b", 1);
        Assert.Equal(names, client.DemoteSilentOwners(names));

        client.SetLateHedgeLegsForTest("a", 2);
        Assert.Equal(new[] { "b", "c", "a" }, client.DemoteSilentOwners(names));

        client.SetLateHedgeLegsForTest("c", 5);
        Assert.Equal(new[] { "b", "a", "c" }, client.DemoteSilentOwners(names));

        client.SetLateHedgeLegsForTest("b", 2);
        Assert.Equal(names, client.DemoteSilentOwners(names));

        foreach (string name in names) client.SetLateHedgeLegsForTest(name, 0);
        Assert.Equal(0, client.LateHedgeLegsTotal);
    }

    [Fact]
    public async Task LegsOfReadsStillInFlightDoNotCountAgainstTheHedgeCap()
    {
        // The cap bounds the legs left running by reads that have already
        // returned, not the legs of reads still in flight: with the cap at
        // the number of concurrent reads, none of them has a detached leg
        // ahead of it, so every one returns with the replica's answer. The
        // check used to be against every tracked leg, so the other reads'
        // own in-flight primary legs alone met the cap and all three waited
        // for the slow primary.
        using var tuning = new HedgeTuning();
        NanocachedClient.MaxInFlightHedgeLoserLegs = 3;
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        string primary = owners[0], replica = owners[1];
        using NanocachedClient client = await ConnectHedging(cluster, 50);
        await client.SetAsync("k", "v");
        cluster.Nodes[primary].DelayGets(300);

        long[] elapsed = await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => Task.Run(async () =>
        {
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            Assert.Equal("v", await client.GetAsync("k"));
            return stopwatch.ElapsedMilliseconds;
        })));

        Assert.All(elapsed, ms => Assert.True(ms < 300 - HedgeTimingToleranceMillis,
            $"expected every read to return with the replica's answer, got {string.Join(", ", elapsed)}ms"));
        Assert.Equal(3, cluster.Nodes[replica].GetCount);
        Assert.Equal(3, client.DetachedHedgeLegs);

        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (client.DetachedHedgeLegs != 0 && DateTime.UtcNow < deadline) await Task.Delay(10);
        Assert.Equal(0, client.DetachedHedgeLegs);
    }

    [Fact]
    public async Task TheLastOwnerStartedIsCountedLateToo()
    {
        // Once the final owner's leg has started there is no owner left to
        // hedge to, but its silence counts like any other's: the hedge timer
        // is still waited out once for it. It used not to be, so with
        // replication 2 the replica could never be demoted through the keys
        // it is second for.
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        string primary = owners[0], replica = owners[1];
        using NanocachedClient client = await ConnectHedging(cluster, 50);
        await client.SetAsync("k", "v");
        cluster.Nodes[primary].DelayGets(400);
        cluster.Nodes[replica].DelayGets(400);

        Task<string?> read = client.GetAsync("k");
        // 50 ms: the primary is late and the replica starts; 100 ms: the
        // replica is late too.
        await Task.Delay(200);
        Assert.Equal(1, client.LateHedgeLegsOf(primary));
        Assert.Equal(1, client.LateHedgeLegsOf(replica));

        Assert.Equal("v", await read);
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (client.LateHedgeLegsTotal != 0 && DateTime.UtcNow < deadline) await Task.Delay(10);
        Assert.Equal(0, client.LateHedgeLegsTotal);
    }

    [Fact]
    public async Task ABurstOfReadsToAHealthyClusterDemotesNobody()
    {
        using var tuning = new HedgeTuning();
        NanocachedClient.HedgeSuspectLateLegs = 2;
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client = await ConnectHedging(cluster, 500);
        await client.SetAsync("k", "v");

        string?[] values = await Task.WhenAll(
            Enumerable.Range(0, 200).Select(_ => Task.Run(() => client.GetAsync("k"))));

        Assert.All(values, value => Assert.Equal("v", value));
        Assert.Equal(0, client.LateHedgeLegsTotal);
    }

    [Fact]
    public async Task LateLegsAreNoLongerCountedOnceTheyHaveFinished()
    {
        using var tuning = new HedgeTuning();
        NanocachedClient.HedgeSuspectLateLegs = 3;
        using Cluster cluster = StartCluster(replication: 2);
        string primary = OwnersOf("late-0")[0];
        List<string> keys = KeysWithPrimary(primary, 3);
        using NanocachedClient client = await ConnectHedging(cluster, 50);
        foreach (string key in keys) await client.SetAsync(key, "v");
        cluster.Nodes[primary].DelayGets(150);
        foreach (string key in keys) Assert.Equal("v", await client.GetAsync(key));
        Assert.NotEqual(0, client.LateHedgeLegsTotal);

        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (client.LateHedgeLegsTotal != 0 && DateTime.UtcNow < deadline) await Task.Delay(10);
        Assert.Equal(0, client.LateHedgeLegsTotal);
    }

    [Fact]
    public async Task HedgeLegRacingCloseIsRefusedNotRegistered()
    {
        // Issue #91: a read that passed its own _closed check can reach
        // hedge-leg registration only after Close() set _closed and drained
        // _hedgedReads. StartLeg must recheck _closed under _hedgedReadsLock
        // so it never registers — and dials against a connection Teardown()
        // is closing — a leg the drain already passed. Setting _closed
        // directly (reflection) reproduces exactly that state; ReadHedgedAsync
        // is private, so the whole path is driven reflectively.
        using Cluster cluster = StartCluster(replication: 2);
        NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromMilliseconds(50),
        });
        try
        {
            await client.SetAsync("k", "v");

            FieldInfo closedField = typeof(NanocachedClient)
                .GetField("_closed", BindingFlags.NonPublic | BindingFlags.Instance)!;
            MethodInfo readHedged = typeof(NanocachedClient)
                .GetMethod("ReadHedgedAsync", BindingFlags.NonPublic | BindingFlags.Instance)!
                .MakeGenericMethod(typeof(string));

            Func<Connection, Task<string>> op = _ =>
                throw new InvalidOperationException("the leg must never be dialed after Close() began");

            closedField.SetValue(client, true);
            try
            {
                var task = (Task<string>)readHedged.Invoke(
                    client,
                    new object[] { op, new List<string> { "a", "b" }, TimeSpan.FromMilliseconds(50), false })!;
                await Assert.ThrowsAsync<AlreadyClosedException>(async () => await task);
                Assert.Empty(HedgedReads(client));
            }
            finally
            {
                // Restore so Close() runs its real teardown.
                closedField.SetValue(client, false);
            }
        }
        finally
        {
            client.Close();
        }
    }

    [Fact]
    public async Task AFastPrimaryIsNeverHedged()
    {
        // The hedge delay is far above any scheduling noise the suite
        // produces, so "fast" is a property of the mock primary (it answers
        // at once) rather than of the wall clock: with 50 ms, the primary's
        // reply took longer than that under a full-suite load and the hedge
        // fired, failing the assertion below with no hedging code involved.
        // The GETs still complete at once, so the test is no slower.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromSeconds(2),
        });
        await client.SetAsync("k", "v");
        string replica = OwnersOf("k")[1];

        for (int i = 0; i < 5; i++)
        {
            Assert.Equal("v", await client.GetAsync("k"));
        }
        Assert.Equal(0, cluster.Nodes[replica].GetCount);
    }

    [Fact]
    public async Task AReplicaMissWaitsForThePrimary()
    {
        // Hedging must never turn a hit into a miss: the replica lacks the
        // copy and answers first, but the primary's answer is what counts.
        using Cluster cluster = StartCluster(replication: 2);
        IReadOnlyList<string> owners = OwnersOf("k");
        string primary = owners[0], replica = owners[1];

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromMilliseconds(50),
        });
        await client.SetAsync("k", "v");
        cluster.Nodes[replica].Store.TryRemove(MockNode.KeyOf(Bytes("k")), out _);
        cluster.Nodes[primary].DelayGets(200);

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        string? value = await client.GetAsync("k");
        stopwatch.Stop();

        Assert.Equal("v", value);
        Assert.True(stopwatch.ElapsedMilliseconds >= 200 - HedgeTimingToleranceMillis,
            $"elapsed {stopwatch.ElapsedMilliseconds}ms should have waited out the primary's 200ms delay");
        Assert.Equal(1, cluster.Nodes[replica].GetCount);

        // A key nobody has: the miss is accepted once the primary has
        // answered it too.
        Assert.Null(await client.GetAsync("absent"));
    }

    [Fact]
    public async Task DisposeRacingAFinishingHedgeLegDoesNotThrow()
    {
        // v0.3.0 regression: Close()'s drain checked _hedgedReads for
        // emptiness and then looked up First(); a losing leg's completion
        // callback removing itself in between made First() throw out of
        // Dispose(). Exercised by disposing right as the slow leg lands.
        for (int i = 0; i < 20; i++)
        {
            using Cluster cluster = StartCluster(replication: 2);
            IReadOnlyList<string> owners = OwnersOf("k");
            string primary = owners[0];
            NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
                ReadHedgeAfter = TimeSpan.FromMilliseconds(5),
            });
            await client.SetAsync("k", "v");
            cluster.Nodes[primary].DelayGets(20);
            Assert.Equal("v", await client.GetAsync("k"));
            await Task.Delay(i % 5 * 5);
            client.Dispose();
        }
    }

    [Fact]
    public async Task OffByDefaultASlowPrimaryBoundsTheRead()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        IReadOnlyList<string> owners = OwnersOf("k");
        string primary = owners[0], replica = owners[1];

        await client.SetAsync("k", "v");
        cluster.Nodes[primary].DelayGets(200);

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        string? value = await client.GetAsync("k");
        stopwatch.Stop();

        Assert.Equal("v", value);
        Assert.True(stopwatch.ElapsedMilliseconds >= 200 - HedgeTimingToleranceMillis,
            $"elapsed {stopwatch.ElapsedMilliseconds}ms should have waited out the primary's 200ms delay");
        Assert.Equal(0, cluster.Nodes[replica].GetCount);
    }

    [Fact]
    public async Task AFailedHedgeLegStartsTheNextOwnerAtOnce()
    {
        // Issue #2119: with three owners and a silent primary, the hedge to
        // the second owner fails at once (its node is gone): the third
        // owner is asked right away, not after another full interval while
        // the primary is still in flight. It used to start only once no leg
        // was in flight, so the read took two intervals.
        string[] names = [.. Names, "9c1e4b7a-2d3f-4a5b-8c6d-7e8f9a0b1c2d"];
        var nodes = names.ToDictionary(name => name, _ => new MockNode());
        var discovery = new MockDiscovery(
            nodes.Select(pair => (pair.Key, pair.Value.Address)).ToList(), 3);
        using Cluster cluster = new(nodes, discovery);
        const int hedgeAfterMillis = 300;
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromMilliseconds(hedgeAfterMillis),
        });
        await client.SetAsync("k", "v");
        IReadOnlyList<string> owners = new HashRing(names).Owners(Bytes("k"), 3);
        nodes[owners[0]].DelayGets(2000);
        nodes[owners[1]].Dispose();
        await Task.Delay(50); // let the FIN land

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        string? value = await client.GetAsync("k");
        stopwatch.Stop();

        Assert.Equal("v", value);
        Assert.Equal(1, nodes[owners[2]].GetCount);
        Assert.True(stopwatch.ElapsedMilliseconds >= hedgeAfterMillis - HedgeTimingToleranceMillis,
            $"elapsed {stopwatch.ElapsedMilliseconds}ms: the second owner is asked after one interval");
        Assert.True(stopwatch.ElapsedMilliseconds < hedgeAfterMillis * 3 / 2,
            $"elapsed {stopwatch.ElapsedMilliseconds}ms: the third owner should be asked as soon as the second failed");
    }

    [Fact]
    public async Task ADeadPrimaryFailsOverImmediately()
    {
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReadHedgeAfter = TimeSpan.FromMilliseconds(500),
        });
        await client.SetAsync("k", "v");
        string primary = OwnersOf("k")[0];
        cluster.Nodes[primary].Dispose();
        await Task.Delay(50); // let the FIN land

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        string? value = await client.GetAsync("k");
        stopwatch.Stop();

        Assert.Equal("v", value);
        Assert.True(stopwatch.ElapsedMilliseconds < 500 - HedgeTimingToleranceMillis,
            $"elapsed {stopwatch.ElapsedMilliseconds}ms should be nowhere near the 500ms hedge interval");
    }

    // ── SDK proxy mode (issue #122) ──────────────────────────────

    private static NanocachedClient.Options ViaProxyAddress(string host, int port) =>
        new() { Addresses = { (host, port) }, ViaProxy = true };

    // _singleAddress is private; reached via reflection the same way
    // GetMemberConnection/GetMemberAddress (TolerantBootstrapTests, below)
    // reach _members' internals — the only way to assert, from outside,
    // which proxy a client landed on.
    private static string GetSingleAddress(NanocachedClient client)
    {
        FieldInfo field = typeof(NanocachedClient)
            .GetField("_singleAddress", BindingFlags.NonPublic | BindingFlags.Instance)!;
        return (string)field.GetValue(client)!;
    }

    [Fact]
    public async Task ViaProxyRoutesEveryOperationThroughTheChosenProxyAndNeverDialsANode()
    {
        // discovery lists node in its ordinary L roster (a real discovery
        // would never mix the two, but this proves ViaProxy never even
        // tries L/node — see the ConnectionCount assertion below) and
        // proxy in its Q roster.
        using var node = new MockNode();
        using var proxy = new MockNode();
        using var discovery = new MockDiscovery(new[] { (Names[0], node.Address) });
        discovery.SetProxies(new[] { ("proxy-1", proxy.Address) });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port));

        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.True(await client.DeleteAsync("k"));
        Assert.Null(await client.GetAsync("k"));

        NanocachedNamespace users = client.Namespace("users");
        await users.SetAsync("42", "alice");
        Assert.Equal("alice", await users.GetAsync("42"));
        await users.ClearAsync();
        Assert.Null(await users.GetAsync("42"));

        // A proxy owns every key: no ring, single connection.
        Assert.Equal(1, client.Replication);
        Assert.Equal(1, proxy.ConnectionCount);
        Assert.Equal(0, node.ConnectionCount);
    }

    [Fact]
    public async Task ViaProxySpreadsFreshClientsAcrossBothProxies()
    {
        using var proxyA = new MockNode();
        using var proxyB = new MockNode();
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-a", proxyA.Address), ("proxy-b", proxyB.Address) });

        var chosen = new HashSet<string>();
        for (int i = 0; i < 30; i++)
        {
            using NanocachedClient client = await NanocachedClient.ConnectAsync(
                ViaProxyAddress("127.0.0.1", discovery.Port));
            chosen.Add(GetSingleAddress(client));
        }

        // Statistical, not flaky in practice: 30 independent 50/50 picks
        // missing either proxy entirely has probability 2 * 0.5^30.
        Assert.Contains(proxyA.Address, chosen);
        Assert.Contains(proxyB.Address, chosen);
    }

    [Fact]
    public async Task ViaProxyFailsOverToTheLiveProxyWhenTheRandomlyChosenOneIsDown()
    {
        using var live = new MockNode();
        int dead = Wire.DeadNodePort();
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-dead", $"127.0.0.1:{dead}"), ("proxy-live", live.Address) });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port));

        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
        Assert.Equal(live.Address, GetSingleAddress(client));
    }

    [Fact]
    public async Task ViaProxyFailoverSkipsAnEmptyRosterAndAsksTheNextDiscoveryAddress()
    {
        var first = new MockNode();
        using var second = new MockNode();
        using var emptyDiscovery = new MockDiscovery(Array.Empty<(string, string)>());
        using var listingDiscovery = new MockDiscovery(Array.Empty<(string, string)>());
        listingDiscovery.SetProxies(new[] { ("proxy-1", first.Address) });

        var options = new NanocachedClient.Options { ViaProxy = true };
        options.Addresses.Add(("127.0.0.1", emptyDiscovery.Port));
        options.Addresses.Add(("127.0.0.1", listingDiscovery.Port));
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        Assert.Equal(first.Address, GetSingleAddress(client));

        first.Dispose();
        await Task.Delay(50);
        listingDiscovery.SetProxies(new[] { ("proxy-2", second.Address) });

        await client.SetAsync("k2", "v2");
        Assert.Equal("v2", await client.GetAsync("k2"));
        Assert.Equal(second.Address, GetSingleAddress(client));
        Assert.Equal(0, client.Stats().RefreshFailures);
    }

    [Fact]
    public async Task ViaProxyFailoverCountsOneRefreshFailureWhenEveryRosterIsEmpty()
    {
        var first = new MockNode();
        using var emptyDiscovery = new MockDiscovery(Array.Empty<(string, string)>());
        using var listingDiscovery = new MockDiscovery(Array.Empty<(string, string)>());
        listingDiscovery.SetProxies(new[] { ("proxy-1", first.Address) });

        var options = new NanocachedClient.Options { ViaProxy = true };
        options.Addresses.Add(("127.0.0.1", emptyDiscovery.Port));
        options.Addresses.Add(("127.0.0.1", listingDiscovery.Port));
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        Assert.Equal(0, client.Stats().RefreshFailures);

        first.Dispose();
        await Task.Delay(50);
        listingDiscovery.SetProxies(Array.Empty<(string, string)>());

        NanocachedException error = await Assert.ThrowsAnyAsync<NanocachedException>(
            () => client.SetAsync("k2", "v2"));
        Assert.Contains("no proxies registered", error.Message);
        Assert.IsType<ConnectionLostException>(error);
        Assert.NotNull(error.InnerException);
        // One failure per roster fetch that found no proxy at all, not one
        // per address: the operation's retry fetches once more, so count
        // the fetches from the first address's connections (the first one
        // is ConnectAsync's own).
        int fetches = emptyDiscovery.ConnectionCount - 1;
        Assert.True(fetches >= 1);
        Assert.Equal(fetches, client.Stats().RefreshFailures);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ViaProxyFetchesTheRosterAtMostOncePerCooldownWhileEveryProxyIsDown(bool concurrent)
    {
        // Issue #2168: with every proxy down but still listed, each request
        // used to fetch the roster (twice, with its own retry) and dial
        // every proxy, ignoring the reconnect cooldown.
        var proxyA = new MockNode();
        var proxyB = new MockNode();
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-a", proxyA.Address), ("proxy-b", proxyB.Address) });
        var options = ViaProxyAddress("127.0.0.1", discovery.Port);
        // Long enough that the 50 gets cannot straddle two periods.
        options.ReconnectCooldown = TimeSpan.FromSeconds(30);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        await client.SetAsync("k", "v");

        proxyA.Dispose();
        proxyB.Dispose();
        await Task.Delay(50); // let the FIN land
        int before = discovery.ConnectionCount;

        if (concurrent)
        {
            await Task.WhenAll(Enumerable.Range(0, 50).Select(_ =>
                Assert.ThrowsAnyAsync<NanocachedException>(() => client.GetAsync("k"))));
        }
        else
        {
            for (int i = 0; i < 50; i++)
            {
                await Assert.ThrowsAnyAsync<NanocachedException>(() => client.GetAsync("k"));
            }
        }

        Assert.Equal(1, discovery.ConnectionCount - before);
    }

    [Fact]
    public async Task ViaProxyFailoverWithEveryDiscoveryAddressDownIsANotSentConnectionLoss()
    {
        // Issue #2172: the roster fetch's raw SocketException used to reach
        // the caller.
        var proxy = new MockNode();
        var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-1", proxy.Address) });
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port));
        await client.SetAsync("k", "v");

        proxy.Dispose();
        discovery.Dispose();
        await Task.Delay(50); // let the FIN land

        ConnectionLostException error =
            await Assert.ThrowsAnyAsync<ConnectionLostException>(() => client.GetAsync("k"));
        Assert.True(error.RequestNotSent);
        Assert.NotNull(error.InnerException);
    }

    [Fact]
    public async Task ViaProxyFailoverSkipsADiscoveryAddressThatAnswersAsANode()
    {
        // Issue #2172: a discovery address that answers as a node (reclaimed
        // since the connect) is skipped like an unreachable one, as in the
        // other SDKs, instead of failing the operation.
        var first = new MockNode();
        using var second = new MockNode();
        using var node = new MockNode();
        var firstDiscovery = new MockDiscovery(Array.Empty<(string, string)>());
        using var lastDiscovery = new MockDiscovery(Array.Empty<(string, string)>());
        firstDiscovery.SetProxies(new[] { ("proxy-1", first.Address) });
        lastDiscovery.SetProxies(new[] { ("proxy-2", second.Address) });

        var options = new NanocachedClient.Options { ViaProxy = true };
        options.Addresses.Add(("127.0.0.1", firstDiscovery.Port));
        options.Addresses.Add(("127.0.0.1", node.Port));
        options.Addresses.Add(("127.0.0.1", lastDiscovery.Port));
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        Assert.Equal(first.Address, GetSingleAddress(client));

        first.Dispose();
        firstDiscovery.Dispose();
        await Task.Delay(50);

        await client.SetAsync("k", "v");
        Assert.Equal(second.Address, GetSingleAddress(client));
        Assert.Equal(0, client.Stats().RefreshFailures);
    }

    [Fact]
    public async Task ViaProxyFailoverDoesNotRedialTheProxyThatJustFailed()
    {
        // Issue #2201: the failover picked from the whole roster, so with two
        // proxies it redialed the one that had just failed about half the
        // time. Twenty fresh clients make that near-certain before the fix
        // (all twenty avoiding it has probability 2^-20).
        using var proxyA = new MockNode();
        using var proxyB = new MockNode();
        var proxies = new[] { proxyA, proxyB };
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-a", proxyA.Address), ("proxy-b", proxyB.Address) });

        // How many connections one failed dial of a refusing proxy opens
        // (the handshake falls back through its probe forms).
        int perDial;
        using (NanocachedClient probe = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port)))
        {
            proxyA.RefuseHandshakes();
            int before = proxyA.ConnectionCount;
            MethodInfo dial = typeof(NanocachedClient)
                .GetMethod("OpenNodeConnectionAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
            await Assert.ThrowsAnyAsync<NanocachedException>(
                () => (Task<Connection>)dial.Invoke(probe, new object[] { proxyA.Address })!);
            perDial = proxyA.ConnectionCount - before;
            proxyA.AcceptHandshakes();
        }
        Assert.True(perDial > 0);

        for (int i = 0; i < 20; i++)
        {
            using NanocachedClient client = await NanocachedClient.ConnectAsync(
                ViaProxyAddress("127.0.0.1", discovery.Port));
            MockNode pinned = proxies.Single(p => p.Address == GetSingleAddress(client));
            MockNode other = proxies.Single(p => p != pinned);
            pinned.RefuseHandshakes();
            pinned.DropConnections();
            await Task.Delay(50); // let the FIN land
            int dials = pinned.ConnectionCount;

            await client.SetAsync($"k{i}", "v");

            Assert.Equal(other.Address, GetSingleAddress(client));
            Assert.Equal(dials + perDial, pinned.ConnectionCount); // the same-proxy retry only
            pinned.AcceptHandshakes();
        }
    }

    [Fact]
    public async Task ViaProxySkipsAWarmingUpDiscoverySeedAndFetchesQFromTheNext()
    {
        using var proxy = new MockNode();
        using var warming = new MockDiscovery(Array.Empty<(string, string)>());
        using var healthy = new MockDiscovery(Array.Empty<(string, string)>());
        warming.WarmingUp = true;
        healthy.SetProxies(new[] { ("proxy-1", proxy.Address) });

        var options = new NanocachedClient.Options { ViaProxy = true };
        options.Addresses.Add(("127.0.0.1", warming.Port));
        options.Addresses.Add(("127.0.0.1", healthy.Port));

        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
    }

    [Fact]
    public async Task ViaProxyThrowsAClearErrorWhenTheProxyRosterIsEmpty()
    {
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());

        NanocachedException error = await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(ViaProxyAddress("127.0.0.1", discovery.Port)));
        Assert.Contains("no proxies registered", error.Message);
    }

    [Fact]
    public async Task ViaProxyPointedAtANodeAddressFailsFast()
    {
        using var node = new MockNode();

        NanocachedException error = await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(ViaProxyAddress("127.0.0.1", node.Port)));
        Assert.Contains("ViaProxy requires discovery addresses", error.Message);
    }

    [Fact]
    public async Task ViaProxyReconnectsThroughAFreshQFetchWhenTheConnectedProxyDies()
    {
        var proxyA = new MockNode();
        var proxyB = new MockNode();
        var proxies = new Dictionary<string, MockNode> { ["proxy-a"] = proxyA, ["proxy-b"] = proxyB };
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-a", proxyA.Address), ("proxy-b", proxyB.Address) });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port));
        await client.SetAsync("k", "v");

        string connectedAddress = GetSingleAddress(client);
        MockNode connected = proxies.Values.Single(p => p.Address == connectedAddress);
        MockNode survivor = proxies.Values.Single(p => p.Address != connectedAddress);
        try
        {
            connected.Dispose();
            await Task.Delay(50); // let the FIN land, as TransparentlyReconnectsAfterAServerFin does

            // The connected proxy's own address is retried first (it may
            // simply have restarted) and only then does the client
            // re-fetch Q and fail over — see DialProxyWithFailoverAsync.
            await client.SetAsync("k2", "v2");
            Assert.Equal("v2", await client.GetAsync("k2"));
            Assert.Equal(survivor.Address, GetSingleAddress(client));
            Assert.True(survivor.Store.ContainsKey(MockNode.KeyOf(Bytes("k2"))));
        }
        finally
        {
            survivor.Dispose();
        }
    }

    [Fact]
    public async Task ViaProxyReconnectPurgesTheDepartedProxysCooldownEntry()
    {
        // Issue #296: MaybeRefreshAsync's own cooldown prune
        // (RefreshNodeListAsync) never runs in ViaProxy mode — it
        // early-returns while _ring stays null forever — so without
        // DialProxyWithFailoverAsync's own purge (added for #296) the
        // failed same-address retry against the dead proxy below would
        // arm a _reconnectCooldowns entry that then sits in the map
        // forever: that address is never dialed again once
        // _singleAddress has moved on to the survivor. Mirrors
        // ViaProxyReconnectsThroughAFreshQFetchWhenTheConnectedProxyDies's
        // own setup.
        var proxyA = new MockNode();
        var proxyB = new MockNode();
        var proxies = new Dictionary<string, MockNode> { ["proxy-a"] = proxyA, ["proxy-b"] = proxyB };
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-a", proxyA.Address), ("proxy-b", proxyB.Address) });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            ViaProxyAddress("127.0.0.1", discovery.Port));
        await client.SetAsync("k", "v");

        FieldInfo cooldownsField = typeof(NanocachedClient)
            .GetField("_reconnectCooldowns", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var cooldowns = (System.Collections.IDictionary)cooldownsField.GetValue(client)!;
        Assert.Empty(cooldowns);

        string connectedAddress = GetSingleAddress(client);
        MockNode connected = proxies.Values.Single(p => p.Address == connectedAddress);
        MockNode survivor = proxies.Values.Single(p => p.Address != connectedAddress);
        try
        {
            connected.Dispose();
            await Task.Delay(50); // let the FIN land

            // Retries the dead proxy first (arming its cooldown entry on
            // failure), then re-fetches Q and lands on the survivor —
            // transparently, within this one call.
            await client.SetAsync("k2", "v2");
            Assert.Equal(survivor.Address, GetSingleAddress(client));

            // The swap must have purged the dead proxy's
            // now-unreachable-forever cooldown entry rather than leaving
            // it behind.
            Assert.False(cooldowns.Contains(connectedAddress),
                "a departed proxy's reconnect-cooldown entry must not linger after a proxy-mode failover swap");
        }
        finally
        {
            survivor.Dispose();
        }
    }

    [Fact]
    public async Task ConnectRejectsReadHedgeAfterWithViaProxy()
    {
        // Issue #488: a proxy connection has no replicas to hedge to, so a
        // configured ReadHedgeAfter can never take effect — ConnectAsync
        // rejects the combination instead of ignoring it.
        using var proxy = new MockNode();
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("proxy-1", proxy.Address) });

        var error = await Assert.ThrowsAsync<ArgumentException>(() => NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", discovery.Port) },
            ViaProxy = true,
            ReadHedgeAfter = TimeSpan.FromMilliseconds(50),
        }));
        Assert.Contains("ReadHedgeAfter has no effect with ViaProxy", error.Message);
    }

    [Fact]
    public async Task ConnectRejectsCaWithoutTls()
    {
        // Issue #488: a CA file is only ever read over TLS; setting one
        // without Tls = true is almost always a forgotten Tls = true.
        using var node = new MockNode();
        var error = await Assert.ThrowsAsync<ArgumentException>(() => NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", node.Port) },
            Ca = "/nonexistent/ca.pem",
        }));
        Assert.Contains("Ca is only used when Tls is true", error.Message);
    }
    // ── a string with a lone surrogate is rejected, not encoded as U+FFFD ──

    [Fact]
    public async Task AStringWithALoneSurrogateIsRejectedInsteadOfCollidingWithTheReplacementCharacter()
    {
        // Encoding.UTF8.GetBytes silently turns a lone surrogate into
        // U+FFFD, so "x\uD800" and "x�" used to address the same
        // entry: a read under one key returned the other key's value.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("x�", "replacement");
        await Assert.ThrowsAsync<ArgumentException>(() => client.SetAsync("x\uD800", "surrogate"));
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetAsync("x\uD800"));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SetAsync("k", "v\uDC00"));
        Assert.Throws<ArgumentException>(() => client.Namespace("ns\uD800"));
        await Assert.ThrowsAsync<ArgumentException>(
            () => client.SetManyAsync(new Dictionary<string, string> { ["x\uD800"] = "v" }));
        await Assert.ThrowsAsync<ArgumentException>(() => client.GetManyAsync(new[] { "x\uD800" }));
        Assert.Equal("replacement", await client.GetAsync("x�"));
        Assert.Single(node.Store);

        // A well-formed pair is an ordinary key.
        await client.SetAsync("x😀", "emoji");
        Assert.Equal("emoji", await client.GetAsync("x😀"));
    }

    // ── GetMany reads a repeated key once ───────────────────────────

    [Fact]
    public async Task GetManyReadsARepeatedKeyOnce()
    {
        // A list of many copies of one key used to be sent as one `m`
        // frame per 400 copies with every frame's reply retained until
        // the call returned — hundreds of MB from a 60 KB request.
        using var node = new MockNode();
        using NanocachedClient client = await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", node.Port));

        await client.SetAsync("k", "value");
        Dictionary<string, string> values = await client.GetManyAsync(Enumerable.Repeat("k", 2_000).ToList());
        Assert.Equal(new Dictionary<string, string> { ["k"] = "value" }, values);
        Assert.Equal(1, node.MultiGetRequestCount);
    }

    // ── SetMany retries only the legs that failed ───────────────────

    [Fact]
    public async Task BatchedSetRetriesOnlyTheLegsThatFailedAndReportsAnUnreachablePrimaryAsAConnectionLoss()
    {
        // With R=2 every key goes to both nodes. Node B closes on every
        // `o` frame: the retry pass used to re-send every rank of each
        // key whose primary (B) leg failed, including node A, which had
        // already stored it — A received 19 key-sends for 12 keys. And
        // the exhausted retry used to be reported as WrongNodeException
        // although B never answered `W`: it was unreachable.
        using Cluster cluster = StartCluster(replication: 2);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        MockNode nodeA = cluster.Nodes[Names[0]];
        MockNode nodeB = cluster.Nodes[Names[1]];
        nodeB.FailMultiSetFromRequestOnward(1);

        var batch = new Dictionary<string, string>();
        var primaryOnA = new HashSet<string>();
        var ring = new HashRing(Names);
        for (int i = 0; i < 12; i++)
        {
            string key = $"key-{i}";
            batch[key] = $"v{i}";
            if (ring.Route(Bytes(key)) == Names[0]) primaryOnA.Add(key);
        }
        Assert.True(primaryOnA.Count > 0 && primaryOnA.Count < 12, "want keys with each primary");

        var failure = await Assert.ThrowsAsync<PartialConnectionLostException<HashSet<string>>>(
            () => client.SetManyAsync(batch));
        Assert.Equal(primaryOnA, failure.PartialValues);
        Assert.Contains("could not reach the primary of", failure.Message);
        Assert.Equal(12, nodeA.MultiSetKeyCount);
        Assert.Equal(12, nodeA.Store.Count);
    }

    [Fact]
    public async Task BatchedSetReportsAKeyStoredWhenItsAcknowledgingReplicaBecomesThePrimary()
    {
        // Issue #2174. R=2 over {a, b, c}, c unreachable. The first key's
        // primary a answers W and its replica b acknowledges; a then
        // leaves the roster, so after the refresh the key's primary is b:
        // b, already acknowledged, is not sent the key again, and used to
        // go unrecorded as its primary. The second key's primary is c on
        // both passes, which is what makes SetManyAsync report at all: the
        // first key must be among the keys reported stored.
        string[] names =
        {
            "aaaaaaaa-1b3d-4e6f-8a90-c1d2e3f4a5b6",
            "bbbbbbbb-7e2c-4f58-9b31-6a8d0c9e2f47",
            "cccccccc-3c1a-4d7e-9f20-8b6c5d4e3f21",
        };
        using var nodeA = new MockNode();
        using var nodeB = new MockNode();
        string deadAddress = $"127.0.0.1:{Wire.DeadNodePort()}";
        var listed = new List<(string, string)>
        {
            (names[0], nodeA.Address), (names[1], nodeB.Address), (names[2], deadAddress),
        };
        using var discovery = new MockDiscovery(listed, replication: 2);

        var before = new HashRing(names);
        var after = new HashRing(names.Skip(1).ToList());
        // a's `o` frame must hold only the first key (the mock's W answers
        // the whole frame), so the second key's owners are [c, b].
        string promotedKey = Enumerable.Range(0, 10_000).Select(i => $"key-{i}").First(key =>
            before.Owners(Bytes(key), 2).SequenceEqual(new[] { names[0], names[1] })
            && after.Owners(Bytes(key), 2)[0] == names[1]);
        string unreachableKey = Enumerable.Range(0, 10_000).Select(i => $"key-{i}").First(key =>
            before.Owners(Bytes(key), 2).SequenceEqual(new[] { names[2], names[1] }));

        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", discovery.Port));
        nodeA.AnswerWrongNodeOnce();
        // The refresh the W triggers finds a gone.
        discovery.SetNodes(listed.Skip(1).ToList());

        var failure = await Assert.ThrowsAsync<PartialConnectionLostException<HashSet<string>>>(
            () => client.SetManyAsync(new Dictionary<string, string> { [promotedKey] = "v", [unreachableKey] = "w" }));

        Assert.Equal(new HashSet<string> { promotedKey }, failure.PartialValues);
        Assert.True(nodeB.Store.ContainsKey(MockNode.KeyOf(Bytes(promotedKey))));
    }

    // ── forced refreshes are single-flight ──────────────────────────

    [Fact]
    public async Task ConcurrentCallersOnADeadNodeShareTheirForcedRefreshes()
    {
        // Four callers that find their node dead at the same time used to
        // run four full refreshes one after another behind the refresh
        // gate, the last caller waiting through all of them. Now the
        // first caller's refresh is one, and the three that queued behind
        // it (it began before their failure, so it is not theirs) share a
        // single follow-up once the minimum interval has passed (issue
        // #1583): two refreshes, not four.
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        string key = KeyOwnedBy(Names[0]);
        await client.SetAsync(key, "v");
        cluster.Nodes[Names[0]].Dispose();
        cluster.Discovery.LaterListDelayMillis = 400;
        Assert.Equal(1, cluster.Discovery.ConnectionCount);

        Task<long>[] callers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            var started = System.Diagnostics.Stopwatch.StartNew();
            await Assert.ThrowsAnyAsync<NanocachedException>(() => client.GetAsync(key));
            return started.ElapsedMilliseconds;
        })).ToArray();
        foreach (long millis in await Task.WhenAll(callers))
        {
            // Two refreshes of 400 ms and the interval between them; four
            // serialized ones would be 1.6 s of refreshing alone.
            Assert.True(millis < 1_500, $"a caller waited {millis}ms (serialized refreshes?)");
        }
        Assert.Equal(3, cluster.Discovery.ConnectionCount);
    }

    [Fact]
    public async Task ARequestDuringARefreshsSlowDialIsRoutedByTheOldRingAndItsMembers()
    {
        // Issue #2197: discovery drops node A (still alive) and adds node C,
        // whose handshake takes 1.5 s. The refresh used to remove A from the
        // members before dialing C while the old ring still routed A's keys
        // to it, so a get in the dial window found no member for its owner.
        // Members and ring are now published together after the dials.
        using Cluster cluster = StartCluster(replication: 1);
        using NanocachedClient client =
            await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
        string key = KeyOwnedBy(Names[0]);
        await client.SetAsync(key, "v");
        MockNode nodeA = cluster.Nodes[Names[0]];
        int getsOnA = nodeA.GetCount;

        using var nodeC = new MockNode();
        nodeC.DelayAuth(1500);
        cluster.Discovery.SetNodes(new List<(string, string)>
        {
            (Names[1], cluster.Nodes[Names[1]].Address),
            ("8c2d7e41-5a6b-4c3d-9e8f-0a1b2c3d4e5f", nodeC.Address),
        });

        MethodInfo refreshMethod = typeof(NanocachedClient)
            .GetMethod("MaybeRefreshAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var refresh = (Task)refreshMethod.Invoke(client, new object[] { true })!;
        DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (nodeC.ConnectionCount == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "the refresh never dialed the new node");
            await Task.Delay(5);
        }

        Assert.Equal("v", await client.GetAsync(key));
        Assert.False(refresh.IsCompleted, "the get must have run during the dial");
        Assert.Equal(getsOnA + 1, nodeA.GetCount);
        await refresh.WaitAsync(TimeSpan.FromSeconds(10));
    }

    /// <summary>A key whose primary under <see cref="Names"/> (R=1) is
    /// <paramref name="owner"/>.</summary>
    private static string KeyOwnedBy(string owner)
    {
        var ring = new HashRing(Names);
        for (int i = 0; ; i++)
        {
            string candidate = $"key-{i}";
            if (ring.Route(Bytes(candidate)) == owner) return candidate;
        }
    }

    // ── concurrent decompressions share one budget ──────────────────

    [Fact]
    public async Task ConcurrentDecompressionsAreBoundedByTheClientWideBudget()
    {
        // N concurrent reads of a compressed value each decompressed in
        // full at once, N × the per-value cap. With the budget lowered
        // to one byte, every reservation clamps to the whole budget, so
        // decompressions run one at a time.
        long savedBudget = Compression.MaxInflightDecompressedBytes;
        Compression.MaxInflightDecompressedBytes = 1;
        int inFlight = 0;
        int peak = 0;
        Compression.InflateTestHook = phase =>
        {
            if (phase == "start")
            {
                int now = Interlocked.Increment(ref inFlight);
                int seen;
                while ((seen = Volatile.Read(ref peak)) < now && Interlocked.CompareExchange(ref peak, now, seen) != seen)
                {
                }
                Thread.Sleep(30);
            }
            else
            {
                Interlocked.Decrement(ref inFlight);
            }
        };
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
            string value = string.Concat(Enumerable.Repeat("0123456789", 200));
            await client.SetAsync("k", value);

            Task<string?>[] reads = Enumerable.Range(0, 8).Select(_ => Task.Run(() => client.GetAsync("k"))).ToArray();
            foreach (string? read in await Task.WhenAll(reads)) Assert.Equal(value, read);
            Assert.Equal(1, Volatile.Read(ref peak));
        }
        finally
        {
            Compression.InflateTestHook = null;
            Compression.MaxInflightDecompressedBytes = savedBudget;
        }
    }

    [Fact]
    public async Task TheDefaultBudgetAdmitsFourConcurrentDecompressions()
    {
        const int documented = 4;
        var readByThisTest = new AsyncLocal<bool>();
        using var documentedReached = new ManualResetEventSlim();
        int inFlight = 0;
        int peak = 0;
        Compression.InflateTestHook = phase =>
        {
            if (!readByThisTest.Value) return;
            if (phase != "start")
            {
                Interlocked.Decrement(ref inFlight);
                return;
            }
            int now = Interlocked.Increment(ref inFlight);
            int seen;
            while ((seen = Volatile.Read(ref peak)) < now && Interlocked.CompareExchange(ref peak, now, seen) != seen)
            {
            }
            if (now >= documented) documentedReached.Set();
            documentedReached.Wait(TimeSpan.FromSeconds(2));
        };
        try
        {
            using var node = new MockNode();
            using NanocachedClient client = await NanocachedClient.ConnectAsync(CompressingOptions(node.Port));
            string value = string.Concat(Enumerable.Repeat("0123456789", 200));
            await client.SetAsync("k", value);

            Task<string?>[] reads = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
            {
                readByThisTest.Value = true;
                return client.GetAsync("k");
            })).ToArray();
            foreach (string? read in await Task.WhenAll(reads)) Assert.Equal(value, read);
            Assert.Equal(documented, Volatile.Read(ref peak));
        }
        finally
        {
            Compression.InflateTestHook = null;
        }
    }

    // ── a stalled replica costs one request timeout, not two ────────

    [Fact]
    public async Task AStalledReplicaBoundsAClusterSetByOneRequestTimeout()
    {
        // A replica that acknowledged the handshake and then stopped
        // reading timed out the replica leg, which was then redialed and
        // re-sent for a second full timeout — SetAsync returned after
        // twice the request deadline although the primary had answered
        // at once.
        TimeSpan defaultTimeout = Connection.RequestTimeout;
        Connection.RequestTimeout = TimeSpan.FromMilliseconds(300);
        try
        {
            using Cluster cluster = StartCluster(replication: 2);
            using NanocachedClient client =
                await NanocachedClient.ConnectAsync(SingleAddress("127.0.0.1", cluster.Discovery.Port));
            string key = KeyOwnedBy(Names[0]);
            await client.SetAsync(key, "warm");
            MockNode replica = cluster.Nodes[Names[1]];
            int connectionsBefore = replica.ConnectionCount;
            replica.GoSilentAfterHandshake();

            var started = System.Diagnostics.Stopwatch.StartNew();
            await client.SetAsync(key, "v");
            long elapsed = started.ElapsedMilliseconds;
            Assert.True(elapsed >= 250 && elapsed < 550, $"SetAsync took {elapsed}ms, want about one timeout");
            Assert.Equal(connectionsBefore, replica.ConnectionCount);
            Assert.Equal(1, client.Stats().ReplicaWriteFailures);
        }
        finally
        {
            Connection.RequestTimeout = defaultTimeout;
        }
    }

}

/// <summary>
/// Issue #67: <see cref="NanocachedClient.ConnectAsync(NanocachedClient.Options, CancellationToken)"/>
/// must tolerate a node that discovery still lists but that can't be
/// reached (dead, not yet evicted) the same way steady-state requests
/// already do — installing it as a member with no connection instead of
/// failing the whole connect — and fail only when no listed node is
/// reachable.
/// </summary>
[Collection(DialSettings.CollectionName)]
public class TolerantBootstrapTests
{
    private static readonly string[] Names =
    {
        "6c9f2a7e-4b1d-4f3a-9e5c-1a2b3c4d5e6f",
        "2e4d6f81-9a3b-4c5d-8e7f-0a1b2c3d4e5f",
    };

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static IReadOnlyList<string> OwnersOf(string key) =>
        new HashRing(Names).Owners(Bytes(key), 2);

    private static string KeyWithPrimary(string name)
    {
        for (int i = 0; i < 1000; i++)
        {
            string key = $"key-{i}";
            if (OwnersOf(key)[0] == name) return key;
        }
        throw new InvalidOperationException($"no key routes to {name}");
    }

    private sealed record Cluster(
        IReadOnlyDictionary<string, MockNode> Nodes, MockDiscovery Discovery) : IDisposable
    {
        public void Dispose()
        {
            Discovery.Dispose();
            foreach (MockNode node in Nodes.Values) node.Dispose();
        }
    }

    /// <summary>Starts a 2-node cluster (replication 2); every name in
    /// <paramref name="dead"/> is instead listed by discovery at an
    /// address nobody listens on.</summary>
    private static Cluster StartCluster(HashSet<string> dead)
    {
        var nodes = new Dictionary<string, MockNode>();
        var entries = new List<(string Name, string Address)>();
        foreach (string name in Names)
        {
            if (dead.Contains(name))
            {
                entries.Add((name, $"127.0.0.1:{Wire.DeadNodePort()}"));
            }
            else
            {
                var node = new MockNode();
                nodes[name] = node;
                entries.Add((name, node.Address));
            }
        }
        var discovery = new MockDiscovery(entries, replication: 2);
        return new Cluster(nodes, discovery);
    }

    // Member and its Connection/Address properties are private/internal —
    // reached via reflection, the same way ReplaceMemberConnection (above,
    // in NanocachedClientTests) does for its own regression test.
    private static object GetMember(NanocachedClient client, string name)
    {
        FieldInfo membersField = typeof(NanocachedClient)
            .GetField("_members", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var members = (System.Collections.IDictionary)membersField.GetValue(client)!;
        return members[name] ?? throw new InvalidOperationException($"no member named {name}");
    }

    private static Connection? GetMemberConnection(NanocachedClient client, string name)
    {
        object member = GetMember(client, name);
        PropertyInfo property = member.GetType()
            .GetProperty("Connection", BindingFlags.NonPublic | BindingFlags.Instance)!;
        return (Connection?)property.GetValue(member);
    }

    private static string GetMemberAddress(NanocachedClient client, string name)
    {
        object member = GetMember(client, name);
        PropertyInfo property = member.GetType()
            .GetProperty("Address", BindingFlags.NonPublic | BindingFlags.Instance)!;
        return (string)property.GetValue(member)!;
    }

    private static bool HasMember(NanocachedClient client, string name)
    {
        FieldInfo membersField = typeof(NanocachedClient)
            .GetField("_members", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var members = (System.Collections.IDictionary)membersField.GetValue(client)!;
        return members.Contains(name);
    }

    private static System.Collections.IDictionary GetCooldowns(NanocachedClient client)
    {
        FieldInfo field = typeof(NanocachedClient)
            .GetField("_reconnectCooldowns", BindingFlags.NonPublic | BindingFlags.Instance)!;
        return (System.Collections.IDictionary)field.GetValue(client)!;
    }

    [Fact]
    public async Task RefreshFailuresCountOncePerRefreshWithoutAUsableList()
    {
        using var seed = new MockNode();
        using var discovery = new MockDiscovery(new[] { ("seed", seed.Address) }, replication: 1);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses =
            {
                ("127.0.0.1", discovery.Port), ("127.0.0.1", Wire.DeadNodePort()), ("127.0.0.1", Wire.DeadNodePort()),
            },
        });
        Assert.Equal(0, client.Stats().RefreshFailures);

        // An empty roster is not a usable list.
        discovery.SetNodes(Array.Empty<(string, string)>());
        await ForceRefreshAsync(client);
        Assert.Equal(1, client.Stats().RefreshFailures);

        // Every address unreachable: one failure for the refresh, not one
        // per address.
        discovery.Dispose();
        await ForceRefreshAsync(client);
        Assert.Equal(2, client.Stats().RefreshFailures);
    }

    private static Task ForceRefreshAsync(NanocachedClient client)
    {
        MethodInfo method = typeof(NanocachedClient)
            .GetMethod("RefreshNodeListAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        return (Task)method.Invoke(client, null)!;
    }

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"timed out waiting for {what}");
            await Task.Delay(5);
        }
    }

    [Fact]
    public async Task ConnectSucceedsWithOneUnreachableNode()
    {
        string dead = Names[0], live = Names[1];
        using Cluster cluster = StartCluster(new HashSet<string> { dead });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReconnectCooldown = TimeSpan.FromSeconds(3),
        });

        Assert.Equal(2, client.Replication);
        Assert.Null(GetMemberConnection(client, dead));
        Assert.NotNull(GetMemberConnection(client, live));

        // A key whose primary is alive: the write lands, the dead
        // replica leg is swallowed and counted, the read hits.
        string key = KeyWithPrimary(live);
        await client.SetAsync(key, "v");
        Assert.Equal("v", await client.GetAsync(key));
        Assert.Equal(1, client.Stats().ReplicaWriteFailures);

        // A key whose primary is the dead node: the read fails over to
        // the live replica right away (cooldown still armed — no dial),
        // well under the 5s connect/dial timeout.
        string other = KeyWithPrimary(dead);
        cluster.Nodes[live].Store[MockNode.KeyOf(Bytes(other))] = Bytes("replica copy");
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        Assert.Equal("replica copy", await client.GetAsync(other));
        stopwatch.Stop();
        Assert.True(stopwatch.ElapsedMilliseconds < 2000,
            $"expected a fast failover, took {stopwatch.ElapsedMilliseconds}ms");
    }

    [Fact]
    public async Task ConnectThrowsAConnectionErrorWhenEveryListedNodeIsUnreachable()
    {
        using Cluster cluster = StartCluster(new HashSet<string>(Names));

        await Assert.ThrowsAsync<ConnectionLostException>(
            () => NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            }));
    }

    [Fact]
    public async Task AnUnreachableNodeIsRedialedOnceTheCooldownHasPassed()
    {
        string dead = Names[0], live = Names[1];
        using Cluster cluster = StartCluster(new HashSet<string> { dead });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReconnectCooldown = TimeSpan.FromMilliseconds(50),
        });

        // Bring the "dead" node up on the exact address discovery listed.
        string deadAddress = GetMemberAddress(client, dead);
        int port = int.Parse(deadAddress.Split(':')[1]);
        using var revived = new MockNode(port: port);
        await Task.Delay(150); // past the 50ms cooldown

        string key = KeyWithPrimary(dead);
        await client.SetAsync(key, "v");

        await WaitForAsync(
            () => revived.Store.ContainsKey(MockNode.KeyOf(Bytes(key))),
            "the revived node to receive the write");
        Assert.NotNull(GetMemberConnection(client, dead));
    }

    [Fact]
    public async Task RefreshPurgesCooldownsForDepartedAddresses()
    {
        // #96: a node that leaves the cluster must not leave its per-address
        // reconnect-cooldown entry behind — in a churny deployment (a fresh
        // IP:port per restart) those would accumulate unboundedly.
        string dead = Names[0], live = Names[1];
        using Cluster cluster = StartCluster(new HashSet<string> { dead });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
            ReconnectCooldown = TimeSpan.FromMinutes(1),
        });

        string deadAddress = GetMemberAddress(client, dead);
        System.Collections.IDictionary cooldowns = GetCooldowns(client);
        // The unreachable node armed its cooldown at bootstrap.
        Assert.True(cooldowns.Contains(deadAddress), "no cooldown armed for the unreachable node");

        // Discovery drops the dead node from the roster; the refresh
        // reconciles membership and must purge its cooldown alongside it.
        cluster.Discovery.SetNodes(new[] { (live, cluster.Nodes[live].Address) });
        await ForceRefreshAsync(client);

        Assert.False(HasMember(client, dead), "departed node still present in members");
        Assert.False(cooldowns.Contains(deadAddress), "cooldown for departed address was not purged");
    }

    [Fact]
    public async Task RefreshDialsNewlyJoinedNodesConcurrently()
    {
        // Issue #227: RefreshNodeListAsync used to await each new node's
        // dial in a foreach, so under _refreshGate a scale-out of N nodes
        // serialized N dials. Every newly joined node here answers its
        // handshake only after a fixed delay; a concurrent refresh
        // (Task.WhenAll, like OpenClusterAsync) finishes in about one
        // delay, not N times that.
        using var seed = new MockNode();
        using var discovery = new MockDiscovery(new[] { ("seed", seed.Address) }, replication: 1);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", discovery.Port) },
        });

        const int delayMillis = 300;
        const int newNodeCount = 5;
        var joiners = new List<MockNode>();
        var entries = new List<(string Name, string Address)> { ("seed", seed.Address) };
        for (int i = 0; i < newNodeCount; i++)
        {
            var node = new MockNode();
            node.DelayAuth(delayMillis);
            joiners.Add(node);
            entries.Add(($"joiner-{i}", node.Address));
        }

        try
        {
            discovery.SetNodes(entries);

            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            await ForceRefreshAsync(client);
            stopwatch.Stop();

            Assert.True(stopwatch.ElapsedMilliseconds < delayMillis * 2,
                $"expected concurrent dials to finish in ~{delayMillis}ms, took {stopwatch.ElapsedMilliseconds}ms " +
                $"(serial dialing of {newNodeCount} nodes would take ~{delayMillis * newNodeCount}ms)");

            for (int i = 0; i < newNodeCount; i++)
            {
                Assert.NotNull(GetMemberConnection(client, $"joiner-{i}"));
            }
        }
        finally
        {
            foreach (MockNode node in joiners) node.Dispose();
        }
    }

    [Fact]
    public async Task RefreshKeepsANewNodeInTheRingEvenWhenItsDialFails()
    {
        // A failing dial for one newly discovered node must not prevent
        // the other newly discovered nodes from being installed: every
        // dial outcome is gathered first, and only then applied under
        // the lock — mirroring OpenClusterAsync.
        //
        // Regression (pass-7 audit): the unreachable new node must ALSO be
        // installed, with a null connection, so it stays in the ring —
        // matching OpenClusterAsync and the Go/Rust SDKs. Dropping it would
        // make this client's HashRing rank keys near it differently from
        // every peer that did reach it until the next refresh; kept, its
        // keys fail over per request and its cooldown is armed.
        using var seed = new MockNode();
        using var discovery = new MockDiscovery(new[] { ("seed", seed.Address) }, replication: 1);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", discovery.Port) },
        });

        using var good = new MockNode();
        // Nobody listens on this address: OpenNodeConnectionAsync throws
        // ConnectionLostException (a NanocachedException) for it.
        string badAddress = $"127.0.0.1:{Wire.DeadNodePort()}";

        discovery.SetNodes(new[]
        {
            ("seed", seed.Address),
            ("good", good.Address),
            ("bad", badAddress),
        });

        long before = client.Stats().RefreshFailures;
        await ForceRefreshAsync(client);

        Assert.NotNull(GetMemberConnection(client, "good"));
        Assert.True(HasMember(client, "bad"), "an unreachable new node must stay in the ring");
        Assert.Null(GetMemberConnection(client, "bad"));
        Assert.True(GetCooldowns(client).Contains(badAddress), "its reconnect cooldown must be armed");
        // a failed dial of a new node is not a failed refresh
        Assert.Equal(before, client.Stats().RefreshFailures);
    }

    [Fact]
    public async Task ConnectDedupesADuplicatedDiscoveredNodeName()
    {
        // Regression (issue #461): the .NET SDK never got the dedupe the
        // server (src/hash_ring.rs) and the Python/Go SDKs already have
        // (issues #328/#360), nor the Go SDK's connection-layer fix
        // (dedupeDiscoveredNodes, issue #389). Before this fix, a
        // duplicated name in discovery's roster got dialed and installed
        // into _members twice — the second `_members[node.Name] = ...`
        // write silently overwrote (leaked, never closed) the first — and
        // the raw roster fed straight into `new HashRing(...)` let the
        // duplicated name occupy more than one replica slot.
        using var nodeA = new MockNode();
        using var nodeB = new MockNode();
        using var discovery = new MockDiscovery(new[]
        {
            (Names[0], nodeA.Address),
            (Names[0], nodeA.Address),
            (Names[1], nodeB.Address),
        });

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", discovery.Port) },
        });

        // Only one connection was ever made for the duplicated name.
        Assert.Equal(1, nodeA.ConnectionCount);

        // The member map holds exactly the deduped set of names.
        FieldInfo membersField = typeof(NanocachedClient)
            .GetField("_members", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var members = (System.Collections.IDictionary)membersField.GetValue(client)!;
        Assert.Equal(2, members.Count);
        Assert.True(HasMember(client, Names[0]));
        Assert.True(HasMember(client, Names[1]));

        // The ring's owners never repeat a name, for every replica count.
        FieldInfo ringField = typeof(NanocachedClient)
            .GetField("_ring", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var ring = (HashRing)ringField.GetValue(client)!;
        for (int replicas = 0; replicas <= 3; replicas++)
        {
            IReadOnlyList<string> owners = ring.Owners(Bytes("some-key"), replicas);
            Assert.Equal(owners.Distinct().Count(), owners.Count);
        }
    }

    [Fact]
    public async Task RefreshDedupesADuplicatedDiscoveredNodeNameAndDoesNotThrow()
    {
        // Regression (issue #461): before this fix,
        // `cluster.Nodes.ToDictionary(node => node.Name)` in
        // RefreshNodeListAsync threw ArgumentException on a duplicated
        // name — an unhandled crash out of what is supposed to be a
        // best-effort, silent refresh reached from every get/set/delete
        // via MaybeRefreshAsync. Separately, the live connection for an
        // existing member must survive a refresh where discovery repeats
        // its name (mirrors the Go SDK's
        // TestRefreshKeepsTheLiveConnectionWhenDiscoveryRepeatsANodeName).
        string name = Names[0];
        using Cluster cluster = StartCluster(new HashSet<string>());
        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", cluster.Discovery.Port) },
        });

        Connection? before = GetMemberConnection(client, name);
        Assert.NotNull(before);

        // Discovery hands back the same node twice (a transient duplicate).
        cluster.Discovery.SetNodes(new[]
        {
            (name, cluster.Nodes[name].Address),
            (name, cluster.Nodes[name].Address),
            (Names[1], cluster.Nodes[Names[1]].Address),
        });

        await ForceRefreshAsync(client); // must not throw

        Connection? after = GetMemberConnection(client, name);
        Assert.Same(before, after);
    }

    // ── TLS failures count as an unreachable node ────────────────────
    //
    // SslStream.AuthenticateAsClientAsync throws AuthenticationException
    // (not an IOException) on a certificate/handshake failure. The dial
    // paths only mapped IOException/SocketException to "unreachable", so
    // one node with a bad certificate faulted Task.WhenAll on refresh
    // (orphaning the other new nodes' connections and breaking "refresh
    // never throws") and aborted a whole bootstrap.

    /// <summary>A private CA (one self-signed certificate valid for
    /// 127.0.0.1) the client trusts via <c>Ca</c>, plus a second,
    /// untrusted certificate for the node with the bad one.</summary>
    private sealed class TlsFixture : IDisposable
    {
        internal readonly X509Certificate2 Good = Tls.GenerateSelfSigned("good", sanIpAddress: IPAddress.Loopback);
        internal readonly X509Certificate2 Bad = Tls.GenerateSelfSigned("bad", sanIpAddress: IPAddress.Loopback);
        internal readonly string CaPath;

        internal TlsFixture() => CaPath = Tls.WritePemCertificate(Good);

        internal NanocachedClient.Options ClientOptions(int discoveryPort) => new()
        {
            Addresses = { ("127.0.0.1", discoveryPort) },
            Tls = true,
            Ca = CaPath,
        };

        public void Dispose()
        {
            File.Delete(CaPath);
            Good.Dispose();
            Bad.Dispose();
        }
    }

    [Fact]
    public async Task RefreshTreatsANewNodeWithABadCertificateAsUnreachableAndKeepsItsSiblings()
    {
        using var tls = new TlsFixture();
        using var seed = MockNode.WithTls(tls.Good);
        using var goodNew = MockNode.WithTls(tls.Good);
        using var goodNew2 = MockNode.WithTls(tls.Good);
        using var badNew = MockNode.WithTls(tls.Bad);
        using var discovery = new MockDiscovery(new[] { ("seed", seed.Address) }, replication: 1, tls.Good);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(tls.ClientOptions(discovery.Port));

        discovery.SetNodes(new[]
        {
            ("seed", seed.Address),
            ("good-1", goodNew.Address),
            ("bad", badNew.Address),
            ("good-2", goodNew2.Address),
        });

        long before = client.Stats().RefreshFailures;
        await ForceRefreshAsync(client); // must not throw

        // Both healthy new nodes were installed with live connections (not
        // orphaned by the bad one faulting the round)...
        Assert.NotNull(GetMemberConnection(client, "good-1"));
        Assert.NotNull(GetMemberConnection(client, "good-2"));
        Assert.Equal(1, goodNew.ConnectionCount);
        Assert.Equal(1, goodNew2.ConnectionCount);
        // ...and the bad one is just an unreachable member: kept in the
        // ring (issue #67) with no connection and its cooldown armed.
        Assert.True(HasMember(client, "bad"));
        Assert.Null(GetMemberConnection(client, "bad"));
        Assert.True(GetCooldowns(client).Contains(badNew.Address));
        // a failed dial of a new node is not a failed refresh
        Assert.Equal(before, client.Stats().RefreshFailures);
    }

    [Fact]
    public async Task BootstrapToleratesAClusterNodeWithABadCertificate()
    {
        using var tls = new TlsFixture();
        using var good = MockNode.WithTls(tls.Good);
        using var bad = MockNode.WithTls(tls.Bad);
        using var discovery = new MockDiscovery(
            new[] { (Names[0], bad.Address), (Names[1], good.Address) }, replication: 2, tls.Good);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(tls.ClientOptions(discovery.Port));

        Assert.NotNull(GetMemberConnection(client, Names[1]));
        Assert.True(HasMember(client, Names[0]));
        Assert.Null(GetMemberConnection(client, Names[0]));
        // A key owned by the reachable node is served normally.
        string key = KeyWithPrimary(Names[1]);
        await client.SetAsync(key, "v");
        Assert.Equal("v", await client.GetAsync(key));
    }

    [Fact]
    public async Task BootstrapFailsWithAConnectionErrorWhenEveryClusterNodeHasABadCertificate()
    {
        using var tls = new TlsFixture();
        using var bad = MockNode.WithTls(tls.Bad);
        using var discovery = new MockDiscovery(new[] { (Names[0], bad.Address) }, replication: 1, tls.Good);

        // Nothing reachable: the ordinary connect error, with the TLS
        // failure still visible as its cause.
        ConnectionLostException error = await Assert.ThrowsAsync<ConnectionLostException>(
            () => NanocachedClient.ConnectAsync(tls.ClientOptions(discovery.Port)));
        Assert.IsType<AuthenticationException>(error.InnerException);
    }

    [Fact]
    public async Task ConnectTriesTheNextSeedWhenTheFirstOnesCertificateIsRejected()
    {
        using var tls = new TlsFixture();
        using var bad = MockNode.WithTls(tls.Bad);
        using var good = MockNode.WithTls(tls.Good);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", bad.Port), ("127.0.0.1", good.Port) },
            Tls = true,
            Ca = tls.CaPath,
        });

        await client.SetAsync("k", "v");
        Assert.Equal("v", await client.GetAsync("k"));
    }

    // ── bounded dial fan-out ─────────────────────────────────────────

    /// <summary>Listeners that accept a connection and never answer, so
    /// every dial to one runs to the client's connect deadline. Each accept
    /// is timestamped.
    ///
    /// How many dials overlapped is read off those timestamps, not off how
    /// many connections the listeners hold open at once: a listener only
    /// learns a client gave up when its read returns EOF, and that
    /// thread-pool hop can lag behind the client freeing its slot and the
    /// next dial being accepted, which counted one dial too many (4 with a
    /// cap of 3) on a loaded runner.</summary>
    private sealed class SilentListeners : IDisposable
    {
        private readonly List<System.Net.Sockets.TcpListener> _listeners = new();
        private readonly System.Collections.Concurrent.ConcurrentQueue<long> _acceptedAt = new();

        /// <summary>The most accepts that fall inside any window of this
        /// length. A dial lasts at least the connect deadline (nothing ever
        /// answers it), so with a window comfortably shorter than the
        /// deadline every accept in one window belongs to a dial that was
        /// still running when the others started: this is a lower bound on
        /// the dials in flight at once, immune to how fast a listener
        /// notices a close.</summary>
        internal int MaxAcceptsWithin(TimeSpan window)
        {
            long[] times = _acceptedAt.ToArray();
            Array.Sort(times);
            long span = (long)(window.TotalSeconds * System.Diagnostics.Stopwatch.Frequency);
            int best = 0;
            for (int i = 0, j = 0; i < times.Length; i++)
            {
                while (times[i] - times[j] >= span) j++;
                best = Math.Max(best, i - j + 1);
            }
            return best;
        }

        internal string StartOne()
        {
            var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            _listeners.Add(listener);
            _ = AcceptAsync(listener);
            return $"127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";
        }

        private async Task AcceptAsync(System.Net.Sockets.TcpListener listener)
        {
            while (true)
            {
                System.Net.Sockets.TcpClient client;
                try
                {
                    client = await listener.AcceptTcpClientAsync();
                }
                catch
                {
                    return;
                }
                _acceptedAt.Enqueue(System.Diagnostics.Stopwatch.GetTimestamp());
                _ = Task.Run(async () =>
                {
                    try
                    {
                        // Drain until the client gives up and closes.
                        var buffer = new byte[64];
                        Stream stream = client.GetStream();
                        while (await stream.ReadAsync(buffer) > 0)
                        {
                        }
                    }
                    catch
                    {
                        // Reset — the client is gone.
                    }
                    finally
                    {
                        client.Close();
                    }
                });
            }
        }

        public void Dispose()
        {
            foreach (var listener in _listeners) listener.Stop();
        }
    }

    [Fact]
    public async Task BootstrapBoundsHowManyClusterNodesItDialsAtOnce()
    {
        // A roster can list up to 65536 nodes; they used to all be dialed
        // in one burst. Every node here blackholes the handshake, so each
        // dial runs to the (shortened) deadline and the listeners can see
        // how many dials overlapped.
        const int cap = 3;
        using var silent = new SilentListeners();
        var entries = new List<(string Name, string Address)>();
        for (int i = 0; i < 12; i++) entries.Add(($"node-{i}", silent.StartOne()));
        using var discovery = new MockDiscovery(entries, replication: 1);

        int originalCap = NanocachedClient.MaxConcurrentDials;
        TimeSpan originalDeadline = Identify.ConnectDeadline;
        NanocachedClient.MaxConcurrentDials = cap;
        Identify.ConnectDeadline = TimeSpan.FromMilliseconds(400);
        try
        {
            await Assert.ThrowsAsync<ConnectionLostException>(() => NanocachedClient.ConnectAsync(
                new NanocachedClient.Options { Addresses = { ("127.0.0.1", discovery.Port) } }));
        }
        finally
        {
            NanocachedClient.MaxConcurrentDials = originalCap;
            Identify.ConnectDeadline = originalDeadline;
        }

        int overlapped = silent.MaxAcceptsWithin(TimeSpan.FromMilliseconds(200));
        Assert.True(overlapped <= cap,
            $"{overlapped} dials were in flight at once with a cap of {cap}");
        Assert.True(overlapped >= 2, "the capped dials should still overlap, not run one at a time");
    }

    [Fact]
    public async Task RefreshBoundsHowManyNewNodesItDialsAtOnce()
    {
        using var seed = new MockNode();
        using var discovery = new MockDiscovery(new[] { ("seed", seed.Address) }, replication: 1);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new NanocachedClient.Options { Addresses = { ("127.0.0.1", discovery.Port) } });

        const int cap = 3;
        using var silent = new SilentListeners();
        var entries = new List<(string Name, string Address)> { ("seed", seed.Address) };
        for (int i = 0; i < 12; i++) entries.Add(($"node-{i}", silent.StartOne()));
        discovery.SetNodes(entries);

        int originalCap = NanocachedClient.MaxConcurrentDials;
        TimeSpan originalDeadline = Identify.ConnectDeadline;
        NanocachedClient.MaxConcurrentDials = cap;
        Identify.ConnectDeadline = TimeSpan.FromMilliseconds(400);
        try
        {
            await ForceRefreshAsync(client);
        }
        finally
        {
            NanocachedClient.MaxConcurrentDials = originalCap;
            Identify.ConnectDeadline = originalDeadline;
        }

        int overlapped = silent.MaxAcceptsWithin(TimeSpan.FromMilliseconds(200));
        Assert.True(overlapped <= cap,
            $"{overlapped} dials were in flight at once with a cap of {cap}");
        Assert.True(overlapped >= 2, "the capped dials should still overlap, not run one at a time");
        for (int i = 0; i < 12; i++) Assert.True(HasMember(client, $"node-{i}"));
    }

    // ── keep-alive isolates a hung node (issue #192) ─────────────────

    [Fact]
    public async Task KeepAlivePingsTheOtherNodesWhileOneNodeIsHung()
    {
        // The pings used to be awaited one connection at a time, so a
        // half-open node (here: its G reply is held for 10s; in the field
        // the request timeout is 30s) starved the pings to every member
        // after it until it answered or timed out — long enough for the
        // server's 60s idle limit to cut the healthy connections.
        using var hung = new MockNode();
        using var healthyA = new MockNode();
        using var healthyB = new MockNode();
        hung.DelayGets(10_000);
        using var discovery = new MockDiscovery(
            new[] { ("hung", hung.Address), ("healthy-a", healthyA.Address), ("healthy-b", healthyB.Address) },
            replication: 1);

        TimeSpan original = NanocachedClient.KeepAliveInterval;
        NanocachedClient.KeepAliveInterval = TimeSpan.FromMilliseconds(100);
        try
        {
            using NanocachedClient client = await NanocachedClient.ConnectAsync(
                new NanocachedClient.Options { Addresses = { ("127.0.0.1", discovery.Port) } });

            await WaitForAsync(
                () => healthyA.GetCount >= 3 && healthyB.GetCount >= 3,
                "keep-alive pings to the healthy nodes behind the hung one");

            // One ping is outstanding to the hung node; later ticks skip a
            // connection whose previous ping hasn't returned instead of
            // stacking requests behind it.
            Assert.Equal(1, hung.GetCount);
        }
        finally
        {
            NanocachedClient.KeepAliveInterval = original;
        }
    }
}
