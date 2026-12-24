package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;
import org.nanocached.MockServers.Tls;
import org.nanocached.NanocachedClient.Address;

/**
 * A peer that stops reading leaves a writer blocked in {@code out.write} once the socket buffers are
 * full. Over TLS that writer holds the record lock {@code SSLSocket.close()} needs, so nothing that
 * must stay prompt may wait for a graceful TLS close.
 */
@Timeout(60)
class StalledPeerTest {
    private static final byte[] LARGE = new byte[1_000_000];

    private final long originalRequestTimeout = Connection.requestTimeoutMillis;
    private final long originalKeepAlive = NanocachedClient.keepAliveIntervalMillis;

    @AfterEach
    void restore() {
        Connection.requestTimeoutMillis = originalRequestTimeout;
        NanocachedClient.keepAliveIntervalMillis = originalKeepAlive;
    }

    /** Answers the handshake, then never reads or writes again. */
    private static final class StalledNode implements AutoCloseable {
        private final ServerSocket server;
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();

        StalledNode(SSLContext tls) throws IOException {
            server = tls == null
                    ? new ServerSocket(0, 50, MockServers.LOOPBACK)
                    : tls.getServerSocketFactory().createServerSocket(0, 50, MockServers.LOOPBACK);
            Thread acceptor = new Thread(this::acceptLoop, "stalled-node-accept");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return server.getLocalPort();
        }

        String address() {
            return "127.0.0.1:" + port();
        }

        private void acceptLoop() {
            while (true) {
                try {
                    Socket socket = server.accept();
                    sockets.add(socket);
                    InputStream in = socket.getInputStream();
                    StringBuilder header = new StringBuilder();
                    for (int b = in.read(); b != '\n' && b != -1; b = in.read()) header.append((char) b);
                    String[] hello = header.toString().split(" ");
                    in.readNBytes(Integer.parseInt(hello[1]));
                    socket.getOutputStream().write("On\n".getBytes(StandardCharsets.US_ASCII));
                } catch (IOException | RuntimeException error) {
                    if (server.isClosed()) return;
                }
            }
        }

        @Override
        public void close() throws IOException {
            server.close();
            // The raw close can block like the client's: these sockets have unread data.
            for (Socket socket : sockets) {
                Thread closer = new Thread(
                        () -> {
                            try {
                                socket.close();
                            } catch (IOException ignored) {
                                // Test teardown.
                            }
                        },
                        "stalled-node-close");
                closer.setDaemon(true);
                closer.start();
            }
        }
    }

    private static NanocachedClient connect(int port, Tls.Generated cert) {
        NanocachedClient.Options options =
                NanocachedClient.builder().addresses(List.of(new Address("127.0.0.1", port)));
        if (cert != null) options.tls(true).ca(cert.pemCert());
        return NanocachedClient.connect(options);
    }

    private static CompletableFuture<Void> onItsOwnThread(Runnable body) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread thread = new Thread(
                () -> {
                    try {
                        body.run();
                        done.complete(null);
                    } catch (Throwable error) {
                        done.completeExceptionally(error);
                    }
                },
                "stalled-peer-test");
        thread.setDaemon(true);
        thread.start();
        return done;
    }

    private static List<CompletableFuture<Void>> largeSets(NanocachedClient client, String key) {
        List<CompletableFuture<Void>> sets = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            sets.add(onItsOwnThread(() -> client.set(key.getBytes(StandardCharsets.UTF_8), LARGE)));
        }
        return sets;
    }

    private static boolean settles(CompletableFuture<?> future, long millis) throws Exception {
        try {
            future.get(millis, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException pending) {
            return false;
        } catch (java.util.concurrent.ExecutionException failed) {
            return true;
        }
        return true;
    }

    /** A thread blocked in the socket write of {@code Connection.request}. */
    private static boolean aWriterIsBlocked() {
        for (var entry : Thread.getAllStackTraces().entrySet()) {
            if (!entry.getKey().getName().equals("stalled-peer-test")) continue;
            for (StackTraceElement frame : entry.getValue()) {
                if (frame.getMethodName().equals("implWrite")) return true;
            }
        }
        return false;
    }

    private static void waitFor(BooleanSupplier condition, String what) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
            Thread.sleep(5);
        }
        // Still blocked a moment later: full buffers, not a write in progress.
        Thread.sleep(200);
        assertTrue(condition.getAsBoolean(), what + " did not last");
    }

    @Test
    void requestsOverTlsTimeOutWhileAWriterIsBlocked(@TempDir Path dir) throws Exception {
        Connection.requestTimeoutMillis = 1_500;
        Tls.Generated cert = Tls.generate(dir, "127.0.0.1", "ip:127.0.0.1");
        try (StalledNode node = new StalledNode(cert.serverContext())) {
            NanocachedClient client = connect(node.port(), cert);
            List<CompletableFuture<Void>> sets = largeSets(client, "k");
            waitFor(StalledPeerTest::aWriterIsBlocked, "a blocked writer");
            for (CompletableFuture<Void> set : sets) {
                assertTrue(settles(set, 10_000), "a set outlived its request timeout");
                assertTrue(set.isCompletedExceptionally());
            }
            assertTrue(settles(onItsOwnThread(client::close), 5_000), "close() hung");
        }
    }

    @Test
    void closeOverTlsReturnsWhileAWriterIsBlocked(@TempDir Path dir) throws Exception {
        Tls.Generated cert = Tls.generate(dir, "127.0.0.1", "ip:127.0.0.1");
        try (StalledNode node = new StalledNode(cert.serverContext())) {
            NanocachedClient client = connect(node.port(), cert);
            List<CompletableFuture<Void>> sets = largeSets(client, "k");
            waitFor(StalledPeerTest::aWriterIsBlocked, "a blocked writer");
            assertTrue(settles(onItsOwnThread(client::close), 5_000), "close() hung");
            for (CompletableFuture<Void> set : sets) assertTrue(settles(set, 5_000), "a set outlived close()");
        }
    }

    @Test
    void droppingAStalledNodeOverTlsDoesNotBlockTheOthers(@TempDir Path dir) throws Exception {
        Tls.Generated cert = Tls.generate(dir, "127.0.0.1", "ip:127.0.0.1");
        DiscoveredNode healthyEntry;
        try (StalledNode stalled = new StalledNode(cert.serverContext());
                MockNode healthy = MockNode.withTls(cert.serverContext())) {
            healthyEntry = new DiscoveredNode("healthy", healthy.address());
            DiscoveredNode stalledEntry = new DiscoveredNode("stalled", stalled.address());
            try (MockDiscovery discovery =
                    new MockDiscovery(List.of(healthyEntry, stalledEntry), 1, cert.serverContext())) {
                NanocachedClient client = connect(discovery.port(), cert);
                HashRing ring = new HashRing(new ArrayList<>(List.of("healthy", "stalled")));
                String onStalled = keyOwnedBy(ring, "stalled");
                String onHealthy = keyOwnedBy(ring, "healthy");
                client.set(onHealthy, "v");

                largeSets(client, onStalled);
                waitFor(StalledPeerTest::aWriterIsBlocked, "a blocked writer");
                discovery.nodes = List.of(healthyEntry);
                int before = discovery.connectionCount.get();
                var lastFetch = NanocachedClient.class.getDeclaredField("lastFetchNanos");
                lastFetch.setAccessible(true);
                lastFetch.setLong(client, System.nanoTime() - TimeUnit.SECONDS.toNanos(60));
                client.get(onHealthy);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (discovery.connectionCount.get() == before) {
                    assertTrue(System.nanoTime() < deadline, "no refresh started");
                    Thread.sleep(5);
                }
                Thread.sleep(500); // the refresh installs the new list

                CompletableFuture<Void> get =
                        onItsOwnThread(() -> assertEquals(Optional.of("v"), client.get(onHealthy)));
                assertTrue(settles(get, 5_000), "a get from a healthy node hung");
                get.join();
                assertTrue(settles(onItsOwnThread(client::close), 5_000), "close() hung");
            }
        }
    }

    private static String keyOwnedBy(HashRing ring, String name) {
        for (int i = 0; ; i++) {
            String key = "key-" + i;
            if (ring.owners(key.getBytes(StandardCharsets.UTF_8), 1).get(0).equals(name)) return key;
        }
    }

    @Test
    void closeDoesNotWaitForAnUnansweredKeepAlivePing() throws Exception {
        NanocachedClient.keepAliveIntervalMillis = 50;
        try (StalledNode node = new StalledNode(null)) {
            NanocachedClient client = connect(node.port(), null);
            Thread.sleep(500); // the ping is out and unanswered
            long start = System.nanoTime();
            client.close();
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsed < 2_000, "close() took " + elapsed + " ms");
        }
    }
}
