package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;
import org.nanocached.NanocachedClient.Address;

@Timeout(30)
class StaleRefreshTest {
    private final int originalTimeout = Identify.connectTimeoutMillis;
    private final Identify.HostResolver originalResolver = Identify.hostResolver;

    @AfterEach
    void restore() {
        Thread.interrupted();
        Identify.connectTimeoutMillis = originalTimeout;
        Identify.hostResolver = originalResolver;
    }

    private static Field field(String name) throws Exception {
        Field field = NanocachedClient.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static void ageNodeList(NanocachedClient client) throws Exception {
        field("lastFetchNanos").setLong(client, System.nanoTime() - 60_000_000_000L);
    }

    private static void waitFor(BooleanSupplier condition, String what) throws Exception {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() - start < 8_000_000_000L, "timed out waiting for " + what);
            Thread.sleep(5);
        }
    }

    private static NanocachedClient connect(String host, int... ports) {
        return NanocachedClient.connect(NanocachedClient.builder()
                .addresses(IntStream.of(ports)
                        .mapToObj(port -> new Address(host, port))
                        .toList()));
    }

    private static void resolveEverythingToLoopback() {
        Identify.hostResolver = host -> InetAddress.getByAddress(host, new byte[] {127, 0, 0, 1});
    }

    /**
     * A lookup that lasts until its caller is interrupted: with one that returns at once, the
     * caller may find the result ready and never notice the interrupt.
     */
    private static void resolveNothingUntilInterrupted() {
        Identify.hostResolver = host -> {
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
            }
            throw new UnknownHostException(host);
        };
    }

    @Test
    void aSilentFirstDiscoveryAddressDoesNotStallOperations() throws Exception {
        try (MockNode node = new MockNode()) {
            List<DiscoveredNode> roster = List.of(new DiscoveredNode("n1", node.address()));
            try (MockDiscovery first = new MockDiscovery(roster, 1);
                    MockDiscovery second = new MockDiscovery(roster, 1);
                    NanocachedClient client = connect("127.0.0.1", first.port(), second.port())) {
                first.laterListDelayMillis = 20_000;
                Identify.connectTimeoutMillis = 2_000;
                ageNodeList(client);

                long start = System.nanoTime();
                CompletableFuture<?>[] gets = IntStream.range(0, 50)
                        .mapToObj(i -> CompletableFuture.runAsync(() -> client.get("k")))
                        .toArray(CompletableFuture[]::new);
                CompletableFuture.allOf(gets).join();
                long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
                assertTrue(elapsedMillis < 1_000, "50 concurrent gets took " + elapsedMillis + " ms");

                AtomicReference<?> running =
                        (AtomicReference<?>) field("staleRefresh").get(client);
                waitFor(() -> second.connectionCount.get() == 1 && running.get() == null, "the refresh to end");
                assertEquals(2, first.connectionCount.get());

                ageNodeList(client);
                client.get("k");
                waitFor(() -> second.connectionCount.get() == 2, "a refresh from the address that last answered");
                assertEquals(2, first.connectionCount.get());
            }
        }
    }

    @Test
    void aClearOnAStaleListReachesANodeThatJoinedSince() throws Exception {
        try (MockNode node = new MockNode();
                MockNode joined = new MockNode();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect("127.0.0.1", discovery.port())) {
            joined.store.put("k", new byte[] {1});
            discovery.nodes =
                    List.of(new DiscoveredNode("n1", node.address()), new DiscoveredNode("joined", joined.address()));
            ageNodeList(client);

            client.clearAll();

            assertTrue(joined.store.isEmpty());
        }
    }

    @Test
    void anInterruptedCallersDialDoesNotStartACooldownForOthers() throws Exception {
        resolveEverythingToLoopback();
        try (MockNode node = new MockNode();
                NanocachedClient client = connect("my-node.test", node.port())) {
            client.set("k", "v");
            ((Connection) field("single").get(client)).close();

            resolveNothingUntilInterrupted();
            Thread.currentThread().interrupt();
            assertThrows(NanocachedException.class, () -> client.get("k"));
            assertTrue(Thread.interrupted(), "the interrupt status is kept");

            resolveEverythingToLoopback();
            assertEquals("v", client.get("k").orElseThrow());
        }
    }

    @Test
    void anInterruptedCallersForcedRefreshIsNotRecorded() throws Exception {
        resolveEverythingToLoopback();
        try (MockNode node = new MockNode();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect("my-discovery.test", discovery.port())) {
            resolveNothingUntilInterrupted();
            Thread.currentThread().interrupt();
            forceRefresh(client);
            assertTrue(Thread.interrupted(), "the interrupt status is kept");
            assertEquals(1, discovery.connectionCount.get());
            assertEquals(0, client.stats().refreshFailures());

            resolveEverythingToLoopback();
            forceRefresh(client);
            assertEquals(2, discovery.connectionCount.get(), "the next caller refreshes at once");
        }
    }

    @Test
    void anInterruptedCallerStillStartsTheDueRefresh() throws Exception {
        resolveEverythingToLoopback();
        try (MockNode node = new MockNode();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect("my-discovery.test", discovery.port())) {
            ageNodeList(client);
            Thread.currentThread().interrupt();
            try {
                client.get("k");
            } catch (NanocachedException ignored) {
                assertTrue(Thread.currentThread().isInterrupted());
            }
            Thread.interrupted();

            waitFor(() -> discovery.connectionCount.get() == 2, "the due refresh to reach discovery");
            assertEquals(0, client.stats().refreshFailures());
        }
    }

    @Test
    void aWriteOnAStaleListReachesTheOwnerThatReplacedADeadReplica() throws Exception {
        try (MockNode primary = new MockNode();
                MockNode replica = new MockNode();
                MockNode replacement = new MockNode();
                MockDiscovery discovery = new MockDiscovery(
                        List.of(
                                new DiscoveredNode("n1", primary.address()),
                                new DiscoveredNode("n2", replica.address())),
                        2);
                NanocachedClient client = connect("127.0.0.1", discovery.port())) {
            String key = IntStream.range(0, 100)
                    .mapToObj(i -> "k" + i)
                    .filter(k -> new HashRing(List.of("n1", "n2"))
                            .owners(k.getBytes(StandardCharsets.UTF_8), 1)
                            .get(0)
                            .equals("n1"))
                    .findFirst()
                    .orElseThrow();
            replica.close();
            discovery.nodes = List.of(
                    new DiscoveredNode("n1", primary.address()), new DiscoveredNode("n3", replacement.address()));
            discovery.laterListDelayMillis = 300;
            ageNodeList(client);

            client.set(key, "v");

            assertTrue(replacement.store.containsKey(key), "the replacement owner was never sent the write");
        }
    }

    @Test
    void aPutIfAbsentOnAStaleListGoesToTheCurrentPrimary() throws Exception {
        try (MockNode old = new MockNode();
                MockNode current = new MockNode();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("old", old.address())), 1);
                NanocachedClient client = connect("127.0.0.1", discovery.port())) {
            discovery.nodes = List.of(new DiscoveredNode("current", current.address()));
            discovery.laterListDelayMillis = 200;
            ageNodeList(client);

            assertTrue(client.putIfAbsent("k", "v"));

            assertTrue(old.store.isEmpty());
            assertTrue(current.store.containsKey("k"));
        }
    }

    @Test
    void aClearWaitsForARefreshStillDialingNewNodes() throws Exception {
        try (MockNode node = new MockNode();
                MockNode joined = new MockNode();
                ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect("127.0.0.1", discovery.port())) {
            Identify.connectTimeoutMillis = 1_000;
            joined.store.put("k", new byte[] {1});
            discovery.nodes = List.of(
                    new DiscoveredNode("n1", node.address()),
                    new DiscoveredNode("joined", joined.address()),
                    new DiscoveredNode("silent", "127.0.0.1:" + silent.getLocalPort()));
            ageNodeList(client);
            client.get("k");
            waitFor(() -> joined.connectionCount.get() >= 1, "the refresh to dial the new nodes");

            assertThrows(NanocachedException.class, client::clearAll);

            assertTrue(joined.store.isEmpty());
        }
    }

    @Test
    void aThreadWithItsInterruptFlagSetStillFailsOverToAnotherProxy() throws Exception {
        try (MockNode first = new MockNode();
                MockNode second = new MockNode();
                MockDiscovery discovery = new MockDiscovery(List.of(), 1)) {
            discovery.proxies = List.of(new DiscoveredNode("p1", first.address()));
            try (NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                    .addresses(List.of(new Address("127.0.0.1", discovery.port())))
                    .viaProxy(true))) {
                discovery.proxies = List.of(new DiscoveredNode("p2", second.address()));
                first.close();
                ((Connection) field("single").get(client)).close();

                Thread.currentThread().interrupt();
                client.set("k", "v");

                assertTrue(Thread.interrupted(), "the interrupt status is kept");
                assertTrue(second.store.containsKey("k"));
            }
        }
    }

    private static void forceRefresh(NanocachedClient client) throws Exception {
        Method refresh = NanocachedClient.class.getDeclaredMethod("maybeRefresh", boolean.class);
        refresh.setAccessible(true);
        try {
            refresh.invoke(client, true);
        } catch (InvocationTargetException error) {
            throw new AssertionError(error.getCause());
        }
    }
}
