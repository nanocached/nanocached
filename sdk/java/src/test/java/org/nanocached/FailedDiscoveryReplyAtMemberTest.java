package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;

@Timeout(60)
class FailedDiscoveryReplyAtMemberTest {
    private static final String DEPARTED = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
    private static final String REMAINING = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";
    private static final String INVALID_LIST = "N x 1\n";
    private static final String KEY = keyWithPrimary(DEPARTED);

    private static final Map<String, Consumer<NanocachedClient>> WRITES = Map.of(
            "set", client -> client.set(KEY, "v"),
            "delete", client -> client.delete(KEY),
            "incr", client -> client.incr(KEY),
            "touch", client -> client.touch(KEY, 60),
            "putIfAbsent", client -> client.putIfAbsent(KEY, "v"));

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    void aWriteToAMemberWhoseAddressNowBelongsToADiscoveryServerWithoutANodeListIsRerouted(
            boolean busy, boolean metInTheReconnectCooldown) throws Exception {
        for (Map.Entry<String, Consumer<NanocachedClient>> write : WRITES.entrySet()) {
            try (Scene scene = new Scene(busy, metInTheReconnectCooldown)) {
                scene.discovery.nodes = List.of(new DiscoveredNode(REMAINING, scene.remaining.address()));
                int refreshes = scene.discovery.connectionCount.get();

                write.getValue().accept(scene.client);

                assertEquals(1, scene.discovery.connectionCount.get() - refreshes, write.getKey());
            }
        }
    }

    @Test
    void connectReportsBusyWhenTheOnlyListedNodeIsABusyDiscoveryServer() throws Exception {
        try (MockDiscovery reused = discoveryWithoutANodeList(true);
                MockDiscovery discovery =
                        new MockDiscovery(List.of(new DiscoveredNode(DEPARTED, addressOf(reused))), 1)) {
            assertThrows(NanocachedException.DiscoveryBusy.class, () -> connect(discovery, true));
        }
    }

    @Test
    void connectReportsTheInvalidListWhenTheOnlyListedNodeIsADiscoveryServerThatSentOne() throws Exception {
        try (MockDiscovery reused = discoveryWithoutANodeList(false);
                MockDiscovery discovery =
                        new MockDiscovery(List.of(new DiscoveredNode(DEPARTED, addressOf(reused))), 1)) {
            NanocachedException error = assertThrows(NanocachedException.class, () -> connect(discovery, true));

            assertEquals(NanocachedException.class, error.getClass());
            assertTrue(error.getMessage().contains("invalid node count in discovery response"), error.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aProxyModeConnectReportsTheDiscoveryServersOwnErrorWhenTheOnlyRegisteredProxyIsOneWithoutANodeList(
            boolean busy) throws Exception {
        try (MockDiscovery reused = discoveryWithoutANodeList(busy);
                MockDiscovery discovery = new MockDiscovery(List.of(), 1)) {
            discovery.proxies = List.of(new DiscoveredNode("proxy", addressOf(reused)));
            NanocachedClient.Options options = NanocachedClient.builder()
                    .addresses(List.of(new NanocachedClient.Address("127.0.0.1", discovery.port())))
                    .viaProxy(true);

            NanocachedException error =
                    assertThrows(NanocachedException.class, () -> NanocachedClient.connect(options));

            assertEquals(busy ? NanocachedException.DiscoveryBusy.class : NanocachedException.class, error.getClass());
        }
    }

    private static String keyWithPrimary(String name) {
        HashRing ring = new HashRing(List.of(DEPARTED, REMAINING));
        for (int i = 0; ; i++) {
            String key = "key-" + i;
            if (ring.owners(key.getBytes(StandardCharsets.UTF_8), 2).get(0).equals(name)) return key;
        }
    }

    private static MockDiscovery discoveryWithoutANodeList(boolean busy) throws Exception {
        MockDiscovery discovery = new MockDiscovery(List.of(), 2);
        discovery.warmingUp = busy;
        if (!busy) discovery.rawListResponse = INVALID_LIST;
        return discovery;
    }

    private static String addressOf(MockDiscovery discovery) {
        return "127.0.0.1:" + discovery.port();
    }

    private static NanocachedClient connect(MockDiscovery discovery, boolean withReconnectCooldown) {
        NanocachedClient.Options options = NanocachedClient.builder()
                .addresses(List.of(new NanocachedClient.Address("127.0.0.1", discovery.port())));
        if (!withReconnectCooldown) options.disableReconnectCooldown();
        return NanocachedClient.connect(options);
    }

    private static final class Scene implements AutoCloseable {
        final MockNode remaining = new MockNode();
        final MockDiscovery reused;
        final MockDiscovery discovery;
        final NanocachedClient client;

        Scene(boolean busy, boolean withReconnectCooldown) throws Exception {
            reused = discoveryWithoutANodeList(busy);
            discovery = new MockDiscovery(
                    List.of(
                            new DiscoveredNode(DEPARTED, addressOf(reused)),
                            new DiscoveredNode(REMAINING, remaining.address())),
                    2);
            client = connect(discovery, withReconnectCooldown);
        }

        @Override
        public void close() throws Exception {
            client.close();
            discovery.close();
            reused.close();
            remaining.close();
        }
    }
}
