package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;

@Timeout(30)
class RefusingPrimaryReadTest {
    private static final List<String> NAMES =
            List.of("5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47");
    private static final String KEY = "k";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aGetReadsTheReplicaWhenThePrimaryStillRefusesAfterTheRefresh(boolean hedged) throws Exception {
        try (Scene scene = new Scene(hedged)) {
            refuse(scene.primary, 2);
            int fetches = scene.discovery.connectionCount.get();

            assertEquals(Optional.of("v"), scene.client.get(KEY));

            assertEquals(1, scene.discovery.connectionCount.get() - fetches);
            assertEquals(2, scene.primary.getCount.get());
            assertEquals(1, scene.replica.getCount.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aGetFailsAsWrongNodeWhenEveryOwnerRefuses(boolean hedged) throws Exception {
        try (Scene scene = new Scene(hedged)) {
            refuse(scene.primary, 2);
            refuse(scene.replica, 1);

            assertThrows(NanocachedException.WrongNode.class, () -> scene.client.get(KEY));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aGetFailsAsWrongNodeWhenTheReplicaIsUnreachable(boolean hedged) throws Exception {
        try (Scene scene = new Scene(hedged)) {
            refuse(scene.primary, 2);
            scene.replica.close();

            assertThrows(NanocachedException.WrongNode.class, () -> scene.client.get(KEY));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aReadEndedByCloseFailsAsClosedAfterThePrimaryRefused(boolean batched) throws Exception {
        try (Scene scene = new Scene(false)) {
            refuse(scene.primary, 2);
            scene.replica.goSilentAfterHandshake();
            CompletableFuture<Object> read = CompletableFuture.supplyAsync(
                    () -> batched ? scene.client.getMany(List.of(KEY)) : scene.client.get(KEY));
            while (scene.replica.getCount.get() + scene.replica.multiGetCount.get() == 0) Thread.sleep(1);

            scene.client.close();

            ExecutionException failure = assertThrows(ExecutionException.class, read::get);
            assertInstanceOf(NanocachedException.AlreadyClosed.class, failure.getCause());
        }
    }

    @Test
    void getManyReadsTheReplicaWhenThePrimaryStillRefusesAfterTheRefresh() throws Exception {
        try (Scene scene = new Scene(false)) {
            String other = IntStream.range(0, 99)
                    .mapToObj(Integer::toString)
                    .filter(key -> !ownersOf(key).equals(ownersOf(KEY)))
                    .findFirst()
                    .orElseThrow();
            scene.client.set(other, "o");
            refuse(scene.primary, 2);

            assertEquals(Map.of(KEY, "v", other, "o"), scene.client.getMany(List.of(KEY, other)));
        }
    }

    @Test
    void getManyFailsAsWrongNodeWhenEveryOwnerRefuses() throws Exception {
        try (Scene scene = new Scene(false)) {
            refuse(scene.primary, 2);
            refuse(scene.replica, 1);

            assertGetManyIsRefused(scene.client);
        }
    }

    @Test
    void getManyFailsAsWrongNodeWhenTheReplicaIsUnreachable() throws Exception {
        try (Scene scene = new Scene(false)) {
            refuse(scene.primary, 2);
            scene.replica.close();

            assertGetManyIsRefused(scene.client);
        }
    }

    private static void assertGetManyIsRefused(NanocachedClient client) {
        NanocachedException.PartialWrongNodeStrings refusal =
                assertThrows(NanocachedException.PartialWrongNodeStrings.class, () -> client.getMany(List.of(KEY)));
        assertEquals(Map.of(), refusal.partialValues);
    }

    private static void refuse(MockNode node, int times) {
        for (int i = 0; i < times; i++) node.answerWrongNodeOnce();
    }

    private static List<String> ownersOf(String key) {
        return new HashRing(NAMES).owners(key.getBytes(StandardCharsets.UTF_8), 2);
    }

    private static final class Scene implements AutoCloseable {
        final Map<String, MockNode> nodes = new HashMap<>();
        final MockDiscovery discovery;
        final NanocachedClient client;
        final MockNode primary;
        final MockNode replica;

        Scene(boolean hedged) throws Exception {
            for (String name : NAMES) nodes.put(name, new MockNode());
            discovery = new MockDiscovery(
                    NAMES.stream()
                            .map(name ->
                                    new DiscoveredNode(name, nodes.get(name).address()))
                            .toList(),
                    2);
            NanocachedClient.Options options = NanocachedClient.builder()
                    .addresses(List.of(new NanocachedClient.Address("127.0.0.1", discovery.port())));
            if (hedged) options.readHedgeAfter(Duration.ofSeconds(10));
            client = NanocachedClient.connect(options);
            primary = nodes.get(ownersOf(KEY).get(0));
            replica = nodes.get(ownersOf(KEY).get(1));
            client.set(KEY, "v");
            Thread.sleep(300);
        }

        @Override
        public void close() throws Exception {
            client.close();
            discovery.close();
            for (MockNode node : nodes.values()) node.close();
        }
    }
}
