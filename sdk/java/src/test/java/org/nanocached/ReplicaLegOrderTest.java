package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;

@Timeout(60)
class ReplicaLegOrderTest {
    private static final int CALLERS = 8;
    private static final int KEYS_PER_CALLER = 1500;
    private static final byte[] DEFAULT = bytes("");
    private static final byte[] KEY = bytes("k");
    private static final byte[] OTHER = bytes("other");

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    interface Write {
        void to(NanocachedClient client, String key);
    }

    record Pair(String name, Write earlier, Write later, String expected) {
        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<Pair> pairs() {
        Write set = (client, key) -> client.set(key, "1");
        return Stream.of(
                new Pair("set, set", set, (client, key) -> client.set(key, "2"), "2"),
                new Pair("set, delete", set, (client, key) -> client.delete(key), null),
                new Pair(
                        "delete, set", (client, key) -> client.delete(key), (client, key) -> client.set(key, "2"), "2"),
                new Pair("set, expiring touch", set, (client, key) -> client.touch(key, 0), null),
                new Pair("set, incr", set, (client, key) -> client.incr(key, 1), "2"),
                new Pair("set, replaceIfPresent", set, (client, key) -> client.replaceIfPresent(key, "2"), "2"),
                new Pair("set, setMany", set, (client, key) -> client.setMany(Map.of(key, "2")), "2"),
                new Pair(
                        "setMany, set",
                        (client, key) -> client.setMany(Map.of(key, "1")),
                        (client, key) -> client.set(key, "2"),
                        "2"));
    }

    @ParameterizedTest
    @MethodSource("pairs")
    void bothOwnersEndWithTheLaterOfTwoWrites(Pair pair) throws Exception {
        try (MockNode one = new MockNode();
                MockNode two = new MockNode();
                MockDiscovery discovery = new MockDiscovery(
                        List.of(new DiscoveredNode("n1", one.address()), new DiscoveredNode("n2", two.address())), 2)) {
            NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                    .addresses(List.of(new NanocachedClient.Address("127.0.0.1", discovery.port())))
                    .fireAndForgetReplicas(true));
            ExecutorService callers = Executors.newFixedThreadPool(CALLERS);
            try {
                List<CompletableFuture<Void>> running = new ArrayList<>();
                for (int caller = 0; caller < CALLERS; caller++) {
                    String prefix = "k" + caller + "-";
                    running.add(CompletableFuture.runAsync(
                            () -> {
                                for (int i = 0; i < KEYS_PER_CALLER; i++) {
                                    pair.earlier.to(client, prefix + i);
                                    pair.later.to(client, prefix + i);
                                }
                            },
                            callers));
                }
                for (CompletableFuture<Void> caller : running) caller.join();
                assertEquals(0, client.stats().replicaWriteFailures());
            } finally {
                callers.shutdown();
                client.close();
            }
            int wrong = 0;
            for (int caller = 0; caller < CALLERS; caller++) {
                for (int i = 0; i < KEYS_PER_CALLER; i++) {
                    for (MockNode node : List.of(one, two)) {
                        byte[] stored = node.store.get("k" + caller + "-" + i);
                        String value = stored == null ? null : new String(stored, StandardCharsets.UTF_8);
                        if (!java.util.Objects.equals(pair.expected, value)) wrong++;
                    }
                }
            }
            assertEquals(0, wrong, "copies that do not hold the later write");
        }
    }

    record Later(String name, boolean beganFirst, boolean writes, String node, byte[] key, boolean overtakes) {
        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<Later> laterCalls() {
        return Stream.of(
                new Later("a later write sent to the same node", false, true, "a", KEY, true),
                new Later("a later write sent to another node", false, true, "b", KEY, false),
                new Later("a later write of another key", false, true, "a", OTHER, false),
                new Later("a later touch that keeps the key", false, false, "a", KEY, false),
                new Later("a write that began before the first was answered", true, true, "a", KEY, false));
    }

    @ParameterizedTest
    @MethodSource("laterCalls")
    void aLegIsLeftOutOnlyBehindALaterWriteOfItsKeyToItsNode(Later round) {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call earlier = order.begin(DEFAULT, true, KEY);
        WriteOrder.Call later;
        if (round.beganFirst) {
            later = order.begin(DEFAULT, round.writes, round.key);
            earlier.settle(true);
        } else {
            earlier.settle(true);
            later = order.begin(DEFAULT, round.writes, round.key);
        }
        BooleanSupplier leg = earlier.legTo("a");
        later.legTo(round.node).getAsBoolean();
        assertEquals(!round.overtakes, leg.getAsBoolean());
        later.close();
        earlier.close();
        assertEquals(0, order.trackedKeys());
    }

    @Test
    void aLegWhoseLaterWriteHasNotBeenSentYetIsSent() {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call earlier = order.begin(DEFAULT, true, KEY);
        earlier.settle(true);
        WriteOrder.Call later = order.begin(DEFAULT, true, KEY);
        assertEquals(true, earlier.legTo("a").getAsBoolean());
        assertEquals(true, later.legTo("a").getAsBoolean());
        assertEquals(false, earlier.legTo("a").getAsBoolean());
    }

    @Test
    void aClearOvertakesTheLegsOfItsNamespace() {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call earlier = order.begin(DEFAULT, true, KEY);
        WriteOrder.Call elsewhere = order.begin(bytes("ns"), true, KEY);
        earlier.settle(true);
        elsewhere.settle(true);
        order.beginClear(DEFAULT).legTo("a").getAsBoolean();
        assertEquals(false, earlier.legTo("a").getAsBoolean());
        assertEquals(true, elsewhere.legTo("a").getAsBoolean());
    }

    @Test
    void aBatchLegLeavesOutOnlyTheOvertakenKeys() {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call batch = order.begin(DEFAULT, true, KEY, OTHER);
        batch.settle(true);
        WriteOrder.Admission leg = batch.batchLegTo("a");
        order.begin(DEFAULT, true, KEY).legTo("a").getAsBoolean();
        assertEquals(false, leg.check(new byte[][] {KEY, OTHER}).getAsBoolean());
        assertEquals(true, leg.overtaken(KEY));
        assertEquals(false, leg.overtaken(OTHER));
        assertEquals(true, leg.check(new byte[][] {OTHER}).getAsBoolean());
    }

    @Test
    void withoutFireAndForgetNothingIsOrdered() {
        assertNull(WriteOrder.untracked().legTo("a"));
        assertNull(WriteOrder.untracked().batchLegTo("a").check(new byte[][] {KEY}));
    }

    record LaterOperation(String name, Write write, boolean sent) {
        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<LaterOperation> laterOperations() {
        return Stream.of(
                new LaterOperation("incr", (client, key) -> client.incr(key, 1), false),
                new LaterOperation("replaceIfPresent", (client, key) -> client.replaceIfPresent(key, "2"), false),
                new LaterOperation(
                        "deleteIfMatches",
                        (client, key) -> client.deleteIfMatches(
                                key, client.getWithToken(key).orElseThrow().token()),
                        false),
                new LaterOperation("getAndTouch", (client, key) -> client.getAndTouch(key, 0), false),
                new LaterOperation("getManyAndTouch", (client, key) -> client.getManyAndTouch(List.of(key), 0), false),
                new LaterOperation("touchMany", (client, key) -> client.touchMany(List.of(key), 0), false),
                new LaterOperation("a refused putIfAbsent", (client, key) -> client.putIfAbsent(key, "2"), true));
    }

    @ParameterizedTest
    @MethodSource("laterOperations")
    void anOlderLegIsLeftOutOnceALaterCallHasWrittenOnItsNode(LaterOperation later) throws Exception {
        try (MockNode one = new MockNode();
                MockNode two = new MockNode();
                MockDiscovery discovery = new MockDiscovery(
                        List.of(new DiscoveredNode("n1", one.address()), new DiscoveredNode("n2", two.address())), 2)) {
            NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                    .addresses(List.of(new NanocachedClient.Address("127.0.0.1", discovery.port())))
                    .fireAndForgetReplicas(true));
            WriteOrder.Call earlier;
            try {
                client.set("k", "1");
                java.lang.reflect.Field writes = NanocachedClient.class.getDeclaredField("writes");
                writes.setAccessible(true);
                earlier = ((WriteOrder) writes.get(client)).begin(DEFAULT, true, KEY);
                earlier.settle(true);
                later.write.to(client, "k");
            } finally {
                client.close();
            }
            for (String node : List.of("n1", "n2")) {
                assertEquals(later.sent, earlier.legTo(node).getAsBoolean(), node);
            }
        }
    }

    @Test
    void aFollowUpOvertakesOlderLegsToItsNode() {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call earlier = order.begin(DEFAULT, true, KEY);
        earlier.settle(true);
        WriteOrder.Call later = order.begin(DEFAULT, true, KEY);
        later.settle(true);
        assertEquals(true, later.admits("a", List.of(KEY)).getAsBoolean());
        assertEquals(false, earlier.legTo("a").getAsBoolean());
        assertEquals(true, earlier.legTo("b").getAsBoolean());
    }
}
