package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;
import org.nanocached.NanocachedClient.Address;

@Timeout(30)
class OwnerTrackingTest {
    private static final String KEPT = "a-primary-that-stays";
    private static final String REFUSING = "a-replica-that-refuses";
    private static final String ADDED = "a-node-that-joins";

    private final List<AutoCloseable> closeables = new ArrayList<>();
    private MockDiscovery discovery;
    private NanocachedClient client;

    @AfterEach
    void stop() throws Exception {
        for (int i = closeables.size() - 1; i >= 0; i--) closeables.get(i).close();
    }

    private static void waitFor(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("timed out waiting for " + what);
            Thread.sleep(5);
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String valueOn(MockNode node, String key) {
        byte[] value = node.store.get(key);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private MockNode startNode() throws Exception {
        MockNode node = new MockNode();
        closeables.add(node);
        return node;
    }

    private void connect(List<DiscoveredNode> nodes, NanocachedClient.Options options) throws Exception {
        discovery = new MockDiscovery(nodes, 2);
        closeables.add(discovery);
        client = NanocachedClient.connect(options.addresses(List.of(new Address("127.0.0.1", discovery.port()))));
        closeables.add(client);
        Thread.sleep(250);
    }

    private void refresh() throws Exception {
        Method refresh = NanocachedClient.class.getDeclaredMethod("maybeRefresh", boolean.class);
        refresh.setAccessible(true);
        refresh.invoke(client, true);
    }

    private String primaryOf(String key) {
        try {
            Method ownerNames = NanocachedClient.class.getDeclaredMethod("ownerNames", byte[].class, byte[].class);
            ownerNames.setAccessible(true);
            return (String) ((List<?>) ownerNames.invoke(client, new byte[0], bytes(key))).get(0);
        } catch (ReflectiveOperationException error) {
            throw new AssertionError(error);
        }
    }

    private int trackedKeys() {
        return ((WriteOrder) field("writes")).trackedKeys();
    }

    private static <T> CompletableFuture<T> inBackground(java.util.concurrent.Callable<T> call) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return call.call();
            } catch (Exception error) {
                throw new CompletionException(error);
            }
        });
    }

    private static void assertConnectionLost(CompletableFuture<?> call) {
        ExecutionException error = assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
        assertInstanceOf(NanocachedException.ConnectionLost.class, error.getCause());
    }

    private final class Joining {
        final MockNode kept = startNode();
        final MockNode refusing = startNode();
        final MockNode added = startNode();
        final List<String> keys = new ArrayList<>();

        Joining(NanocachedClient.Options options) throws Exception {
            connect(
                    List.of(new DiscoveredNode(KEPT, kept.address()), new DiscoveredNode(REFUSING, refusing.address())),
                    options);
            HashRing before = new HashRing(List.of(KEPT, REFUSING));
            HashRing after = new HashRing(List.of(KEPT, ADDED));
            for (int i = 0; keys.size() < 3; i++) {
                String key = "k" + i;
                if (before.owners(bytes(key), 2).get(0).equals(KEPT)
                        && after.owners(bytes(key), 2).get(0).equals(ADDED)) keys.add(key);
            }
            discovery.nodes =
                    List.of(new DiscoveredNode(KEPT, kept.address()), new DiscoveredNode(ADDED, added.address()));
        }

        void refuseWhileARefreshRuns(Runnable writes) throws Exception {
            discovery.laterListDelayMillis = 200;
            refusing.answerWrongNodeOnce();
            int fetches = discovery.connectionCount.get();
            client.set(keys.get(2), "opens the refresh");
            waitFor(() -> discovery.connectionCount.get() == fetches + 1, "the first refresh to start");
            for (int i = 0; i < 100; i++) refusing.answerWrongNodeOnce();
            writes.run();
            waitFor(() -> primaryOf(keys.get(0)).equals(ADDED), "the first refresh to install the new list");
        }
    }

    record Round(String name, String stored, Write earlier, Write later, String want) {
        @Override
        public String toString() {
            return name;
        }
    }

    private interface Write {
        void apply(NanocachedClient client, String key);
    }

    static Stream<Round> rounds() {
        Write setOld = (client, key) -> client.set(key, "old");
        Write setNew = (client, key) -> client.set(key, "new");
        Write delete = NanocachedClient::delete;
        Write expire = (client, key) -> client.touch(key, 0);
        return Stream.of(
                new Round("set then set", null, setOld, setNew, "new"),
                new Round("set then delete", null, setOld, delete, null),
                new Round("set then expiring touch", null, setOld, expire, null),
                new Round(
                        "set then expiring getAndTouch",
                        null,
                        setOld,
                        (client, key) -> client.getAndTouch(key, 0),
                        null),
                new Round(
                        "set then clear",
                        null,
                        setOld,
                        (client, key) -> client.namespace("").clear(),
                        null),
                new Round("set then clearAll", null, setOld, (client, key) -> client.clearAll(), null),
                new Round("delete then set", "old", delete, setNew, "new"),
                new Round("expiring touch then set", "old", expire, setNew, "new"),
                new Round("incr then incr", "5", NanocachedClient::incr, (client, key) -> client.incr(key, 5), "10"),
                new Round(
                        "putIfAbsent then deleteIfMatches",
                        null,
                        (client, key) -> client.putIfAbsent(key, "old"),
                        (client, key) -> {
                            client.set(key, "new");
                            String token =
                                    client.getWithToken(key).orElseThrow().token();
                            assertTrue(client.deleteIfMatches(key, token));
                        },
                        null),
                new Round("setMany then set", null, (client, key) -> client.setMany(Map.of(key, "old")), setNew, "new"),
                new Round("set then setMany", null, setOld, (client, key) -> client.setMany(Map.of(key, "new")), "new"),
                new Round(
                        "expiring touchMany then set",
                        "old",
                        (client, key) -> client.touchMany(List.of(key), 0),
                        setNew,
                        "new"));
    }

    @ParameterizedTest
    @MethodSource("rounds")
    void aDetachedFollowUpLeavesOutAKeyALaterCallHasWritten(Round round) throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        String untouched = join.keys.get(1);
        if (round.stored != null) {
            for (MockNode node : List.of(join.kept, join.refusing, join.added)) {
                node.store.put(key, bytes(round.stored));
            }
        }
        int fetches = discovery.connectionCount.get();
        join.refuseWhileARefreshRuns(() -> {
            round.earlier.apply(client, key);
            client.set(untouched, "kept");
        });
        round.later.apply(client, key);
        waitFor(() -> discovery.connectionCount.get() == fetches + 2, "the follow-ups' own refresh");
        if (!round.name.contains("clear")) {
            waitFor(() -> join.added.store.containsKey(untouched), "the follow-up of the key written once");
        }
        Thread.sleep(400);
        assertEquals(round.want, valueOn(join.added, key));
        waitFor(() -> trackedKeys() == 0, "the tracked keys to be released");
    }

    @Test
    void aDetachedFollowUpOfABatchLeavesOutOnlyTheKeysWrittenSince() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String rewritten = join.keys.get(0);
        String untouched = join.keys.get(1);
        join.refuseWhileARefreshRuns(() -> client.setMany(Map.of(rewritten, "old", untouched, "kept")));
        client.set(rewritten, "new");
        waitFor(() -> join.added.store.containsKey(untouched), "the follow-up of the key written once");
        assertEquals("new", valueOn(join.added, rewritten));
    }

    @Test
    void aLaterTouchThatKeepsTheKeyDoesNotStopTheFollowUp() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        join.refuseWhileARefreshRuns(() -> client.set(key, "v"));
        client.touch(key, 60);
        waitFor(() -> join.added.store.containsKey(key), "the follow-up");
    }

    static Stream<Arguments> callsThatWriteNothing() {
        Write delete = NanocachedClient::delete;
        Write setNew = (client, key) -> client.set(key, "new");
        BiPredicate<NanocachedClient, String> incr =
                (client, key) -> client.incr(key).isPresent();
        BiPredicate<NanocachedClient, String> putIfAbsent = (client, key) -> client.putIfAbsent(key, "other");
        BiPredicate<NanocachedClient, String> deleteIfMatches =
                (client, key) -> client.deleteIfMatches(key, "0".repeat(32));
        return Stream.of(
                Arguments.of(Named.of("increment of a missing key", delete), incr, null),
                Arguments.of(Named.of("putIfAbsent of a present key", setNew), putIfAbsent, "new"),
                Arguments.of(Named.of("deleteIfMatches that does not match", setNew), deleteIfMatches, "new"));
    }

    @ParameterizedTest
    @MethodSource("callsThatWriteNothing")
    void aLaterCallThatWroteNothingDoesNotStopTheFollowUp(
            Write earlier, BiPredicate<NanocachedClient, String> later, String want) throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        for (MockNode node : List.of(join.kept, join.refusing, join.added)) node.store.put(key, bytes("old"));
        join.refuseWhileARefreshRuns(() -> {
            earlier.apply(client, key);
            assertFalse(later.test(client, key));
        });
        waitFor(() -> Objects.equals(want, valueOn(join.added, key)), "the earlier write to reach the added owner");
        waitFor(() -> trackedKeys() == 0, "the tracked keys to be released");
    }

    private Object field(String name) {
        try {
            Field field = NanocachedClient.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(client);
        } catch (ReflectiveOperationException error) {
            throw new AssertionError(error);
        }
    }

    private WriteOrder.Call beginLater(String key) {
        return ((WriteOrder) field("writes")).begin(bytes(""), true, bytes(key));
    }

    @Test
    void aFollowUpThatWaitsForALaterCallGivesItsBackgroundSlotBack() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        Semaphore running = (Semaphore) field("backgroundReplicaWritePermits");
        int cap = running.availablePermits();
        join.refuseWhileARefreshRuns(() -> client.set(key, "v"));
        try (WriteOrder.Call later = beginLater(key)) {
            waitFor(() -> join.added.store.containsKey(join.keys.get(2)), "the other follow-up");
            waitFor(() -> running.availablePermits() == cap, "the waiting follow-up to leave the background slots");
            Semaphore waiting = (Semaphore) field("waitingFollowUpPermits");
            assertEquals(31, waiting.availablePermits());
            ThreadPoolExecutor pool = (ThreadPoolExecutor) field("backgroundLegs");
            assertEquals(cap + 1, pool.getMaximumPoolSize());
            assertFalse(join.added.store.containsKey(key));
            later.settle(false);
            waitFor(() -> join.added.store.containsKey(key), "the follow-up to go on");
            waitFor(() -> waiting.availablePermits() == 32, "the waiting slot to be freed");
            assertEquals(cap, running.availablePermits());
            assertEquals(cap, pool.getMaximumPoolSize());
        }
        waitFor(() -> trackedKeys() == 0, "the tracked keys to be released");
    }

    @Test
    void aFollowUpThatFindsNoWaitingSlotIsDroppedAndCounted() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        Semaphore waiting = (Semaphore) field("waitingFollowUpPermits");
        assertTrue(waiting.tryAcquire(32));
        try {
            join.refuseWhileARefreshRuns(() -> client.set(key, "v"));
            try (WriteOrder.Call later = beginLater(key)) {
                waitFor(() -> client.stats().replicaWriteFailures() == 3, "the dropped follow-up to be counted");
                Semaphore running = (Semaphore) field("backgroundReplicaWritePermits");
                waitFor(() -> running.availablePermits() == 32, "the background slots to be freed");
                later.settle(false);
            }
            assertFalse(join.added.store.containsKey(key));
        } finally {
            waiting.release(32);
        }
    }

    @Test
    void anAwaitedFollowUpDoesNotWaitForALaterCall() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        Semaphore running = (Semaphore) field("backgroundReplicaWritePermits");
        int cap = running.drainPermits();
        try {
            join.refusing.delaySets(300);
            join.refusing.answerWrongNodeOnce();
            CompletableFuture<Void> earlier = inBackground(() -> {
                client.set(key, "old");
                return null;
            });
            waitFor(() -> join.kept.store.containsKey(key), "the primary to store the value");
            Thread.sleep(100);
            try (WriteOrder.Call later = beginLater(key)) {
                earlier.get(2, TimeUnit.SECONDS);
                later.settle(false);
            }
        } finally {
            running.release(cap);
        }
        assertFalse(join.added.store.containsKey(key), "sent although the later call was not answered");
        assertEquals(2, client.stats().replicaWriteFailures(), "the refusal and the dropped follow-up");
    }

    @Test
    void aWriteDoesNotWaitForAFollowUpBeingSent() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        HashRing before = new HashRing(List.of(KEPT, REFUSING));
        HashRing after = new HashRing(List.of(KEPT, ADDED));
        String key = IntStream.range(0, 1000)
                .mapToObj(i -> "k" + i)
                .filter(candidate -> before.owners(bytes(candidate), 2).get(0).equals(KEPT)
                        && after.owners(bytes(candidate), 2).get(0).equals(KEPT))
                .findFirst()
                .orElseThrow();
        join.added.delaySets(1500);
        for (int i = 0; i < 100; i++) join.refusing.answerWrongNodeOnce();
        client.set(key, "old");
        waitFor(() -> join.added.setFrames.get() == 1, "the follow-up to be sent");
        long started = System.nanoTime();
        client.set(key, "new");
        long elapsedMillis = (System.nanoTime() - started) / 1_000_000;
        assertTrue(elapsedMillis < 700, "the write waited " + elapsedMillis + "ms for the follow-up");
        waitFor(() -> "new".equals(valueOn(join.added, key)), "the newer write");
        assertEquals(2, join.added.setFrames.get());
    }

    @Test
    void closeCutsShortAFollowUpThatWaitsForALaterCall() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().fireAndForgetReplicas(true));
        String key = join.keys.get(0);
        join.refuseWhileARefreshRuns(() -> client.set(key, "old"));
        waitFor(() -> join.added.store.containsKey(join.keys.get(2)), "the opening key's follow-up");
        join.added.goSilentAfterHandshake();
        CompletableFuture<Void> later = inBackground(() -> {
            client.set(key, "new");
            return null;
        });
        waitFor(() -> join.added.setFrames.get() >= 1, "the later call to reach the added owner");
        Thread.sleep(400);
        inBackground(() -> {
                    client.close();
                    return null;
                })
                .get(5, TimeUnit.SECONDS);
        assertThrows(ExecutionException.class, () -> later.get(5, TimeUnit.SECONDS));
        assertFalse(join.added.store.containsKey(key));
    }

    @Test
    void readRepairProbesANewPrimaryThatJoinedWhileTheOldOneAnsweredAMiss() throws Exception {
        Joining join = new Joining(NanocachedClient.builder().readRepair(true));
        String key = join.keys.get(0);
        join.kept.delayGets(300);
        join.added.store.put(key, bytes("v"));
        CompletableFuture<Optional<String>> read = inBackground(() -> client.get(key));
        waitFor(() -> join.kept.getCount.get() >= 1, "the read to reach the old primary");
        refresh();
        assertEquals(Optional.of("v"), read.get(5, TimeUnit.SECONDS));
        Thread.sleep(200);
        assertFalse(join.kept.store.containsKey(key));
        assertEquals(
                0,
                join.added.setFrames.get() + join.added.casSetCount.get(),
                "a repair was written to a primary that holds the value");
    }

    private final class Dropping {
        final String key = "k";
        final List<DiscoveredNode> ranked = new ArrayList<>();
        final List<MockNode> nodes = new ArrayList<>();

        Dropping() throws Exception {
            this(NanocachedClient.builder());
        }

        Dropping(NanocachedClient.Options options) throws Exception {
            for (String name : new HashRing(List.of("n-one", "n-two", "n-three")).owners(bytes(key), 3)) {
                MockNode node = startNode();
                nodes.add(node);
                ranked.add(new DiscoveredNode(name, node.address()));
            }
            connect(ranked, options);
        }

        WriteOrder.Call answeredWrite() {
            WriteOrder.Call call = ((WriteOrder) field("writes")).begin(new byte[0], true, bytes(key));
            call.settle(true);
            return call;
        }

        void dropFirst(int count) throws Exception {
            discovery.nodes = ranked.subList(count, ranked.size());
            refresh();
        }
    }

    @Test
    void getManyAsksThePromotedOwnerWhenARefreshDropsThePrimaryMidCall() throws Exception {
        Dropping drop = new Dropping();
        drop.nodes.get(1).store.put(drop.key, bytes("v"));
        drop.nodes.get(0).goSilentAfterHandshake();
        CompletableFuture<Map<String, String>> read = inBackground(() -> client.getMany(List.of(drop.key)));
        waitFor(() -> drop.nodes.get(0).multiGetCount.get() >= 1, "the read to reach the old primary");
        drop.dropFirst(1);
        assertEquals(Map.of(drop.key, "v"), read.get(5, TimeUnit.SECONDS));
    }

    @Test
    void getManyStillAsksTheReplicaWhenThePrimaryFailsButStaysListed() throws Exception {
        Dropping drop = new Dropping();
        drop.nodes.get(1).store.put(drop.key, bytes("v"));
        drop.nodes.get(0).close();
        assertEquals(Map.of(drop.key, "v"), client.getMany(List.of(drop.key)));
        assertEquals(0, drop.nodes.get(2).multiGetCount.get());
    }

    static Stream<Round> expiringTouches() {
        return Stream.of(
                new Round("touch", null, (client, key) -> client.touch(key, 0), null, null),
                new Round("getAndTouch", null, (client, key) -> client.getAndTouch(key, 0), null, null));
    }

    @ParameterizedTest
    @MethodSource("expiringTouches")
    void anExpiringTouchReachesThePromotedOwnerWhenARefreshDropsThePrimaryMidCall(Round round) throws Exception {
        long previous = Connection.requestTimeoutMillis;
        Connection.requestTimeoutMillis = 300;
        try {
            Dropping drop = new Dropping();
            for (MockNode node : drop.nodes) node.store.put(drop.key, bytes("v"));
            drop.nodes.get(0).goSilentAfterHandshake();
            CompletableFuture<Void> call = inBackground(() -> {
                round.earlier.apply(client, drop.key);
                return null;
            });
            waitFor(() -> !drop.nodes.get(0).touchFrames.isEmpty(), "the call to reach the old primary");
            drop.dropFirst(1);
            ExecutionException error = assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
            NanocachedException.ConnectionLost lost =
                    assertInstanceOf(NanocachedException.ConnectionLost.class, error.getCause());
            assertTrue(lost.timedOut(), "the call did not end with the dropped primary's request timeout");
            assertNull(valueOn(drop.nodes.get(1), drop.key), "the new primary still holds the expired value");
            assertNull(valueOn(drop.nodes.get(2), drop.key), "the new replica still holds the expired value");
        } finally {
            Connection.requestTimeoutMillis = previous;
        }
    }

    @Test
    void aDeleteReachesTheLastOwnerWhenRefreshesDropBothPrimariesItWasSentTo() throws Exception {
        Dropping drop = new Dropping();
        for (MockNode node : drop.nodes) node.store.put(drop.key, bytes("v"));
        drop.nodes.get(0).goSilentAfterHandshake();
        drop.nodes.get(1).goSilentAfterHandshake();
        CompletableFuture<Boolean> call = inBackground(() -> client.delete(drop.key));
        waitFor(() -> drop.nodes.get(0).deleteFrames.get() >= 1, "the delete to reach the first primary");
        drop.dropFirst(1);
        waitFor(() -> drop.nodes.get(1).deleteFrames.get() >= 1, "the retry to reach the second primary");
        Thread.sleep(250);
        drop.dropFirst(2);
        assertConnectionLost(call);
        assertNull(valueOn(drop.nodes.get(2), drop.key), "the remaining owner still holds the deleted value");
    }

    @Test
    void aDeleteThatNeverReachedTheNewPrimaryDoesNotStopAnOlderLegToIt() throws Exception {
        Dropping drop = new Dropping(NanocachedClient.builder().fireAndForgetReplicas(true));
        MockNode promoted = drop.nodes.get(1);
        promoted.store.put(drop.key, bytes("held before"));
        try (WriteOrder.Call earlier = drop.answeredWrite()) {
            drop.nodes.get(0).goSilentAfterHandshake();
            CompletableFuture<Boolean> call = inBackground(() -> client.delete(drop.key));
            waitFor(() -> drop.nodes.get(0).deleteFrames.get() >= 1, "the delete to reach the old primary");
            promoted.close();
            drop.dropFirst(1);
            assertConnectionLost(call);
            assertEquals("held before", valueOn(promoted, drop.key), "the delete reached the new primary");
            assertTrue(earlier.legTo(drop.ranked.get(1).name()).getAsBoolean());
        }
    }

    static Stream<Round> primaryOnlyWrites() {
        return Stream.of(
                new Round("incr", null, (client, key) -> client.incr(key, 1), null, null),
                new Round("replaceIfPresent", null, (client, key) -> client.replaceIfPresent(key, "2"), null, null),
                new Round(
                        "deleteIfMatches",
                        null,
                        (client, key) -> client.deleteIfMatches(key, NanocachedClient.contentDigest(bytes("1"))),
                        null,
                        null));
    }

    @ParameterizedTest
    @MethodSource("primaryOnlyWrites")
    void anOlderLegIsLeftOutOnceTheReplyToALaterCallIsLost(Round round) throws Exception {
        Dropping drop = new Dropping(NanocachedClient.builder().fireAndForgetReplicas(true));
        MockNode primary = drop.nodes.get(0);
        try (WriteOrder.Call earlier = drop.answeredWrite()) {
            primary.goSilentAfterHandshake();
            CompletableFuture<Void> call = inBackground(() -> {
                round.earlier.apply(client, drop.key);
                return null;
            });
            waitFor(
                    () -> primary.incrCount.get() + primary.casSetCount.get() + primary.casDeleteCount.get() >= 1,
                    "the call to reach the primary");
            primary.dropConnections();
            assertConnectionLost(call);
            assertFalse(earlier.legTo(drop.ranked.get(0).name()).getAsBoolean());
        }
    }
}
