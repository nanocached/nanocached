package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;
import org.nanocached.NanocachedClient.Address;

/**
 * Issue #2308: a replica leg that answers {@code W} refreshes the node list once and sends the
 * write to the owners the refreshed list adds. Issue #2332: so does one that fails with a
 * connection error because a refresh dropped its member (and closed that member's connection).
 */
@Timeout(30)
class ReplicaWFollowUpTest {
    private static final List<String> NAMES =
            List.of("5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47");
    private static final String ADDED = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20";

    private MockNode primary;
    private MockNode replica;
    private MockDiscovery discovery;
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @BeforeEach
    void start() throws Exception {
        primary = new MockNode();
        replica = new MockNode();
        discovery = new MockDiscovery(
                List.of(
                        new DiscoveredNode(NAMES.get(0), primary.address()),
                        new DiscoveredNode(NAMES.get(1), replica.address())),
                2);
    }

    @AfterEach
    void stop() throws Exception {
        for (int i = closeables.size() - 1; i >= 0; i--) closeables.get(i).close();
        closeables.clear();
        discovery.close();
        primary.close();
        replica.close();
    }

    private static void waitFor(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("timed out waiting for " + what);
            Thread.sleep(5);
        }
    }

    /** Keys whose primary is NAMES[0] under the two-node list, so NAMES[1] is a replica of each. */
    private static List<String> keysWithPrimaryZero(int count) {
        HashRing ring = new HashRing(NAMES);
        List<String> keys = new ArrayList<>();
        for (int i = 0; keys.size() < count; i++) {
            String key = "k" + i;
            if (ring.owners(key.getBytes(StandardCharsets.UTF_8), 2).get(0).equals(NAMES.get(0))) keys.add(key);
        }
        return keys;
    }

    private static Map<String, String> valuesFor(List<String> keys) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String key : keys) values.put(key, "v");
        return values;
    }

    private static boolean holds(MockNode node, String key) {
        return node.store.containsKey(key);
    }

    private static String valueOn(MockNode node, String key) {
        byte[] value = node.store.get(key);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private NanocachedClient connect(boolean fireAndForgetReplicas) throws InterruptedException {
        NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                .addresses(List.of(new Address("127.0.0.1", discovery.port())))
                .fireAndForgetReplicas(fireAndForgetReplicas));
        closeables.add(client);
        // Past the minimum interval between forced refreshes, so the
        // follow-up's refresh is not folded into the bootstrap fetch.
        Thread.sleep(250);
        return client;
    }

    private MockNode startNode() throws Exception {
        MockNode node = new MockNode();
        closeables.add(node);
        return node;
    }

    /** Lists a new node in place of the replica; the client keeps the two-node list until it refreshes. */
    private MockNode swapInAdded() throws Exception {
        MockNode added = startNode();
        discovery.nodes = List.of(
                new DiscoveredNode(NAMES.get(0), primary.address()), new DiscoveredNode(ADDED, added.address()));
        return added;
    }

    /** Lists two new nodes in place of both, so both owners of every key change. */
    private List<MockNode> swapInTwoNew() throws Exception {
        MockNode first = startNode();
        MockNode second = startNode();
        discovery.nodes = List.of(
                new DiscoveredNode("new-one", first.address()), new DiscoveredNode("new-two", second.address()));
        return List.of(first, second);
    }

    private static void refuseFrames(MockNode node, int frames) {
        for (int i = 0; i < frames; i++) node.answerWrongNodeOnce();
    }

    @Test
    void aRefusedSetReachesTheAddedOwnerBeforeTheCallReturns() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        client.set(key, "v");
        assertEquals("v", valueOn(added, key));
        assertTrue(holds(primary, key));
        assertFalse(holds(replica, key));
        assertEquals(1, client.stats().replicaWriteFailures());
    }

    @Test
    void sendsNothingMoreWhenTheRefreshedListIsUnchangedForOneNodeListFetch() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        replica.answerWrongNodeOnce();
        int fetches = discovery.connectionCount.get();

        client.set(key, "v");
        assertEquals(fetches + 1, discovery.connectionCount.get());
        assertEquals(1, replica.setFrames.get());
        assertEquals(1, primary.setFrames.get());
        assertEquals(1, client.stats().replicaWriteFailures());
    }

    @Test
    void anIncrementsReplicatedResultReachesTheAddedOwner() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        client.set(key, "41");
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        assertEquals(OptionalLong.of(42), client.incr(key));
        assertEquals("42", valueOn(added, key));
    }

    @Test
    void aDeleteReachesTheAddedOwner() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        client.set(key, "v");
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();
        added.store.put(key, "stale".getBytes(StandardCharsets.UTF_8));

        assertTrue(client.delete(key));
        assertFalse(holds(added, key), "the added owner kept the deleted key");
    }

    @Test
    void aConditionalWritesResultReachesTheAddedOwner() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        assertTrue(client.putIfAbsent(key, "v"));
        assertEquals("v", valueOn(added, key));
    }

    @Test
    void aRefusedBatchedSetReachesTheAddedOwnerInBatchedFrames() throws Exception {
        List<String> keys = keysWithPrimaryZero(3000);
        NanocachedClient client = connect(false);
        refuseFrames(replica, 1000);
        MockNode added = swapInAdded();

        client.setMany(valuesFor(keys));
        for (String key : keys) assertTrue(holds(added, key), key + " missing on the added owner");
        assertTrue(
                added.multiSetCount.get() <= replica.multiSetCount.get(),
                added.multiSetCount.get() + " o frames for the added owner, the batch's own chunking took "
                        + replica.multiSetCount.get());
        assertEquals(0, added.setFrames.get());
    }

    @Test
    void aRefusedBatchedTouchReachesTheAddedOwner() throws Exception {
        List<String> keys = keysWithPrimaryZero(20);
        NanocachedClient client = connect(false);
        client.setMany(valuesFor(keys));
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        client.touchMany(keys, 30);
        assertEquals(1, added.multiTouchFrames.size());
        MockNode.MultiTouchFrame frame = added.multiTouchFrames.get(0);
        assertEquals(
                keys.stream().sorted().toList(), frame.keys().stream().sorted().toList());
        assertEquals(30L, frame.ttl());
    }

    @Test
    void aRefusedExpiringBatchedTouchExpiresTheKeysOnTheAddedOwner() throws Exception {
        List<String> keys = keysWithPrimaryZero(20);
        NanocachedClient client = connect(false);
        client.setMany(valuesFor(keys));
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        client.touchMany(keys, 0);
        assertEquals(1, added.multiTouchFrames.size());
        MockNode.MultiTouchFrame frame = added.multiTouchFrames.get(0);
        assertEquals(
                keys.stream().sorted().toList(), frame.keys().stream().sorted().toList());
        assertEquals(0L, frame.ttl());
    }

    @Test
    void aRefusedFireAndForgetLegFollowsUpInTheBackground() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(true);
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        client.set(key, "v");
        waitFor(() -> holds(added, key), "the detached leg's follow-up");
    }

    @Test
    void aRefusedFireAndForgetBatchedSetFollowsUpInTheBackground() throws Exception {
        List<String> keys = keysWithPrimaryZero(500);
        NanocachedClient client = connect(true);
        refuseFrames(replica, 100);
        MockNode added = swapInAdded();

        client.setMany(valuesFor(keys));
        waitFor(() -> keys.stream().allMatch(key -> holds(added, key)), "the detached legs' follow-ups");
    }

    @Test
    void aFireAndForgetFollowUpRoutesByItsOwnCopyOfAKeyTheCallerReuses() throws Exception {
        // Three nodes after the swap, so a key's owners depend on its bytes:
        // the caller overwrites its key buffer once set() has returned, and
        // the detached follow-up must still route the key it sent.
        MockNode other = startNode();
        HashRing newRing = new HashRing(List.of(NAMES.get(0), ADDED, "other"));
        String key = null;
        String reused = null;
        for (int i = 0; i < 1000 && (key == null || reused == null); i++) {
            String candidate = String.format("key-%04d", i);
            boolean ownedByAdded = newRing.owners(candidate.getBytes(StandardCharsets.UTF_8), 2)
                    .contains(ADDED);
            if (ownedByAdded && key == null) key = candidate;
            if (!ownedByAdded && reused == null) reused = candidate;
        }
        int savedCap = NanocachedClient.maxInFlightBackgroundReplicaWrites;
        NanocachedClient.maxInFlightBackgroundReplicaWrites = 1;
        try {
            NanocachedClient client = connect(true);
            replica.answerWrongNodeOnce();
            MockNode added = startNode();
            discovery.nodes = List.of(
                    new DiscoveredNode(NAMES.get(0), primary.address()),
                    new DiscoveredNode(ADDED, added.address()),
                    new DiscoveredNode("other", other.address()));

            // The detached leg is held until the caller has reused its buffer.
            CountDownLatch release = blockBackgroundLegs(client);
            byte[] buffer = key.getBytes(StandardCharsets.UTF_8);
            try {
                client.set(buffer, "v".getBytes(StandardCharsets.UTF_8));
                System.arraycopy(reused.getBytes(StandardCharsets.UTF_8), 0, buffer, 0, buffer.length);
            } finally {
                release.countDown();
            }
            String sent = key;
            waitFor(() -> holds(added, sent), "the detached leg's follow-up");
        } finally {
            NanocachedClient.maxInFlightBackgroundReplicaWrites = savedCap;
        }
    }

    @Test
    void aSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce() throws Exception {
        // The primary's W reruns the write over the refreshed list, which
        // reaches the new owners itself: the replica's refusal must not send
        // it to them as well.
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        primary.answerWrongNodeOnce();
        replica.answerWrongNodeOnce();
        List<MockNode> newOwners = swapInTwoNew();

        client.set(key, "v");
        for (MockNode node : newOwners) {
            assertTrue(holds(node, key));
            assertEquals(1, node.setFrames.get());
        }
    }

    @Test
    void aBatchedSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce() throws Exception {
        List<String> keys = keysWithPrimaryZero(20);
        NanocachedClient client = connect(false);
        primary.answerWrongNodeOnce();
        replica.answerWrongNodeOnce();
        List<MockNode> newOwners = swapInTwoNew();

        client.setMany(valuesFor(keys));
        for (MockNode node : newOwners) {
            for (String key : keys) assertTrue(holds(node, key), key + " missing on a new owner");
            assertEquals(1, node.multiSetCount.get());
        }
    }

    @Test
    void aFireAndForgetSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce() throws Exception {
        // The detached leg waits for the primary's outcome and does not
        // follow up after a failed one.
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(true);
        primary.answerWrongNodeOnce();
        replica.answerWrongNodeOnce();
        // The replica's refusal arrives first, so a leg that did not wait
        // would claim the new owners before the retry.
        primary.delaySets(300);
        List<MockNode> newOwners = swapInTwoNew();

        client.set(key, "v");
        drainBackground(client);
        for (MockNode node : newOwners) {
            assertTrue(holds(node, key));
            assertEquals(1, node.setFrames.get());
        }
    }

    @Test
    void aFireAndForgetBatchedSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce() throws Exception {
        // The detached leg follows up only after the passes, so its claim
        // sees what the retry pass sent.
        List<String> keys = keysWithPrimaryZero(20);
        NanocachedClient client = connect(true);
        primary.answerWrongNodeOnce();
        replica.answerWrongNodeOnce();
        // The replica's refusal arrives first, so a leg that did not wait
        // would claim the new owners before the retry pass.
        primary.delayMultiSets(300);
        List<MockNode> newOwners = swapInTwoNew();

        client.setMany(valuesFor(keys));
        drainBackground(client);
        for (MockNode node : newOwners) {
            for (String key : keys) assertTrue(holds(node, key), key + " missing on a new owner");
            assertEquals(1, node.multiSetCount.get());
        }
    }

    // Issue #2332: a leg failed by the refresh that dropped its member.

    /**
     * The replica has taken the leg's frame and does not answer; discovery has replaced it. A
     * forced refresh installs the new list and closes the replica's connection, failing the leg.
     */
    private static void dropTheReplicaMidLeg(NanocachedClient client, java.util.function.BooleanSupplier arrived)
            throws Exception {
        waitFor(arrived, "the replica leg to reach the replica");
        Method refresh = NanocachedClient.class.getDeclaredMethod("maybeRefresh", boolean.class);
        refresh.setAccessible(true);
        refresh.invoke(client, true);
    }

    /** Runs {@code call} on another thread, since it blocks until the test drops the replica. */
    private static <T> CompletableFuture<T> inBackground(java.util.concurrent.Callable<T> call) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return call.call();
            } catch (Exception error) {
                throw new java.util.concurrent.CompletionException(error);
            }
        });
    }

    @Test
    void aSetWhoseReplicaIsDroppedMidLegReachesTheAddedOwner() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        replica.goSilentAfterHandshake();
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.set(key, "v");
            return null;
        });
        dropTheReplicaMidLeg(client, () -> replica.setFrames.get() >= 1);
        call.get(5, TimeUnit.SECONDS);
        assertEquals("v", valueOn(added, key));
        assertTrue(holds(primary, key));
        assertEquals(1, client.stats().replicaWriteFailures());
    }

    @Test
    void aDeleteWhoseReplicaIsDroppedMidLegReachesTheAddedOwner() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        client.set(key, "v");
        replica.goSilentAfterHandshake();
        MockNode added = swapInAdded();
        added.store.put(key, "stale".getBytes(StandardCharsets.UTF_8));

        CompletableFuture<Boolean> call = inBackground(() -> client.delete(key));
        dropTheReplicaMidLeg(client, () -> replica.deleteFrames.get() >= 1);
        assertTrue(call.get(5, TimeUnit.SECONDS));
        assertFalse(holds(added, key), "the added owner kept the deleted key");
        assertFalse(holds(primary, key));
    }

    @Test
    void aFireAndForgetLegDroppedMidLegFollowsUpInTheBackground() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(true);
        replica.goSilentAfterHandshake();
        MockNode added = swapInAdded();

        client.set(key, "v");
        dropTheReplicaMidLeg(client, () -> replica.setFrames.get() >= 1);
        waitFor(() -> holds(added, key), "the detached leg's follow-up");
    }

    @Test
    void aBatchedSetWhoseReplicaIsDroppedMidLegReachesTheAddedOwner() throws Exception {
        // More keys than one o frame takes: the chunks after the held one
        // are never sent, and their keys must reach the added owner too.
        List<String> keys = keysWithPrimaryZero(1000);
        NanocachedClient client = connect(false);
        replica.goSilentAfterHandshake();
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.setMany(valuesFor(keys));
            return null;
        });
        dropTheReplicaMidLeg(client, () -> replica.multiSetCount.get() >= 1);
        call.get(5, TimeUnit.SECONDS);
        assertEquals(1, replica.multiSetCount.get(), "the replica was sent more than the held chunk");
        for (String key : keys) assertTrue(holds(added, key), key + " missing on the added owner");
    }

    @Test
    void aBatchedTouchWhoseReplicaIsDroppedMidLegReachesTheAddedOwner() throws Exception {
        aBatchedTouchWhoseReplicaIsDroppedMidLeg(30);
    }

    @Test
    void anExpiringBatchedTouchWhoseReplicaIsDroppedMidLegReachesTheAddedOwner() throws Exception {
        aBatchedTouchWhoseReplicaIsDroppedMidLeg(0);
    }

    private void aBatchedTouchWhoseReplicaIsDroppedMidLeg(long ttl) throws Exception {
        List<String> keys = keysWithPrimaryZero(20);
        NanocachedClient client = connect(false);
        client.setMany(valuesFor(keys));
        replica.goSilentAfterHandshake();
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.touchMany(keys, ttl);
            return null;
        });
        dropTheReplicaMidLeg(client, () -> replica.multiTouchFrames.size() >= 1);
        call.get(5, TimeUnit.SECONDS);
        assertEquals(1, added.multiTouchFrames.size(), added.multiTouchFrames.toString());
        MockNode.MultiTouchFrame frame = added.multiTouchFrames.get(0);
        assertEquals(
                keys.stream().sorted().toList(), frame.keys().stream().sorted().toList());
        assertEquals(ttl, frame.ttl());
    }

    @Test
    void aLegWhoseConnectionDropsWhileItsMemberStaysListedIsNotFollowedUp() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        // Every S resets the connection: the leg and its one redial both
        // fail with a connection error, and the replica stays listed.
        replica.failSets();
        int fetches = discovery.connectionCount.get();

        client.set(key, "v");
        assertTrue(replica.setFrames.get() >= 1, "the replica leg never arrived");
        assertEquals(1, client.stats().replicaWriteFailures());
        assertEquals(fetches, discovery.connectionCount.get(), "a still-listed member was followed up");
    }

    /**
     * Shuts the client's background-leg pool down, as a concurrent close() does: a fire-and-forget
     * leg is then rejected and runs inline on the calling thread.
     */
    private static void shutDownBackgroundLegs(NanocachedClient client) throws Exception {
        Field field = NanocachedClient.class.getDeclaredField("backgroundLegs");
        field.setAccessible(true);
        ((ExecutorService) field.get(client)).shutdown();
    }

    @Test
    void aFireAndForgetLegRunInlineAfterARejectionFollowsUpWithoutWaitingOnItself() throws Exception {
        // Inline, the leg runs before the primary is sent: waiting for the
        // primary's outcome there would wait for ever.
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(true);
        shutDownBackgroundLegs(client);
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        // Preemptive: a leg that waited would block in a join no interrupt
        // ends, so only a separate thread can turn that into a failure.
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> client.set(key, "v"));
        assertEquals("v", valueOn(added, key));
    }

    @Test
    void aFireAndForgetBatchLegRunInlineAfterARejectionFollowsUpWithoutWaitingOnItself() throws Exception {
        // Inline, the leg runs inside the first pass: waiting for the passes
        // to end there would wait for ever.
        List<String> keys = keysWithPrimaryZero(20);
        NanocachedClient client = connect(true);
        shutDownBackgroundLegs(client);
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> client.setMany(valuesFor(keys)));
        for (String key : keys) assertTrue(holds(added, key), key + " missing on the added owner");
    }

    @Test
    void twoRefusingFireAndForgetReplicasSendToTheAddedOwnerOnce() throws Exception {
        List<String> names = List.of("n-one", "n-two", "n-three");
        Map<String, MockNode> nodes = new LinkedHashMap<>();
        List<DiscoveredNode> listed = new ArrayList<>();
        for (String name : names) {
            MockNode node = startNode();
            nodes.put(name, node);
            listed.add(new DiscoveredNode(name, node.address()));
        }
        MockNode added = startNode();
        MockDiscovery three = new MockDiscovery(listed, 3);
        closeables.add(three);
        NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                .addresses(List.of(new Address("127.0.0.1", three.port())))
                .fireAndForgetReplicas(true));
        closeables.add(client);
        Thread.sleep(250);
        String key = "shared-key";
        List<String> owners = new HashRing(names).owners(key.getBytes(StandardCharsets.UTF_8), 3);
        for (String owner : owners.subList(1, 3)) nodes.get(owner).answerWrongNodeOnce();
        three.nodes = List.of(
                new DiscoveredNode(owners.get(0), nodes.get(owners.get(0)).address()),
                new DiscoveredNode(owners.get(1), nodes.get(owners.get(1)).address()),
                new DiscoveredNode(ADDED, added.address()));

        client.set(key, "v");
        drainBackground(client);
        assertTrue(holds(added, key));
        assertEquals(1, added.setFrames.get());
        assertEquals(2, client.stats().replicaWriteFailures());
    }

    // Issue #2342: close() does not wait out the primary's request timeout
    // for a detached follow-up still waiting on the primary's answer (or on
    // a batch's passes).

    /** Runs {@code body} on a thread of its own, so it cannot queue behind the in-flight call. */
    private static CompletableFuture<Void> onOwnThread(Runnable body) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                body.run();
                done.complete(null);
            } catch (Throwable error) {
                done.completeExceptionally(error);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return done;
    }

    /** Starts close() on its own thread once the refused leg has had its answer. */
    private CompletableFuture<Void> startClose(NanocachedClient client) throws InterruptedException {
        Thread.sleep(50);
        closeables.remove(client);
        return onOwnThread(client::close);
    }

    private static void awaitBounded(CompletableFuture<?> future, String what) throws Exception {
        try {
            future.get(10, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException stuck) {
            throw new AssertionError(what + " did not finish within 10 s");
        } catch (java.util.concurrent.ExecutionException expected) {
            // The silent primary's request fails once close() closes its connection.
        }
    }

    @Test
    void closeDoesNotWaitForASilentPrimaryBehindARefusedDetachedLeg() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(true);
        primary.goSilentAfterHandshake();
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.set(key, "v");
            return null;
        });
        waitFor(() -> replica.setFrames.get() >= 1, "the replica leg to arrive");
        long started = System.nanoTime();
        CompletableFuture<Void> closing = startClose(client);
        try {
            closing.get(5, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException stuck) {
            throw new AssertionError("close() did not return within 5 s");
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertTrue(elapsedMillis < 2_000, "close() took " + elapsedMillis + " ms");
        awaitBounded(call, "the in-flight set");
        assertEquals(0, added.setFrames.get(), "a closing client followed up");
        assertFalse(holds(added, key));
    }

    /**
     * Times close() while {@code call} waits on a node, and returns what the call threw (null if
     * it returned): close() returns within 2 s, the call finishes, nothing redials afterwards, and
     * whatever the call threw is a NanocachedException.
     */
    private Throwable assertCloseReturnsPromptly(
            NanocachedClient client, CompletableFuture<?> call, java.util.function.BooleanSupplier arrived)
            throws Exception {
        waitFor(arrived, "the leg to arrive");
        int primaryConnections = primary.connectionCount.get();
        int replicaConnections = replica.connectionCount.get();
        long started = System.nanoTime();
        CompletableFuture<Void> closing = startClose(client);
        awaitBounded(closing, "close()");
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertTrue(elapsedMillis < 2_000, "close() took " + elapsedMillis + " ms");
        Throwable thrown = null;
        try {
            call.get(10, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException failed) {
            thrown = failed.getCause();
            assertTrue(thrown instanceof NanocachedException, "the call threw " + thrown);
        }
        Thread.sleep(200);
        assertEquals(primaryConnections, primary.connectionCount.get(), "the primary was redialed after close()");
        assertEquals(replicaConnections, replica.connectionCount.get(), "the replica was redialed after close()");
        assertEquals(0, client.stats().backgroundWriteBugs());
        return thrown;
    }

    @Test
    void closeDoesNotWaitForASilentReplicaOfASynchronousSet() throws Exception {
        String key = keysWithPrimaryZero(1).get(0);
        NanocachedClient client = connect(false);
        replica.goSilentAfterHandshake();

        CompletableFuture<Void> call = inBackground(() -> {
            client.set(key, "v");
            return null;
        });
        Throwable thrown = assertCloseReturnsPromptly(
                client, call, () -> replica.setFrames.get() >= 1 && holds(primary, key));
        assertEquals(null, thrown, "the set failed although its primary stored it");
        assertEquals(1, client.stats().replicaWriteFailures());
    }

    @Test
    void closeDoesNotWaitForASilentPrimaryOfABatchedTouch() throws Exception {
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(false);
        client.setMany(valuesFor(keys));
        primary.goSilentAfterHandshake();

        CompletableFuture<Void> call = inBackground(() -> {
            client.touchMany(keys, 30);
            return null;
        });
        Throwable thrown = assertCloseReturnsPromptly(client, call, () -> replica.multiTouchFrames.size() >= 1);
        assertTrue(thrown != null, "touchMany succeeded although its primary never answered");
    }

    @Test
    void closeDoesNotWaitForASilentPrimaryOfABatchedGet() throws Exception {
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(false);
        client.setMany(valuesFor(keys));
        primary.goSilentAfterHandshake();
        int before = primary.multiGetCount.get();

        CompletableFuture<Object> call = inBackground(() -> client.getMany(keys));
        Throwable thrown = assertCloseReturnsPromptly(client, call, () -> primary.multiGetCount.get() > before);
        assertTrue(thrown instanceof NanocachedException.AlreadyClosed, "getMany threw " + thrown);
    }

    @Test
    void closeDoesNotWaitForASilentPrimaryOfABatchedSet() throws Exception {
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(false);
        primary.goSilentAfterHandshake();

        CompletableFuture<Void> call = inBackground(() -> {
            client.setMany(valuesFor(keys));
            return null;
        });
        Throwable thrown = assertCloseReturnsPromptly(client, call, () -> replica.multiSetCount.get() >= 1);
        assertTrue(thrown != null, "setMany succeeded although its primary never answered");
    }

    @Test
    void closeDoesNotWaitForASilentPrimaryBehindARefusedDetachedBatchedSetLeg() throws Exception {
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(true);
        primary.goSilentAfterHandshake();
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.setMany(valuesFor(keys));
            return null;
        });
        assertCloseReturnsPromptly(client, call, () -> replica.multiSetCount.get() >= 1);
        assertEquals(0, added.multiSetCount.get() + added.setFrames.get(), "a closing client followed up");
    }

    @Test
    void closeDoesNotWaitForASilentPrimaryBehindARefusedDetachedBatchedTouchLeg() throws Exception {
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(true);
        client.setMany(valuesFor(keys));
        drainBackground(client);
        primary.goSilentAfterHandshake();
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.touchMany(keys, 30);
            return null;
        });
        assertCloseReturnsPromptly(client, call, () -> replica.multiTouchFrames.size() >= 1);
        assertEquals(0, added.multiTouchFrames.size(), "a closing client followed up");
    }

    // Issue #2343: a batch follows up a refused key only when its primary
    // answered it.

    private static final String ADDED_LATER = "c4d6e8f0-3a5b-4c7d-9e1f-2a4b6c8d0e13";

    @Test
    void aBatchedSetWhosePrimaryRefusedBothPassesIsNotFollowedUp() throws Exception {
        aBatchedSetWhosePrimaryRefusedBothPasses(false);
    }

    @Test
    void aFireAndForgetBatchedSetWhosePrimaryRefusedBothPassesIsNotFollowedUp() throws Exception {
        aBatchedSetWhosePrimaryRefusedBothPasses(true);
    }

    /**
     * The primary refuses both passes and the replica the first. The retry pass reaches the owner
     * the first refresh adds, so the follow-up would send nothing new unless the list changes
     * again before its refresh: it does here, adding an owner the key's unwritten value must not
     * reach.
     */
    private void aBatchedSetWhosePrimaryRefusedBothPasses(boolean fireAndForget) throws Exception {
        HashRing afterSwap = new HashRing(List.of(NAMES.get(0), ADDED));
        HashRing afterSecondSwap = new HashRing(List.of(NAMES.get(0), ADDED_LATER));
        List<String> keys = keysWithPrimaryZero(60).stream()
                .filter(key -> {
                    byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
                    return afterSwap.owners(bytes, 2).get(0).equals(NAMES.get(0))
                            && afterSecondSwap.owners(bytes, 2).get(0).equals(NAMES.get(0));
                })
                .limit(5)
                .toList();
        assertEquals(5, keys.size());
        NanocachedClient client = connect(fireAndForget);
        refuseFrames(primary, 2);
        replica.answerWrongNodeOnce();
        // Holds the retry pass open while the list changes again, and puts
        // the follow-up's refresh past the minimum interval.
        primary.delayMultiSets(400);
        MockNode added = swapInAdded();

        CompletableFuture<Void> call = inBackground(() -> {
            client.setMany(valuesFor(keys));
            return null;
        });
        waitFor(() -> added.multiSetCount.get() >= 1, "the retry pass to reach the added owner");
        MockNode later = startNode();
        discovery.nodes = List.of(
                new DiscoveredNode(NAMES.get(0), primary.address()), new DiscoveredNode(ADDED_LATER, later.address()));
        try {
            call.get(10, TimeUnit.SECONDS);
            throw new AssertionError("setMany succeeded although its primary refused both passes");
        } catch (java.util.concurrent.ExecutionException expected) {
            assertTrue(
                    expected.getCause() instanceof NanocachedException.WrongNode, String.valueOf(expected.getCause()));
        }
        if (fireAndForget) drainBackground(client);
        assertEquals(0, later.multiSetCount.get() + later.setFrames.get(), "a key its primary refused was followed up");
    }

    @Test
    void aBatchedTouchWhosePrimaryAnsweredEnIsNotFollowedUp() throws Exception {
        aBatchedTouchWhosePrimaryAnsweredEn(false);
    }

    @Test
    void aFireAndForgetBatchedTouchWhosePrimaryAnsweredEnIsNotFollowedUp() throws Exception {
        aBatchedTouchWhosePrimaryAnsweredEn(true);
    }

    private void aBatchedTouchWhosePrimaryAnsweredEn(boolean fireAndForget) throws Exception {
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(fireAndForget);
        client.setMany(valuesFor(keys));
        if (fireAndForget) drainBackground(client);
        primary.rejectMultiTouchLikeAnOldServer();
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();

        try {
            client.touchMany(keys, 30);
            throw new AssertionError("touchMany succeeded against a primary that predates y");
        } catch (NanocachedException.ServerTooOld expected) {
            // The primary answered En.
        }
        if (fireAndForget) drainBackground(client);
        assertEquals(1, replica.multiTouchFrames.size(), "the replica leg never arrived");
        assertEquals(List.of(), added.multiTouchFrames, "a key whose primary answered En was followed up");
    }

    @Test
    void anExpiringBatchedTouchWhosePrimaryReplyWasLostIsStillFollowedUp() throws Exception {
        // The primary expired the keys and its reply was lost: the other
        // owners are sent the expiry anyway, and the owner the list adds in
        // place of a refusing one must get it too.
        List<String> keys = keysWithPrimaryZero(5);
        NanocachedClient client = connect(false);
        client.setMany(valuesFor(keys));
        primary.dropReplyAfterNextTouch();
        replica.answerWrongNodeOnce();
        MockNode added = swapInAdded();
        for (String key : keys) added.store.put(key, "v".getBytes(StandardCharsets.UTF_8));

        try {
            client.touchMany(keys, 0);
            throw new AssertionError("touchMany succeeded although the primary's reply was lost");
        } catch (NanocachedException.ConnectionLost expected) {
            // The keys may have been expired.
        }
        assertEquals(1, replica.multiTouchFrames.size(), "the lost reply's fan-out never reached the replica");
        assertEquals(1, added.multiTouchFrames.size(), added.multiTouchFrames.toString());
        MockNode.MultiTouchFrame frame = added.multiTouchFrames.get(0);
        assertEquals(
                keys.stream().sorted().toList(), frame.keys().stream().sorted().toList());
        assertEquals(0L, frame.ttl());
        for (String key : keys) assertFalse(holds(added, key), key + " survived on the added owner");
    }

    /**
     * Waits, bounded, until every background replica write of {@code client} (follow-ups included:
     * they run in the leg) has released its permit.
     */
    private static void drainBackground(NanocachedClient client) throws Exception {
        Field permitsField = NanocachedClient.class.getDeclaredField("backgroundReplicaWritePermits");
        permitsField.setAccessible(true);
        Field countField = NanocachedClient.class.getDeclaredField("backgroundReplicaWritePermitCount");
        countField.setAccessible(true);
        java.util.concurrent.Semaphore permits = (java.util.concurrent.Semaphore) permitsField.get(client);
        int count = countField.getInt(client);
        waitFor(() -> permits.availablePermits() == count, "the background replica writes");
    }

    /**
     * Holds the client's only background-leg thread (with {@code maxInFlightBackgroundReplicaWrites}
     * 1) until the returned latch is released, so a detached leg waits in the queue.
     */
    private static CountDownLatch blockBackgroundLegs(NanocachedClient client) throws Exception {
        Field field = NanocachedClient.class.getDeclaredField("backgroundLegs");
        field.setAccessible(true);
        ExecutorService backgroundLegs = (ExecutorService) field.get(client);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch occupied = new CountDownLatch(1);
        backgroundLegs.submit(() -> {
            occupied.countDown();
            release.await();
            return null;
        });
        assertTrue(occupied.await(5, TimeUnit.SECONDS), "the background-leg thread did not start the dummy task");
        return release;
    }
}
