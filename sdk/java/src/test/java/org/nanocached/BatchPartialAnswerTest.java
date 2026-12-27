package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.ScriptedNode;
import org.nanocached.NanocachedClient.Address;

@Timeout(30)
class BatchPartialAnswerTest {
    private static final List<String> KEYS = IntStream.range(0, 2 * NanocachedClient.MAX_BATCH_KEYS)
            .mapToObj(i -> "k" + i)
            .toList();
    private static final List<String> ANSWERED = KEYS.subList(0, NanocachedClient.MAX_BATCH_KEYS);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void getManyKeepsTheFirstFramesValuesWhenTheRedialIsRejected(boolean cluster) throws Exception {
        try (Target target = Target.rejectingTheRedial(cluster)) {
            Throwable cause = causeKeepingTheAnsweredValues(() -> target.client.getMany(KEYS));
            assertInstanceOf(NanocachedException.AuthenticationFailed.class, cause);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void getManyAndTouchKeepsTheFirstFramesValuesWhenTheRedialIsRejected(boolean cluster) throws Exception {
        try (Target target = Target.rejectingTheRedial(cluster)) {
            Throwable cause = causeKeepingTheAnsweredValues(() -> target.client.getManyAndTouch(KEYS, 30));
            assertInstanceOf(NanocachedException.AuthenticationFailed.class, cause);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anExpiringGetManyAndTouchKeepsTheValuesItConsumed(boolean cluster) throws Exception {
        try (Target target = new Target(cluster, BatchPartialAnswerTest::hits)) {
            target.node.hangUpAfterReply = true;
            target.node.rejectLogins = true;
            causeKeepingTheAnsweredValues(() -> target.client.getManyAndTouch(KEYS, 0));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void setManyNamesTheFirstFramesKeysWhenTheRedialIsRejected(boolean cluster) throws Exception {
        try (Target target = Target.rejectingTheRedial(cluster)) {
            Throwable cause = causeNamingTheAnsweredKeys(() -> target.client.setMany(valuesOf(KEYS)));
            assertInstanceOf(NanocachedException.AuthenticationFailed.class, cause);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closingTheClientBetweenTwoFramesKeepsTheFirstFramesValues(boolean cluster) throws Exception {
        AtomicReference<NanocachedClient> client = new AtomicReference<>();
        Function<String, String> closeOnTheSecondFrame = answerThen(() -> {
            client.get().close();
            return null;
        });
        try (Target target = new Target(cluster, closeOnTheSecondFrame)) {
            client.set(target.client);
            Throwable cause = causeKeepingTheAnsweredValues(() -> target.client.getManyAndTouch(KEYS, 30));
            assertInstanceOf(NanocachedException.AlreadyClosed.class, cause);
        }
    }

    @Test
    void aTransientFailureOnTheSecondFrameKeepsTheFirstFramesAnswers() throws Exception {
        try (Target target = new Target(false, answerThen(() -> "R\n"))) {
            Throwable cause = causeKeepingTheAnsweredValues(() -> target.client.getMany(KEYS));
            assertInstanceOf(NanocachedException.RetryableError.class, cause);
        }
        try (Target target = new Target(false, answerThen(() -> "R\n"))) {
            Throwable cause = causeNamingTheAnsweredKeys(() -> target.client.setMany(valuesOf(KEYS)));
            assertInstanceOf(NanocachedException.RetryableError.class, cause);
        }
    }

    @Test
    void aHitThatCannotBeDecompressedDoesNotReplaceTheErrorOfAFailedBatch() throws Exception {
        assertReportsTheUndecodableHitAsUnresolved(client -> client.getManyBytes(keyBytes()));
        assertReportsTheUndecodableHitAsUnresolved(client -> client.getManyAndTouchBytes(keyBytes(), 30));
    }

    private static void assertReportsTheUndecodableHitAsUnresolved(Consumer<NanocachedClient> batch) throws Exception {
        AtomicBoolean answered = new AtomicBoolean();
        Function<String, String> firstHitUndecodable = header -> {
            if (!answered.compareAndSet(false, true)) return "R\n";
            int count = Integer.parseInt(header.split(" ")[2]);
            return "M " + count + " 2".repeat(count) + "\n" + "?v" + "\0v".repeat(count - 1);
        };
        try (Target target = new Target(false, firstHitUndecodable, true)) {
            var failure =
                    assertThrows(NanocachedException.PartialConnectionLostRaw.class, () -> batch.accept(target.client));
            assertInstanceOf(NanocachedException.RetryableError.class, failure.getCause());
            assertEquals(0, failure.unresolvedIndices[0]);
            assertEquals(ANSWERED.size(), failure.unresolvedIndices[1]);
            assertArrayEquals(new byte[] {'v'}, failure.partialValues[1]);
        }
    }

    private static byte[][] keyBytes() {
        return KEYS.stream().map(key -> key.getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
    }

    @Test
    void aRejectedRedialBeforeAnyAnswerIsThrownAsItIs() throws Exception {
        try (Target target = new Target(false, header -> null)) {
            target.node.rejectLogins = true;
            NanocachedClient client = target.client;
            assertThrows(NanocachedException.AuthenticationFailed.class, () -> client.getMany(KEYS));
            assertThrows(NanocachedException.AuthenticationFailed.class, () -> client.getManyAndTouch(KEYS, 30));
            assertThrows(NanocachedException.AuthenticationFailed.class, () -> client.touchMany(KEYS, 30));
            assertThrows(NanocachedException.AuthenticationFailed.class, () -> client.setMany(valuesOf(KEYS)));
        }
    }

    private static Throwable causeKeepingTheAnsweredValues(Executable batch) {
        var failure = assertThrows(NanocachedException.PartialConnectionLostStrings.class, batch);
        assertEquals(valuesOf(ANSWERED), failure.partialValues);
        return failure.getCause();
    }

    private static Throwable causeNamingTheAnsweredKeys(Executable batch) {
        var failure = assertThrows(NanocachedException.PartialConnectionLostSet.class, batch);
        assertEquals(Set.copyOf(ANSWERED), failure.succeededKeys);
        return failure.getCause();
    }

    private static Map<String, String> valuesOf(List<String> keys) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String key : keys) values.put(key, "v");
        return values;
    }

    private static Function<String, String> answerThen(Supplier<String> secondFrame) {
        AtomicBoolean answered = new AtomicBoolean();
        return header -> answered.compareAndSet(false, true) ? hits(header) : secondFrame.get();
    }

    private static String hits(String header) {
        String[] fields = header.split(" ");
        int count = Integer.parseInt(fields[2]);
        if (fields[0].equals("o")) return "O " + count + " S".repeat(count) + "\n";
        return "M " + count + " 1".repeat(count) + "\n" + "v".repeat(count);
    }

    private static final class Target implements AutoCloseable {
        final ScriptedNode node;
        final MockDiscovery discovery;
        final NanocachedClient client;

        Target(boolean cluster, Function<String, String> script) throws Exception {
            this(cluster, script, false);
        }

        Target(boolean cluster, Function<String, String> script, boolean compress) throws Exception {
            node = new ScriptedNode(script);
            discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", "127.0.0.1:" + node.port())), 1);
            int port = cluster ? discovery.port() : node.port();
            client = NanocachedClient.connect(NanocachedClient.builder()
                    .addresses(List.of(new Address("127.0.0.1", port)))
                    .compress(compress)
                    .disableReconnectCooldown());
        }

        static Target rejectingTheRedial(boolean cluster) throws Exception {
            Target target = new Target(cluster, answerThen(() -> null));
            target.node.rejectLogins = true;
            return target;
        }

        @Override
        public void close() throws Exception {
            client.close();
            discovery.close();
            node.close();
        }
    }
}
