package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.nanocached.MockServers.MockNode;
import org.nanocached.MockServers.ScriptedNode;

@Timeout(30)
class WriteOrderTest {
    private static final byte[] KEY = bytes("k");
    private static final byte[] DEFAULT = bytes("");

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static WriteOrder.Call write(WriteOrder order) {
        return order.begin(DEFAULT, true, KEY);
    }

    record Round(
            String name,
            Function<WriteOrder, WriteOrder.Call> begin,
            boolean first,
            String state,
            boolean wrote,
            String after) {
        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<Round> rounds() {
        return Stream.of(
                new Round("write", WriteOrderTest::write, false, "held", true, "dropped"),
                new Round("write that wrote nothing", WriteOrderTest::write, false, "held", false, "sent"),
                new Round(
                        "write that began before the earlier one was answered",
                        WriteOrderTest::write,
                        true,
                        "sent",
                        true,
                        "sent"),
                new Round(
                        "touch that keeps the key",
                        order -> order.begin(DEFAULT, false, KEY),
                        false,
                        "sent",
                        true,
                        "sent"),
                new Round("other key", order -> order.begin(DEFAULT, true, bytes("x")), false, "sent", true, "sent"),
                new Round(
                        "same key of another namespace",
                        order -> order.begin(bytes("ns"), true, KEY),
                        false,
                        "sent",
                        true,
                        "sent"),
                new Round("clear", order -> order.beginClear(DEFAULT), false, "held", true, "dropped"),
                new Round("clearAll", WriteOrder::beginClearAll, false, "held", true, "dropped"),
                new Round(
                        "clear of another namespace",
                        order -> order.beginClear(bytes("ns")),
                        false,
                        "sent",
                        true,
                        "sent"));
    }

    private static WriteOrder.Sorted sort(WriteOrder.Call call) {
        return call.sort(new byte[][] {KEY}, List.of(0));
    }

    private static String stateOf(WriteOrder.Call call) {
        WriteOrder.Sorted sorted = sort(call);
        assertEquals(
                !sorted.ready().isEmpty(),
                call.admits("a", List.of(KEY)).getAsBoolean(),
                "admitted differs from ready");
        if (!sorted.ready().isEmpty()) return "sent";
        return sorted.blocked().isEmpty() ? "dropped" : "held";
    }

    @ParameterizedTest
    @MethodSource("rounds")
    void aFollowUpIsHeldOrDroppedByWhatLaterCallsDid(Round round) {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call earlier = write(order);
        WriteOrder.Call later;
        if (round.first) {
            later = round.begin.apply(order);
            earlier.settle(true);
        } else {
            earlier.settle(true);
            later = round.begin.apply(order);
        }
        assertEquals(round.state, stateOf(earlier), "while the later call runs");
        WriteOrder.Sorted held = sort(earlier);
        later.settle(round.wrote);
        if (held.undecided() != null) {
            assertTrue(held.undecided().isDone(), "the follow-up was not woken when the later call was answered");
        }
        assertEquals(round.after, stateOf(earlier), "once the later call is answered");
        later.close();
        earlier.close();
        assertEquals(0, order.trackedKeys());
    }

    @Test
    void aBackgroundLegThatEndsFirstDoesNotDecideItsCall() {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call earlier = write(order);
        earlier.settle(true);
        WriteOrder.Call later = write(order);
        later.retain();
        later.release();
        assertEquals("held", stateOf(earlier));
        later.settle(false);
        assertEquals("sent", stateOf(earlier));
        later.close();
        earlier.close();
        assertEquals(0, order.trackedKeys());
    }

    @Test
    void aKeyStaysTrackedUntilTheCallAndItsDetachedLegsHaveEnded() {
        WriteOrder order = new WriteOrder();
        WriteOrder.Call call = order.begin(DEFAULT, true, KEY, KEY, bytes("other"));
        call.retain();
        call.close();
        assertEquals(2, order.trackedKeys());
        call.release();
        assertEquals(0, order.trackedKeys());
    }

    record Attempts(String name, List<Optional<RuntimeException>> outcomes, boolean mayHaveWritten) {
        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<Attempts> attempts() {
        Optional<RuntimeException> answered = Optional.empty();
        Optional<RuntimeException> lost =
                Optional.of(new NanocachedException.ConnectionLost("reply lost", null, false));
        Optional<RuntimeException> unsent =
                Optional.of(new NanocachedException.ConnectionLost("connection is closed", null, true));
        return Stream.of(
                new Attempts("answered", List.of(answered), false),
                new Attempts("never sent", List.of(unsent, unsent), false),
                new Attempts("wrong node", List.of(Optional.of(new NanocachedException.WrongNode())), false),
                new Attempts("rejected", List.of(Optional.of(new NanocachedException.ServerRejected())), false),
                new Attempts("reply lost", List.of(lost), true),
                new Attempts("reply lost, then never sent", List.of(lost, unsent), true));
    }

    @ParameterizedTest
    @MethodSource("attempts")
    void aCallMayHaveWrittenOnceAnAttemptMayHaveReachedThePrimary(Attempts attempts) throws Exception {
        Class<?> opClass = Class.forName("org.nanocached.NanocachedClient$ConnectionOp");
        Method primaryOp = NanocachedClient.class.getDeclaredMethod("primaryOp", WriteOrder.Call.class, opClass);
        primaryOp.setAccessible(true);
        Method apply = opClass.getDeclaredMethod("apply", Connection.class);
        apply.setAccessible(true);
        WriteOrder.Call call = WriteOrder.untracked();
        for (Optional<RuntimeException> outcome : attempts.outcomes) {
            Object op = Proxy.newProxyInstance(
                    opClass.getClassLoader(), new Class<?>[] {opClass}, (proxy, method, arguments) -> {
                        if (outcome.isPresent()) throw outcome.get();
                        return null;
                    });
            Object wrapped = primaryOp.invoke(null, call, op);
            if (outcome.isEmpty()) {
                apply.invoke(wrapped, (Object) null);
            } else {
                assertThrows(InvocationTargetException.class, () -> apply.invoke(wrapped, (Object) null));
            }
        }
        assertEquals(attempts.mayHaveWritten, call.mayHaveWritten());
    }

    @ParameterizedTest
    @ValueSource(strings = {"O 1 W\n", "O 1 S\n"})
    void aBatchedSetRemembersALostReplyWhateverTheResendAnswers(String reply) throws Exception {
        AtomicInteger sent = new AtomicInteger();
        try (ScriptedNode node = new ScriptedNode(header -> sent.incrementAndGet() == 1 ? null : reply);
                NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                        .addresses(List.of(new NanocachedClient.Address("127.0.0.1", node.port()))))) {
            Method singleConnection = NanocachedClient.class.getDeclaredMethod("singleConnection");
            singleConnection.setAccessible(true);
            Supplier<Connection> connection = () -> {
                try {
                    return (Connection) singleConnection.invoke(client);
                } catch (ReflectiveOperationException error) {
                    throw new AssertionError(error);
                }
            };
            Method multiSetChunked = NanocachedClient.class.getDeclaredMethod(
                    "multiSetChunked",
                    Supplier.class,
                    byte[].class,
                    byte[][].class,
                    byte[][].class,
                    Long.class,
                    WriteOrder.Admission.class,
                    BiConsumer.class);
            multiSetChunked.setAccessible(true);
            List<Integer> mayBeStored = new ArrayList<>();
            BiConsumer<Integer, NanocachedException.ConnectionLost> note =
                    (position, lost) -> mayBeStored.add(position);
            WriteOrder.Admission always = ignored -> null;
            List<?> entries = (List<?>) multiSetChunked.invoke(
                    client, connection, DEFAULT, new byte[][] {KEY}, new byte[][] {KEY}, null, always, note);
            assertEquals(2, node.frames.get());
            assertEquals(List.of(0), mayBeStored);
            assertEquals(reply.contains("S"), ((Connection.MultiEntry) entries.get(0)).ok());
        }
    }

    @Test
    void aRequestThatIsNotAdmittedIsNotSentAndLeavesTheConnectionOpen() throws Exception {
        try (MockNode node = new MockNode()) {
            Identify.NodeTarget target =
                    (Identify.NodeTarget) Identify.connectAndIdentify("127.0.0.1", node.port(), null, null);
            Connection connection = new Connection(target.socket(), target.tagged(), () -> {});
            try {
                assertThrows(
                        WriteOrder.NotAdmitted.class,
                        () -> connection.set(DEFAULT, KEY, bytes("old"), null, () -> false));
                connection.set(DEFAULT, KEY, bytes("new"), null, () -> true);
                assertEquals(1, node.setFrames.get());
            } finally {
                connection.close();
            }
        }
    }
}
