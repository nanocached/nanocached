package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.MockServers.MockNode;
import org.nanocached.NanocachedClient.Address;

@Timeout(30)
class NodeLeftListInFlightTest {
    private static final String DEPARTING = "a-node-that-leaves";
    private static final String SUCCESSOR = "a-node-that-takes-over";

    private final List<AutoCloseable> closeables = new ArrayList<>();
    private DepartingNode departing;
    private MockNode successor;
    private MockDiscovery discovery;
    private NanocachedClient client;

    @AfterEach
    void stop() throws Exception {
        for (int i = closeables.size() - 1; i >= 0; i--) closeables.get(i).close();
    }

    private static final class DepartingNode implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 50, MockServers.LOOPBACK);
        private final int heldFrames;
        private final String answer;
        private final boolean missesEveryGet;
        private final List<String> frames = new CopyOnWriteArrayList<>();
        private final CountDownLatch answerWrongNode = new CountDownLatch(1);
        private final CountDownLatch closedByTheClient = new CountDownLatch(1);
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();

        DepartingNode(int heldFrames) throws IOException {
            this(heldFrames, "W\n", false);
        }

        DepartingNode(int heldFrames, String answer, boolean missesEveryGet) throws IOException {
            this.heldFrames = heldFrames;
            this.answer = answer;
            this.missesEveryGet = missesEveryGet;
            Thread acceptor = new Thread(this::serveFirstConnection, "departing-node");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        String address() {
            return "127.0.0.1:" + server.getLocalPort();
        }

        long framesStarting(String command) {
            return frames.stream()
                    .filter(frame -> frame.startsWith(command + " "))
                    .count();
        }

        void answerWrongNode() {
            answerWrongNode.countDown();
        }

        boolean stillOpen() throws InterruptedException {
            return !closedByTheClient.await(100, TimeUnit.MILLISECONDS);
        }

        void awaitClosedByTheClient() throws InterruptedException {
            assertTrue(
                    closedByTheClient.await(5, TimeUnit.SECONDS),
                    "the client never closed the connection of the node that left");
        }

        private void serveFirstConnection() {
            try (Socket socket = server.accept()) {
                sockets.add(socket);
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                for (int held = 0; held < heldFrames; ) {
                    String header = readHeader(in);
                    if (header == null) return;
                    String[] parts = header.split(" ");
                    switch (parts[0]) {
                        case "A" -> {
                            in.readNBytes(Integer.parseInt(parts[1]));
                            out.write("On\n".getBytes(StandardCharsets.US_ASCII));
                            out.flush();
                        }
                        case "G" -> {
                            in.readNBytes(Integer.parseInt(parts[1]));
                            frames.add(header);
                            if (missesEveryGet) {
                                out.write("N\n".getBytes(StandardCharsets.US_ASCII));
                                out.flush();
                            } else {
                                held++;
                            }
                        }
                        case "k" -> {
                            in.readNBytes(Integer.parseInt(parts[1])
                                    + Integer.parseInt(parts[2])
                                    + Integer.parseInt(parts[3]));
                            frames.add(header);
                            held++;
                        }
                        case "i" -> {
                            in.readNBytes(Integer.parseInt(parts[1]) + Integer.parseInt(parts[2]));
                            frames.add(header);
                            held++;
                        }
                        default -> throw new IOException("unexpected frame " + header);
                    }
                }
                Thread answering = new Thread(
                        () -> {
                            try {
                                answerWrongNode.await();
                                for (int i = 0; i < heldFrames; i++) {
                                    out.write(answer.getBytes(StandardCharsets.US_ASCII));
                                }
                                out.flush();
                            } catch (IOException | InterruptedException closed) {
                                Thread.currentThread().interrupt();
                            }
                        },
                        "departing-node-answers");
                answering.setDaemon(true);
                answering.start();
                while (in.read() != -1) {
                    frames.add("after the held frames");
                }
            } catch (IOException closed) {
                frames.add("failed: " + closed);
            } finally {
                closedByTheClient.countDown();
            }
        }

        private static String readHeader(InputStream in) throws IOException {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            while (true) {
                int b = in.read();
                if (b == -1) return null;
                if (b == '\n') return line.toString(StandardCharsets.US_ASCII);
                line.write(b);
            }
        }

        @Override
        public void close() throws IOException {
            answerWrongNode.countDown();
            server.close();
            for (Socket socket : sockets) socket.close();
        }
    }

    private void connectToANodeThatLeaves(int heldFrames) throws Exception {
        connectTo(new DepartingNode(heldFrames));
    }

    private void connectTo(DepartingNode node) throws Exception {
        departing = node;
        closeables.add(departing);
        successor = new MockNode();
        closeables.add(successor);
        discovery = new MockDiscovery(List.of(new DiscoveredNode(DEPARTING, departing.address())), 1);
        closeables.add(discovery);
        client = NanocachedClient.connect(
                NanocachedClient.builder().addresses(List.of(new Address("127.0.0.1", discovery.port()))));
        closeables.add(() -> {
            if (!client.isClosed()) client.close();
        });
        Thread.sleep(250);
        successor.store.put("ctr", "41".getBytes(StandardCharsets.US_ASCII));
    }

    private void refreshOntoTheSuccessor() throws Exception {
        discovery.nodes = List.of(new DiscoveredNode(SUCCESSOR, successor.address()));
        Method refresh = NanocachedClient.class.getDeclaredMethod("maybeRefresh", boolean.class);
        refresh.setAccessible(true);
        refresh.invoke(client, true);
    }

    private static void waitFor(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("timed out waiting for " + what);
            Thread.sleep(5);
        }
    }

    private CompletableFuture<OptionalLong> incrInBackground() {
        return CompletableFuture.supplyAsync(() -> client.incr("ctr", 1));
    }

    private CompletableFuture<Optional<String>> getInBackground() {
        return CompletableFuture.supplyAsync(() -> client.get("other"));
    }

    private static NanocachedException.ConnectionLost connectionLostBy(CompletableFuture<?> call) {
        ExecutionException error = assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
        return assertInstanceOf(NanocachedException.ConnectionLost.class, error.getCause());
    }

    @Test
    void anIncrInFlightWhenItsNodeLeavesTheListReadsTheWAndRunsOnTheNewOwner() throws Exception {
        connectToANodeThatLeaves(1);

        CompletableFuture<OptionalLong> incr = incrInBackground();
        waitFor(() -> departing.framesStarting("i") == 1, "the incr to reach the departing node");
        refreshOntoTheSuccessor();
        assertTrue(departing.stillOpen(), "the refresh closed the connection while the incr was waiting for its reply");
        departing.answerWrongNode();

        assertEquals(OptionalLong.of(42), incr.get(5, TimeUnit.SECONDS));
        assertEquals(1, departing.framesStarting("i"));
        assertEquals(1, successor.incrCount.get());
        departing.awaitClosedByTheClient();
    }

    @Test
    void aGetAheadOfAnIncrOnANodeThatLeftIsReroutedAtOnceAndTheIncrStillReadsItsW() throws Exception {
        connectToANodeThatLeaves(2);

        CompletableFuture<Optional<String>> get = getInBackground();
        waitFor(() -> departing.framesStarting("G") == 1, "the get to reach the departing node");
        CompletableFuture<OptionalLong> incr = incrInBackground();
        waitFor(() -> departing.framesStarting("i") == 1, "the incr to reach the departing node");
        refreshOntoTheSuccessor();

        assertEquals(Optional.empty(), get.get(5, TimeUnit.SECONDS));
        assertFalse(incr.isDone(), "the incr returned before the departing node answered");
        departing.answerWrongNode();

        assertEquals(OptionalLong.of(42), incr.get(5, TimeUnit.SECONDS));
        assertEquals(1, successor.incrCount.get());
        departing.awaitClosedByTheClient();
    }

    @Test
    void aRefreshClosesTheConnectionOfANodeThatLeftWhenOnlyRepeatableRequestsWait() throws Exception {
        connectToANodeThatLeaves(1);

        CompletableFuture<Optional<String>> get = getInBackground();
        waitFor(() -> departing.framesStarting("G") == 1, "the get to reach the departing node");
        refreshOntoTheSuccessor();

        departing.awaitClosedByTheClient();
        assertEquals(Optional.empty(), get.get(5, TimeUnit.SECONDS));
    }

    @Test
    void closeEndsAnIncrStillWaitingOnANodeThatLeft() throws Exception {
        connectToANodeThatLeaves(1);

        CompletableFuture<OptionalLong> incr = incrInBackground();
        waitFor(() -> departing.framesStarting("i") == 1, "the incr to reach the departing node");
        refreshOntoTheSuccessor();
        client.close();

        assertFalse(connectionLostBy(incr).notSent(), "a request that was sent is reported as not sent");
        assertEquals(0, successor.incrCount.get());
        departing.awaitClosedByTheClient();
    }

    @Test
    void anIncrOnANodeThatLeftAndNeverAnswersEndsAtTheRequestTimeout() throws Exception {
        long previous = Connection.requestTimeoutMillis;
        Connection.requestTimeoutMillis = 300;
        try {
            connectToANodeThatLeaves(1);

            CompletableFuture<OptionalLong> incr = incrInBackground();
            waitFor(() -> departing.framesStarting("i") == 1, "the incr to reach the departing node");
            refreshOntoTheSuccessor();

            assertTrue(connectionLostBy(incr).timedOut(), "the incr did not end with the request timeout");
            assertEquals(0, successor.incrCount.get());
            departing.awaitClosedByTheClient();
        } finally {
            Connection.requestTimeoutMillis = previous;
        }
    }

    @Test
    void anIncrThatANodeThatLeftAnswersWithAResultStaysOutcomeUnknown() throws Exception {
        connectTo(new DepartingNode(1, "I 2\n42", false));

        CompletableFuture<OptionalLong> incr = incrInBackground();
        waitFor(() -> departing.framesStarting("i") == 1, "the incr to reach the departing node");
        refreshOntoTheSuccessor();
        departing.answerWrongNode();

        assertFalse(connectionLostBy(incr).notSent(), "a request that was sent is reported as not sent");
        assertEquals(0, successor.incrCount.get());
        departing.awaitClosedByTheClient();
    }

    @Test
    void aRefreshDoesNotKeepTheConnectionOfANodeThatLeftOpenForAReadRepair() throws Exception {
        departing = new DepartingNode(1, "W\n", true);
        closeables.add(departing);
        successor = new MockNode();
        closeables.add(successor);
        List<String> names = List.of(DEPARTING, SUCCESSOR);
        String key = IntStream.range(0, 1000)
                .mapToObj(i -> "k" + i)
                .filter(candidate -> new HashRing(names)
                        .owners(candidate.getBytes(StandardCharsets.UTF_8), 2)
                        .get(0)
                        .equals(DEPARTING))
                .findFirst()
                .orElseThrow();
        successor.store.put(
                MockNode.keyOf(key.getBytes(StandardCharsets.UTF_8)), "v".getBytes(StandardCharsets.US_ASCII));
        discovery = new MockDiscovery(
                List.of(
                        new DiscoveredNode(DEPARTING, departing.address()),
                        new DiscoveredNode(SUCCESSOR, successor.address())),
                2);
        closeables.add(discovery);
        client = NanocachedClient.connect(NanocachedClient.builder()
                .addresses(List.of(new Address("127.0.0.1", discovery.port())))
                .readRepair(true));
        closeables.add(() -> {
            if (!client.isClosed()) client.close();
        });
        Thread.sleep(250);

        assertEquals(Optional.of("v"), client.get(key));
        waitFor(() -> departing.framesStarting("k") == 1, "the repair to reach the departing node");
        refreshOntoTheSuccessor();

        departing.awaitClosedByTheClient();
    }
}
