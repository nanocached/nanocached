package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.NanocachedClient.Address;

@Timeout(30)
class SingleKeyLossReportTest {
    static final class NodeReplacedAfterOneRequest implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final AtomicInteger requests = new AtomicInteger();
        private final String answerToTheResend;

        NodeReplacedAfterOneRequest() throws IOException {
            this(null);
        }

        NodeReplacedAfterOneRequest(boolean answersTheResendWrongNode) throws IOException {
            this(answersTheResendWrongNode ? "W\n" : null);
        }

        NodeReplacedAfterOneRequest(String answerToTheResend) throws IOException {
            this.answerToTheResend = answerToTheResend;
            Thread acceptor = new Thread(this::acceptLoop, "replaced-node-accept");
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
            try {
                try (Socket socket = server.accept()) {
                    readOneRequest(socket);
                }
                if (answerToTheResend != null) {
                    try (Socket socket = server.accept()) {
                        readOneRequest(socket);
                        write(socket.getOutputStream(), answerToTheResend);
                    }
                }
                while (true) {
                    try (Socket socket = server.accept()) {
                        answerAsWebServer(socket);
                    }
                }
            } catch (IOException closed) {
                return;
            }
        }

        private void readOneRequest(Socket socket) throws IOException {
            InputStream in = socket.getInputStream();
            String handshake = readLine(in);
            in.readNBytes(Integer.parseInt(handshake.split(" ")[1]));
            write(socket.getOutputStream(), "On\n");
            readLine(in);
            requests.incrementAndGet();
        }

        private static void answerAsWebServer(Socket socket) throws IOException {
            readLine(socket.getInputStream());
            write(socket.getOutputStream(), "HTTP/1.1 400 Bad Request\r\n\r\n");
        }

        private static void write(OutputStream out, String text) throws IOException {
            out.write(text.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }

        private static String readLine(InputStream in) throws IOException {
            StringBuilder line = new StringBuilder();
            for (int next = in.read(); next != -1 && next != '\n'; next = in.read()) line.append((char) next);
            return line.toString();
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }

    private static Stream<Named<Consumer<NanocachedClient>>> writes() {
        return Stream.of(
                Named.of("set", client -> client.set("k", "v")),
                Named.of("delete", client -> client.delete("k")),
                Named.of("touch", client -> client.touch("k", 30)),
                Named.of("getAndTouch", client -> client.getAndTouch("k", 30)));
    }

    private static NanocachedClient connect(MockDiscovery discovery) {
        return NanocachedClient.connect(new NanocachedClient.Options()
                .addresses(List.of(new Address("127.0.0.1", discovery.port())))
                .disableReconnectCooldown());
    }

    @ParameterizedTest
    @MethodSource("writes")
    void aWriteTheNodeReceivedIsNotReportedAsNeverSent(Consumer<NanocachedClient> write) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery)) {
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> write.accept(client));
            assertEquals(1, node.requests.get());
            assertFalse(lost.notSent(), "the node received the write: " + lost);
        }
    }

    @ParameterizedTest
    @MethodSource("writes")
    void aWriteThatReachedNoNodeIsReportedAsNeverSent(Consumer<NanocachedClient> write) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery)) {
            assertThrows(NanocachedException.ConnectionLost.class, () -> client.incr("counter", 1));
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> write.accept(client));
            assertEquals(1, node.requests.get());
            assertTrue(lost.notSent(), "nothing reached a node: " + lost);
        }
    }

    @ParameterizedTest
    @MethodSource("writes")
    void aWriteLostBeforeAWrongNodeAnswerIsNotReportedAsNeverSent(Consumer<NanocachedClient> write) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest(true);
                NodeReplacedAfterOneRequest webServer = webServer();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery)) {
            discovery.nodes = List.of(new DiscoveredNode("n2", webServer.address()));
            Thread.sleep(NanocachedClient.FORCED_REFRESH_MIN_INTERVAL.toMillis() + 50);
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> write.accept(client));
            assertEquals(2, node.requests.get());
            assertFalse(lost.notSent(), "the node received the write: " + lost);
        }
    }

    @ParameterizedTest
    @MethodSource("writes")
    void aWriteRefusedByADeadNodeThenAWebServerIsReportedAsNeverSent(Consumer<NanocachedClient> write)
            throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                NodeReplacedAfterOneRequest webServer = webServer();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery)) {
            node.close();
            assertThrows(NanocachedException.ConnectionLost.class, () -> client.incr("counter", 1));
            discovery.nodes = List.of(new DiscoveredNode("n2", webServer.address()));
            Thread.sleep(NanocachedClient.FORCED_REFRESH_MIN_INTERVAL.toMillis() + 50);
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> write.accept(client));
            assertEquals(1, node.requests.get());
            assertTrue(lost.notSent(), "nothing reached a node: " + lost);
        }
    }

    static NodeReplacedAfterOneRequest webServer() throws IOException {
        NodeReplacedAfterOneRequest server = new NodeReplacedAfterOneRequest();
        try (Socket first = new Socket(InetAddress.getLoopbackAddress(), server.server.getLocalPort())) {
            NodeReplacedAfterOneRequest.write(first.getOutputStream(), "A 1\nx");
            NodeReplacedAfterOneRequest.readLine(first.getInputStream());
            NodeReplacedAfterOneRequest.write(first.getOutputStream(), "G 1\n");
            NodeReplacedAfterOneRequest.readLine(first.getInputStream());
        }
        return server;
    }
}
