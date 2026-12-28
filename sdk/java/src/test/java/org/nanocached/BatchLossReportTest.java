package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.nanocached.MockServers.MockDiscovery;
import org.nanocached.NanocachedClient.Address;
import org.nanocached.SingleKeyLossReportTest.NodeReplacedAfterOneRequest;

@Timeout(30)
class BatchLossReportTest {
    private static Stream<Named<Consumer<NanocachedClient>>> batchWrites() {
        return Stream.of(
                Named.of("setMany", client -> client.setMany(Map.of("k", "v"))),
                Named.of("touchMany", client -> client.touchMany(List.of("k"), 30)),
                Named.of("getManyAndTouch", client -> client.getManyAndTouch(List.of("k"), 30)));
    }

    private record RefusedBatch(String wrongNodeAnswer, Consumer<NanocachedClient> call) {}

    private static Stream<Named<RefusedBatch>> batchWritesWithTheirWrongNodeAnswer() {
        return Stream.of(
                Named.of("setMany", new RefusedBatch("O 1 W\n", client -> client.setMany(Map.of("k", "v")))),
                Named.of("touchMany", new RefusedBatch("Y 1 W\n", client -> client.touchMany(List.of("k"), 30))),
                Named.of(
                        "getManyAndTouch",
                        new RefusedBatch("M 1 W\n", client -> client.getManyAndTouch(List.of("k"), 30))));
    }

    private static Stream<Named<Consumer<NanocachedClient>>> singleNodeRequests() {
        return Stream.concat(
                batchWrites(),
                Stream.of(
                        Named.of("get", client -> client.get("k")),
                        Named.of("getMany", client -> client.getMany(List.of("k"))),
                        Named.of("clearAll", NanocachedClient::clearAll)));
    }

    private static NanocachedClient connect(int port) {
        return NanocachedClient.connect(new NanocachedClient.Options()
                .addresses(List.of(new Address("127.0.0.1", port)))
                .disableReconnectCooldown());
    }

    private static boolean reportedAsNeverSent(NanocachedException.ConnectionLost lost) {
        return lost.notSent() || lost.getCause() instanceof NanocachedException.ConnectionLost cause && cause.notSent();
    }

    @ParameterizedTest
    @MethodSource("batchWrites")
    void aBatchTheNodeReceivedIsNotReportedAsNeverSent(Consumer<NanocachedClient> batch) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery.port())) {
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> batch.accept(client));
            assertEquals(1, node.requests.get());
            assertFalse(reportedAsNeverSent(lost), "the node received the batch: " + lost + ", " + lost.getCause());
        }
    }

    @ParameterizedTest
    @MethodSource("batchWrites")
    void aBatchThatReachedNoNodeIsReportedAsNeverSent(Consumer<NanocachedClient> batch) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery.port())) {
            assertThrows(NanocachedException.ConnectionLost.class, () -> client.incr("counter", 1));
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> batch.accept(client));
            assertEquals(1, node.requests.get());
            assertTrue(reportedAsNeverSent(lost), "nothing reached a node: " + lost + ", " + lost.getCause());
        }
    }

    @ParameterizedTest
    @MethodSource("batchWritesWithTheirWrongNodeAnswer")
    void aBatchLostBeforeAWrongNodeAnswerIsNotReportedAsNeverSent(RefusedBatch batch) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest(batch.wrongNodeAnswer());
                NodeReplacedAfterOneRequest webServer = SingleKeyLossReportTest.webServer();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery.port())) {
            discovery.nodes = List.of(new DiscoveredNode("n2", webServer.address()));
            Thread.sleep(NanocachedClient.FORCED_REFRESH_MIN_INTERVAL.toMillis() + 50);
            NanocachedException.ConnectionLost lost = assertThrows(
                    NanocachedException.ConnectionLost.class, () -> batch.call().accept(client));
            assertEquals(2, node.requests.get());
            assertFalse(reportedAsNeverSent(lost), "the node received the batch: " + lost + ", " + lost.getCause());
        }
    }

    @ParameterizedTest
    @MethodSource("batchWrites")
    void aBatchRefusedByADeadNodeThenAWebServerIsReportedAsNeverSent(Consumer<NanocachedClient> batch)
            throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                NodeReplacedAfterOneRequest webServer = SingleKeyLossReportTest.webServer();
                MockDiscovery discovery = new MockDiscovery(List.of(new DiscoveredNode("n1", node.address())), 1);
                NanocachedClient client = connect(discovery.port())) {
            node.close();
            assertThrows(NanocachedException.ConnectionLost.class, () -> client.incr("counter", 1));
            discovery.nodes = List.of(new DiscoveredNode("n2", webServer.address()));
            Thread.sleep(NanocachedClient.FORCED_REFRESH_MIN_INTERVAL.toMillis() + 50);
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> batch.accept(client));
            assertEquals(1, node.requests.get());
            assertTrue(reportedAsNeverSent(lost), "nothing reached a node: " + lost + ", " + lost.getCause());
        }
    }

    @ParameterizedTest
    @MethodSource("singleNodeRequests")
    void aRequestTheOnlyNodeReceivedIsNotReportedAsNeverSent(Consumer<NanocachedClient> request) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                NanocachedClient client = connect(node.port())) {
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> request.accept(client));
            assertEquals(1, node.requests.get());
            assertFalse(reportedAsNeverSent(lost), "the node received the request: " + lost + ", " + lost.getCause());
        }
    }

    @ParameterizedTest
    @MethodSource("singleNodeRequests")
    void aRequestThatDidNotReachTheOnlyNodeIsReportedAsNeverSent(Consumer<NanocachedClient> request) throws Exception {
        try (NodeReplacedAfterOneRequest node = new NodeReplacedAfterOneRequest();
                NanocachedClient client = connect(node.port())) {
            assertThrows(NanocachedException.ConnectionLost.class, () -> client.incr("counter", 1));
            NanocachedException.ConnectionLost lost =
                    assertThrows(NanocachedException.ConnectionLost.class, () -> request.accept(client));
            assertEquals(1, node.requests.get());
            assertTrue(reportedAsNeverSent(lost), "nothing reached the node: " + lost + ", " + lost.getCause());
        }
    }
}
