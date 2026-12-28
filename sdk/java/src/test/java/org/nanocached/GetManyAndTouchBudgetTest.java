package org.nanocached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.nanocached.MockServers.MockNode;
import org.nanocached.NanocachedClient.Address;

@Timeout(30)
class GetManyAndTouchBudgetTest {

    @Test
    void anExpiringGetManyAndTouchReturnsTheValuesThatFitAfterOneThatDoesNot() throws Exception {
        withCompressingClient((client, node) -> withTouchLimits(1000, 100_000, () -> {
            assertEquals(
                    List.of("a", "c", "e", "f"),
                    touchedWithSizes(client, "a", 600, "b", 600, "c", 300, "d", 200, "e", 100, "f", 0));
            assertEquals(Map.of(), node.store);
        }));
    }

    @Test
    void anExpiringGetManyAndTouchInflatesNothingMoreOnceItHasInflatedItsLimit() throws Exception {
        withCompressingClient((client, node) -> withTouchLimits(1000, 1500, () -> {
            assertEquals(List.of("a", "c"), touchedWithSizes(client, "a", 600, "b", 600, "c", 300, "d", 1, "e", 0));
            assertEquals(List.of("a"), touchedWithSizes(client, "a", 600, "b", 600, "c", 600, "d", 1));
            assertEquals(List.of("a", "c", "d"), touchedWithSizes(client, "a", 600, "b", 600, "c", 299, "d", 1));
        }));
    }

    @Test
    void anExpiringGetManyAndTouchCountsAFailedDecompressionAsInflatedOnly() throws Exception {
        byte[] whole = Compression.compressValue("v".repeat(200_000).getBytes(StandardCharsets.UTF_8), 0);
        byte[] cutShort = Arrays.copyOf(whole, whole.length - 1);
        withCompressingClient((client, node) -> {
            client.setMany(Map.of("first", "v", "last", "v"));
            node.store.put("first", cutShort);
            withTouchLimits(
                    100_000,
                    300_000,
                    () -> assertEquals(Map.of("last", "v"), client.getManyAndTouch(List.of("first", "last"), 0)));
            client.setMany(Map.of("first", "v", "last", "v"));
            node.store.put("first", cutShort);
            withTouchLimits(
                    100_000,
                    100_000,
                    () -> assertEquals(Map.of(), client.getManyAndTouch(List.of("first", "last"), 0)));
        });
    }

    @Test
    void getManyAndTouchWithAnotherTtlKeepsTheSingleBudget() throws Exception {
        withCompressingClient((client, node) -> {
            client.setMany(Map.of("a", "v".repeat(600), "b", "v".repeat(600), "c", "v"));
            withTouchLimits(
                    1000,
                    100_000,
                    () -> assertThrows(
                            NanocachedException.DecompressionFailed.class,
                            () -> client.getManyAndTouch(List.of("a", "b", "c"), 30)));
        });
    }

    private interface Batch {
        void run(NanocachedClient client, MockNode node) throws Exception;
    }

    private static void withCompressingClient(Batch batch) throws Exception {
        try (MockNode node = new MockNode();
                NanocachedClient client = NanocachedClient.connect(NanocachedClient.builder()
                        .addresses(List.of(new Address("127.0.0.1", node.port())))
                        .compress(true))) {
            batch.run(client, node);
        }
    }

    private static void withTouchLimits(long returned, long inflated, Runnable run) {
        long savedReturned = Compression.maxMultiGetDecompressedBytes;
        long savedInflated = Compression.maxGetManyAndTouchInflatedBytes;
        Compression.maxMultiGetDecompressedBytes = returned;
        Compression.maxGetManyAndTouchInflatedBytes = inflated;
        try {
            run.run();
        } finally {
            Compression.maxMultiGetDecompressedBytes = savedReturned;
            Compression.maxGetManyAndTouchInflatedBytes = savedInflated;
        }
    }

    private static List<String> touchedWithSizes(NanocachedClient client, Object... keysAndSizes) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < keysAndSizes.length; i += 2) {
            values.put((String) keysAndSizes[i], "v".repeat((Integer) keysAndSizes[i + 1]));
        }
        client.setMany(values);
        List<String> keys = new ArrayList<>(values.keySet());
        Map<String, String> touched = client.getManyAndTouch(keys, 0);
        touched.forEach((key, value) -> assertEquals(values.get(key), value));
        keys.retainAll(touched.keySet());
        return keys;
    }
}
