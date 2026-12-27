package org.nanocached.jcache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.management.ManagementFactory;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.cache.CacheException;
import javax.cache.CacheManager;
import javax.cache.Caching;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.spi.CachingProvider;
import javax.management.MBeanServer;
import javax.management.MBeanServerDelegate;
import javax.management.MBeanServerNotification;
import javax.management.NotificationFilter;
import javax.management.NotificationListener;
import javax.management.ObjectName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Discovery and {@link CacheManager} identity — the SPI half of issue #118, verified through {@link
 * Caching}, the JCache consumption API itself (not by constructing {@link
 * NanocachedCachingProvider} directly).
 */
class NanocachedCachingProviderTest {

    private MockNode node;

    @BeforeEach
    void start() throws Exception {
        node = new MockNode();
    }

    @AfterEach
    void stop() throws Exception {
        node.close();
    }

    private Properties propertiesFor(MockNode node) {
        Properties properties = new Properties();
        properties.setProperty("nanocached.addresses", node.address());
        return properties;
    }

    @Test
    void isDiscoverableViaTheStandardServiceLoaderMechanism() {
        CachingProvider provider = Caching.getCachingProvider();
        assertTrue(
                provider instanceof NanocachedCachingProvider,
                "expected the ServiceLoader to find NanocachedCachingProvider, got " + provider.getClass());
    }

    @Test
    void rejectsAnUnknownNanocachedProperty() {
        CachingProvider provider = new NanocachedCachingProvider();
        Properties properties = new Properties();
        properties.setProperty("nanocached.addresses", "127.0.0.1:1");
        properties.setProperty("nanocached.tsl", "true");
        properties.setProperty("other.setting", "left alone");
        CacheException error = assertThrows(
                CacheException.class, () -> provider.getCacheManager(URI.create("test:typo"), null, properties));
        assertTrue(error.getMessage().contains("nanocached.tsl"), error.getMessage());
        assertFalse(error.getMessage().contains("other.setting"), error.getMessage());
    }

    @Test
    void rejectsAnUnknownPropertyEvenWhenAManagerForTheUriAlreadyExists() {
        // The check used to live in connect(), which a repeat call for a URI
        // whose manager exists never reaches: the typo was accepted quietly.
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            URI uri = URI.create("test:typo-on-repeat");
            ClassLoader classLoader = getClass().getClassLoader();
            CacheManager first = provider.getCacheManager(uri, classLoader, propertiesFor(node));

            Properties mistyped = propertiesFor(node);
            mistyped.setProperty("nanocached.tsl", "true");
            CacheException error =
                    assertThrows(CacheException.class, () -> provider.getCacheManager(uri, classLoader, mistyped));
            assertTrue(error.getMessage().contains("nanocached.tsl"), error.getMessage());

            // The existing manager is untouched and still returned for
            // well-formed properties.
            assertFalse(first.isClosed());
            assertSame(first, provider.getCacheManager(uri, classLoader, propertiesFor(node)));
        }
    }

    @Test
    void requiresAddressesInProperties() {
        CachingProvider provider = new NanocachedCachingProvider();
        CacheException error = assertThrows(
                CacheException.class,
                () -> provider.getCacheManager(URI.create("test:no-addresses"), null, new Properties()));
        assertTrue(error.getMessage().contains("nanocached.addresses"), error.getMessage());
    }

    @Test
    void clientReliabilityOptionsAreParsedAndForwarded() {
        // Regression (pass-7 audit): the provider used to forward only
        // tls/ca/compress/compression-threshold. Setting the reliability
        // options proves they are parsed (Boolean/Long/Duration) and
        // forwarded to Options without error — a bad property name or a
        // parse slip would throw out of connect() and fail getCacheManager.
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            Properties properties = propertiesFor(node);
            properties.setProperty("nanocached.fire-and-forget-replicas", "true");
            properties.setProperty("nanocached.read-repair", "true");
            properties.setProperty("nanocached.reconnect-cooldown-millis", "2000");
            properties.setProperty("nanocached.read-hedge-after-millis", "50");

            CacheManager manager = provider.getCacheManager(URI.create("test:reliability-options"), null, properties);
            assertTrue(!manager.isClosed());
        }
    }

    @Test
    void theSameUriAndClassLoaderReturnTheSameManager() {
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            URI uri = URI.create("test:identity");
            ClassLoader classLoader = getClass().getClassLoader();
            CacheManager first = provider.getCacheManager(uri, classLoader, propertiesFor(node));
            CacheManager second = provider.getCacheManager(uri, classLoader, propertiesFor(node));
            assertSame(first, second);
        }
    }

    @Test
    void aDifferentUriReturnsADifferentManager() throws Exception {
        try (CachingProvider provider = new NanocachedCachingProvider();
                MockNode other = new MockNode()) {
            ClassLoader classLoader = getClass().getClassLoader();
            CacheManager first = provider.getCacheManager(URI.create("test:a"), classLoader, propertiesFor(node));
            CacheManager second = provider.getCacheManager(URI.create("test:b"), classLoader, propertiesFor(other));
            assertNotSame(first, second);
        }
    }

    @Test
    void closingTheProviderClosesEveryManagerItHandedOut() {
        CachingProvider provider = new NanocachedCachingProvider();
        CacheManager manager = provider.getCacheManager(URI.create("test:close-all"), null, propertiesFor(node));
        assertTrue(!manager.isClosed());

        provider.close();

        assertTrue(manager.isClosed());
    }

    @Test
    void aManagerCreatedWhileTheProviderClosesStaysKnownToTheProvider() throws Exception {
        CachingProvider provider = Caching.getCachingProvider();
        URI uri = URI.create("test:created-during-close");
        Properties properties = propertiesFor(node);
        provider.getCacheManager(uri, null, properties)
                .createCache("stats", new MutableConfiguration<String, String>().setStatisticsEnabled(true));

        ObjectName statisticsOfTheManager = new ObjectName(
                "javax.cache:type=CacheStatistics,CacheManager=" + ObjectName.quote(uri.toString()) + ",*");
        NotificationFilter unregistrationOfTheStatistics =
                notification -> MBeanServerNotification.UNREGISTRATION_NOTIFICATION.equals(notification.getType())
                        && statisticsOfTheManager.apply(((MBeanServerNotification) notification).getMBeanName());
        List<CacheManager> createdDuringClose = new ArrayList<>();
        NotificationListener askForTheManagerAgain =
                (notification, handback) -> createdDuringClose.add(provider.getCacheManager(uri, null, properties));
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        server.addNotificationListener(
                MBeanServerDelegate.DELEGATE_NAME, askForTheManagerAgain, unregistrationOfTheStatistics, null);
        try {
            provider.close();
        } finally {
            server.removeNotificationListener(MBeanServerDelegate.DELEGATE_NAME, askForTheManagerAgain);
        }

        assertEquals(1, createdDuringClose.size());
        CacheManager created = createdDuringClose.get(0);
        try {
            assertTrue(
                    created.isClosed() || provider.getCacheManager(uri, null, properties) == created,
                    "a manager that close() left open must still be the one the provider returns");
            provider.close();
            assertTrue(created.isClosed(), "the next close() must close a manager that the first one left open");
        } finally {
            created.close();
            provider.close();
        }
    }

    @Test
    void aRequestForANewManagerAfterCloseCreatesAFreshOne() {
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            URI uri = URI.create("test:reopen");
            CacheManager first = provider.getCacheManager(uri, null, propertiesFor(node));
            first.close();

            CacheManager second = provider.getCacheManager(uri, null, propertiesFor(node));
            assertNotSame(first, second);
            assertTrue(!second.isClosed());
        }
    }

    @Test
    void racingRequestsForTheSameKeyConvergeOnOneManagerAndCloseEveryLosingClient() throws Exception {
        // issue #192: the blocking connect must run outside
        // ConcurrentHashMap#compute — otherwise every racer would
        // effectively serialize behind that key's bucket lock. Racing
        // several threads for the same (uri, classLoader) instead lets
        // each dial its own client concurrently; only one may end up
        // backing the manager everyone gets back, and every other
        // racer's client must be closed rather than leaked.
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            URI uri = URI.create("test:race");
            ClassLoader classLoader = getClass().getClassLoader();
            int racers = 8;
            ExecutorService pool = Executors.newFixedThreadPool(racers);
            try {
                CountDownLatch ready = new CountDownLatch(racers);
                CountDownLatch go = new CountDownLatch(1);
                List<Future<CacheManager>> futures = new ArrayList<>();
                for (int i = 0; i < racers; i++) {
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        go.await();
                        return provider.getCacheManager(uri, classLoader, propertiesFor(node));
                    }));
                }
                ready.await();
                go.countDown();

                Set<CacheManager> managers = new HashSet<>();
                for (Future<CacheManager> future : futures) {
                    managers.add(future.get(10, TimeUnit.SECONDS));
                }

                assertEquals(1, managers.size(), "every racer must converge on the same manager");
                // A losing client's close() call returns once it has shut
                // its own socket down, but the mock node's server thread
                // still needs a moment to observe the resulting EOF and
                // decrement liveConnectionCount — bounded poll rather than
                // asserting immediately. Only the winner's connection
                // stays open in the end, however many raced.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (node.liveConnectionCount.get() != 1 && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals(1, node.liveConnectionCount.get(), "every losing client must be closed, not leaked");
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void aLateForgetFromAClosedManagerDoesNotEvictADifferentManagerRegisteredUnderTheSameKey() {
        // A key-only regression at the provider level: NanocachedCacheManager
        // #close() flips its own `closed` flag, then runs cleanup that
        // includes real network I/O (closing the client) before finally
        // calling provider.forget(uri, classLoader, this). Between the flag
        // flip and that call, another thread may already have noticed
        // isClosed() and installed a fresh manager under the same (uri,
        // classLoader) key (see getCacheManager's compute() above, which
        // replaces a closed entry by identity, not by removing it first).
        // The original manager's late forget() call must not evict that
        // fresh, live manager. Reproduced deterministically: `first` is
        // closed for real (which correctly forgets itself), `second` takes
        // over the key, and then `first`'s already-in-flight forget call is
        // made to arrive late, after `second` is registered.
        NanocachedCachingProvider provider = new NanocachedCachingProvider();
        try {
            URI uri = URI.create("test:late-forget");
            ClassLoader classLoader = getClass().getClassLoader();
            NanocachedCacheManager first =
                    (NanocachedCacheManager) provider.getCacheManager(uri, classLoader, propertiesFor(node));
            first.close();

            NanocachedCacheManager second =
                    (NanocachedCacheManager) provider.getCacheManager(uri, classLoader, propertiesFor(node));
            assertNotSame(first, second);
            assertTrue(!second.isClosed());

            provider.forget(uri, classLoader, first);

            assertSame(
                    second,
                    provider.getCacheManager(uri, classLoader, propertiesFor(node)),
                    "the live manager must still be registered under the key");
            assertTrue(!second.isClosed(), "the live manager must not have been closed by first's late forget");
        } finally {
            provider.close();
        }
    }

    @Test
    void malformedAddressesFailWithACacheExceptionNamingTheOffendingEntry() {
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            for (String bad : new String[] {
                "localhost",
                "localhost:",
                ":8357",
                "localhost:abc",
                "localhost:0",
                "localhost:70000",
                "127.0.0.1:8357,localhost"
            }) {
                Properties properties = new Properties();
                properties.setProperty("nanocached.addresses", bad);
                CacheException error = assertThrows(
                        CacheException.class,
                        () -> provider.getCacheManager(URI.create("test:bad-address"), null, properties),
                        bad);
                assertTrue(error.getMessage().contains("nanocached.addresses"), error.getMessage());
            }
        }
    }

    @Test
    void theBareNoArgGetCacheManagerUsesEmptyDefaultPropertiesAndSoHasNoAddresses() {
        // This adapter only reads connection settings from the Properties
        // passed explicitly to getCacheManager(uri, classLoader,
        // properties); it never parses the URI as a config-file pointer
        // (documented scope cut). getDefaultProperties() is therefore
        // always empty, so the true no-arg convenience call always fails
        // fast unless the caller supplies properties some other way.
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            assertNotNull(provider.getDefaultURI());
            assertThrows(CacheException.class, provider::getCacheManager);
        }
    }

    // ── properties are validated and reported by name ───────────────

    @Test
    void aPropertyThatCannotBeParsedFailsWithACacheExceptionNamingIt() {
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            Properties threshold = propertiesFor(node);
            threshold.setProperty("nanocached.compression-threshold", "abc");
            CacheException error = assertThrows(
                    CacheException.class,
                    () -> provider.getCacheManager(URI.create("test:bad-threshold"), null, threshold));
            assertTrue(error.getMessage().contains("nanocached.compression-threshold"), error.getMessage());

            Properties hedge = propertiesFor(node);
            hedge.setProperty("nanocached.read-hedge-after-millis", "0");
            error = assertThrows(
                    CacheException.class, () -> provider.getCacheManager(URI.create("test:bad-hedge"), null, hedge));
            assertTrue(error.getMessage().contains("nanocached.read-hedge-after-millis"), error.getMessage());
        }
    }

    @Test
    void aBooleanPropertyAcceptsOnlyTrueOrFalse() {
        // Boolean.parseBoolean("yes") is false, so nanocached.tls=yes used
        // to connect in plaintext without a word.
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            Properties properties = propertiesFor(node);
            properties.setProperty("nanocached.tls", "yes");
            CacheException error = assertThrows(
                    CacheException.class, () -> provider.getCacheManager(URI.create("test:tls-yes"), null, properties));
            assertTrue(error.getMessage().contains("nanocached.tls"), error.getMessage());
        }
    }

    @Test
    void aZeroReconnectCooldownDisablesTheCooldown() throws Exception {
        // The SDK reads Duration.ZERO as "use the default"; the Boot
        // starter routes a zero through disableReconnectCooldown(), and so
        // does this provider now.
        try (CachingProvider provider = new NanocachedCachingProvider()) {
            Properties properties = propertiesFor(node);
            properties.setProperty("nanocached.reconnect-cooldown-millis", "0");
            CacheManager manager = provider.getCacheManager(URI.create("test:zero-cooldown"), null, properties);
            java.lang.reflect.Field clientField = NanocachedCacheManager.class.getDeclaredField("client");
            clientField.setAccessible(true);
            Object client = clientField.get(manager);
            java.lang.reflect.Field disabled = client.getClass().getDeclaredField("reconnectCooldownDisabled");
            disabled.setAccessible(true);
            assertTrue(disabled.getBoolean(client), "a zero cooldown must disable the cooldown");
        }
    }
}
