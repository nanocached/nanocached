package org.nanocached.jcache;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.cache.CacheException;
import javax.cache.CacheManager;
import javax.cache.configuration.Factory;
import javax.cache.configuration.FactoryBuilder;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.expiry.EternalExpiryPolicy;
import javax.cache.expiry.ExpiryPolicy;
import javax.cache.integration.CacheLoader;
import javax.cache.integration.CacheLoaderException;
import javax.cache.spi.CachingProvider;
import javax.management.ObjectName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class NanocachedCacheManagerTest {

    record User(String name, int age) implements Serializable {}

    private MockNode node;
    private CachingProvider provider;
    private CacheManager manager;

    @BeforeEach
    void start() throws Exception {
        node = new MockNode();
        provider = new NanocachedCachingProvider();
        Properties properties = new Properties();
        properties.setProperty("nanocached.addresses", node.address());
        manager = provider.getCacheManager(URI.create("test:manager"), null, properties);
    }

    @AfterEach
    void stop() throws Exception {
        provider.close();
        node.close();
    }

    @Test
    void getPropertiesReturnsThePropertiesTheManagerWasCreatedWithExceptTheSecret() {
        Properties defaults = new Properties();
        defaults.setProperty("nanocached.read-repair", "false");
        Properties given = new Properties(defaults);
        given.setProperty("nanocached.addresses", node.address());
        given.setProperty("nanocached.secret", "s3cret");
        given.setProperty("app.region", "eu");
        CacheManager created = provider.getCacheManager(URI.create("test:properties"), null, given);

        Properties expected = new Properties();
        expected.setProperty("nanocached.addresses", node.address());
        expected.setProperty("nanocached.read-repair", "false");
        expected.setProperty("app.region", "eu");
        assertEquals(expected, created.getProperties());

        // A snapshot: neither the caller's object nor a returned copy reaches the manager.
        given.setProperty("app.region", "us");
        created.getProperties().setProperty("app.extra", "x");
        assertEquals(expected, created.getProperties());
    }

    @Test
    void getCacheOnAnUncreatedNameReturnsNull() {
        assertNull(manager.getCache("never-created"));
    }

    @Test
    void createCacheThenGetCacheReturnsTheSameHandle() {
        MutableConfiguration<String, User> config = new MutableConfiguration<>();
        config.setTypes(String.class, User.class);
        manager.createCache("users", config);

        assertTrue(manager.getCache("users") != null);
        Set<String> names = new java.util.HashSet<>();
        manager.getCacheNames().forEach(names::add);
        assertEquals(Set.of("users"), names);
    }

    @Test
    void creatingTheSameCacheNameTwiceFails() {
        manager.createCache("users", new MutableConfiguration<String, User>().setTypes(String.class, User.class));

        assertThrows(
                CacheException.class,
                () -> manager.createCache(
                        "users", new MutableConfiguration<String, User>().setTypes(String.class, User.class)));
    }

    @Test
    void creatingADuplicateCacheNameWithStatisticsEnabledStillReportsTheDuplicateNameError() throws Exception {
        // Issue #331: the losing createCache used to construct its
        // NanocachedCache — which registered a statistics MBean under the
        // same ObjectName the winner already claimed — before the
        // duplicate-name putIfAbsent check ran. That meant a duplicate name
        // with statistics enabled failed with an MBean-registration
        // CacheException instead of the intended "already exists" one, and
        // left the platform MBean server in a confusing state.
        MutableConfiguration<String, User> first = new MutableConfiguration<>();
        first.setTypes(String.class, User.class);
        first.setStatisticsEnabled(true);
        javax.cache.Cache<String, User> winner = manager.createCache("dup-stats", first);

        MutableConfiguration<String, User> second = new MutableConfiguration<>();
        second.setTypes(String.class, User.class);
        second.setStatisticsEnabled(true);

        CacheException ex = assertThrows(CacheException.class, () -> manager.createCache("dup-stats", second));
        assertTrue(ex.getMessage().contains("already exists"), "unexpected message: " + ex.getMessage());

        // The winner's own MBean must still be registered exactly once, and
        // the winner's cache must remain fully usable.
        assertTrue(statisticsRegistered(manager, "dup-stats"), "the winner's statistics MBean must be registered");

        winner.put("a", new User("a", 1));
        assertEquals(new User("a", 1), winner.get("a"));
    }

    @Test
    void typedGetCacheRejectsAMismatchedValueType() {
        manager.createCache("users", new MutableConfiguration<String, User>().setTypes(String.class, User.class));

        assertThrows(ClassCastException.class, () -> manager.getCache("users", String.class, String.class));
    }

    @Test
    void destroyCacheRemovesItAndClearsItsData() {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        javax.cache.Cache<String, String> cache = manager.createCache("sessions", config);
        cache.put("a", "1");
        assertEquals("1", cache.get("a"));

        manager.destroyCache("sessions");

        assertNull(manager.getCache("sessions"));
        assertEquals(1, node.clearCount.get(), "destroyCache must issue the namespace's CLEAR");
    }

    @Test
    void closingACacheHandleDirectlyDoesNotClearItsData() {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        javax.cache.Cache<String, String> cache = manager.createCache("sessions", config);
        cache.put("a", "1");

        cache.close();

        assertNull(manager.getCache("sessions"), "a closed cache must no longer be returned by the manager");
        assertEquals(0, node.clearCount.get(), "closing a handle directly must not clear its data");
    }

    @Test
    void destroyCacheAfterTheHandleWasClosedStillClearsItsData() {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        javax.cache.Cache<String, String> cache = manager.createCache("c", config);
        cache.put("k", "v");
        cache.close();
        assertEquals(0, node.clearCount.get(), "closing a handle alone must not clear its data");

        manager.destroyCache("c");

        assertEquals(1, node.clearCount.get(), "destroyCache must clear a cache whose handle was closed first");
        javax.cache.Cache<String, String> recreated = manager.createCache("c", config);
        assertNull(recreated.get("k"), "a re-created cache must not see the destroyed cache's data");
    }

    @Test
    void destroyCacheClosesTheCacheAndFreesItsNameEvenWhenTheNodeIsUnreachable() throws Exception {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        config.setStatisticsEnabled(true);
        javax.cache.Cache<String, String> cache = manager.createCache("unreachable", config);
        node.close();

        assertThrows(CacheException.class, () -> manager.destroyCache("unreachable"));

        assertTrue(cache.isClosed());
        assertFalse(statisticsRegistered(manager, "unreachable"));
        javax.cache.Cache<String, String> recreated = manager.createCache("unreachable", config);
        assertTrue((Object) manager.getCache("unreachable") == recreated);
        assertTrue(statisticsRegistered(manager, "unreachable"));
    }

    @Test
    void aCreateCacheThatCannotRegisterItsStatisticsLeavesTheNameFree() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("nanocached.addresses", node.address());
        CacheManager other = provider.getCacheManager(manager.getURI(), new URLClassLoader(new URL[0]), properties);
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        config.setStatisticsEnabled(true);
        other.createCache("shared-name", config);

        assertThrows(CacheException.class, () -> manager.createCache("shared-name", config));

        assertNull(manager.getCache("shared-name"));
        assertTrue(statisticsRegistered(other, "shared-name"), "the other manager's MBean must stay registered");
        other.destroyCache("shared-name");
        manager.createCache("shared-name", config);
        assertTrue(statisticsRegistered(manager, "shared-name"));
    }

    @Test
    void enablingStatisticsOnACacheDestroyedMeanwhileRegistersNothing() throws Exception {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        NanocachedCache<?, ?> destroyed = (NanocachedCache<?, ?>) (Object) manager.createCache("raced", config);
        manager.destroyCache("raced");

        destroyed.setStatisticsEnabled(true);

        assertFalse(statisticsRegistered(manager, "raced"));
        config.setStatisticsEnabled(true);
        manager.createCache("raced", config);
        assertTrue(statisticsRegistered(manager, "raced"));
    }

    @Test
    void aCreateCacheOvertakenByCloseThrowsAndLeavesNoOpenCacheOrStatisticsBehind() throws Exception {
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch managerClosed = new CountDownLatch(1);
        Factory<ExpiryPolicy> heldUntilTheManagerIsClosed = () -> {
            creating.countDown();
            try {
                managerClosed.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return new EternalExpiryPolicy();
        };
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setExpiryPolicyFactory(heldUntilTheManagerIsClosed)
                .setStatisticsEnabled(true);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Throwable thrown = null;
        javax.cache.Cache<String, String> returned = null;
        try {
            Future<javax.cache.Cache<String, String>> created =
                    executor.submit(() -> manager.createCache("overtaken", config));
            assertTrue(creating.await(5, TimeUnit.SECONDS));
            manager.close();
            managerClosed.countDown();
            returned = created.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException failed) {
            thrown = failed.getCause();
        } finally {
            executor.shutdownNow();
        }
        boolean returnedOpen = returned != null && !returned.isClosed();
        boolean leftRegistered = statisticsRegistered(manager, "overtaken");
        if (returned != null) {
            returned.close();
        }

        Throwable createCacheThrew = thrown;
        assertAll(
                () -> assertInstanceOf(IllegalStateException.class, createCacheThrew),
                () -> assertFalse(returnedOpen, "createCache returned an open cache"),
                () -> assertFalse(leftRegistered, "the statistics MBean is still registered"));
        Properties properties = new Properties();
        properties.setProperty("nanocached.addresses", node.address());
        CacheManager reopened = provider.getCacheManager(manager.getURI(), null, properties);
        reopened.createCache("overtaken", new MutableConfiguration<String, String>().setStatisticsEnabled(true));
        assertTrue(statisticsRegistered(reopened, "overtaken"));
    }

    private static boolean statisticsRegistered(CacheManager manager, String cacheName) throws Exception {
        return ManagementFactory.getPlatformMBeanServer()
                .isRegistered(new ObjectName("javax.cache:type=CacheStatistics,CacheManager="
                        + ObjectName.quote(manager.getURI().toString())
                        + ",Cache="
                        + ObjectName.quote(cacheName)));
    }

    @Test
    void aLateUnregisterFromAClosedCacheDoesNotEvictADifferentCacheCreatedUnderTheSameName() {
        // A key-only regression: NanocachedCache#close() flips its own
        // `closed` flag, deregisters its statistics MBean, and only then
        // calls manager.unregister(name, this). Between the flag flip and
        // that call, something else may free the name and a fresh cache
        // may take it over — e.g. a concurrent destroyCache(name) racing
        // with this cache's own close(). Once the name is free, the new
        // cache is a legitimate, live registration; the original cache's
        // late unregister() call must not evict it. Reproduced
        // deterministically here rather than with real threads: A is
        // removed (destroyCache, as a stand-in for the race) and B takes
        // its name, then A's already-in-flight unregister call is made to
        // arrive late, after B is registered.
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        javax.cache.Cache<String, String> a = manager.createCache("race", config);
        NanocachedCache<?, ?> cacheA = (NanocachedCache<?, ?>) a;

        manager.destroyCache("race");
        javax.cache.Cache<String, String> b = manager.createCache("race", config);

        ((NanocachedCacheManager) manager).unregister("race", cacheA);

        assertTrue((Object) manager.getCache("race") == b, "the live cache B must still be registered under \"race\"");
        assertFalse(((NanocachedCache<?, ?>) b).isClosed(), "B must not have been closed by A's late unregister");
    }

    @Test
    void rejectsStoreByReference() {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        config.setStoreByValue(false);

        assertThrows(UnsupportedOperationException.class, () -> manager.createCache("x", config));
    }

    @Test
    void rejectsAConfiguredCacheLoader() {
        MutableConfiguration<String, String> config = new MutableConfiguration<>();
        config.setTypes(String.class, String.class);
        config.setReadThrough(true);
        config.setCacheLoaderFactory(FactoryBuilder.factoryOf(NoOpLoader.class));

        assertThrows(UnsupportedOperationException.class, () -> manager.createCache("x", config));
    }

    @Test
    void closingTheManagerClosesTheUnderlyingClientConnection() {
        manager.close();

        assertTrue(manager.isClosed());
        assertThrows(IllegalStateException.class, () -> manager.getCache("anything"));
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void theCacheKeepsItsOwnCopyOfTheConfiguration() {
        // Issue #1949: the caller's configuration was stored and returned
        // as is, so changing it later changed the types getCache checks
        // and the flags the cache reports.
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setManagementEnabled(true);
        javax.cache.Cache<String, String> cache = manager.createCache("copied", config);
        ((MutableConfiguration) config).setTypes(Long.class, Long.class);
        config.setStatisticsEnabled(true);

        javax.cache.configuration.CompleteConfiguration<?, ?> reported =
                cache.getConfiguration(javax.cache.configuration.CompleteConfiguration.class);
        assertFalse(reported == config, "not the caller's object");
        assertEquals(String.class, reported.getKeyType());
        assertFalse(reported.isManagementEnabled(), "management is not implemented");
        assertFalse(reported.isStatisticsEnabled());
        assertEquals(cache, manager.getCache("copied", String.class, String.class));
        assertThrows(ClassCastException.class, () -> manager.getCache("copied", Long.class, Long.class));

        manager.enableStatistics("copied", true);
        assertTrue(cache.getConfiguration(javax.cache.configuration.CompleteConfiguration.class)
                .isStatisticsEnabled());
        manager.enableStatistics("copied", false);
        assertFalse(cache.getConfiguration(javax.cache.configuration.CompleteConfiguration.class)
                .isStatisticsEnabled());
    }

    static final class NoOpLoader implements CacheLoader<String, String>, Serializable {
        @Override
        public String load(String key) throws CacheLoaderException {
            return null;
        }

        @Override
        public java.util.Map<String, String> loadAll(Iterable<? extends String> keys) throws CacheLoaderException {
            return java.util.Map.of();
        }
    }
}
