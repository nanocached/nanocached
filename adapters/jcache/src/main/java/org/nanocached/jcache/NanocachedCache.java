package org.nanocached.jcache;

import java.io.Closeable;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import javax.cache.Cache;
import javax.cache.CacheException;
import javax.cache.CacheManager;
import javax.cache.configuration.CacheEntryListenerConfiguration;
import javax.cache.configuration.Configuration;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.event.CacheEntryCreatedListener;
import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryEventFilter;
import javax.cache.event.CacheEntryListener;
import javax.cache.event.CacheEntryRemovedListener;
import javax.cache.event.CacheEntryUpdatedListener;
import javax.cache.event.EventType;
import javax.cache.expiry.Duration;
import javax.cache.expiry.ExpiryPolicy;
import javax.cache.integration.CompletionListener;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.EntryProcessorException;
import javax.cache.processor.EntryProcessorResult;
import javax.management.JMException;
import javax.management.ObjectName;
import org.nanocached.NanocachedClient;
import org.nanocached.NanocachedException;

/**
 * One JCache {@link Cache}, backed by one nanocached namespace (issue #118) — the cache name
 * <em>is</em> the namespace, {@link #clear()} is the namespace's {@code CLEAR}, and get/put/remove
 * are the SDK's namespaced get/set/delete.
 *
 * <p><b>Honest subset — what this cannot do:</b>
 *
 * <ul>
 *   <li>{@link #iterator()} always throws {@link UnsupportedOperationException}: the wire protocol
 *       has no key enumeration, so this cache cannot be listed;
 *   <li>{@link #invoke}/{@link #invokeAll} (entry processors) always throw {@link
 *       UnsupportedOperationException} — out of scope for this adapter;
 *   <li>read-through ({@code CacheLoader}) and write-through ({@code CacheWriter}) are rejected at
 *       {@link NanocachedCacheManager#createCache};
 *   <li>{@code getExpiryForUpdate()} returning {@code null} is supposed to mean "leave the current
 *       TTL unchanged", but the wire has no way to read a key's remaining TTL outside of {@code
 *       INCR}'s own response — a {@code null} update policy is treated as "no expiry" (eternal)
 *       instead, which is not faithful to the spec;
 *   <li>{@link CacheEntryListener}s only ever see mutations <em>this cache instance itself</em>
 *       performed — never another client/JVM's changes to the same namespace, and never {@code
 *       EXPIRED} events (server-side TTL expiry isn't observable). {@link #put}'s update branch and
 *       {@link #getAndPut}/{@link #getAndReplace}/{@link #getAndRemove}/3-argument {@link
 *       #replace(Object, Object, Object)}/{@link #remove(Object, Object)} fire {@code
 *       Updated}/{@code Removed} events with an accurate old value; the 2-argument {@link
 *       #replace(Object, Object)} fires {@code Updated} with the old value unavailable (a single
 *       CAS round trip, not a read-then-write); {@link #removeAll()} fires no per-entry events at
 *       all — enumerating what a bulk {@code CLEAR} actually removed would need a client-side key
 *       registry this adapter does not keep, so it behaves exactly like {@link #clear()}. {@link
 *       #put}, {@link #putAll} and the single-argument {@link #remove(Object)} and {@link
 *       #replace(Object, Object)} decode the previous value only when a listener is registered, and
 *       fire without an old value if it can no longer be deserialized rather than fail a write that
 *       has landed.
 * </ul>
 *
 * <p><b>{@code getAndPut}/{@code getAndReplace}/{@code getAndRemove}/ {@code replace(K,V,V)}/{@code
 * remove(K,V)} are genuinely atomic</b>, unlike the caveats {@code nanocached-spring} had to carry
 * before issue #141 shipped compare-and-set: each is a bounded compare-and-set retry loop (read the
 * current value and the digest it was read with, attempt the conditioned write, retry on a
 * concurrent change) — see {@link #casRetryDeadlineMillis}. The two-value-argument pair compares
 * the read value against the caller's {@code oldValue} with {@code equals()} (issue #186) — not a
 * digest of {@code oldValue}'s own re-serialized form, which would reject a value that is {@code
 * equals()}-equal but not canonically serialized (a {@code HashMap} built in a different insertion
 * order, a type with transient state, ...).
 */
final class NanocachedCache<K, V> implements Cache<K, V> {

    /**
     * Bound on how long the {@code getAnd*}/{@code replace(K,V,V)}/ {@code remove(K,V)}
     * compare-and-set loops keep retrying when the value keeps changing between the read and the
     * conditioned write — see the class doc. A loop that is still losing the race when this much
     * time has passed fails with {@link CacheException} rather than falling back to an
     * unconditional write or delete: four writers on one key exhausted a fixed budget of ten
     * attempts in ordinary use, and the fallback then returned the same "previous value" to more
     * than one caller and let a {@code getAndRemove} hand out a value it had not removed. JSR-107
     * specifies these operations as atomic, so the only honest outcomes are the atomic one and a
     * loud failure. Package-private and mutable only so a test can shorten it.
     */
    static volatile long casRetryDeadlineMillis = 5_000;

    /**
     * Longest pause between two attempts of a CAS loop; the pause starts at tens of microseconds
     * and doubles, so a brief collision retries at once and a sustained one stops spinning.
     */
    private static final long CAS_BACKOFF_MAX_NANOS = 2_000_000;

    /**
     * One run of a compare-and-set loop: counts attempts, pauses between them, and enforces {@link
     * #casRetryDeadlineMillis}.
     */
    private static final class CasLoop {
        private final String operation;
        private final Object key;
        private final long started = System.nanoTime();
        private int attempts;

        CasLoop(String operation, Object key) {
            this.operation = operation;
            this.key = key;
        }

        /** Called after an attempt lost the race: pauses, or gives up. */
        void lostTheRace() {
            attempts++;
            long elapsedNanos = System.nanoTime() - started;
            if (elapsedNanos > TimeUnit.MILLISECONDS.toNanos(casRetryDeadlineMillis)) {
                throw new CacheException("nanocached-jcache: "
                        + operation
                        + " on key "
                        + key
                        + " gave up after "
                        + attempts
                        + " attempts over "
                        + TimeUnit.NANOSECONDS.toMillis(elapsedNanos)
                        + " ms: the stored value kept changing between the read and the compare-and-set");
            }
            long pause = Math.min(CAS_BACKOFF_MAX_NANOS, 20_000L << Math.min(attempts, 20));
            java.util.concurrent.locks.LockSupport.parkNanos(pause);
        }
    }

    /**
     * Bound on {@link #getAll} retrying the remainder of a batch that is still wrong-node after the
     * SDK's own {@code getManyBytes} built-in one bounded
     * refresh-and-retry (issue #415) — the same role {@link #casRetryDeadlineMillis} plays for the
     * CAS loops above: a ring that keeps moving under one batch for this long is pathological, so
     * this stays small and a batch still unresolved after it propagates instead of retrying
     * forever.
     */
    private static final int MAX_BULK_WRONG_NODE_RETRIES = 3;

    /**
     * Bound on {@link #removeAll(Set)}'s client-side concurrent fan-out (issue #415): the wire
     * protocol has no bulk-delete primitive — only single-key {@code delete}/{@code
     * deleteIfMatches} on {@link NanocachedClient.Namespace} — so this dispatches one {@link
     * #remove(Object)} per key concurrently rather than sequentially, the same pattern {@code
     * nanocached-django}'s {@code delete_many} (issue #233) and {@code nanocached-cache-manager}'s
     * {@code mdel} use. Sized to the same order of magnitude as the SDK's own per-frame batch bound
     * ({@code NanocachedClient.MAX_BATCH_KEYS}, 400 — private to that package, so not reusable
     * directly) rather than launching one thread per key for an arbitrarily large key set: a fixed
     * pool this size caps in-flight delete RPCs at once, queuing the rest, however large the key
     * set.
     */
    private static final int MAX_CONCURRENT_REMOVES = 256;

    /**
     * How long an idle {@link #REMOVE_ALL_EXECUTOR} thread lingers before exiting. Short on
     * purpose: the pool is static, so without a timeout one large removeAll would leave up to
     * {@link #MAX_CONCURRENT_REMOVES} idle threads (each referencing this class's loader) alive for
     * the rest of the JVM — through every webapp redeploy.
     */
    private static final long REMOVE_ALL_IDLE_SECONDS = 2;

    /**
     * Shared, JVM-wide fan-out pool for {@link #removeAll(Set)} — daemon threads so it never blocks
     * JVM shutdown, lazily grown (a fixed-size pool only starts a thread when a task needs one) so
     * it costs nothing until first used, and with core-thread timeout so it drains back to zero
     * threads once removeAll traffic stops. Package-private for the tests.
     */
    static final ThreadPoolExecutor REMOVE_ALL_EXECUTOR = newRemoveAllExecutor();

    private static ThreadPoolExecutor newRemoveAllExecutor() {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                MAX_CONCURRENT_REMOVES,
                MAX_CONCURRENT_REMOVES,
                REMOVE_ALL_IDLE_SECONDS,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "nanocached-jcache-removeAll");
                    thread.setDaemon(true);
                    return thread;
                });
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    private static final long NO_EXPIRY = 0L;

    /** See <a href="https://nanocached.org/protocol.html#multi">m / o in the wire protocol</a>. */
    private static final long MAX_BATCH_REPLY_VALUE_BYTES = 16 * 1024 * 1024;

    private static final long MAX_VALUE_BYTES = 1024 * 1024;
    private static final int COMPRESSION_MARKER_BYTES = 1;

    private static final byte[] PRESENT_WITHOUT_VALUE = new byte[0];

    private final NanocachedCacheManager manager;
    private final String name;
    private final Wire namespace;

    /**
     * Resolves cached values' classes — the loader the manager was created with (a {@code
     * CachingProvider.getCacheManager(uri, classLoader, props)} argument), as JSR-107 asks. Never
     * {@code null}: when that argument is {@code null} the provider substitutes its {@code
     * getDefaultClassLoader()} (this adapter's own loader), so the thread-context fallback in
     * {@link ValueCodec#deserialize(byte[], ClassLoader)} is never reached from a cache.
     */
    private final ClassLoader classLoader;

    /**
     * The cache's own copy (issue #1949), made by {@code createCache}: never handed out, only
     * copied by {@link #getConfiguration}, and changed only by {@link #setStatisticsEnabled} and by
     * listener registration and deregistration, which keep its listener configurations equal to
     * {@code listeners}. Guarded by {@code this}.
     */
    private final MutableConfiguration<K, V> configuration;

    private final ExpiryPolicy expiryPolicy;
    private final CopyOnWriteArrayList<RegisteredListener<K, V>> listeners = new CopyOnWriteArrayList<>();
    private final NanocachedCacheStatistics statistics = new NanocachedCacheStatistics();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private ObjectName statisticsObjectName;

    NanocachedCache(
            NanocachedCacheManager manager,
            String name,
            NanocachedClient.Namespace namespace,
            MutableConfiguration<K, V> configuration) {
        this.manager = manager;
        this.name = name;
        this.namespace = new Wire(namespace);
        this.classLoader = manager.getClassLoader();
        this.configuration = configuration;
        this.expiryPolicy = configuration.getExpiryPolicyFactory().create();
        try {
            for (CacheEntryListenerConfiguration<K, V> listenerConfig :
                    configuration.getCacheEntryListenerConfigurations()) {
                addListener(listenerConfig, false);
            }
        } catch (RuntimeException | Error error) {
            closeResources();
            throw error;
        }
        // Issue #331: statistics-MBean registration is deferred to
        // NanocachedCacheManager.createCache, after it wins the
        // putIfAbsent race for this cache's name — registering it here
        // means a losing createCache call for a duplicate name registers
        // (or attempts to register) a JMX MBean before failing with
        // CacheException, an unrelated side effect on the losing race.
    }

    // ── reads ───────────────────────────────────────────────────────

    @Override
    public V get(K key) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        // An access-based ExpiryPolicy (issue #826) reads and refreshes the
        // TTL in one wire step: getAndTouch, not a read followed by a
        // full re-write — so a write landing between the two can no
        // longer be overwritten with the value this get observed, and the
        // value does not travel back to the node.
        Duration accessExpiry = expiryPolicy.getExpiryForAccess();
        Optional<byte[]> raw = accessExpiry == null
                ? namespace.getBytes(keyBytes)
                : namespace.getAndTouchBytes(keyBytes, touchTtlSeconds(accessExpiry));
        if (raw.isEmpty()) {
            statistics.recordMiss();
            return null;
        }
        statistics.recordHit();
        return decode(raw.get());
    }

    /**
     * One batched wire round trip per owner for every key (issue #152, completed in #160): the
     * SDK's positional {@code getManyBytes(byte[][])} carries {@link KeyCodec#toKeyBytes}'s output
     * verbatim, so {@code byte[]} keys and JDK-serialized fallback keys batch exactly like {@code
     * String} ones — there is no longer a "bulk-safe" subset that has to fall back to per-key
     * {@link #get}.
     *
     * <p>An access-based {@link ExpiryPolicy} makes the read refresh the TTL in the same wire step
     * (issue #871): {@code getManyAndTouchBytes} reads every key and replaces its TTL on the node,
     * one batched round trip per owner. Like a single {@link #get} (issue #826), the values do not
     * travel back to the node, and a write landing at the same time is never overwritten. {@code
     * getExpiryForAccess()} is a single fixed, cache-wide policy — every hit resolves to the exact
     * same outcome — so one TTL covers the whole batch: a positive duration sets it, an eternal one
     * removes it, and {@link Duration#ZERO} expires the hits as they are read. A key that is
     * missing is a miss and is not created.
     */
    @Override
    public Map<K, V> getAll(Set<? extends K> keys) {
        requireNotClosed();
        Objects.requireNonNull(keys, "keys");
        Map<K, V> result = new HashMap<>();
        if (keys.isEmpty()) {
            return result;
        }
        List<K> ordered = new ArrayList<>(keys);
        byte[][] wireKeys = new byte[ordered.size()][];
        for (int i = 0; i < ordered.size(); i++) {
            wireKeys[i] = KeyCodec.toKeyBytes(Objects.requireNonNull(ordered.get(i), "key"));
        }
        Duration accessExpiry = expiryPolicy.getExpiryForAccess();
        byte[][] raw;
        if (accessExpiry == null) {
            raw = getManyBytesResolvingWrongNode(namespace::getManyBytes, wireKeys, false);
        } else {
            long touchTtl = touchTtlSeconds(accessExpiry);
            raw = getManyBytesResolvingWrongNode(
                    pending -> namespace.getManyAndTouchBytes(pending, touchTtl), wireKeys, touchTtl == 0L);
        }

        for (int i = 0; i < ordered.size(); i++) {
            byte[] value = raw[i];
            if (value == null) {
                statistics.recordMiss();
                continue;
            }
            statistics.recordHit();
            result.put(ordered.get(i), decode(value));
        }
        return result;
    }

    /**
     * {@link NanocachedClient.Namespace#getManyBytes(byte[][])}, but a ring change mid-batch (issue
     * #415) no longer discards the keys that DID resolve: {@link
     * NanocachedException.PartialWrongNodeRaw} carries every value that resolved plus the positions
     * that didn't, so this retries only that remainder — bounded by {@link
     * #MAX_BULK_WRONG_NODE_RETRIES} — splicing each round's newly resolved values back into their
     * original positions. Single-key {@link #get} gets "one ring change doesn't lose data" for free
     * from the SDK's own transparent {@code withWrongNodeRetry}; the bulk primitive has already
     * spent its one built-in refresh-and-retry by the time it throws, so this does the equivalent
     * at the adapter layer instead of just letting the exception propagate and throwing away an
     * otherwise-successful batch.
     *
     * <p>Issue #439: {@link NanocachedException.PartialConnectionLostRaw} gets the same "don't
     * discard the already-resolved data" treatment, but not the same bounded, repeat-until-resolved
     * loop as the wrong-node case — a stale ring view is something retrying can be expected to fix
     * on a subsequent attempt, but by the time this method sees a {@code PartialConnectionLostRaw}
     * the SDK has already tried the failing chunk twice (its own original attempt plus one internal
     * reconnect-and-retry, see {@code applyReconnecting} in {@code NanocachedClient}) and failed
     * both times, so there is no reason to expect a third or fourth attempt to behave differently.
     * This method therefore makes exactly one direct follow-up call for the remainder named by
     * {@code unresolvedIndices} — not another trip through the {@code for} loop's wrong-node budget
     * — and either merges its result and returns, or reports the second failure as the {@link
     * CacheException} every operation declares, so a genuine failure is never silently reported as
     * a set of misses. The follow-up is one more round of the same loop (gated by {@code
     * connectionRetried}, not by {@link #MAX_BULK_WRONG_NODE_RETRIES}), so what it throws is
     * handled like any round's outcome: a remainder that meets a ring change goes on through the
     * wrong-node branch with its resolved values kept, instead of escaping as the SDK's raw partial
     * exception with those values discarded.
     *
     * <p>A whole-batch {@link NanocachedException.WrongNode} (no per-key outcome attached) is
     * retried like {@link #putAll}'s, under the same budget.
     *
     * <p>{@code fetch} is the batched read itself — a plain {@code getManyBytes}, or (issue #871)
     * {@code getManyAndTouchBytes} under an access-based policy; both throw the same partial
     * outcomes, and a touch is idempotent, so retrying the remainder is as safe as for a plain read
     * — with one exception, {@code expiring}: a batched touch with a zero TTL (an access expiry of
     * {@code Duration.ZERO}) expires every key it finds, and the SDK's {@code
     * PartialConnectionLostRaw} for it lists as unresolved the keys of a frame that was sent and
     * whose connection was then lost, keys the node may well have expired already. Fetching them
     * again would ask for values the first frame consumed and report them as misses, so an expiring
     * batch makes no follow-up on a connection failure: the failure propagates with the values
     * resolved so far on it. The wrong-node remainder is still retried — a {@code W} key was not
     * applied anywhere.
     */
    private byte[][] getManyBytesResolvingWrongNode(
            UnaryOperator<byte[][]> fetch, byte[][] wireKeys, boolean expiring) {
        byte[][] result = new byte[wireKeys.length][];
        int[] positions = identityPositions(wireKeys.length);
        byte[][] pending = wireKeys;
        boolean connectionRetried = false;
        for (int attempt = 0; ; attempt++) {
            try {
                byte[][] values = fetch.apply(pending);
                for (int i = 0; i < positions.length; i++) {
                    result[positions[i]] = values[i];
                }
                return result;
            } catch (NanocachedException.PartialWrongNodeRaw partial) {
                for (int i = 0; i < positions.length; i++) {
                    result[positions[i]] = partial.partialValues[i];
                }
                if (attempt >= MAX_BULK_WRONG_NODE_RETRIES) {
                    throw Wire.failure(partial);
                }
                Remainder remainder = Remainder.of(positions, pending, partial.unresolvedIndices);
                positions = remainder.positions;
                pending = remainder.pending;
            } catch (NanocachedException.WrongNode error) {
                if (attempt >= MAX_BULK_WRONG_NODE_RETRIES) {
                    throw Wire.failure(error);
                }
            } catch (NanocachedException.PartialConnectionLostRaw partial) {
                for (int i = 0; i < positions.length; i++) {
                    result[positions[i]] = partial.partialValues[i];
                }
                if (connectionRetried || expiring) {
                    throw Wire.failure(partial);
                }
                connectionRetried = true;
                Remainder remainder = Remainder.of(positions, pending, partial.unresolvedIndices);
                positions = remainder.positions;
                pending = remainder.pending;
            }
        }
    }

    /** The keys of a batch still unresolved after one round, with the positions they came from. */
    private record Remainder(int[] positions, byte[][] pending) {
        static Remainder of(int[] positions, byte[][] pending, int[] unresolved) {
            int[] nextPositions = new int[unresolved.length];
            byte[][] nextPending = new byte[unresolved.length][];
            for (int i = 0; i < unresolved.length; i++) {
                nextPositions[i] = positions[unresolved[i]];
                nextPending[i] = pending[unresolved[i]];
            }
            return new Remainder(nextPositions, nextPending);
        }
    }

    private static int[] identityPositions(int n) {
        int[] positions = new int[n];
        for (int i = 0; i < n; i++) {
            positions[i] = i;
        }
        return positions;
    }

    @Override
    public boolean containsKey(K key) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        return namespace.getBytes(KeyCodec.toKeyBytes(key)).isPresent();
    }

    /**
     * {@code getExpiryForAccess()} is evaluated on every {@code get} — unlike the .NET adapter's
     * per-call sliding expiration, JCache's {@link ExpiryPolicy} is fixed per cache, so there is no
     * per-entry envelope to maintain: a non-null access policy just means touching the entry to
     * that fixed duration, which is all {@link #get} passes to {@code getAndTouch} (issue #826).
     */
    private static long touchTtlSeconds(Duration accessExpiry) {
        OptionalLong ttl = wireTtlSeconds(accessExpiry);
        if (ttl.isEmpty()) {
            // Duration.ZERO: access expires the entry at once — a touch with
            // a 0 TTL does exactly that (and still returns the value).
            return 0L;
        }
        // Eternal: the entry keeps no TTL, which a touch spells as removing it.
        return ttl.getAsLong() == NO_EXPIRY ? NanocachedClient.REMOVE_TTL : ttl.getAsLong();
    }

    // ── writes ──────────────────────────────────────────────────────

    @Override
    public void put(K key, V value) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        byte[] valueBytes = ValueCodec.serialize(value);

        Optional<NanocachedClient.CasEntry> existing = namespace.getWithToken(keyBytes);
        Duration expiry =
                existing.isPresent() ? expiryPolicy.getExpiryForUpdate() : expiryPolicy.getExpiryForCreation();
        OptionalLong ttl = wireTtlSeconds(expiry);
        if (ttl.isEmpty()) {
            // Issue #278: an update resolving to Duration.ZERO deletes the
            // entry just like remove()/getAndRemove()/getAndPut()'s own
            // TTL-zero branch do — so it must fire Removed the same way
            // they do, not silently.
            if (existing.isPresent()) {
                namespace.delete(keyBytes);
                statistics.recordRemove();
                fireRemovedFromBytes(key, existing.get().value());
            }
            return;
        }
        namespace.set(keyBytes, valueBytes, ttl.getAsLong());
        statistics.recordPut();
        if (existing.isPresent()) {
            fireUpdatedFromBytes(key, value, existing.get().value());
        } else {
            fireCreated(key, value);
        }
    }

    @Override
    public V getAndPut(K key, V value) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        byte[] valueBytes = ValueCodec.serialize(value);

        CasLoop loop = new CasLoop("getAndPut", key);
        while (true) {
            Optional<NanocachedClient.CasEntry> existing = namespace.getWithToken(keyBytes);
            if (existing.isEmpty()) {
                OptionalLong ttl = wireTtlSeconds(expiryPolicy.getExpiryForCreation());
                if (ttl.isEmpty()) {
                    statistics.recordMiss();
                    return null;
                }
                if (namespace.putIfAbsent(keyBytes, valueBytes, ttl.getAsLong())) {
                    statistics.recordMiss();
                    statistics.recordPut();
                    fireCreated(key, value);
                    return null;
                }
                loop.lostTheRace();
                continue;
            }
            V oldValue = decode(existing.get().value());
            OptionalLong ttl = wireTtlSeconds(expiryPolicy.getExpiryForUpdate());
            if (ttl.isEmpty()) {
                if (namespace.deleteIfMatches(keyBytes, existing.get().token())) {
                    statistics.recordHit();
                    statistics.recordRemove();
                    fireRemoved(key, oldValue);
                    return oldValue;
                }
                loop.lostTheRace();
                continue;
            }
            if (namespace.replace(keyBytes, existing.get().token(), valueBytes, ttl.getAsLong())) {
                statistics.recordHit();
                statistics.recordPut();
                fireUpdated(key, value, oldValue);
                return oldValue;
            }
            loop.lostTheRace();
        }
    }

    @Override
    public boolean putIfAbsent(K key, V value) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        byte[] valueBytes = ValueCodec.serialize(value);
        OptionalLong ttl = wireTtlSeconds(expiryPolicy.getExpiryForCreation());
        if (ttl.isEmpty()) {
            return false;
        }
        boolean stored = namespace.putIfAbsent(keyBytes, valueBytes, ttl.getAsLong());
        if (stored) {
            // JSR-107 (and its reference implementation): an absent key is
            // a miss and a put, a present one a hit.
            statistics.recordMiss();
            statistics.recordPut();
            fireCreated(key, value);
        } else {
            statistics.recordHit();
        }
        return stored;
    }

    @Override
    public boolean replace(K key, V oldValue, V newValue) {
        // Issue #186: JSR-107 specifies equals() semantics for the
        // comparison, not "byte-for-byte identical serialized form" — a
        // digest of ValueCodec.serialize(oldValue) compared against the
        // stored digest fails for a value that's equals()-equal but not
        // canonically serialized (HashMap/HashSet insertion order, a
        // transient field, ...), a silent no-op. Instead this reads the
        // current value and the digest it was read with — the same
        // bounded compare-and-set retry loop getAndPut/getAndReplace
        // use, see casRetryDeadlineMillis — compares with equals(), and only
        // then CASes on the digest that read actually observed.
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(oldValue, "oldValue");
        Objects.requireNonNull(newValue, "newValue");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        byte[] newValueBytes = ValueCodec.serialize(newValue);
        OptionalLong ttl = wireTtlSeconds(expiryPolicy.getExpiryForUpdate());

        CasLoop loop = new CasLoop("replace(key, oldValue, newValue)", key);
        while (true) {
            Optional<NanocachedClient.CasEntry> existing = namespace.getWithToken(keyBytes);
            if (existing.isEmpty()) {
                statistics.recordMiss();
                return false;
            }
            V currentValue = decode(existing.get().value());
            if (!oldValue.equals(currentValue)) {
                // A mapping exists, so this is a hit even though the value
                // differs (the reference implementation does the same).
                statistics.recordHit();
                return false;
            }
            if (ttl.isEmpty()) {
                if (namespace.deleteIfMatches(keyBytes, existing.get().token())) {
                    statistics.recordHit();
                    statistics.recordRemove();
                    fireRemoved(key, currentValue);
                    return true;
                }
                loop.lostTheRace();
                continue;
            }
            if (namespace.replace(keyBytes, existing.get().token(), newValueBytes, ttl.getAsLong())) {
                statistics.recordHit();
                statistics.recordPut();
                fireUpdated(key, newValue, currentValue);
                return true;
            }
            loop.lostTheRace();
        }
    }

    @Override
    public boolean replace(K key, V value) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        OptionalLong ttl = wireTtlSeconds(expiryPolicy.getExpiryForUpdate());
        if (ttl.isEmpty()) {
            // Issue #331: an update resolving to Duration.ZERO deletes the
            // entry just like put()/getAndPut()/replace(K,V,V) do (see the
            // #278 comment on put()) — so it must fire Removed the same
            // way they do, not silently. Unlike those methods, replace(K,V)
            // doesn't already hold a deserialized old value, so read it
            // here first.
            Optional<byte[]> existing = namespace.getBytes(keyBytes);
            boolean removed = namespace.delete(keyBytes);
            if (removed) {
                statistics.recordHit();
                statistics.recordRemove();
                existing.ifPresent(bytes -> fireRemovedFromBytes(key, bytes));
            } else {
                statistics.recordMiss();
            }
            return removed;
        }
        byte[] valueBytes = ValueCodec.serialize(value);
        boolean replaced = namespace.replaceIfPresent(keyBytes, valueBytes, ttl.getAsLong());
        if (replaced) {
            statistics.recordHit();
            statistics.recordPut();
            // No old value without an extra read — see the class doc's
            // "honest subset" list.
            fireUpdatedWithoutOldValue(key, value);
        } else {
            statistics.recordMiss();
        }
        return replaced;
    }

    @Override
    public V getAndReplace(K key, V value) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        byte[] valueBytes = ValueCodec.serialize(value);

        CasLoop loop = new CasLoop("getAndReplace", key);
        while (true) {
            Optional<NanocachedClient.CasEntry> existing = namespace.getWithToken(keyBytes);
            if (existing.isEmpty()) {
                statistics.recordMiss();
                return null;
            }
            V oldValue = decode(existing.get().value());
            OptionalLong ttl = wireTtlSeconds(expiryPolicy.getExpiryForUpdate());
            if (ttl.isEmpty()) {
                if (namespace.deleteIfMatches(keyBytes, existing.get().token())) {
                    statistics.recordHit();
                    statistics.recordRemove();
                    fireRemoved(key, oldValue);
                    return oldValue;
                }
                loop.lostTheRace();
                continue;
            }
            if (namespace.replace(keyBytes, existing.get().token(), valueBytes, ttl.getAsLong())) {
                statistics.recordHit();
                statistics.recordPut();
                fireUpdated(key, value, oldValue);
                return oldValue;
            }
            loop.lostTheRace();
        }
    }

    @Override
    public void putAll(Map<? extends K, ? extends V> map) {
        requireNotClosed();
        Objects.requireNonNull(map, "map");
        if (map.isEmpty()) {
            return;
        }
        List<K> keys = new ArrayList<>(map.size());
        List<V> values = new ArrayList<>(map.size());
        byte[][] wireKeys = new byte[map.size()][];
        byte[][] wireValues = new byte[map.size()][];
        int n = 0;
        for (Map.Entry<? extends K, ? extends V> entry : map.entrySet()) {
            K key = Objects.requireNonNull(entry.getKey(), "key");
            V value = Objects.requireNonNull(entry.getValue(), "value");
            keys.add(key);
            values.add(value);
            wireKeys[n] = KeyCodec.toKeyBytes(key);
            wireValues[n] = ValueCodec.serialize(value);
            n++;
        }

        byte[][] existing = readExistingValues(wireKeys);

        // Resolved TTL → the positions that share it. Insertion order is
        // kept so the groups' writes (and their listener events) follow
        // the caller's map iteration order group by group.
        Map<Long, List<Integer>> byTtl = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            boolean present = existing[i] != null;
            OptionalLong ttl =
                    wireTtlSeconds(present ? expiryPolicy.getExpiryForUpdate() : expiryPolicy.getExpiryForCreation());
            if (ttl.isEmpty()) {
                // Issue #278: same as put()'s equivalent branch above —
                // an update resolving to Duration.ZERO deletes the entry
                // and must fire Removed, not go silent.
                if (present) {
                    namespace.delete(wireKeys[i]);
                    statistics.recordRemove();
                    fireRemovedFromBytes(keys.get(i), existing[i]);
                }
                continue;
            }
            byTtl.computeIfAbsent(ttl.getAsLong(), ignored -> new ArrayList<>()).add(i);
        }

        for (Map.Entry<Long, List<Integer>> group : byTtl.entrySet()) {
            List<Integer> positions = group.getValue();
            byte[][] groupKeys = new byte[positions.size()][];
            byte[][] groupValues = new byte[positions.size()][];
            for (int g = 0; g < positions.size(); g++) {
                groupKeys[g] = wireKeys[positions.get(g)];
                groupValues[g] = wireValues[positions.get(g)];
            }
            setManyBytesResolvingWrongNode(groupKeys, groupValues, group.getKey());
            for (int i : positions) {
                statistics.recordPut();
                if (existing[i] != null) {
                    fireUpdatedFromBytes(keys.get(i), values.get(i), existing[i]);
                } else {
                    fireCreated(keys.get(i), values.get(i));
                }
            }
        }
    }

    private byte[][] readExistingValues(byte[][] wireKeys) {
        boolean keepValues = !listeners.isEmpty();
        byte[][] existing = new byte[wireKeys.length][];
        int[] positions = identityPositions(wireKeys.length);
        byte[][] pending = wireKeys;
        while (true) {
            byte[][] read = getManyBytesResolvingWrongNode(namespace::getManyBytes, pending, false);
            long maxWireBytes = 0;
            for (int i = 0; i < read.length; i++) {
                if (read[i] != null) {
                    existing[positions[i]] = keepValues ? read[i] : PRESENT_WITHOUT_VALUE;
                    maxWireBytes += read[i].length + COMPRESSION_MARKER_BYTES;
                }
            }
            boolean replyMayHaveOmittedHits = maxWireBytes > MAX_BATCH_REPLY_VALUE_BYTES - MAX_VALUE_BYTES;
            int[] missing =
                    IntStream.range(0, read.length).filter(i -> read[i] == null).toArray();
            if (missing.length == 0 || !replyMayHaveOmittedHits) {
                return existing;
            }
            Remainder remainder = Remainder.of(positions, pending, missing);
            positions = remainder.positions;
            pending = remainder.pending;
        }
    }

    /**
     * {@link NanocachedClient.Namespace#setManyBytes(byte[][], byte[][], long)}, reporting a
     * failure as the {@link CacheException} every operation declares.
     *
     * <p>Issue #1950: a plain {@link NanocachedException.WrongNode} propagates; the group is not
     * resent. It arrives after the SDK's own bounded refresh-and-retry, and every other key of the
     * batch was already stored — resending them would write this call's values again over any
     * newer write another client made in between.
     *
     * <p>Issue #439: {@link NanocachedException.PartialConnectionLostSetRaw} gets one follow-up —
     * a connection failure mid-batch only reaches here after the SDK has already retried the
     * failing chunk once internally (original attempt plus one reconnect-and-retry, see {@code
     * applyReconnecting} in {@code NanocachedClient}), so a further bounded loop isn't expected to
     * help. Unlike the get side, {@code succeededIndices} names what's already DONE rather than
     * what's outstanding (a successful {@code setManyBytes} has no positional array of its own to
     * splice an answer into — see the exception's own doc), so this builds the complement — the
     * positions NOT yet confirmed stored — and makes exactly one follow-up {@code setManyBytes}
     * call for just that remainder, never resending a key that landed. A genuine second failure
     * of the follow-up, including a wrong-node one, is reported as a {@link CacheException}.
     */
    private void setManyBytesResolvingWrongNode(byte[][] keys, byte[][] values, long ttlSeconds) {
        boolean connectionRetried = false;
        for (; ; ) {
            try {
                namespace.setManyBytes(keys, values, ttlSeconds);
                return;
            } catch (NanocachedException.WrongNode error) {
                throw Wire.failure(error);
            } catch (NanocachedException.PartialConnectionLostSetRaw partial) {
                if (connectionRetried) {
                    throw Wire.failure(partial);
                }
                connectionRetried = true;
                boolean[] isSucceeded = new boolean[keys.length];
                for (int index : partial.succeededIndices) {
                    isSucceeded[index] = true;
                }
                int remainingCount = 0;
                for (boolean succeeded : isSucceeded) {
                    if (!succeeded) {
                        remainingCount++;
                    }
                }
                if (remainingCount == 0) {
                    return;
                }
                byte[][] remainingKeys = new byte[remainingCount][];
                byte[][] remainingValues = new byte[remainingCount][];
                int j = 0;
                for (int i = 0; i < keys.length; i++) {
                    if (!isSucceeded[i]) {
                        remainingKeys[j] = keys[i];
                        remainingValues[j] = values[i];
                        j++;
                    }
                }
                keys = remainingKeys;
                values = remainingValues;
            }
        }
    }

    // ── removes ─────────────────────────────────────────────────────

    @Override
    public boolean remove(K key) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);
        if (listeners.isEmpty()) {
            boolean deleted = namespace.delete(keyBytes);
            if (deleted) {
                statistics.recordRemove();
            }
            return deleted;
        }
        // Only pay for the extra read when a listener could actually use
        // the old value.
        Optional<byte[]> raw = namespace.getBytes(keyBytes);
        boolean deleted = namespace.delete(keyBytes);
        if (deleted) {
            statistics.recordRemove();
            raw.ifPresent(bytes -> fireRemovedFromBytes(key, bytes));
        }
        return deleted;
    }

    @Override
    public boolean remove(K key, V oldValue) {
        // Issue #186: see replace(K, V, V)'s comment — equals()
        // semantics, not a re-serialized digest, and the digest CASed
        // on is the one the read actually observed.
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(oldValue, "oldValue");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);

        CasLoop loop = new CasLoop("remove(key, oldValue)", key);
        while (true) {
            Optional<NanocachedClient.CasEntry> existing = namespace.getWithToken(keyBytes);
            if (existing.isEmpty()) {
                statistics.recordMiss();
                return false;
            }
            V currentValue = decode(existing.get().value());
            if (!oldValue.equals(currentValue)) {
                // A mapping exists, so this is a hit even though the value
                // differs (the reference implementation does the same).
                statistics.recordHit();
                return false;
            }
            if (namespace.deleteIfMatches(keyBytes, existing.get().token())) {
                statistics.recordHit();
                statistics.recordRemove();
                fireRemoved(key, currentValue);
                return true;
            }
            loop.lostTheRace();
        }
    }

    @Override
    public V getAndRemove(K key) {
        requireNotClosed();
        Objects.requireNonNull(key, "key");
        byte[] keyBytes = KeyCodec.toKeyBytes(key);

        CasLoop loop = new CasLoop("getAndRemove", key);
        while (true) {
            Optional<NanocachedClient.CasEntry> existing = namespace.getWithToken(keyBytes);
            if (existing.isEmpty()) {
                statistics.recordMiss();
                return null;
            }
            V oldValue = decode(existing.get().value());
            if (namespace.deleteIfMatches(keyBytes, existing.get().token())) {
                statistics.recordHit();
                statistics.recordRemove();
                fireRemoved(key, oldValue);
                return oldValue;
            }
            loop.lostTheRace();
        }
    }

    /**
     * Fans every key's {@link #remove(Object)} out concurrently on {@link #REMOVE_ALL_EXECUTOR}
     * (issue #415) rather than issuing one delete RPC after another: there is no bulk-delete
     * primitive on the wire ({@link NanocachedClient.Namespace} only has single-key {@code
     * delete}/{@code deleteIfMatches}), so this is the client-side analogue of {@link
     * #getAll}/{@link #putAll}'s own wire-level batching — see {@link #MAX_CONCURRENT_REMOVES} for
     * the concurrency bound. {@link CompletableFuture#allOf} waits for every leg to finish, success
     * or failure, before this reports anything — the same "wait for all, then raise" convention
     * {@code nanocached-django}'s {@code delete_many} (issue #233/#332) and {@code
     * nanocached-cache-manager}'s {@code mdel} follow — so a failing key never leaves sibling
     * deletes still in flight when this returns.
     */
    @Override
    public void removeAll(Set<? extends K> keys) {
        requireNotClosed();
        Objects.requireNonNull(keys, "keys");
        if (keys.isEmpty()) {
            return;
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>(keys.size());
        for (K key : keys) {
            futures.add(CompletableFuture.runAsync(() -> remove(key), REMOVE_ALL_EXECUTOR));
        }
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]))
                    .join();
        } catch (CompletionException wrapped) {
            Throwable cause = wrapped.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw wrapped;
        }
    }

    /**
     * Maps to the namespace's bulk {@code CLEAR}, same as {@link #clear()} — see the class doc's
     * "honest subset" list for why this cannot fire per-entry {@code Removed} events the way the
     * spec expects (no client-side key registry to enumerate what was removed).
     */
    @Override
    public void removeAll() {
        requireNotClosed();
        namespace.clear();
    }

    @Override
    public void clear() {
        requireNotClosed();
        namespace.clear();
    }

    // ── unsupported (issue #118 scope) ─────────────────────────────

    @Override
    public Iterator<Cache.Entry<K, V>> iterator() {
        throw new UnsupportedOperationException(
                "nanocached-jcache: no key enumeration on the wire protocol — this cache cannot be" + " iterated");
    }

    @Override
    public <T> T invoke(K key, EntryProcessor<K, V, T> entryProcessor, Object... arguments)
            throws EntryProcessorException {
        throw new UnsupportedOperationException("nanocached-jcache: entry processors are not supported");
    }

    @Override
    public <T> Map<K, EntryProcessorResult<T>> invokeAll(
            Set<? extends K> keys, EntryProcessor<K, V, T> entryProcessor, Object... arguments) {
        throw new UnsupportedOperationException("nanocached-jcache: entry processors are not supported");
    }

    @Override
    public void loadAll(Set<? extends K> keys, boolean replaceExistingValues, CompletionListener completionListener) {
        requireNotClosed();
        // No CacheLoader is ever configured (rejected at createCache), so
        // per spec this completes immediately with nothing to do.
        if (completionListener != null) {
            completionListener.onCompletion();
        }
    }

    // ── configuration / lifecycle ───────────────────────────────────

    @Override
    @SuppressWarnings("unchecked")
    public synchronized <C extends Configuration<K, V>> C getConfiguration(Class<C> clazz) {
        // Issue #1949: a fresh copy each call — JSR-107 requires the
        // returned configuration to be immutable, and changing a copy
        // cannot reach this cache's own.
        MutableConfiguration<K, V> copy = new MutableConfiguration<>(configuration);
        if (clazz.isInstance(copy)) {
            return (C) copy;
        }
        throw new IllegalArgumentException("nanocached-jcache: configuration cannot be represented as " + clazz);
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public CacheManager getCacheManager() {
        return manager;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            unregisterStatisticsMBean();
            manager.unregister(name, this);
            closeResources();
        }
    }

    /**
     * Called by {@link NanocachedCacheManager} when it (not this cache directly) is the one tearing
     * this cache down — already removed from the manager's map by the caller, so this must not
     * re-enter {@link NanocachedCacheManager#unregister}.
     */
    void markClosed() {
        if (closed.compareAndSet(false, true)) {
            unregisterStatisticsMBean();
            closeResources();
        }
    }

    void markClosedSparingResourcesOf(Collection<NanocachedCache<?, ?>> others) {
        if (closed.compareAndSet(false, true)) {
            Set<Object> ownOnly = resources();
            others.forEach(other -> other.resources().forEach(ownOnly::remove));
            ownOnly.forEach(this::closeIfCloseable);
        }
    }

    private void closeResources() {
        resources().forEach(this::closeIfCloseable);
    }

    private Set<Object> resources() {
        List<RegisteredListener<K, V>> registered;
        synchronized (listeners) {
            registered = List.copyOf(listeners);
        }
        Set<Object> resources = Collections.newSetFromMap(new IdentityHashMap<>());
        resources.add(expiryPolicy);
        registered.forEach(registration -> resources.add(registration.listener()));
        return resources;
    }

    private void closeIfCloseable(Object resource) {
        if (resource instanceof Closeable closeable) {
            try {
                closeable.close();
            } catch (IOException | RuntimeException | LinkageError error) {
                System.err.println("nanocached-jcache: closing "
                        + resource.getClass().getName() + " of cache " + name + " failed: " + error);
            }
        }
    }

    @Override
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T unwrap(Class<T> clazz) {
        if (clazz.isInstance(this)) {
            return (T) this;
        }
        throw new IllegalArgumentException("nanocached-jcache: cannot unwrap Cache as " + clazz);
    }

    // ── listeners (local mutations only — see the class doc) ───────

    @Override
    public void registerCacheEntryListener(CacheEntryListenerConfiguration<K, V> config) {
        requireNotClosed();
        Objects.requireNonNull(config, "cacheEntryListenerConfiguration");
        addListener(config, true);
    }

    /**
     * Registers {@code config}, from {@link #registerCacheEntryListener} and from the cache's own
     * configuration alike; the latter already lists it, so only the former records it there.
     *
     * @throws IllegalArgumentException if an equal configuration is already registered, as JSR-107
     *     requires: the second registration would deliver every event twice, and {@link
     *     #deregisterCacheEntryListener} (which matches by {@code equals}) would remove both
     */
    private void addListener(CacheEntryListenerConfiguration<K, V> config, boolean recordInConfiguration) {
        synchronized (listeners) {
            requireNotRegistered(config);
        }
        CacheEntryListener<? super K, ? super V> listenerInstance =
                config.getCacheEntryListenerFactory().create();
        boolean registered = false;
        try {
            CacheEntryEventFilter<? super K, ? super V> filterInstance =
                    config.getCacheEntryEventFilterFactory() != null
                            ? config.getCacheEntryEventFilterFactory().create()
                            : null;
            synchronized (listeners) {
                requireNotRegistered(config);
                requireNotClosed();
                listeners.add(new RegisteredListener<>(config, listenerInstance, filterInstance));
                registered = true;
                if (recordInConfiguration) {
                    synchronized (this) {
                        configuration.addCacheEntryListenerConfiguration(config);
                    }
                }
            }
        } finally {
            if (!registered && !isRegistered(listenerInstance)) {
                closeIfCloseable(listenerInstance);
            }
        }
    }

    private void requireNotRegistered(CacheEntryListenerConfiguration<K, V> config) {
        for (RegisteredListener<K, V> registered : listeners) {
            if (registered.config().equals(config)) {
                throw new IllegalArgumentException(
                        "nanocached-jcache: this CacheEntryListenerConfiguration is already registered on cache "
                                + name);
            }
        }
    }

    private boolean isRegistered(CacheEntryListener<? super K, ? super V> listener) {
        return listeners.stream().anyMatch(registered -> registered.listener() == listener);
    }

    @Override
    public void deregisterCacheEntryListener(CacheEntryListenerConfiguration<K, V> config) {
        requireNotClosed();
        Objects.requireNonNull(config, "cacheEntryListenerConfiguration");
        synchronized (listeners) {
            listeners.removeIf(registered -> registered.config().equals(config));
            synchronized (this) {
                configuration.removeCacheEntryListenerConfiguration(config);
            }
        }
    }

    private void fireCreated(K key, V value) {
        fire(EventType.CREATED, key, value, null, false);
    }

    private void fireUpdated(K key, V value, V oldValue) {
        fire(EventType.UPDATED, key, value, oldValue, true);
    }

    private void fireUpdatedWithoutOldValue(K key, V value) {
        fire(EventType.UPDATED, key, value, null, false);
    }

    /**
     * JSR-107 1.1: a removed event's {@code getValue()} is the removed value, the same as {@code
     * getOldValue()} (1.0 listeners read it there).
     */
    private void fireRemoved(K key, V oldValue) {
        fire(EventType.REMOVED, key, oldValue, oldValue, true);
    }

    private void fireRemovedWithoutOldValue(K key) {
        fire(EventType.REMOVED, key, null, null, false);
    }

    /**
     * {@link #fireUpdated} for a write that did not read the old value for its own sake ({@code
     * put}, {@code putAll}): the previous bytes are decoded only when a listener is registered, and
     * bytes that can no longer be deserialized (a changed {@code serialVersionUID}, a class removed
     * by a redeploy, a serial-filter rejection, a stored class whose static initializer fails — a
     * {@link LinkageError}, which {@link ValueCodec} does not wrap) fire the event without an old
     * value instead of failing a write that has already landed.
     */
    private void fireUpdatedFromBytes(K key, V value, byte[] oldBytes) {
        if (listeners.isEmpty()) {
            return;
        }
        V oldValue;
        try {
            oldValue = decode(oldBytes);
        } catch (RuntimeException | LinkageError e) {
            logUndecodableOldValue(key, e);
            fireUpdatedWithoutOldValue(key, value);
            return;
        }
        fireUpdated(key, value, oldValue);
    }

    /** As {@link #fireUpdatedFromBytes}, for {@code Removed}. */
    private void fireRemovedFromBytes(K key, byte[] oldBytes) {
        if (listeners.isEmpty()) {
            return;
        }
        V oldValue;
        try {
            oldValue = decode(oldBytes);
        } catch (RuntimeException | LinkageError e) {
            logUndecodableOldValue(key, e);
            fireRemovedWithoutOldValue(key);
            return;
        }
        fireRemoved(key, oldValue);
    }

    private void logUndecodableOldValue(K key, Throwable e) {
        System.err.println("nanocached-jcache: previous value of "
                + key
                + " in "
                + name
                + " cannot be deserialized; firing the event without an old value: "
                + e);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void fire(EventType type, K key, V value, V oldValue, boolean oldValueAvailable) {
        if (listeners.isEmpty()) {
            return;
        }
        NanocachedCacheEntryEvent<K, V> event =
                new NanocachedCacheEntryEvent<>(this, type, key, value, oldValue, oldValueAvailable);
        List<CacheEntryEvent<? extends K, ? extends V>> events = List.of(event);
        for (RegisteredListener<K, V> registered : listeners) {
            try {
                if (registered.filter() != null && !registered.filter().evaluate(event)) {
                    continue;
                }
                switch (type) {
                    case CREATED -> {
                        if (registered.listener() instanceof CacheEntryCreatedListener<?, ?> listener) {
                            ((CacheEntryCreatedListener) listener).onCreated((Iterable) events);
                        }
                    }
                    case UPDATED -> {
                        if (registered.listener() instanceof CacheEntryUpdatedListener<?, ?> listener) {
                            ((CacheEntryUpdatedListener) listener).onUpdated((Iterable) events);
                        }
                    }
                    case REMOVED -> {
                        if (registered.listener() instanceof CacheEntryRemovedListener<?, ?> listener) {
                            ((CacheEntryRemovedListener) listener).onRemoved((Iterable) events);
                        }
                    }
                    default -> {
                        // EXPIRED is never fired — server-side TTL expiry
                        // isn't observable by this adapter (see the class doc).
                    }
                }
            } catch (RuntimeException e) {
                // A misbehaving listener or filter must not corrupt the
                // write that already succeeded on this synchronous,
                // local-mutation-only path, nor stop later listeners or
                // putAll's later groups (issue #1948) — log and keep going.
                System.err.println("nanocached-jcache: listener threw for " + name + ": " + e);
            }
        }
    }

    // ── statistics ──────────────────────────────────────────────────

    void setStatisticsEnabled(boolean enabled) {
        synchronized (this) {
            configuration.setStatisticsEnabled(enabled);
        }
        // The MBean alone is not the switch: the operations record into
        // `statistics` unconditionally, so a cache that ran with statistics
        // off would show those operations once they were turned on.
        statistics.setEnabled(enabled);
        if (enabled) {
            registerStatisticsMBean();
        } else {
            unregisterStatisticsMBean();
        }
    }

    private synchronized void registerStatisticsMBean() {
        if (statisticsObjectName != null || closed.get()) {
            return;
        }
        try {
            ObjectName objectName = new ObjectName("javax.cache:type=CacheStatistics,CacheManager="
                    + ObjectName.quote(manager.getURI().toString())
                    + ",Cache="
                    + ObjectName.quote(name));
            ManagementFactory.getPlatformMBeanServer().registerMBean(statistics, objectName);
            statisticsObjectName = objectName;
        } catch (JMException e) {
            throw new CacheException("nanocached-jcache: failed to register statistics MBean", e);
        }
    }

    private synchronized void unregisterStatisticsMBean() {
        ObjectName objectName = statisticsObjectName;
        if (objectName == null) {
            return;
        }
        statisticsObjectName = null;
        try {
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(objectName);
        } catch (JMException ignored) {
            // Already gone — fine (e.g. the manager tore everything down first).
        }
    }

    // ── shared helpers ──────────────────────────────────────────────

    /**
     * Converts a JSR-107 {@link Duration} to this wire's {@code ttlSeconds} convention (0 = no
     * expiry), rounding a positive sub-second duration up to 1s (same rule {@code
     * nanocached-spring}'s {@code toTtlSeconds} uses) — or {@link OptionalLong#empty()} for {@link
     * Duration#ZERO}, whose JSR-107 meaning is "don't retain this entry at all", which the caller
     * must implement as "don't write / delete instead", never as a wire TTL.
     */
    private static OptionalLong wireTtlSeconds(Duration duration) {
        if (duration == null || duration.isEternal()) {
            return OptionalLong.of(NO_EXPIRY);
        }
        if (duration.isZero()) {
            return OptionalLong.empty();
        }
        // Round UP to whole seconds so an entry never expires earlier than
        // asked: TimeUnit.toSeconds floors (integer division), turning e.g.
        // 1900ms into 1s instead of 2s. Go through nanos so any unit rounds
        // correctly (toNanos saturates for an absurdly large amount, which
        // only ever yields a larger — still valid — TTL).
        long nanos = duration.getTimeUnit().toNanos(duration.getDurationAmount());
        long seconds = nanos / 1_000_000_000L;
        if (nanos % 1_000_000_000L != 0) {
            seconds++;
        }
        return OptionalLong.of(Math.max(1L, seconds));
    }

    private void requireNotClosed() {
        if (closed.get()) {
            throw new IllegalStateException("nanocached-jcache: this Cache is closed");
        }
    }

    /** {@link ValueCodec#deserialize(byte[], ClassLoader)} with this cache's class loader. */
    private V decode(byte[] bytes) {
        return ValueCodec.deserialize(bytes, classLoader);
    }

    private record RegisteredListener<K, V>(
            CacheEntryListenerConfiguration<K, V> config,
            CacheEntryListener<? super K, ? super V> listener,
            CacheEntryEventFilter<? super K, ? super V> filter) {}

    /**
     * The SDK namespace behind this cache, with every failure reported the way {@link
     * javax.cache.Cache}'s contract asks: as a {@link CacheException} that carries the SDK's own
     * exception as its cause. Without this a stopped node surfaced as the SDK's {@code
     * ConnectionLost} and an over-size value as {@code IllegalArgumentException}, neither of which
     * a JCache caller can be expected to catch. The two bulk calls let the SDK's partial and
     * wrong-node outcomes through unwrapped: {@link #getManyBytesResolvingWrongNode} and {@link
     * #setManyBytesResolvingWrongNode} act on them and wrap what they cannot resolve themselves.
     */
    private static final class Wire {
        private final NanocachedClient.Namespace namespace;

        Wire(NanocachedClient.Namespace namespace) {
            this.namespace = namespace;
        }

        static CacheException failure(RuntimeException cause) {
            return new CacheException("nanocached-jcache: " + cause.getMessage(), cause);
        }

        private static RuntimeException wrapped(RuntimeException error) {
            boolean backend = error instanceof NanocachedException || error instanceof IllegalArgumentException;
            return backend ? failure(error) : error;
        }

        private static RuntimeException wrappedUnlessBulkOutcome(RuntimeException error) {
            boolean bulkOutcome = error instanceof NanocachedException.PartialWrongNodeRaw
                    || error instanceof NanocachedException.PartialConnectionLostRaw
                    || error instanceof NanocachedException.PartialConnectionLostSetRaw
                    || error instanceof NanocachedException.WrongNode;
            return bulkOutcome ? error : wrapped(error);
        }

        Optional<byte[]> getBytes(byte[] key) {
            try {
                return namespace.getBytes(key);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        Optional<byte[]> getAndTouchBytes(byte[] key, long ttlSeconds) {
            try {
                return namespace.getAndTouchBytes(key, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        Optional<NanocachedClient.CasEntry> getWithToken(byte[] key) {
            try {
                return namespace.getWithToken(key);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        void set(byte[] key, byte[] value, long ttlSeconds) {
            try {
                namespace.set(key, value, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        boolean delete(byte[] key) {
            try {
                return namespace.delete(key);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        boolean deleteIfMatches(byte[] key, String token) {
            try {
                return namespace.deleteIfMatches(key, token);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        boolean putIfAbsent(byte[] key, byte[] value, long ttlSeconds) {
            try {
                return namespace.putIfAbsent(key, value, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        boolean replaceIfPresent(byte[] key, byte[] value, long ttlSeconds) {
            try {
                return namespace.replaceIfPresent(key, value, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        boolean replace(byte[] key, String token, byte[] value, long ttlSeconds) {
            try {
                return namespace.replace(key, token, value, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        void clear() {
            try {
                namespace.clear();
            } catch (RuntimeException error) {
                throw wrapped(error);
            }
        }

        byte[][] getManyBytes(byte[][] keys) {
            try {
                return namespace.getManyBytes(keys);
            } catch (RuntimeException error) {
                throw wrappedUnlessBulkOutcome(error);
            }
        }

        byte[][] getManyAndTouchBytes(byte[][] keys, long ttlSeconds) {
            try {
                return namespace.getManyAndTouchBytes(keys, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrappedUnlessBulkOutcome(error);
            }
        }

        void setManyBytes(byte[][] keys, byte[][] values, long ttlSeconds) {
            try {
                namespace.setManyBytes(keys, values, ttlSeconds);
            } catch (RuntimeException error) {
                throw wrappedUnlessBulkOutcome(error);
            }
        }
    }
}
