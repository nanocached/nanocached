package org.nanocached;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * The public client. An address (or an addresses list) may name either a single nanocached-node or
 * discovery server(s) fronting a cluster — {@code connect()} finds out from the server's own
 * handshake response (the server type in the auth response), so calling code is identical either
 * way.
 *
 * <p>Cluster mode implements client-side replication client-side replication: writes fan out to
 * each key's top-R owners (the primary's result decides; a dead replica never fails a write), reads
 * ask the primary and fall over to the next owner only when the holder is unreachable. Dead
 * connections are redialed lazily on use, and a keep-alive that is always on holds connections open
 * across the server's 60s idle timeout.
 *
 * <p>Thread-safe. Requests are pipelined per connection (see {@link Connection}); concurrent
 * callers share it.
 */
public final class NanocachedClient implements AutoCloseable {

    public record Address(String host, int port) {}

    /**
     * A value read alongside its CAS token (issue #141) — returned by {@link #getWithToken}/{@link
     * Namespace#getWithToken}. {@code value} is the same decompressed bytes {@link #getBytes} would
     * return; {@code token} is {@link #contentDigest} of the raw wire bytes (before decompression,
     * when {@code compress} is enabled — the server never decompresses either), ready to pass
     * straight to {@link #replace(byte[], String, byte[], long)}/{@link #deleteIfMatches(byte[],
     * String)}.
     */
    public record CasEntry(byte[] value, String token) {}

    /** Options for {@link #connect(Options)}; build with {@link #builder()}. */
    public static final class Options {
        private final List<Address> addresses = new ArrayList<>();
        private byte[] authSecret;
        private boolean tls;
        private Path ca;
        private boolean compress;
        private int compressionThreshold = DEFAULT_COMPRESSION_THRESHOLD;
        private boolean fireAndForgetReplicas;
        private boolean readRepair;
        private Duration reconnectCooldown = DEFAULT_RECONNECT_COOLDOWN;
        private boolean reconnectCooldownDisabled;
        private Duration readHedgeAfter;
        private boolean viaProxy;

        /**
         * Discovery replicas (discovery HA), tried in order for connect and every refresh; a
         * one-element list is the single-target case.
         */
        public Options addresses(List<Address> addresses) {
            this.addresses.addAll(addresses);
            return this;
        }

        /**
         * Shared secret matching NANOCACHED_AUTH_SECRET on the server. An empty secret is the same
         * as none, matching the other SDKs: sent literally, an empty string would reach the wire as
         * an explicit zero-length secret, which the server rejects (EmptySecret) and closes without
         * replying — turning what should be "no auth configured" into an opaque {@link
         * NanocachedException.ConnectionLost} instead of the clear {@link
         * NanocachedException.AuthenticationFailed} a missing secret against a server that requires
         * one already gives.
         */
        public Options authSecret(String secret) {
            // A raw NullPointerException here reads like a bug in this
            // SDK, not a caller mistake — IllegalArgumentException matches
            // every other validation in this class (audit finding
            // J3).
            if (secret == null) {
                throw new IllegalArgumentException("nanocached: authSecret must not be null");
            }
            this.authSecret = secret.isEmpty() ? null : secret.getBytes(StandardCharsets.UTF_8);
            return this;
        }

        /**
         * Connect over TLS. Without {@link #ca}, verifies against the platform trust store; with
         * it, a private CA replaces the default store.
         */
        public Options tls(boolean enabled) {
            this.tls = enabled;
            return this;
        }

        /**
         * A PEM file of trusted root certificate(s). Meaningful only when {@link #tls} is enabled —
         * set without it, {@code connect()} rejects the options (issue #488).
         */
        public Options ca(Path path) {
            this.ca = path;
            return this;
        }

        /** Convenience overload of {@link #ca(Path)}. */
        public Options ca(String path) {
            return ca(Path.of(path));
        }

        /** Convenience overload of {@link #ca(Path)}. */
        public Options ca(File file) {
            return ca(file.toPath());
        }

        /**
         * Transparently compress values above {@link #compressionThreshold} on set and decompress
         * them on get/getBytes (value compression). Off by default. <b>Every client that reads or
         * writes a given set of keys must agree on this setting</b> — it is a per-keyspace format
         * decision, not a per-client preference; take care before enabling this against an existing
         * keyspace another client may still touch with {@code compress} off. Purely a wire-format
         * choice otherwise — including for {@link #fireAndForgetReplicas}, whose background replica
         * legs are always safe against the caller reusing its value {@code byte[]} after a call
         * returns regardless of this setting (issue #326; see that option's own doc).
         */
        public Options compress(boolean enabled) {
            this.compress = enabled;
            return this;
        }

        /**
         * Values shorter than this (in bytes) are never compressed — the per-value overhead of
         * attempting it outweighs the savings. Only meaningful when {@link #compress} is enabled.
         * Default {@value #DEFAULT_COMPRESSION_THRESHOLD}. Negative is rejected by {@link #connect}
         * — a negative threshold would otherwise silently force every set() to attempt compression
         * regardless of value size, since no value's length is ever less than a negative number
         * (audit finding; mirrors the Go SDK's identical Connect-time check).
         */
        public Options compressionThreshold(int bytes) {
            this.compressionThreshold = bytes;
            return this;
        }

        /**
         * Let set/delete return as soon as the primary owner acks, letting replica legs finish in
         * the background instead of waiting for them too (fire-and-forget replica writes). Off by
         * default. Unlike {@link #compress}, this is a pure latency/durability trade for this
         * client's own writes — it carries no wire format and needs no agreement with other
         * clients. It also needs no care from the caller around reusing a value {@code byte[]}
         * right after a set/cas call returns: with {@link #compress} off, that array isn't copied
         * on the normal synchronous path, but a background replica leg scheduled by this option
         * always writes from its own defensively-copied snapshot instead (issue #326), so a later
         * mutation to the caller's array can never leak into what a replica ends up storing.
         */
        public Options fireAndForgetReplicas(boolean enabled) {
            this.fireAndForgetReplicas = enabled;
            return this;
        }

        /**
         * On a clean miss (the key's first-reached owner reports it missing), probe the remaining
         * owners before accepting that, and repair the primary in the background if one still has
         * the value (read repair). Off by default. Costs extra reads only on the misses this
         * actually applies to.
         */
        public Options readRepair(boolean enabled) {
            this.readRepair = enabled;
            return this;
        }

        /**
         * How long, after a reconnect dial to an address fails, that address is treated as still
         * down — a call routed to it during this window fails immediately with the original dial
         * error instead of paying another full connect timeout redialing an address that just
         * proved unreachable. Default {@code DEFAULT_RECONNECT_COOLDOWN} (1s). Keep well under the
         * node-list staleness window ({@code NODE_LIST_STALE_AFTER}, 30s) so a node that genuinely
         * recovers isn't shut out for long.
         *
         * <p>{@link Duration#ZERO} means "use the default", not "disable it" — this matches the Go
         * SDK's zero-value {@code Config} (whose {@code ReconnectCooldown} field, simply left
         * unset, can't distinguish "not specified" from "explicitly zero", so zero has to mean
         * "default" there) and the Rust SDK's {@code Options::reconnect_cooldown}, for cross-SDK
         * consistency even though this builder can tell "never called" apart on its own. Call
         * {@link #disableReconnectCooldown()} to actually disable the cooldown — the Go SDK's
         * equivalent is a negative {@code Config.ReconnectCooldown}. A value above one year is
         * rejected with an {@link IllegalArgumentException}.
         */
        public Options reconnectCooldown(Duration cooldown) {
            // Matches authSecret's null handling above (audit
            // finding J3) — a raw NullPointerException here would read
            // like a bug in this SDK, not a caller mistake. A negative
            // duration is rejected too: it would mean "never cools down
            // by the time check", i.e. every dial to a known-dead address
            // would be treated as already past its cooldown instantly —
            // silently defeating the whole feature rather than failing
            // loudly at configuration time. (Disabling the feature
            // outright is still possible — see disableReconnectCooldown()
            // — just not as a side effect of a duration that reads like
            // "immediately".)
            if (cooldown == null || cooldown.isNegative()) {
                throw new IllegalArgumentException("nanocached: reconnectCooldown must not be null or negative");
            }
            requireWithinMaxDuration("reconnectCooldown", cooldown);
            this.reconnectCooldown = cooldown.isZero() ? DEFAULT_RECONNECT_COOLDOWN : cooldown;
            this.reconnectCooldownDisabled = false;
            return this;
        }

        /**
         * Disables the per-address reconnect cooldown entirely: every call that finds an address's
         * connection dead pays its own full dial attempt instead of reusing a cached failure. See
         * {@link #reconnectCooldown} for what the cooldown is; the Go SDK's equivalent of this
         * method is a negative {@code Config.ReconnectCooldown}, and the Rust SDK's is {@code
         * Options::disable_reconnect_cooldown()}.
         */
        public Options disableReconnectCooldown() {
            this.reconnectCooldownDisabled = true;
            return this;
        }

        /**
         * Sends the same read to the next owner as well once the primary has been silent for this
         * long (and so on, one more owner per interval, until every owner is in flight) — a
         * slow-but-alive owner (a saturated host, a bad link) no longer bounds every read that
         * touches it at its full round trip (hedged reads). {@code null} (the default) is off.
         *
         * <p>The first answer decides: a hit from any owner is final; a miss is final only from the
         * primary — a replica's miss may simply mean it lacks the copy, so hedging never turns a
         * hit into a miss. A connection-level (or other SDK) failure hedges onward immediately; a
         * {@link NanocachedException.WrongNode} answer propagates exactly as the non-hedged read
         * path's does. Applies only once a ring is known and the key has at least two owners — with
         * a single copy there is nobody to hedge to, so this is simply inert against a single node
         * or {@code replication == 1}.
         *
         * <p>The losing leg of a hedge is never cancelled — interrupting a request mid-write could
         * desync that connection — but left to finish on this client's background executor, its
         * result discarded, and is drained by {@link #close()} exactly like a {@code
         * fireAndForgetReplicas} write. Writes are unaffected. A value above one year is rejected
         * with an {@link IllegalArgumentException}.
         */
        public Options readHedgeAfter(Duration interval) {
            if (interval != null && interval.compareTo(Duration.ZERO) <= 0) {
                throw new IllegalArgumentException(
                        "nanocached: readHedgeAfter must be a positive duration, got " + interval);
            }
            if (interval != null) requireWithinMaxDuration("readHedgeAfter", interval);
            this.readHedgeAfter = interval;
            return this;
        }

        /**
         * SDK proxy mode (issue #122). Off by default. Only meaningful when {@code addresses} names
         * discovery server(s) — {@code connect()} fails fast, naming the address, if the first one
         * reached turns out to be a cache node instead (proxy mode needs a ring to fan a roster
         * fetch out to, not a single node's identity).
         *
         * <p>Routes every request through exactly one {@code nanocached-proxy} instead of joining
         * the cluster ring: no per-node connections, no ring view, and no hedged reads — a proxy is
         * the only owner on this one connection, so there is nobody to hedge to, and a configured
         * {@link #readHedgeAfter} is rejected here: {@code connect} throws {@code
         * IllegalArgumentException} when both are set. Namespaces, clear/clearAll, tags,
         * keep-alive, and compression all work unchanged; {@code close()} is unchanged too. From
         * here on this client behaves exactly like single-node mode, because a proxy answers the
         * identify handshake exactly like a cache node does (full G/S/D, never {@code W} — it owns
         * every key) and this SDK's existing single-connection path already speaks to it correctly.
         *
         * <p>The proxy itself is chosen at random from the roster discovery serves via {@code Q} —
         * spreads a client fleet across the whole proxy tier instead of piling every client onto
         * whichever proxy answers first — with random fail-over across the rest of the roster if
         * the chosen one is unreachable. On a later disconnect the client first retries that same
         * proxy (it may simply have restarted) before re-fetching the roster and picking another;
         * both paths reuse the existing single-node reconnect machinery ({@link #reconnectCooldown}
         * included) rather than a second one built for this mode.
         */
        public Options viaProxy(boolean enabled) {
            this.viaProxy = enabled;
            return this;
        }
    }

    /**
     * Point-in-time snapshot returned by {@link #stats()}: counters for failures this client
     * swallows by design instead of surfacing to the caller — a dead replica leg on a write
     * (client-side replication, Fire-and-forget replica writes), a failed background repair of the
     * primary after read-repair found a value on another owner (read repair), and a failed
     * node-list refresh attempt or per-node reconnect during one. None of these ever fail an
     * operation; this is purely observability so an operator who only watches for thrown exceptions
     * can still notice replication silently degrading or a node-list refresh stuck failing.
     *
     * <p>{@link #backgroundWriteBugs()} counts a genuine programming bug (never an expected failure
     * — those are already counted above) that escaped a background replica write or read-repair
     * write-back. Unlike the other counters, this must never legitimately increase; it exists so a
     * bug in this SDK's own background-write handling can't vanish silently the way an ignored
     * {@code CompletableFuture.whenComplete} error previously could (audit finding). Also logged to
     * stderr when it happens — see {@link #reportBackgroundWriteBug}.
     *
     * <p>{@link #transientRetries()} counts every {@code R} (transient-failure, issue #125)
     * response this client has received across every connection, including the final one on any
     * request that went on to exhaust its bounded retry budget and raise {@link
     * NanocachedException.RetryableError}. Unlike the other counters here, a transient retry is
     * never silently swallowed on its own — a request either transparently succeeds after one or
     * more, or the caller sees {@code RetryableError} — this counter exists purely so an operator
     * can see how often it's happening even when every individual occurrence resolved fine.
     */
    public static final class ClientStats {
        private final long replicaWriteFailures;
        private final long readRepairFailures;
        private final long refreshFailures;
        private final long backgroundWriteBugs;
        private final long transientRetries;

        ClientStats(
                long replicaWriteFailures,
                long readRepairFailures,
                long refreshFailures,
                long backgroundWriteBugs,
                long transientRetries) {
            this.replicaWriteFailures = replicaWriteFailures;
            this.readRepairFailures = readRepairFailures;
            this.refreshFailures = refreshFailures;
            this.backgroundWriteBugs = backgroundWriteBugs;
            this.transientRetries = transientRetries;
        }

        /** Replica writes (client-side replication, fire-and-forget) that failed. */
        public long replicaWriteFailures() {
            return replicaWriteFailures;
        }

        /** Read-repair write-backs to the primary that failed. */
        public long readRepairFailures() {
            return readRepairFailures;
        }

        /** Node-list refresh attempts or per-node reconnects that failed. */
        public long refreshFailures() {
            return refreshFailures;
        }

        /** Programming bugs that escaped a background write; must never increase. */
        public long backgroundWriteBugs() {
            return backgroundWriteBugs;
        }

        /** Every {@code R} (transient-failure) response received. */
        public long transientRetries() {
            return transientRetries;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof ClientStats that
                    && replicaWriteFailures == that.replicaWriteFailures
                    && readRepairFailures == that.readRepairFailures
                    && refreshFailures == that.refreshFailures
                    && backgroundWriteBugs == that.backgroundWriteBugs
                    && transientRetries == that.transientRetries;
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(
                    replicaWriteFailures, readRepairFailures, refreshFailures, backgroundWriteBugs, transientRetries);
        }

        @Override
        public String toString() {
            return "ClientStats[replicaWriteFailures="
                    + replicaWriteFailures
                    + ", readRepairFailures="
                    + readRepairFailures
                    + ", refreshFailures="
                    + refreshFailures
                    + ", backgroundWriteBugs="
                    + backgroundWriteBugs
                    + ", transientRetries="
                    + transientRetries
                    + "]";
        }
    }

    private static final int DEFAULT_COMPRESSION_THRESHOLD = 256;

    // See Options.reconnectCooldown. Mirrors sdk/typescript/src/client.ts's
    // DEFAULT_RECONNECT_COOLDOWN_MS and sdk/python/src/nanocached/_client.py's
    // _DEFAULT_RECONNECT_COOLDOWN.
    private static final Duration DEFAULT_RECONNECT_COOLDOWN = Duration.ofMillis(1_000);

    /**
     * Issue #1255: with {@code fireAndForgetReplicas} a replica leg frames its request after the
     * call has returned, so the arrays it closes over must not be the caller's own (they may be
     * reused or overwritten at once). Copies {@code bytes} in that mode and returns it unchanged
     * otherwise, where every leg finishes before the call returns.
     */
    private byte[] ownedForBackground(byte[] bytes) {
        return fireAndForgetReplicas ? bytes.clone() : bytes;
    }

    // Upper bound for the Duration options (reconnectCooldown, readHedgeAfter),
    // issue #1239. They are held as nanoseconds in a long: a Duration beyond
    // ~292 years made toNanos() throw a bare ArithmeticException at connect,
    // and a cooldown deadline of System.nanoTime() + nanos wrapped negative
    // well before that, so the cooldown was already over when it was read.
    // A year is far past any useful value for either option and leaves the
    // nanosecond arithmetic a wide margin.
    private static final Duration MAX_DURATION_OPTION = Duration.ofDays(365);

    private static void requireWithinMaxDuration(String option, Duration value) {
        if (value.compareTo(MAX_DURATION_OPTION) > 0) {
            throw new IllegalArgumentException(
                    "nanocached: " + option + " must not exceed " + MAX_DURATION_OPTION + ", got " + value);
        }
    }

    // The server rejects (and drops the connection for) any request frame
    // over MAX_REQUEST_SIZE (src/server.rs), 1 MiB — a hard cap on the
    // *whole* frame, header included. Validating key/value length against
    // that exact number would still let a caller build a frame that trips
    // it once the "G "/"S "/"D "/lengths/ttl/tag header text and framing
    // are added, so this constant carries headroom for that header —
    // comfortably more than any header this SDK ever writes (audit
    // finding J2). 256 bytes, standardized across every SDK (Go/Rust's
    // original value; TypeScript's and .NET's headroom constants match).
    // Catching an oversize request here, before it ever reaches Connection,
    // avoids the confusing alternative of the server silently closing the
    // connection with no response (a bare key+value length rejection is
    // never sent back — see request_is_too_large in server.rs).
    private static final int MAX_REQUEST_BYTES = 1024 * 1024 - 256;

    // Batched get/set (issue #151): bounds how many keys getMany/
    // getManyBytes/setMany/setManyBytes pack into a single `m`/`o`
    // sub-frame per owner before splitting into more than one (batch
    // chunking) — a reply header (Connection.MAX_HEADER_LINE_LENGTH, 4
    // KiB) must fit every key's/value's decimal length field plus
    // separators. 400 keys' worth of "9999 9999 " fields (worst case, a
    // 4-digit length pair) is ~4000 bytes, comfortably under that cap
    // with room for the count/tag fields — same value the Go and
    // TypeScript SDKs use.
    //
    // This is a key-count ceiling only. multiGetChunked/multiSetChunked
    // (issue #222) also track cumulative namespace+key(+value) bytes —
    // plus each entry's own length-field header overhead — against
    // MAX_REQUEST_BYTES and start a new sub-frame before that would be
    // exceeded, so a batch of individually valid (validateKeyAndValue-
    // checked) pairs can never sum past the server's MAX_REQUEST_SIZE:
    // 400 keys x 5 KiB values would otherwise pack a single ~2 MiB `o`
    // frame the server drops the connection over with no response
    // (request_is_too_large, src/server.rs) rather than answer.
    static final int MAX_BATCH_KEYS = 400;

    public static Options builder() {
        return new Options();
    }

    private static final Duration NODE_LIST_STALE_AFTER = Duration.ofSeconds(30);

    /**
     * The minimum time between two forced node-list refreshes (issue #1582). While discovery still
     * lists a dead node (its liveness window), every operation whose primary is that node fails and
     * forces a refresh that installs the same list; without a floor, a sequential caller opens one
     * discovery connection per failed operation. A forced caller that finds a refresh completed
     * within this window reuses it, and callers that waited behind an older refresh share one
     * follow-up that starts once the window has passed.
     */
    static final Duration FORCED_REFRESH_MIN_INTERVAL = Duration.ofMillis(200);

    // Reserved by the SDKs so a real application key can never collide
    // with it: a GET refreshes the pinged key's server-side LRU recency,
    // which is exactly why collision would matter — an app using key
    // {0x00} would previously have had its recency silently refreshed on
    // every keep-alive tick. The leading 0x00 also keeps this out of any
    // plausible printable-string keyspace.
    private static final byte[] KEEPALIVE_KEY = keepAliveKey();

    private static byte[] keepAliveKey() {
        byte[] name = "nanocached-keepalive".getBytes(StandardCharsets.US_ASCII);
        byte[] key = new byte[1 + name.length];
        System.arraycopy(name, 0, key, 1, name.length);
        return key;
    }

    // Namespaces (issue #105): the default namespace, shared by every
    // un-namespaced get/set/delete overload below — routing, the wire
    // encoding (Connection.get/set/delete), and the hash ring (HashRing)
    // all treat a zero-length namespace as "no namespace at all", so
    // threading this through those call sites instead of duplicating them
    // costs nothing on the un-namespaced path.
    private static final byte[] EMPTY_NAMESPACE = new byte[0];

    // TTL a read-repair write uses (read repair), in whole seconds —
    // the protocol's TTL unit throughout (see set()'s ttlSeconds). The
    // original TTL isn't recoverable from a GET response, and repairing
    // with TTL 0 (no expiry) would permanently resurrect data that was
    // legitimately expiring; 60s bounds the overshoot instead — an
    // immortal key just gets re-repaired on a later miss. Cross-SDK
    // policy decision, applied identically across all SDKs.
    private static final long READ_REPAIR_TTL_SECONDS = 60;
    // Before a read repair writes, it waits about one round trip (the
    // missed primary read's own elapsed time, clamped to these bounds) and
    // rechecks both owners, so a primary-first delete whose replica leg is
    // still in flight is not undone. The floor covers a writer farther from
    // the primary than this reader; the ceiling keeps the held permit short.
    // The same rule and bounds as the other SDKs.
    private static final long READ_REPAIR_RECHECK_MIN_NANOS = TimeUnit.MILLISECONDS.toNanos(5);
    private static final long READ_REPAIR_RECHECK_MAX_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
    static volatile long keepAliveIntervalMillis = 30_000;
    // Fire-and-forget replica writes: bounds how many replica writes a single client
    // may have running in the background at once when
    // fireAndForgetReplicas is enabled — once the cap is reached, further
    // replica legs fall back to running synchronously, the same as with
    // the option off. Mutable only so tests can shrink it, mirroring
    // keepAliveIntervalMillis.
    static volatile int maxInFlightBackgroundReplicaWrites = 32;
    private static final int MAX_WAITING_FOLLOW_UPS = 32;
    // Headroom above maxInFlightBackgroundReplicaWrites for replicaWriters'
    // fixed thread count (see openCluster): synchronous-fallback legs
    // (option off, or the cap already reached), batched get/set owner legs
    // and hedge legs are not permit-gated and can pile up from many
    // concurrent calls — this headroom lets a burst of them run with real
    // parallelism instead of only ever queueing, without reintroducing
    // newCachedThreadPool's unbounded thread growth. The permit-gated
    // background legs themselves run on their own pool (backgroundLegs,
    // issue #500) and don't compete for these threads. Chosen, not
    // derived: no formula makes this precise, just generous enough in
    // practice.
    private static final int REPLICA_WRITER_POOL_HEADROOM = 16;

    // Hedged reads' losing legs (issue #276), analogous to
    // maxInFlightBackgroundReplicaWrites above: a losing leg is normally
    // left running detached in hedgedReads, drained by close() -- with no
    // bound, a client issuing many concurrent hedged reads against a
    // slow owner could accumulate an unbounded number of them. Counted in
    // detachedHedgeLegs (the legs reads that returned left running; the
    // legs of reads still in flight are the read concurrency, not
    // accumulation, and do not count). Not
    // permit-gated like backgroundReplicaWritePermits -- a leg must
    // always be started immediately to race for the read's own answer,
    // so admission can't be refused -- so this cap instead gates only
    // whether a read's remaining legs are left detached once the read
    // has already decided its outcome: past this many concurrently
    // tracked hedge legs (see resolveLosers), the remaining ones are
    // joined synchronously right there instead, the same "fall back to
    // synchronous" shape maxInFlightBackgroundReplicaWrites uses past its
    // own cap. Mutable only so tests can shrink it, mirroring
    // maxInFlightBackgroundReplicaWrites.
    //
    // 256, well above hedgeSuspectLateLegs times the replication factor: a
    // cap this low used to be the only thing standing between a read and a
    // stopped owner, and every read past it waited for that owner's request
    // timeout. Now an owner that has stopped answering is moved to the end of
    // the order first (see demoteSilentOwners), so the cap only binds when
    // every owner of a key is slow.
    static volatile int maxInFlightHedgeLoserLegs = 256;

    // An owner with this many hedge legs that were still unanswered when the
    // hedge interval elapsed is treated as having stopped answering and is
    // asked last (see demoteSilentOwners). Counts legs that are late, not
    // merely in flight: a burst of concurrent reads to an owner that
    // answers within the interval has many in flight and none late, while
    // one whose round trip is longer than the interval is demoted by
    // concurrency alone, which only changes the order its replicas are
    // tried in. Mutable only so tests can lower it.
    static volatile int hedgeSuspectLateLegs = 32;

    // Threads (and queue depth) of the hedge-leg pool beyond the detached
    // cap: the legs of reads still in flight, which the cap does not
    // bound. Chosen like REPLICA_WRITER_POOL_HEADROOM, not derived.
    private static final int HEDGE_LEG_POOL_HEADROOM = 16;
    // Idle hedge-leg threads retire after this long: the pool is sized for
    // a stopped owner, not for the steady state.
    private static final long HEDGE_LEG_THREAD_KEEP_ALIVE_SECONDS = 60;

    // Cap on the throwaway dialer pool openCluster spins up to bootstrap-
    // dial every discovered node concurrently (issue #178). Node counts are
    // only bounded by Identify.MAX_NODE_COUNT (65536) — sizing the pool to
    // nodes.size() directly lets a large or malicious discovery reply make
    // the client try to spawn tens of thousands of native threads and die
    // with OutOfMemoryError: unable to create native thread. Dials are I/O-
    // bound (each one is a short connect-and-identify, individually bounded
    // by Identify.CONNECT_TIMEOUT_MS), so a small fixed pool still dials a
    // huge cluster promptly — it just does it in waves instead of all at
    // once. 64, as in the other five SDKs.
    private static final int MAX_BOOTSTRAP_DIALER_THREADS = 64;

    // Threads available to the keep-alive scheduler: one runs the periodic
    // tick, the rest ping idle connections concurrently (see
    // startKeepAlive). A ping that hangs holds its thread until the request
    // timeout, so this is also how many hung nodes can be tolerated before
    // pings to healthy ones queue behind them.
    private static final int MAX_KEEPALIVE_THREADS = 16;

    // Tracks, per connect() target (not per instance — mirrors
    // sdk/typescript/src/client.ts's openTargets), how many open sockets
    // this process still holds for a given "host:port". Purely a
    // programming-error guard: catches "connect() called again for the
    // same target before the previous one was ever released" without
    // affecting behavior — connecting again still works, this only warns.
    private static final ConcurrentHashMap<String, Integer> OPEN_TARGETS = new ConcurrentHashMap<>();

    private static void trackOpenTarget(String key) {
        OPEN_TARGETS.merge(key, 1, Integer::sum);
    }

    private static void untrackOpenTarget(String key) {
        OPEN_TARGETS.computeIfPresent(key, (ignoredKey, count) -> count <= 1 ? null : count - 1);
    }

    private final Object stateLock = new Object();
    private final java.util.concurrent.locks.ReentrantLock refreshLock = new java.util.concurrent.locks.ReentrantLock();
    private final ConcurrentHashMap<String, Object> redialLocks = new ConcurrentHashMap<>();
    private final List<Address> addresses;
    private final byte[] authSecret;
    private final SSLContext tls;
    private final boolean compress;

    /**
     * This client's share of in-flight DEFLATE output — see {@link
     * Compression#maxInflightDecompressedBytes}.
     */
    private final Compression.InflateBudget inflateBudget =
            new Compression.InflateBudget(Compression.maxInflightDecompressedBytes);

    private final int compressionThreshold;
    private final boolean fireAndForgetReplicas;
    private final boolean readRepair;
    private final long reconnectCooldownNanos;

    /**
     * {@code true} when {@link Options#disableReconnectCooldown()} was called: {@link
     * #dialWithCooldown} then never records a cooldown entry at all, so every dial to a known-dead
     * address still pays its own full connect attempt (see {@link Options#reconnectCooldown}'s doc
     * for the Duration.ZERO-means-default rule this complements).
     */
    private final boolean reconnectCooldownDisabled;

    /** Hedged reads (issue #64): 0 means off. See {@link Options#readHedgeAfter}. */
    private final long readHedgeAfterNanos;

    /**
     * SDK proxy mode (issue #122): {@code true} routes {@link #singleConnection}'s reconnect
     * through {@link #reconnectProxy} (retry-same-then-re-fetch-and-pick-another) instead of {@link
     * #dialWithCooldown}'s plain single-address redial. See {@link Options#viaProxy}.
     */
    private final boolean viaProxy;

    /**
     * Every hedge leg currently in flight — including a read's own winning leg while it's still
     * racing — added by {@link #startHedgeLeg} and removed on completion; a losing leg (issue #64)
     * finishes detached on {@link #hedgeLegs}, its result discarded, drained by {@link #close()}
     * exactly like {@link #backgroundReplicaWritePermits}'s writes. Unlike that pool, a leg is
     * never refused admission here — it must always be started immediately to race for its read's
     * own answer — but {@link #maxInFlightHedgeLoserLegs} (issue #276) still bounds how many can
     * accumulate: see {@link #resolveLosers}.
     */
    private final Set<CompletableFuture<?>> hedgedReads = ConcurrentHashMap.newKeySet();

    /**
     * How many of {@link #hedgedReads} a read left running after it returned: the legs {@link
     * #maxInFlightHedgeLoserLegs} bounds. The rest belong to reads still in flight. Package-private
     * for tests.
     */
    final AtomicInteger detachedHedgeLegs = new AtomicInteger();

    /**
     * Serializes a hedge leg's "check closed, then register" against {@link #close()}'s "observe
     * the set empty, then stop draining" (issue #91). Without it a leg could be registered — and
     * dialed against a connection {@link #teardown()} is closing — after the drain had already
     * found the set empty. Held only briefly on both sides (never across a leg's own {@code
     * join()}), so it doesn't serialize the reads themselves.
     */
    private final Object hedgedReadsLock = new Object();

    /**
     * Per owner, the hedge legs that were still unanswered when the hedge interval elapsed and have
     * not finished since. See {@link #demoteSilentOwners}. An entry is removed when its count
     * reaches 0.
     */
    final ConcurrentHashMap<String, Integer> lateHedgeLegs = new ConcurrentHashMap<>();

    /**
     * Per-address reconnect cooldown (see {@link Options#reconnectCooldown}): the address of the
     * most recently failed dial, and how long it stays "down" before another dial to it is
     * attempted. Keyed by address, not slot — {@link #memberConnection}'s slot (node name) can be
     * reassigned to a different address by a refresh, but the address itself is what's actually
     * unreachable. Mirrors TypeScript's reconnectCooldowns.
     */
    private final ConcurrentHashMap<String, CooldownEntry> reconnectCooldowns = new ConcurrentHashMap<>();

    private static final class CooldownEntry {
        final long untilNanos;
        final RuntimeException error;

        CooldownEntry(long untilNanos, RuntimeException error) {
            this.untilNanos = untilNanos;
            this.error = error;
        }
    }

    // Observability for failures this client swallows by design — see
    // stats(). AtomicLong because they're incremented from whichever
    // thread happens to hit the swallow site (foreground calls,
    // background replica writes, a refresh running on any caller's
    // thread).
    private final AtomicLong replicaWriteFailures = new AtomicLong();
    private final AtomicLong readRepairFailures = new AtomicLong();
    private final AtomicLong refreshFailures = new AtomicLong();
    private final AtomicLong backgroundWriteBugs = new AtomicLong();

    /**
     * Issue #125: every {@code R} (transient-failure) response any {@link Connection} this client
     * owns has received — wired into each one via {@link #newTrackedConnection}'s {@code
     * onTransientRetry} callback. See {@link ClientStats#transientRetries()}.
     */
    private final AtomicLong transientRetries = new AtomicLong();

    private java.util.concurrent.Semaphore backgroundReplicaWritePermits;
    // The permit count backgroundReplicaWritePermits was built with,
    // captured so close() can acquire exactly all of them even if a test
    // mutates the static maxInFlightBackgroundReplicaWrites afterwards.
    private int backgroundReplicaWritePermitCount;
    private final java.util.concurrent.Semaphore waitingFollowUpPermits =
            new java.util.concurrent.Semaphore(MAX_WAITING_FOLLOW_UPS);

    /**
     * The address that answered connect() — used both to redial in single mode and as the key for
     * the open-sockets tracker in every mode (mirrors TypeScript's {@code this.url}). Set once,
     * before this client ever opens a socket.
     */
    private String targetKey;

    private volatile boolean closed = false;
    // Gates close() atomically: the volatile boolean above gives
    // visibility but not atomicity, so two concurrent close() calls could
    // both pass a plain check and both run the teardown body (the same
    // check-then-set race Connection.poison() avoids via synchronized).
    private final java.util.concurrent.atomic.AtomicBoolean closeCalled =
            new java.util.concurrent.atomic.AtomicBoolean();
    // Completed by close() (issue #2342): a detached replica follow-up still
    // waiting for its primary's answer stops waiting and sends nothing.
    private final CompletableFuture<Void> closing = new CompletableFuture<>();
    // volatile so a reader sees a redial's new Connection right away.
    // redialLocks (per-slot monitors) give mutual exclusion for the
    // redial itself, but a monitor only guarantees visibility to threads
    // that acquire that *same* lock — and single/Member.connection are
    // read under different locks in different places (stateLock for the
    // keep-alive sweep, no lock at all on singleConnection()'s/
    // memberConnection()'s fast path), so a plain field could let a
    // thread keep seeing a stale, already-closed connection after
    // another thread redialed. volatile fixes the cross-thread
    // visibility on top of the locking that already exists — correct
    // double-checked locking. .NET's Connection sidesteps this by
    // routing every access through _stateLock instead of splitting it
    // across a lock and an unlocked fast path.
    private volatile Connection single; // single-node mode
    private String singleAddress;
    private final Map<String, Member> members = new LinkedHashMap<>(); // cluster mode
    private final List<Connection> retiring = new ArrayList<>();
    // volatile: written under stateLock by the refresh, read lock-free on
    // the request path (ring == null picks single-node vs cluster routing,
    // ring.owners(...) routes). HashRing is immutable, so a reader sees
    // either the old ring or the new one, never a torn one; ring and
    // replication are not updated atomically together, which only ever
    // yields a momentarily stale replication count.
    private volatile HashRing ring;
    private volatile int replication = 1;
    private volatile long lastFetchNanos = System.nanoTime();
    private final AtomicReference<CompletableFuture<Void>> staleRefresh = new AtomicReference<>();
    private volatile int preferredAddress;
    // When the current or last refresh began, and when the last one ended
    // (successfully or not), for maybeRefresh (issue #1582). Both are
    // guarded by refreshLock; lastRefreshEnded is false until a refresh has
    // run, so the first forced one is never throttled.
    private long lastFetchStartedNanos = System.nanoTime();
    private long lastRefreshEndNanos;
    private boolean lastRefreshEnded;

    private ExecutorService replicaWriters;

    /**
     * Issue #500: the pool for the permit-gated background legs only — fire-and-forget replica
     * writes (set, delete, setMany) and read repair — sized to {@link
     * #backgroundReplicaWritePermitCount} threads over a queue of the same depth, plus one thread
     * for each follow-up that has parked ({@link BackgroundSlot}). Every leg that lands here holds
     * a permit from {@link #backgroundReplicaWritePermits}, or once parked one from {@link
     * #waitingFollowUpPermits}, so no more legs than threads are ever in flight and the pool can never be full: the "caller runs the task" overflow policy
     * shared with {@link #replicaWriters} is unreachable here in practice. That is the point of the
     * split — on the shared pool, a burst of the legs no permit bounds (synchronous fallbacks,
     * batched get/set owner legs) could fill the queue and make a permit-holding fire-and-forget
     * {@code set()} run its replica leg inline, blocking the caller the option promises to return
     * to as soon as the primary acks.
     */
    private java.util.concurrent.ThreadPoolExecutor backgroundLegs;

    private final WriteOrder writes = new WriteOrder();

    /**
     * The pool for hedge legs (issue #1451), every leg of a hedged read included: a leg to an owner
     * that has stopped answering holds a thread for the request timeout, and on {@link
     * #replicaWriters} a burst of such legs within one hedge interval filled that pool's 48 threads
     * and 48-deep queue, so the replica writes and batched owner legs queued behind them and
     * further hedge legs ran on the caller's own thread — the stall hedging exists to avoid. Sized
     * from what can accumulate here, {@link #maxInFlightHedgeLoserLegs} plus headroom for the legs
     * of reads in flight, with idle threads retiring, and with the same "caller runs the task"
     * overflow policy.
     */
    private ExecutorService hedgeLegs;

    private ScheduledExecutorService keepAlive;

    private static final class Member {
        String address;
        // volatile for the same cross-thread visibility reason as
        // `single` above — see that field's comment. null for a member
        // that discovery listed but that this client couldn't reach when
        // it bootstrapped (issue #67): it stays routable — a request for
        // one of its keys fails over the same way it would after a
        // mid-life node death — and the next request after the reconnect
        // cooldown redials it (see memberConnection).
        volatile Connection connection;

        Member(String address, Connection connection) {
            this.address = address;
            this.connection = connection;
        }
    }

    private NanocachedClient(
            List<Address> addresses,
            byte[] authSecret,
            SSLContext tls,
            boolean compress,
            int compressionThreshold,
            boolean fireAndForgetReplicas,
            boolean readRepair,
            Duration reconnectCooldown,
            boolean reconnectCooldownDisabled,
            Duration readHedgeAfter,
            boolean viaProxy) {
        this.addresses = List.copyOf(addresses);
        this.authSecret = authSecret;
        this.tls = tls;
        this.compress = compress;
        this.compressionThreshold = compressionThreshold;
        this.fireAndForgetReplicas = fireAndForgetReplicas;
        this.readRepair = readRepair;
        this.reconnectCooldownNanos = reconnectCooldown.toNanos();
        this.reconnectCooldownDisabled = reconnectCooldownDisabled;
        this.readHedgeAfterNanos = readHedgeAfter != null ? readHedgeAfter.toNanos() : 0;
        this.viaProxy = viaProxy;
    }

    public static NanocachedClient connect(Options options) {
        if (options.addresses.isEmpty()) {
            throw new IllegalArgumentException("nanocached: connect() needs a non-empty addresses list");
        }
        // Mirrors the Go SDK's Connect-time rejection: a negative
        // threshold would otherwise silently force every set() to
        // attempt compression regardless of value size (audit
        // finding).
        if (options.compressionThreshold < 0) {
            throw new IllegalArgumentException(
                    "nanocached: compressionThreshold must not be negative, got " + options.compressionThreshold);
        }
        // Issue #488: an option that can have no effect in this
        // configuration is a misconfiguration, not something to ignore
        // quietly.
        if (options.viaProxy && options.readHedgeAfter != null) {
            throw new IllegalArgumentException("nanocached: readHedgeAfter has no effect with viaProxy "
                    + "(a proxy connection has no replicas to hedge to); unset one of them");
        }
        if (options.ca != null && !options.tls) {
            throw new IllegalArgumentException(
                    "nanocached: ca is only used when tls is enabled; enable tls or unset ca");
        }

        SSLContext sslContext = buildSslContext(options.tls, options.ca);
        NanocachedClient client = new NanocachedClient(
                options.addresses,
                options.authSecret,
                sslContext,
                options.compress,
                options.compressionThreshold,
                options.fireAndForgetReplicas,
                options.readRepair,
                options.reconnectCooldown,
                options.reconnectCooldownDisabled,
                options.readHedgeAfter,
                options.viaProxy);

        // SDK proxy mode (issue #122): a wholly different connect flow —
        // fetch a proxy roster via `Q` rather than a node list via `L`,
        // then dial one proxy at random — so it gets its own top-level
        // branch rather than being threaded through every arm of the
        // node/cluster loop below.
        if (client.viaProxy) {
            return connectViaProxy(client);
        }

        // Walk the addresses until one yields a working target; an address
        // that is unreachable, warming up (B, discovery HA), or knows no live
        // nodes is skipped — the next replica may do better.
        RuntimeException lastError = null;
        for (Address address : client.addresses) {
            String key = address.host() + ":" + address.port();

            // Only meaningful for a single explicit target: with an
            // addresses list, another client instance legitimately holding
            // connections to the same address makes this heuristic
            // false-positive (issue #12).
            if (client.addresses.size() == 1 && OPEN_TARGETS.containsKey(key)) {
                System.err.println("nanocached: connect() called for "
                        + key
                        + " while a previous connection to it is still open — was close() forgotten?");
            }

            Identify.Result identified;
            try {
                identified = Identify.connectAndIdentify(address.host(), address.port(), client.authSecret, client.tls);
            } catch (Identify.UnexpectedHandshakeReply garbage) {
                // The plain exception connect() is documented to throw (the
                // handshake's own type is for the ring members' dial paths).
                lastError = new NanocachedException(garbage.getMessage());
                continue;
            } catch (IOException | RuntimeException error) {
                lastError = error instanceof RuntimeException runtime
                        ? runtime
                        : new NanocachedException.ConnectionLost(error.getMessage(), error);
                continue;
            }

            try {
                client.targetKey = key;
                client.preferredAddress = client.addresses.indexOf(address);

                if (identified instanceof Identify.NodeTarget node) {
                    if (client.addresses.size() > 1) {
                        System.err.println("nanocached: "
                                + key
                                + " is a cache node, so this client is pinned to that single server —"
                                + " the "
                                + (client.addresses.size() - 1)
                                + " remaining address(es)"
                                + " will not be used. Point addresses at discovery servers for cluster"
                                + " routing and failover.");
                    }
                    client.single = client.newTrackedConnection(node);
                    client.singleAddress = key;
                    client.startKeepAlive();
                    return client;
                }

                Identify.ClusterTarget cluster = (Identify.ClusterTarget) identified;
                if (cluster.nodes().isEmpty()) {
                    lastError = new NanocachedException(
                            "nanocached: no live nodes registered with the discovery server at " + key);
                    continue;
                }

                client.openCluster(cluster);
                client.startKeepAlive();
                return client;
            } catch (IOException error) {
                client.teardown();
                throw new NanocachedException.ConnectionLost(error.getMessage(), error);
            } catch (RuntimeException error) {
                client.teardown();
                throw error;
            }
        }

        throw lastError != null ? lastError : new NanocachedException("nanocached: could not connect to any address");
    }

    /**
     * SDK proxy mode (issue #122) connect: walks {@code client.addresses} exactly like {@link
     * #connect}'s own loop does for the non-proxy path — same per-address tolerance for a busy
     * ({@code B}, discovery HA startup grace) or unreachable seed, same {@code lastError} fallback
     * message — but fetches the proxy roster ({@code Q}) instead of the node list ({@code L}), and
     * stops at the first seed that serves a non-empty one: unlike {@link #openCluster}, this never
     * goes back to a different discovery seed for a second opinion on the roster once one seed has
     * answered.
     *
     * <p>An address that identifies as a cache node is a hard, non-tolerated error (unlike a
     * busy/unreachable seed) — proxy mode needs a ring to fetch a roster from, and pointing it at a
     * node instead is a configuration mistake no amount of address fail-over fixes, so this fails
     * fast naming the address rather than silently trying the next one.
     */
    private static NanocachedClient connectViaProxy(NanocachedClient client) {
        RuntimeException lastError = null;
        for (Address address : client.addresses) {
            String key = address.host() + ":" + address.port();

            if (client.addresses.size() == 1 && OPEN_TARGETS.containsKey(key)) {
                System.err.println("nanocached: connect() called for "
                        + key
                        + " while a previous connection to it is still open — was close() forgotten?");
            }

            Identify.Result identified;
            try {
                identified = Identify.connectAndIdentify(
                        address.host(), address.port(), client.authSecret, client.tls, true);
            } catch (Identify.UnexpectedHandshakeReply garbage) {
                lastError = new NanocachedException(garbage.getMessage());
                continue;
            } catch (IOException | RuntimeException error) {
                lastError = error instanceof RuntimeException runtime
                        ? runtime
                        : new NanocachedException.ConnectionLost(error.getMessage(), error);
                continue;
            }

            client.targetKey = key;
            client.preferredAddress = client.addresses.indexOf(address);

            if (identified instanceof Identify.NodeTarget node) {
                try {
                    node.socket().close();
                } catch (IOException ignored) {
                    // Best-effort cleanup — the config error below is what matters.
                }
                throw new NanocachedException(
                        "nanocached: viaProxy requires a discovery address, but " + key + " is a cache node");
            }

            List<DiscoveredNode> proxies = ((Identify.ProxyRosterTarget) identified).proxies();
            if (proxies.isEmpty()) {
                lastError = new NanocachedException(
                        "nanocached: no proxies registered with the discovery server at " + key);
                continue;
            }

            try {
                return connectToOneProxy(client, proxies);
            } catch (RuntimeException error) {
                client.teardown();
                throw error;
            }
        }

        throw lastError != null ? lastError : new NanocachedException("nanocached: could not connect to any address");
    }

    /**
     * Dials one proxy from {@code proxies}, in random order — spreads a client fleet across the
     * whole proxy tier instead of piling everyone onto whichever entry happens to be first —
     * returning as soon as one accepts. A proxy identifies exactly like a cache node on the wire
     * (full G/S/D, never {@code W}: it owns every key), so {@link #openNodeConnectionOrThrow} — the
     * same dial this class uses for any ordinary node — is exactly right here too; every entry
     * unreachable is this SDK's normal connect error.
     */
    private static NanocachedClient connectToOneProxy(NanocachedClient client, List<DiscoveredNode> proxies) {
        List<DiscoveredNode> shuffled = new ArrayList<>(proxies);
        java.util.Collections.shuffle(shuffled);

        RuntimeException lastError = null;
        for (DiscoveredNode proxy : shuffled) {
            try {
                client.single = client.openNodeConnectionOrThrow(proxy.address());
            } catch (RuntimeException error) {
                lastError = error;
                continue;
            }
            client.singleAddress = proxy.address();
            client.startKeepAlive();
            return client;
        }

        throw lastError != null
                ? lastError
                : new NanocachedException("nanocached: no proxies registered with discovery");
    }

    /**
     * Builds the TLS context to dial with, or {@code null} for a plain connection. {@code ca} is
     * silently ignored when {@code tlsEnabled} is false; an unreadable/unparseable CA file is a
     * connect-time error.
     */
    private static SSLContext buildSslContext(boolean tlsEnabled, Path ca) {
        if (!tlsEnabled) return null;

        if (ca == null) {
            try {
                return SSLContext.getDefault();
            } catch (NoSuchAlgorithmException error) {
                throw new NanocachedException("nanocached: no default SSL context available: " + error.getMessage());
            }
        }

        try {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certificates;
            try (InputStream in = Files.newInputStream(ca)) {
                certificates = factory.generateCertificates(in);
            }
            if (certificates.isEmpty()) {
                throw new NanocachedException("nanocached: ca file " + ca + " contains no certificates");
            }

            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            int index = 0;
            for (Certificate certificate : certificates) {
                trustStore.setCertificateEntry("ca-" + index++, certificate);
            }

            TrustManagerFactory trustManagerFactory =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagerFactory.init(trustStore);

            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trustManagerFactory.getTrustManagers(), null);
            return context;
        } catch (IOException | GeneralSecurityException error) {
            throw new NanocachedException.ConnectionLost(
                    "nanocached: could not load ca file " + ca + ": " + error.getMessage(), error);
        }
    }

    /**
     * One bootstrap dial's outcome (issue #67): a live connection, or a connection-level failure to
     * tolerate — exactly one of {@link #connection}/{@link #error} is set. A hard failure (an
     * unparseable address) is a distinct, non-tolerated case — see {@link #hard} and {@link
     * #dialBootstrapNode}.
     */
    private static final class DialOutcome {
        final Connection connection;
        final RuntimeException error;
        final boolean hard;

        /**
         * Set when the address identified as something other than a cache node: the dead member's
         * error is a not-sent lost connection, but a connect that reaches no node reports this
         * exception.
         */
        final RuntimeException nonNodeConnectError;

        final boolean skippedForCooldown;

        private DialOutcome(Connection connection, RuntimeException error, boolean hard) {
            this(connection, error, hard, null);
        }

        private DialOutcome(
                Connection connection, RuntimeException error, boolean hard, RuntimeException nonNodeConnectError) {
            this(connection, error, hard, nonNodeConnectError, false);
        }

        private DialOutcome(
                Connection connection,
                RuntimeException error,
                boolean hard,
                RuntimeException nonNodeConnectError,
                boolean skippedForCooldown) {
            this.connection = connection;
            this.error = error;
            this.hard = hard;
            this.nonNodeConnectError = nonNodeConnectError;
            this.skippedForCooldown = skippedForCooldown;
        }

        static DialOutcome nonNode(String address, RuntimeException connectError) {
            return new DialOutcome(
                    null,
                    new NanocachedException.ConnectionLost(
                            "nanocached: " + address + " does not identify as a cache node", null, true),
                    false,
                    connectError);
        }

        static DialOutcome success(Connection connection) {
            return new DialOutcome(connection, null, false);
        }

        static DialOutcome tolerable(RuntimeException error) {
            return new DialOutcome(null, error, false);
        }

        static DialOutcome hard(RuntimeException error) {
            return new DialOutcome(null, error, true);
        }

        static DialOutcome skippedForCooldown(RuntimeException cooldownError) {
            return new DialOutcome(null, cooldownError, false, null, true);
        }
    }

    /**
     * Dials and identifies one node discovery listed, for {@link #openCluster}'s concurrent
     * bootstrap (issue #67). Never throws: a connection-level failure — the dial itself failing, or
     * the identify exchange failing or being rejected — is tolerated and comes back as {@link
     * DialOutcome#tolerable}, exactly the class of failure {@link #dialWithCooldown} already
     * tolerates on a lazy redial, and so is an address that identifies as something other than a
     * cache node (a discovery or proxy process that reused the IP). An unparseable address is a
     * hard error and stays one — reported as {@link DialOutcome#hard} rather than thrown directly,
     * so {@link #openCluster} can close whatever the other concurrent dials already opened before
     * it aborts the whole bootstrap.
     */
    private DialOutcome dialBootstrapNode(DiscoveredNode node) {
        String address = node.address();
        int separator = address.lastIndexOf(':');
        Integer port = separator == -1 ? null : parsePort(address.substring(separator + 1));
        if (separator == -1 || port == null) {
            return DialOutcome.hard(new NanocachedException.ConnectionLost(
                    "nanocached: invalid node address from discovery server: " + address, null, true));
        }
        String host = address.substring(0, separator);

        Identify.Result identified;
        try {
            identified = Identify.connectAndIdentify(host, port, authSecret, tls);
        } catch (Identify.UnexpectedHandshakeReply garbage) {
            return DialOutcome.tolerable(handshakeNotSent(address));
        } catch (IOException | RuntimeException error) {
            if (isFailedDiscoveryReply(error)) return DialOutcome.nonNode(address, (RuntimeException) error);
            return DialOutcome.tolerable(
                    error instanceof RuntimeException runtime
                            ? runtime
                            : new NanocachedException.ConnectionLost(
                                    "nanocached: could not connect to " + address + ": " + error.getMessage(), error));
        }

        if (!(identified instanceof Identify.NodeTarget nodeTarget)) {
            // Same not-sent lost-connection error the lazy redial path uses
            // (issue #1802): an address whose IP was reused by a discovery
            // or proxy process is a dead member with a reconnect cooldown,
            // not a reason to fail every new client's connect.
            return DialOutcome.nonNode(
                    address,
                    new NanocachedException("nanocached: discovery server returned a non-node address: " + address));
        }

        try {
            return DialOutcome.success(newTrackedConnection(nodeTarget));
        } catch (IOException error) {
            return DialOutcome.tolerable(new NanocachedException.ConnectionLost(
                    "nanocached: could not connect to " + address + ": " + error.getMessage(), error));
        }
    }

    /**
     * {@link #dialBootstrapNode} for a node a refresh just discovered, but honoring the per-address
     * reconnect cooldown ({@link #dialWithCooldown}'s rule): an address whose dial failed within
     * the cooldown window is not dialed again, it fails with the error that armed the cooldown.
     */
    private DialOutcome dialRefreshNode(DiscoveredNode node) {
        CooldownEntry cooldown = reconnectCooldowns.get(node.address());
        if (cooldown != null && System.nanoTime() < cooldown.untilNanos) {
            return DialOutcome.skippedForCooldown(cooldown.error);
        }
        return dialBootstrapNode(node);
    }

    /**
     * Dials every node discovery listed, concurrently, on a short-lived pool capped at {@link
     * #MAX_BOOTSTRAP_DIALER_THREADS} — {@link #replicaWriters} doesn't exist yet at this point,
     * since building it needs {@link #replication} from this same cluster response, so bootstrap
     * dialing gets its own throwaway executor rather than reusing it. Every dial still honors the
     * same per-dial connect timeout as any other identify exchange (see {@code
     * Identify.CONNECT_TIMEOUT_MS}).
     *
     * <p>A node that can't be reached (issue #67: typically one that just died and discovery hasn't
     * evicted yet — its liveness window is seconds long, and every key is still served by another
     * owner once replication &gt; 1) is installed as a member without a connection and with its
     * reconnect cooldown armed — exactly the state a member is in after dying mid-life (see {@link
     * #dialWithCooldown}) — so requests for its keys fail over per request instead of the whole
     * {@code connect()} call failing, and the next request after the cooldown redials it. Only a
     * cluster with <em>no</em> reachable node fails, with the last dial error.
     *
     * <p>A hard failure — an unparseable address — aborts the whole bootstrap regardless of how any
     * other node fared, exactly as a sequential dial hitting the same condition always has; every
     * connection another concurrent dial already opened is closed first so this doesn't leak a
     * socket for a node this client will now never adopt.
     */
    /**
     * Drops repeated node names from discovery's raw list, first occurrence winning — the same
     * stance {@link HashRing}'s constructor takes (issues #328/#360), carried into the connection
     * layer (issue #461, mirroring Go's {@code dedupeDiscoveredNodes} from issue #389). Without
     * this, {@link #openCluster} and {@link #refreshNodeList} would dial every listed occurrence of
     * a duplicated name and then write each dial's outcome into {@code members} keyed by that name
     * — the last write wins, silently leaking any live connection an earlier occurrence already
     * installed (never closed, invisible to the no-longer-listed close sweep and to {@link
     * #stats}). Deduping before dialing also avoids a wasteful, racy double-dial of the same node.
     */
    private static List<DiscoveredNode> dedupeDiscoveredNodes(List<DiscoveredNode> nodes) {
        Set<String> seen = new HashSet<>(nodes.size());
        List<DiscoveredNode> deduped = new ArrayList<>(nodes.size());
        for (DiscoveredNode node : nodes) {
            if (seen.add(node.name())) {
                deduped.add(node);
            }
        }
        return deduped;
    }

    /**
     * Runs {@code dial} for every node in {@code nodes} on a short-lived pool capped at {@link
     * #MAX_BOOTSTRAP_DIALER_THREADS} and returns the outcomes in input order. Shared by {@link
     * #openCluster} and {@link #refreshNodeList}: both dial a whole roster (or the part of it that
     * is new) in waves rather than one node at a time, so k unreachable nodes cost about one
     * connect timeout per wave instead of k of them.
     */
    private List<DialOutcome> dialConcurrently(
            List<DiscoveredNode> nodes, java.util.function.Function<DiscoveredNode, DialOutcome> dial) {
        List<DialOutcome> outcomes = new ArrayList<>(nodes.size());
        if (nodes.isEmpty()) {
            return outcomes;
        }
        ExecutorService dialers = Executors.newFixedThreadPool(
                Math.max(1, Math.min(nodes.size(), MAX_BOOTSTRAP_DIALER_THREADS)), runnable -> {
                    Thread thread = new Thread(runnable, "nanocached-bootstrap-dial");
                    thread.setDaemon(true);
                    return thread;
                });
        List<CompletableFuture<DialOutcome>> futures = new ArrayList<>(nodes.size());
        try {
            for (DiscoveredNode node : nodes) {
                futures.add(CompletableFuture.supplyAsync(() -> dial.apply(node), dialers));
            }
            for (CompletableFuture<DialOutcome> future : futures) {
                outcomes.add(future.join());
            }
        } finally {
            dialers.shutdown();
        }
        return outcomes;
    }

    private void openCluster(Identify.ClusterTarget cluster) {
        List<DiscoveredNode> nodes = dedupeDiscoveredNodes(cluster.nodes());

        List<DialOutcome> outcomes = dialConcurrently(nodes, this::dialBootstrapNode);

        RuntimeException hardError = null;
        for (DialOutcome outcome : outcomes) {
            if (outcome.hard && hardError == null) hardError = outcome.error;
        }
        if (hardError != null) {
            for (DialOutcome outcome : outcomes) {
                if (outcome.connection != null) outcome.connection.close();
            }
            // A first connect against such an address is a configuration
            // error, not a node to route around: a plain exception with the
            // same message, as in the Python and .NET SDKs. Only the
            // refresh and lazy-redial paths use the ConnectionLost form.
            throw new NanocachedException(hardError.getMessage());
        }

        List<String> names = new ArrayList<>(nodes.size());
        int reachable = 0;
        RuntimeException lastError = null;
        RuntimeException lastNonNodeConnectError = null;
        for (int i = 0; i < nodes.size(); i++) {
            DiscoveredNode node = nodes.get(i);
            DialOutcome outcome = outcomes.get(i);
            names.add(node.name());
            if (outcome.connection != null) {
                members.put(node.name(), new Member(node.address(), outcome.connection));
                reachable++;
            } else {
                members.put(node.name(), new Member(node.address(), null));
                armReconnectCooldown(node.address(), outcome.error);
                lastError = outcome.error;
                lastNonNodeConnectError = outcome.nonNodeConnectError;
            }
        }

        if (reachable == 0) {
            if (lastNonNodeConnectError != null) {
                // No node reachable and the last failure was a non-node
                // answer: a configuration error, as before (the dead
                // members keep the not-sent lost-connection error).
                throw lastNonNodeConnectError;
            }
            throw lastError != null
                    ? lastError
                    : new NanocachedException("nanocached: could not reach any node in the cluster");
        }

        ring = new HashRing(names);
        replication = cluster.replication();
        backgroundReplicaWritePermitCount = maxInFlightBackgroundReplicaWrites;
        backgroundReplicaWritePermits = new java.util.concurrent.Semaphore(backgroundReplicaWritePermitCount);
        replicaWriters = newReplicaWriterPool(backgroundReplicaWritePermitCount + REPLICA_WRITER_POOL_HEADROOM);
        backgroundLegs = newReplicaWriterPool(backgroundReplicaWritePermitCount);
        hedgeLegs = newHedgeLegPool(maxInFlightHedgeLoserLegs + HEDGE_LEG_POOL_HEADROOM);
    }

    /**
     * {@link #newReplicaWriterPool} for hedge legs (issue #1451): the same bounds in both
     * dimensions and the same overflow policy, but idle threads retire after {@link
     * #HEDGE_LEG_THREAD_KEEP_ALIVE_SECONDS}, since the pool is sized for the legs a stopped owner
     * can hold, not for the steady state.
     */
    static ExecutorService newHedgeLegPool(int threads) {
        java.util.concurrent.ThreadPoolExecutor pool = new java.util.concurrent.ThreadPoolExecutor(
                threads,
                threads,
                HEDGE_LEG_THREAD_KEEP_ALIVE_SECONDS,
                TimeUnit.SECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(threads),
                runnable -> {
                    Thread thread = new Thread(runnable, "nanocached-hedge-leg");
                    thread.setDaemon(true);
                    return thread;
                },
                (runnable, executor) -> {
                    if (executor.isShutdown()) {
                        throw new RejectedExecutionException("hedge leg pool is shut down");
                    }
                    runnable.run();
                });
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    /**
     * A leg pool bounded in both dimensions (issue #486): {@code threads} fixed threads (not
     * newCachedThreadPool, which grows one thread per submitted task with no cap — see
     * REPLICA_WRITER_POOL_HEADROOM) over a queue of the same depth. Two instances (issue #500):
     * {@link #replicaWriters} for the legs nothing bounds ahead of the pool — synchronous-fallback
     * replica legs and the batched get/set owner legs, limited only by how many calls the
     * application has in flight; {@link #hedgeLegs} for the hedge legs (issue #1451); and {@link
     * #backgroundLegs} for the permit-gated fire-and-forget legs, which can never fill it. When the
     * queue is full the submitter runs the task itself — the same synchronous fallback every call
     * site already has for the permit-exhausted case — which applies back-pressure to the caller
     * producing the burst, and only to that caller now that a permit-holding fire-and-forget leg no
     * longer shares the queue. A pool that has been shut down still rejects with
     * RejectedExecutionException, so each call site's existing "close() raced us, run inline"
     * handling keeps working (the default CallerRunsPolicy would silently discard the task in that
     * case and leave its CompletableFuture never completing).
     */
    static java.util.concurrent.ThreadPoolExecutor newReplicaWriterPool(int threads) {
        java.util.concurrent.ThreadPoolExecutor pool = new java.util.concurrent.ThreadPoolExecutor(
                threads,
                threads,
                0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(threads),
                runnable -> {
                    Thread thread = new Thread(runnable, "nanocached-replica-writer");
                    thread.setDaemon(true);
                    return thread;
                },
                (runnable, executor) -> {
                    if (executor.isShutdown()) {
                        throw new RejectedExecutionException("replica writer pool is shut down");
                    }
                    runnable.run();
                });
        return pool;
    }

    // ── 公開 API ──────────────────────────────────────────────────

    /** How many nodes hold each key (client-side replication) — 1 against a single node. */
    public int replication() {
        return ring != null ? replication : 1;
    }

    public boolean isClosed() {
        return closed;
    }

    // Compare-and-set (issue #141): "A"/"P" are the two bare, non-digest
    // <cond> tokens k understands — see cas()/casSet below. A digest is
    // always exactly 32 lowercase hex characters (CAS_TOKEN_PATTERN),
    // never confusable with either.
    private static final String CAS_ABSENT = "A";
    private static final String CAS_PRESENT = "P";
    private static final Pattern CAS_TOKEN_PATTERN = Pattern.compile("[0-9a-f]{32}");

    /**
     * SHA-256 of {@code value}, truncated to its first 16 bytes (128 bits), lowercase hex-encoded
     * (32 characters) — the CAS content digest (issue #141), computed identically by the server and
     * every SDK; see docs/protocol.html#cas for the pinned cross-language test vector. Public and
     * static so code that already holds a value (the JCache adapter, issue #118, computing an
     * expected token for its getAndPut family without a prior GET) can compute one directly — see
     * {@link #replace(byte[], String, byte[], long)}'s doc for why that path is only safe when the
     * reconstruction is byte-identical to what the server actually stores, unlike a token taken
     * from {@link #getWithToken}, which always is.
     */
    public static String contentDigest(byte[] value) {
        MessageDigest sha256;
        try {
            sha256 = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            // Every JDK ships SHA-256 (a JLS-mandated MessageDigest algorithm).
            throw new AssertionError(impossible);
        }
        byte[] digest = sha256.digest(value);
        StringBuilder hex = new StringBuilder(32);
        for (int i = 0; i < 16; i++) {
            hex.append(Character.forDigit((digest[i] >> 4) & 0xF, 16));
            hex.append(Character.forDigit(digest[i] & 0xF, 16));
        }
        return hex.toString();
    }

    /**
     * Rejects a {@code token} that isn't a well-formed CAS digest (issue #141) — exactly 32
     * lowercase hex characters, the only shape {@link #contentDigest}/{@link #getWithToken} ever
     * produce. Catches an obviously wrong value (a stale/truncated copy-paste, or accidentally
     * passing something other than a digest) before it reaches the wire, where — unlike a
     * length-prefixed field — a malformed {@code <cond>} has no way to be distinguished from a bare
     * token like the digest's own {@code "a"}-prefixed hex happening to collide with neither {@code
     * "A"} nor {@code "P"}.
     */
    private static void validateToken(String token) {
        if (token == null || !CAS_TOKEN_PATTERN.matcher(token).matches()) {
            throw new IllegalArgumentException("nanocached: token must be a 32-character lowercase hex digest "
                    + "(from contentDigest/getWithToken), got: "
                    + token);
        }
    }

    /**
     * A namespace-scoped handle (namespaces, issue #105) — see {@link Namespace}. {@code namespace}
     * is UTF-8 encoded, matching every other key-ish {@code String} overload in this class.
     */
    public Namespace namespace(String namespace) {
        return namespace(utf8(namespace, "namespace"));
    }

    /**
     * As {@link #namespace(String)}. An empty {@code namespace} is not rejected — it returns a
     * handle equivalent to this client itself (the same legacy wire frames and routing, per the
     * namespaces spec).
     */
    public Namespace namespace(byte[] namespace) {
        return new Namespace(namespace);
    }

    /**
     * A lightweight, namespace-scoped view of this client (namespaces, issue #105): the same {@code
     * get}/{@code getBytes}/{@code set}/ {@code delete} surface {@link NanocachedClient} itself
     * exposes, every key scoped to {@link #namespace()} — the same key name in two namespaces (or
     * the default, un-namespaced keyspace) is three independent entries, since the namespace enters
     * the HRW routing hash alongside the key (see {@link HashRing}) and leads the body of the
     * {@code g}/{@code s}/{@code d} wire frames (see {@link Connection}).
     *
     * <p>Obtained via {@link #namespace(byte[])}/{@link #namespace(String)}; cheap (holds only the
     * namespace bytes and this client's own reference — no networking of its own), shares this
     * client's connections, and forwards every call to this client's internal (namespace, key)
     * methods rather than duplicating them — routing, replication fan-out, hedged reads, {@code W}
     * refresh-and-retry, response tags, and compression all behave exactly as they do for the
     * un-namespaced API. Invalid once {@link #close()} has run, raising the same {@link
     * NanocachedException.AlreadyClosed} a direct call on this client would.
     */
    public final class Namespace {
        private final byte[] namespace;

        private Namespace(byte[] namespace) {
            // Copied, like the getter below: this array is reused for every
            // call the handle makes, so a caller who later overwrites the
            // buffer they passed in would otherwise re-scope the handle
            // (different HRW owner, different namespace in the frames).
            this.namespace = namespace.clone();
        }

        /**
         * The namespace this handle scopes every call to. A defensive copy — unlike a key or value,
         * which this SDK never clones on the way in or out, this array is reused for every future
         * call this handle makes, so handing back the live reference would let a caller who mutates
         * it corrupt this handle's routing from then on.
         */
        public byte[] namespace() {
            return namespace.clone();
        }

        /**
         * Returns the value decoded as strict UTF-8, or {@code Optional.empty()} when the key is
         * missing.
         *
         * @throws UncheckedIOException if the stored value is not valid UTF-8
         */
        public Optional<String> get(String key) {
            return get(utf8(key, "key"));
        }

        /** As {@link #get(String)}. */
        public Optional<String> get(byte[] key) {
            return getBytes(key).map(NanocachedClient::decodeUtf8Strict);
        }

        /** Returns the raw value, or {@code Optional.empty()} when the key is missing. */
        public Optional<byte[]> getBytes(String key) {
            return getBytes(utf8(key, "key"));
        }

        /**
         * As {@link #getBytes(String)}. Same semantics as {@link NanocachedClient#getBytes(byte[])}
         * — compression, read repair, hedged reads — just scoped to {@link #namespace()}.
         */
        public Optional<byte[]> getBytes(byte[] key) {
            return NanocachedClient.this.getBytes(namespace, key);
        }

        /** As {@link #getWithToken(byte[])}. */
        public Optional<CasEntry> getWithToken(String key) {
            return getWithToken(utf8(key, "key"));
        }

        /**
         * As {@link NanocachedClient#getWithToken(byte[])}, scoped to {@link #namespace()} (issue
         * #141).
         */
        public Optional<CasEntry> getWithToken(byte[] key) {
            return NanocachedClient.this.getWithToken(namespace, key);
        }

        /**
         * As {@link NanocachedClient#getMany(List)}, scoped to {@link #namespace()} (issue #151).
         */
        public Map<String, String> getMany(List<String> keys) {
            return NanocachedClient.this.getManyDecoded(namespace, keys);
        }

        /**
         * As {@link NanocachedClient#getManyBytes(List)}, scoped to {@link #namespace()} (issue
         * #151).
         */
        public Map<String, byte[]> getManyBytes(List<String> keys) {
            return NanocachedClient.this.getManyBytes(namespace, keys);
        }

        /**
         * As {@link NanocachedClient#getManyBytes(byte[][])}, scoped to {@link #namespace()} (issue
         * #160).
         */
        public byte[][] getManyBytes(byte[][] keys) {
            return NanocachedClient.this.getManyBytes(namespace, keys);
        }

        /**
         * As {@link NanocachedClient#touchMany(List, long)}, scoped to {@link #namespace()} (issue
         * #871).
         */
        public Map<String, Boolean> touchMany(List<String> keys, long ttlSeconds) {
            return NanocachedClient.this.touchMany(namespace, keys, ttlSeconds);
        }

        /**
         * As {@link NanocachedClient#touchMany(byte[][], long)}, scoped to {@link #namespace()}
         * (issue #871).
         */
        public boolean[] touchMany(byte[][] keys, long ttlSeconds) {
            return NanocachedClient.this.touchMany(namespace, keys, ttlSeconds);
        }

        /**
         * As {@link NanocachedClient#getManyAndTouch(List, long)}, scoped to {@link #namespace()}
         * (issue #871).
         */
        public Map<String, String> getManyAndTouch(List<String> keys, long ttlSeconds) {
            return NanocachedClient.this.getManyAndTouchDecoded(namespace, keys, ttlSeconds);
        }

        /**
         * As {@link NanocachedClient#getManyAndTouchBytes(List, long)}, scoped to {@link
         * #namespace()} (issue #871).
         */
        public Map<String, byte[]> getManyAndTouchBytes(List<String> keys, long ttlSeconds) {
            return NanocachedClient.this.getManyAndTouchBytes(namespace, keys, ttlSeconds);
        }

        /**
         * As {@link NanocachedClient#getManyAndTouchBytes(byte[][], long)}, scoped to {@link
         * #namespace()} (issue #871).
         */
        public byte[][] getManyAndTouchBytes(byte[][] keys, long ttlSeconds) {
            return NanocachedClient.this.getManyAndTouchBytes(namespace, keys, ttlSeconds);
        }

        public void set(String key, String value) {
            set(key, value, 0L);
        }

        public void set(String key, String value, long ttlSeconds) {
            set(utf8(key, "key"), utf8(value, "value"), ttlSeconds);
        }

        public void set(byte[] key, byte[] value) {
            set(key, value, 0L);
        }

        /**
         * As {@link NanocachedClient#set(byte[], byte[], long)}, scoped to {@link #namespace()}.
         */
        public void set(byte[] key, byte[] value, long ttlSeconds) {
            NanocachedClient.this.set(namespace, key, value, ttlSeconds);
        }

        public boolean delete(String key) {
            return delete(utf8(key, "key"));
        }

        /** Returns whether the key existed before this call, scoped to {@link #namespace()}. */
        public boolean delete(byte[] key) {
            return NanocachedClient.this.delete(namespace, key);
        }

        /** As {@link NanocachedClient#touch(String, long)}, scoped to {@link #namespace()}. */
        public boolean touch(String key, long ttlSeconds) {
            return touch(utf8(key, "key"), ttlSeconds);
        }

        /** As {@link #touch(String, long)}. */
        public boolean touch(byte[] key, long ttlSeconds) {
            return NanocachedClient.this.touch(namespace, key, ttlSeconds);
        }

        /**
         * As {@link NanocachedClient#getAndTouch(String, long)}, scoped to {@link #namespace()}.
         */
        public Optional<String> getAndTouch(String key, long ttlSeconds) {
            return getAndTouch(utf8(key, "key"), ttlSeconds);
        }

        /** As {@link #getAndTouch(String, long)}. */
        public Optional<String> getAndTouch(byte[] key, long ttlSeconds) {
            return getAndTouchBytes(key, ttlSeconds).map(NanocachedClient::decodeUtf8Strict);
        }

        /**
         * As {@link NanocachedClient#getAndTouchBytes(String, long)}, scoped to {@link
         * #namespace()}.
         */
        public Optional<byte[]> getAndTouchBytes(String key, long ttlSeconds) {
            return getAndTouchBytes(utf8(key, "key"), ttlSeconds);
        }

        /** As {@link #getAndTouchBytes(String, long)}. */
        public Optional<byte[]> getAndTouchBytes(byte[] key, long ttlSeconds) {
            return NanocachedClient.this.getAndTouchBytes(namespace, key, ttlSeconds);
        }

        public void setMany(Map<String, String> values) {
            setMany(values, 0L);
        }

        /**
         * As {@link NanocachedClient#setMany(Map, long)}, scoped to {@link #namespace()} (issue
         * #151).
         */
        public void setMany(Map<String, String> values, long ttlSeconds) {
            NanocachedClient.this.setManyString(namespace, values, ttlSeconds);
        }

        public void setManyBytes(Map<String, byte[]> values) {
            setManyBytes(values, 0L);
        }

        /**
         * As {@link NanocachedClient#setManyBytes(Map, long)}, scoped to {@link #namespace()}
         * (issue #151).
         */
        public void setManyBytes(Map<String, byte[]> values, long ttlSeconds) {
            NanocachedClient.this.setManyBytes(namespace, values, ttlSeconds);
        }

        public void setManyBytes(byte[][] keys, byte[][] values) {
            setManyBytes(keys, values, 0L);
        }

        /**
         * As {@link NanocachedClient#setManyBytes(byte[][], byte[][], long)}, scoped to {@link
         * #namespace()} (issue #160).
         */
        public void setManyBytes(byte[][] keys, byte[][] values, long ttlSeconds) {
            NanocachedClient.this.setManyBytes(namespace, keys, values, ttlSeconds);
        }

        public OptionalLong incr(String key, long delta) {
            return incr(utf8(key, "key"), delta);
        }

        /** As {@link #incr(String, long)} with a delta of 1. */
        public OptionalLong incr(String key) {
            return incr(key, 1L);
        }

        /**
         * As {@link NanocachedClient#incr(byte[], long)}, scoped to {@link #namespace()} (issue
         * #129).
         *
         * @throws NanocachedException.CompressionIncompatible if this client was built with {@code
         *     compress} enabled (issue #321)
         */
        public OptionalLong incr(byte[] key, long delta) {
            return NanocachedClient.this.incr(namespace, key, delta);
        }

        /** As {@link #incr(byte[], long)} with a delta of 1. */
        public OptionalLong incr(byte[] key) {
            return incr(key, 1L);
        }

        public OptionalLong decr(String key, long delta) {
            return decr(utf8(key, "key"), delta);
        }

        /** As {@link #decr(String, long)} with an amount of 1. */
        public OptionalLong decr(String key) {
            return decr(key, 1L);
        }

        /**
         * As {@link NanocachedClient#decr(byte[], long)}, scoped to {@link #namespace()} — the same
         * negated-delta {@code i}, never a separate wire op.
         */
        public OptionalLong decr(byte[] key, long delta) {
            if (delta == Long.MIN_VALUE) {
                throw new IllegalArgumentException(
                        "nanocached: decr delta must not be Long.MIN_VALUE (has no positive negation)");
            }
            return incr(key, -delta);
        }

        /** As {@link #decr(byte[], long)} with an amount of 1. */
        public OptionalLong decr(byte[] key) {
            return decr(key, 1L);
        }

        // Compare-and-set (issue #141): see NanocachedClient's own
        // putIfAbsent/replaceIfPresent/replace/deleteIfMatches for the
        // full doc — these simply scope every call to namespace().

        public boolean putIfAbsent(String key, String value) {
            return putIfAbsent(key, value, 0L);
        }

        public boolean putIfAbsent(String key, String value, long ttlSeconds) {
            return putIfAbsent(utf8(key, "key"), utf8(value, "value"), ttlSeconds);
        }

        public boolean putIfAbsent(byte[] key, byte[] value) {
            return putIfAbsent(key, value, 0L);
        }

        /**
         * As {@link NanocachedClient#putIfAbsent(byte[], byte[], long)}, scoped to {@link
         * #namespace()}.
         */
        public boolean putIfAbsent(byte[] key, byte[] value, long ttlSeconds) {
            return NanocachedClient.this.putIfAbsent(namespace, key, value, ttlSeconds);
        }

        public boolean replaceIfPresent(String key, String value) {
            return replaceIfPresent(key, value, 0L);
        }

        public boolean replaceIfPresent(String key, String value, long ttlSeconds) {
            return replaceIfPresent(utf8(key, "key"), utf8(value, "value"), ttlSeconds);
        }

        public boolean replaceIfPresent(byte[] key, byte[] value) {
            return replaceIfPresent(key, value, 0L);
        }

        /**
         * As {@link NanocachedClient#replaceIfPresent(byte[], byte[], long)}, scoped to {@link
         * #namespace()}.
         */
        public boolean replaceIfPresent(byte[] key, byte[] value, long ttlSeconds) {
            return NanocachedClient.this.replaceIfPresent(namespace, key, value, ttlSeconds);
        }

        public boolean replace(String key, String token, String newValue) {
            return replace(key, token, newValue, 0L);
        }

        public boolean replace(String key, String token, String newValue, long ttlSeconds) {
            return replace(utf8(key, "key"), token, utf8(newValue, "value"), ttlSeconds);
        }

        public boolean replace(byte[] key, String token, byte[] newValue) {
            return replace(key, token, newValue, 0L);
        }

        /**
         * As {@link NanocachedClient#replace(byte[], String, byte[], long)}, scoped to {@link
         * #namespace()}.
         */
        public boolean replace(byte[] key, String token, byte[] newValue, long ttlSeconds) {
            return NanocachedClient.this.replace(namespace, key, token, newValue, ttlSeconds);
        }

        public boolean deleteIfMatches(String key, String token) {
            return deleteIfMatches(utf8(key, "key"), token);
        }

        /**
         * As {@link NanocachedClient#deleteIfMatches(byte[], String)}, scoped to {@link
         * #namespace()}.
         */
        public boolean deleteIfMatches(byte[] key, String token) {
            return NanocachedClient.this.deleteIfMatches(namespace, key, token);
        }

        /**
         * Drops every entry in this namespace (CLEAR, issue #106) — see {@link
         * NanocachedClient#clearAll()} for the whole-store counterpart. An empty {@link
         * #namespace()} (this handle's own {@code namespace("")}) clears the default namespace
         * ({@code c 0}), never rejected.
         */
        public void clear() {
            NanocachedClient.this.clear(namespace);
        }
    }

    /**
     * A snapshot of counters for failures this client swallows by design (replica-leg writes, read
     * repair, and node-list refresh) — see {@link ClientStats} for exactly what each counts.
     * Nothing here ever fails an operation; this exists purely so an operator can detect
     * replication silently degrading or a node-list refresh that is stuck failing.
     */
    public ClientStats stats() {
        return new ClientStats(
                replicaWriteFailures.get(),
                readRepairFailures.get(),
                refreshFailures.get(),
                backgroundWriteBugs.get(),
                transientRetries.get());
    }

    /**
     * Inspects a background replica write's ({@code fireAndForgetReplicas}, or read-repair's
     * write-back to the primary) outcome. Both Runnables already swallow every expected failure
     * internally (the replica leg's {@code NanocachedException} catch in {@link #write}, counted
     * via {@link #replicaWriteFailures}; the read-repair leg's identical catch in {@link
     * #tryReadRepair}, counted via {@link #readRepairFailures}), so {@code error} here is only ever
     * non-null for a genuine programming bug that escaped one of those catches — it must not vanish
     * silently the way an ignored {@code CompletableFuture.whenComplete} error previously did
     * (audit finding). Counted in {@link #backgroundWriteBugs}, a stat distinct from the
     * expected-failure counters above, and logged to stderr — this class's existing way of
     * surfacing something a caller can't otherwise observe (see the forgotten-close warning in
     * {@link #connect}). Mirrors .NET's {@code NanocachedClient.cs} background-task {@code
     * ContinueWith} handling of the same case, though .NET folds it back into its single
     * expected-failure counter for lack of a logger to hand the bug to instead; this SDK has one,
     * so it gets both.
     */
    private void reportBackgroundWriteBug(Throwable error) {
        if (error == null) return;
        backgroundWriteBugs.incrementAndGet();
        System.err.println("nanocached: a background write raised an unexpected error: " + error);
    }

    /**
     * Returns the value decoded as strict UTF-8, or {@code Optional.empty()} when the key is
     * missing.
     *
     * @throws UncheckedIOException if the stored value is not valid UTF-8
     */
    public Optional<String> get(String key) {
        return get(utf8(key, "key"));
    }

    /**
     * Returns the value decoded as strict UTF-8, or {@code Optional.empty()} when the key is
     * missing.
     *
     * @throws UncheckedIOException if the stored value is not valid UTF-8
     */
    public Optional<String> get(byte[] key) {
        return getBytes(key).map(NanocachedClient::decodeUtf8Strict);
    }

    /** Returns the raw value, or {@code Optional.empty()} when the key is missing. */
    public Optional<byte[]> getBytes(String key) {
        return getBytes(utf8(key, "key"));
    }

    /**
     * Returns the raw value, or {@code Optional.empty()} when the key is missing. Transparently
     * decompresses when {@code compress} is enabled (value compression). With {@code readRepair}, a
     * clean miss probes the remaining owners before being accepted as final (read repair).
     */
    public Optional<byte[]> getBytes(byte[] key) {
        return getBytes(EMPTY_NAMESPACE, key);
    }

    /**
     * The namespaced counterpart of every {@code get}/{@code getBytes} overload above (issue #105)
     * — see {@link #namespace}. {@code namespace} empty is exactly the un-namespaced form: same
     * routing, same legacy wire frame.
     */
    Optional<byte[]> getBytes(byte[] namespace, byte[] key) {
        byte[] raw = readRawBytes(namespace, key);
        if (raw == null) return Optional.empty();
        return Optional.of(compress ? Compression.decompressValue(raw, inflateBudget) : raw);
    }

    /**
     * As {@link #get(String)}, but returning a {@link CasEntry} carrying a token ({@link
     * #contentDigest}) alongside the value — the low-level read half of compare-and-set (issue
     * #141); see {@link #putIfAbsent}/{@link #replaceIfPresent}/{@link #replace}/{@link
     * #deleteIfMatches}.
     */
    public Optional<CasEntry> getWithToken(String key) {
        return getWithToken(utf8(key, "key"));
    }

    /**
     * As {@link #getWithToken(String)}. <b>Correctness note</b>: the token is computed from the
     * exact raw wire bytes this connection received — the same bytes a compression-enabled client's
     * marker byte is part of, since the server never decompresses — never from the decompressed
     * value this method also returns, so it always matches what a subsequent {@code k}/{@code x} on
     * the same key would see server-side, compression or not.
     */
    public Optional<CasEntry> getWithToken(byte[] key) {
        return getWithToken(EMPTY_NAMESPACE, key);
    }

    /**
     * The namespaced counterpart of {@link #getWithToken(byte[])} (issue #141) — see {@link
     * #namespace}.
     */
    Optional<CasEntry> getWithToken(byte[] namespace, byte[] key) {
        byte[] raw = readRawBytes(namespace, key);
        if (raw == null) return Optional.empty();
        byte[] value = compress ? Compression.decompressValue(raw, inflateBudget) : raw;
        return Optional.of(new CasEntry(value, contentDigest(raw)));
    }

    /**
     * Shared by {@link #getBytes(byte[], byte[])} and {@link #getWithToken(byte[], byte[])}: the
     * raw wire bytes for {@code key} (including a compression-enabled client's marker byte —
     * decompressed by neither caller, which each do at the point that matches their own contract),
     * or {@code null} on a miss. Routing, {@code W} refresh-and-retry, and read repair all happen
     * here exactly once, so the two callers can't drift on any of it.
     */
    private byte[] readRawBytes(byte[] namespace, byte[] key) {
        validateKey(namespace, key);
        beforeOperation();
        long started = System.nanoTime();
        AtomicReference<String> askedFirst = new AtomicReference<>();
        AtomicBoolean afterRefresh = new AtomicBoolean();
        byte[] value = withWrongNodeRetry(() -> read(
                namespace,
                key,
                connection -> connection.get(namespace, key),
                askedFirst,
                afterRefresh.getAndSet(true)));
        if (value == null && readRepair && ring != null) {
            long recheckAfterNanos = Math.min(
                    Math.max(System.nanoTime() - started, READ_REPAIR_RECHECK_MIN_NANOS),
                    READ_REPAIR_RECHECK_MAX_NANOS);
            value = tryReadRepair(namespace, key, askedFirst.get(), recheckAfterNanos);
        }
        return value;
    }

    /**
     * read repair: probes the remaining owners of {@code key} — every owner but {@code askedFirst},
     * the node the read that missed took for the primary — in rank order, for a value
     * (audit finding, tryReadRepair used to re-probe the primary too, wasting a redundant GET on
     * the one owner already known to have missed; mirrors the Rust/Go SDKs' identical fix). The
     * first one that has it wins: its value is returned, and, unless it is the primary itself that
     * has it (a refresh during the read promoted it), that same value repairs the true
     * primary in the background (bounded and drained as described below), with TTL
     * READ_REPAIR_TTL_SECONDS (the original TTL can't be recovered from a GET, and TTL 0 would
     * permanently resurrect already-expired data). Every failure along the way (connection lost,
     * WrongNode, another miss) is swallowed; nothing here may turn an already-accepted miss into an
     * error. A failure repairing the primary specifically is counted via {@link #stats()}'s
     * readRepairFailures. The write-back is bounded by — and drained on {@link #close()} through —
     * the same {@link #backgroundReplicaWritePermits} pool as a fireAndForgetReplicas replica leg
     * (fire-and-forget replica writes): past the cap, the repair for this miss is simply skipped,
     * since read repair is opportunistic and a later miss on the same key repairs it (audit
     * finding, unbounded/undrained read-repair write-backs).
     *
     * <p>A delete goes to the primary first and to the other owners only after the primary has
     * answered, so for about one round trip the primary has lost the key while a replica still has
     * it; repairing from that replica would write the deleted value back for 60 s. So the
     * background repair first waits {@code recheckAfterNanos} (the missed primary read's elapsed
     * time, clamped to 5-50 ms), stops if the client was closed meanwhile, then reads the primary
     * again, which must still answer a clean miss, and then the replica that hit, which must return
     * the same bytes. Only then does it write. Any other outcome skips the repair without counting
     * it as a failure. A delete whose replica leg lands after that recheck can still be undone.
     */
    private byte[] tryReadRepair(byte[] namespace, byte[] key, String askedFirst, long recheckAfterNanos) {
        List<String> names = ownerNames(namespace, key);
        if (names.isEmpty()) return null;
        String primary = names.get(0);
        for (String name : names) {
            if (name.equals(askedFirst)) continue;
            byte[] value;
            try {
                value = applyReconnecting(() -> memberConnection(name), connection -> connection.get(namespace, key));
            } catch (RuntimeException ignored) {
                continue;
            }
            if (value == null) continue;

            if (!name.equals(primary) && backgroundReplicaWritePermits.tryAcquire()) {
                // The repair runs after this call has returned (executor
                // queue, or the primary's redial), so it must not close over
                // the caller's own arrays: `value` is the very byte[] the
                // caller gets back when compression is off, and namespace /
                // key may be reused at once. Always copied -- read repair is
                // asynchronous whether or not fireAndForgetReplicas is set,
                // so ownedForBackground (which keys off that option) does
                // not apply. Taken only past the permit check, so a skipped
                // repair costs nothing.
                byte[] repairNamespace = namespace.clone();
                byte[] repairKey = key.clone();
                byte[] repairValue = value.clone();
                Runnable repair = () -> {
                    if (!stillRepairable(primary, name, repairNamespace, repairKey, repairValue, recheckAfterNanos)) {
                        return;
                    }
                    try {
                        resendingOnlyIfNotSent(
                                () -> memberConnection(primary),
                                connection -> connection.casSet(
                                        repairNamespace, repairKey, repairValue, READ_REPAIR_TTL_SECONDS, CAS_ABSENT));
                    } catch (NanocachedException error) {
                        // Swallowed by design — see the doc comment; now
                        // counted via stats().readRepairFailures. Narrowed
                        // to the connection layer's own failure types, so
                        // a programming bug here (e.g. a
                        // NullPointerException) propagates instead of
                        // being treated identically to a dead primary.
                        readRepairFailures.incrementAndGet();
                        if (error instanceof NanocachedException.WrongNode) maybeRefresh(true);
                    }
                };
                try {
                    CompletableFuture.runAsync(repair, backgroundLegs).whenComplete((ignoredResult, error) -> {
                        backgroundReplicaWritePermits.release();
                        // error is non-null only for a genuine bug
                        // that escaped repair's own catch above —
                        // see reportBackgroundWriteBug (issue:
                        // audit finding, background writes
                        // silently discarding this).
                        reportBackgroundWriteBug(error);
                    });
                } catch (RejectedExecutionException rejected) {
                    // close() shut backgroundLegs down concurrently — see
                    // the matching handling in write(). The repair is
                    // opportunistic, so simply release the permit and skip
                    // it rather than run it inline; a later miss repairs
                    // the primary anyway.
                    backgroundReplicaWritePermits.release();
                }
            }
            return value;
        }
        return null;
    }

    /**
     * The recheck {@link #tryReadRepair}'s background repair runs before writing: after waiting
     * {@code recheckAfterNanos}, {@code primary} must still answer a clean miss and then {@code
     * replica} (read last, since a racing delete reaches it last) must still hold {@code value},
     * byte for byte. {@code false} skips the repair: a hit or a different value, a {@code W}, any
     * failure, an interrupted wait or a client closed during it.
     */
    private boolean stillRepairable(
            String primary, String replica, byte[] namespace, byte[] key, byte[] value, long recheckAfterNanos) {
        try {
            TimeUnit.NANOSECONDS.sleep(recheckAfterNanos);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (closed) {
            return false;
        }
        try {
            byte[] atPrimary =
                    applyReconnecting(() -> memberConnection(primary), connection -> connection.get(namespace, key));
            if (atPrimary != null) {
                return false;
            }
            byte[] atReplica =
                    applyReconnecting(() -> memberConnection(replica), connection -> connection.get(namespace, key));
            return Arrays.equals(atReplica, value);
        } catch (NanocachedException skipped) {
            return false;
        }
    }

    private static String decodeUtf8Strict(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException malformed) {
            throw new UncheckedIOException(malformed);
        }
    }

    // ── Batched get/set (issue #151) ─────────────────────────────────
    // m/o — see docs/protocol.html#multi. Every requested key's owner is
    // still resolved via HashRing/ownerNames, exactly like a single
    // getBytes/set: getManyBytes groups keys by primary owner and issues
    // one `m` sub-frame per owner (batch chunking splits an
    // over-MAX_BATCH_KEYS group further); setManyBytes groups by every
    // owner across every rank, since one batch's keys can place the same
    // node as primary for one key and a replica for another. A batch
    // never fails as a whole (docs/protocol.html#multi): getManyBytes
    // returns every key that resolved, throwing
    // NanocachedException.PartialWrongNode (carrying that partial map)
    // only if some keys are still wrong-node after one bounded
    // refresh-and-retry — the same policy getBytes' own withWrongNodeRetry
    // applies, generalized to a per-key roster instead of an
    // all-or-nothing retry. setManyBytes has nothing to return on
    // success, so it just throws a plain NanocachedException.WrongNode on
    // the same condition.

    /**
     * As {@link #getManyBytes(List)}, decoding every hit as strict UTF-8. A partial failure ({@link
     * NanocachedException.PartialWrongNodeStrings}, {@link
     * NanocachedException.PartialConnectionLostStrings}) carries the values already resolved,
     * leaving out any that is not valid UTF-8 ({@link #getManyBytes(List)} has its exact bytes).
     *
     * @throws UncheckedIOException if a stored value is not valid UTF-8
     */
    public Map<String, String> getMany(List<String> keys) {
        return getManyDecoded(EMPTY_NAMESPACE, keys);
    }

    /**
     * Shared by {@link #getMany(List)} and {@link Namespace#getMany}: decodes {@link
     * #getManyBytes(byte[], byte[][])}'s raw result, or — on a partial failure — decodes the {@link
     * NanocachedException.PartialWrongNode}'s own partial map and rethrows the UTF-8-decoded
     * counterpart ({@link NanocachedException.PartialWrongNodeStrings}) instead.
     */
    private Map<String, String> getManyDecoded(byte[] namespace, List<String> keys) {
        try {
            return decodeMany(getManyBytes(namespace, keys));
        } catch (NanocachedException.PartialWrongNode partial) {
            throw new NanocachedException.PartialWrongNodeStrings(decodePartial(partial.partialValues));
        } catch (NanocachedException.PartialConnectionLost partial) {
            throw new NanocachedException.PartialConnectionLostStrings(
                    partial.getMessage(), partial.getCause(), decodePartial(partial.partialValues));
        }
    }

    /**
     * Decodes the values a partial-result exception carries. As strict as {@link #decodeMany}, but
     * a stored value need not be valid UTF-8 (nothing on the write side enforces it), and the
     * {@link UncheckedIOException} the strict decode throws would replace the wrong-node or
     * connection-loss exception the caller needs, with every other resolved value. So a value that
     * is not valid UTF-8 is left out of the map rather than decoded lossily (a cache must not
     * return a value it did not store); {@link #getManyBytes(List)} still has its exact bytes.
     */
    private static Map<String, String> decodePartial(Map<String, byte[]> raw) {
        Map<String, String> values = new LinkedHashMap<>(raw.size());
        for (Map.Entry<String, byte[]> entry : raw.entrySet()) {
            try {
                values.put(entry.getKey(), decodeUtf8Strict(entry.getValue()));
            } catch (UncheckedIOException notUtf8) {
                continue;
            }
        }
        return values;
    }

    private static Map<String, String> decodeMany(Map<String, byte[]> raw) {
        Map<String, String> values = new LinkedHashMap<>(raw.size());
        for (Map.Entry<String, byte[]> entry : raw.entrySet()) {
            values.put(entry.getKey(), decodeUtf8Strict(entry.getValue()));
        }
        return values;
    }

    /**
     * Returns every requested key's raw value in one round trip per owner (batched get,
     * docs/protocol.html#multi) — a missing key is simply absent from the returned map, never an
     * error, the same "a miss is not an error" contract {@link #getBytes(byte[])} itself has.
     * {@code keys} must be non-empty.
     *
     * <p>A batch never fails as a whole, and it survives an unreachable owner the way a single
     * {@link #getBytes(byte[])} does: a key whose owner cannot be reached at the connection level
     * (a dead node, a certificate this client cannot verify) is read from its next owner in rank
     * order (see {@link #multiGetPass}), so with replication the batch still resolves. If some keys
     * are still wrong-node after one bounded refresh-and-retry, throws {@link
     * NanocachedException.PartialWrongNode} whose {@code partialValues} holds every key that DID
     * resolve, rather than discarding a mostly-successful batch over a handful of stale placements.
     * If some keys' every owner was unreachable, throws {@link
     * NanocachedException.PartialConnectionLost} (its {@code partialValues} the keys that did
     * resolve, its cause the last connection failure), or the bare connection failure when nothing
     * resolved — a connection loss is never reported as a wrong-node answer. In single-node/proxy
     * mode a {@code W} propagates immediately, exactly as {@link #getBytes(byte[])}'s own
     * single-mode behavior does — there is no ring to refresh against.
     *
     * <p>Larger batches are transparently split into more than one {@code m} sub-frame per owner
     * (batch chunking, see {@link #MAX_BATCH_KEYS}) — callers never need to think about this.
     */
    public Map<String, byte[]> getManyBytes(List<String> keys) {
        return getManyBytes(EMPTY_NAMESPACE, keys);
    }

    /**
     * The namespaced counterpart of {@link #getManyBytes(List)} (issue #151) — see {@link
     * #namespace}.
     */
    Map<String, byte[]> getManyBytes(byte[] namespace, List<String> keys) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("nanocached: getMany/getManyBytes requires at least one key");
        }
        byte[][] keyBytes = new byte[keys.size()][];
        for (int i = 0; i < keys.size(); i++) {
            keyBytes[i] = utf8(keys.get(i), "key");
        }
        try {
            return spliceMany(keys, getManyBytes(namespace, keyBytes));
        } catch (NanocachedException.PartialWrongNodeRaw partial) {
            throw new NanocachedException.PartialWrongNode(spliceMany(keys, partial.partialValues));
        } catch (NanocachedException.PartialConnectionLostRaw partial) {
            throw new NanocachedException.PartialConnectionLost(
                    partial.getMessage(), partial.getCause(), spliceMany(keys, partial.partialValues));
        }
    }

    /**
     * Re-keys a positional {@link #getManyBytes(byte[], byte[][])} result by its original {@code
     * String} keys, dropping misses ({@code null} slots) so "a miss is simply absent" holds for the
     * map-shaped API.
     */
    private static Map<String, byte[]> spliceMany(List<String> keys, byte[][] positional) {
        Map<String, byte[]> values = new LinkedHashMap<>(keys.size());
        for (int i = 0; i < positional.length; i++) {
            if (positional[i] != null) values.put(keys.get(i), positional[i]);
        }
        return values;
    }

    /**
     * The {@code byte[]}-keyed counterpart of {@link #getManyBytes(List)} (issue #160), for callers
     * whose keys are not UTF-8 text — the bulk analogue of {@link #getBytes(byte[])}. The result is
     * positional: {@code result[i]} is {@code keys[i]}'s raw value, or {@code null} for a miss (a
     * {@code byte[]} cannot key a {@code Map} by content, so a {@code Map<byte[], byte[]>} would be
     * useless). {@code keys} must be non-empty.
     *
     * <p>Same batch semantics as the {@code String}-keyed form — chunking, one bounded
     * refresh-and-retry, single-mode {@code W} propagation — except the partial-failure exception
     * is the positional {@link NanocachedException.PartialWrongNodeRaw}, whose {@code
     * partialValues} is this same positional array and whose {@code unresolvedIndices} names the
     * keys that are still wrong-node (a {@code null} slot alone can't tell a miss from an
     * unresolved key).
     */
    public byte[][] getManyBytes(byte[][] keys) {
        return getManyBytes(EMPTY_NAMESPACE, keys);
    }

    /**
     * The namespaced, positional core every {@code getMany} variant is built on — see {@link
     * #getManyBytes(byte[][])}.
     *
     * <p>A key that appears more than once is fetched once: the distinct keys go to the owners, and
     * every position of a repeated key gets the same result (the same {@code byte[]} instance — a
     * caller that mutates one slot's array in place sees it in the other). Without this, a list of
     * many copies of one key sent one {@code m} frame per 400 copies and retained every frame's
     * reply until the call returned, so about 60 KB of request could hold hundreds of MB of replies
     * (a 1 MB value repeated 20,000 times).
     */
    byte[][] getManyBytes(byte[] namespace, byte[][] keys) {
        if (keys.length == 0) {
            throw new IllegalArgumentException("nanocached: getMany/getManyBytes requires at least one key");
        }
        Map<java.nio.ByteBuffer, Integer> firstPosition = new LinkedHashMap<>(keys.length);
        int[] distinctOf = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            Integer position = firstPosition.putIfAbsent(java.nio.ByteBuffer.wrap(keys[i]), firstPosition.size());
            distinctOf[i] = position == null ? firstPosition.size() - 1 : position;
        }
        if (firstPosition.size() == keys.length) {
            return getManyDistinct(namespace, keys);
        }

        byte[][] distinct = new byte[firstPosition.size()][];
        for (int i = 0; i < keys.length; i++) {
            distinct[distinctOf[i]] = keys[i];
        }
        try {
            return expandPositions(getManyDistinct(namespace, distinct), distinctOf);
        } catch (NanocachedException.PartialWrongNodeRaw partial) {
            throw new NanocachedException.PartialWrongNodeRaw(
                    expandPositions(partial.partialValues, distinctOf),
                    expandIndices(partial.unresolvedIndices, distinctOf));
        } catch (NanocachedException.PartialConnectionLostRaw partial) {
            throw new NanocachedException.PartialConnectionLostRaw(
                    partial.getMessage(),
                    partial.getCause(),
                    expandPositions(partial.partialValues, distinctOf),
                    expandIndices(partial.unresolvedIndices, distinctOf));
        }
    }

    /**
     * Maps a result over the distinct keys back onto the caller's positions: {@code result[i] =
     * distinctValues[distinctOf[i]]}.
     */
    private static byte[][] expandPositions(byte[][] distinctValues, int[] distinctOf) {
        byte[][] values = new byte[distinctOf.length][];
        for (int i = 0; i < distinctOf.length; i++) {
            values[i] = distinctValues[distinctOf[i]];
        }
        return values;
    }

    /**
     * As {@link #expandPositions}, for a partial-failure exception's {@code unresolvedIndices}:
     * every caller position of an unresolved distinct key is unresolved.
     */
    private static List<Integer> expandIndices(int[] distinctUnresolved, int[] distinctOf) {
        boolean[] unresolved = new boolean[distinctOf.length];
        for (int d : distinctUnresolved) unresolved[d] = true;
        List<Integer> positions = new ArrayList<>();
        for (int i = 0; i < distinctOf.length; i++) {
            if (unresolved[distinctOf[i]]) positions.add(i);
        }
        return positions;
    }

    /** {@link #getManyBytes(byte[], byte[][])} over keys already known to be distinct. */
    private byte[][] getManyDistinct(byte[] namespace, byte[][] keys) {
        for (byte[] key : keys) {
            validateKey(namespace, key);
        }
        beforeOperation();

        byte[][] values = new byte[keys.length][];
        NavigableMap<Integer, NanocachedException.DecompressionFailed> undecodable = new ConcurrentSkipListMap<>();
        // Cumulative decompressed bytes across this whole response — see
        // decompressForBatch. A shared one-element holder so the bound
        // spans both cluster passes, not one pass.
        long[] budget = {0};

        boolean single;
        synchronized (stateLock) {
            single = ring == null;
        }

        if (single) {
            List<Connection.MultiEntry> entries;
            try {
                entries = multiGetChunked(this::singleConnection, namespace, keys);
            } catch (ChunkedFailure partial) {
                if (partial.nothingAnswered()) throw partial.cause;
                throw partialConnectionLostRaw(partial, values, budget);
            }
            boolean refused = entries.stream().anyMatch(Connection.MultiEntry::wrongNode);
            List<Integer> unresolved = new ArrayList<>();
            for (int i = 0; i < entries.size(); i++) {
                Connection.MultiEntry entry = entries.get(i);
                if (entry.wrongNode()) {
                    unresolved.add(i);
                } else if (entry.ok()) {
                    decompressInto(values, i, entry.value(), budget, undecodable);
                    if (!refused && !undecodable.isEmpty()) {
                        throw undecodable.firstEntry().getValue();
                    }
                }
            }
            if (refused) {
                unresolved.addAll(undecodable.keySet());
                throw new NanocachedException.PartialWrongNodeRaw(values, unresolved);
            }
            return values;
        }

        MultiGetPassOutcome outcome = multiGetPass(namespace, keys, values, null, false, budget, undecodable);
        NanocachedException lastError = outcome.lastError;
        if (!outcome.wrongNode.isEmpty() || !outcome.unreachable.isEmpty()) {
            // One bounded refresh-and-retry, as before, over everything
            // still unresolved: a `W` is stale routing the refresh fixes;
            // a key whose every owner was unreachable gets one more walk
            // of its (possibly re-ranked) owners, which is what the old
            // same-primary retry amounted to for it.
            maybeRefresh(true);
            List<Integer> pending = new ArrayList<>(outcome.wrongNode);
            pending.addAll(outcome.unreachable);
            outcome = multiGetPass(namespace, keys, values, pending, true, budget, undecodable);
            if (outcome.lastError != null) lastError = outcome.lastError;
        }
        if (!outcome.wrongNode.isEmpty()) {
            List<Integer> unresolved = new ArrayList<>(outcome.wrongNode);
            unresolved.addAll(outcome.unreachable);
            unresolved.addAll(undecodable.keySet());
            throw new NanocachedException.PartialWrongNodeRaw(values, unresolved);
        }
        if (!outcome.unreachable.isEmpty()) {
            // Nothing answered `W` for these keys: every owner of each was
            // unreachable, on both passes. That is a connection loss,
            // reported the way the single-mode branch reports a mid-batch
            // one — with whatever did resolve attached — or as the bare
            // connection failure when nothing resolved, exactly as read()
            // throws for a single key.
            if (lastError == null) {
                lastError = new NanocachedException("nanocached: no owner is reachable for these keys");
            }
            boolean anyResolved = false;
            for (byte[] value : values) {
                if (value != null) {
                    anyResolved = true;
                    break;
                }
            }
            if (!anyResolved && undecodable.isEmpty()) throw lastError;
            List<Integer> unresolved = new ArrayList<>(outcome.unreachable);
            unresolved.addAll(undecodable.keySet());
            throw new NanocachedException.PartialConnectionLostRaw(
                    lastError.getMessage(), lastError, values, unresolved);
        }
        if (!undecodable.isEmpty()) throw undecodable.firstEntry().getValue();
        return values;
    }

    /**
     * Builds {@link NanocachedException.PartialConnectionLostRaw} from a {@link
     * ChunkedFailure} escaping single-mode {@link #multiGetChunked} (issue #411): splices
     * every already-resolved entry from the chunk(s) before the failure into {@code values} exactly
     * like the success path does, and collects every position that did NOT resolve — a per-key
     * {@code W} within an already-completed chunk, or any position from the failing chunk onward —
     * into {@code unresolvedIndices}.
     */
    private NanocachedException.PartialConnectionLostRaw partialConnectionLostRaw(
            ChunkedFailure failure, byte[][] values, long[] budget) {
        List<Integer> unresolved = new ArrayList<>();
        Map<Integer, NanocachedException.DecompressionFailed> undecodable = new HashMap<>();
        List<Connection.MultiEntry> entries = failure.partialEntries;
        for (int i = 0; i < entries.size(); i++) {
            Connection.MultiEntry entry = entries.get(i);
            if (entry == null || entry.wrongNode()) {
                unresolved.add(i);
            } else if (entry.ok()) {
                decompressInto(values, i, entry.value(), budget, undecodable);
            }
        }
        unresolved.addAll(undecodable.keySet());
        return new NanocachedException.PartialConnectionLostRaw(
                failure.cause.getMessage(), failure.cause, values, unresolved);
    }

    /**
     * {@code compress}'s decompression step (see {@link #getBytes(byte[], byte[])}), generalized so
     * {@link #getManyBytes(byte[], byte[][])}'s per-entry splicing can share it: a no-op when
     * {@code compress} is off.
     */
    private byte[] maybeDecompress(byte[] value) {
        return compress ? Compression.decompressValue(value, inflateBudget) : value;
    }

    /**
     * Decompresses one hit value for a {@code getMany} batch and charges its decompressed size
     * against the response's cumulative budget (issue #386). {@link Compression#decompressValue}
     * already caps a single value; this bounds the whole response so a batch of highly compressible
     * values can't amplify that per-value cap into gigabytes of allocation. Synchronized on the
     * budget holder because {@link #runMultiGetLeg} runs one leg per owner concurrently on {@link
     * #replicaWriters}: once the budget is crossed, remaining entries (in this and other legs) fail
     * before decompressing rather than each allocating another value first — peak allocation is
     * therefore the budget plus one value per concurrent leg.
     *
     * <p>The budget only applies when {@code compress} is actually enabled (issue #410b) — with it
     * off, {@link #maybeDecompress} is a no-op and the per-response read size already bounds this
     * path on its own, so charging it here would just be an undocumented total-batch cap on
     * uncompressed batches. And the current entry is charged before the cap is checked (issue
     * #410a) so the entry that actually crosses it is caught — and excluded — rather than slipping
     * through, which matters most when it is the last hit in the response.
     */
    private byte[] decompressForBatch(byte[] raw, long[] budget) {
        synchronized (budget) {
            requireWithinBatchBudget(budget);
            byte[] value;
            try {
                value = maybeDecompress(raw);
            } catch (NanocachedException.DecompressionFailed failure) {
                budget[0] += failure.inflatedBytes;
                throw failure;
            }
            if (compress) {
                budget[0] += value.length;
                requireWithinBatchBudget(budget);
            }
            return value;
        }
    }

    private static final class TouchedDecompressionBudget {
        long inflated;
        long returned;
    }

    private byte[] decompressTouchedOrLeaveOut(byte[] raw, TouchedDecompressionBudget budget) {
        if (!compress) return raw;
        if (budget.inflated >= Compression.maxGetManyAndTouchInflatedBytes) return null;
        byte[] value;
        try {
            value = Compression.decompressValue(raw, inflateBudget);
        } catch (NanocachedException.DecompressionFailed leftOut) {
            budget.inflated += leftOut.inflatedBytes;
            return null;
        }
        budget.inflated += value.length;
        if (budget.returned + value.length > Compression.maxMultiGetDecompressedBytes) return null;
        budget.returned += value.length;
        return value;
    }

    private static void requireWithinBatchBudget(long[] budget) {
        if (isSpent(budget)) {
            throw new NanocachedException.DecompressionFailed(
                    "nanocached: cumulative decompressed size of this getMany response "
                            + "exceeds the maximum — possible decompression bomb across the batch");
        }
    }

    private static boolean isSpent(long[] budget) {
        return budget[0] > Compression.maxMultiGetDecompressedBytes;
    }

    private void decompressInto(
            byte[][] values,
            int position,
            byte[] raw,
            long[] budget,
            Map<Integer, NanocachedException.DecompressionFailed> undecodable) {
        try {
            values[position] = decompressForBatch(raw, budget);
        } catch (NanocachedException.DecompressionFailed failure) {
            synchronized (budget) {
                if (isSpent(budget)) throw failure;
            }
            undecodable.put(position, failure);
        }
    }

    private static final class ChunkedFailure extends Exception {
        final List<Connection.MultiEntry> partialEntries;
        final NanocachedException cause;

        /**
         * Issue #901: how many leading keys of the call the failed request may have reached the
         * node with — {@code 0} unless it was an expiring ({@code ttl == 0}) touch whose frame may
         * have been applied, in which case the unresolved keys below this index must not be resent.
         */
        final int sentEnd;

        ChunkedFailure(List<Connection.MultiEntry> partialEntries, NanocachedException cause, int sentEnd) {
            super(cause);
            this.partialEntries = partialEntries;
            this.cause = cause;
            this.sentEnd = sentEnd;
        }

        boolean nothingAnswered() {
            return partialEntries.stream().allMatch(Objects::isNull);
        }
    }

    /**
     * Issues one or more {@code m} sub-frames against whatever {@code connectionFor} resolves to —
     * already grouped to one owner (or the single/proxy target) by the caller — splitting into
     * sub-frames bounded by both {@link #MAX_BATCH_KEYS} keys (so no reply header risks exceeding
     * {@link Connection#MAX_HEADER_LINE_LENGTH}) and {@link #MAX_REQUEST_BYTES} of cumulative wire
     * size (issue #222), so a batch of individually valid keys can't sum past the server's
     * MAX_REQUEST_SIZE frame cap. A single key always fits one sub-frame by itself — {@link
     * #validateKey} already rejected anything that wouldn't.
     */
    private List<Connection.MultiEntry> multiGetChunked(
            java.util.function.Supplier<Connection> connectionFor, byte[] namespace, byte[][] keys)
            throws ChunkedFailure {
        List<Connection.MultiEntry> entries = new ArrayList<>(Collections.nCopies(keys.length, null));
        int start = 0;
        while (start < keys.length) {
            int end = multiGetChunkEnd(namespace.length, keys, start);
            byte[][] chunk = Arrays.copyOfRange(keys, start, end);
            List<Connection.MultiEntry> chunkEntries;
            try {
                chunkEntries = applyReconnecting(connectionFor, connection -> connection.multiGet(namespace, chunk));
            } catch (NanocachedException failure) {
                throw new ChunkedFailure(entries, failure, 0);
            }
            for (int i = start; i < end; i++) {
                entries.set(i, chunkEntries.get(i - start));
            }
            start = end;
        }
        return entries;
    }

    /**
     * {@code multiGetChunked}'s byte-budgeted chunk boundary: grows {@code end} past {@code start}
     * while the next key both keeps the chunk under {@link #MAX_BATCH_KEYS} keys and keeps the
     * {@code m} frame {@code Connection.buildMultiGetFrame} would build for {@code
     * keys[start..end)} — namespace once, plus each key's body bytes and its {@code " <key-len>"}
     * header field ({@link #multiGetEntryWireBytes}) — under {@link #MAX_REQUEST_BYTES}. Always
     * advances by at least one key: a single key's own contribution can never overflow the budget
     * on its own (see {@link #validateKey}).
     */
    private static int multiGetChunkEnd(int namespaceLength, byte[][] keys, int start) {
        return multiGetChunkEnd(namespaceLength, keys, start, MAX_BATCH_KEYS);
    }

    /**
     * The node rejects an {@code o}/{@code y} frame whose namespace length times key count exceeds
     * 64 MiB (and closes the connection), so a chunk of those holds at most this many keys: {@code
     * min(400, floor(64 MiB / namespace length))}. A namespace is at most 1 MiB, so this is never
     * below 64.
     */
    static int maxKeysPerNamespaceChunk(int namespaceLength) {
        if (namespaceLength <= 0) return MAX_BATCH_KEYS;
        return (int) Math.min(MAX_BATCH_KEYS, (64L * 1024 * 1024) / namespaceLength);
    }

    private static int multiGetChunkEnd(int namespaceLength, byte[][] keys, int start, int maxKeys) {
        int end = start + 1;
        long frameBytes = namespaceLength + multiGetEntryWireBytes(keys[start]);
        while (end < keys.length && end - start < maxKeys) {
            long next = frameBytes + multiGetEntryWireBytes(keys[end]);
            if (next > MAX_REQUEST_BYTES) break;
            frameBytes = next;
            end++;
        }
        return end;
    }

    /**
     * One key's contribution to an {@code m} frame's wire size: its body bytes plus the {@code "
     * <key-len>"} header field {@code Connection.buildMultiGetFrame} writes for it (a leading space
     * plus that length's decimal digit count — see {@link #decimalDigits}).
     */
    private static long multiGetEntryWireBytes(byte[] key) {
        return key.length + 1L + decimalDigits(key.length);
    }

    /**
     * How many decimal digits {@code length}'s text form costs on the wire — shared by {@link
     * #multiGetEntryWireBytes} and {@link #multiSetEntryWireBytes} to size each entry's {@code "
     * <n>"} header field(s) honestly rather than guessing a fixed width.
     */
    private static int decimalDigits(int length) {
        return Integer.toString(length).length();
    }

    /**
     * What one {@link #multiGetPass} left unresolved: the indices whose owner answered a per-key
     * {@code W}, the indices whose every owner was unreachable, and the last connection-level
     * failure seen ({@code null} when there was none).
     */
    private static final class MultiGetPassOutcome {
        final List<Integer> wrongNode;
        final List<Integer> unreachable;
        final NanocachedException lastError;

        MultiGetPassOutcome(List<Integer> wrongNode, List<Integer> unreachable, NanocachedException lastError) {
            this.wrongNode = wrongNode;
            this.unreachable = unreachable;
            this.lastError = lastError;
        }
    }

    /**
     * One pass of {@link #getManyBytes(byte[], byte[][])}'s cluster routing, with the same owner
     * fallback a single {@code get} has ({@link #read}). The given indices (every key, when {@code
     * retryIndices} is {@code null} — the initial pass — or just the keys a previous pass left
     * unresolved) are grouped by their current owner and one (possibly chunked) {@code m} exchange
     * is dispatched per owner concurrently; hits are spliced into {@code values}. A key whose owner
     * answered a per-key {@code W} is done for this pass: that is stale routing, and the caller's
     * refresh is the answer, exactly as {@link #read} rethrows a {@code WrongNode} rather than
     * trying the next owner. In the pass after the refresh ({@code afterRefresh}) it moves on to
     * its next owner instead, as in {@link #read}, and ends the pass on a {@code W} only once no
     * owner answered. A key whose owner group failed at the connection level — a dead or
     * unreachable node, a certificate this client cannot verify, a possibly idle-closed connection;
     * indistinguishable, the stance {@link #read} takes — is sent to its <em>next</em> owner in
     * rank order, the same walk {@link #read} does for one key, until an owner answers or the key
     * has run out of owners. On a chunked group only the keys from the failing chunk onward move on
     * (issue #411; the hits earlier chunks returned are kept). Keys with no owners at all (an empty
     * ring view) count as {@code W}: a refresh may populate it. Called once for the initial pass
     * and once more, if needed, after a single forced refresh.
     */
    private MultiGetPassOutcome multiGetPass(
            byte[] namespace,
            byte[][] keyBytes,
            byte[][] values,
            List<Integer> retryIndices,
            boolean afterRefresh,
            long[] budget,
            Map<Integer, NanocachedException.DecompressionFailed> undecodable) {
        List<Integer> pending;
        if (retryIndices == null) {
            pending = new ArrayList<>(keyBytes.length);
            for (int i = 0; i < keyBytes.length; i++) pending.add(i);
        } else {
            pending = new ArrayList<>(retryIndices);
        }
        Map<Integer, Set<String>> asked = new java.util.HashMap<>();
        for (int idx : pending) asked.put(idx, new java.util.HashSet<>());

        // Thread-safe: runMultiGetLeg mutates these directly from whichever
        // replicaWriters thread runs its leg, one leg per owner running
        // concurrently — mirrors multiSetPass's own retry list. `asked` is
        // only touched here, after every leg has been drained.
        List<Integer> refused = Collections.synchronizedList(new ArrayList<>());
        List<Integer> moved = Collections.synchronizedList(new ArrayList<>());
        java.util.concurrent.atomic.AtomicReference<NanocachedException> lastError =
                new java.util.concurrent.atomic.AtomicReference<>();
        List<Integer> unreachable = new ArrayList<>();
        List<Integer> wrongNode = new ArrayList<>();
        Set<Integer> everRefused = new HashSet<>();

        while (!pending.isEmpty()) {
            Map<String, List<Integer>> groups = new LinkedHashMap<>();
            for (int idx : pending) {
                List<String> owners = ownerNames(namespace, keyBytes[idx]);
                Optional<String> next = owners.stream()
                        .filter(owner -> !asked.get(idx).contains(owner))
                        .findFirst();
                if (owners.isEmpty() || (next.isEmpty() && everRefused.contains(idx))) {
                    wrongNode.add(idx);
                } else if (next.isEmpty()) {
                    unreachable.add(idx);
                } else {
                    asked.get(idx).add(next.get());
                    groups.computeIfAbsent(next.get(), name -> new ArrayList<>())
                            .add(idx);
                }
            }
            pending = new ArrayList<>();
            moved.clear();
            refused.clear();

            List<CompletableFuture<Void>> legs = new ArrayList<>(groups.size());
            for (Map.Entry<String, List<Integer>> group : groups.entrySet()) {
                String owner = group.getKey();
                List<Integer> groupIndices = group.getValue();
                Runnable leg = () -> runMultiGetLeg(
                        namespace,
                        owner,
                        groupIndices,
                        keyBytes,
                        values,
                        refused,
                        moved,
                        lastError,
                        budget,
                        undecodable);
                // issue #277: routed through submitReplicaWrite (rather
                // than a raw CompletableFuture.supplyAsync onto
                // replicaWriters, as this used to be) so a leg racing
                // close() past replicaWriters.shutdown() runs inline
                // instead of leaking a raw RejectedExecutionException out
                // of this public API — same fallback every other
                // replicaWriters call site already relies on.
                legs.add(submitReplicaWrite(leg));
            }
            // Always drain every leg, even after one has already failed: a
            // leg that fails fast (e.g. a decompression error escaping
            // runMultiGetLeg) must not leave later legs un-joined, hiding
            // a second, independent bug — the same stance write()'s
            // replica legs and multiSetPass's owner legs already take; see
            // drainLegsKeepingFirstBug's own doc comment for issue #233.
            RuntimeException legBug = drainLegsKeepingFirstBug(legs);
            if (legBug != null) throw legBug;

            pending.addAll(moved);
            if (lastError.get() instanceof NanocachedException.AlreadyClosed) moved.forEach(everRefused::remove);
            if (afterRefresh) {
                everRefused.addAll(refused);
                pending.addAll(refused);
            } else {
                wrongNode.addAll(refused);
            }
        }
        return new MultiGetPassOutcome(wrongNode, unreachable, lastError.get());
    }

    /**
     * One owner group's {@code m} exchange, run on {@link #replicaWriters} by {@link #multiGetPass}
     * (via {@link #submitReplicaWrite}): a hit is spliced into {@code values} (one that
     * cannot be decompressed goes to {@code undecodable}, never into the retry pass, since that's a
     * client-side {@code compress} mismatch, not a routing outcome); a per-key {@code W}
     * is added to {@code refused}; a connection-level failure (indistinguishable from a
     * possibly-idle-closed connection, same stance {@link #applyReconnecting}'s own callers take
     * elsewhere) adds whatever the group's chunk(s) never resolved to {@code moved} so {@link
     * #multiGetPass} can send those keys to their next owner — the whole group when its first chunk
     * failed, only the tail from the failing chunk onward when an earlier chunk had already
     * succeeded (issue #411: a {@link ChunkedFailure}'s already-resolved entries are
     * kept, not re-fetched) — and records the failure in {@code lastError}. {@code refused} and
     * {@code moved} must already be thread-safe lists — this runs concurrently with every other
     * owner's leg, mirroring {@link #runMultiSetLeg}.
     *
     * <p>The {@link NanocachedException.DecompressionFailed} of a spent {@code budget} is
     * deliberately left uncaught here rather than folded into the connection-failure guard — it
     * needs to escape this leg, not be swallowed — but that means it can reach {@link
     * #drainLegsKeepingFirstBug} on a leg other than the first to fail, since every owner's leg
     * runs concurrently and any of them can trip the shared {@code budget} check at the same time
     * (issue #413); {@code drainLegsKeepingFirstBug} knows to classify that one specially rather
     * than as a background write bug.
     */
    private void runMultiGetLeg(
            byte[] namespace,
            String owner,
            List<Integer> groupIndices,
            byte[][] keyBytes,
            byte[][] values,
            List<Integer> refused,
            List<Integer> moved,
            java.util.concurrent.atomic.AtomicReference<NanocachedException> lastError,
            long[] budget,
            Map<Integer, NanocachedException.DecompressionFailed> undecodable) {
        byte[][] groupKeys = new byte[groupIndices.size()][];
        for (int i = 0; i < groupIndices.size(); i++) {
            groupKeys[i] = keyBytes[groupIndices.get(i)];
        }

        List<Connection.MultiEntry> entries;
        try {
            entries = multiGetChunked(() -> memberConnection(owner), namespace, groupKeys);
        } catch (ChunkedFailure partial) {
            entries = partial.partialEntries;
            lastError.updateAndGet(last -> last instanceof NanocachedException.AlreadyClosed ? last : partial.cause);
        }

        for (int i = 0; i < entries.size(); i++) {
            int idx = groupIndices.get(i);
            Connection.MultiEntry entry = entries.get(i);
            if (entry == null) {
                moved.add(idx);
            } else if (entry.wrongNode()) {
                refused.add(idx);
            } else if (entry.ok()) {
                decompressInto(values, idx, entry.value(), budget, undecodable);
            }
        }
    }

    public void set(String key, String value) {
        set(key, value, 0L);
    }

    public void set(String key, String value, long ttlSeconds) {
        set(utf8(key, "key"), utf8(value, "value"), ttlSeconds);
    }

    public void set(byte[] key, byte[] value) {
        set(key, value, 0L);
    }

    /**
     * {@code ttlSeconds == 0} means no expiry. Transparently compresses values at or above {@code
     * compressionThreshold} when {@code compress} is enabled (value compression).
     */
    public void set(byte[] key, byte[] value, long ttlSeconds) {
        set(EMPTY_NAMESPACE, key, value, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #set(byte[], byte[], long)} (issue #105) — see {@link
     * #namespace}.
     */
    void set(byte[] namespace, byte[] key, byte[] value, long ttlSeconds) {
        if (ttlSeconds < 0) {
            throw new IllegalArgumentException("nanocached: ttlSeconds must be non-negative, got " + ttlSeconds);
        }
        validateKeyAndValue(namespace, key, value);
        beforeOperation();
        byte[] outgoing = compress ? Compression.compressValue(value, compressionThreshold) : value;
        Long wireTtlSeconds = ttlSeconds == 0 ? null : ttlSeconds;
        tracked(beginWrite(namespace, key), call -> {
            withWrongNodeRetry(() -> {
                write(
                        call,
                        namespace,
                        key,
                        (connection, admit) -> {
                            connection.set(namespace, key, outgoing, wireTtlSeconds, admit);
                            return null;
                        },
                        () -> {
                            // issue #326: when compress is off, `outgoing` above is the
                            // caller's own `value` array, not a copy — Compression#compressValue
                            // always allocates fresh (see its prefixed() helper), so this copy
                            // is only needed on that branch. A fireAndForgetReplicas leg can
                            // still be running after set() has already returned to the caller;
                            // without this, a caller that reuses/mutates `value` in place right
                            // after the call returns could silently change what a background
                            // replica leg ends up storing. write() only ever calls this
                            // supplier for a leg that is actually going into the background —
                            // every synchronous/joined leg (including the primary) keeps using
                            // the uncopied `outgoing` above, since it always finishes before
                            // this method returns and so can never observe a later mutation.
                            byte[] backgroundSafe = compress ? outgoing : Arrays.copyOf(outgoing, outgoing.length);
                            // Issue #1199: the same holds for the key and the namespace —
                            // the leg frames them only once it runs, so a caller that
                            // reuses those buffers must not change where the replica
                            // stores the value.
                            byte[] backgroundKey = key.clone();
                            byte[] backgroundNamespace = namespace.clone();
                            return (connection, admit) -> {
                                connection.set(
                                        backgroundNamespace, backgroundKey, backgroundSafe, wireTtlSeconds, admit);
                                return null;
                            };
                        });
                return null;
            });
            return null;
        });
    }

    public boolean delete(String key) {
        return delete(utf8(key, "key"));
    }

    /**
     * Returns whether the key existed before this call. In a cluster the other owners are sent the
     * delete only after the primary has answered, so a primary that has to be rerouted never finds
     * its replicas have already deleted the key.
     */
    public boolean delete(byte[] key) {
        return delete(EMPTY_NAMESPACE, key);
    }

    // ── Touch (issue #825) ───────────────────────────────────────────

    /**
     * Passed as {@code ttlSeconds} to {@link #touch}/{@link #getAndTouch}, removes the entry's TTL
     * so it never expires. A named constant rather than a bare {@code -1} because the parameter has
     * no default and {@code 0} is a real value there (expire the entry at once) — the opposite of
     * {@link #set(byte[], byte[], long)}, where 0 means no expiry.
     */
    public static final long REMOVE_TTL = -1L;

    /**
     * Replaces the TTL of an existing entry in place, without rewriting its value (issue #825), and
     * returns whether the key existed: {@code false} for a missing or expired key, which a touch
     * never creates. {@code ttlSeconds} is counted from the moment the node receives the request —
     * {@link #REMOVE_TTL} removes the TTL, {@code 0} expires the entry at once, and any other
     * negative value is rejected before any I/O with {@link IllegalArgumentException}.
     *
     * <p>Unlike INCR and the compare-and-set family a touch is idempotent, so a request whose reply
     * was lost is retried like get/set/delete are, never thrown as {@link
     * NanocachedException.ConnectionLost} -- with one exception (issue #901): {@code 0} expires the
     * entry, so a resend after the node already applied it would answer {@code false} for a key
     * that existed. With {@code ttlSeconds == 0} the request is retried only when it provably never
     * reached the wire (a wrong-node answer, a failed dial, a connection already known dead); a
     * connection lost after it was sent is thrown as {@link NanocachedException.ConnectionLost}, as
     * INCR's is, and the entry may or may not have expired. In a cluster it goes to every owner,
     * like a set, and the primary's answer is returned; with {@code ttlSeconds == 0} the other
     * owners are sent it only after the primary has answered (issue #934), so a primary that has to
     * be rerouted never finds its replicas have already expired the entry. When the primary's
     * connection is lost after the request was sent, the other owners are sent it before that
     * {@link NanocachedException.ConnectionLost} is thrown. When the request never reached the
     * primary even after the retry (a primary dead but still listed by discovery), no other owner
     * is sent it either and the error is {@link NanocachedException.ConnectionLost#notSent()
     * notSent}: a resend once discovery has dropped the primary still finds the entry.
     *
     * @throws NanocachedException.ServerTooOld against a node that predates the command
     */
    public boolean touch(String key, long ttlSeconds) {
        return touch(utf8(key, "key"), ttlSeconds);
    }

    /** As {@link #touch(String, long)}. */
    public boolean touch(byte[] key, long ttlSeconds) {
        return touch(EMPTY_NAMESPACE, key, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #touch(byte[], long)} (issue #105) — see {@link
     * #namespace}.
     */
    boolean touch(byte[] namespace, byte[] key, long ttlSeconds) {
        validateKey(namespace, key);
        Long wireTtl = touchWireTtl(ttlSeconds);
        beforeTouch(ttlSeconds);
        // Issue #1255: the op below also runs as a background replica leg.
        byte[] ownedNamespace = ownedForBackground(namespace);
        byte[] ownedKey = ownedForBackground(key);
        boolean expiring = expiresAtOnce(wireTtl);
        WriteOp<Boolean> op = (connection, admit) -> connection.touch(ownedNamespace, ownedKey, wireTtl, admit);
        return tracked(beginTouch(namespace, wireTtl, key), call -> {
            try {
                return withWrongNodeRetry(
                        () -> write(call, namespace, key, op, null, null, !expiring, expiring), !expiring);
            } catch (NanocachedException.ServerRejected rejected) {
                throw new NanocachedException.ServerTooOld(rejected);
            } catch (NanocachedException.ConnectionLost primaryFailure) {
                if (expiring && !primaryFailure.notSent()) applyOnOtherOwners(call, namespace, key, op, primaryFailure);
                throw primaryFailure;
            }
        });
    }

    /**
     * Reads a value and replaces its TTL in one step (issue #825); {@code Optional.empty()} on a
     * miss, which creates nothing. See {@link #touch(String, long)} for {@code ttlSeconds}. Decoded
     * as strict UTF-8, like {@link #get(String)}.
     *
     * <p>A read that writes: it goes to the key's primary like a write (one refresh and retry on a
     * wrong-node answer or a connection failure; no hedging, and no fallback to a replica on a
     * miss) and the other owners are sent the plain touch, so a replica is never the only owner
     * touched. It counts as a read on the primary, which makes the entry the most recently used.
     *
     * <p>With {@code ttlSeconds == 0} a connection lost after the request was sent is thrown as
     * {@link NanocachedException.ConnectionLost} instead of being resent (issue #901): the node may
     * have expired the entry and consumed its value, and a resend would report a miss.
     *
     * @throws UncheckedIOException if the stored value is not valid UTF-8
     * @throws NanocachedException.ServerTooOld against a node that predates the command
     */
    public Optional<String> getAndTouch(String key, long ttlSeconds) {
        return getAndTouch(utf8(key, "key"), ttlSeconds);
    }

    /** As {@link #getAndTouch(String, long)}. */
    public Optional<String> getAndTouch(byte[] key, long ttlSeconds) {
        return getAndTouchBytes(key, ttlSeconds).map(NanocachedClient::decodeUtf8Strict);
    }

    /**
     * The raw-bytes companion to {@link #getAndTouch(String, long)}: no decoding. Transparently
     * decompresses when {@code compress} is enabled.
     */
    public Optional<byte[]> getAndTouchBytes(String key, long ttlSeconds) {
        return getAndTouchBytes(utf8(key, "key"), ttlSeconds);
    }

    /** As {@link #getAndTouchBytes(String, long)}. */
    public Optional<byte[]> getAndTouchBytes(byte[] key, long ttlSeconds) {
        return getAndTouchBytes(EMPTY_NAMESPACE, key, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #getAndTouchBytes(byte[], long)} (issue #105) — see
     * {@link #namespace}.
     */
    Optional<byte[]> getAndTouchBytes(byte[] namespace, byte[] key, long ttlSeconds) {
        validateKey(namespace, key);
        Long wireTtl = touchWireTtl(ttlSeconds);
        beforeTouch(ttlSeconds);
        // Issue #1255: both ops below also run as background replica legs.
        byte[] ownedNamespace = ownedForBackground(namespace);
        byte[] ownedKey = ownedForBackground(key);
        boolean expiring = expiresAtOnce(wireTtl);
        byte[] raw = tracked(beginTouch(namespace, wireTtl, key), call -> {
            try {
                return withWrongNodeRetry(
                        () -> write(
                                call,
                                namespace,
                                key,
                                (connection, admit) -> connection.getAndTouch(ownedNamespace, ownedKey, wireTtl, admit),
                                null,
                                // A replica is sent the plain touch: it has no value to
                                // return, and `G` there would only move the value over
                                // the wire for nothing.
                                (connection, admit) -> connection.touch(ownedNamespace, ownedKey, wireTtl, admit),
                                !expiring,
                                expiring),
                        !expiring);
            } catch (NanocachedException.ServerRejected rejected) {
                throw new NanocachedException.ServerTooOld(rejected);
            } catch (NanocachedException.ConnectionLost primaryFailure) {
                // The other owners are sent the plain touch, as after an answer,
                // only when the request may have reached the primary (see touch).
                if (expiring && !primaryFailure.notSent()) {
                    applyOnOtherOwners(
                            call,
                            namespace,
                            key,
                            (connection, admit) -> connection.touch(ownedNamespace, ownedKey, wireTtl, admit),
                            primaryFailure);
                }
                throw primaryFailure;
            }
        });
        if (raw == null) return Optional.empty();
        return Optional.of(compress ? Compression.decompressValue(raw, inflateBudget) : raw);
    }

    /**
     * {@code null} on the wire for {@link #REMOVE_TTL} (the TTL field is omitted); the number of
     * seconds, {@code 0} included, otherwise.
     */
    private static Long touchWireTtl(long ttlSeconds) {
        if (ttlSeconds == REMOVE_TTL) return null;
        if (ttlSeconds < 0) {
            throw new IllegalArgumentException(
                    "nanocached: ttlSeconds must not be negative (pass REMOVE_TTL to remove the TTL), got "
                            + ttlSeconds);
        }
        return ttlSeconds;
    }

    // ── Batched touch (issue #871) ───────────────────────────────────
    // touchMany/getManyAndTouch are touch/getAndTouch for N keys in one
    // `y` sub-frame per involved node (docs/protocol.html "y — batched
    // touch"), chunked like getMany/setMany. A touch is idempotent and not
    // primary-only, so every owner of a key is sent it, as for setMany, and
    // only the primary's answer decides the key's outcome. A TTL that
    // expires the keys at once (ttl 0, issue #934) is the exception: its
    // primaries are sent theirs first, in both passes, and the other owners
    // get one plain fan-out at the end, for the keys a primary answered
    // only. Those replica legs run after the primary's answer, outside the
    // pipelined-order guarantee, the same class as the retry paths. `G` belongs to
    // the whole frame, so a node that is primary for some keys of a
    // getManyAndTouch batch and a replica for others gets two frames: the G
    // form for the first, the plain form for the second (setMany's "exactly
    // one sub-frame per node" does not hold). A key that appears more than
    // once is touched once.

    /**
     * Batched {@link #touch(String, long)} (issue #871): replaces the TTL of every existing key in
     * {@code keys} in place, one round trip per involved node instead of one per key. {@code keys}
     * must be non-empty. The result maps each key to whether it existed: {@code true}, or {@code
     * false} for a missing or expired key, which a touch never creates. {@code ttlSeconds} is one
     * TTL for the whole batch and means what it means for {@link #touch(String, long)}: {@link
     * #REMOVE_TTL} removes it, {@code 0} expires the keys at once, any other negative value is
     * rejected before any I/O with {@link IllegalArgumentException}.
     *
     * <p>Like {@code touch} it is idempotent, so a request whose reply was lost is retried --
     * except with {@code ttlSeconds == 0} (issue #901), where a primary whose connection fails
     * after the frame may have been applied is not resent: its keys are reported as that connection
     * failure instead of being read as missing, every other key having been touched. In a cluster
     * it goes to every owner of a key, the primary's answer being the key's; with {@code ttlSeconds
     * == 0} the primaries are sent theirs first and the other owners afterwards, for the keys a
     * primary answered (issue #934) and the keys whose primary frame was sent and whose reply was
     * lost; a key whose primary was never sent the touch is sent to no other owner. A replica's
     * failure or {@code W} is counted in {@link ClientStats#replicaWriteFailures()} and never fails
     * the batch; a {@code W} is followed up on the owners a refreshed node list adds (issue
     * #2308). Larger batches are
     * transparently split into more than one {@code y} sub-frame per node (see {@link
     * #MAX_BATCH_KEYS}). If some keys' primaries are still wrong-node after one bounded
     * refresh-and-retry this throws a plain {@link NanocachedException.WrongNode}, and a key whose
     * primary could not be reached on both passes throws that connection failure — every other key
     * was still touched, and since a touch is idempotent the whole batch may simply be sent again,
     * so nothing partial is attached.
     *
     * <p>With {@code ttlSeconds == 0} that last step does not hold: the connection failure covers
     * keys that were never sent and keys whose frame was sent and whose outcome is unknown (the
     * node may have expired them already), and the exception cannot tell the two apart. Do not send
     * the batch again, or the keys that failed, with {@code 0}: a resend reports a key the first
     * attempt expired as missing.
     *
     * @throws NanocachedException.ServerTooOld against a node that predates the command
     */
    public Map<String, Boolean> touchMany(List<String> keys, long ttlSeconds) {
        return touchMany(EMPTY_NAMESPACE, keys, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #touchMany(List, long)} (issue #871) — see {@link
     * #namespace}.
     */
    Map<String, Boolean> touchMany(byte[] namespace, List<String> keys, long ttlSeconds) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("nanocached: touchMany requires at least one key");
        }
        byte[][] keyBytes = new byte[keys.size()][];
        for (int i = 0; i < keys.size(); i++) {
            keyBytes[i] = utf8(keys.get(i), "key");
        }
        boolean[] touched = touchMany(namespace, keyBytes, ttlSeconds);
        Map<String, Boolean> result = new LinkedHashMap<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            result.put(keys.get(i), touched[i]);
        }
        return result;
    }

    /**
     * The {@code byte[]}-keyed counterpart of {@link #touchMany(List, long)}, for callers whose
     * keys are not UTF-8 text. The result is positional: {@code result[i]} is whether {@code
     * keys[i]} existed. Same batch semantics as the {@code String}-keyed form.
     */
    public boolean[] touchMany(byte[][] keys, long ttlSeconds) {
        return touchMany(EMPTY_NAMESPACE, keys, ttlSeconds);
    }

    /**
     * The namespaced, positional core every {@code touchMany} variant is built on — see {@link
     * #touchMany(byte[][], long)}.
     */
    boolean[] touchMany(byte[] namespace, byte[][] keys, long ttlSeconds) {
        if (keys.length == 0) {
            throw new IllegalArgumentException("nanocached: touchMany requires at least one key");
        }
        DistinctKeys distinct = DistinctKeys.of(keys);
        MultiTouchOutcome outcome = multiTouch(namespace, distinct.keys, ttlSeconds, false);
        if (!outcome.unresolved.isEmpty()) {
            if (outcome.rejected) throw new NanocachedException.ServerTooOld("y", outcome.cause);
            if (outcome.wrongNode) throw new NanocachedException.WrongNode();
            throw outcome.cause != null
                    ? outcome.cause
                    : new NanocachedException.ConnectionLost("nanocached: no owner is reachable for these keys", null);
        }
        boolean[] touched = new boolean[keys.length];
        for (int i = 0; i < keys.length; i++) {
            touched[i] = outcome.answers[distinct.positionOf[i]].ok();
        }
        return touched;
    }

    /**
     * Batched {@link #getAndTouch(String, long)} (issue #871): reads the values of {@code keys} and
     * replaces their TTL in one step, one round trip per involved node. {@code keys} must be
     * non-empty. A miss is absent from the result, creates nothing and is not an error. See {@link
     * #touchMany(List, long)} for {@code ttlSeconds}. Decoded as strict UTF-8, like {@link
     * #get(String)}.
     *
     * <p>A read that writes, as {@code getAndTouch} is: each key goes to its primary in the {@code
     * G} form, with no hedging and no fallback to a replica on a miss, and its other owners are
     * sent the plain touch, so a replica is never the only owner touched. It counts as a read on
     * the primary, which makes the entries the most recently used. A value the node had no room for
     * in its reply (16 MiB per frame) is left out and left untouched, so it reads as a miss here.
     *
     * <p>Failures follow {@link #getMany(List)}: keys still wrong-node after one bounded
     * refresh-and-retry throw {@link NanocachedException.PartialWrongNodeStrings}, and keys whose
     * primary was unreachable on both passes throw {@link
     * NanocachedException.PartialConnectionLostStrings} (the bare connection failure when nothing
     * resolved), each carrying the keys that did resolve. Unlike {@code getMany} a key is not tried
     * on its next owner when its primary is down — a replica's answer would leave the primary
     * untouched. With {@code ttlSeconds == 0} a primary whose connection fails after the frame may
     * have been applied is not resent (issue #901): it may have expired and consumed its values
     * already, so those keys throw at once instead of reading as misses.
     *
     * <p>For that reason, with {@code ttlSeconds == 0} the keys a {@link
     * NanocachedException.PartialConnectionLostStrings} (or {@link
     * NanocachedException.PartialConnectionLost}, {@link
     * NanocachedException.PartialConnectionLostRaw}) leaves out of its result are not all "never
     * asked": they include keys whose frame was sent and whose outcome is unknown, and the
     * exception cannot tell them apart from keys that were never sent. They must not be fetched
     * again with {@code 0} -- the first attempt may have expired them, and a second one reads them
     * as misses, losing the values for good. The hits it carries are the only values this call will
     * ever return.
     *
     * <p>Also with {@code ttlSeconds == 0}, a hit that cannot be decompressed (or exceeds the
     * response's decompression budget) or is not valid UTF-8 is left out of the result, or of the
     * partial exception's, rather than throwing (issue #1946): the touch has already expired every
     * hit, so an exception would lose all of them. The values returned then decompress to at most
     * 256 MiB in total; one that does not fit is left out and a later one that fits is returned,
     * until the call has decompressed 512 MiB, left-out values included, after which the remaining
     * values are left out. Other TTLs throw as {@link #getMany(List)} does,
     * unless the call fails anyway: then a hit that cannot be decompressed counts as unresolved.
     * The same holds for {@link #getManyAndTouchBytes(List, long)} and {@link
     * #getManyAndTouchBytes(byte[][], long)}, minus the UTF-8 check.
     *
     * @throws UncheckedIOException if a stored value is not valid UTF-8 (not with {@code
     *     ttlSeconds == 0})
     * @throws NanocachedException.ServerTooOld against a node that predates the command — in a
     *     cluster, when other primaries had already answered, its subclass {@link
     *     NanocachedException.PartialServerTooOldStrings} carrying their hits (with {@code
     *     ttlSeconds == 0} those values are consumed and would otherwise be lost)
     */
    public Map<String, String> getManyAndTouch(List<String> keys, long ttlSeconds) {
        return getManyAndTouchDecoded(EMPTY_NAMESPACE, keys, ttlSeconds);
    }

    /**
     * Shared by {@link #getManyAndTouch(List, long)} and {@link Namespace#getManyAndTouch}: as
     * {@link #getManyDecoded}, for the touching read.
     */
    private Map<String, String> getManyAndTouchDecoded(byte[] namespace, List<String> keys, long ttlSeconds) {
        try {
            Map<String, byte[]> raw = getManyAndTouchBytes(namespace, keys, ttlSeconds);
            // With 0 the values are consumed already (issue #1946).
            return ttlSeconds == 0 ? decodePartial(raw) : decodeMany(raw);
        } catch (NanocachedException.PartialWrongNode partial) {
            throw new NanocachedException.PartialWrongNodeStrings(decodePartial(partial.partialValues));
        } catch (NanocachedException.PartialServerTooOld partial) {
            throw new NanocachedException.PartialServerTooOldStrings(
                    partial.getCause(), decodePartial(partial.partialValues));
        } catch (NanocachedException.PartialConnectionLost partial) {
            throw new NanocachedException.PartialConnectionLostStrings(
                    partial.getMessage(), partial.getCause(), decodePartial(partial.partialValues));
        }
    }

    /**
     * The raw-bytes companion to {@link #getManyAndTouch(List, long)}: no decoding. Transparently
     * decompresses when {@code compress} is enabled. Failures are {@link
     * NanocachedException.PartialWrongNode} and {@link NanocachedException.PartialConnectionLost},
     * as for {@link #getManyBytes(List)}.
     */
    public Map<String, byte[]> getManyAndTouchBytes(List<String> keys, long ttlSeconds) {
        return getManyAndTouchBytes(EMPTY_NAMESPACE, keys, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #getManyAndTouchBytes(List, long)} (issue #871) — see
     * {@link #namespace}.
     */
    Map<String, byte[]> getManyAndTouchBytes(byte[] namespace, List<String> keys, long ttlSeconds) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException(
                    "nanocached: getManyAndTouch/getManyAndTouchBytes requires at least one key");
        }
        byte[][] keyBytes = new byte[keys.size()][];
        for (int i = 0; i < keys.size(); i++) {
            keyBytes[i] = utf8(keys.get(i), "key");
        }
        try {
            return spliceMany(keys, getManyAndTouchBytes(namespace, keyBytes, ttlSeconds));
        } catch (NanocachedException.PartialWrongNodeRaw partial) {
            throw new NanocachedException.PartialWrongNode(spliceMany(keys, partial.partialValues));
        } catch (NanocachedException.PartialServerTooOldRaw partial) {
            throw new NanocachedException.PartialServerTooOld(
                    partial.getCause(), spliceMany(keys, partial.partialValues));
        } catch (NanocachedException.PartialConnectionLostRaw partial) {
            throw new NanocachedException.PartialConnectionLost(
                    partial.getMessage(), partial.getCause(), spliceMany(keys, partial.partialValues));
        }
    }

    /**
     * The {@code byte[]}-keyed counterpart of {@link #getManyAndTouchBytes(List, long)}, for
     * callers whose keys are not UTF-8 text. The result is positional: {@code result[i]} is {@code
     * keys[i]}'s raw value, or {@code null} for a miss. The partial-failure exceptions are the
     * positional {@link NanocachedException.PartialWrongNodeRaw} and {@link
     * NanocachedException.PartialConnectionLostRaw}, as for {@link #getManyBytes(byte[][])}, whose
     * {@code unresolvedIndices} name the positions that did not resolve. With {@code ttlSeconds ==
     * 0} the {@code unresolvedIndices} of a {@code PartialConnectionLostRaw} include positions
     * whose frame was sent and whose outcome is unknown, not only positions that were never sent;
     * do not fetch them again with {@code 0} (see {@link #getManyAndTouch(List, long)}).
     */
    public byte[][] getManyAndTouchBytes(byte[][] keys, long ttlSeconds) {
        return getManyAndTouchBytes(EMPTY_NAMESPACE, keys, ttlSeconds);
    }

    /**
     * The namespaced, positional core every {@code getManyAndTouch} variant is built on — see
     * {@link #getManyAndTouchBytes(byte[][], long)}. A key that appears more than once is fetched
     * and touched once, and every position of it gets the same result, as in {@link
     * #getManyBytes(byte[], byte[][])}.
     */
    byte[][] getManyAndTouchBytes(byte[] namespace, byte[][] keys, long ttlSeconds) {
        if (keys.length == 0) {
            throw new IllegalArgumentException(
                    "nanocached: getManyAndTouch/getManyAndTouchBytes requires at least one key");
        }
        DistinctKeys distinct = DistinctKeys.of(keys);
        try {
            byte[][] values = getManyAndTouchDistinct(namespace, distinct.keys, ttlSeconds);
            return distinct.repeated ? expandPositions(values, distinct.positionOf) : values;
        } catch (NanocachedException.PartialWrongNodeRaw partial) {
            if (!distinct.repeated) throw partial;
            throw new NanocachedException.PartialWrongNodeRaw(
                    expandPositions(partial.partialValues, distinct.positionOf),
                    expandIndices(partial.unresolvedIndices, distinct.positionOf));
        } catch (NanocachedException.PartialServerTooOldRaw partial) {
            if (!distinct.repeated) throw partial;
            throw new NanocachedException.PartialServerTooOldRaw(
                    partial.getCause(),
                    expandPositions(partial.partialValues, distinct.positionOf),
                    expandIndices(partial.unresolvedIndices, distinct.positionOf));
        } catch (NanocachedException.PartialConnectionLostRaw partial) {
            if (!distinct.repeated) throw partial;
            throw new NanocachedException.PartialConnectionLostRaw(
                    partial.getMessage(),
                    partial.getCause(),
                    expandPositions(partial.partialValues, distinct.positionOf),
                    expandIndices(partial.unresolvedIndices, distinct.positionOf));
        }
    }

    /**
     * {@link #getManyAndTouchBytes(byte[], byte[][], long)} over keys already known to be distinct.
     */
    private byte[][] getManyAndTouchDistinct(byte[] namespace, byte[][] keys, long ttlSeconds) {
        MultiTouchOutcome outcome = multiTouch(namespace, keys, ttlSeconds, true);
        // One decompression budget for the whole response — see
        // decompressForBatch.
        long[] budget = {0};
        TouchedDecompressionBudget touched = new TouchedDecompressionBudget();
        byte[][] values = new byte[keys.length][];
        Map<Integer, NanocachedException.DecompressionFailed> undecodable = new HashMap<>();
        boolean anyHit = false;
        for (int i = 0; i < keys.length; i++) {
            Connection.MultiEntry answer = outcome.answers[i];
            if (answer == null || !answer.ok()) continue;
            if (ttlSeconds == 0) {
                // With 0 the touch has already consumed every hit on
                // every owner (issue #1946): throwing would lose them
                // all, so this one is left out and the rest returned.
                values[i] = decompressTouchedOrLeaveOut(answer.value(), touched);
            } else if (outcome.unresolved.isEmpty()) {
                values[i] = decompressForBatch(answer.value(), budget);
            } else {
                decompressInto(values, i, answer.value(), budget, undecodable);
            }
            anyHit |= values[i] != null;
        }
        List<Integer> unresolved = new ArrayList<>(outcome.unresolved);
        unresolved.addAll(undecodable.keySet());
        if (outcome.unresolved.isEmpty()) return values;
        if (outcome.rejected) {
            // The hits other primaries returned ride along (issue #924):
            // a ttlSeconds == 0 call consumed them.
            if (!anyHit) throw new NanocachedException.ServerTooOld("y", outcome.cause);
            throw new NanocachedException.PartialServerTooOldRaw(outcome.cause, values, unresolved);
        }
        if (outcome.wrongNode) throw new NanocachedException.PartialWrongNodeRaw(values, unresolved);
        // No primary answered `W` for these keys: each one's primary was
        // unreachable on both passes. That is a connection loss, reported
        // with whatever did resolve attached — or as the bare connection
        // failure when nothing resolved, as getManyDistinct does.
        NanocachedException cause = outcome.cause != null
                ? outcome.cause
                : new NanocachedException.ConnectionLost("nanocached: no owner is reachable for these keys", null);
        if (!anyHit) throw cause;
        throw new NanocachedException.PartialConnectionLostRaw(cause.getMessage(), cause, values, unresolved);
    }

    /** The distinct keys of a batch, and where each caller position's key sits among them. */
    private static final class DistinctKeys {
        final byte[][] keys;
        final int[] positionOf;
        final boolean repeated;

        private DistinctKeys(byte[][] keys, int[] positionOf, boolean repeated) {
            this.keys = keys;
            this.positionOf = positionOf;
            this.repeated = repeated;
        }

        static DistinctKeys of(byte[][] keys) {
            Map<ByteBuffer, Integer> firstPosition = new LinkedHashMap<>(keys.length);
            int[] positionOf = new int[keys.length];
            for (int i = 0; i < keys.length; i++) {
                Integer position = firstPosition.putIfAbsent(ByteBuffer.wrap(keys[i]), firstPosition.size());
                positionOf[i] = position == null ? firstPosition.size() - 1 : position;
            }
            if (firstPosition.size() == keys.length) return new DistinctKeys(keys, positionOf, false);
            byte[][] distinct = new byte[firstPosition.size()][];
            for (int i = 0; i < keys.length; i++) {
                distinct[positionOf[i]] = keys[i];
            }
            return new DistinctKeys(distinct, positionOf, true);
        }
    }

    /**
     * What one touchMany/getManyAndTouch call ended with, over its distinct keys: {@code
     * answers[i]} is the primary's answer for key {@code i}, {@code null} for an unresolved one;
     * {@code unresolved} the positions (ascending) that never got one; {@code wrongNode} whether
     * any of them last answered {@code W} rather than failing at the connection level; {@code
     * cause} the primary-leg connection failure to report; {@code rejected} whether a primary was a
     * node that predates {@code y}.
     */
    private static final class MultiTouchOutcome {
        final Connection.MultiEntry[] answers;
        final List<Integer> unresolved;
        final boolean wrongNode;
        final NanocachedException cause;
        final boolean rejected;

        MultiTouchOutcome(
                Connection.MultiEntry[] answers,
                List<Integer> unresolved,
                boolean wrongNode,
                NanocachedException cause,
                boolean rejected) {
            this.answers = answers;
            this.unresolved = unresolved;
            this.wrongNode = wrongNode;
            this.cause = cause;
            this.rejected = rejected;
        }
    }

    /**
     * One key's replica fan-out (issue #2308): what a follow-up to a replica leg that answered
     * {@code W} needs. {@code sent} is every owner the call has sent the write to, shared by all
     * its legs (detached ones included): a follow-up claims an added owner by adding it, so two
     * replicas that both answered {@code W} do not both send to it. {@code refused} is set by an
     * awaited leg; the caller follows up once the primary has answered. A detached leg waits for
     * {@code primaryOk} and follows up only if it is true: a failed primary is retried over the
     * refreshed list, which reaches the added owners itself. The caller must settle it on every
     * path, or a detached leg would wait until close() starts (issue #2342).
     */
    private static final class ReplicaFanout {
        final Set<String> sent = ConcurrentHashMap.newKeySet();
        final CompletableFuture<Boolean> primaryOk = new CompletableFuture<>();
        final WriteOrder.Call call;
        volatile boolean refused;

        ReplicaFanout(WriteOrder.Call call, Collection<String> sent) {
            this.call = call;
            this.sent.addAll(sent);
        }

        /** A fan-out that begins once the primary has answered {@code primaryOk}. */
        ReplicaFanout(WriteOrder.Call call, Collection<String> sent, boolean primaryOk) {
            this(call, sent);
            settle(primaryOk);
        }

        void settle(boolean ok) {
            primaryOk.complete(ok);
        }
    }

    /**
     * What a batched write needs for issue #2308's follow-up: {@code sent} holds, per position,
     * every owner the call has sent the key to (detached legs included; a follow-up claims an
     * added owner by adding it), and {@code replicaRefused} the positions an awaited replica leg
     * answered {@code W} for, followed up once the passes are over. {@code passesDone} completes
     * then, on every way out: a detached leg that a replica refused waits for it, so its claim sees
     * what the retry pass sent and does not send it again.
     */
    private abstract static class BatchFollowUp {
        final Map<Integer, Set<String>> sent = new ConcurrentHashMap<>();
        final Set<Integer> replicaRefused = ConcurrentHashMap.newKeySet();
        final CompletableFuture<Void> passesDone = new CompletableFuture<>();
        final Map<Integer, NanocachedException.ConnectionLost> primaryLostReply = new ConcurrentHashMap<>();
        final WriteOrder.Call call;

        BatchFollowUp(WriteOrder.Call call) {
            this.call = call;
        }

        NanocachedException lostReplyBehind(NanocachedException failed, Collection<Integer> unresolved) {
            if (!(failed instanceof NanocachedException.ConnectionLost)
                    || failed instanceof NanocachedException.ServerRejected) {
                return failed;
            }
            for (int idx : unresolved) {
                NanocachedException.ConnectionLost lost = primaryLostReply.get(idx);
                if (lost != null) return lost;
            }
            return failed;
        }

        void markSent(int idx, String owner) {
            sent.computeIfAbsent(idx, ignored -> ConcurrentHashMap.newKeySet()).add(owner);
        }

        /** Whether the primary of position {@code idx} answered it, as {@link #followedUp} needs. */
        abstract boolean primaryAnswered(int idx);

        boolean mayHaveWritten(int idx) {
            return primaryAnswered(idx);
        }

        void settle(byte[][] keys) {
            List<byte[]> written = new ArrayList<>();
            for (int idx = 0; idx < keys.length; idx++) {
                if (mayHaveWritten(idx)) written.add(keys[idx]);
            }
            call.settle(written);
        }

        /**
         * Of the positions a replica refused, those to follow up once the passes are over: only a
         * position whose primary answered it in either pass, as a single-key write follows up only
         * after its primary succeeded. A key whose primary failed both passes was not written, and
         * following it up could reach an owner a later list adds after the caller's own retry.
         */
        List<Integer> followedUp(Collection<Integer> refused) {
            List<Integer> kept = new ArrayList<>(refused.size());
            for (int idx : refused) {
                if (primaryAnswered(idx)) kept.add(idx);
            }
            return kept;
        }
    }

    /**
     * What the passes of one multiTouch call learn, shared by its legs (which run concurrently, so
     * every member is thread-safe): {@code results} maps a position to its primary's answer; {@code
     * wrongNode} holds the positions whose primary leg's latest outcome was a {@code W} rather than
     * a connection failure.
     */
    private static final class MultiTouchState extends BatchFollowUp {
        MultiTouchState(WriteOrder.Call call) {
            super(call);
        }

        final Map<Integer, Connection.MultiEntry> results = new ConcurrentHashMap<>();

        /**
         * Issue #934: the node whose primary leg answered each position in {@link #results}, for
         * the ttl 0 replica fan-out that follows the passes.
         */
        final Map<Integer, String> answeredBy = new ConcurrentHashMap<>();

        final Set<Integer> wrongNode = ConcurrentHashMap.newKeySet();
        final AtomicReference<NanocachedException> lastCause = new AtomicReference<>();

        /**
         * Issue #901: positions a {@code ttl == 0} call must not resend — their primary leg failed
         * after the frame may have been applied, so a resend would report them missing (and, with
         * {@code get}, lose the values it consumed).
         */
        final Set<Integer> lost = ConcurrentHashMap.newKeySet();

        /**
         * Issue #2053: the node each position of {@link #lost} was sent to. A ttl 0 call sends
         * those positions' other owners the touch anyway, since the node may have expired them. A
         * position whose primary leg never left is not here and its other owners are sent nothing:
         * nothing was expired, and the resend its not-sent error invites must still find the value.
         */
        final Map<Integer, String> lostOn = new ConcurrentHashMap<>();

        /**
         * The failure that put a position in {@link #lost}, kept apart from {@link #lastCause} so a
         * later not-sent failure (the second pass, another leg) cannot replace it: the caller's
         * error must not claim nothing was sent while some keys may have been expired.
         */
        final AtomicReference<NanocachedException> lostCause = new AtomicReference<>();

        volatile boolean rejected;

        /**
         * The primary touched the key or reported it missing; a {@code W}, an {@code En} and a
         * failure do not count, except, with a TTL that expires the keys, a reply lost after the
         * frame was sent ({@link #lostOn}): the other owners are sent that expiry anyway, so an
         * owner a refused one leaves out must get it too.
         */
        @Override
        boolean primaryAnswered(int idx) {
            return answeredBy.containsKey(idx) || lostOn.containsKey(idx);
        }
    }

    /**
     * One owner's keys, in one form, across one {@link #multiTouchPass}: with {@code get} a key's
     * primary is in a {@code G} leg and every other owner in a plain one.
     */
    private static final class TouchLeg {
        final String owner;
        final boolean get;
        final List<Integer> indices = new ArrayList<>();
        final List<Boolean> isPrimary = new ArrayList<>();

        TouchLeg(String owner, boolean get) {
            this.owner = owner;
            this.get = get;
        }
    }

    /**
     * The shared body of touchMany ({@code get} false) and getManyAndTouch ({@code get} true) over
     * distinct keys: validates, then sends the batch to every owner (see the section comment) and
     * reports what resolved. Never throws a routing outcome — the callers turn {@link
     * MultiTouchOutcome} into the exception their API promises.
     */
    private MultiTouchOutcome multiTouch(byte[] namespace, byte[][] keys, long ttlSeconds, boolean get) {
        Long wireTtl = touchWireTtl(ttlSeconds);
        for (byte[] key : keys) {
            validateKey(namespace, key);
        }
        beforeTouch(ttlSeconds);

        boolean single;
        synchronized (stateLock) {
            single = ring == null;
        }

        Connection.MultiEntry[] answers = new Connection.MultiEntry[keys.length];
        if (single) {
            // Single/proxy mode: no ring to refresh against, so a `W` or a
            // failure ends the batch as it is, as in getManyDistinct.
            List<Connection.MultiEntry> entries;
            NanocachedException failure = null;
            try {
                entries = multiTouchChunked(
                        this::singleConnection,
                        namespace,
                        keys,
                        wireTtl,
                        get,
                        true,
                        ignored -> null,
                        (position, lost) -> {});
            } catch (ChunkedFailure partial) {
                entries = partial.partialEntries;
                failure = partial.cause;
            }
            List<Integer> unresolved = new ArrayList<>();
            boolean wrongNode = false;
            for (int i = 0; i < keys.length; i++) {
                Connection.MultiEntry entry = entries.get(i);
                if (entry == null) {
                    unresolved.add(i);
                } else if (entry.wrongNode()) {
                    unresolved.add(i);
                    wrongNode = true;
                } else {
                    answers[i] = entry;
                }
            }
            return new MultiTouchOutcome(
                    answers,
                    unresolved,
                    wrongNode && failure == null,
                    failure,
                    failure instanceof NanocachedException.ServerRejected);
        }

        try (WriteOrder.Call call = beginTouch(namespace, wireTtl, keys)) {
            MultiTouchState state = new MultiTouchState(call);
            // Issue #934: a TTL that expires the keys at once is sent to the
            // primaries alone, in both passes; the other owners get one fan-out
            // after them (below). Sent together with the primaries', a replica
            // would expire its copy while a primary that failed or answered `W`
            // is retried over the refreshed ring, where that replica becomes
            // the primary, finds the key gone and answers `N`.
            boolean expiring = expiresAtOnce(wireTtl);
            List<Integer> retry;
            // A detached leg's follow-up waits for the passes to end (issue
            // #2308): they end on every way out, so none waits for ever.
            try {
                retry = multiTouchPass(namespace, keys, wireTtl, get, null, state, expiring);
                // A primary that answered `En` predates `y` and always will, so a
                // refresh and a second pass could only dial it again; the caller
                // raises ServerTooOld whatever the other keys do.
                if (!retry.isEmpty() && !state.rejected) {
                    // One bounded refresh-and-retry over everything a primary left
                    // unresolved: a `W` is stale routing the refresh fixes, a
                    // primary that could not be reached gets a fresh view of who
                    // the owners are. A touch is idempotent, so the keys go to
                    // every owner of the fresh ring again (the primary alone when
                    // the TTL expires them, see above).
                    maybeRefresh(true);
                    retry = multiTouchPass(namespace, keys, wireTtl, get, retry, state, expiring);
                }
                state.settle(keys);
            } finally {
                call.settle(true);
                state.passesDone.complete(null);
            }
            if (expiring) {
                multiTouchReplicas(namespace, keys, wireTtl, state.answeredBy, true, state);
                // Issue #2053: a position whose primary frame was sent and whose
                // reply was lost got no replica leg, so a read falling back to
                // a replica would return the value the caller expired, and the
                // replica would be promoted with it. Its other owners are sent
                // the touch now, awaited even with fireAndForgetReplicas, before
                // the caller raises the connection error. Per key: a position
                // whose primary leg never left (still unreachable after the
                // second pass: a dead primary that discovery still lists), a
                // `W` or an `En` is not in `lostOn` and touches no other owner.
                if (!state.lostOn.isEmpty()) {
                    multiTouchReplicas(namespace, keys, wireTtl, new java.util.HashMap<>(state.lostOn), false, state);
                }
            }
            // Issue #2308: what an awaited replica leg refused goes to the
            // owners the refreshed list adds, before any outcome is reported.
            sendTouchKeysToAddedOwners(null, namespace, state.followedUp(state.replicaRefused), keys, wireTtl, state);
            for (Map.Entry<Integer, Connection.MultiEntry> result : state.results.entrySet()) {
                answers[result.getKey()] = result.getValue();
            }
            List<Integer> unresolved = new ArrayList<>(retry);
            unresolved.addAll(state.lost);
            Collections.sort(unresolved);
            // A key that was sent and lost its connection is a connection
            // failure, whatever the others did (issue #901).
            boolean wrongNode = false;
            for (int idx : state.lost.isEmpty() ? unresolved : List.<Integer>of()) {
                if (state.wrongNode.contains(idx)) {
                    wrongNode = true;
                    break;
                }
            }
            // A sent-and-lost key's failure wins over a later not-sent one, so
            // the error's notSent() stays false when some keys may be expired.
            NanocachedException cause = state.lostCause.get();
            if (cause == null || state.rejected) cause = state.lostReplyBehind(state.lastCause.get(), unresolved);
            return new MultiTouchOutcome(answers, unresolved, wrongNode, cause, state.rejected);
        }
    }

    /**
     * {@link #multiGetChunked}'s twin for {@code y}: one or more sub-frames against whatever {@code
     * connectionFor} resolves to, chunked like {@code m} (see {@link #multiGetChunkEnd}). {@code
     * get} selects the {@code G} form. Throws {@link ChunkedFailure} when a chunk fails (issue
     * #411), so that it can say how far a {@code ttl == 0}
     * request may have been applied (issue #901).
     */
    private List<Connection.MultiEntry> multiTouchChunked(
            java.util.function.Supplier<Connection> connectionFor,
            byte[] namespace,
            byte[][] keys,
            Long wireTtl,
            boolean get,
            boolean holdsPrimaryKeys,
            WriteOrder.Admission admission,
            BiConsumer<Integer, NanocachedException.ConnectionLost> onLostReply)
            throws ChunkedFailure {
        List<Connection.MultiEntry> entries = new ArrayList<>(Collections.nCopies(keys.length, null));
        boolean expiring = expiresAtOnce(wireTtl);
        int start = 0;
        while (start < keys.length) {
            int end = multiGetChunkEnd(namespace.length, keys, start, maxKeysPerNamespaceChunk(namespace.length));
            List<Integer> positions = withoutOvertaken(keys, start, end, admission, entries);
            if (positions.isEmpty()) {
                start = end;
                continue;
            }
            byte[][] chunk = pick(keys, positions);
            List<Connection.MultiEntry> chunkEntries;
            ConnectionOp<List<Connection.MultiEntry>> chunkOp = notingLostReply(
                    connection -> get
                            ? connection.multiGetAndTouch(namespace, chunk, wireTtl, admission.check(chunk))
                            : connection.multiTouch(namespace, chunk, wireTtl, admission.check(chunk)),
                    lost -> positions.forEach(position -> onLostReply.accept(position, lost)));
            try {
                chunkEntries = expiring
                        ? applyReconnectingUnlessSent(connectionFor, holdsPrimaryKeys ? unrepeatable(chunkOp) : chunkOp)
                        : applyReconnecting(connectionFor, chunkOp);
            } catch (NanocachedException failure) {
                // Issue #901: with ttl 0 a chunk whose frame may have been
                // applied (not provably unsent, and not an `En`, which
                // applied nothing) must not be resent; later chunks were
                // never sent.
                boolean mayHaveApplied = expiring && isLostReply(failure);
                throw new ChunkedFailure(entries, failure, mayHaveApplied ? end : 0);
            } catch (WriteOrder.NotAdmitted refused) {
                if (positions.stream().noneMatch(position -> admission.overtaken(keys[position]))) return entries;
                continue;
            }
            for (int i = 0; i < positions.size(); i++) {
                entries.set(positions.get(i), chunkEntries.get(i));
            }
            start = end;
        }
        return entries;
    }

    /**
     * One pass of the cluster routing of {@link #multiTouch}: every key still needing resolution
     * (every key when {@code retryIndices} is {@code null}, or just what the previous pass left
     * unresolved) is sent to <b>every owner</b>, in one leg per (owner, form): with {@code get} a
     * key's primary gets it in the {@code G} form and every other owner in the plain one, without
     * it every owner gets the plain form, so a node holding some keys as primary and others as
     * replica gets one frame in the second case and two in the first. Only the primary's answer is
     * recorded in {@code state.results}; a replica's failure or {@code W} is counted in {@link
     * #replicaWriteFailures}, as in {@link #runMultiSetLeg}. A leg that holds no key as primary is
     * eligible for {@code fireAndForgetReplicas}, exactly like a single-key replica write.
     *
     * <p>With {@code primaryOnly} (issue #934, a TTL that expires the keys) only the primary's leg
     * is built; the other owners are sent theirs by {@link #multiTouchReplicas} once the passes are
     * over.
     *
     * <p>Returns the positions whose primary answered {@code W} or could not be reached (a key with
     * no owners at all counts as {@code W}: a refresh may populate the ring). {@code state} learns
     * which of the two it was, and whether a primary was a node that predates {@code y}.
     */
    private List<Integer> multiTouchPass(
            byte[] namespace,
            byte[][] keyBytes,
            Long wireTtl,
            boolean get,
            List<Integer> retryIndices,
            MultiTouchState state,
            boolean primaryOnly) {
        List<Integer> indices = retryIndices;
        if (indices == null) {
            indices = new ArrayList<>(keyBytes.length);
            for (int i = 0; i < keyBytes.length; i++) indices.add(i);
        }

        Map<String, TouchLeg> legs = new LinkedHashMap<>();
        List<Integer> retry = Collections.synchronizedList(new ArrayList<>());
        for (int idx : indices) {
            List<String> names = ownerNames(namespace, keyBytes[idx]);
            if (names.isEmpty()) {
                state.wrongNode.add(idx);
                retry.add(idx);
                continue;
            }
            for (int rank = 0; rank < (primaryOnly ? 1 : names.size()); rank++) {
                boolean form = get && rank == 0;
                String owner = names.get(rank);
                TouchLeg leg = legs.computeIfAbsent((form ? "G" : "P") + owner, id -> new TouchLeg(owner, form));
                leg.indices.add(idx);
                leg.isPrimary.add(rank == 0);
                state.markSent(idx, owner);
            }
        }

        dispatchTouchLegs(namespace, legs, keyBytes, wireTtl, retry, state, true);
        return retry;
    }

    /**
     * The fan-out of a ttl 0 batch touch that follows its primary-only passes (issue #934): every
     * position of {@code primaries} (position to the node its primary leg went to) is sent as the
     * plain touch to its other owners on the ring in force now, grouped by owner into one leg each.
     * Those are the positions whose primary answered (a hit, a touch or a miss: a miss may still
     * have a replica copy, and the caller's intent is to expire it everywhere), and, issue #2053,
     * the ones whose primary frame was sent and whose reply was lost. A position whose primary
     * answered {@code W} or {@code En}, or whose primary leg never left, is in neither, so no
     * replica is touched for it. A replica's
     * failure is counted in {@link #replicaWriteFailures} and never fails the batch, exactly as for
     * the concurrent fan-out. With {@code detachable} a leg may run as a fire-and-forget write;
     * without it every leg is awaited.
     */
    private void multiTouchReplicas(
            byte[] namespace,
            byte[][] keyBytes,
            Long wireTtl,
            Map<Integer, String> primaries,
            boolean detachable,
            MultiTouchState state) {
        Map<String, TouchLeg> legs = new LinkedHashMap<>();
        for (Map.Entry<Integer, String> answered : new java.util.TreeMap<>(primaries).entrySet()) {
            int idx = answered.getKey();
            for (String owner : ownerNames(namespace, keyBytes[idx])) {
                if (owner.equals(answered.getValue())) continue;
                TouchLeg leg = legs.computeIfAbsent("P" + owner, id -> new TouchLeg(owner, false));
                leg.indices.add(idx);
                leg.isPrimary.add(false);
                state.markSent(idx, owner);
            }
        }
        if (legs.isEmpty()) return;
        // Nothing can end up in `retry`: no leg holds a primary position.
        dispatchTouchLegs(
                namespace, legs, keyBytes, wireTtl, Collections.synchronizedList(new ArrayList<>()), state, detachable);
    }

    /**
     * Runs the legs of one {@link #multiTouchPass} (or of {@link #multiTouchReplicas}) concurrently
     * and waits for all of them, except a pure-replica leg sent fire-and-forget, which only a
     * {@code detachable} call allows.
     */
    private void dispatchTouchLegs(
            byte[] namespace,
            Map<String, TouchLeg> legs,
            byte[][] keyBytes,
            Long wireTtl,
            List<Integer> retry,
            MultiTouchState state,
            boolean detachable) {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (TouchLeg leg : legs.values()) {
            boolean pureReplica = !leg.isPrimary.contains(Boolean.TRUE);
            // Fire-and-forget replica writes: mirrors multiSetPass's own
            // branch, including its close()-race fallbacks. A pure-replica
            // leg holds no primary key, so it has nothing to put in
            // `retry`.
            if (detachable && fireAndForgetReplicas && pureReplica && backgroundReplicaWritePermits.tryAcquire()) {
                // Issue #1255: the leg frames its keys and namespace after the
                // call returned; copy the keys it touches (the caller's own
                // arrays for a positional byte[][] call) and the namespace.
                byte[][] backgroundKeys = copyValuesForBackground(keyBytes, leg.indices);
                byte[] backgroundNamespace = namespace.clone();
                // What it refused (issue #2308) it follows up itself once
                // the passes are over, as a detached multi-set leg does.
                BackgroundSlot slot = new BackgroundSlot();
                Runnable backgroundLeg = () -> {
                    List<Integer> refused =
                            runMultiTouchLeg(backgroundNamespace, leg, backgroundKeys, wireTtl, retry, state);
                    if (refused.isEmpty()) return;
                    if (!settledUnlessClosing(state.passesDone)) return;
                    sendTouchKeysToAddedOwners(
                            slot, backgroundNamespace, state.followedUp(refused), backgroundKeys, wireTtl, state);
                };
                state.call.retain();
                try {
                    CompletableFuture.runAsync(backgroundLeg, backgroundLegs).whenComplete((ignoredResult, error) -> {
                        state.call.release();
                        slot.free();
                        reportBackgroundWriteBug(error);
                    });
                } catch (RejectedExecutionException rejected) {
                    state.call.release();
                    slot.free();
                    // Inline, possibly during a pass: no waiting; followed
                    // up with the awaited legs' (issue #2308).
                    state.replicaRefused.addAll(
                            runMultiTouchLeg(backgroundNamespace, leg, backgroundKeys, wireTtl, retry, state));
                }
                continue;
            }
            futures.add(submitReplicaWrite(() ->
                    state.replicaRefused.addAll(runMultiTouchLeg(namespace, leg, keyBytes, wireTtl, retry, state))));
        }

        // Always drain every leg, even after one has already failed — see
        // drainLegsKeepingFirstBug.
        RuntimeException legBug = drainLegsKeepingFirstBug(futures);
        if (legBug != null) throw legBug;
    }

    /**
     * Dispatches one {@link TouchLeg} (via {@link #multiTouchChunked}) and applies its result: only
     * a primary-held position can end up in {@code retry}; every replica-held position's failure or
     * {@code W} is counted in {@link #replicaWriteFailures} instead, mirroring {@link
     * #applyLegOutcome}. A connection failure for the whole leg is treated the same way, position
     * by position, since the same sub-frame can carry both primary- and replica-held keys; when a
     * chunk after the first failed (issue #411) only the positions from it onward are unresolved.
     * {@code retry} must already be a thread-safe list — this runs concurrently with every other
     * leg. Returns the replica-held positions this owner answered {@code W} for (issue #2308), and
     * those a connection failure left unanswered when the list has since dropped the owner (issue
     * #2332).
     */
    private List<Integer> runMultiTouchLeg(
            byte[] namespace,
            TouchLeg leg,
            byte[][] keyBytes,
            Long wireTtl,
            List<Integer> retry,
            MultiTouchState state) {
        byte[][] groupKeys = new byte[leg.indices.size()][];
        for (int i = 0; i < leg.indices.size(); i++) {
            groupKeys[i] = keyBytes[leg.indices.get(i)];
        }

        List<Connection.MultiEntry> entries;
        NanocachedException failure = null;
        int sentEnd = 0;
        try {
            entries = multiTouchChunked(
                    () -> memberConnection(leg.owner),
                    namespace,
                    groupKeys,
                    wireTtl,
                    leg.get,
                    leg.isPrimary.contains(Boolean.TRUE),
                    state.call.batchLegTo(leg.owner),
                    (position, lost) -> {
                        if (leg.isPrimary.get(position)) state.primaryLostReply.put(leg.indices.get(position), lost);
                    });
        } catch (ChunkedFailure partial) {
            entries = partial.partialEntries;
            failure = partial.cause;
            sentEnd = partial.sentEnd;
        }
        if (failure != null && leg.isPrimary.contains(Boolean.TRUE)) {
            state.lastCause.set(failure);
            if (failure instanceof NanocachedException.ServerRejected) state.rejected = true;
        }

        List<Integer> refused = new ArrayList<>();
        // Issue #2332: the positions a failure left unanswered (including
        // chunks never sent) on a member the list has since dropped are
        // followed up like a `W`.
        boolean departed = failure != null && leftTheList(leg.owner, failure);
        for (int i = 0; i < leg.indices.size(); i++) {
            int idx = leg.indices.get(i);
            Connection.MultiEntry entry = entries.get(i);
            boolean answered = entry != null && !entry.wrongNode();
            if (!leg.isPrimary.get(i)) {
                if (!answered) replicaWriteFailures.incrementAndGet();
                if (entry != null ? entry.wrongNode() : departed) refused.add(idx);
            } else if (answered) {
                state.results.put(idx, entry);
                state.answeredBy.put(idx, leg.owner);
            } else {
                if (entry == null) {
                    state.wrongNode.remove(idx);
                    if (i < sentEnd) {
                        // Issue #901: sent, then the connection was lost.
                        state.lost.add(idx);
                        state.lostOn.put(idx, leg.owner);
                        state.lostCause.set(failure);
                        continue;
                    }
                } else {
                    state.wrongNode.add(idx);
                }
                retry.add(idx);
            }
        }
        return refused;
    }

    /**
     * The namespaced counterpart of {@link #delete(byte[])} (issue #105) — see {@link #namespace}.
     */
    boolean delete(byte[] namespace, byte[] key) {
        validateKey(namespace, key);
        beforeOperation();
        // Issue #1255: the op below also runs as a background replica leg.
        byte[] ownedNamespace = ownedForBackground(namespace);
        byte[] ownedKey = ownedForBackground(key);
        // As for an expiring touch (issue #934): the other owners are sent
        // the delete only after the primary has answered. Sent together, a
        // replica would delete its copy while a primary that failed or
        // answered W is rerouted to it, and the call would return false for
        // a key that existed.
        WriteOp<Boolean> op = (connection, admit) -> connection.delete(ownedNamespace, ownedKey, admit);
        return tracked(beginWrite(namespace, key), call -> {
            try {
                return withWrongNodeRetry(() -> write(call, namespace, key, op, null, null, true, true));
            } catch (NanocachedException.ConnectionLost primaryFailure) {
                applyOnOtherOwners(call, namespace, key, op, primaryFailure);
                throw primaryFailure;
            }
        });
    }

    /**
     * After a delete's primary leg has failed for good with a connection error (the refresh and
     * retry included: a dead primary that discovery still lists), or an expiring touch's (issue
     * #2053) reply was lost after the request was sent (which is not resent), sends {@code op} to
     * the other owners before the caller sees {@code primaryFailure}: every current owner but the
     * node the last attempt was sent to, by name, since a refresh may have dropped that node and
     * promoted one of the others. Otherwise every replica would
     * keep the value, a plain read falling back to a replica on the dead primary would return it,
     * and once discovery dropped the primary the replica would be promoted holding it. An expiring
     * touch whose request never reached the primary does not call this: nothing was expired, and
     * the resend its {@code notSent} error invites must still find the value. A delete can be
     * applied at any time, so this cannot undo anything; the caller still gets the error, so what
     * {@code delete} reports is unchanged. A {@code W} is not a connection error and does not get
     * here. The legs run concurrently on the replica-writer pool and are always awaited, even with
     * {@code fireAndForgetReplicas}; their failures are counted in {@code replicaWriteFailures} and
     * never replace {@code primaryFailure}.
     */
    private <T> void applyOnOtherOwners(
            WriteOrder.Call call,
            byte[] namespace,
            byte[] key,
            WriteOp<T> op,
            NanocachedException.ConnectionLost primaryFailure) {
        if (ring == null || primaryFailure instanceof NanocachedException.ServerRejected) {
            return;
        }
        call.settle(true);
        List<String> others = new ArrayList<>(ownerNames(namespace, key));
        others.remove(call.primary);
        if (others.isEmpty()) {
            return;
        }
        // Concurrent and always awaited, fireAndForgetReplicas or not: the
        // caller's error must not arrive before the other owners have the
        // delete (the same rule as the other SDKs). The primary failed, but
        // the op goes to these owners whatever it answered, so a refusal is
        // followed up regardless (issue #2308).
        ReplicaFanout fan = new ReplicaFanout(call, others, true);
        if (call.primary != null) fan.sent.add(call.primary);
        List<CompletableFuture<Void>> legs = new ArrayList<>();
        for (String owner : others) {
            legs.add(submitReplicaWrite(replicaLeg(owner, op, fan, null, namespace, key)));
        }
        for (CompletableFuture<Void> pending : legs) {
            try {
                pending.join();
            } catch (CompletionException wrapped) {
                reportBackgroundWriteBug(unwrapReplicaBug(wrapped));
            }
        }
        finishReplicaWrites(fan, namespace, key, op);
    }

    public void setMany(Map<String, String> values) {
        setMany(values, 0L);
    }

    /** As {@link #setManyBytes(Map, long)}, encoding every value as UTF-8. */
    public void setMany(Map<String, String> values, long ttlSeconds) {
        setManyString(EMPTY_NAMESPACE, values, ttlSeconds);
    }

    private void setManyString(byte[] namespace, Map<String, String> values, long ttlSeconds) {
        Map<String, byte[]> raw = new LinkedHashMap<>(values.size());
        for (Map.Entry<String, String> entry : values.entrySet()) {
            raw.put(entry.getKey(), utf8(entry.getValue(), "value"));
        }
        setManyBytes(namespace, raw, ttlSeconds);
    }

    public void setManyBytes(Map<String, byte[]> values) {
        setManyBytes(values, 0L);
    }

    /**
     * Stores every raw value in {@code values} in one round trip per involved node (batched set,
     * docs/protocol.html#multi). {@code ttlSeconds == 0} means no expiry, shared by the whole batch
     * — not per key, since every real caller of a batched set (Django's {@code set_many},
     * cache-manager's {@code mset}) already passes one TTL per call. {@code values} must be
     * non-empty. Transparently compresses values at or above {@code compressionThreshold} when
     * {@code compress} is enabled, exactly like {@link #set(byte[], byte[], long)}.
     *
     * <p>Within one batch, the same node can be a key's primary and another key's replica at once —
     * it receives exactly one {@code o} sub-frame either way, and only its answer for the keys it
     * is primary for decides that key's outcome; a replica-held key's failure or {@code W} is
     * counted in {@link #stats()}'s {@code replicaWriteFailures}, exactly like {@link #set(byte[],
     * byte[], long)}'s own replica legs ({@link #write}), and a {@code W} is followed up on the
     * owners a refreshed node list adds (issue #2308). A batch never fails
     * as a whole: if some keys' primaries are still wrong-node after one bounded refresh-and-retry,
     * this throws {@link NanocachedException.WrongNode} — every other key in the batch was still
     * stored. In single-node/proxy mode a {@code W} propagates immediately, exactly as {@link
     * #set(byte[], byte[], long)}'s own single-mode behavior does.
     *
     * <p>Larger batches are transparently split into more than one {@code o} sub-frame per node
     * (batch chunking, see {@link #MAX_BATCH_KEYS}).
     */
    public void setManyBytes(Map<String, byte[]> values, long ttlSeconds) {
        setManyBytes(EMPTY_NAMESPACE, values, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #setManyBytes(Map, long)} (issue #151) — see {@link
     * #namespace}.
     */
    void setManyBytes(byte[] namespace, Map<String, byte[]> values, long ttlSeconds) {
        byte[][] keyBytes = new byte[values.size()][];
        byte[][] valueBytes = new byte[values.size()][];
        List<String> keyList = new ArrayList<>(values.size());
        int i = 0;
        for (Map.Entry<String, byte[]> entry : values.entrySet()) {
            keyBytes[i] = utf8(entry.getKey(), "key");
            valueBytes[i] = entry.getValue();
            keyList.add(entry.getKey());
            i++;
        }
        try {
            setManyBytes(namespace, keyBytes, valueBytes, ttlSeconds);
        } catch (NanocachedException.PartialConnectionLostSetRaw partial) {
            throw new NanocachedException.PartialConnectionLostSet(
                    partial.getMessage(), partial.getCause(), spliceKeys(keyList, partial.succeededIndices));
        }
    }

    /**
     * Re-keys a positional {@link NanocachedException.PartialConnectionLostSetRaw#succeededIndices}
     * (or the same shape from any other positions-into-keys splice) by the original {@code String}
     * keys those positions came from — {@link #setManyBytes(byte[], Map, long)}'s counterpart to
     * {@link #spliceMany} on the read side. A {@link Set} rather than a list: {@link
     * NanocachedException.PartialConnectionLostSet#succeededKeys} only needs "was this key
     * confirmed stored", not positional order.
     */
    private static Set<String> spliceKeys(List<String> keys, int[] indices) {
        Set<String> succeeded = new LinkedHashSet<>(indices.length);
        for (int idx : indices) succeeded.add(keys.get(idx));
        return succeeded;
    }

    public void setManyBytes(byte[][] keys, byte[][] values) {
        setManyBytes(keys, values, 0L);
    }

    /**
     * The {@code byte[]}-keyed counterpart of {@link #setManyBytes(Map, long)} (issue #160): stores
     * {@code values[i]} under {@code keys[i]} for every position, with the same batch semantics
     * (shared {@code ttlSeconds}, chunking, one bounded refresh-and-retry, plain {@link
     * NanocachedException.WrongNode} if some keys are still wrong-node afterwards). {@code keys}
     * and {@code values} must be non-empty and the same length.
     */
    public void setManyBytes(byte[][] keys, byte[][] values, long ttlSeconds) {
        setManyBytes(EMPTY_NAMESPACE, keys, values, ttlSeconds);
    }

    /**
     * The namespaced, positional core every {@code setMany} variant is built on — see {@link
     * #setManyBytes(byte[][], byte[][], long)}.
     */
    void setManyBytes(byte[] namespace, byte[][] keys, byte[][] values, long ttlSeconds) {
        if (keys.length == 0) {
            throw new IllegalArgumentException("nanocached: setMany/setManyBytes requires at least one key");
        }
        if (keys.length != values.length) {
            throw new IllegalArgumentException(
                    "nanocached: setManyBytes got " + keys.length + " keys but " + values.length + " values");
        }
        if (ttlSeconds < 0) {
            throw new IllegalArgumentException("nanocached: ttlSeconds must be non-negative, got " + ttlSeconds);
        }
        byte[][] valueBytes = new byte[keys.length][];
        for (int i = 0; i < keys.length; i++) {
            validateKeyAndValue(namespace, keys[i], values[i]);
            valueBytes[i] = compress ? Compression.compressValue(values[i], compressionThreshold) : values[i];
        }
        beforeOperation();

        Long wireTtlSeconds = ttlSeconds == 0 ? null : ttlSeconds;

        boolean single;
        synchronized (stateLock) {
            single = ring == null;
        }

        if (single) {
            List<Connection.MultiEntry> entries;
            try {
                entries = multiSetChunked(
                        this::singleConnection,
                        namespace,
                        keys,
                        valueBytes,
                        wireTtlSeconds,
                        ignored -> null,
                        (position, lost) -> {});
            } catch (ChunkedFailure partial) {
                if (partial.nothingAnswered()) throw partial.cause;
                throw partialConnectionLostSetRaw(partial);
            }
            for (Connection.MultiEntry entry : entries) {
                if (entry.wrongNode()) throw new NanocachedException.WrongNode();
            }
            return;
        }

        try (WriteOrder.Call call = beginWrite(namespace, keys)) {
            MultiSetTracker tracker = new MultiSetTracker(call);
            try {
                setManyPasses(namespace, keys, valueBytes, wireTtlSeconds, tracker);
                tracker.settle(keys);
            } catch (NanocachedException failed) {
                tracker.settle(keys);
                throw failed;
            } finally {
                call.settle(true);
                // Issue #2308: what a replica refused goes to the owners the
                // refreshed list adds once the passes are over, whichever way
                // they ended, before the call returns or throws; detached legs
                // follow up on their own once they see the passes end.
                tracker.passesDone.complete(null);
                sendSetKeysToAddedOwners(
                        null,
                        namespace,
                        tracker.followedUp(tracker.replicaRefused),
                        keys,
                        valueBytes,
                        wireTtlSeconds,
                        tracker);
            }
        }
    }

    /**
     * The passes of a cluster setMany: the first over every key, a forced refresh and a second
     * over the keys whose primary did not store them, then the error for what is still unresolved.
     */
    private void setManyPasses(
            byte[] namespace, byte[][] keys, byte[][] valueBytes, Long wireTtlSeconds, MultiSetTracker tracker) {
        List<Integer> retry = multiSetPass(namespace, keys, valueBytes, wireTtlSeconds, null, tracker);
        if (retry.isEmpty()) return;
        maybeRefresh(true);
        retry = multiSetPass(namespace, keys, valueBytes, wireTtlSeconds, retry, tracker);
        if (retry.isEmpty()) return;
        // A key is still unresolved after the retry pass. Only a real `W`
        // from its primary is a wrong-node outcome; a primary that could
        // not be reached at the connection level on both passes (the
        // leg's connection closed or timed out, no `W` ever received) is
        // a connection failure and is reported as one, with the
        // positions whose primary did acknowledge attached — a caller
        // that reacts to WrongNode by refreshing and retrying must not
        // do that for a dead node, and one that logs the message must
        // not be told the node answered.
        for (int idx : retry) {
            if (!tracker.primaryUnreachable.contains(idx)) throw new NanocachedException.WrongNode();
        }
        NanocachedException cause = tracker.lostReplyBehind(tracker.lastPrimaryFailure.get(), retry);
        if (cause == null) {
            cause = new NanocachedException.ConnectionLost("nanocached: no owner is reachable for these keys", null);
        }
        List<Integer> succeeded = new ArrayList<>(tracker.primaryAcknowledged);
        Collections.sort(succeeded);
        throw new NanocachedException.PartialConnectionLostSetRaw(cause.getMessage(), cause, succeeded);
    }

    /**
     * What one {@link #setManyBytes(byte[], byte[][], byte[][], long)} call learns across its two
     * {@link #multiSetPass} passes. {@code acknowledged} records, per position, every owner (by
     * name) that answered {@code S} for it, so the retry pass sends a position only to the owners
     * that have not acknowledged it yet — a key whose primary leg failed used to be re-sent to
     * every owner after the refresh, including a replica that had already stored it, which was
     * duplicate traffic and a chance to re-apply an older value over a newer concurrent write.
     * {@code primaryUnreachable} holds the positions whose primary leg's latest outcome was a
     * connection failure rather than a {@code W}; {@code primaryAcknowledged} the positions whose
     * primary stored them. Legs run concurrently, so every member is thread-safe.
     */
    private static final class MultiSetTracker extends BatchFollowUp {
        MultiSetTracker(WriteOrder.Call call) {
            super(call);
        }

        final Map<Integer, Set<String>> acknowledged = new ConcurrentHashMap<>();
        final Set<Integer> primaryUnreachable = ConcurrentHashMap.newKeySet();
        final Set<Integer> primaryAcknowledged = ConcurrentHashMap.newKeySet();
        final AtomicReference<NanocachedException> lastPrimaryFailure = new AtomicReference<>();

        boolean isAcknowledged(int idx, String owner) {
            Set<String> owners = acknowledged.get(idx);
            return owners != null && owners.contains(owner);
        }

        void acknowledge(int idx, String owner) {
            acknowledged
                    .computeIfAbsent(idx, ignored -> ConcurrentHashMap.newKeySet())
                    .add(owner);
        }

        /** The primary stored the key. */
        @Override
        boolean primaryAnswered(int idx) {
            return primaryAcknowledged.contains(idx);
        }

        @Override
        boolean mayHaveWritten(int idx) {
            return primaryAnswered(idx) || primaryLostReply.containsKey(idx);
        }
    }

    /**
     * Builds {@link NanocachedException.PartialConnectionLostSetRaw} from a {@link
     * ChunkedFailure} escaping single-mode {@link #multiSetChunked} (issue #411): every
     * position the chunk(s) before the failure actually confirmed stored ({@code entry.ok()}) goes
     * into {@code succeededIndices} — a position whose chunk never even ran ({@code null}) or that
     * came back {@code W} isn't "succeeded", so it's left out.
     */
    private NanocachedException.PartialConnectionLostSetRaw partialConnectionLostSetRaw(ChunkedFailure failure) {
        List<Integer> succeeded = new ArrayList<>();
        List<Connection.MultiEntry> entries = failure.partialEntries;
        for (int i = 0; i < entries.size(); i++) {
            Connection.MultiEntry entry = entries.get(i);
            if (entry != null && entry.ok()) succeeded.add(i);
        }
        return new NanocachedException.PartialConnectionLostSetRaw(
                failure.cause.getMessage(), failure.cause, succeeded);
    }

    /**
     * {@link #multiGetChunked}'s write-side twin: one or more {@code o} sub-frames against whatever
     * {@code connectionFor} resolves to, split the same way by both {@link #MAX_BATCH_KEYS} keys
     * and {@link #MAX_REQUEST_BYTES} of cumulative wire size (issue #222) — a batch of individually
     * valid (per {@link #validateKeyAndValue}) pairs can't sum past the server's MAX_REQUEST_SIZE
     * frame cap. A single pair always fits one sub-frame by itself.
     */
    private List<Connection.MultiEntry> multiSetChunked(
            java.util.function.Supplier<Connection> connectionFor,
            byte[] namespace,
            byte[][] keys,
            byte[][] values,
            Long ttlSeconds,
            WriteOrder.Admission admission,
            BiConsumer<Integer, NanocachedException.ConnectionLost> onLostReply)
            throws ChunkedFailure {
        List<Connection.MultiEntry> entries = new ArrayList<>(Collections.nCopies(keys.length, null));
        int start = 0;
        while (start < keys.length) {
            int end = multiSetChunkEnd(namespace.length, keys, values, start);
            List<Integer> positions = withoutOvertaken(keys, start, end, admission, entries);
            if (positions.isEmpty()) {
                start = end;
                continue;
            }
            byte[][] keyChunk = pick(keys, positions);
            byte[][] valueChunk = pick(values, positions);
            List<Connection.MultiEntry> chunkEntries;
            try {
                chunkEntries = applyReconnecting(
                        connectionFor,
                        notingLostReply(
                                connection -> connection.multiSet(
                                        namespace, keyChunk, valueChunk, ttlSeconds, admission.check(keyChunk)),
                                lost -> positions.forEach(position -> onLostReply.accept(position, lost))));
            } catch (NanocachedException failure) {
                throw new ChunkedFailure(entries, failure, 0);
            } catch (WriteOrder.NotAdmitted refused) {
                if (positions.stream().noneMatch(position -> admission.overtaken(keys[position]))) return entries;
                continue;
            }
            for (int i = 0; i < positions.size(); i++) {
                entries.set(positions.get(i), chunkEntries.get(i));
            }
            start = end;
        }
        return entries;
    }

    private static List<Integer> withoutOvertaken(
            byte[][] keys, int start, int end, WriteOrder.Admission admission, List<Connection.MultiEntry> entries) {
        List<Integer> positions = new ArrayList<>(end - start);
        for (int position = start; position < end; position++) {
            if (admission.overtaken(keys[position])) {
                entries.set(position, Connection.MultiEntry.ofStored());
            } else {
                positions.add(position);
            }
        }
        return positions;
    }

    private static byte[][] pick(byte[][] items, List<Integer> positions) {
        return positions.stream().map(position -> items[position]).toArray(byte[][]::new);
    }

    /**
     * {@code multiSetChunked}'s byte-budgeted chunk boundary — {@link #multiGetChunkEnd}'s
     * write-side twin: grows {@code end} past {@code start} while the next pair keeps the chunk
     * under {@link #MAX_BATCH_KEYS} keys and keeps the {@code o} frame {@code
     * Connection.buildMultiSetFrame} would build for {@code keys[start..end)}/{@code
     * values[start..end)} — namespace once, plus each pair's body bytes and its {@code " <key-len>
     * <value-len>"} header fields ({@link #multiSetEntryWireBytes}) — under {@link
     * #MAX_REQUEST_BYTES}. Always advances by at least one pair: a single pair's own contribution
     * can never overflow the budget on its own (see {@link #validateKeyAndValue}). The shared TTL
     * field (at most one {@code " <ttl>"}, present or not for the whole frame) isn't tracked per
     * entry — its handful of bytes are covered by {@link #MAX_REQUEST_BYTES}'s existing 256-byte
     * headroom below the server's actual 1 MiB cap.
     */
    private static int multiSetChunkEnd(int namespaceLength, byte[][] keys, byte[][] values, int start) {
        int end = start + 1;
        long frameBytes = namespaceLength + multiSetEntryWireBytes(keys[start], values[start]);
        int maxKeys = maxKeysPerNamespaceChunk(namespaceLength);
        while (end < keys.length && end - start < maxKeys) {
            long next = frameBytes + multiSetEntryWireBytes(keys[end], values[end]);
            if (next > MAX_REQUEST_BYTES) break;
            frameBytes = next;
            end++;
        }
        return end;
    }

    /**
     * One pair's contribution to an {@code o} frame's wire size: its key and value body bytes plus
     * the {@code " <key-len> <value-len>"} header fields {@code Connection.buildMultiSetFrame}
     * writes for it (see {@link #decimalDigits}).
     */
    private static long multiSetEntryWireBytes(byte[] key, byte[] value) {
        return key.length + value.length + 2L + decimalDigits(key.length) + decimalDigits(value.length);
    }

    /**
     * One owner's key/isPrimary membership across one {@link #multiSetPass} call — see that
     * method's own doc comment for why a key can appear here with {@code isPrimary} false: the same
     * node can be primary for one key in the batch and a replica for another.
     */
    private static final class OwnerBatch {
        final List<Integer> indices = new ArrayList<>();
        final List<Boolean> isPrimary = new ArrayList<>();
    }

    /**
     * One pass of {@link #setManyBytes(byte[], byte[][], byte[][], long)}'s cluster routing: for
     * every key still needing resolution (every key, when {@code retryIndices} is {@code null}, or
     * just what a previous pass left unresolved), build one sub-batch per <b>owner name across
     * every rank</b> — not just primaries, unlike {@link #multiGetPass} — because within one batch
     * the same node can be primary for one key and a replica for another; each owner therefore gets
     * exactly one {@code o} sub-frame covering every key it holds in any role. Only a leg's
     * <em>primary</em> keys can end up in the returned retry list; a leg's replica-held keys are
     * logged-and-swallowed into {@link #replicaWriteFailures} instead, mirroring {@link #write}'s
     * stance for single-key set. A leg that is a pure replica for every key it holds is eligible
     * for {@code fireAndForgetReplicas}, exactly like a single-key replica write — see {@link
     * #runMultiSetLeg}.
     */
    private List<Integer> multiSetPass(
            byte[] namespace,
            byte[][] keyBytes,
            byte[][] valueBytes,
            Long ttlSeconds,
            List<Integer> retryIndices,
            MultiSetTracker tracker) {
        List<Integer> indices = retryIndices;
        if (indices == null) {
            indices = new ArrayList<>(keyBytes.length);
            for (int i = 0; i < keyBytes.length; i++) indices.add(i);
        }

        Map<String, OwnerBatch> owners = new LinkedHashMap<>();
        List<Integer> retry = Collections.synchronizedList(new ArrayList<>());
        for (int idx : indices) {
            List<String> names = ownerNames(namespace, keyBytes[idx]);
            if (names.isEmpty()) {
                retry.add(idx);
                continue;
            }
            for (int rank = 0; rank < names.size(); rank++) {
                // An owner that already stored this position on the
                // previous pass is not sent it again (see MultiSetTracker).
                if (tracker.isAcknowledged(idx, names.get(rank))) {
                    // Issue #2173: if the refresh between the passes made
                    // this owner the key's primary (the old primary left
                    // the roster), the key is stored on its primary now
                    // and is reported so; the earlier pass recorded the
                    // acknowledgement as a replica's.
                    if (rank == 0) tracker.primaryAcknowledged.add(idx);
                    continue;
                }
                OwnerBatch batch = owners.computeIfAbsent(names.get(rank), name -> new OwnerBatch());
                batch.indices.add(idx);
                batch.isPrimary.add(rank == 0);
                tracker.markSent(idx, names.get(rank));
            }
        }

        List<CompletableFuture<Void>> legs = new ArrayList<>();
        for (Map.Entry<String, OwnerBatch> ownerEntry : owners.entrySet()) {
            String name = ownerEntry.getKey();
            OwnerBatch batch = ownerEntry.getValue();

            boolean pureReplica = !batch.isPrimary.contains(Boolean.TRUE);
            // Fire-and-forget replica writes: with fireAndForgetReplicas, up to
            // maxInFlightBackgroundReplicaWrites legs run in the
            // background instead of being waited for below — mirrors
            // write()'s own fire-and-forget branch exactly, including its
            // close()-race fallbacks.
            if (fireAndForgetReplicas && pureReplica && backgroundReplicaWritePermits.tryAcquire()) {
                // issue #326: valueBytes[idx] may still be the caller's own
                // array when compress is off (Compression#compressValue always
                // allocates fresh — see set()'s matching comment — so this copy
                // is skipped when compress is on). This leg's runMultiSetLeg
                // call doesn't happen until the background executor actually
                // runs it, which can be well after setManyBytes() has already
                // returned to a caller that reuses/mutates one of its value
                // arrays in place — so hand it a defensively-copied array
                // instead of the shared, still-mutable one. Only the entries
                // this leg actually touches are copied, not the whole batch.
                byte[][] backgroundValues = compress ? valueBytes : copyValuesForBackground(valueBytes, batch.indices);
                // Issue #1199: the leg frames the keys and the namespace
                // only once it runs, so copy those too (the keys this leg
                // touches; a Map-based call built its own key arrays, a
                // positional byte[][] call hands us the caller's).
                byte[][] backgroundKeys = copyValuesForBackground(keyBytes, batch.indices);
                byte[] backgroundNamespace = namespace.clone();
                // Its outcome is never waited for, so it records nothing
                // in the tracker: the retry pass (if any) sends this
                // owner its positions again, as before. What it refused
                // (issue #2308) it follows up itself once the passes are
                // over, so its claim sees what the retry pass sent.
                BackgroundSlot slot = new BackgroundSlot();
                Runnable backgroundLeg = () -> {
                    List<Integer> refused = runMultiSetLeg(
                            backgroundNamespace,
                            name,
                            batch,
                            backgroundKeys,
                            backgroundValues,
                            ttlSeconds,
                            retry,
                            null,
                            tracker.call);
                    if (refused.isEmpty()) return;
                    if (!settledUnlessClosing(tracker.passesDone)) return;
                    sendSetKeysToAddedOwners(
                            slot,
                            backgroundNamespace,
                            tracker.followedUp(refused),
                            backgroundKeys,
                            backgroundValues,
                            ttlSeconds,
                            tracker);
                };
                tracker.call.retain();
                try {
                    CompletableFuture.runAsync(backgroundLeg, backgroundLegs).whenComplete((ignoredResult, error) -> {
                        tracker.call.release();
                        slot.free();
                        reportBackgroundWriteBug(error);
                    });
                } catch (RejectedExecutionException rejected) {
                    tracker.call.release();
                    slot.free();
                    // Inline, during the pass: it must not wait for the
                    // passes to end, so what it refused is followed up with
                    // the awaited legs' (issue #2308).
                    tracker.replicaRefused.addAll(runMultiSetLeg(
                            backgroundNamespace,
                            name,
                            batch,
                            backgroundKeys,
                            backgroundValues,
                            ttlSeconds,
                            retry,
                            null,
                            tracker.call));
                }
                continue;
            }

            Runnable leg = () -> tracker.replicaRefused.addAll(runMultiSetLeg(
                    namespace, name, batch, keyBytes, valueBytes, ttlSeconds, retry, tracker, tracker.call));
            legs.add(submitReplicaWrite(leg));
        }

        // Always drain every leg, even after one has already failed —
        // same stance multiGetPass takes (issue #230); see
        // drainLegsKeepingFirstBug's own doc comment for issue #233.
        RuntimeException legBug = drainLegsKeepingFirstBug(legs);
        if (legBug != null) throw legBug;
        return retry;
    }

    /**
     * Drains every leg in {@code legs}, keeping only the <em>first</em> bug to rethrow to the
     * caller and reporting every additional leg's bug via {@link #reportBackgroundWriteBug} instead
     * of discarding it — the shared stance {@link #multiGetPass}, {@link #multiSetPass}, and {@link
     * #clearFanOutOnce} all take (issue #230; {@link #multiGetPass} used to have its own duplicate
     * equivalent loop, folded into this shared helper as part of issue #277's submitReplicaWrite
     * routing). Issue #233: both callers used to just overwrite a single tracked bug on every
     * failing leg in turn, so only the LAST leg's bug ever reached the caller and every earlier one
     * vanished without even being counted. Package-private rather than private so a test can drive
     * it directly with synthetic legs, without needing a real bug to escape a network round trip
     * (every protocol-level failure this SDK produces is already wrapped as a {@link
     * NanocachedException} and caught well before here — a genuine, uncaught bug is by definition
     * not reproducible that way).
     *
     * <p>One deliberate exception to that: {@link #runMultiGetLeg} lets a {@link
     * NanocachedException.DecompressionFailed} from {@link #decompressForBatch} escape uncaught by
     * design, and since every owner's leg runs concurrently, more than one leg can trip it at once
     * (the same shared decompression-budget check, tripped by multiple legs racing past it
     * together). Only the first such bug reaching here is a real signal — it's already the one this
     * method rethrows to the caller, aborting the whole batch — so any further one is a redundant
     * echo of the same client-side condition, not an independent programming bug, and reporting it
     * via {@link #reportBackgroundWriteBug} would violate that counter's own documented invariant
     * (issue #413). It's dropped instead. Returns the first bug, or {@code null} if every leg
     * succeeded.
     */
    RuntimeException drainLegsKeepingFirstBug(List<CompletableFuture<Void>> legs) {
        Throwable legBug = null;
        for (CompletableFuture<Void> pending : legs) {
            try {
                pending.join();
            } catch (CompletionException wrapped) {
                Throwable bug = unwrapReplicaBug(wrapped);
                if (legBug == null) {
                    legBug = bug;
                } else if (!(bug instanceof NanocachedException.DecompressionFailed)) {
                    reportBackgroundWriteBug(bug);
                }
            }
        }
        // An Error (OutOfMemoryError, LinkageError, AssertionError) is thrown
        // as itself, after every leg has been drained — issue #1215.
        return asRuntimeOrThrowError(legBug);
    }

    /**
     * Dispatches one owner's {@code o} sub-batch (via {@link #multiSetChunked}) and applies its
     * result to {@code retry}/{@link #replicaWriteFailures}: only primary-held keys can end up
     * appended to {@code retry}; every replica-held key's failure or {@code W} is counted in {@link
     * #replicaWriteFailures} instead, mirroring {@link #write}'s own stance for single-key set. A
     * connection-level failure for the whole leg is treated the same way, key by key, since the
     * SAME sub-frame can carry both primary- and replica-held keys and a transport failure doesn't
     * distinguish between them. {@code retry} must already be a thread-safe list — this runs
     * concurrently with every other owner's leg.
     *
     * <p>Issue #411: when this leg's own batch needed more than one {@code o} sub-frame (batch
     * chunking) and a chunk after the first hit a connection failure, only the positions that chunk
     * (and any chunk after it) never got an answer for are "failed" — a position an earlier,
     * already-succeeded chunk confirmed stored must not also be counted, or {@link
     * #replicaWriteFailures} overcounts and a primary key that already landed gets uselessly resent
     * on the next pass. {@link #applyLegOutcome} is shared by both the total-failure branch below
     * (every position unresolved) and the chunked-partial-failure branch (only the positions past
     * the failure point).
     */

    /**
     * Issue #326: builds a defensively-copied {@code valueBytes} for a fire-and-forget {@link
     * #multiSetPass} leg that goes to the background — copies only the entries {@code indices}
     * (this leg's own {@link OwnerBatch#indices}) actually reads, leaving every other slot {@code
     * null} since {@link #runMultiSetLeg} never looks at them. Only called for values when {@code
     * compress} is off for the whole batch (see the caller) — when it's on, every element is
     * already a fresh array from {@link Compression#compressValue} and needs no copy. Also used for
     * the key arrays (issue #1199), which are never compressed and so always need the copy.
     */
    private static byte[][] copyValuesForBackground(byte[][] valueBytes, List<Integer> indices) {
        byte[][] copy = new byte[valueBytes.length][];
        for (int idx : indices) {
            byte[] value = valueBytes[idx];
            copy[idx] = Arrays.copyOf(value, value.length);
        }
        return copy;
    }

    private List<Integer> runMultiSetLeg(
            byte[] namespace,
            String name,
            OwnerBatch batch,
            byte[][] keyBytes,
            byte[][] valueBytes,
            Long ttlSeconds,
            List<Integer> retry,
            MultiSetTracker tracker,
            WriteOrder.Call call) {
        byte[][] groupKeys = new byte[batch.indices.size()][];
        byte[][] groupValues = new byte[batch.indices.size()][];
        for (int i = 0; i < batch.indices.size(); i++) {
            int idx = batch.indices.get(i);
            groupKeys[i] = keyBytes[idx];
            groupValues[i] = valueBytes[idx];
        }

        List<Connection.MultiEntry> entries;
        try {
            entries = multiSetChunked(
                    () -> memberConnection(name),
                    namespace,
                    groupKeys,
                    groupValues,
                    ttlSeconds,
                    call.batchLegTo(name),
                    (position, lost) -> {
                        if (tracker != null && batch.isPrimary.get(position)) {
                            tracker.primaryLostReply.put(batch.indices.get(position), lost);
                        }
                    });
        } catch (ChunkedFailure partial) {
            return applyLegOutcome(name, batch, partial.partialEntries, partial.cause, retry, tracker);
        }

        return applyLegOutcome(name, batch, entries, null, retry, tracker);
    }

    /**
     * Shared by {@link #runMultiSetLeg}'s three outcomes (a clean multi-set reply, a total
     * connection failure, and issue #411's chunked partial failure): a {@code null} entry (every
     * position, on a total failure; only the positions from the failing chunk onward, on a partial
     * one) is treated exactly like a {@code W} — unresolved. Only a primary-held unresolved
     * position is appended to {@code retry}; a replica-held one is counted into {@link
     * #replicaWriteFailures} instead — see {@link #runMultiSetLeg}'s own doc comment. A position
     * with a real {@code entry.ok()} answer is recorded as acknowledged by this owner in {@code
     * tracker} (when there is one — a fire-and-forget leg passes {@code null}) so the retry pass
     * skips it, and is otherwise left alone: it already succeeded.
     *
     * <p>Returns the replica-held positions this owner answered {@code W} for (issue #2308), for
     * the caller's follow-up. A connection failure ({@code failure}, {@code null} on a clean reply)
     * is not a refusal unless the list has since dropped the owner (issue #2332): then the
     * positions it left unanswered, chunks never sent included, are returned too.
     */
    private List<Integer> applyLegOutcome(
            String owner,
            OwnerBatch batch,
            List<Connection.MultiEntry> entries,
            NanocachedException failure,
            List<Integer> retry,
            MultiSetTracker tracker) {
        List<Integer> refused = new ArrayList<>();
        boolean departed = failure != null && leftTheList(owner, failure);
        for (int i = 0; i < batch.indices.size(); i++) {
            Connection.MultiEntry entry = entries.get(i);
            int idx = batch.indices.get(i);
            boolean primary = batch.isPrimary.get(i);
            boolean unresolved = entry == null || entry.wrongNode();
            if (!unresolved) {
                if (tracker != null) {
                    tracker.acknowledge(idx, owner);
                    if (primary) tracker.primaryAcknowledged.add(idx);
                }
                continue;
            }
            if (primary) {
                if (tracker != null) {
                    if (entry == null) {
                        tracker.primaryUnreachable.add(idx);
                        tracker.lastPrimaryFailure.set(failure);
                    } else {
                        tracker.primaryUnreachable.remove(idx);
                    }
                }
                retry.add(idx);
            } else {
                replicaWriteFailures.incrementAndGet();
                if (entry != null || departed) refused.add(idx);
            }
        }
        return refused;
    }

    // INCR/DECR (issue #129): as volatile as set — LRU eviction and TTL
    // expiry reclaim an incremented value exactly like any other entry,
    // so this is for rate limiting/approximate counters, never durable
    // counts. Unlike a missing key on get (an empty Optional carrying no
    // further meaning), INCR's own "not found" is a real protocol answer
    // (`N`, distinct from "not numeric" (`T`)), so it gets the same
    // empty-on-miss convention getBytes' Optional already uses rather
    // than throwing — OptionalLong is that convention's long-typed
    // counterpart. `decr` is never a separate wire op — see {@link
    // #decr(byte[], long)}.
    //
    // AT-LEAST-ONCE CAVEAT (issue #225): incr/decr is not idempotent, so
    // unlike get/set/delete it is never blindly replayed after a
    // connection failure. If the primary applies the increment but the
    // connection drops before its reply arrives, this throws
    // NanocachedException.ConnectionLost — leaving the caller unable to
    // tell "definitely not applied" from "applied, but the ack was lost"
    // — rather than silently resending the delta and risking a double
    // increment. A redial-and-retry only ever happens when the request
    // never reached the wire in the first place (e.g. the connection was
    // already dead from an idle timeout), which is always safe.

    public OptionalLong incr(String key, long delta) {
        return incr(utf8(key, "key"), delta);
    }

    /** As {@link #incr(String, long)} with a delta of 1. */
    public OptionalLong incr(String key) {
        return incr(key, 1L);
    }

    /**
     * @throws NanocachedException.CompressionIncompatible if this client was built with {@code
     *     compress} enabled (issue #321) — see {@link #incr(byte[], byte[], long)}
     */
    public OptionalLong incr(byte[] key, long delta) {
        return incr(EMPTY_NAMESPACE, key, delta);
    }

    /** As {@link #incr(byte[], long)} with a delta of 1. */
    public OptionalLong incr(byte[] key) {
        return incr(key, 1L);
    }

    public OptionalLong decr(String key, long delta) {
        return decr(utf8(key, "key"), delta);
    }

    /** As {@link #decr(String, long)} with an amount of 1. */
    public OptionalLong decr(String key) {
        return decr(key, 1L);
    }

    /**
     * Sends the exact same {@code i} op as {@link #incr(byte[], long)} with the delta negated —
     * there is no separate decrement opcode on the wire (see {@link Connection#incr}). {@code
     * delta} is the (non-negative in spirit, but unchecked beyond this) amount to subtract; {@code
     * Long.MIN_VALUE} is rejected since two's complement has no positive value to negate it to. Not
     * idempotent — see this section's own doc comment (issue #225) for the at-least-once caveat on
     * a lost reply.
     */
    public OptionalLong decr(byte[] key, long delta) {
        if (delta == Long.MIN_VALUE) {
            throw new IllegalArgumentException(
                    "nanocached: decr delta must not be Long.MIN_VALUE (has no positive negation)");
        }
        return incr(key, -delta);
    }

    /** As {@link #decr(byte[], long)} with an amount of 1. */
    public OptionalLong decr(byte[] key) {
        return decr(key, 1L);
    }

    /**
     * The namespaced counterpart of every incr/decr overload above (issue #105-style scoping
     * applied to issue #129) — see {@link #namespace}. {@code namespace} empty is exactly the
     * un-namespaced form: INCR always carries an explicit namespace length on the wire (0 meaning
     * default), so — unlike {@code get}/{@code set}/{@code delete} — there is no separate legacy
     * frame to fall back to; this is simply the one and only frame shape.
     *
     * <p>Incompatible with value compression (issue #321): a client constructed with {@code
     * compress} enabled rejects every incr/decr call here, before any I/O, rather than write an
     * unmarked counter result a compress-enabled {@code get} can't decompress. See {@link
     * NanocachedException.CompressionIncompatible}.
     *
     * @throws NanocachedException.CompressionIncompatible if this client was built with {@code
     *     compress} enabled
     */
    OptionalLong incr(byte[] namespace, byte[] key, long delta) {
        if (compress) {
            throw new NanocachedException.CompressionIncompatible();
        }
        validateKey(namespace, key);
        beforeOperationOnFreshList();
        Connection.IncrResult result = tracked(
                beginWrite(namespace, key),
                call -> withWrongNodeRetry(() -> incrPrimaryThenReplicate(call, namespace, key, delta), false));
        return result == null ? OptionalLong.empty() : OptionalLong.of(result.value());
    }

    // ── Compare-and-set (issue #141) ─────────────────────────────────
    // k/x — see docs/protocol.html#cas. A condition mismatch is a normal
    // `false` return, never an exception, exactly like delete() returning
    // false for a miss; genuine errors (connection failure, exhausted
    // W-retries, etc.) still throw NanocachedException as usual.
    //
    // NOT A DISTRIBUTED LOCK: LRU eviction reclaims a CAS-written key
    // exactly as it would after a plain set, CAS or not — a key used as a
    // lock (putIfAbsent to acquire, a TTL to release) can be silently
    // double-acquired if it's evicted under memory pressure between one
    // caller's acquire and its release. k/x are atomic against concurrent
    // requests on the node that owns the key, the same guarantee INCR
    // makes and no stronger.
    //
    // AT-LEAST-ONCE CAVEAT (issue #225): none of putIfAbsent/
    // replaceIfPresent/replace/deleteIfMatches is idempotent, so — unlike
    // get/set/delete — none is blindly replayed after a connection
    // failure. If the primary applies the store/delete but the connection
    // drops before its reply arrives, these throw
    // NanocachedException.ConnectionLost instead of resending the
    // request: a blind resend of `k`/`x` after a lost reply would
    // re-evaluate <cond> against the value it just wrote, almost always
    // reporting an already-succeeded op as a mismatch (`false`). A
    // redial-and-retry only ever happens when the request never reached
    // the wire in the first place (e.g. the connection was already dead
    // from an idle timeout), which is always safe.

    public boolean putIfAbsent(String key, String value) {
        return putIfAbsent(key, value, 0L);
    }

    public boolean putIfAbsent(String key, String value, long ttlSeconds) {
        return putIfAbsent(utf8(key, "key"), utf8(value, "value"), ttlSeconds);
    }

    public boolean putIfAbsent(byte[] key, byte[] value) {
        return putIfAbsent(key, value, 0L);
    }

    /**
     * Stores {@code value} at {@code key} only if the key is currently absent — including lazily
     * expired — the {@code A}-conditioned {@code k} ({@code add}/{@code putIfAbsent}). Returns
     * whether it was stored: {@code false} means the key already existed and nothing changed.
     * {@code ttlSeconds == 0} means no expiry, same as {@link #set(byte[], byte[], long)}. See this
     * section's own doc comment for why this is not a distributed lock, and for the at-least-once
     * caveat (issue #225) on a lost reply — not idempotent, so never blindly retried after a
     * connection failure.
     */
    public boolean putIfAbsent(byte[] key, byte[] value, long ttlSeconds) {
        return putIfAbsent(EMPTY_NAMESPACE, key, value, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #putIfAbsent(byte[], byte[], long)} (issue #105-style
     * scoping applied to issue #141) — see {@link #namespace}.
     */
    boolean putIfAbsent(byte[] namespace, byte[] key, byte[] value, long ttlSeconds) {
        return cas(namespace, key, value, ttlSeconds, CAS_ABSENT);
    }

    public boolean replaceIfPresent(String key, String value) {
        return replaceIfPresent(key, value, 0L);
    }

    public boolean replaceIfPresent(String key, String value, long ttlSeconds) {
        return replaceIfPresent(utf8(key, "key"), utf8(value, "value"), ttlSeconds);
    }

    public boolean replaceIfPresent(byte[] key, byte[] value) {
        return replaceIfPresent(key, value, 0L);
    }

    /**
     * Stores {@code value} at {@code key} only if the key currently holds any (unexpired) value,
     * whatever it is — the {@code P}-conditioned {@code k}, the two-argument {@code replace(key,
     * value)}. Returns whether it was stored: {@code false} means the key was absent and nothing
     * changed. {@code ttlSeconds == 0} means no expiry. Not idempotent — see this section's own doc
     * comment for the at-least-once caveat (issue #225) on a lost reply.
     */
    public boolean replaceIfPresent(byte[] key, byte[] value, long ttlSeconds) {
        return replaceIfPresent(EMPTY_NAMESPACE, key, value, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #replaceIfPresent(byte[], byte[], long)} (issue #141) —
     * see {@link #namespace}.
     */
    boolean replaceIfPresent(byte[] namespace, byte[] key, byte[] value, long ttlSeconds) {
        return cas(namespace, key, value, ttlSeconds, CAS_PRESENT);
    }

    public boolean replace(String key, String token, String newValue) {
        return replace(key, token, newValue, 0L);
    }

    public boolean replace(String key, String token, String newValue, long ttlSeconds) {
        return replace(utf8(key, "key"), token, utf8(newValue, "value"), ttlSeconds);
    }

    public boolean replace(byte[] key, String token, byte[] newValue) {
        return replace(key, token, newValue, 0L);
    }

    /**
     * Stores {@code newValue} at {@code key} only if the key currently holds an unexpired value
     * whose {@link #contentDigest} equals {@code token} exactly — the digest-conditioned {@code k},
     * the three-argument {@code replace(key, old, new)}. Returns whether it was stored: {@code
     * false} means the stored value's digest didn't match (including if the key was absent) and
     * nothing changed. {@code ttlSeconds == 0} means no expiry.
     *
     * <p>{@code token} is normally taken from a real prior read ({@link #getWithToken}) — that path
     * is always correct. A token instead reconstructed by re-serializing/re-compressing a value the
     * caller already holds is <em>content</em>-based CAS's version of memcached's own value-based
     * CAS hazard: it's only correct if that reconstruction produces byte-identical output to what
     * the server actually stores — true within one client sharing one serializer/compressor, not
     * guaranteed across languages with client-side compression enabled.
     *
     * <p>Not idempotent — see this section's own doc comment for the at-least-once caveat (issue
     * #225) on a lost reply.
     *
     * @throws IllegalArgumentException if {@code token} isn't a well-formed 32-character lowercase
     *     hex digest
     */
    public boolean replace(byte[] key, String token, byte[] newValue, long ttlSeconds) {
        return replace(EMPTY_NAMESPACE, key, token, newValue, ttlSeconds);
    }

    /**
     * The namespaced counterpart of {@link #replace(byte[], String, byte[], long)} (issue #141) —
     * see {@link #namespace}.
     */
    boolean replace(byte[] namespace, byte[] key, String token, byte[] newValue, long ttlSeconds) {
        validateToken(token);
        return cas(namespace, key, newValue, ttlSeconds, token);
    }

    /**
     * Shared validation/dispatch for {@link #putIfAbsent}/{@link #replaceIfPresent}/{@link
     * #replace} — {@code cond} is {@link #CAS_ABSENT}, {@link #CAS_PRESENT}, or (already validated
     * by {@link #replace}) a digest. Mirrors {@link #set(byte[], byte[], byte[], long)}'s own
     * ttl/size validation and {@code withWrongNodeRetry} wrapping.
     */
    private boolean cas(byte[] namespace, byte[] key, byte[] value, long ttlSeconds, String cond) {
        if (ttlSeconds < 0) {
            throw new IllegalArgumentException("nanocached: ttlSeconds must be non-negative, got " + ttlSeconds);
        }
        validateKeyAndValue(namespace, key, value);
        beforeOperationOnFreshList();
        // Correctness (issue #141): a new value written via `k` must go
        // through the exact same compression pipeline set() already uses
        // — writing raw uncompressed bytes here would make a subsequent
        // plain get() from any compress-enabled client fail to
        // decompress it.
        byte[] outgoing = compress ? Compression.compressValue(value, compressionThreshold) : value;
        Long wireTtlSeconds = ttlSeconds == 0 ? null : ttlSeconds;
        return tracked(
                beginWrite(namespace, key),
                call -> withWrongNodeRetry(
                        () -> casPrimaryThenReplicate(call, namespace, key, outgoing, wireTtlSeconds, cond), false));
    }

    public boolean deleteIfMatches(String key, String token) {
        return deleteIfMatches(utf8(key, "key"), token);
    }

    /**
     * Removes {@code key} only if its current stored value's {@link #contentDigest} equals {@code
     * token} exactly — the two-argument {@code remove(key, old)}. Returns whether it was removed:
     * {@code false} means a mismatch or a missing key, not an exception. See {@link
     * #replace(byte[], String, byte[], long)}'s doc for the same token-reconstruction caveat, and
     * the CAS section's own doc comment for the at-least-once caveat (issue #225) on a lost reply —
     * not idempotent, so never blindly retried after a connection failure.
     *
     * @throws IllegalArgumentException if {@code token} isn't a well-formed 32-character lowercase
     *     hex digest
     */
    public boolean deleteIfMatches(byte[] key, String token) {
        return deleteIfMatches(EMPTY_NAMESPACE, key, token);
    }

    /**
     * The namespaced counterpart of {@link #deleteIfMatches(byte[], String)} (issue #141) — see
     * {@link #namespace}.
     */
    boolean deleteIfMatches(byte[] namespace, byte[] key, String token) {
        validateToken(token);
        validateKey(namespace, key);
        beforeOperationOnFreshList();
        return tracked(
                beginWrite(namespace, key),
                call -> withWrongNodeRetry(() -> casDeletePrimaryThenReplicate(call, namespace, key, token), false));
    }

    /**
     * CLEAR (issue #106): flushes every namespace, the default one included, on every node in this
     * client's current node list — a single sub-map drop per node, not key-addressed
     * (protocol.html: "c / F — clear a namespace, flush everything"), so there is no owner ranking
     * to consult and no {@code W} to react to; the same {@code F} frame goes to every node.
     * Succeeds only once every node has acked {@code C}: a node that failed (a dead connection, a
     * bad/missing ack, a timeout) gets one node-list refresh and one retry against the refreshed
     * list — the same refresh-and-retry path a {@code W}/dead primary get/set/delete uses (see
     * {@link #withWrongNodeRetry}) — so this never silently reports success on a partial clear: a
     * node still failing after that retry fails this call, naming it. The operation is idempotent,
     * so a caller that sees this throw can simply call it again.
     *
     * <p>Standalone (single-node) mode sends {@code F} to that one node.
     */
    public void clearAll() {
        beforeOperationOnFreshList();
        WriteOrder.Call call = tracksWrites() ? writes.beginClearAll() : WriteOrder.untracked();
        try {
            fanOutClear(call, null);
        } finally {
            call.close();
        }
    }

    /**
     * The namespaced counterpart of {@link #clearAll()} (issue #106) — see {@link #namespace} and
     * {@link Namespace#clear()}. An empty {@code namespace} clears the default namespace ({@code c
     * 0}) rather than every namespace — never rejected.
     */
    void clear(byte[] namespace) {
        validateNamespace(namespace);
        beforeOperationOnFreshList();
        WriteOrder.Call call = tracksWrites() ? writes.beginClear(namespace) : WriteOrder.untracked();
        try {
            fanOutClear(call, namespace);
        } finally {
            call.close();
        }
    }

    /**
     * Rejects an empty key or a (namespace, key) pair so large that {@code "G "}/{@code "D
     * "}/{@code "g "}/{@code "d "} plus the namespace and key alone would already risk tripping the
     * server's MAX_REQUEST_SIZE (audit finding J2; namespace bytes folded in for issue #105 — they
     * lead the body exactly like the key does, so they count toward the same frame-size risk) —
     * checked synchronously, before any connection is touched, mirroring {@link #set(byte[],
     * byte[], byte[], long)}'s ttlSeconds check. The namespace itself has no length limit beyond
     * this shared one (namespaces spec): there is no separate namespace-only cap.
     */
    /**
     * The UTF-8 encoding every {@code String} key, namespace and value overload in this class uses.
     * {@code String.getBytes(UTF_8)} silently replaces a lone surrogate (half of a UTF-16 pair with
     * no partner) with {@code '?'}, so {@code "x\uD800"} and {@code "x?"} would address the same
     * cache entry and a read under one key would return the other's value. Strings that are not
     * well-formed UTF-16 are rejected instead, the way every other caller mistake in this class is.
     */
    static byte[] utf8(String text, String what) {
        for (int i = 0, n = text.length(); i < n; i++) {
            char c = text.charAt(i);
            if (!Character.isSurrogate(c)) continue;
            if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(text.charAt(i + 1))) {
                i++;
                continue;
            }
            throw new IllegalArgumentException("nanocached: "
                    + what
                    + " is not well-formed UTF-16 (a lone surrogate "
                    + "at index "
                    + i
                    + " cannot be encoded as UTF-8)");
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void validateKey(byte[] namespace, byte[] key) {
        if (key.length == 0) {
            throw new IllegalArgumentException("nanocached: key must not be empty");
        }
        long total = (long) namespace.length + key.length;
        if (total > MAX_REQUEST_BYTES) {
            throw new IllegalArgumentException("nanocached: namespace ("
                    + namespace.length
                    + " bytes) + key ("
                    + key.length
                    + " bytes) = "
                    + total
                    + " bytes, which exceeds the "
                    + MAX_REQUEST_BYTES
                    + "-byte request limit (the server accepts requests of up to 1 MiB)");
        }
    }

    /**
     * As {@link #validateKey}, plus rejects a namespace+key+value triple too large for a single
     * {@code S}/{@code s} request to have any chance of fitting under the server's MAX_REQUEST_SIZE
     * (audit finding J2; namespace folded in for issue #105). Checked against the caller-supplied
     * value, before compression — compression only ever shrinks what actually goes on the wire, so
     * this is the conservative (never falsely permissive) side to check.
     */
    private static void validateKeyAndValue(byte[] namespace, byte[] key, byte[] value) {
        validateKey(namespace, key);
        long total = (long) namespace.length + key.length + value.length;
        if (total > MAX_REQUEST_BYTES) {
            throw new IllegalArgumentException("nanocached: namespace ("
                    + namespace.length
                    + " bytes) + key ("
                    + key.length
                    + " bytes) + value ("
                    + value.length
                    + " bytes) = "
                    + total
                    + " bytes, which exceeds the "
                    + MAX_REQUEST_BYTES
                    + "-byte request limit (the server accepts requests of up to 1 MiB)");
        }
    }

    /**
     * As {@link #validateKey}, but for {@link #clear(byte[])} (issue #106): no key is involved —
     * the namespace alone is the entire body of a {@code c} frame — so only it needs to stay clear
     * of the same MAX_REQUEST_BYTES headroom. {@link #clearAll()} needs no such check: an {@code F}
     * frame's body is always empty.
     */
    private static void validateNamespace(byte[] namespace) {
        if (namespace.length > MAX_REQUEST_BYTES) {
            throw new IllegalArgumentException("nanocached: namespace ("
                    + namespace.length
                    + " bytes) exceeds the "
                    + MAX_REQUEST_BYTES
                    + "-byte request limit (the server accepts requests of up to 1 MiB)");
        }
    }

    /**
     * Idempotent (later get/set/delete throw {@link NanocachedException.AlreadyClosed}), but a
     * second call warns to stderr — usually a sign the caller lost track of this instance's
     * lifecycle. A leg on the replica-writer pool (every leg of a batch call, and the replica legs
     * of a write without {@code fireAndForgetReplicas}) still waiting for a node when close() runs
     * fails instead of holding close() until its request timeout.
     */
    @Override
    public void close() {
        if (!closeCalled.compareAndSet(false, true)) {
            System.err.println("nanocached: close() called again on an already-closed client");
            return;
        }
        closed = true;
        closing.complete(null);
        if (keepAlive != null) {
            keepAlive.shutdownNow();
        }
        // Fire-and-forget replica writes: give background replica writes a chance to
        // finish before their connections are torn out from under them.
        // Acquiring every permit — rather than snapshotting the future
        // set — closes the registration race: a write() that passed its
        // closed check before this call can still be about to start a
        // background leg, and a snapshot taken in that window would miss
        // it. Once all permits are held here no new leg can start
        // (tryAcquire fails, so the leg falls back to the synchronous
        // path), and each permit is only released after its leg
        // completed, or after it has taken one of waitingFollowUpPermits
        // instead, acquired next. Bounded by the permit counts, so this is
        // a short wait in practice.
        if (backgroundReplicaWritePermits != null) {
            backgroundReplicaWritePermits.acquireUninterruptibly(backgroundReplicaWritePermitCount);
            waitingFollowUpPermits.acquireUninterruptibly(MAX_WAITING_FOLLOW_UPS);
        }
        // Hedged reads (issue #64): the losing leg of a hedge is never
        // cancelled (see Options.readHedgeAfter's doc for why), so it's
        // still running on hedgeLegs here — drain it exactly like the
        // background replica writes just above, before that pool is shut
        // down.
        drainHedgedReads();
        // Issue #500: every permit is held above, so no background leg is
        // running or queued here any more — this is teardown of idle
        // threads, bounded by the plain termination margin. The same for
        // the hedge legs, all drained just above.
        if (backgroundLegs != null) {
            backgroundLegs.shutdown();
            awaitTerminationQuietly(backgroundLegs);
        }
        if (hedgeLegs != null) {
            hedgeLegs.shutdown();
            awaitTerminationQuietly(hedgeLegs);
        }
        teardown();
        // After teardown(): a ping waiting for a node that does not answer
        // ignores shutdownNow()'s interrupt, and ends when its connection
        // closes.
        if (keepAlive != null) {
            awaitTerminationQuietly(keepAlive);
        }
        if (replicaWriters != null) {
            awaitTerminationQuietly(replicaWriters);
        }
    }

    /**
     * Blocks until every hedge leg still tracked in {@link #hedgedReads} (the losing legs of reads
     * that already returned via their winning leg) has finished, its outcome discarded either way.
     * Looped, not a single pass over one snapshot: a read racing this close() call can still
     * register a new leg after a snapshot was taken but before this method returns, so re-checking
     * until the set is genuinely empty keeps one from leaking past close() undrained. The emptiness
     * check is taken under {@link #hedgedReadsLock} (issue #91): {@link #close()} sets {@code
     * closed} before calling this, and {@link #startHedgeLeg} checks {@code closed} under the same
     * lock before registering, so once this observes the set empty while holding the lock no
     * further leg can be added — {@code startHedgeLeg} would see {@code closed} and throw. The
     * blocking {@code join()}s happen outside the lock so they never block a concurrent (doomed)
     * registration.
     */
    private void drainHedgedReads() {
        while (true) {
            List<CompletableFuture<?>> snapshot;
            synchronized (hedgedReadsLock) {
                if (hedgedReads.isEmpty()) {
                    return;
                }
                snapshot = List.copyOf(hedgedReads);
            }
            for (CompletableFuture<?> future : snapshot) {
                try {
                    future.join();
                } catch (RuntimeException ignored) {
                    // A losing leg's own failure (expected or a genuine
                    // bug) is irrelevant now — the read it belonged to
                    // already returned via its winning leg.
                }
            }
        }
    }

    // The thread-teardown margin for close()'s executor awaits — how long
    // to wait for an already-shutdown executor's worker threads to actually
    // finish exiting once the real work they were doing is accounted for,
    // without which close() could return (and teardown() tear the
    // connections out from under a task) before every task genuinely
    // stopped running (audit finding, close() not awaiting
    // termination). A few seconds is generous for keepAlive (teardown()
    // closed the connections its pings wait on) and for replicaWriters' *tracked* work (the
    // permit-drain above already waited it out). A synchronous leg still
    // running on replicaWriters is awaited only after teardown() has closed
    // its connection, which fails its request at once (issue #2352); its
    // caller is the thread joining it, so the error reaches that caller.
    // Non-final only so tests can shorten it, mirroring
    // Connection.requestTimeoutMillis.
    static volatile long executorTerminationTimeoutMillis = 5_000;

    private static void awaitTerminationQuietly(ExecutorService executor) {
        try {
            executor.awaitTermination(executorTerminationTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Closes every connection this attempt opened. Called both from {@link #close()} (after it has
     * drained {@link #backgroundLegs}/{@link #hedgeLegs}, and before it waits for {@link #keepAlive}
     * and {@link #replicaWriters}, whose pings and legs closing the connections fails) and from {@link #connect}'s catch blocks whenever anything after {@link #openCluster}
     * fails — including {@link #startKeepAlive} itself throwing, which can happen after openCluster
     * already built {@link #replicaWriters} and {@link #backgroundReplicaWritePermits}. That second
     * caller used to leave replicaWriters running (its daemon threads survive until the executor is
     * GC'd) and its permits un-drained, because this method only ever closed connections (audit
     * finding, connect()-failure teardown missing replicaWriters/keepAlive). Shutting them down
     * here too — redundant but harmless when {@link #close()} already did it, a no-op when they
     * were never created — makes this method a complete teardown of everything a
     * partially-succeeded connect() attempt could have built, not just its sockets.
     */
    private void teardown() {
        List<Connection> open = new ArrayList<>();
        synchronized (stateLock) {
            if (single != null) open.add(single);
            for (Member member : members.values()) {
                if (member.connection != null) open.add(member.connection);
            }
            open.addAll(retiring);
            retiring.clear();
        }
        // Outside stateLock, which every operation takes to route.
        for (Connection connection : open) connection.close();
        if (keepAlive != null) {
            keepAlive.shutdownNow();
        }
        if (backgroundLegs != null) {
            backgroundLegs.shutdown();
        }
        if (hedgeLegs != null) {
            hedgeLegs.shutdown();
        }
        if (replicaWriters != null) {
            replicaWriters.shutdown();
        }
    }

    // ── ルーティングと複製 ────────────────────────────────────────

    private interface ConnectionOp<T> {
        T apply(Connection connection);
    }

    private interface WriteOp<T> {
        T apply(Connection connection, BooleanSupplier admit);
    }

    private void beforeOperation() {
        if (closed) throw new NanocachedException.AlreadyClosed();
        if (ring == null || !nodeListIsStale() || staleRefresh.get() != null) return;
        CompletableFuture<Void> ended = new CompletableFuture<>();
        if (!staleRefresh.compareAndSet(null, ended)) return;
        Runnable end = () -> {
            staleRefresh.set(null);
            ended.complete(null);
        };
        Runnable refresh = () -> {
            try {
                maybeRefresh(false);
            } finally {
                end.run();
            }
        };
        try {
            Thread thread = new Thread(null, refresh, "nanocached-refresh", 0, false);
            thread.setDaemon(true);
            thread.start();
        } catch (OutOfMemoryError noThread) {
            refreshFailures.incrementAndGet();
            end.run();
        }
    }

    private WriteOrder.Call beginWrite(byte[] namespace, byte[]... keys) {
        return beginCall(namespace, true, keys);
    }

    private WriteOrder.Call beginTouch(byte[] namespace, Long wireTtl, byte[]... keys) {
        return beginCall(namespace, expiresAtOnce(wireTtl), keys);
    }

    private WriteOrder.Call beginCall(byte[] namespace, boolean writes, byte[]... keys) {
        return tracksWrites() ? this.writes.begin(namespace, writes, keys) : WriteOrder.untracked();
    }

    private boolean tracksWrites() {
        return fireAndForgetReplicas && ring != null;
    }

    private static <T> T tracked(WriteOrder.Call call, Function<WriteOrder.Call, T> operation) {
        try (call) {
            try {
                return operation.apply(call);
            } catch (NanocachedException failed) {
                call.settle(call.mayHaveWritten());
                throw lostReplyBehind(failed, call);
            }
        }
    }

    private static NanocachedException lostReplyBehind(NanocachedException failed, WriteOrder.Call call) {
        boolean isConnectionLoss = failed instanceof NanocachedException.ConnectionLost
                && !(failed instanceof NanocachedException.ServerRejected);
        return isConnectionLoss && call.mayHaveWritten() ? call.lostReply : failed;
    }

    private static <T> ConnectionOp<T> primaryOp(WriteOrder.Call call, ConnectionOp<T> op) {
        return notingLostReply(op, lost -> {
            call.lostReply = lost;
            call.reached(call.primary);
        });
    }

    private static <T> ConnectionOp<T> notingLostReply(
            ConnectionOp<T> op, Consumer<NanocachedException.ConnectionLost> onLostReply) {
        return connection -> {
            try {
                return op.apply(connection);
            } catch (NanocachedException.ConnectionLost lost) {
                if (isLostReply(lost)) onLostReply.accept(lost);
                throw lost;
            }
        };
    }

    private static boolean isLostReply(NanocachedException failure) {
        return failure instanceof NanocachedException.ConnectionLost lost
                && !lost.notSent()
                && !(lost instanceof NanocachedException.ServerRejected);
    }

    private void beforeTouch(long ttlSeconds) {
        if (ttlSeconds == 0) {
            beforeOperationOnFreshList();
        } else {
            beforeOperation();
        }
    }

    private void beforeOperationOnFreshList() {
        if (closed) throw new NanocachedException.AlreadyClosed();
        maybeRefresh(false);
    }

    private boolean nodeListIsStale() {
        return System.nanoTime() - lastFetchNanos >= NODE_LIST_STALE_AFTER.toNanos();
    }

    private List<Integer> addressIndexesFromLastAnswered() {
        int first = preferredAddress;
        List<Integer> indexes = new ArrayList<>(addresses.size());
        for (int offset = 0; offset < addresses.size(); offset++) {
            indexes.add((first + offset) % addresses.size());
        }
        return indexes;
    }

    /**
     * As {@link #withWrongNodeRetry(java.util.function.Supplier, boolean)} with {@code
     * retryConnectionFailure} true — every idempotent caller (get/set/delete/clear).
     */
    private <T> T withWrongNodeRetry(java.util.function.Supplier<T> operation) {
        return withWrongNodeRetry(operation, true);
    }

    /**
     * Runs the operation; on a {@code W} answer (stale routing) <em>or</em>, when {@code
     * retryConnectionFailure}, a connection-level failure that exhausted the current ranking (e.g.
     * the key's primary died), forces a node-list refresh and retries the whole operation once
     * against the fresh ranking. The retry window for a dead node is therefore bounded by
     * discovery's liveness timeout — once discovery drops the node, the refreshed ranking routes
     * around it. {@code W} is always retried
     * this way regardless of {@code retryConnectionFailure}: it's a well-formed reply proving the
     * primary applied nothing, so it carries no idempotency concern.
     *
     * <p>INCR/CAS/delete-if-matches (issue #225) pass {@code retryConnectionFailure} false: by the
     * time a {@code ConnectionLost} reaches here for one of those, {@link
     * #applyReconnectingNonIdempotent} has already redialed and retried it once for the one case
     * that's safe (the request never reached the wire) — reaching here at all means the primary may
     * already have applied it, and resending the whole operation, possibly to that very same
     * primary if discovery hasn't yet dropped it, risks double-applying a non-idempotent op. So
     * this must not retry it again; the caller sees {@code ConnectionLost} instead. The one
     * exception is a {@code ConnectionLost} that is {@link
     * NanocachedException.ConnectionLost#notSent() notSent} -- a dial that failed, or a connection
     * known dead before the frame was written (issue #1481): nothing reached the wire, so the
     * refresh-and-retry cannot double-apply anything and routes around a dead primary as it does
     * for set/get/delete.
     */
    private <T> T withWrongNodeRetry(java.util.function.Supplier<T> operation, boolean retryConnectionFailure) {
        try {
            return operation.get();
        } catch (NanocachedException.WrongNode error) {
            if (ring == null) throw error;
            maybeRefresh(true);
            return operation.get();
        } catch (NanocachedException.ConnectionLost error) {
            // An `En` is final (issue #2182): the node would refuse the
            // same request again after the refresh.
            if (error instanceof NanocachedException.ServerRejected) throw error;
            // Without retryConnectionFailure only a request that provably
            // never reached the wire (notSent) may be resent.
            if (ring == null || (!retryConnectionFailure && !error.notSent())) throw error;
            maybeRefresh(true);
            return operation.get();
        }
    }

    /**
     * {@code true} for a touch TTL that expires the entry at once — not {@link #REMOVE_TTL} (a
     * {@code null} wire TTL) and not a positive TTL.
     */
    private static boolean expiresAtOnce(Long wireTtl) {
        return wireTtl != null && wireTtl == 0L;
    }

    /**
     * {@code namespace} empty is exactly the un-namespaced form — {@link HashRing#owners(byte[],
     * byte[], int)} treats it identically to {@link HashRing#owners(byte[], int)} (namespaces,
     * issue #105).
     */
    private List<String> ownerNames(byte[] namespace, byte[] key) {
        synchronized (stateLock) {
            return ring.owners(namespace, key, replication);
        }
    }

    /**
     * Runs {@code op} against {@code source}'s connection, retrying once on a connection-level
     * failure. Unlike Node or Python, a Java socket doesn't learn about a peer FIN (e.g. the
     * server's 60s idle timeout) until an I/O call fails — so lazy reconnect-on-use here means: the
     * failed request poisons the connection, {@code source} redials, and the operation runs again.
     * Safe because get/set/delete/clear are all idempotent — replaying one after a redial can never
     * change the outcome the caller sees beyond what a lost-and-retried request always risks (e.g.
     * two sets racing), which is inherent to the protocol, not something this retry adds.
     *
     * <p>NOT used for INCR/CAS/delete-if-matches (issue #225) — those aren't idempotent, so blindly
     * resending after <em>any</em> connection failure could double-apply an INCR or report an
     * already-succeeded CAS as a mismatch, if the primary actually applied the op and only its
     * reply was lost. See {@link #applyReconnectingNonIdempotent} instead.
     *
     * <p>An {@code En} (the node refusing the request itself) is never resent: the same node would
     * refuse it again.
     */
    private <T> T applyReconnecting(java.util.function.Supplier<Connection> source, ConnectionOp<T> op) {
        AtomicReference<NanocachedException.ConnectionLost> lostReply = new AtomicReference<>();
        try {
            return notingLostReply(op, lostReply::set).apply(source.get());
        } catch (NanocachedException.ConnectionLost retryable) {
            // An `En` is the node refusing this request itself (issue
            // #2182, as in Go and Rust): the same frame on a fresh
            // connection is refused the same way, so it is surfaced as it
            // is for every command. Requests pipelined behind it fail
            // not-sent (a plain ConnectionLost) and keep this retry.
            if (retryable instanceof NanocachedException.ServerRejected) throw retryable;
            // A request timeout is not the idle-FIN case this retry exists
            // for: the peer accepted the frame and simply never answered
            // within the request deadline, so a redial-and-resend would
            // most likely stall for another full deadline (a replica that
            // stopped reading made a cluster set take twice the request
            // timeout) and would re-send a write the peer may still
            // apply. The timeout is surfaced as-is instead.
            if (retryable.timedOut()) throw retryable;
            try {
                return op.apply(source.get());
            } catch (NanocachedException.ConnectionLost resendFailed) {
                throw lostReply.get() != null && resendFailed.notSent() ? lostReply.get() : resendFailed;
            }
        }
    }

    /**
     * As {@link #applyReconnecting}, but for {@code op}s that are <em>not</em> idempotent — {@code
     * i}/{@code k}/{@code x} (INCR, CAS, delete-if-matches, issue #225). {@link
     * NanocachedException.ConnectionLost#notSent()} is what tells apart the one case where a
     * redial-and-retry is still safe from every case where it isn't: {@code true} means this
     * connection was already known dead — the idle-FIN case {@link #applyReconnecting}'s own doc
     * describes — before {@code op}'s frame ever touched the wire, so nothing was sent and retrying
     * once, exactly like {@link #applyReconnecting} always does, is exactly as safe here. Anything
     * else — the write itself failing partway, a request timeout, or the reply simply never
     * arriving after a successful write — leaves the request's fate genuinely unknown (the primary
     * may well have applied it), so this surfaces {@link NanocachedException.ConnectionLost} to the
     * caller instead of ever resending it.
     */
    private <T> T applyReconnectingNonIdempotent(java.util.function.Supplier<Connection> source, ConnectionOp<T> op) {
        // A failure to obtain the connection at all (a dial that failed, a
        // member with no connection) is proof nothing was sent, so it is
        // flagged notSent (see connectionNotSent) and surfaces without an
        // immediate second dial: withWrongNodeRetry refreshes the node list
        // and reroutes on it, exactly as it does for a touch (issue #1481).
        return resendingOnlyIfNotSent(source, unrepeatable(op));
    }

    private <T> T resendingOnlyIfNotSent(java.util.function.Supplier<Connection> source, ConnectionOp<T> send) {
        Connection connection = connectionNotSent(source);
        try {
            return send.apply(connection);
        } catch (NanocachedException.ConnectionLost retryable) {
            if (!retryable.notSent()) throw retryable;
            return send.apply(connectionNotSent(source));
        }
    }

    /**
     * As {@link #applyReconnectingNonIdempotent}, for a touch whose TTL expires the entry (issue
     * #901): a resend after the node applied it would find the key gone. Same boundary as INCR/CAS
     * -- {@link NanocachedException.ConnectionLost#notSent()} -- with one addition: a failure to
     * obtain the connection at all (a dial that failed, a member with no connection) is itself
     * proof that nothing was sent, so it is flagged {@code notSent} too and the caller may route
     * around the dead node after a refresh, as it always could.
     */
    private <T> T applyReconnectingUnlessSent(java.util.function.Supplier<Connection> source, ConnectionOp<T> op) {
        try {
            return op.apply(connectionNotSent(source));
        } catch (NanocachedException.ConnectionLost retryable) {
            if (!retryable.notSent()) throw retryable;
            return op.apply(connectionNotSent(source));
        }
    }

    private static <T> ConnectionOp<T> unrepeatable(ConnectionOp<T> op) {
        return connection -> Connection.sendingUnrepeatable(() -> op.apply(connection));
    }

    private static Connection connectionNotSent(java.util.function.Supplier<Connection> source) {
        try {
            return source.get();
        } catch (NanocachedException.ConnectionLost dialFailure) {
            if (dialFailure.getClass() != NanocachedException.ConnectionLost.class || dialFailure.notSent()) {
                throw dialFailure;
            }
            throw new NanocachedException.ConnectionLost(
                    dialFailure.getMessage(), dialFailure.getCause(), true, dialFailure.timedOut());
        }
    }

    /**
     * Asks the key's owners in rank order. A {@code W} ends the walk, so that the caller refreshes
     * the node list; {@code afterRefresh} (the retry on the refreshed list) moves on to the next
     * owner instead: a node restarted on the address of the owner the list still names answers
     * {@code W} while a replica holds the key.
     */
    private <T> T read(
            byte[] namespace,
            byte[] key,
            ConnectionOp<T> op,
            AtomicReference<String> askedFirst,
            boolean afterRefresh) {
        if (ring == null) {
            return applyReconnecting(this::singleConnection, op);
        }

        List<String> names = ownerNames(namespace, key);
        if (!names.isEmpty()) askedFirst.set(names.get(0));
        if (readHedgeAfterNanos > 0 && names.size() > 1) {
            return readHedged(op, names, afterRefresh);
        }

        // Owners in rank order; fall through only when an owner gave no
        // answer — a replica hedges against a dead holder, not a miss.
        // Narrowed to NanocachedException, matching write()'s replicaWrite
        // catch: a genuine programming bug (e.g. a NullPointerException)
        // propagates instead of being treated identically to a dead owner
        // and silently retried against the next one (audit finding,
        // overbroad RuntimeException catch).
        RuntimeException lastError = null;
        for (String name : names) {
            try {
                return applyReconnecting(() -> memberConnection(name), op);
            } catch (NanocachedException error) {
                if (error instanceof NanocachedException.WrongNode && !afterRefresh) throw error;
                if (!(lastError instanceof NanocachedException.WrongNode)
                        || error instanceof NanocachedException.AlreadyClosed) {
                    lastError = error;
                }
            }
        }
        throw lastError != null ? lastError : new NanocachedException("nanocached: no owner is reachable for this key");
    }

    /**
     * One hedge leg's outcome, however it happened — see {@link #readHedged}. Exactly one of {@code
     * wrongNode}/{@code failure}/ {@code bug} is set for anything but a hit ({@code value} may
     * legitimately be {@code null} too, for a miss).
     */
    static final class LegOutcome<T> {
        final T value;
        final NanocachedException.WrongNode wrongNode;
        final NanocachedException failure;
        final RuntimeException bug;

        /**
         * An {@link Error} (OutOfMemoryError, LinkageError, AssertionError, ...) thrown by the leg:
         * rethrown as itself on the caller's thread (issue #1150).
         */
        final Error fatal;

        private LegOutcome(
                T value,
                NanocachedException.WrongNode wrongNode,
                NanocachedException failure,
                RuntimeException bug,
                Error fatal) {
            this.value = value;
            this.wrongNode = wrongNode;
            this.failure = failure;
            this.bug = bug;
            this.fatal = fatal;
        }

        static <T> LegOutcome<T> hit(T value) {
            return new LegOutcome<>(value, null, null, null, null);
        }

        static <T> LegOutcome<T> wrongNode(NanocachedException.WrongNode error) {
            return new LegOutcome<>(null, error, null, null, null);
        }

        static <T> LegOutcome<T> failure(NanocachedException error) {
            return new LegOutcome<>(null, null, error, null, null);
        }

        static <T> LegOutcome<T> bug(RuntimeException error) {
            return new LegOutcome<>(null, null, null, error, null);
        }

        static <T> LegOutcome<T> fatal(Error error) {
            return new LegOutcome<>(null, null, null, null, error);
        }

        /**
         * Issue #1248: what {@link #startHedgeLeg} records when a leg ended without an outcome of
         * its own. Allocated once, at class initialization: that case is exactly an arm above
         * having failed to allocate (an OutOfMemoryError while the leg was settling), and building
         * a fresh outcome there would fail the same way, so the reader would never be signalled. A
         * bug outcome carries no value, so sharing one across element types is safe.
         */
        private static final LegOutcome<Object> ENDED_WITHOUT_OUTCOME =
                LegOutcome.bug(new NanocachedException("nanocached: hedged read leg ended without an outcome"));

        @SuppressWarnings("unchecked")
        static <T> LegOutcome<T> endedWithoutOutcome() {
            return (LegOutcome<T>) ENDED_WITHOUT_OUTCOME;
        }
    }

    /**
     * Issue #1265: where a hedge leg reports its outcome to {@link #readHedged}, built so that
     * reporting allocates nothing. The earlier shape -- a {@code ConcurrentHashMap.put} plus a
     * {@code LinkedBlockingQueue.add} of a boxed index -- created a map node, a queue node and an
     * {@code Integer} at the moment a leg settled; under an {@code OutOfMemoryError} that is the
     * one place a failure must not be able to happen, because the reader waits for exactly this
     * signal. Here there is one slot per owner and a {@link java.util.concurrent.Semaphore}, both
     * created by the reader before the first leg starts; {@link #settle} is an array store plus
     * {@code Semaphore.release()}, which is a CAS and an unpark, nothing more.
     *
     * <p>The reader takes the lowest-indexed settled slot, not the earliest-settled one. That only
     * matters when several legs have settled by the time the reader looks, and then it is the
     * better order: the primary's answer, which is the only miss that is final, is considered
     * before a replica's.
     */
    static final class HedgeSettlement<T> {
        private final java.util.concurrent.atomic.AtomicReferenceArray<LegOutcome<T>> slots;
        private final java.util.concurrent.Semaphore settled = new java.util.concurrent.Semaphore(0);

        HedgeSettlement(int legs) {
            slots = new java.util.concurrent.atomic.AtomicReferenceArray<>(legs);
        }

        /**
         * Called once per leg, from the leg. Allocation-free: store first, signal second, so a
         * reader that acquired a permit always finds a slot.
         */
        void settle(int index, LegOutcome<T> outcome) {
            slots.set(index, outcome);
            settled.release();
        }

        /**
         * Waits up to {@code timeoutNanos} for a leg to settle and returns its index, or {@code -1}
         * if none did. The slot is left in place; {@link #take} consumes it. Reader thread only.
         */
        int await(long timeoutNanos) throws InterruptedException {
            if (!settled.tryAcquire(timeoutNanos, TimeUnit.NANOSECONDS)) {
                return -1;
            }
            for (int i = 0; i < slots.length(); i++) {
                if (slots.get(i) != null) {
                    return i;
                }
            }
            // Unreachable: settle() stores before it releases.
            throw new NanocachedException("nanocached: hedged read signalled without an outcome");
        }

        /** Consumes the outcome of the leg {@link #await} returned. */
        LegOutcome<T> take(int index) {
            return slots.getAndSet(index, null);
        }
    }

    /**
     * Issue #1265: the longest {@link #readHedged} waits, with every owner in flight, for a leg to
     * report -- a backstop, so that a leg that ends without reporting for a reason nobody
     * anticipated (the settle path no longer allocates, but that is one cause among possible
     * others) fails the read instead of parking the caller for good. It must never fire on a read
     * that is merely slow, so it is built from the limits a leg already runs under rather than
     * chosen separately: one attempt is a dial ({@code Identify.connectTimeoutMillis}) plus a
     * request ({@code Connection.requestTimeoutMillis}); {@link #applyReconnecting} makes a second
     * attempt after a non-timeout connection failure; the thread teardown margin covers scheduling
     * slack; and the whole is doubled because a hedge leg may sit in {@link #hedgeLegs}' queue (as
     * deep as the pool is wide) behind running legs that each take up to the same time. Read live,
     * so tests that shorten the timeouts shorten this.
     */
    static long hedgeSettleBoundMillis() {
        long oneLeg = 2 * (Connection.requestTimeoutMillis + Identify.connectTimeoutMillis)
                + executorTerminationTimeoutMillis;
        return 2 * oneLeg;
    }

    /**
     * Hedged reads (issue #64): one slow — not dead — owner otherwise bounds every read that
     * touches it at its full round trip, since the sequential path above only moves on to the next
     * owner when the current one *fails*. Here the read starts at the primary ({@code
     * names.get(0)}), and if no answer has arrived within {@code readHedgeAfterNanos} the same read
     * is also sent to the next owner (and so on, one more owner per interval, until every owner is
     * in flight); the first answer decides:
     *
     * <ul>
     *   <li>a hit from any owner is final;
     *   <li>a miss is final only from the primary — a replica's miss is provisional (it may simply
     *       lack the copy) and the primary is still waited for, so hedging never turns a hit into a
     *       miss; it is accepted only once every owner has answered or failed;
     *   <li>a failure ({@link NanocachedException} other than {@link
     *       NanocachedException.WrongNode}, or a connection-level one) hedges onward immediately:
     *       the next owner, if any, starts right away, even while other legs are still in flight,
     *       not after waiting out another full interval;
     *   <li>{@link NanocachedException.WrongNode} propagates exactly as the sequential path's does,
     *       and with {@code afterRefresh} hedges onward like a failure;
     *   <li>an {@link Error} thrown by a leg is rethrown as itself on the calling thread (issue
     *       #1150).
     * </ul>
     *
     * A losing leg is never cancelled (interrupting a request mid-write could desync that
     * connection — see {@link Connection}) but left to run to completion, detached, on {@link
     * #hedgeLegs}; its result is discarded and {@link #close()} drains it via {@link #hedgedReads}
     * exactly like a {@code fireAndForgetReplicas} write.
     */
    private <T> T readHedged(ConnectionOp<T> op, List<String> names, boolean afterRefresh) {
        // The primary is tracked by name: demoteSilentOwners may move it
        // away from index 0, and only its miss is final.
        String primary = names.get(0);
        names = demoteSilentOwners(names);
        HedgeSettlement<T> settlement = new HedgeSettlement<>(names.size());
        // Legs already counted as late, so each is counted once.
        Set<Integer> lateCounted = new HashSet<>();
        // Every leg started so far, keyed by index, so that once this read
        // decides its outcome the legs it leaves behind can be resolved
        // (issue #276) -- see resolveLosers. Plain HashMap: only ever
        // touched from this method's own thread.
        Map<Integer, CompletableFuture<Void>> legFutures = new HashMap<>();

        int nextIndex = 1;
        legFutures.put(0, startHedgeLeg(0, names.get(0), op, settlement));
        int pendingCount = 1;

        RuntimeException lastError = null;
        boolean replicaMissed = false;
        // Issue #2093: set once resolveLosers has dealt with the legs this
        // read leaves behind. Any other exit -- the caller's thread
        // interrupted, the settle bound, a hedge refused by close() --
        // still leaves them running, so the finally below counts them as
        // detached.
        boolean resolved = false;

        try {
            while (pendingCount > 0) {
                int index;
                try {
                    // The hedge interval is waited out while there is another
                    // owner to start, and once more for a leg not yet counted
                    // as late -- the last owner started has no owner after it,
                    // but its silence counts like any other's. With every
                    // owner started and every leg counted, the settle bound
                    // below applies.
                    boolean uncounted = false;
                    for (Integer started : legFutures.keySet()) {
                        if (!lateCounted.contains(started)) {
                            uncounted = true;
                            break;
                        }
                    }
                    if (nextIndex < names.size() || uncounted) {
                        index = settlement.await(readHedgeAfterNanos);
                    } else {
                        // Every owner is in flight: wait for one to report, but
                        // not for ever (issue #1265).
                        long boundMillis = hedgeSettleBoundMillis();
                        index = settlement.await(TimeUnit.MILLISECONDS.toNanos(boundMillis));
                        if (index < 0) {
                            // Not resolveLosers: that joins the legs, and these
                            // are the ones that did not report.
                            throw new NanocachedException(
                                    "nanocached: a hedged read leg did not report an outcome within "
                                            + boundMillis
                                            + " ms");
                        }
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new NanocachedException(
                            "nanocached: interrupted while waiting for a hedged read", interrupted);
                }

                if (index < 0) {
                    // Hedge interval elapsed with no answer: every leg still
                    // unanswered is late, which is what marks its owner as
                    // silent; then one more owner, if any, without waiting for
                    // any leg already in flight.
                    for (Map.Entry<Integer, CompletableFuture<Void>> leg : legFutures.entrySet()) {
                        if (lateCounted.add(leg.getKey())) {
                            countLateLeg(names.get(leg.getKey()), leg.getValue());
                        }
                    }
                    if (nextIndex < names.size()) {
                        legFutures.put(nextIndex, startHedgeLeg(nextIndex, names.get(nextIndex), op, settlement));
                        pendingCount++;
                        nextIndex++;
                    }
                    continue;
                }

                pendingCount--;
                // This leg just produced an outcome, so it's already finished
                // -- discard it from hedgedReads up front (issue #276), before
                // deciding anything below, exactly as the WrongNode/bug/hit
                // branches need an accurate count of what's still genuinely in
                // flight when they call resolveLosers.
                CompletableFuture<Void> finishedLeg = legFutures.remove(index);
                if (finishedLeg != null) {
                    hedgedReads.remove(finishedLeg);
                }
                LegOutcome<T> outcome = settlement.take(index);
                if (outcome.wrongNode != null && !afterRefresh) {
                    resolved = true;
                    resolveLosers(legFutures.values());
                    throw outcome.wrongNode;
                } else if (outcome.bug != null) {
                    resolved = true;
                    resolveLosers(legFutures.values());
                    throw outcome.bug;
                } else if (outcome.fatal != null) {
                    // Issue #1150: an Error is not ours to wrap or swallow.
                    resolved = true;
                    resolveLosers(legFutures.values());
                    throw outcome.fatal;
                } else if (outcome.failure != null || outcome.wrongNode != null) {
                    if (outcome.wrongNode != null) {
                        lastError = outcome.wrongNode;
                    } else if (!(lastError instanceof NanocachedException.WrongNode)
                            || outcome.failure instanceof NanocachedException.AlreadyClosed) {
                        lastError = outcome.failure;
                    }
                    if (nextIndex < names.size()) {
                        // Issue #2118: a failed leg is replaced by the next
                        // owner right away, even while other legs (a silent
                        // primary) are still in flight.
                        legFutures.put(nextIndex, startHedgeLeg(nextIndex, names.get(nextIndex), op, settlement));
                        pendingCount++;
                        nextIndex++;
                    }
                } else if (outcome.value != null || names.get(index).equals(primary)) {
                    resolved = true;
                    resolveLosers(legFutures.values());
                    return outcome.value;
                } else {
                    replicaMissed = true;
                }

                if (pendingCount == 0 && nextIndex < names.size()) {
                    // Everything started so far has missed provisionally: the
                    // next owner gets its turn right away, rather than waiting
                    // out another full interval.
                    legFutures.put(nextIndex, startHedgeLeg(nextIndex, names.get(nextIndex), op, settlement));
                    pendingCount++;
                    nextIndex++;
                }
            }
        } finally {
            if (!resolved) {
                detachLegs(legFutures.values());
            }
        }

        if (replicaMissed) return null;
        throw lastError != null ? lastError : new NanocachedException("nanocached: no owner is reachable for this key");
    }

    /**
     * Moves owners that have stopped answering to the end of {@code names}, keeping the relative
     * order of both groups: an owner with at least {@link #hedgeSuspectLateLegs} late hedge legs
     * outstanding is one whose reads are mostly being answered by its replica anyway, so the
     * replica is asked first. The order is left alone when no owner or every owner is in that
     * state: with none there is nothing to demote, and with all of them the primary's position
     * still decides which answer is final.
     */
    List<String> demoteSilentOwners(List<String> names) {
        if (lateHedgeLegs.isEmpty()) {
            return names;
        }
        int threshold = hedgeSuspectLateLegs;
        List<String> answering = new ArrayList<>(names.size());
        List<String> silent = new ArrayList<>();
        for (String name : names) {
            Integer late = lateHedgeLegs.get(name);
            if (late != null && late >= threshold) {
                silent.add(name);
            } else {
                answering.add(name);
            }
        }
        if (silent.isEmpty() || answering.isEmpty()) {
            return names;
        }
        answering.addAll(silent);
        return answering;
    }

    /**
     * Counts {@code leg} as late for {@code name} until it completes. The release is a completion
     * callback, so it runs exactly once whether the leg is still running, finishes right now, or
     * has already finished.
     */
    private void countLateLeg(String name, CompletableFuture<Void> leg) {
        lateHedgeLegs.merge(name, 1, Integer::sum);
        leg.whenComplete((ignoredResult, ignoredError) ->
                lateHedgeLegs.computeIfPresent(name, (key, late) -> late <= 1 ? null : late - 1));
    }

    /**
     * Issue #276: {@link #readHedged} has already decided its outcome, with {@code losers} — each
     * already tracked in {@link #hedgedReads} by {@link #startHedgeLeg} — left running. Normally
     * they're left exactly as they are: running detached in the background, drained eventually by
     * {@link #close()}, same as always, and counted in {@link #detachedHedgeLegs} until they
     * finish. But past {@link #maxInFlightHedgeLoserLegs} legs already left running that way (the
     * legs of reads still in flight are not accumulation and do not count, so a burst of concurrent
     * reads cannot by itself force every read to wait for its slow loser) — so a client issuing
     * many concurrent hedged reads against a slow owner can't accumulate an unbounded number of
     * background legs — this read instead joins them right here before returning, the same "fall
     * back to synchronous" shape {@link #backgroundReplicaWritePermits} uses past its own cap.
     * Outcomes are ignored either way: a loser's result was never going to be used.
     */
    private void resolveLosers(Collection<CompletableFuture<Void>> losers) {
        if (losers.isEmpty()) {
            return;
        }
        if (detachedHedgeLegs.get() < maxInFlightHedgeLoserLegs) {
            detachLegs(losers);
            return;
        }
        for (CompletableFuture<Void> future : losers) {
            hedgedReads.remove(future);
            try {
                future.join();
            } catch (RuntimeException ignored) {
                // A losing leg's own failure is irrelevant now -- this
                // read already decided its outcome via a different leg.
            }
        }
    }

    /**
     * Counts each of {@code legs} still running in {@link #detachedHedgeLegs} until it finishes:
     * {@link #readHedged} has returned or thrown and left it running.
     */
    private void detachLegs(Collection<CompletableFuture<Void>> legs) {
        for (CompletableFuture<Void> future : legs) {
            if (!future.isDone()) {
                detachedHedgeLegs.incrementAndGet();
                // Runs exactly once, right away if the leg finished
                // between the check and here.
                future.whenComplete((ignoredResult, ignoredError) -> detachedHedgeLegs.decrementAndGet());
            }
        }
    }

    /**
     * Starts one hedge leg against {@code names.get(index)} (via {@code name}), running it on
     * {@link #hedgeLegs} — falling back to running it inline if that pool was concurrently shut
     * down by {@link #close()}, mirroring {@link #submitReplicaWrite} — and reporting its outcome
     * through {@code settlement} (an allocation-free slot plus signal, see {@link
     * HedgeSettlement}), rather than through the {@link CompletableFuture}'s own result: {@link
     * #readHedged} needs to learn of a completion the instant it happens, including one that races
     * in while it's blocked waiting on an earlier leg, which a signal gives for free and a bare
     * future does not. The future itself exists only so {@link #hedgedReads}/{@link
     * #drainHedgedReads} can still block {@link #close()} until this leg — win or lose — actually
     * finishes. Also returned directly, so {@link #readHedged} can join it itself via {@link
     * #resolveLosers} past {@link #maxInFlightHedgeLoserLegs} (issue #276) without waiting on
     * {@link #close()}.
     */
    private <T> CompletableFuture<Void> startHedgeLeg(
            int index, String name, ConnectionOp<T> op, HedgeSettlement<T> settlement) {
        Runnable task = () -> {
            // Issue #1150: whatever happens, record an outcome and signal the
            // reader -- it waits on `settlement` once every owner is in
            // flight, so a leg that ended without signalling (an Error used
            // to) parked the caller thread forever. Issue #1265: settling
            // allocates nothing, and the reader's wait is bounded anyway.
            LegOutcome<T> outcome = null;
            try {
                T value = applyReconnecting(() -> memberConnection(name), op);
                outcome = LegOutcome.hit(value);
            } catch (NanocachedException.WrongNode error) {
                outcome = LegOutcome.wrongNode(error);
            } catch (NanocachedException error) {
                outcome = LegOutcome.failure(error);
            } catch (RuntimeException error) {
                outcome = LegOutcome.bug(error);
            } catch (Error error) {
                outcome = LegOutcome.fatal(error);
            } catch (Throwable error) {
                // Not reachable without a sneaky throw, but must still settle.
                outcome = LegOutcome.bug(
                        new NanocachedException("nanocached: hedged read leg failed unexpectedly", error));
            } finally {
                if (outcome == null) {
                    outcome = LegOutcome.endedWithoutOutcome();
                }
                settlement.settle(index, outcome);
            }
        };

        // Check closed and register under hedgedReadsLock so this can't
        // interleave with close()'s drain observing the set empty (issue
        // #91): close() sets `closed` before its drain takes this lock, so
        // a leg that finds `closed` here must not start — it would run
        // against connections teardown is about to close and never be
        // awaited. A leg that passes the check is added to hedgedReads
        // before the lock is released, so the drain's next locked snapshot
        // sees it.
        //
        // Only the check and the registration are under the lock; the leg is
        // submitted after it is released. hedgeLegs' overflow policy runs
        // a task on the submitting thread when its queue is full, and a hedge
        // leg is a whole read round trip (up to requestTimeoutMillis): run
        // under the lock, that would block every other startHedgeLeg and
        // close()'s drain for as long. The future is therefore created
        // up front and completed by the leg itself, so the drain, which
        // waits on registered futures, still waits for a leg that has been
        // registered but not yet submitted.
        CompletableFuture<Void> future = new CompletableFuture<>();
        synchronized (hedgedReadsLock) {
            if (closed) {
                throw new NanocachedException.AlreadyClosed();
            }
            hedgedReads.add(future);
        }
        future.whenComplete((ignoredResult, ignoredError) -> hedgedReads.remove(future));
        Runnable tracked = () -> {
            try {
                task.run();
                future.complete(null);
            } catch (Throwable error) {
                future.completeExceptionally(error);
            }
        };
        try {
            hedgeLegs.execute(tracked);
        } catch (RejectedExecutionException rejected) {
            // close() shut hedgeLegs down concurrently: run it inline
            // rather than losing it (mirrors submitReplicaWrite).
            tracked.run();
        } catch (RuntimeException | Error error) {
            // Never leave a registered future incomplete: the drain would wait on it forever.
            future.completeExceptionally(error);
            throw error;
        }
        return future;
    }

    /**
     * Sends {@code op} to every owner of {@code key}; the primary's answer decides the result.
     * {@code backgroundSafeOp} — when non-null — lazily supplies a variant of {@code op} to use for any replica leg that ends up running via
     * the {@code fireAndForgetReplicas} background path (issue #326). Such a leg can still be
     * running well after this method has already returned to its caller; if {@code op} closes over
     * a byte[] the caller still owns (e.g. {@code compress} off, where the array isn't copied — see
     * {@link #set}), a caller that reuses/mutates that array in place right after the call returns
     * could otherwise silently change what the background leg stores. A synchronous/joined leg
     * (including the primary) never needs this: it always finishes before this method returns, so
     * it can never observe a later mutation, and keeps using {@code op} directly. {@code
     * backgroundSafeOp} is called at most once per {@code write()} call — its result is reused by
     * every fire-and-forget leg below, not rebuilt per leg — since the defensive copy it makes is
     * immutable once made and safe to share.
     */
    private <T> T write(
            WriteOrder.Call call,
            byte[] namespace,
            byte[] key,
            WriteOp<T> op,
            java.util.function.Supplier<WriteOp<T>> backgroundSafeOp) {
        return write(call, namespace, key, op, backgroundSafeOp, null);
    }

    /**
     * As the five-argument {@code write}, with {@code replicaOp} (issue #825) — when non-null —
     * sent to every non-primary owner, background legs included, instead of {@code op}: only the
     * primary's answer decides the result, so a get-and-touch asks just the primary for the value
     * and sends the others the plain touch.
     */
    private <T> T write(
            WriteOrder.Call call,
            byte[] namespace,
            byte[] key,
            WriteOp<T> op,
            java.util.function.Supplier<WriteOp<T>> backgroundSafeOp,
            WriteOp<?> replicaOp) {
        return write(call, namespace, key, op, backgroundSafeOp, replicaOp, true);
    }

    /** As the eight-argument {@code write}, with {@code replicasAfterPrimary} false. */
    private <T> T write(
            WriteOrder.Call call,
            byte[] namespace,
            byte[] key,
            WriteOp<T> op,
            java.util.function.Supplier<WriteOp<T>> backgroundSafeOp,
            WriteOp<?> replicaOp,
            boolean primaryReplaySafe) {
        return write(call, namespace, key, op, backgroundSafeOp, replicaOp, primaryReplaySafe, false);
    }

    /**
     * As the six-argument {@code write}; with {@code primaryReplaySafe} false (issue #901: a touch
     * whose TTL expires the entry) the primary leg is redialled and resent only when the request
     * provably never reached the wire (see {@link #applyReconnectingUnlessSent}). A replica leg
     * keeps its plain retry: only the primary's answer is reported, so a replica that already
     * expired the entry changes nothing. An {@code En} from a node, a replica leg included, is
     * surfaced as it is instead of being redialled and resent (see {@link #applyReconnecting}).
     *
     * <p>With {@code replicasAfterPrimary} (issue #934, a touch whose TTL expires the entry) the
     * other owners are sent their leg only after the primary has answered, as the result fan-out of
     * INCR/CAS is. Sent together with the primary's, a replica would expire its copy at once; if
     * the primary then turned out to be unreachable or answered {@code W}, the retry over the
     * refreshed ring would reach that replica as the new primary, find the key gone and report a
     * miss, and the value would be lost. A primary that fails sends no replica leg here (the
     * caller sends them when the primary's reply was lost after the send, issue #2053). The
     * replica legs therefore run after the primary's answer, outside the pipelined-order guarantee,
     * the same class as the existing retry paths.
     */
    private <T> T write(
            WriteOrder.Call call,
            byte[] namespace,
            byte[] key,
            WriteOp<T> op,
            java.util.function.Supplier<WriteOp<T>> backgroundSafeOp,
            WriteOp<?> replicaOp,
            boolean primaryReplaySafe,
            boolean replicasAfterPrimary) {
        ConnectionOp<T> primaryOp = primaryOp(call, connection -> op.apply(connection, call.legTo(call.primary)));
        if (ring == null) {
            return primaryReplaySafe
                    ? applyReconnecting(this::singleConnection, primaryOp)
                    : applyReconnectingUnlessSent(this::singleConnection, unrepeatable(primaryOp));
        }

        List<String> names = ownerNames(namespace, key);
        if (names.isEmpty()) {
            throw new NanocachedException("nanocached: no owner is reachable for this key");
        }

        // Issue #2308: the owners are added as their legs launch.
        ReplicaFanout fan = new ReplicaFanout(call, List.of(names.get(0)));
        call.primary = names.get(0);
        List<CompletableFuture<Void>> replicaWrites = new ArrayList<>();
        T value = null;
        RuntimeException primaryError = null;
        boolean primaryOk = false;
        // The fan-out is settled on every way out, an Error included: a
        // detached leg that a replica refused waits for it.
        try {
            if (!replicasAfterPrimary) {
                replicaWrites.addAll(startReplicaWrites(
                        names.subList(1, names.size()), op, backgroundSafeOp, replicaOp, namespace, key, fan));
            }
            try {
                value = primaryReplaySafe
                        ? applyReconnecting(() -> memberConnection(names.get(0)), primaryOp)
                        : applyReconnectingUnlessSent(() -> memberConnection(names.get(0)), unrepeatable(primaryOp));
                primaryOk = true;
            } catch (RuntimeException error) {
                primaryError = error;
            }
        } finally {
            if (primaryOk) call.settle(true);
            fan.settle(primaryOk);
        }

        if (replicasAfterPrimary && primaryError == null) {
            // Issue #934: the primary has answered (a hit, a miss or a
            // plain success; a `W` or a failure would have thrown), so the
            // key's value is accounted for and the other owners may now be
            // sent the plain touch. The owners are those of the ring in
            // force now, minus the node that answered.
            List<String> others = new ArrayList<>(ownerNames(namespace, key));
            others.remove(names.get(0));
            replicaWrites.addAll(startReplicaWrites(others, op, backgroundSafeOp, replicaOp, namespace, key, fan));
        }

        // Always drain the synchronous replica legs, so a genuine
        // replica-leg bug (a RuntimeException
        // that escaped replicaWrite's own NanocachedException-only catch
        // above) doesn't linger as an unobserved CompletableFuture
        // failure — but never let one override an already-successful
        // primary write: the write happened, so throwing here despite
        // that would misreport a completed write as failed. This used to
        // be a plain `finally { pending.join(); }`, whose
        // CompletionException — thrown even when the primary's try block
        // had already returned normally — silently replaced a successful
        // result, or masked the primary's own exception, with a raw,
        // un-narrowed CompletionException that (unlike everything else
        // this SDK throws) didn't even extend NanocachedException (issue:
        // audit finding). Mirrors the TypeScript SDK's writeToOwners
        // (client.ts) / the Python SDK's _write() (client.py): a genuine
        // replica bug is only ever surfaced by throwing when the primary
        // itself also failed — any other one is still counted/logged via
        // reportBackgroundWriteBug, the same as a fireAndForgetReplicas
        // leg's bug above.
        Throwable replicaBug = null;
        for (CompletableFuture<Void> pending : replicaWrites) {
            try {
                pending.join();
            } catch (CompletionException wrapped) {
                Throwable bug = unwrapReplicaBug(wrapped);
                if (primaryError != null && replicaBug == null) {
                    replicaBug = bug;
                } else {
                    reportBackgroundWriteBug(bug);
                }
            }
        }

        if (primaryError != null) {
            RuntimeException replicaRuntimeBug = asRuntimeOrThrowError(replicaBug);
            throw replicaRuntimeBug != null ? replicaRuntimeBug : primaryError;
        }
        finishReplicaWrites(fan, namespace, key, replicaOp != null ? replicaOp : op);
        return value;
    }

    /**
     * Sends the replica leg of a write to each of {@code replicas} and returns the synchronous
     * legs' futures for the caller to drain (a {@code fireAndForgetReplicas} leg is not among
     * them). A replica's failure is swallowed and counted in {@link #replicaWriteFailures}; see the
     * matching comments in the body for the rest of the contract the single-key {@link #write}
     * documents.
     *
     * <p>Every replica is added to {@code fan.sent} as its leg launches. A leg that answers {@code
     * W} (issue #2308) records it in {@code fan} when awaited, for {@link #finishReplicaWrites};
     * a detached one waits for the primary's outcome in {@code fan} and follows up itself, routing
     * by its own copies of {@code namespace} and {@code key}.
     */
    private <T> List<CompletableFuture<Void>> startReplicaWrites(
            List<String> replicas,
            WriteOp<T> op,
            java.util.function.Supplier<WriteOp<T>> backgroundSafeOp,
            WriteOp<?> replicaOp,
            byte[] namespace,
            byte[] key,
            ReplicaFanout fan) {
        WriteOp<T> backgroundOp = null; // lazily built at most once; see write()'s javadoc (issue #326)
        byte[] backgroundNamespace = null;
        byte[] backgroundKey = null;
        List<CompletableFuture<Void>> replicaWrites = new ArrayList<>();
        fan.sent.addAll(replicas);
        for (String replica : replicas) {

            // Fire-and-forget replica writes: with fireAndForgetReplicas, up to
            // maxInFlightBackgroundReplicaWrites legs run in the
            // background instead of being waited for below — past that
            // cap, further legs fall back to the synchronous path exactly
            // as with the option off.
            if (fireAndForgetReplicas && backgroundReplicaWritePermits.tryAcquire()) {
                if (backgroundOp == null) {
                    backgroundOp = backgroundSafeOp != null ? backgroundSafeOp.get() : op;
                    // Issue #2308: a detached follow-up routes after the call
                    // returned, so by copies the caller cannot change.
                    backgroundNamespace = ownedForBackground(namespace);
                    backgroundKey = ownedForBackground(key);
                }
                WriteOp<?> legOp = replicaOp != null ? replicaOp : backgroundOp;
                BackgroundSlot slot = new BackgroundSlot();
                Runnable replicaWrite = replicaLeg(replica, legOp, fan, slot, backgroundNamespace, backgroundKey);
                fan.call.retain();
                try {
                    CompletableFuture.runAsync(replicaWrite, backgroundLegs).whenComplete((ignoredResult, error) -> {
                        fan.call.release();
                        slot.free();
                        // error is non-null only for a genuine bug
                        // that escaped replicaWrite's own catch
                        // above — see reportBackgroundWriteBug
                        // (audit finding, background writes
                        // silently discarding this).
                        reportBackgroundWriteBug(error);
                    });
                } catch (RejectedExecutionException rejected) {
                    // close() shut backgroundLegs down concurrently: the
                    // permit was already acquired, but the task was never
                    // submitted, so whenComplete would never run to release
                    // it — release it here instead of leaking it, and run
                    // the leg inline rather than losing it (audit
                    // finding, background-write permit leak on close race).
                    // Inline it runs as an awaited leg: on this thread,
                    // possibly before the primary, it must not wait for the
                    // primary's outcome (issue #2308).
                    fan.call.release();
                    slot.free();
                    replicaLeg(replica, legOp, fan, null, namespace, key).run();
                }
                continue;
            }

            WriteOp<?> syncLegOp = replicaOp != null ? replicaOp : op;
            replicaWrites.add(submitReplicaWrite(replicaLeg(replica, syncLegOp, fan, null, namespace, key)));
        }
        return replicaWrites;
    }

    /**
     * One replica leg of a single-key write: sends {@code op} to {@code replica}. A failure is
     * swallowed by design (client-side replication): a dead or disagreeing replica leaves the key
     * under-replicated, never fails the write. It is counted via {@code
     * stats().replicaWriteFailures} so operators can spot silently degrading replication, and
     * narrowed to the connection layer's own failure types so a programming bug is not treated
     * like a dead replica. A {@code W} also gets {@link #followUpRefusedLeg} (issue #2308), and so
     * does a connection failure on a member the list no longer names (issue #2332, see {@link
     * #leftTheList}); a detached leg (one with a {@code slot}) routes it by {@code namespace} and {@code key}, which
     * must then be copies the caller cannot change.
     */
    private Runnable replicaLeg(
            String replica, WriteOp<?> op, ReplicaFanout fan, BackgroundSlot slot, byte[] namespace, byte[] key) {
        return () -> {
            try {
                applyReconnecting(
                        () -> memberConnection(replica), connection -> op.apply(connection, fan.call.legTo(replica)));
            } catch (WriteOrder.NotAdmitted overtaken) {
                return;
            } catch (NanocachedException failed) {
                replicaWriteFailures.incrementAndGet();
                if (failed instanceof NanocachedException.WrongNode || leftTheList(replica, failed)) {
                    followUpRefusedLeg(fan, slot, namespace, key, op);
                }
            }
        };
    }

    /**
     * Issue #2332: whether a replica leg to {@code name} that failed with {@code error} is followed
     * up like one answered {@code W}. A refresh that drops a member fails the legs in flight on
     * its connection that can be sent again; the member had left, so it would have answered {@code W}. Only a
     * connection failure counts (not a node's {@code En}), and only once the list no longer names
     * the member: a leg to a member still listed (a dead node discovery has not dropped yet) is left
     * short, as before.
     *
     * <p>Read under {@code stateLock}: {@link #refreshNodeList} removes a departed member from
     * {@code members} under that lock before it closes the member's connection, so a leg failed by
     * that close cannot see the member still listed here.
     */
    private boolean leftTheList(String name, Throwable error) {
        if (!(error instanceof NanocachedException.ConnectionLost)
                || error instanceof NanocachedException.ServerRejected) {
            return false;
        }
        CompletableFuture<Void> refresh = staleRefresh.get();
        if (refresh != null) settledUnlessClosing(refresh);
        synchronized (stateLock) {
            return !members.containsKey(name);
        }
    }

    /**
     * A replica leg of {@code fan} answered {@code W} (issue #2308). An awaited leg only records
     * it, for {@link #finishReplicaWrites} once the primary has answered; a detached one waits for
     * the primary here and follows up itself, unless the primary failed.
     */
    private void followUpRefusedLeg(
            ReplicaFanout fan, BackgroundSlot slot, byte[] namespace, byte[] key, WriteOp<?> op) {
        if (slot == null) {
            fan.refused = true;
            return;
        }
        if (settledUnlessClosing(fan.primaryOk) && fan.primaryOk.join()) {
            sendToAddedOwners(slot, namespace, key, fan, op);
        }
    }

    /**
     * Issue #2342: what a detached replica follow-up waits on before it sends (its primary's
     * answer, or a batch's passes), cut short by close(). close() drains the detached legs before
     * it closes any connection, and closing them is what would fail a primary that has not
     * answered, so a leg left waiting would hold close() for the primary's whole request timeout.
     * Returns whether to go on: only if {@code settled} completed normally and close() has not
     * started — a closing client does not refresh, so the follow-up would send nothing anyway.
     */
    private boolean settledUnlessClosing(CompletableFuture<?> settled) {
        if (!settled.isDone() && !closing.isDone()) {
            try {
                CompletableFuture.anyOf(settled, closing).join();
            } catch (CompletionException | CancellationException ignored) {
                // Settled exceptionally: checked below.
            }
        }
        return settled.isDone() && !settled.isCompletedExceptionally() && !closing.isDone();
    }

    /**
     * Issue #2308's follow-up to the awaited replica legs of {@code fan}, once the primary has
     * answered: if one of them answered {@code W} and the primary succeeded, the write goes to the
     * owners the refreshed list adds. Not run when the primary failed: the retry over the refreshed
     * list reaches those owners itself, and following up as well would send them the write twice,
     * the second copy possibly over a newer concurrent write.
     */
    private void finishReplicaWrites(ReplicaFanout fan, byte[] namespace, byte[] key, WriteOp<?> op) {
        if (fan.refused && fan.primaryOk.getNow(false)) sendToAddedOwners(null, namespace, key, fan, op);
    }

    /**
     * Issue #2308: a replica leg answered {@code W}: the node no longer owns the key by its own
     * view, so the list the call routed by is stale and an owner the current list has may never
     * have been sent the write. Refreshes once (forced, with the usual single flight and minimum
     * interval) and sends {@code op} to every owner of the refreshed list not in {@code
     * fan.sent}, claiming each by adding it. Nothing is sent once a later call has written the key
     * (issue #2516): with {@code fireAndForgetReplicas} an added owner may already have
     * acknowledged that call, and this older write would overwrite it. The follow-up of
     * a detached leg waits for a later call that has not been answered yet (one a call awaits does
     * not, and counts as failed), and is checked again as its frame is written ({@link Connection#request}): a write that starts after that goes out behind it on
     * the same connection. One round: a follow-up leg that fails, {@code W} included, only counts
     * in {@link #replicaWriteFailures}. Never throws: an unexpected error is reported like a
     * background write's.
     */
    private void sendToAddedOwners(
            BackgroundSlot slot, byte[] namespace, byte[] key, ReplicaFanout fan, WriteOp<?> op) {
        try {
            maybeRefresh(true);
            List<AddedOwner> added = new ArrayList<>();
            for (String owner : ownerNames(namespace, key)) {
                if (!fan.sent.add(owner)) continue;
                added.add(new AddedOwner(owner, new byte[][] {key}, (positions, admit) -> {
                    try {
                        applyReconnecting(() -> memberConnection(owner), connection -> op.apply(connection, admit));
                    } catch (WriteOrder.NotAdmitted overtaken) {
                        return positions;
                    } catch (NanocachedException failed) {
                        replicaWriteFailures.incrementAndGet();
                    }
                    return List.of();
                }));
            }
            followUp(fan.call, slot, added);
        } catch (RuntimeException bug) {
            reportBackgroundWriteBug(bug);
        }
    }

    private final class BackgroundSlot {
        private boolean parked;

        synchronized boolean park() {
            if (parked) return true;
            if (!waitingFollowUpPermits.tryAcquire()) return false;
            parked = true;
            resizeBackgroundLegs(1);
            backgroundReplicaWritePermits.release();
            return true;
        }

        synchronized void free() {
            if (parked) {
                resizeBackgroundLegs(-1);
                waitingFollowUpPermits.release();
            } else {
                backgroundReplicaWritePermits.release();
            }
        }
    }

    private void resizeBackgroundLegs(int change) {
        synchronized (waitingFollowUpPermits) {
            int threads = backgroundLegs.getCorePoolSize() + change;
            if (change > 0) backgroundLegs.setMaximumPoolSize(threads);
            backgroundLegs.setCorePoolSize(threads);
            if (change < 0) backgroundLegs.setMaximumPoolSize(threads);
        }
    }

    private interface FollowUpSend {
        List<Integer> sendExceptNotAdmitted(List<Integer> positions, BooleanSupplier admit);
    }

    private static final class AddedOwner {
        final String name;
        final byte[][] keys;
        final FollowUpSend send;
        List<Integer> remaining = new ArrayList<>();
        CompletableFuture<Void> leg;
        CompletableFuture<Void> undecided;

        AddedOwner(String name, byte[][] keys, FollowUpSend send) {
            this.name = name;
            this.keys = keys;
            this.send = send;
            for (int position = 0; position < keys.length; position++) remaining.add(position);
        }
    }

    private void followUp(WriteOrder.Call call, BackgroundSlot slot, List<AddedOwner> added) {
        List<AddedOwner> active = new ArrayList<>(added);
        List<CompletableFuture<Void>> legs = new ArrayList<>();
        CompletableFuture<Void> giveUp = new CompletableFuture<Void>()
                .completeOnTimeout(null, Connection.requestTimeoutMillis, TimeUnit.MILLISECONDS);
        for (AddedOwner owner : active) sendReadyKeys(call, slot, owner, legs);
        while (true) {
            active.removeIf(owner -> !stillFollowingUp(call, slot, owner, legs, giveUp));
            if (active.isEmpty()) break;
            List<CompletableFuture<Void>> waits = new ArrayList<>();
            for (AddedOwner owner : active) waits.add(owner.leg != null ? owner.leg : owner.undecided);
            if (active.stream().anyMatch(owner -> owner.leg == null)) {
                waits.add(closing);
                waits.add(giveUp);
            }
            try {
                CompletableFuture.anyOf(waits.toArray(CompletableFuture<?>[]::new))
                        .join();
            } catch (CompletionException ignored) {
                continue;
            }
        }
        giveUp.complete(null);
        joinFollowUpLegs(legs);
    }

    private boolean stillFollowingUp(
            WriteOrder.Call call,
            BackgroundSlot slot,
            AddedOwner owner,
            List<CompletableFuture<Void>> legs,
            CompletableFuture<Void> giveUp) {
        if (owner.leg != null) {
            if (!owner.leg.isDone()) return true;
            if (owner.leg.isCompletedExceptionally()) return false;
        }
        if (owner.remaining.isEmpty() || closing.isDone()) return false;
        if (giveUp.isDone()) {
            replicaWriteFailures.addAndGet(owner.remaining.size());
            return false;
        }
        if (owner.leg == null && !owner.undecided.isDone()) return true;
        sendReadyKeys(call, slot, owner, legs);
        return owner.leg != null || !owner.remaining.isEmpty();
    }

    private void sendReadyKeys(
            WriteOrder.Call call, BackgroundSlot slot, AddedOwner owner, List<CompletableFuture<Void>> legs) {
        WriteOrder.Sorted sorted = call.sort(owner.keys, owner.remaining);
        owner.remaining = new ArrayList<>(sorted.blocked());
        owner.undecided = sorted.undecided();
        owner.leg = null;
        if (sorted.ready().isEmpty()) {
            if (!owner.remaining.isEmpty() && (slot == null || !slot.park())) {
                replicaWriteFailures.addAndGet(owner.remaining.size());
                owner.remaining.clear();
            }
            return;
        }
        BooleanSupplier admit = call.admits(
                owner.name,
                sorted.ready().stream().map(position -> owner.keys[position]).toList());
        owner.leg = submitReplicaWrite(
                () -> owner.remaining.addAll(owner.send.sendExceptNotAdmitted(sorted.ready(), admit)));
        legs.add(owner.leg);
    }

    /**
     * Waits for a follow-up's legs (issue #2308); a bug on one is reported, never thrown. An {@link
     * Error} is still thrown, after every leg has been waited for.
     */
    private void joinFollowUpLegs(List<CompletableFuture<Void>> legs) {
        Error fatal = null;
        for (CompletableFuture<Void> pending : legs) {
            try {
                pending.join();
            } catch (CompletionException wrapped) {
                Throwable bug = unwrapReplicaBug(wrapped);
                if (bug instanceof Error error) {
                    if (fatal == null) fatal = error;
                } else {
                    reportBackgroundWriteBug(bug);
                }
            }
        }
        if (fatal != null) throw fatal;
    }

    /**
     * {@link #sendToAddedOwners} for the positions of a batched set a replica refused: one forced
     * refresh for all of them, then each key to the owners of the refreshed list not in its {@code
     * sent}, grouped per added owner into {@code o} frames (chunked as usual), since a displaced
     * replica refuses its whole share of a batch. Every key an owner does not store counts in
     * {@link #replicaWriteFailures}. Never throws.
     */
    private void sendSetKeysToAddedOwners(
            BackgroundSlot slot,
            byte[] namespace,
            Collection<Integer> refused,
            byte[][] keyBytes,
            byte[][] valueBytes,
            Long ttlSeconds,
            BatchFollowUp batch) {
        if (refused.isEmpty()) return;
        try {
            maybeRefresh(true);
            List<AddedOwner> added = new ArrayList<>();
            claimAddedOwners(namespace, refused, keyBytes, batch.sent).forEach((owner, indices) -> {
                byte[][] ownerKeys = indices.stream().map(idx -> keyBytes[idx]).toArray(byte[][]::new);
                added.add(new AddedOwner(owner, ownerKeys, (positions, admit) -> {
                    byte[][] groupKeys = new byte[positions.size()][];
                    byte[][] groupValues = new byte[positions.size()][];
                    for (int i = 0; i < positions.size(); i++) {
                        groupKeys[i] = ownerKeys[positions.get(i)];
                        groupValues[i] = valueBytes[indices.get(positions.get(i))];
                    }
                    List<Connection.MultiEntry> entries;
                    boolean failed = true;
                    try {
                        entries = multiSetChunked(
                                () -> memberConnection(owner),
                                namespace,
                                groupKeys,
                                groupValues,
                                ttlSeconds,
                                ignored -> admit,
                                (position, lost) -> {});
                        failed = false;
                    } catch (ChunkedFailure partial) {
                        entries = partial.partialEntries;
                    }
                    List<Integer> notAdmitted = new ArrayList<>();
                    for (int i = 0; i < positions.size(); i++) {
                        Connection.MultiEntry entry = entries.get(i);
                        if (entry == null && !failed) {
                            notAdmitted.add(positions.get(i));
                        } else if (entry == null || !entry.ok()) {
                            replicaWriteFailures.incrementAndGet();
                        }
                    }
                    return notAdmitted;
                }));
            });
            followUp(batch.call, slot, added);
        } catch (RuntimeException bug) {
            reportBackgroundWriteBug(bug);
        }
    }

    /**
     * {@link #sendSetKeysToAddedOwners} for a batched touch: {@code y} frames, in the plain form,
     * per added owner. Never throws.
     */
    private void sendTouchKeysToAddedOwners(
            BackgroundSlot slot,
            byte[] namespace,
            Collection<Integer> refused,
            byte[][] keyBytes,
            Long wireTtl,
            BatchFollowUp batch) {
        if (refused.isEmpty()) return;
        try {
            maybeRefresh(true);
            List<AddedOwner> added = new ArrayList<>();
            claimAddedOwners(namespace, refused, keyBytes, batch.sent).forEach((owner, indices) -> {
                byte[][] ownerKeys = indices.stream().map(idx -> keyBytes[idx]).toArray(byte[][]::new);
                added.add(new AddedOwner(owner, ownerKeys, (positions, admit) -> {
                    byte[][] groupKeys = new byte[positions.size()][];
                    for (int i = 0; i < positions.size(); i++) {
                        groupKeys[i] = ownerKeys[positions.get(i)];
                    }
                    List<Connection.MultiEntry> entries;
                    boolean failed = true;
                    try {
                        entries = multiTouchChunked(
                                () -> memberConnection(owner),
                                namespace,
                                groupKeys,
                                wireTtl,
                                false,
                                false,
                                ignored -> admit,
                                (position, lost) -> {});
                        failed = false;
                    } catch (ChunkedFailure partial) {
                        entries = partial.partialEntries;
                    }
                    List<Integer> notAdmitted = new ArrayList<>();
                    for (int i = 0; i < positions.size(); i++) {
                        Connection.MultiEntry entry = entries.get(i);
                        if (entry == null && !failed) {
                            notAdmitted.add(positions.get(i));
                        } else if (entry == null || entry.wrongNode()) {
                            replicaWriteFailures.incrementAndGet();
                        }
                    }
                    return notAdmitted;
                }));
            });
            followUp(batch.call, slot, added);
        } catch (RuntimeException bug) {
            reportBackgroundWriteBug(bug);
        }
    }

    /**
     * The batch follow-up's claim (issue #2308): maps each added owner of the refreshed list to the
     * positions of {@code refused} it gets, claiming each in {@code sent} so that no other
     * follow-up of the call sends it again.
     */
    private Map<String, List<Integer>> claimAddedOwners(
            byte[] namespace, Collection<Integer> refused, byte[][] keyBytes, Map<Integer, Set<String>> sent) {
        Map<String, List<Integer>> byOwner = new LinkedHashMap<>();
        for (int idx : new java.util.TreeSet<>(refused)) {
            Set<String> owners = sent.computeIfAbsent(idx, ignored -> ConcurrentHashMap.newKeySet());
            for (String owner : ownerNames(namespace, keyBytes[idx])) {
                if (owners.add(owner))
                    byOwner.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(idx);
            }
        }
        return byOwner;
    }

    // ── INCR/DECR (issue #129) ───────────────────────────────────────
    // Deliberately NOT write()'s same-op-to-every-owner fan-out: replaying
    // the increment on a replica could let it drift from the primary
    // (e.g. an earlier replica-leg write dropped after a transient
    // failure, or the replica separately evicted/reset the key), so the
    // `i` op goes to the primary owner only, and — only once that leg has
    // actually succeeded — its literal resulting value (and TTL) is
    // forwarded to the remaining owners as an ordinary `set`, keeping
    // every replica byte-identical to the primary rather than merely
    // aiming for the same arithmetic.

    /**
     * INCR's own write driver (issue #129). Sends {@code i} to the primary owner only and awaits
     * it; a miss ({@code null}, mirroring {@link #getBytes(byte[], byte[])}'s own null-on-miss
     * convention) or {@link NanocachedException.NotNumeric} is returned/thrown directly without
     * touching any replica, since nothing was written. A hit's result is fanned out to the
     * remaining owners via {@link #replicateIncrResult} before being returned. {@link
     * #withWrongNodeRetry} already wraps a call to this whole method (see {@link #incr(byte[],
     * byte[], long)}) and retries it on {@code W} (stale routing) — since replication only ever
     * runs after the primary leg above has already returned successfully, that retry only ever
     * re-runs the primary leg again (a second, freshly routed primary attempt), never a duplicate
     * replica fan-out. It is NOT retried on {@code ConnectionLost} (issue #225 — {@code
     * retryConnectionFailure} false): INCR isn't idempotent, so the primary leg below already owns
     * the only safe retry, via {@link #applyReconnectingNonIdempotent}; see its doc for why a
     * redial is safe only when the request never reached the wire.
     */
    private Connection.IncrResult incrPrimaryThenReplicate(
            WriteOrder.Call call, byte[] namespace, byte[] key, long delta) {
        if (ring == null) {
            return applyReconnectingNonIdempotent(
                    this::singleConnection, connection -> connection.incr(namespace, key, delta));
        }

        List<String> names = ownerNames(namespace, key);
        if (names.isEmpty()) {
            throw new NanocachedException("nanocached: no owner is reachable for this key");
        }

        call.primary = names.get(0);
        Connection.IncrResult result = applyReconnectingNonIdempotent(
                () -> memberConnection(names.get(0)),
                primaryOp(call, connection -> connection.incr(namespace, key, delta)));
        if (result == null) {
            call.settle(false);
            return null;
        }

        replicateIncrResult(call, namespace, key, names, result);
        return result;
    }

    /**
     * Fans {@code result} — the primary's own literal INCR outcome, never replayed as another
     * {@code i} — out to {@code names}' remaining owners as a {@code set} carrying that exact value
     * and TTL. Mirrors {@link #write}'s own replica-leg scheduling ({@code fireAndForgetReplicas}
     * runs up to the configured cap in the background; the rest run concurrently and are joined
     * here), and the same expected-failure handling (swallowed, counted via {@link
     * #replicaWriteFailures}). Unlike {@link #write}, there is no primary failure for a genuine
     * replica-leg bug to attach to — the primary already succeeded by the time this runs — so any
     * bug that escapes a leg is simply logged via {@link #reportBackgroundWriteBug}, exactly as a
     * {@code fireAndForgetReplicas} leg's own bug already is.
     */
    private void replicateIncrResult(
            WriteOrder.Call call, byte[] namespace, byte[] key, List<String> names, Connection.IncrResult result) {
        byte[] valueBytes = Long.toString(result.value()).getBytes(StandardCharsets.US_ASCII);
        // Issue #1255: a background replica leg frames these after the call returned.
        byte[] ownedNamespace = ownedForBackground(namespace);
        byte[] ownedKey = ownedForBackground(key);
        replicateResultToReplicas(call, ownedNamespace, ownedKey, names, (connection, admit) -> {
            connection.set(ownedNamespace, ownedKey, valueBytes, result.ttlSeconds(), admit);
            return null;
        });
    }

    /**
     * Fans {@code op} — an already-decided result, never a condition or computation to redo — out
     * to {@code names}' remaining owners (index 1 onward). Shared by {@link #replicateIncrResult}
     * (issue #129) and compare-and-set's {@link #casPrimaryThenReplicate}/{@link
     * #casDeletePrimaryThenReplicate} (issue #141): all three run this only after a primary op has
     * already succeeded, so — unlike {@link #write}, which fans out concurrently with a
     * still-pending primary — there is never a primary failure for a replica-leg bug to attach to
     * here; one that escapes {@code op}'s own {@link NanocachedException}-only catch is simply
     * logged via {@link #reportBackgroundWriteBug}, exactly as a {@code fireAndForgetReplicas}
     * leg's own bug already is. Mirrors {@link #write}'s replica-leg scheduling otherwise: {@code
     * fireAndForgetReplicas} runs up to the configured cap in the background; the rest run
     * concurrently and are joined here, with every expected failure swallowed and counted via
     * {@link #replicaWriteFailures}.
     */
    private void replicateResultToReplicas(
            WriteOrder.Call call, byte[] namespace, byte[] key, List<String> names, WriteOp<Void> op) {
        replicateResultToReplicas(call, namespace, key, names, op, null);
    }

    /**
     * As {@link #replicateResultToReplicas(WriteOrder.Call, byte[], byte[], List, WriteOp)}, but {@code
     * backgroundSafeOp} — when non-null — lazily supplies a variant of {@code op} for any leg that
     * ends up running via the {@code fireAndForgetReplicas} background path, exactly mirroring
     * {@link #write}'s own {@code backgroundSafeOp} parameter (issue #326) — see that overload's
     * javadoc for the full rationale. {@link #replicateIncrResult} (issue #129) never needs this:
     * its {@code valueBytes} is always a fresh {@code Long.toString(...) .getBytes(...)} array,
     * never caller-owned, so it keeps calling the overload above unchanged. Only {@link
     * #casPrimaryThenReplicate} (issue #141) — whose {@code value} can be the caller's own array
     * when {@code compress} is off, see {@link #cas} — passes one.
     *
     * <p>{@code namespace} and {@code key} route a follow-up to a replica that answered {@code W}
     * (issue #2308): the primary has already succeeded, so it follows up whatever happens next.
     */
    private void replicateResultToReplicas(
            WriteOrder.Call call,
            byte[] namespace,
            byte[] key,
            List<String> names,
            WriteOp<Void> op,
            java.util.function.Supplier<WriteOp<Void>> backgroundSafeOp) {
        call.reached(names.get(0));
        call.settle(true);
        ReplicaFanout fan = new ReplicaFanout(call, names.subList(0, 1), true);
        List<CompletableFuture<Void>> replicaWrites =
                startReplicaWrites(names.subList(1, names.size()), op, backgroundSafeOp, null, namespace, key, fan);
        for (CompletableFuture<Void> pending : replicaWrites) {
            try {
                pending.join();
            } catch (CompletionException wrapped) {
                reportBackgroundWriteBug(unwrapReplicaBug(wrapped));
            }
        }
        finishReplicaWrites(fan, namespace, key, op);
    }

    // ── Compare-and-set (issue #141) ──────────────────────────────────
    // Same driver shape as INCR immediately above: only the key's primary
    // owner ever evaluates <cond>, and only once that leg has actually
    // succeeded is its result forwarded to the remaining owners — as an
    // ordinary set/delete, via replicateResultToReplicas — never by
    // replaying k/x itself. A replica evaluating the same condition
    // against its own possibly-different copy could reach a different
    // outcome than the primary just did.

    /**
     * putIfAbsent/replaceIfPresent/replace's write driver (issue #141). Sends {@code k} to the
     * primary owner only; a condition mismatch ({@code false}) is returned directly without
     * touching any replica, since nothing was written. A success is fanned out to the remaining
     * owners via {@link #replicateResultToReplicas}, carrying the exact same {@code value}/{@code
     * ttlSeconds} just written to the primary, before returning {@code true}. {@link
     * #withWrongNodeRetry} already wraps a call to this whole method (see {@link #cas}) and retries
     * it on {@code W} (stale routing) — since replication only ever runs after the primary leg
     * above has already returned successfully, that retry only ever re-runs the primary leg again,
     * never a duplicate replica fan-out. It is NOT retried on {@code ConnectionLost} (issue #225 —
     * {@code retryConnectionFailure} false): a CAS store isn't idempotent (a
     * successful-but-unacknowledged store must not be replayed only to be reported as a mismatch),
     * so the primary leg below already owns the only safe retry, via {@link
     * #applyReconnectingNonIdempotent}.
     */
    private boolean casPrimaryThenReplicate(
            WriteOrder.Call call, byte[] namespace, byte[] key, byte[] value, Long ttlSeconds, String cond) {
        if (ring == null) {
            return applyReconnectingNonIdempotent(
                    this::singleConnection, connection -> connection.casSet(namespace, key, value, ttlSeconds, cond));
        }

        List<String> names = ownerNames(namespace, key);
        if (names.isEmpty()) {
            throw new NanocachedException("nanocached: no owner is reachable for this key");
        }

        call.primary = names.get(0);
        boolean stored = applyReconnectingNonIdempotent(
                () -> memberConnection(names.get(0)),
                primaryOp(call, connection -> connection.casSet(namespace, key, value, ttlSeconds, cond)));
        if (!stored) {
            call.settle(false);
            return false;
        }

        // Issue #1255: a background replica leg frames these after the call returned.
        byte[] ownedNamespace = ownedForBackground(namespace);
        byte[] ownedKey = ownedForBackground(key);
        replicateResultToReplicas(
                call,
                ownedNamespace,
                ownedKey,
                names,
                (connection, admit) -> {
                    connection.set(ownedNamespace, ownedKey, value, ttlSeconds, admit);
                    return null;
                },
                () -> {
                    // issue #326: `value` here is cas()'s own `outgoing` — the caller's
                    // array when compress is off (never a copy on that branch; see
                    // set()'s matching comment). Same fix as write()'s: only a
                    // fireAndForgetReplicas leg that is actually going into the
                    // background gets this defensively-copied variant, since only that
                    // leg can still be running after casPrimaryThenReplicate (and so
                    // cas()) has already returned to the caller.
                    byte[] backgroundSafe = compress ? value : Arrays.copyOf(value, value.length);
                    return (connection, admit) -> {
                        connection.set(ownedNamespace, ownedKey, backgroundSafe, ttlSeconds, admit);
                        return null;
                    };
                });
        return true;
    }

    /**
     * deleteIfMatches's write driver (issue #141) — as {@link #casPrimaryThenReplicate}, but for
     * {@code x}/{@code remove(key, old)}: a success's replica leg is an ordinary (unconditional)
     * delete, since the primary's own successful digest match already proved the key existed. As
     * {@link #casPrimaryThenReplicate}, not retried on {@code ConnectionLost} by {@link
     * #withWrongNodeRetry} (issue #225): a successful-but-unacknowledged delete must not be
     * replayed only to be reported as a mismatch/missing key, so the primary leg below already owns
     * the only safe retry, via {@link #applyReconnectingNonIdempotent}.
     */
    private boolean casDeletePrimaryThenReplicate(WriteOrder.Call call, byte[] namespace, byte[] key, String cond) {
        if (ring == null) {
            return applyReconnectingNonIdempotent(
                    this::singleConnection, connection -> connection.casDelete(namespace, key, cond));
        }

        List<String> names = ownerNames(namespace, key);
        if (names.isEmpty()) {
            throw new NanocachedException("nanocached: no owner is reachable for this key");
        }

        call.primary = names.get(0);
        boolean deleted = applyReconnectingNonIdempotent(
                () -> memberConnection(names.get(0)),
                primaryOp(call, connection -> connection.casDelete(namespace, key, cond)));
        if (!deleted) {
            call.settle(false);
            return false;
        }

        // Issue #1255: a background replica leg frames these after the call returned.
        byte[] ownedNamespace = ownedForBackground(namespace);
        byte[] ownedKey = ownedForBackground(key);
        replicateResultToReplicas(call, ownedNamespace, ownedKey, names, (connection, admit) -> {
            connection.delete(ownedNamespace, ownedKey, admit);
            return null;
        });
        return true;
    }

    /**
     * Unwraps a replica leg's {@link CompletionException} (from {@link CompletableFuture#join})
     * down to the raw bug that caused it — a {@code Runnable} run via {@link
     * CompletableFuture#runAsync} can only ever throw unchecked, and replicaWrite's own catch
     * already narrows to {@code NanocachedException}, so whatever reaches here is a genuine
     * programming bug. Every exception escaping this SDK's public API must extend {@link
     * NanocachedException} or be the raw bug itself — never a {@link CompletionException} (audit
     * finding, see {@link #write}).
     *
     * <p>An {@link Error} cause (an {@code OutOfMemoryError}, a {@code LinkageError}, an {@code
     * AssertionError} under {@code -ea}) is returned as itself too, exactly as {@link #readHedged}
     * rethrows one (issue #1150); {@link #asRuntimeOrThrowError} is what turns it back into a throw
     * (issue #1215).
     */
    private static Throwable unwrapReplicaBug(CompletionException wrapped) {
        Throwable cause = wrapped.getCause();
        return cause instanceof RuntimeException || cause instanceof Error ? cause : wrapped;
    }

    /**
     * The bug {@link #unwrapReplicaBug} returned, as the unchecked value callers hand back to their
     * own caller: an {@link Error} is thrown right here instead (so it reaches the caller as
     * itself, never wrapped in a {@link CompletionException}), {@code null} stays {@code null}.
     */
    private static RuntimeException asRuntimeOrThrowError(Throwable bug) {
        if (bug instanceof Error error) throw error;
        return (RuntimeException) bug;
    }

    /**
     * Submits {@code replicaWrite} to {@link #replicaWriters}, falling back to running it inline on
     * this thread if the pool was concurrently shut down by {@link #close()} — the
     * synchronous-fallback counterpart of the fire-and-forget path's own {@code
     * RejectedExecutionException} handling in {@link #write}, so a write racing close() never
     * throws a raw {@link RejectedExecutionException} out to the caller (audit finding,
     * background-write permit leak on close race).
     */
    private CompletableFuture<Void> submitReplicaWrite(Runnable replicaWrite) {
        try {
            return CompletableFuture.runAsync(replicaWrite, replicaWriters);
        } catch (RejectedExecutionException rejected) {
            replicaWrite.run();
            return CompletableFuture.completedFuture(null);
        }
    }

    // ── CLEAR namespace / flush everything (issue #106) ─────────────

    /**
     * Fans a clear out to every node — {@code namespace == null} means {@code F} ({@link
     * #clearAll()}), otherwise {@code c <namespace>} ({@link #clear(byte[])}) — shared by both.
     * Single mode sends straight to the one connection, exactly like {@link #write}'s own {@code
     * ring == null} branch (no discovery to refresh from, so a failure here is only ever {@link
     * #applyReconnecting}'s one redial). Cluster mode sends to every node concurrently (client-side
     * replication's own {@link #replicaWriters} pool — a clear is exactly the kind of per-node
     * fan-out that pool already exists for), then — unlike a replica leg's failure, silently
     * tolerated there — retries once against a freshly refreshed node list on any failure, exactly
     * as {@link #withWrongNodeRetry} does for a {@code W}/dead-primary get/set/delete; a node still
     * failing after that retry fails this call, naming it, so a clear can never silently report
     * success while one node's data survives.
     */
    private void fanOutClear(WriteOrder.Call call, byte[] namespace) {
        if (ring == null) {
            applyReconnecting(this::singleConnection, connection -> {
                sendClear(connection, namespace, null);
                return null;
            });
            return;
        }

        Set<String> failed = clearFanOutOnce(call, allMemberNames(), namespace);
        if (failed.isEmpty()) return;

        maybeRefresh(true);
        failed = clearFanOutOnce(call, allMemberNames(), namespace);
        if (!failed.isEmpty()) {
            throw new NanocachedException("nanocached: clear failed on node(s): " + String.join(", ", failed));
        }
    }

    private static void sendClear(Connection connection, byte[] namespace, BooleanSupplier admit) {
        if (namespace == null) connection.clearAll(admit);
        else connection.clear(namespace, admit);
    }

    /**
     * Every member name in this client's current node list, snapshotted under {@link #stateLock}
     * (mirrors {@link #refreshNodeList}'s own {@code new ArrayList<>(members.keySet())}) — {@link
     * #fanOutClear}'s fan-out target. Distinct from {@link #ownerNames}, which ranks only a key's
     * few owners by HRW: a clear touches every node regardless of what it currently owns.
     */
    private List<String> allMemberNames() {
        synchronized (stateLock) {
            return new ArrayList<>(members.keySet());
        }
    }

    /**
     * Sends one clear pass concurrently to every name in {@code names}, on {@link #replicaWriters},
     * returning the names that failed rather than throwing — {@link #fanOutClear} decides whether
     * that's grounds for a refresh-and-retry or a final error. A connection-level failure counts as
     * a failure here; a genuine programming bug is not caught, and the first one propagates once
     * every leg has been joined ({@link #drainLegsKeepingFirstBug}), mirroring {@link #write}'s
     * replicaBug handling via {@link #unwrapReplicaBug}.
     */
    private Set<String> clearFanOutOnce(WriteOrder.Call call, List<String> names, byte[] namespace) {
        Set<String> failed = ConcurrentHashMap.newKeySet();
        List<CompletableFuture<Void>> futures = new ArrayList<>(names.size());
        for (String name : names) {
            futures.add(submitReplicaWrite(() -> {
                try {
                    applyReconnecting(() -> memberConnection(name), connection -> {
                        sendClear(connection, namespace, call.legTo(name));
                        return null;
                    });
                } catch (NanocachedException ignored) {
                    failed.add(name);
                }
            }));
        }

        // See drainLegsKeepingFirstBug's own doc comment (issue #233).
        RuntimeException bug = drainLegsKeepingFirstBug(futures);
        if (bug != null) throw bug;
        return failed;
    }

    // ── 遅延再接続 ────────────────────────────────────────────────

    private Connection singleConnection() {
        Connection current = single;
        if (!current.isClosed()) return current;

        synchronized (redialLocks.computeIfAbsent("", slot -> new Object())) {
            if (single.isClosed()) {
                // Issue #1542: a request that close() poisoned retries
                // through here. Without this check it would dial and
                // authenticate once more (up to the connect deadline) — and
                // in proxy mode re-fetch the roster from discovery and dial
                // other proxies — before the AlreadyClosed it ends in.
                if (closed) throw new NanocachedException.AlreadyClosed();
                // SDK proxy mode (issue #122): a dead proxy connection gets
                // its own reconnect strategy (retry the same proxy, then
                // re-fetch the roster) instead of the plain single-address
                // redial every other single-mode target uses.
                Connection fresh = viaProxy ? reconnectProxy() : dialWithCooldown(singleAddress);
                // close() may have run during the dial, after teardown() had
                // already closed the old connection: a connection installed
                // now would never be closed. Installed under stateLock, the
                // same lock teardown() closes under, so either close() sees
                // it or this sees close().
                synchronized (stateLock) {
                    if (closed) {
                        fresh.close();
                        throw new NanocachedException.AlreadyClosed();
                    }
                    single = fresh;
                }
            }
            return single;
        }
    }

    /**
     * SDK proxy mode reconnect (issue #122). Called with the single-mode redial lock already held,
     * exactly like {@link #dialWithCooldown}'s other callers. First retries {@link #singleAddress}
     * — the same proxy, which may simply have restarted — through {@link #dialWithCooldown} itself,
     * so a proxy that just failed stays "down" for the usual cooldown window instead of being
     * redialed on every call. Only once that fails does this re-fetch the roster ({@code Q}) from
     * discovery and, in random order, dial the rest of it through {@link #dialWithCooldown} too —
     * reusing the exact same per-address cooldown bookkeeping {@link #connectToOneProxy}'s initial
     * pick and every ordinary node redial already use, rather than a second reconnect machine built
     * for this mode.
     *
     * <p>While the proxy in use is in its cooldown, this fails at once with the stored error and
     * neither asks discovery nor dials anything: a failover (roster fetch plus dials) happens at
     * most once per cooldown period, as in the Python and Go SDKs.
     */
    private Connection reconnectProxy() {
        String previousAddress = singleAddress;
        // Issue #2167: the cooldown error is not a fresh dial failure. Treating
        // it as one fetched the roster from discovery on every request while
        // the proxy tier was down (two fetches per get, with its resend).
        CooldownEntry pinned = reconnectCooldowns.get(previousAddress);
        if (pinned != null && System.nanoTime() < pinned.untilNanos) {
            throw pinned.error;
        }
        try {
            return dialWithCooldown(previousAddress);
        } catch (RuntimeException sameProxyFailed) {
            if (endedByInterrupt(sameProxyFailed)) throw sameProxyFailed;
            List<DiscoveredNode> proxies = fetchProxyRoster();
            if (proxies == null || proxies.isEmpty()) {
                throw sameProxyFailed;
            }

            // Issue #296 removes the single previousAddress entry, but the
            // failover loop below also arms a cooldown for every candidate
            // proxy it tries and fails before one accepts — and in proxy
            // mode maybeRefresh's cluster-side prune (refreshNodeList) never
            // runs (ring stays null forever), so those entries, plus any for
            // a proxy the tier has since autoscaled away, would accumulate
            // in reconnectCooldowns for the client's whole lifetime. A fresh
            // roster is exactly the set of addresses that can still be
            // dialed, so drop every cooldown entry for an address no longer
            // in it; the loop then rearms only the ones it actually retries.
            Set<String> rosterAddresses = new HashSet<>();
            for (DiscoveredNode proxy : proxies) {
                rosterAddresses.add(proxy.address());
            }
            // The proxy in use keeps the cooldown its failed dial just armed,
            // even if discovery no longer lists it: until a failover succeeds
            // it is still the address the next request redials, and that
            // cooldown is what holds the next failover off (issue #2167). A
            // successful swap below removes it.
            rosterAddresses.add(previousAddress);
            reconnectCooldowns.keySet().retainAll(rosterAddresses);

            List<DiscoveredNode> shuffled = new ArrayList<>(proxies);
            java.util.Collections.shuffle(shuffled);
            RuntimeException lastError = sameProxyFailed;
            for (DiscoveredNode proxy : shuffled) {
                if (closed) throw new NanocachedException.AlreadyClosed();
                try {
                    Connection connection = dialWithCooldown(proxy.address());
                    singleAddress = proxy.address();
                    // Issue #296: maybeRefresh's own cooldown prune
                    // (refreshNodeList) never runs in proxy mode — it
                    // early-returns while ring stays null forever — so
                    // the entry armReconnectCooldown left behind for
                    // previousAddress above (the same-proxy retry that
                    // just failed) would otherwise sit in
                    // reconnectCooldowns forever: this client's own
                    // redial path never dials it again once singleAddress
                    // has moved on. Only prune when the address actually
                    // changed; dialWithCooldown already removed
                    // proxy.address()'s own entry on this successful dial.
                    if (!previousAddress.equals(singleAddress)) {
                        reconnectCooldowns.remove(previousAddress);
                    }
                    return connection;
                } catch (RuntimeException error) {
                    lastError = error;
                }
            }
            throw lastError;
        }
    }

    /**
     * SDK proxy mode (issue #122): re-fetches the proxy roster by walking {@link #addresses}
     * exactly like {@link #fetchNodeList} walks them for a cluster-mode node-list refresh — same
     * per-address tolerance for a busy/unreachable discovery seed, counted the same way via {@link
     * #refreshFailures} (this is a reconnect, so — like that method — it must never throw past its
     * caller). {@code null} means every address failed outright; a caller must still treat a
     * successfully-fetched but empty roster ({@code proxies.isEmpty()}) as "nothing to fail over
     * to" itself, since that's a legitimate — if inconvenient — answer, not a fetch failure.
     */
    private List<DiscoveredNode> fetchProxyRoster() {
        for (int index : addressIndexesFromLastAnswered()) {
            if (closed) break;
            Address address = addresses.get(index);
            Identify.Result identified;
            try {
                identified = Identify.connectAndIdentify(address.host(), address.port(), authSecret, tls, true);
            } catch (IOException | RuntimeException error) {
                continue;
            }
            if (identified instanceof Identify.NodeTarget node) {
                // The same misconfiguration connect() rejects outright —
                // but a reconnect must never throw past its caller, so
                // just close the socket and treat this seed as unusable.
                try {
                    node.socket().close();
                } catch (IOException ignored) {
                    // Best-effort cleanup.
                }
                continue;
            }
            List<DiscoveredNode> proxies = ((Identify.ProxyRosterTarget) identified).proxies();
            if (!proxies.isEmpty()) {
                preferredAddress = index;
                return proxies;
            }
            // An empty roster from this seed: try the next one, mirroring
            // fetchNodeList's identical treatment of an empty node list.
        }
        // One failure per fetch that produced no usable roster, however
        // many addresses were tried (the definition fetchNodeList's caller
        // counts by too).
        refreshFailures.incrementAndGet();
        return null;
    }

    private static boolean endedByInterrupt(Throwable error) {
        if (!Thread.currentThread().isInterrupted()) return false;
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.io.InterruptedIOException
                    && !(cause instanceof java.net.SocketTimeoutException)) {
                return true;
            }
            if (cause instanceof java.net.SocketException && "Closed by interrupt".equals(cause.getMessage())) {
                return true;
            }
        }
        return false;
    }

    private static final class RefreshInterrupted extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    /**
     * Redials {@code address}, honoring the per-address reconnect cooldown (see {@link
     * #reconnectCooldowns}): an address whose dial just failed stays "down" for {@code
     * reconnectCooldownNanos}, so a burst of calls routed to it — or one call every keep-alive tick
     * — fails immediately with the same error the dial itself produced, instead of each paying
     * another full connect timeout in turn. Callers must hold the redial lock for the relevant
     * slot.
     */
    private Connection dialWithCooldown(String address) {
        CooldownEntry cooldown = reconnectCooldowns.get(address);
        if (cooldown != null && System.nanoTime() < cooldown.untilNanos) {
            throw cooldown.error;
        }

        try {
            Connection connection = openNodeConnectionOrThrow(address);
            reconnectCooldowns.remove(address);
            return connection;
        } catch (RuntimeException error) {
            RuntimeException failure = isFailedDiscoveryReply(error)
                    ? new NanocachedException.ConnectionLost(
                            "nanocached: " + address + " no longer identifies as a cache node", null)
                    : error;
            if (!endedByInterrupt(failure)) armReconnectCooldown(address, failure);
            throw failure;
        }
    }

    /**
     * Arms {@code address}'s reconnect cooldown with {@code error}: a call routed to it during
     * {@link #reconnectCooldownNanos} fails immediately with this same error instead of paying
     * another full connect timeout. Shared by {@link #dialWithCooldown}'s own failed redial and,
     * for issue #67, {@link #openCluster} installing a member whose bootstrap dial failed — the
     * same mechanism either way, so a node discovery still lists but that couldn't be reached is
     * treated identically whether it died before or after this client bootstrapped.
     */
    private void armReconnectCooldown(String address, RuntimeException error) {
        // disableReconnectCooldown() (Options): never record a cooldown
        // entry at all, so every dial to this address keeps paying its
        // own full connect attempt instead of ever hitting the
        // fast-rejection branch in dialWithCooldown.
        if (!reconnectCooldownDisabled) {
            long now = System.nanoTime();
            // Issue #486: drop every entry whose window has already passed
            // while we're here — an expired entry is inert (dialWithCooldown
            // checks the deadline on every read) and would otherwise only
            // go away on a successful redial of that exact address or a
            // node-list refresh, neither of which proxy mode ever does. This
            // keeps the map bounded by the addresses that failed within the
            // last reconnectCooldown, whichever code path dials.
            reconnectCooldowns
                    .entrySet()
                    .removeIf(entry -> !entry.getKey().equals(address) && now >= entry.getValue().untilNanos);
            reconnectCooldowns.put(address, new CooldownEntry(now + reconnectCooldownNanos, error));
        }
    }

    private Connection memberConnection(String name) {
        Member member;
        synchronized (stateLock) {
            member = members.get(name);
        }
        if (member == null) {
            // Connection-classified (issue #8): the usual cause is a
            // refresh racing this operation, which the refresh-and-retry
            // layer heals.
            throw new NanocachedException.ConnectionLost("nanocached: " + name + " has no open connection", null);
        }
        // member.connection is null for a member listed by discovery but
        // unreachable when this client bootstrapped (issue #67) — treated
        // exactly like a closed connection: fall through to redial it,
        // honoring the same reconnect cooldown a mid-life death would.
        if (member.connection != null && !member.connection.isClosed()) return member.connection;

        // Concurrent requests finding the same dead connection share one
        // dial: the first thread in redials, the rest wait then reuse.
        synchronized (redialLocks.computeIfAbsent(name, slot -> new Object())) {
            synchronized (stateLock) {
                Member current = members.get(name);
                if (current == null) {
                    throw new NanocachedException.ConnectionLost(
                            "nanocached: " + name + " left the cluster while reconnecting", null);
                }
                member = current;
            }
            if (member.connection != null && !member.connection.isClosed()) return member.connection;
            // Issue #1229: a request whose connection close() just poisoned
            // retries through here. openNodeConnection only looks at `closed`
            // after the dial and Identify, so without this check that retry
            // would connect and authenticate once more (up to the connect
            // deadline) before throwing the same AlreadyClosed.
            if (closed) throw new NanocachedException.AlreadyClosed();
            Connection connection = dialWithCooldown(member.address);
            // Issue #1543: the dial ran outside stateLock, so close() or a
            // refresh that dropped this member may have run meanwhile. The
            // connection would then hang off a Member nothing reaches any
            // more (or that teardown() already passed), and its socket and
            // reader thread would live until the server's idle timeout.
            // Re-checked under the lock both of them pick what to close under.
            synchronized (stateLock) {
                if (closed) {
                    connection.close();
                    throw new NanocachedException.AlreadyClosed();
                }
                if (members.get(name) != member) {
                    connection.close();
                    throw new NanocachedException.ConnectionLost(
                            "nanocached: " + name + " left the cluster while reconnecting", null, true);
                }
                member.connection = connection;
            }
            return connection;
        }
    }

    private Connection openNodeConnectionOrThrow(String address) {
        try {
            return openNodeConnection(address);
        } catch (IOException error) {
            throw new NanocachedException.ConnectionLost(
                    "nanocached: could not connect to " + address + ": " + error.getMessage(), error);
        }
    }

    /**
     * {@code null} on anything {@link Connection#parseNonNegativeInt} would reject — every SDK
     * exception must extend {@link NanocachedException}, so a raw {@link NumberFormatException}
     * must never escape a discovery response's port field, and (issue #462) a leading {@code '+'} —
     * which {@link Integer#parseInt} alone would silently accept — must be rejected too.
     * Out-of-range ports are rejected here too: {@code new InetSocketAddress(host, port)} in {@code
     * Identify.open} throws a raw {@link IllegalArgumentException} outside 0-65535, which the
     * get/set/delete reconnect path does not catch. Mirrors .NET's {@code int.TryParse} handling at
     * the same spot (Identify.SplitHostPort).
     */
    private static Integer parsePort(String text) {
        int port = Connection.parseNonNegativeInt(text);
        return port < 0 || port > 65535 ? null : port;
    }

    /**
     * The failure of a dial to a ring member that answered the {@code A} handshake with something
     * that is not a handshake reply (issue #1671): a connection failure that never sent a request,
     * handled as for a dead node -- a forced refresh and a reroute -- rather than the plain
     * exception the handshake itself raises.
     */
    private static NanocachedException.ConnectionLost handshakeNotSent(String address) {
        return new NanocachedException.ConnectionLost(
                "nanocached: unexpected response to A from " + address, null, true);
    }

    private static boolean isFailedDiscoveryReply(Exception dialError) {
        return dialError instanceof NanocachedException.DiscoveryBusy
                || dialError.getClass() == NanocachedException.class;
    }

    private Connection openNodeConnection(String address) throws IOException {
        int separator = address.lastIndexOf(':');
        Integer port = separator == -1 ? null : parsePort(address.substring(separator + 1));
        if (separator == -1 || port == null) {
            throw new NanocachedException.ConnectionLost(
                    "nanocached: invalid node address from discovery server: " + address, null, true);
        }
        String host = address.substring(0, separator);

        Identify.Result identified;
        try {
            identified = Identify.connectAndIdentify(host, port, authSecret, tls);
        } catch (Identify.UnexpectedHandshakeReply garbage) {
            throw handshakeNotSent(address);
        }
        if (!(identified instanceof Identify.NodeTarget node)) {
            // Connection-classified (issue #8): a topology change, healed
            // by the refresh-and-retry layer — unlike an auth failure,
            // which stays a plain (non-retryable) exception.
            throw new NanocachedException.ConnectionLost(
                    "nanocached: " + address + " no longer identifies as a cache node", null);
        }
        if (closed) {
            try {
                node.socket().close();
            } catch (IOException ignored) {
                // Best-effort cleanup on the close race.
            }
            throw new NanocachedException.AlreadyClosed();
        }
        return newTrackedConnection(node);
    }

    /**
     * Wraps {@code node}'s socket in a {@link Connection}, incrementing this client's open-sockets count
     * under {@link #targetKey} and arranging for it to be decremented the moment that connection
     * closes for any reason — self-poisoning on a protocol error, a refresh dropping the node, a
     * lazy redial discarding it, or {@link #close()}.
     *
     * <p>{@link Connection}'s constructor calls {@code socket .getInputStream()}/{@code
     * getOutputStream()}, which can throw {@link IOException} (e.g. the socket died between accept
     * and here). If that happens after {@link #trackOpenTarget} already ran, both the open-target
     * counter and the socket itself would otherwise leak — nothing else ever closes a socket whose
     * {@code Connection} never got built. On that failure, undo the tracking and close the socket
     * (suppressing a close error — the constructor's is the interesting one) before rethrowing.
     */
    private Connection newTrackedConnection(Identify.NodeTarget node) throws IOException {
        trackOpenTarget(targetKey);
        try {
            return new Connection(
                    node.socket(),
                    node.transport(),
                    node.tagged(),
                    () -> untrackOpenTarget(targetKey),
                    transientRetries::incrementAndGet);
        } catch (IOException | RuntimeException error) {
            untrackOpenTarget(targetKey);
            try {
                node.transport().close();
            } catch (IOException ignored) {
                // The original failure is the interesting one.
            }
            throw error;
        }
    }

    // ── ノードリスト更新 ──────────────────────────────────────────

    private void maybeRefresh(boolean force) {
        // A closed client never refreshes: close() lets a multi-key
        // operation already in flight finish, and one whose leg failed would
        // otherwise run its forced refresh anyway — a discovery round trip
        // (up to the connect timeout) and dials of new nodes on a client
        // whose connections are being torn down. Python and TypeScript have
        // the same entry guard; it is checked again under refreshLock for a
        // caller that queued behind a refresh while close() ran.
        if (closed || ring == null) return;
        if (!force && !nodeListIsStale()) return;

        // Forced refreshes are single-flight: N callers hitting the same
        // dead node used to run N full refreshes one after another (each a
        // discovery round trip, up to the connect timeout when discovery
        // is slow), and the last caller waited behind N - 1 results it did
        // not need. A forced caller reuses a refresh only if that refresh
        // STARTED after the moment it saw its failure (issue #1582): one
        // already in flight then had read discovery's list before the
        // failure, may still name the node that failed, and would send the
        // caller's one retry straight back to it. Such a refresh is waited
        // out, and the caller then runs or joins one that started later.
        long observed = System.nanoTime();
        // A caller that has to queue behind another refresh waited out one
        // that was in flight when it arrived.
        boolean waited = false;
        if (!refreshLock.tryLock()) {
            waited = true;
            refreshLock.lock();
        }
        try {
            if (closed) return;
            if (!force && !nodeListIsStale()) return;
            if (force && lastFetchStartedNanos - observed >= 0) return;
            if (force && lastRefreshEnded) {
                // Minimum interval between forced refreshes, measured from
                // the end of the last refresh (successful or not). A caller
                // that found the gate free and a refresh finished within
                // the window reuses it: its list is the freshest discovery
                // will hand out at this rate. A caller that waited behind
                // an older refresh cannot (that one began before its
                // failure), so its follow-up starts once the window has
                // passed, and the callers queued behind it then find a
                // refresh that started after their failure and share it.
                long waitNanos = FORCED_REFRESH_MIN_INTERVAL.toNanos() - (System.nanoTime() - lastRefreshEndNanos);
                if (waitNanos > 0) {
                    if (!waited) return;
                    try {
                        TimeUnit.NANOSECONDS.sleep(waitNanos);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (closed) return;
                }
            }
            long previousFetchStarted = lastFetchStartedNanos;
            lastFetchStartedNanos = System.nanoTime();
            boolean interrupted = false;
            try {
                refreshNodeList();
            } catch (RefreshInterrupted ended) {
                interrupted = true;
            } finally {
                if (interrupted) {
                    lastFetchStartedNanos = previousFetchStarted;
                } else {
                    lastRefreshEndNanos = System.nanoTime();
                    lastRefreshEnded = true;
                }
            }
        } finally {
            refreshLock.unlock();
        }
    }

    private void refreshNodeList() {
        Identify.ClusterTarget cluster = fetchNodeList();
        if (cluster == null) {
            lastFetchNanos = System.nanoTime();
            // Every address was unreachable, not a discovery server, or
            // listed no node: one failure for this refresh, as in the Go
            // and Rust SDKs (stats().refreshFailures counts refreshes that
            // did not produce a usable node list).
            refreshFailures.incrementAndGet();
            return;
        }

        // Dialing newly listed nodes happens *outside* stateLock
        // (mirroring .NET's RefreshNodeListAsync): every get/set/delete
        // routes through stateLock (ownerNames/memberConnection), so a
        // blocking connect held under it — up to CONNECT_TIMEOUT_MS per
        // new node — would stall all traffic for the whole dial phase.
        // Under the lock we only reconcile the member map and collect
        // which nodes still need a connection.
        // Deduped once, up front (issue #461): cluster.nodes() can list a
        // name more than once, and members isn't updated with this
        // refresh's new nodes until the dial loop below completes, so
        // without this a duplicated name would pass the `existing ==
        // null` check twice and get dialed and installed twice — the
        // second install silently leaking the first's connection (see
        // dedupeDiscoveredNodes's doc).
        List<DiscoveredNode> discovered = dedupeDiscoveredNodes(cluster.nodes());
        List<DiscoveredNode> toOpen = new ArrayList<>();
        Map<String, DiscoveredNode> byName = new LinkedHashMap<>();
        Set<String> listedAddresses = new HashSet<>();
        for (DiscoveredNode node : discovered) {
            byName.put(node.name(), node);
            listedAddresses.add(node.address());
        }
        // Nodes that left the roster are NOT removed here but in the final
        // swap below, together with the ring (issue #1733): removing them
        // now, then dialing for up to CONNECT_TIMEOUT_MS, left the old ring
        // routing keys to members already gone ("no connection") for the
        // whole dial phase. Go and Rust publish members and ring together.
        synchronized (stateLock) {
            for (DiscoveredNode node : discovered) {
                Member existing = members.get(node.name());
                if (existing != null) {
                    existing.address = node.address();
                } else {
                    toOpen.add(node);
                }
            }
        }

        // Dial the new nodes concurrently (issue #227, as in the .NET SDK), in
        // waves of at most MAX_BOOTSTRAP_DIALER_THREADS, as openCluster does: this runs under
        // refreshLock, which every caller of beforeOperation can end up
        // waiting on, so k blackholed new nodes dialed one at a time (each up
        // to CONNECT_TIMEOUT_MS) would block them for k connect timeouts.
        // Every outcome is gathered first and installed under one lock.
        List<DialOutcome> outcomes = dialConcurrently(toOpen, this::dialRefreshNode);

        List<Connection> departed = new ArrayList<>();
        synchronized (stateLock) {
            if (closed) {
                // close() ran while we were dialing (issue #10):
                // installing these sockets now would leak them.
                for (DialOutcome outcome : outcomes) {
                    if (outcome.connection != null) outcome.connection.close();
                }
                return;
            }
            members.entrySet().removeIf(entry -> {
                if (!byName.containsKey(entry.getKey())) {
                    // null for a member that was never reached (issue #67)
                    // — nothing to close in that case.
                    Connection stale = entry.getValue().connection;
                    if (stale != null) departed.add(stale);
                    // Node names are per-process UUIDs; a departed node's
                    // redial gate would otherwise leak forever (issue #12).
                    redialLocks.remove(entry.getKey());
                    return true;
                }
                return false;
            });
            // Same leak on the per-address cooldown map: the cooldown
            // entry (if any) of an address the list no longer names would
            // otherwise linger forever (audit finding, unpruned
            // reconnectCooldowns).
            reconnectCooldowns.keySet().retainAll(listedAddresses);
            for (int i = 0; i < toOpen.size(); i++) {
                DiscoveredNode node = toOpen.get(i);
                DialOutcome outcome = outcomes.get(i);
                if (outcome.connection != null) {
                    members.put(node.name(), new Member(node.address(), outcome.connection));
                    reconnectCooldowns.remove(node.address());
                    continue;
                }
                // Silent by design: the stderr narration this once had was
                // removed by the #25/#27 API-unification work — not issue
                // #12, which is only the redial-gate pruning above — since
                // a per-node connect failure here changes no behavior and
                // isn't worth a warning on every refresh. Not counted in
                // stats().refreshFailures: the node list itself was usable,
                // and the node stays a member that is dialed again on use.
                // Install the just-discovered node without a connection and
                // arm its cooldown instead of leaving it out of the ring
                // (issue #67, matching openCluster and the Go/Rust/.NET/
                // Python/TS SDKs): the ring ranks by the full candidate set,
                // so dropping a new node on a failed dial would make this
                // client's primary/replica choice for keys near it disagree
                // with every peer that did reach it until the next refresh
                // (extra W answers and refreshes); kept, its keys fail over
                // per request and its next use redials it. A hard failure
                // (an unparseable address) is kept the same way, holding its own error in the
                // cooldown: every peer ranks the node whatever its address
                // turns out to be, and discovery dropping it ends it.
                members.put(node.name(), new Member(node.address(), null));
                if (!outcome.skippedForCooldown) armReconnectCooldown(node.address(), outcome.error);
            }
            ring = new HashRing(new ArrayList<>(members.keySet()));
            replication = cluster.replication();
            lastFetchNanos = System.nanoTime();
            retiring.removeIf(Connection::isClosed);
            retiring.addAll(departed);
        }
        // Outside stateLock, which every operation takes to route.
        for (Connection connection : departed) connection.closeAfterUnrepeatableReplies();
    }

    /** Walks every address (discovery HA); {@code null} means keep the last-known list. */
    private Identify.ClusterTarget fetchNodeList() {
        boolean interrupted = false;
        for (int index : addressIndexesFromLastAnswered()) {
            if (closed) break;
            Address address = addresses.get(index);
            Identify.Result identified;
            try {
                identified = Identify.connectAndIdentify(address.host(), address.port(), authSecret, tls);
            } catch (IOException | RuntimeException error) {
                // Silent by design — refresh is opportunistic/best-effort
                // and must never fail the caller's operation, consistent
                // with client-side replication's eventual-consistency model. The next
                // refresh retries; counted via stats().refreshFailures (once
                // per refresh, by refreshNodeList).
                interrupted |= endedByInterrupt(error);
                continue;
            }
            if (identified instanceof Identify.NodeTarget node) {
                try {
                    node.socket().close();
                } catch (IOException ignored) {
                    // One-shot probe cleanup.
                }
                continue;
            }
            Identify.ClusterTarget cluster = (Identify.ClusterTarget) identified;
            if (cluster.nodes().isEmpty()) {
                continue;
            }
            preferredAddress = index;
            return cluster;
        }
        if (interrupted) throw new RefreshInterrupted();
        return null;
    }

    // ── keep-alive ────────────────────────────────────────────────

    private void startKeepAlive() {
        // Always on, with an internal interval (issue #27): half the
        // server's 60s idle timeout. Each tick pings every connection idle
        // for at least half an interval (issue #1894), so a healthy
        // connection goes at most 1.5 intervals (45s) without traffic —
        // 15s short of the server's cutoff. Package-visible only so tests
        // can shorten it.
        Duration interval = Duration.ofMillis(keepAliveIntervalMillis);

        // A small pool, not a single thread: the tick below only decides
        // which connections need a ping and hands each to the pool, so one
        // half-open node, whose ping blocks for the whole request timeout
        // (30s), can't delay the pings to every other member until ~60s
        // idle, which is the server's idle limit (issue #192, as fixed in
        // the Go SDK). pingsInFlight keeps a hung node to one pinned
        // thread: later ticks skip a connection whose last ping hasn't
        // returned. Threads are created on demand and are daemons.
        keepAlive = Executors.newScheduledThreadPool(MAX_KEEPALIVE_THREADS, runnable -> {
            Thread thread = new Thread(runnable, "nanocached-keepalive");
            thread.setDaemon(true);
            return thread;
        });
        Set<Connection> pingsInFlight = ConcurrentHashMap.newKeySet();
        keepAlive.scheduleAtFixedRate(
                () -> {
                    List<Connection> connections = new ArrayList<>();
                    synchronized (stateLock) {
                        if (single != null) connections.add(single);
                        for (Member member : members.values()) {
                            // null for a member never reached (issue #67) — stays
                            // lazy, exactly like a closed connection, until a
                            // foreground request redials it.
                            if (member.connection != null) connections.add(member.connection);
                        }
                    }
                    for (Connection connection : connections) {
                        if (connection.isClosed()) continue; // dead ones stay lazy
                        // Issue #1894: skip only a connection used within the last
                        // half interval. Skipping every one idle for less than a
                        // full interval left a connection used just after a tick
                        // unpinged until almost two intervals — the server's 60s
                        // idle limit — so any tick drift let the server close it.
                        if (connection.idleNanos() < interval.toNanos() / 2) continue;
                        if (!pingsInFlight.add(connection)) continue;
                        try {
                            keepAlive.execute(() -> {
                                try {
                                    // Any parseable reply proves liveness — N, or W from a
                                    // non-owner — and resets the server's idle timer.
                                    connection.get(KEEPALIVE_KEY);
                                } catch (RuntimeException ignored) {
                                    // Keep-alive failures never surface; use redials lazily.
                                } finally {
                                    pingsInFlight.remove(connection);
                                }
                            });
                        } catch (RejectedExecutionException shutDown) {
                            // close() is tearing the pool down; nothing left to ping for.
                            pingsInFlight.remove(connection);
                            return;
                        }
                    }
                },
                interval.toNanos(),
                interval.toNanos(),
                TimeUnit.NANOSECONDS);
    }
}
