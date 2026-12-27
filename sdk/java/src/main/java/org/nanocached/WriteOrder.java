package org.nanocached;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

final class WriteOrder {
    private record ScopedKey(String namespace, String key) {}

    private static final class KeyWrites {
        int calls;
        long written;
        final List<Call> undecided = new ArrayList<>();
        final Map<String, Long> sentTo = new HashMap<>();

        void markSent(String node, long began) {
            sentTo.merge(node, began, Math::max);
        }
    }

    record Sorted(List<Integer> ready, List<Integer> blocked, CompletableFuture<Void> undecided) {}

    interface Admission {
        BooleanSupplier check(byte[][] keys);

        default boolean overtaken(byte[] key) {
            return false;
        }
    }

    static final class NotAdmitted extends RuntimeException {
        NotAdmitted() {
            super("nanocached: a later write to the key came first");
        }
    }

    private final Map<ScopedKey, KeyWrites> keys = new HashMap<>();
    private long last;

    static Call untracked() {
        return new Call(null, "", true);
    }

    Call begin(byte[] namespace, boolean writes, byte[]... keyBytes) {
        Call call = new Call(this, text(namespace), writes);
        for (byte[] bytes : keyBytes) call.keys.add(new ScopedKey(call.namespace, text(bytes)));
        synchronized (this) {
            enter(call);
        }
        return call;
    }

    Call beginClear(byte[] namespace) {
        String cleared = text(namespace);
        return beginClear(cleared::equals);
    }

    Call beginClearAll() {
        return beginClear(namespace -> true);
    }

    private synchronized Call beginClear(Predicate<String> covers) {
        Call call = new Call(this, "", true);
        for (ScopedKey id : keys.keySet()) {
            if (covers.test(id.namespace)) call.keys.add(id);
        }
        enter(call);
        return call;
    }

    private void enter(Call call) {
        call.began = ++last;
        for (ScopedKey id : call.keys) {
            KeyWrites entry = keys.computeIfAbsent(id, ignored -> new KeyWrites());
            entry.calls++;
            if (call.writes) entry.undecided.add(call);
        }
    }

    synchronized int trackedKeys() {
        return keys.size();
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.ISO_8859_1);
    }

    static final class Call implements AutoCloseable {
        private final WriteOrder order;
        private final String namespace;
        private final boolean writes;
        private final Set<ScopedKey> keys = new LinkedHashSet<>();
        private final CompletableFuture<Void> outcome = new CompletableFuture<>();
        private int holders = 1;
        private long began;
        private long settledAt;
        private boolean settled;
        volatile String primary;
        volatile NanocachedException.ConnectionLost lostReply;

        private Call(WriteOrder order, String namespace, boolean writes) {
            this.order = order;
            this.namespace = namespace;
            this.writes = writes;
        }

        boolean mayHaveWritten() {
            return lostReply != null;
        }

        void settle(boolean wrote) {
            settle(id -> wrote);
        }

        void settle(Collection<byte[]> written) {
            if (order == null) return;
            Set<String> wrote = new HashSet<>();
            for (byte[] key : written) wrote.add(text(key));
            settle(id -> wrote.contains(id.key));
        }

        private void settle(Predicate<ScopedKey> wrote) {
            if (order == null) return;
            synchronized (order) {
                if (settled) return;
                settled = true;
                settledAt = order.last;
                if (writes) {
                    for (ScopedKey id : keys) {
                        KeyWrites entry = order.keys.get(id);
                        entry.undecided.remove(this);
                        if (!wrote.test(id)) continue;
                        entry.written = Math.max(entry.written, began);
                    }
                }
            }
            outcome.complete(null);
        }

        void reached(String node) {
            if (order == null || !writes) return;
            synchronized (order) {
                for (ScopedKey id : keys) order.keys.get(id).markSent(node, began);
            }
        }

        void retain() {
            if (order == null) return;
            synchronized (order) {
                holders++;
            }
        }

        void release() {
            if (order == null) return;
            synchronized (order) {
                if (--holders > 0) return;
                for (ScopedKey id : keys) {
                    if (--order.keys.get(id).calls == 0) order.keys.remove(id);
                }
            }
        }

        @Override
        public void close() {
            settle(true);
            release();
        }

        Sorted sort(byte[][] followed, List<Integer> remaining) {
            if (order == null) return new Sorted(remaining, List.of(), null);
            List<Integer> ready = new ArrayList<>();
            List<Integer> blocked = new ArrayList<>();
            CompletableFuture<Void> undecided = null;
            synchronized (order) {
                for (int position : remaining) {
                    KeyWrites entry = entryOf(followed[position]);
                    if (entry.written > settledAt) continue;
                    Call later = undecidedAfter(entry);
                    if (later == null) {
                        ready.add(position);
                    } else {
                        blocked.add(position);
                        if (undecided == null) undecided = later.outcome;
                    }
                }
            }
            return new Sorted(ready, blocked, undecided);
        }

        BooleanSupplier legTo(String node) {
            return order == null ? null : legTo(node, keys);
        }

        Admission batchLegTo(String node) {
            if (order == null) return ignored -> null;
            return new Admission() {
                @Override
                public BooleanSupplier check(byte[][] sent) {
                    return legTo(
                            node, Arrays.stream(sent).map(Call.this::scoped).toList());
                }

                @Override
                public boolean overtaken(byte[] key) {
                    synchronized (order) {
                        return overtakenAt(node, scoped(key));
                    }
                }
            };
        }

        private BooleanSupplier legTo(String node, Collection<ScopedKey> sent) {
            return () -> {
                synchronized (order) {
                    for (ScopedKey id : sent) {
                        if (overtakenAt(node, id)) return false;
                    }
                    if (writes) {
                        for (ScopedKey id : sent) order.keys.get(id).markSent(node, began);
                    }
                    return true;
                }
            };
        }

        private boolean overtakenAt(String node, ScopedKey id) {
            return settled && order.keys.get(id).sentTo.getOrDefault(node, 0L) > settledAt;
        }

        BooleanSupplier admits(String node, List<byte[]> followed) {
            if (order == null) return null;
            return () -> {
                synchronized (order) {
                    for (byte[] key : followed) {
                        KeyWrites entry = entryOf(key);
                        if (entry.written > settledAt || undecidedAfter(entry) != null) return false;
                    }
                    if (writes) {
                        for (byte[] key : followed) entryOf(key).markSent(node, began);
                    }
                    return true;
                }
            };
        }

        private KeyWrites entryOf(byte[] key) {
            return order.keys.get(scoped(key));
        }

        private ScopedKey scoped(byte[] key) {
            return new ScopedKey(namespace, text(key));
        }

        private Call undecidedAfter(KeyWrites entry) {
            for (Call call : entry.undecided) {
                if (call.began > settledAt) return call;
            }
            return null;
        }
    }
}
