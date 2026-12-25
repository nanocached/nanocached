package org.nanocached;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
    }

    record Sorted(List<Integer> ready, List<Integer> blocked, CompletableFuture<Void> undecided) {}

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
        volatile boolean mayHaveWritten;

        private Call(WriteOrder order, String namespace, boolean writes) {
            this.order = order;
            this.namespace = namespace;
            this.writes = writes;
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
                        if (wrote.test(id)) entry.written = Math.max(entry.written, began);
                    }
                }
            }
            outcome.complete(null);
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

        BooleanSupplier admits(List<byte[]> followed) {
            if (order == null) return null;
            return () -> {
                synchronized (order) {
                    for (byte[] key : followed) {
                        KeyWrites entry = entryOf(key);
                        if (entry.written > settledAt || undecidedAfter(entry) != null) return false;
                    }
                    return true;
                }
            };
        }

        private KeyWrites entryOf(byte[] key) {
            return order.keys.get(new ScopedKey(namespace, text(key)));
        }

        private Call undecidedAfter(KeyWrites entry) {
            for (Call call : entry.undecided) {
                if (call.began > settledAt) return call;
            }
            return null;
        }
    }
}
