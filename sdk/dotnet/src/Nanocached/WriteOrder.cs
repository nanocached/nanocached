namespace Nanocached;

internal sealed class WriteOrder
{
    private readonly object _lock = new();
    private readonly Dictionary<ScopedKey, KeyWrites> _keys = new();
    private long _last;

    public int TrackedKeys
    {
        get
        {
            lock (_lock) return _keys.Count;
        }
    }

    public WriteCall Begin(byte[] namespaceBytes, IReadOnlyList<byte[]> keys, bool writes)
    {
        ScopedKey[] ids = keys.Select(key => new ScopedKey(namespaceBytes, key)).ToArray();
        lock (_lock) return Enter(ids, writes);
    }

    public WriteCall BeginClear(byte[]? namespaceBytes)
    {
        lock (_lock)
        {
            return Enter(
                _keys.Keys.Where(id => namespaceBytes is null || id.IsIn(namespaceBytes)).ToArray(), writes: true);
        }
    }

    private WriteCall Enter(ScopedKey[] ids, bool writes)
    {
        var call = new WriteCall(this, ids, writes, ++_last);
        foreach (ScopedKey id in ids)
        {
            if (!_keys.TryGetValue(id, out KeyWrites? entry))
            {
                entry = new KeyWrites();
                _keys[id] = entry;
            }
            entry.Calls++;
            if (writes) entry.Undecided.Add(call);
        }
        return call;
    }

    internal readonly struct ScopedKey : IEquatable<ScopedKey>
    {
        private readonly byte[] _namespace;
        private readonly byte[] _key;

        public ScopedKey(byte[] namespaceBytes, byte[] key)
        {
            _namespace = namespaceBytes;
            _key = key;
        }

        public bool IsIn(byte[] namespaceBytes) => _namespace.AsSpan().SequenceEqual(namespaceBytes);

        public bool Equals(ScopedKey other) => IsIn(other._namespace) && _key.AsSpan().SequenceEqual(other._key);

        public override bool Equals(object? obj) => obj is ScopedKey other && Equals(other);

        public override int GetHashCode()
        {
            var hash = new HashCode();
            hash.AddBytes(_namespace);
            hash.AddBytes(_key);
            return hash.ToHashCode();
        }
    }

    internal sealed class KeyWrites
    {
        public int Calls;
        public long Written;
        public readonly List<WriteCall> Undecided = new();
    }

    internal sealed class WriteCall : IDisposable
    {
        private readonly WriteOrder? _order;
        private readonly ScopedKey[] _keys = Array.Empty<ScopedKey>();
        private readonly bool _writes;
        private readonly long _began;
        private int _holders = 1;
        private bool _settled;
        private long _settledAt;
        private TaskCompletionSource? _settledSignal;
        private volatile bool _mayHaveWritten;

        public WriteCall()
        {
        }

        public WriteCall(WriteOrder order, ScopedKey[] keys, bool writes, long began)
        {
            _order = order;
            _keys = keys;
            _writes = writes;
            _began = began;
        }

        public string? Primary { get; set; }

        public bool IsTracked => _order is not null;

        public int KeyCount => _keys.Length;

        public bool MayHaveWritten
        {
            get => _mayHaveWritten;
            set => _mayHaveWritten = value;
        }

        public void Settle(bool wrote) => Settle(_ => wrote);

        public void Settle(Func<int, bool> wrote)
        {
            if (_order is null) return;
            lock (_order._lock)
            {
                if (_settled) return;
                _settled = true;
                _settledAt = _order._last;
                if (_writes)
                {
                    for (int i = 0; i < _keys.Length; i++)
                    {
                        KeyWrites entry = _order._keys[_keys[i]];
                        entry.Undecided.Remove(this);
                        if (wrote(i)) entry.Written = Math.Max(entry.Written, _began);
                    }
                }
                _settledSignal?.TrySetResult();
            }
        }

        public void Retain() => Interlocked.Increment(ref _holders);

        public void Release()
        {
            if (Interlocked.Decrement(ref _holders) > 0 || _order is null) return;
            lock (_order._lock)
            {
                foreach (ScopedKey id in _keys)
                {
                    if (--_order._keys[id].Calls == 0) _order._keys.Remove(id);
                }
            }
        }

        public void Dispose()
        {
            Settle(wrote: true);
            Release();
        }

        public (List<int> Ready, List<int> Blocked, Task Wait) SortFollowUp(
            byte[] namespaceBytes, IReadOnlyList<byte[]> keys, IReadOnlyList<int> remaining)
        {
            var ready = new List<int>();
            var blocked = new List<int>();
            Task wait = Task.CompletedTask;
            lock (_order!._lock)
            {
                foreach (int i in remaining)
                {
                    (bool written, WriteCall? undecided) = Later(new ScopedKey(namespaceBytes, keys[i]));
                    if (written) continue;
                    if (undecided is null)
                    {
                        ready.Add(i);
                        continue;
                    }
                    if (blocked.Count == 0)
                    {
                        undecided._settledSignal ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                        wait = undecided._settledSignal.Task;
                    }
                    blocked.Add(i);
                }
            }
            return (ready, blocked, wait);
        }

        public bool Admits(byte[] namespaceBytes, IReadOnlyList<byte[]> keys)
        {
            lock (_order!._lock)
            {
                return keys.All(key => Later(new ScopedKey(namespaceBytes, key)) is (false, null));
            }
        }

        private (bool Written, WriteCall? Undecided) Later(ScopedKey id)
        {
            KeyWrites entry = _order!._keys[id];
            return entry.Written > _settledAt
                ? (true, null)
                : (false, entry.Undecided.Find(call => call._began > _settledAt));
        }
    }
}
