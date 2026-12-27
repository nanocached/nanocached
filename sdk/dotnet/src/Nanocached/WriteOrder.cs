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
        public readonly Dictionary<string, long> SentTo = new();

        public void MarkSent(string node, long began) =>
            SentTo[node] = Math.Max(SentTo.GetValueOrDefault(node), began);
    }

    internal sealed record BatchAdmission(Func<IReadOnlyList<byte[]>, bool> Check, Func<byte[], bool> Overtaken)
    {
        public static BatchAdmission? ForFollowUp(Func<bool>? admit) =>
            admit is null ? null : new BatchAdmission(_ => admit(), _ => false);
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
                        if (!wrote(i)) continue;
                        entry.Written = Math.Max(entry.Written, _began);
                    }
                }
                _settledSignal?.TrySetResult();
            }
        }

        public void Reached(string node)
        {
            if (_order is null || !_writes) return;
            lock (_order._lock)
            {
                foreach (ScopedKey id in _keys) _order._keys[id].MarkSent(node, _began);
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

        public Func<bool>? LegTo(string node) => _order is null ? null : () => Sending(node, _keys);

        public BatchAdmission? BatchLegTo(string node, byte[] namespaceBytes) =>
            _order is null
                ? null
                : new BatchAdmission(
                    keys => Sending(node, keys.Select(key => new ScopedKey(namespaceBytes, key)).ToArray()),
                    key =>
                    {
                        lock (_order._lock) return OvertakenAt(node, new ScopedKey(namespaceBytes, key));
                    });

        private bool Sending(string node, ScopedKey[] keys)
        {
            lock (_order!._lock)
            {
                if (keys.Any(id => OvertakenAt(node, id))) return false;
                if (_writes)
                {
                    foreach (ScopedKey id in keys) _order._keys[id].MarkSent(node, _began);
                }
                return true;
            }
        }

        private bool OvertakenAt(string node, ScopedKey id) =>
            _settled && _order!._keys[id].SentTo.GetValueOrDefault(node) > _settledAt;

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

        public bool Admits(string node, byte[] namespaceBytes, IReadOnlyList<byte[]> keys)
        {
            ScopedKey[] ids = keys.Select(key => new ScopedKey(namespaceBytes, key)).ToArray();
            lock (_order!._lock)
            {
                if (!ids.All(id => Later(id) is (false, null))) return false;
                if (_writes)
                {
                    foreach (ScopedKey id in ids) _order._keys[id].MarkSent(node, _began);
                }
                return true;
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
