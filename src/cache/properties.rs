use super::*;
use crate::command::properties::config;
use proptest::prelude::*;
use std::collections::HashSet;

const NAMESPACES: [&[u8]; 3] = [b"", b"a", b"bb"];
const NAMES: [&[u8]; 4] = [b"k", b"x2", b"k2", b"yyy"];

fn universe() -> Vec<Key> {
    NAMESPACES
        .iter()
        .flat_map(|namespace| {
            NAMES
                .iter()
                .map(|name| Key::new(Bytes::from_static(namespace), Bytes::from_static(name)))
        })
        .collect()
}

fn values() -> Vec<Bytes> {
    vec![
        Bytes::from_static(b"0"),
        Bytes::from_static(b"1"),
        Bytes::from_static(b"-1"),
        Bytes::from_static(b"41"),
        Bytes::from(i64::MAX.to_string()),
        Bytes::from(i64::MIN.to_string()),
        Bytes::from_static(b"007"),
        Bytes::from_static(b"x"),
        Bytes::new(),
        Bytes::from(vec![b'u'; DIGEST_CACHE_MIN_VALUE_BYTES]),
        Bytes::from(vec![b'v'; DIGEST_CACHE_MIN_VALUE_BYTES + 900]),
        Bytes::from(vec![b'w'; DIGEST_CACHE_MIN_VALUE_BYTES + 900]),
    ]
}

#[derive(Clone)]
struct Value(Bytes);

impl std::fmt::Debug for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.len() > 32 {
            write!(f, "<{} x {:?}>", self.0.len(), char::from(self.0[0]))
        } else {
            write!(f, "{:?}", self.0)
        }
    }
}

fn owned(key: &Key) -> bool {
    key.name.len().is_multiple_of(2)
}

#[derive(Clone, Debug)]
enum Op {
    Set(Key, Value, Option<Duration>),
    Get(Key),
    Delete(Key),
    Incr(Key, i64),
    Touch(Key, Option<Duration>, bool),
    TouchMany(Bytes, Vec<Bytes>, Option<Duration>, bool, usize),
    GetMany(Bytes, Vec<Bytes>, usize),
    SetMany(Bytes, Vec<(Bytes, Value)>, Option<Duration>),
    CasSet(Key, CasCondition, Value, Option<Duration>),
    CasDelete(Key, [u8; 16]),
    HandoffSet(Key, Value, Option<Duration>, bool),
    HandoffSetIfAbsent(Key, Value, Option<Duration>, bool),
    HandoffDelete(Key),
    Mark(Key),
    Unmark(Vec<Key>),
    Clear(Bytes),
    ClearAll,
    Sweep {
        include_marked: bool,
        keep_owned: bool,
    },
    Reclaim(u64),
    Peek(Key),
    Keys,
    Advance(u64),
}

#[derive(Debug, PartialEq)]
enum Seen {
    Nothing,
    Value(Option<Bytes>),
    Flag(bool),
    Count(usize),
    Incr(IncrResult),
    Touch(Option<(Bytes, Option<Duration>)>),
    Many(Vec<Option<Bytes>>),
    Cas(CasResult),
    HandoffDelete(HandoffDeleted),
    Reclaim(ReclaimReport),
    Peek(Option<(Key, Bytes, Option<Duration>)>),
    Keys(HashSet<Key>),
}

#[derive(Clone, Debug, PartialEq)]
struct ModelEntry {
    value: Bytes,
    expires_at: Option<Instant>,
    last_used: u64,
    marked: bool,
}

struct Model {
    entries: HashMap<Key, ModelEntry>,
    tombstones: HashMap<Key, Instant>,
    tombstone_order: VecDeque<(Instant, Key)>,
    tombstone_bytes: usize,
    tombstone_share: usize,
    clock: u64,
    last_handoff_at: Option<Instant>,
    handoff_writes: u64,
}

fn expired(entry: &ModelEntry, now: Instant) -> bool {
    entry.expires_at.is_some_and(|at| at <= now)
}

fn expiry(ttl: Option<Duration>, now: Instant) -> Option<Instant> {
    ttl.and_then(|ttl| now.checked_add(ttl))
}

impl Model {
    fn new(limits: &Limits) -> Self {
        Self {
            entries: HashMap::new(),
            tombstones: HashMap::new(),
            tombstone_order: VecDeque::new(),
            tombstone_bytes: 0,
            tombstone_share: limits.max_memory_bytes / TOMBSTONE_MEMORY_SHARE,
            clock: 0,
            last_handoff_at: None,
            handoff_writes: 0,
        }
    }

    fn forget_tombstone(&mut self, key: &Key) {
        if self.tombstones.remove(key).is_some() {
            self.tombstone_bytes -= tombstone_bytes(key);
        }
    }

    fn forget_oldest_tombstone(&mut self) -> bool {
        while let Some((stamped, key)) = self.tombstone_order.pop_front() {
            if self.tombstones.get(&key) == Some(&stamped) {
                self.forget_tombstone(&key);
                return true;
            }
        }
        false
    }

    fn prune_tombstones(&mut self, now: Instant) {
        while let Some((stamped, key)) = self.tombstone_order.front().cloned() {
            if now.duration_since(stamped) < HANDOFF_TOMBSTONE_TTL {
                break;
            }
            self.tombstone_order.pop_front();
            if self.tombstones.get(&key) == Some(&stamped) {
                self.forget_tombstone(&key);
            }
        }
    }

    fn tombstone(&mut self, key: &Key, now: Instant) {
        self.prune_tombstones(now);
        if !self.tombstones.contains_key(key) {
            let charge = tombstone_bytes(key);
            while self.tombstone_bytes + charge > self.tombstone_share
                && self.forget_oldest_tombstone()
            {}
            self.tombstone_bytes += charge;
        }
        self.tombstones.insert(key.clone(), now);
        self.tombstone_order.push_back((now, key.clone()));
    }

    fn live_len(&self, key: &Key, now: Instant) -> Option<usize> {
        self.entries
            .get(key)
            .filter(|entry| !expired(entry, now))
            .map(|entry| entry.value.len())
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn insert(&mut self, key: Key, value: Bytes, expires_at: Option<Instant>) {
        let last_used = self.tick();
        self.entries.insert(
            key,
            ModelEntry {
                value,
                expires_at,
                last_used,
                marked: false,
            },
        );
    }

    fn drop_if_expired(&mut self, key: &Key, now: Instant) -> bool {
        if self
            .entries
            .get(key)
            .is_some_and(|entry| expired(entry, now))
        {
            self.entries.remove(key);
            return true;
        }
        false
    }

    fn get(&mut self, key: &Key, now: Instant) -> Option<Bytes> {
        let last_used = self.tick();
        if self.drop_if_expired(key, now) {
            return None;
        }
        let entry = self.entries.get_mut(key)?;
        entry.last_used = last_used;
        Some(entry.value.clone())
    }

    fn touch(
        &mut self,
        key: &Key,
        ttl: Option<Duration>,
        promote: bool,
        now: Instant,
    ) -> Option<(Bytes, Option<Duration>)> {
        let last_used = promote.then(|| self.tick());
        if self.drop_if_expired(key, now) {
            return None;
        }
        let entry = self.entries.get_mut(key)?;
        entry.expires_at = expiry(ttl, now);
        if let Some(last_used) = last_used {
            entry.last_used = last_used;
        }
        Some((
            entry.value.clone(),
            entry.expires_at.map(|at| at.saturating_duration_since(now)),
        ))
    }

    fn delete(&mut self, key: &Key, now: Instant) -> bool {
        !self.drop_if_expired(key, now) && self.entries.remove(key).is_some()
    }

    fn holds(&mut self, key: &Key, condition: CasCondition, now: Instant) -> bool {
        self.drop_if_expired(key, now);
        let entry = self.entries.get(key);
        match condition {
            CasCondition::Absent => entry.is_none(),
            CasCondition::Present => entry.is_some(),
            CasCondition::Digest(digest) => {
                entry.is_some_and(|entry| content_digest(&entry.value) == digest)
            }
        }
    }

    fn note_handoff(&mut self, ahead_of_ring: bool, now: Instant) {
        if ahead_of_ring {
            self.last_handoff_at = Some(now);
            self.handoff_writes += 1;
        }
    }

    fn tombstoned(&self, key: &Key, now: Instant) -> bool {
        self.tombstones
            .get(key)
            .is_some_and(|stamped| now.duration_since(*stamped) < HANDOFF_TOMBSTONE_TTL)
    }

    fn handoff_delete(&mut self, key: &Key, now: Instant) -> HandoffDeleted {
        let already_relayed = self.tombstoned(key, now);
        let removed = self.delete(key, now);
        self.tombstone(key, now);
        match (removed, already_relayed) {
            (true, _) => HandoffDeleted::Removed,
            (false, false) => HandoffDeleted::Absent,
            (false, true) => HandoffDeleted::Repeated,
        }
    }

    fn apply(&mut self, op: &Op, now: Instant) -> Seen {
        match op {
            Op::Set(key, value, ttl) => {
                self.insert(key.clone(), value.0.clone(), expiry(*ttl, now));
                Seen::Nothing
            }
            Op::Get(key) => Seen::Value(self.get(key, now)),
            Op::Delete(key) => Seen::Flag(self.delete(key, now)),
            Op::Incr(key, delta) => {
                if self.drop_if_expired(key, now) {
                    return Seen::Incr(IncrResult::NotFound);
                }
                let Some(entry) = self.entries.get(key) else {
                    return Seen::Incr(IncrResult::NotFound);
                };
                let Some(value) =
                    parse_decimal_i64(&entry.value).and_then(|current| current.checked_add(*delta))
                else {
                    return Seen::Incr(IncrResult::NotNumeric);
                };
                let expires_at = entry.expires_at;
                self.insert(key.clone(), Bytes::from(value.to_string()), expires_at);
                Seen::Incr(IncrResult::Value(
                    value,
                    expires_at.map(|at| at.saturating_duration_since(now)),
                ))
            }
            Op::Touch(key, ttl, promote) => Seen::Touch(self.touch(key, *ttl, *promote, now)),
            Op::TouchMany(namespace, names, ttl, promote, max_value_bytes) => {
                let bounded = *max_value_bytes != usize::MAX;
                let mut value_bytes: usize = 0;
                let mut touched_at_once: HashMap<Bytes, Bytes> = HashMap::new();
                let mut results = Vec::new();
                for name in names {
                    let key = Key::new(namespace.clone(), name.clone());
                    if let Some(value) = touched_at_once.get(name) {
                        if bounded
                            && (value_bytes >= *max_value_bytes
                                || value_bytes + value.len() > *max_value_bytes)
                        {
                            results.push(None);
                        } else {
                            value_bytes += value.len();
                            results.push(Some(value.clone()));
                        }
                        continue;
                    }
                    if bounded
                        && (value_bytes >= *max_value_bytes
                            || self
                                .live_len(&key, now)
                                .is_some_and(|len| value_bytes + len > *max_value_bytes))
                    {
                        results.push(None);
                        continue;
                    }
                    let value = self
                        .touch(&key, *ttl, *promote, now)
                        .map(|(value, _)| value);
                    if let Some(value) = &value {
                        value_bytes += value.len();
                        if *ttl == Some(Duration::ZERO) {
                            touched_at_once.insert(name.clone(), value.clone());
                        }
                    }
                    results.push(value);
                }
                Seen::Many(results)
            }
            Op::GetMany(namespace, names, max_value_bytes) => {
                let mut value_bytes = 0;
                let mut results = Vec::new();
                for name in names {
                    if value_bytes >= *max_value_bytes {
                        results.push(None);
                        continue;
                    }
                    match self.get(&Key::new(namespace.clone(), name.clone()), now) {
                        Some(value) if value_bytes + value.len() <= *max_value_bytes => {
                            value_bytes += value.len();
                            results.push(Some(value));
                        }
                        _ => results.push(None),
                    }
                }
                Seen::Many(results)
            }
            Op::SetMany(namespace, items, ttl) => {
                for (name, value) in items {
                    self.insert(
                        Key::new(namespace.clone(), name.clone()),
                        value.0.clone(),
                        expiry(*ttl, now),
                    );
                }
                Seen::Nothing
            }
            Op::CasSet(key, condition, value, ttl) => {
                if !self.holds(key, *condition, now) {
                    return Seen::Cas(CasResult::Mismatch);
                }
                self.insert(key.clone(), value.0.clone(), expiry(*ttl, now));
                Seen::Cas(CasResult::Stored)
            }
            Op::CasDelete(key, digest) => {
                let holds = self.holds(key, CasCondition::Digest(*digest), now);
                if holds {
                    self.entries.remove(key);
                }
                Seen::Flag(holds)
            }
            Op::HandoffSet(key, value, ttl, ahead_of_ring) => {
                self.note_handoff(*ahead_of_ring, now);
                if *ttl == Some(Duration::ZERO) {
                    return Seen::Flag(self.handoff_delete(key, now) != HandoffDeleted::Repeated);
                }
                let expires_at = expiry(*ttl, now);
                let unchanged = self.entries.get(key).is_some_and(|entry| {
                    !expired(entry, now)
                        && entry.value == value.0
                        && entry.expires_at.is_some() == expires_at.is_some()
                });
                self.insert(key.clone(), value.0.clone(), expires_at);
                Seen::Flag(!unchanged)
            }
            Op::HandoffSetIfAbsent(key, value, ttl, ahead_of_ring) => {
                self.note_handoff(*ahead_of_ring, now);
                let refused = self.tombstoned(key, now)
                    || (!self.holds(key, CasCondition::Absent, now)
                        && !self.entries.get(key).is_some_and(|entry| entry.marked));
                if refused {
                    return Seen::Cas(CasResult::Mismatch);
                }
                if *ttl == Some(Duration::ZERO) {
                    return Seen::Cas(if self.delete(key, now) {
                        CasResult::Stored
                    } else {
                        CasResult::Mismatch
                    });
                }
                self.insert(key.clone(), value.0.clone(), expiry(*ttl, now));
                Seen::Cas(CasResult::Stored)
            }
            Op::HandoffDelete(key) => Seen::HandoffDelete(self.handoff_delete(key, now)),
            Op::Mark(key) => {
                if let Some(entry) = self.entries.get_mut(key) {
                    entry.marked = true;
                }
                Seen::Nothing
            }
            Op::Unmark(keys) => {
                let mut cleared = 0;
                for key in keys {
                    if let Some(entry) = self.entries.get_mut(key)
                        && entry.marked
                    {
                        entry.marked = false;
                        cleared += 1;
                    }
                }
                Seen::Count(cleared)
            }
            Op::Clear(namespace) => {
                let doomed: Vec<Key> = self
                    .tombstones
                    .keys()
                    .filter(|key| key.namespace == *namespace)
                    .cloned()
                    .collect();
                doomed.iter().for_each(|key| self.forget_tombstone(key));
                self.tombstone_order
                    .retain(|(_, key)| key.namespace != *namespace);
                let before = self.entries.len();
                self.entries.retain(|key, _| key.namespace != *namespace);
                Seen::Count(before - self.entries.len())
            }
            Op::ClearAll => {
                let removed = self.entries.len();
                self.entries.clear();
                self.tombstones.clear();
                self.tombstone_order.clear();
                self.tombstone_bytes = 0;
                Seen::Count(removed)
            }
            Op::Sweep {
                include_marked,
                keep_owned,
            } => {
                self.prune_tombstones(now);
                let mut removed = 0;
                for key in universe() {
                    let Some(entry) = self.entries.get_mut(&key) else {
                        continue;
                    };
                    let marked = *include_marked && entry.marked;
                    let is_expired = expired(entry, now);
                    if marked && !is_expired && *keep_owned && owned(&key) {
                        entry.marked = false;
                        continue;
                    }
                    if marked || is_expired {
                        self.entries.remove(&key);
                        removed += 1;
                        if marked {
                            self.forget_tombstone(&key);
                        }
                    }
                }
                Seen::Count(removed)
            }
            Op::Reclaim(quiet_secs) => {
                let quiet_for = Duration::from_secs(*quiet_secs);
                if self
                    .last_handoff_at
                    .is_some_and(|at| now.saturating_duration_since(at) < quiet_for)
                {
                    return Seen::Reclaim(ReclaimReport {
                        removed: 0,
                        paused: true,
                        handoff_writes: self.handoff_writes,
                    });
                }
                let mut removed = 0;
                for key in universe() {
                    if !owned(&key) && self.entries.remove(&key).is_some() {
                        removed += 1;
                        self.forget_tombstone(&key);
                    }
                }
                Seen::Reclaim(ReclaimReport {
                    removed,
                    paused: false,
                    handoff_writes: self.handoff_writes,
                })
            }
            Op::Peek(key) => Seen::Peek(
                self.entries
                    .get(key)
                    .filter(|entry| !expired(entry, now))
                    .map(|entry| {
                        (
                            key.clone(),
                            entry.value.clone(),
                            entry.expires_at.map(|at| at.saturating_duration_since(now)),
                        )
                    }),
            ),
            Op::Keys => Seen::Keys(
                self.entries
                    .iter()
                    .filter(|(_, entry)| !expired(entry, now))
                    .map(|(key, _)| key.clone())
                    .collect(),
            ),
            Op::Advance(_) => Seen::Nothing,
        }
    }
}

fn run(cache: &mut Cache, op: &Op, now: Instant) -> Seen {
    match op {
        Op::Set(key, value, ttl) => {
            cache.insert(key.clone(), value.0.clone(), expiry(*ttl, now));
            Seen::Nothing
        }
        Op::Get(key) => Seen::Value(cache.get_at(key, now)),
        Op::Delete(key) => Seen::Flag(cache.delete_at(key, now)),
        Op::Incr(key, delta) => Seen::Incr(cache.incr_at(key, *delta, now)),
        Op::Touch(key, ttl, promote) => Seen::Touch(cache.touch_at(key, *ttl, *promote, now)),
        Op::TouchMany(namespace, names, ttl, promote, max_value_bytes) => {
            Seen::Many(cache.touch_many_at(namespace, names, *ttl, *promote, *max_value_bytes, now))
        }
        Op::GetMany(namespace, names, max_value_bytes) => {
            Seen::Many(cache.get_many_at(namespace, names, *max_value_bytes, now))
        }
        Op::SetMany(namespace, items, ttl) => {
            cache.set_many_at(
                namespace,
                items
                    .iter()
                    .map(|(name, value)| (name.clone(), value.0.clone())),
                *ttl,
                now,
            );
            Seen::Nothing
        }
        Op::CasSet(key, condition, value, ttl) => {
            Seen::Cas(cache.cas_set_at(key, *condition, value.0.clone(), *ttl, now))
        }
        Op::CasDelete(key, digest) => Seen::Flag(cache.cas_delete_at(key, *digest, now)),
        Op::HandoffSet(key, value, ttl, ahead_of_ring) => Seen::Flag(cache.handoff_set_at(
            key.clone(),
            value.0.clone(),
            *ttl,
            *ahead_of_ring,
            now,
        )),
        Op::HandoffSetIfAbsent(key, value, ttl, ahead_of_ring) => Seen::Cas(
            cache.handoff_set_if_absent_at(key, value.0.clone(), *ttl, *ahead_of_ring, now),
        ),
        Op::HandoffDelete(key) => Seen::HandoffDelete(cache.handoff_delete_at(key, now)),
        Op::Mark(key) => {
            cache.mark_migrated(key);
            Seen::Nothing
        }
        Op::Unmark(keys) => Seen::Count(cache.unmark_migrated_many(keys)),
        Op::Clear(namespace) => Seen::Count(cache.clear(namespace)),
        Op::ClearAll => Seen::Count(cache.clear_all()),
        Op::Sweep {
            include_marked,
            keep_owned,
        } => {
            let keep: &dyn Fn(&Key) -> bool = &owned;
            let owned_filter = keep_owned.then_some(keep);
            let mut removed = cache.sweep_at(now, *include_marked, owned_filter);
            while cache.has_sweep_backlog() {
                removed += cache.sweep_at(now, *include_marked, owned_filter);
            }
            Seen::Count(removed)
        }
        Op::Reclaim(quiet_secs) => Seen::Reclaim(cache.reclaim_unowned_at(
            &universe(),
            &owned,
            Duration::from_secs(*quiet_secs),
            now,
        )),
        Op::Peek(key) => Seen::Peek(cache.peek_entry_at(key, now)),
        Op::Keys => Seen::Keys(cache.keys_at(now).into_iter().collect()),
        Op::Advance(_) => Seen::Nothing,
    }
}

fn stored(cache: &Cache) -> HashMap<Key, (Bytes, Option<Instant>, bool)> {
    cache
        .slots
        .values()
        .flat_map(|namespace| {
            namespace.entries.iter().map(|(name, entry)| {
                (
                    Key::new(namespace.name.clone(), name.clone()),
                    (
                        entry.value.clone(),
                        entry.expires_at,
                        namespace.migrated.contains_key(name),
                    ),
                )
            })
        })
        .collect()
}

fn assert_bookkeeping(cache: &Cache) {
    let mut used = cache.tombstone_bytes;
    let mut entries = 0;
    let mut marked = 0;
    assert_eq!(cache.namespaces.len(), cache.slots.len());
    for (id, namespace) in &cache.slots {
        assert_eq!(cache.namespaces.get(&namespace.name), Some(id));
        assert!(!namespace.entries.is_empty(), "an empty namespace is kept");
        let mut own = 0;
        let mut newer = u64::MAX;
        for (name, entry) in namespace.entries.iter() {
            own += name.len() + entry.value.len() + ENTRY_OVERHEAD_BYTES;
            assert!(entry.last_used < newer, "the LRU order is not by last use");
            newer = entry.last_used;
        }
        for name in namespace.migrated.keys() {
            assert!(
                namespace.entries.contains(&name[..]),
                "a mark without an entry"
            );
            own += mark_charge(name);
        }
        for (name, digest) in &namespace.digests {
            let entry = namespace
                .entries
                .peek(&name[..])
                .expect("a kept digest without an entry");
            assert_eq!(*digest, content_digest(&entry.value), "a stale kept digest");
            assert!(
                entry.value.len() >= DIGEST_CACHE_MIN_VALUE_BYTES,
                "a digest kept for a small value"
            );
            own += digest_charge(name);
        }
        assert_eq!(
            namespace.used_bytes, own,
            "a namespace's byte count drifted"
        );
        let oldest = namespace
            .entries
            .peek_lru()
            .map(|(_, entry)| entry.last_used)
            .expect("checked non-empty above");
        assert!(
            cache
                .tails
                .iter()
                .any(|Reverse((key, tail))| tail == id && *key <= oldest),
            "a namespace has no eviction candidate in the tails heap"
        );
        used += own + name_charge(&namespace.name);
        entries += namespace.entries.len();
        marked += namespace.migrated.len();
    }
    let tombstoned: usize = cache.handoff_tombstones.keys().map(tombstone_bytes).sum();
    assert_eq!(
        cache.tombstone_bytes, tombstoned,
        "the tombstone byte count drifted"
    );
    for (key, stamped) in &cache.handoff_tombstones {
        assert!(
            cache
                .tombstone_order
                .iter()
                .any(|(at, queued)| at == stamped && queued == key),
            "a tombstone is missing from the expiry queue"
        );
    }
    assert_eq!(cache.used_bytes, used, "the cache's byte count drifted");
    assert_eq!(cache.entry_count, entries);
    assert_eq!(cache.marked, marked);
}

fn wrote(op: &Op, seen: &Seen) -> Option<Bytes> {
    match (op, seen) {
        (Op::Set(key, ..), _)
        | (Op::Incr(key, _), Seen::Incr(IncrResult::Value(..)))
        | (Op::CasSet(key, ..), Seen::Cas(CasResult::Stored)) => Some(key.namespace.clone()),
        (Op::HandoffSet(key, _, ttl, _), _)
        | (Op::HandoffSetIfAbsent(key, _, ttl, _), Seen::Cas(CasResult::Stored))
            if *ttl != Some(Duration::ZERO) =>
        {
            Some(key.namespace.clone())
        }
        (Op::SetMany(namespace, items, _), _) if !items.is_empty() => Some(namespace.clone()),
        _ => None,
    }
}

#[derive(Clone, Debug)]
struct Limits {
    max_memory_bytes: usize,
    budgets: Vec<(Bytes, usize)>,
}

impl Limits {
    fn may_evict(&self) -> bool {
        self.max_memory_bytes < usize::MAX || !self.budgets.is_empty()
    }
}

fn check(limits: &Limits, ops: &[Op]) -> Result<(), TestCaseError> {
    let mut cache = Cache::with_budgets(limits.max_memory_bytes, limits.budgets.clone());
    let mut model = Model::new(limits);
    let base = Instant::now();
    let mut elapsed = 0;

    for (step, op) in ops.iter().enumerate() {
        if let Op::Advance(seconds) = op {
            elapsed += seconds;
        }
        let now = base + Duration::from_secs(elapsed);
        let expected = model.apply(op, now);
        let seen = run(&mut cache, op, now);
        prop_assert_eq!(&seen, &expected, "step {}: {:?}", step, op);
        assert_bookkeeping(&cache);
        prop_assert_eq!(
            &cache.handoff_tombstones,
            &model.tombstones,
            "step {}: {:?} left different tombstones",
            step,
            op
        );

        let stored = stored(&cache);
        let evicted: Vec<Key> = model
            .entries
            .keys()
            .filter(|key| !stored.contains_key(key))
            .cloned()
            .collect();
        prop_assert!(
            evicted.is_empty() || limits.may_evict(),
            "step {}: {:?} lost {:?} with no memory limit",
            step,
            op,
            evicted
        );
        let gone: Vec<(Key, ModelEntry)> = evicted
            .iter()
            .map(|key| {
                (
                    key.clone(),
                    model.entries.remove(key).expect("listed from the model"),
                )
            })
            .collect();
        for (key, gone) in &gone {
            for (survivor, entry) in &model.entries {
                if survivor.namespace == key.namespace || limits.budgets.is_empty() {
                    prop_assert!(
                        gone.last_used < entry.last_used,
                        "step {}: {:?} evicted {:?} but kept the older {:?}",
                        step,
                        op,
                        key,
                        survivor
                    );
                }
            }
        }

        if let Some((key, entry)) = gone.iter().max_by_key(|(_, entry)| entry.last_used)
            && !matches!(op, Op::SetMany(..))
        {
            let mut released = key.name.len() + entry.value.len() + ENTRY_OVERHEAD_BYTES;
            if entry.marked {
                released += mark_charge(&key.name);
            }
            if entry.value.len() >= DIGEST_CACHE_MIN_VALUE_BYTES {
                released += digest_charge(&key.name);
            }
            let slot = cache
                .namespaces
                .get(&key.namespace)
                .and_then(|id| cache.slots.get(id));
            if limits.budgets.is_empty() {
                let dropped_name = if slot.is_none() {
                    name_charge(&key.namespace)
                } else {
                    0
                };
                prop_assert!(
                    cache.used_bytes + released + dropped_name > limits.max_memory_bytes,
                    "step {}: {:?} evicted {:?} with room to keep it",
                    step,
                    op,
                    key
                );
            } else if limits.max_memory_bytes == usize::MAX {
                let budget = limits
                    .budgets
                    .iter()
                    .find(|(namespace, _)| *namespace == key.namespace)
                    .map(|(_, budget)| *budget);
                prop_assert!(
                    budget.is_some_and(|budget| {
                        slot.map_or(0, |slot| slot.used_bytes) + released > budget
                    }),
                    "step {}: {:?} evicted {:?} with room in its budget",
                    step,
                    op,
                    key
                );
            }
        }

        for (key, (value, expires_at, marked)) in &stored {
            let entry = model.entries.get(key);
            prop_assert_eq!(
                entry.map(|entry| (&entry.value, entry.expires_at, entry.marked)),
                Some((value, *expires_at, *marked)),
                "step {}: {:?} left {:?} different from the model",
                step,
                op,
                key
            );
        }

        if let Some(namespace) = wrote(op, &seen) {
            prop_assert!(
                cache.used_bytes <= limits.max_memory_bytes || cache.entry_count <= 1,
                "step {}: {:?} left {} bytes over the limit of {}",
                step,
                op,
                cache.used_bytes,
                limits.max_memory_bytes
            );
            if let Some(slot) = cache
                .namespaces
                .get(&namespace)
                .and_then(|id| cache.slots.get(id))
                && let Some(budget) = slot.budget
            {
                prop_assert!(
                    slot.used_bytes <= budget || slot.entries.len() <= 1,
                    "step {}: {:?} left namespace {:?} over its budget",
                    step,
                    op,
                    namespace
                );
            }
        }
    }
    Ok(())
}

fn key() -> impl Strategy<Value = Key> {
    prop::sample::select(universe())
}

fn namespace() -> impl Strategy<Value = Bytes> {
    prop::sample::select(NAMESPACES.to_vec()).prop_map(Bytes::from_static)
}

fn name() -> impl Strategy<Value = Bytes> {
    prop::sample::select(NAMES.to_vec()).prop_map(Bytes::from_static)
}

fn value() -> impl Strategy<Value = Value> {
    prop::sample::select(values()).prop_map(Value)
}

fn ttl() -> impl Strategy<Value = Option<Duration>> {
    prop_oneof![
        3 => Just(None),
        1 => Just(Some(Duration::ZERO)),
        4 => (1u64..200).prop_map(|seconds| Some(Duration::from_secs(seconds))),
        1 => Just(Some(Duration::from_secs(u64::MAX))),
    ]
}

fn digest() -> impl Strategy<Value = [u8; 16]> {
    prop_oneof![
        4 => value().prop_map(|value| content_digest(&value.0)),
        1 => any::<[u8; 16]>(),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (key(), value(), ttl()).prop_map(|(key, value, ttl)| Op::Set(key, value, ttl)),
        4 => key().prop_map(Op::Get),
        2 => key().prop_map(Op::Delete),
        3 => (key(), prop_oneof![Just(1i64), Just(-1), Just(i64::MAX), Just(i64::MIN), any::<i64>()])
            .prop_map(|(key, delta)| Op::Incr(key, delta)),
        3 => (key(), ttl(), any::<bool>())
            .prop_map(|(key, ttl, promote)| Op::Touch(key, ttl, promote)),
        2 => (
            namespace(),
            prop::collection::vec(name(), 0..5),
            ttl(),
            any::<bool>(),
            prop_oneof![Just(usize::MAX), 0usize..6000]
        )
            .prop_map(|(namespace, names, ttl, promote, max)| {
                Op::TouchMany(namespace, names, ttl, promote, max)
            }),
        2 => (namespace(), prop::collection::vec(name(), 0..5), prop_oneof![Just(usize::MAX), 0usize..6000])
            .prop_map(|(namespace, names, max)| Op::GetMany(namespace, names, max)),
        2 => (namespace(), prop::collection::vec((name(), value()), 0..5), ttl())
            .prop_map(|(namespace, items, ttl)| Op::SetMany(namespace, items, ttl)),
        3 => (
            key(),
            prop_oneof![
                Just(CasCondition::Absent),
                Just(CasCondition::Present),
                digest().prop_map(CasCondition::Digest),
            ],
            value(),
            ttl()
        )
            .prop_map(|(key, condition, value, ttl)| Op::CasSet(key, condition, value, ttl)),
        2 => (key(), digest()).prop_map(|(key, digest)| Op::CasDelete(key, digest)),
        3 => (key(), value(), ttl(), any::<bool>())
            .prop_map(|(key, value, ttl, ahead)| Op::HandoffSet(key, value, ttl, ahead)),
        3 => (key(), value(), ttl(), any::<bool>())
            .prop_map(|(key, value, ttl, ahead)| Op::HandoffSetIfAbsent(key, value, ttl, ahead)),
        2 => key().prop_map(Op::HandoffDelete),
        5 => key().prop_map(Op::Mark),
        2 => prop::collection::vec(key(), 1..5).prop_map(Op::Unmark),
        1 => namespace().prop_map(Op::Clear),
        1 => Just(Op::ClearAll),
        2 => (any::<bool>(), any::<bool>()).prop_map(|(include_marked, keep_owned)| Op::Sweep {
            include_marked,
            keep_owned,
        }),
        1 => prop_oneof![Just(0u64), Just(30), Just(300)].prop_map(Op::Reclaim),
        2 => key().prop_map(Op::Peek),
        1 => Just(Op::Keys),
        4 => prop_oneof![1u64..5, 5u64..150, Just(119), Just(120)].prop_map(Op::Advance),
    ]
}

fn limits() -> impl Strategy<Value = Limits> {
    prop_oneof![
        Just(Limits {
            max_memory_bytes: usize::MAX,
            budgets: vec![],
        }),
        Just(Limits {
            max_memory_bytes: 3_000,
            budgets: vec![],
        }),
        Just(Limits {
            max_memory_bytes: 12_000,
            budgets: vec![],
        }),
        Just(Limits {
            max_memory_bytes: 20_000,
            budgets: vec![],
        }),
        Just(Limits {
            max_memory_bytes: 60_000,
            budgets: vec![(Bytes::from_static(b"a"), 6_000)],
        }),
        Just(Limits {
            max_memory_bytes: usize::MAX,
            budgets: vec![(Bytes::from_static(b"bb"), 3_000)],
        }),
    ]
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn the_cache_answers_and_keeps_what_a_plain_map_model_does(
        limits in limits(),
        ops in prop::collection::vec(op(), 1..60),
    ) {
        check(&limits, &ops)?;
    }
}
