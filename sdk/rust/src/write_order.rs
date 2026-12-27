use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use tokio::sync::watch;

use crate::connection::{may_have_been_applied, Admit};
use crate::error::Result;

#[derive(Default)]
pub(crate) struct WriteOrder {
    state: Mutex<OrderState>,
}

type ScopedKey = (Arc<[u8]>, Vec<u8>);

#[derive(Default)]
struct OrderState {
    last: u64,
    namespaces: HashMap<Vec<u8>, HashMap<Vec<u8>, KeyWrites>>,
    waited_for: HashMap<u64, watch::Sender<()>>,
}

#[derive(Default)]
struct KeyWrites {
    calls: usize,
    written: u64,
    undecided: Vec<u64>,
    sent_to: HashMap<String, u64>,
}

enum Later {
    Nothing,
    Undecided(u64),
    Written,
}

impl KeyWrites {
    fn mark_sent(&mut self, node: &str, began: u64) {
        let marked = self.sent_to.entry(node.to_string()).or_default();
        *marked = began.max(*marked);
    }
}

impl OrderState {
    fn tracked(&mut self, namespace: &[u8], key: &[u8]) -> &mut KeyWrites {
        self.namespaces
            .get_mut(namespace)
            .and_then(|entries| entries.get_mut(key))
            .expect("a live call keeps its keys tracked")
    }

    fn later(&mut self, call: &WriteCall, namespace: &[u8], key: &[u8]) -> Later {
        let settled_at = *call
            .settled_at
            .get()
            .expect("a call settles before its follow-ups");
        let entry = self.tracked(namespace, key);
        if entry.written > settled_at {
            return Later::Written;
        }
        match entry.undecided.iter().find(|&&began| began > settled_at) {
            Some(&began) => Later::Undecided(began),
            None => Later::Nothing,
        }
    }
}

impl WriteOrder {
    fn lock(&self) -> MutexGuard<'_, OrderState> {
        self.state.lock().unwrap()
    }

    pub(crate) fn begin<K: AsRef<[u8]>>(
        self: &Arc<Self>,
        namespace: &[u8],
        keys: &[K],
        writes: bool,
    ) -> RunningCall {
        let namespace: Arc<[u8]> = Arc::from(namespace);
        let keys = keys
            .iter()
            .map(|key| (Arc::clone(&namespace), key.as_ref().to_vec()))
            .collect();
        self.enter(&mut self.lock(), keys, writes)
    }

    pub(crate) fn begin_clear(self: &Arc<Self>, namespace: Option<&[u8]>) -> RunningCall {
        let mut state = self.lock();
        let mut keys = Vec::new();
        for (name, entries) in &state.namespaces {
            if namespace.is_none_or(|cleared| cleared == name) {
                let name: Arc<[u8]> = Arc::from(name.as_slice());
                keys.extend(entries.keys().map(|key| (Arc::clone(&name), key.clone())));
            }
        }
        self.enter(&mut state, keys, true)
    }

    fn enter(
        self: &Arc<Self>,
        state: &mut OrderState,
        keys: Vec<ScopedKey>,
        writes: bool,
    ) -> RunningCall {
        state.last += 1;
        let began = state.last;
        for (namespace, key) in &keys {
            let entry = state
                .namespaces
                .entry(namespace.to_vec())
                .or_default()
                .entry(key.clone())
                .or_default();
            entry.calls += 1;
            if writes {
                entry.undecided.push(began);
            }
        }
        RunningCall(Arc::new(WriteCall {
            order: Some(Arc::clone(self)),
            keys,
            writes,
            began,
            settled_at: OnceLock::new(),
            may_have_written: AtomicBool::new(false),
            primary: Mutex::default(),
        }))
    }
}

#[derive(Default)]
pub(crate) struct RunningCall(Arc<WriteCall>);

impl Deref for RunningCall {
    type Target = Arc<WriteCall>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for RunningCall {
    fn drop(&mut self) {
        self.0.settle(true);
    }
}

#[derive(Default)]
pub(crate) struct WriteCall {
    order: Option<Arc<WriteOrder>>,
    keys: Vec<ScopedKey>,
    writes: bool,
    began: u64,
    settled_at: OnceLock<u64>,
    may_have_written: AtomicBool,
    primary: Mutex<String>,
}

impl WriteCall {
    pub(crate) fn sent_to_primary(&self, name: &str) {
        *self.primary.lock().unwrap() = name.to_string();
    }

    pub(crate) fn primary(&self) -> String {
        self.primary.lock().unwrap().clone()
    }

    pub(crate) fn attempted<T>(&self, answer: Result<T>) -> Result<T> {
        if answer.as_ref().is_err_and(may_have_been_applied) {
            self.may_have_written.store(true, Ordering::SeqCst);
            self.reached(&self.primary());
        }
        answer
    }

    pub(crate) async fn answer_of<T>(
        &self,
        request: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        struct Unanswered<'a>(&'a WriteCall);
        impl Drop for Unanswered<'_> {
            fn drop(&mut self) {
                self.0.reached(&self.0.primary());
            }
        }
        let unanswered = Unanswered(self);
        let answer = request.await;
        std::mem::forget(unanswered);
        self.attempted(answer)
    }

    pub(crate) fn reached(&self, node: &str) {
        let Some(order) = &self.order else { return };
        if !self.writes {
            return;
        }
        let mut state = order.lock();
        for (namespace, key) in &self.keys {
            state.tracked(namespace, key).mark_sent(node, self.began);
        }
    }

    pub(crate) fn settle(&self, wrote: bool) {
        self.settle_each(|_| wrote);
    }

    pub(crate) fn settle_each(&self, wrote: impl Fn(usize) -> bool) {
        let Some(order) = &self.order else { return };
        let mut state = order.lock();
        if self.settled_at.set(state.last).is_err() {
            return;
        }
        state.waited_for.remove(&self.began);
        if !self.writes {
            return;
        }
        let may_have_written = self.may_have_written.load(Ordering::SeqCst);
        for (position, (namespace, key)) in self.keys.iter().enumerate() {
            let entry = state.tracked(namespace, key);
            entry.undecided.retain(|&began| began != self.began);
            if may_have_written || wrote(position) {
                entry.written = entry.written.max(self.began);
            }
        }
    }

    pub(crate) fn sort_follow_up<T>(
        &self,
        namespace: &[u8],
        items: Vec<T>,
        key_of: fn(&T) -> &[u8],
    ) -> (Vec<T>, Vec<T>, Option<watch::Receiver<()>>) {
        let Some(order) = &self.order else {
            return (items, Vec::new(), None);
        };
        let mut state = order.lock();
        let (mut ready, mut blocked, mut settled) = (Vec::new(), Vec::new(), None);
        for item in items {
            match state.later(self, namespace, key_of(&item)) {
                Later::Written => {}
                Later::Nothing => ready.push(item),
                Later::Undecided(began) => {
                    blocked.push(item);
                    settled.get_or_insert_with(|| {
                        state
                            .waited_for
                            .entry(began)
                            .or_insert_with(|| watch::channel(()).0)
                            .subscribe()
                    });
                }
            }
        }
        (ready, blocked, settled)
    }

    pub(crate) fn admits<T>(
        &self,
        node: &str,
        namespace: &[u8],
        items: &[T],
        key_of: fn(&T) -> &[u8],
    ) -> bool {
        let Some(order) = &self.order else {
            return true;
        };
        let mut state = order.lock();
        let admitted = items
            .iter()
            .all(|item| matches!(state.later(self, namespace, key_of(item)), Later::Nothing));
        if admitted && self.writes {
            for item in items {
                state
                    .tracked(namespace, key_of(item))
                    .mark_sent(node, self.began);
            }
        }
        admitted
    }
}

pub(crate) enum BatchAdmission<'a> {
    Always,
    FollowUp(Admit<'a>),
    Leg {
        call: &'a WriteCall,
        node: &'a str,
        namespace: &'a [u8],
    },
}

impl BatchAdmission<'_> {
    pub(crate) fn check(&self, keys: &[&[u8]]) -> bool {
        match self {
            Self::Always => true,
            Self::FollowUp(admit) => admit.is_none_or(|admit| admit()),
            Self::Leg {
                call,
                node,
                namespace,
            } => call.sending(node, keys.iter().map(|key| (*namespace, *key))),
        }
    }

    pub(crate) fn overtaken(&self, key: &[u8]) -> bool {
        match self {
            Self::Leg {
                call,
                node,
                namespace,
            } => call
                .order
                .as_ref()
                .is_some_and(|order| call.overtaken_at(&mut order.lock(), node, namespace, key)),
            _ => false,
        }
    }
}

impl WriteCall {
    pub(crate) fn sending_to(&self, node: &str) -> bool {
        self.sending(
            node,
            self.keys
                .iter()
                .map(|(namespace, key)| (&namespace[..], &key[..])),
        )
    }

    fn sending<'k>(
        &self,
        node: &str,
        keys: impl Iterator<Item = (&'k [u8], &'k [u8])> + Clone,
    ) -> bool {
        let Some(order) = &self.order else {
            return true;
        };
        let mut state = order.lock();
        for (namespace, key) in keys.clone() {
            if self.overtaken_at(&mut state, node, namespace, key) {
                return false;
            }
        }
        if self.writes {
            for (namespace, key) in keys {
                state.tracked(namespace, key).mark_sent(node, self.began);
            }
        }
        true
    }

    fn overtaken_at(
        &self,
        state: &mut OrderState,
        node: &str,
        namespace: &[u8],
        key: &[u8],
    ) -> bool {
        self.settled_at.get().is_some_and(|&settled_at| {
            let sent_to = &state.tracked(namespace, key).sent_to;
            sent_to.get(node).is_some_and(|&began| began > settled_at)
        })
    }
}

impl Drop for WriteCall {
    fn drop(&mut self) {
        let Some(order) = &self.order else { return };
        let mut state = order.lock();
        for (namespace, key) in &self.keys {
            let entry = state.tracked(namespace, key);
            entry.calls -= 1;
            if entry.calls > 0 {
                continue;
            }
            if let Some(entries) = state.namespaces.get_mut(&namespace[..]) {
                entries.remove(key);
                if entries.is_empty() {
                    state.namespaces.remove(&namespace[..]);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use std::time::Duration;

    #[derive(Debug, PartialEq)]
    enum FollowUp {
        Sent,
        Held,
        Dropped,
    }

    fn follow_up_of(earlier: &WriteCall) -> (FollowUp, Option<watch::Receiver<()>>) {
        let (ready, blocked, settled) = earlier.sort_follow_up(b"", vec![b"k"], |key| *key);
        assert_eq!(
            earlier.admits("a", b"", &[b"k"], |key| *key),
            ready.len() == 1
        );
        let state = match (ready.len(), blocked.len()) {
            (1, 0) => FollowUp::Sent,
            (0, 1) => FollowUp::Held,
            _ => FollowUp::Dropped,
        };
        (state, settled)
    }

    #[tokio::test]
    async fn a_follow_up_is_held_or_dropped_by_what_later_calls_did() {
        use FollowUp::*;
        type Begin = fn(&Arc<WriteOrder>) -> RunningCall;
        type Round = (&'static str, Begin, bool, FollowUp, Option<bool>, FollowUp);
        let write: Begin = |order| order.begin(b"", &[b"k"], true);
        let rounds: [Round; 9] = [
            ("write", write, false, Held, Some(true), Dropped),
            ("wrote nothing", write, false, Held, Some(false), Sent),
            (
                "dropped before it settled",
                write,
                false,
                Held,
                None,
                Dropped,
            ),
            (
                "began before the answer",
                write,
                true,
                Sent,
                Some(true),
                Sent,
            ),
            (
                "touch that keeps the key",
                |order| order.begin(b"", &[b"k"], false),
                false,
                Sent,
                Some(true),
                Sent,
            ),
            (
                "other key",
                |order| order.begin(b"", &[b"x"], true),
                false,
                Sent,
                Some(true),
                Sent,
            ),
            (
                "same key of another namespace",
                |order| order.begin(b"ns", &[b"k"], true),
                false,
                Sent,
                Some(true),
                Sent,
            ),
            (
                "clear",
                |order| order.begin_clear(Some(b"")),
                false,
                Held,
                Some(true),
                Dropped,
            ),
            (
                "clear of another namespace",
                |order| order.begin_clear(Some(b"ns")),
                false,
                Sent,
                Some(true),
                Sent,
            ),
        ];
        for (name, begin, first, while_it_runs, wrote, after) in rounds {
            let order = Arc::new(WriteOrder::default());
            let earlier = write(&order);
            let later = if first {
                let later = begin(&order);
                earlier.settle(true);
                later
            } else {
                earlier.settle(true);
                begin(&order)
            };
            let (state, settled) = follow_up_of(&earlier);
            assert_eq!(state, while_it_runs, "{name}: while the later call runs");
            match wrote {
                Some(wrote) => {
                    later.settle(wrote);
                    assert_eq!(follow_up_of(&earlier).0, after, "{name}: once answered");
                    drop(later);
                }
                None => drop(later),
            }
            if let Some(mut settled) = settled {
                let woken = tokio::time::timeout(Duration::from_secs(1), settled.changed()).await;
                assert!(woken.is_ok(), "{name}: the follow-up was not woken");
            }
            assert_eq!(follow_up_of(&earlier).0, after, "{name}: once released");
            drop(earlier);
            let state = order.lock();
            assert!(state.namespaces.is_empty(), "{name}: keys still tracked");
            assert!(state.waited_for.is_empty(), "{name}: waits still tracked");
        }
    }

    #[test]
    fn a_leg_is_left_out_only_behind_a_later_write_of_its_key_to_its_node() {
        type Begin = fn(&Arc<WriteOrder>) -> RunningCall;
        type Round = (&'static str, Begin, bool, &'static str, bool);
        let write: Begin = |order| order.begin(b"", &[b"k"], true);
        let rounds: [Round; 7] = [
            ("same node", write, false, "a", false),
            ("another node", write, false, "b", true),
            (
                "another key",
                |order| order.begin(b"", &[b"x"], true),
                false,
                "a",
                true,
            ),
            (
                "touch that keeps the key",
                |order| order.begin(b"", &[b"k"], false),
                false,
                "a",
                true,
            ),
            ("began before the answer", write, true, "a", true),
            (
                "clear",
                |order| order.begin_clear(Some(b"")),
                false,
                "a",
                false,
            ),
            (
                "clear of another namespace",
                |order| order.begin_clear(Some(b"ns")),
                false,
                "a",
                true,
            ),
        ];
        for (name, begin, first, node, sent) in rounds {
            let order = Arc::new(WriteOrder::default());
            let earlier = write(&order);
            let later = if first {
                let later = begin(&order);
                earlier.settle(true);
                later
            } else {
                earlier.settle(true);
                begin(&order)
            };
            assert!(earlier.sending_to("a"), "{name}: left out too early");
            later.sending_to(node);
            assert_eq!(earlier.sending_to("a"), sent, "{name}");
            drop(later);
            drop(earlier);
            assert!(order.lock().namespaces.is_empty(), "{name}: still tracked");
        }
    }

    #[test]
    fn a_batch_leg_leaves_out_only_the_overtaken_keys() {
        let order = Arc::new(WriteOrder::default());
        let batch = order.begin(b"", &[b"a", b"b"], true);
        batch.settle(true);
        let later = order.begin(b"", &[b"b"], true);
        later.sending_to("n");
        let leg = BatchAdmission::Leg {
            call: &batch,
            node: "n",
            namespace: b"",
        };
        assert!(!leg.check(&[b"a", b"b"]));
        assert!(leg.overtaken(b"b") && !leg.overtaken(b"a"));
        assert!(leg.check(&[b"a"]));
    }

    #[test]
    fn a_call_overtakes_older_legs_only_on_a_node_it_may_have_written_on() {
        type Later = fn(&WriteCall);
        let rounds: [(&str, Later, bool); 4] = [
            ("answered by the node", |later| later.reached("a"), false),
            (
                "reply lost by the node",
                |later| {
                    let lost = Error::ConnectionLostAfterSend("reply lost".to_string());
                    let _ = later.attempted(Err::<(), _>(lost));
                },
                false,
            ),
            (
                "never sent to the node",
                |later| {
                    let unsent = Error::ConnectionLost("connection is closed".to_string());
                    let _ = later.attempted(Err::<(), _>(unsent));
                },
                true,
            ),
            ("not attempted", |_| {}, true),
        ];
        for (name, attempt, sent) in rounds {
            let order = Arc::new(WriteOrder::default());
            let earlier = order.begin(b"", &[b"k"], true);
            earlier.settle(true);
            let later = order.begin(b"", &[b"k"], true);
            later.sent_to_primary("a");
            attempt(&later);
            later.settle(true);
            assert_eq!(earlier.sending_to("a"), sent, "{name}");
            assert!(earlier.sending_to("b"), "{name}");
        }
    }

    #[test]
    fn a_follow_up_overtakes_older_legs_to_its_node() {
        let order = Arc::new(WriteOrder::default());
        let earlier = order.begin(b"", &[b"k"], true);
        earlier.settle(true);
        let later = order.begin(b"", &[b"k"], true);
        later.settle(true);
        assert!(later.admits("a", b"", &[b"k"], |key| *key));
        assert!(!earlier.sending_to("a"));
        assert!(earlier.sending_to("b"));
    }

    #[test]
    fn a_background_leg_that_ends_first_does_not_decide_its_call() {
        let order = Arc::new(WriteOrder::default());
        let earlier = order.begin(b"", &[b"k"], true);
        earlier.settle(true);
        let later = order.begin(b"", &[b"k"], true);
        drop(Arc::clone(&later));
        assert_eq!(follow_up_of(&earlier).0, FollowUp::Held);
        later.settle(false);
        assert_eq!(follow_up_of(&earlier).0, FollowUp::Sent);
        drop(later);
        drop(earlier);
        assert!(order.lock().namespaces.is_empty());
    }

    #[test]
    fn a_call_is_unsure_once_an_attempt_may_have_reached_the_primary() {
        let lost = || Error::ConnectionLostAfterSend("reply lost".to_string());
        let unsent = || Error::ConnectionLost("connection is closed".to_string());
        for (name, attempts, want) in [
            ("answered", vec![Ok(())], false),
            ("never sent", vec![Err(unsent()), Err(unsent())], false),
            ("wrong node", vec![Err(Error::WrongNode)], false),
            ("reply lost", vec![Err(lost())], true),
            (
                "reply lost, then never sent",
                vec![Err(lost()), Err(unsent())],
                true,
            ),
        ] {
            let order = Arc::new(WriteOrder::default());
            let earlier = order.begin(b"", &[b"k"], true);
            earlier.settle(true);
            let later = order.begin(b"", &[b"k"], true);
            for answer in attempts {
                let _ = later.attempted(answer);
            }
            later.settle(false);
            let dropped = follow_up_of(&earlier).0 == FollowUp::Dropped;
            assert_eq!(dropped, want, "{name}");
        }
    }
}
