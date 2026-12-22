use super::*;
use crate::hash_ring::HashRing;
use crate::key::Key;
use std::sync::Mutex;

const REPLICATION: usize = 2;
const NAMES: [&str; 6] = ["node-a", "node-b", "node-c", "node-d", "node-e", "node-f"];
const PLAIN_KEYS: u64 = 6;
const COUNTERS: u64 = 2;
const STREAM: usize = 8;
const STREAM_STEP: Duration = Duration::from_millis(25);
const CLEARED_KEYS: u64 = 12;
const BOOT_SETTLE: Duration = Duration::from_secs(70);
const CLEARED_NAMESPACE: &str = "cn";
const SILENCE_THAT_EVICTS: std::ops::Range<u64> = 16_000..30_000;
const AFTER_A_DEPARTURE: Duration = Duration::from_secs(60);
const QUIET_AT_THE_END: Duration = Duration::from_secs(120);
const FENCE_BOUND: u64 = 2_000;
const RECLAIM_GRACE: Duration = Duration::from_secs(160);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GateName {
    Forward,
    Transfer,
    Pass,
    CloseWindow,
    Leave,
    Heartbeat,
    DrainSend,
}

const GATES: [GateName; 7] = [
    GateName::Forward,
    GateName::Transfer,
    GateName::Pass,
    GateName::CloseWindow,
    GateName::Leave,
    GateName::Heartbeat,
    GateName::DrainSend,
];

impl GateName {
    fn of(self, gates: &SimGates) -> &server::Gate {
        match self {
            GateName::Forward => &gates.forward,
            GateName::Transfer => &gates.transfer,
            GateName::Pass => &gates.pass,
            GateName::CloseWindow => &gates.close_window,
            GateName::Leave => &gates.leave,
            GateName::Heartbeat => &gates.heartbeat,
            GateName::DrainSend => &gates.drain_send,
        }
    }

    fn delays_a_forward(self) -> bool {
        matches!(self, GateName::Forward | GateName::CloseWindow)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Join,
    Leave,
    Kill,
    Evict { millis: u64 },
}

#[derive(Debug, Clone, Copy)]
enum Role {
    Subject,
    Member(usize),
}

#[derive(Debug, Clone, Copy)]
struct Hold {
    role: Role,
    gate: GateName,
    at: u64,
    millis: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Set(u64),
    Delete(u64),
    Incr(u64),
    IncrStream(u64),
    SetCleared(u64),
    Clear,
}

#[derive(Debug, Clone)]
struct Episode {
    event: Event,
    event_at: u64,
    subject: usize,
    holds: Vec<Hold>,
    traffic: Vec<(u64, Op)>,
    gap: u64,
}

#[derive(Debug, Clone)]
struct Schedule {
    first_members: usize,
    fresh_views: bool,
    one_change_at_a_time: bool,
    episodes: Vec<Episode>,
}

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e3779b97f4a7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

fn schedule(seed: u64) -> Schedule {
    let mut state = seed;
    let mut next = |bound: u64| splitmix(&mut state) % bound;
    let one_change_at_a_time = !seed.is_multiple_of(4);
    let first_members = if one_change_at_a_time {
        2 + next(2)
    } else {
        1 + next(3)
    } as usize;
    let fresh_views = next(2) == 0;
    let episodes = (0..2 + next(2))
        .map(|_| {
            let event = match next(10) {
                0..=3 => Event::Join,
                4 | 5 => Event::Leave,
                6 | 7 => Event::Kill,
                _ => Event::Evict {
                    millis: SILENCE_THAT_EVICTS.start
                        + next(SILENCE_THAT_EVICTS.end - SILENCE_THAT_EVICTS.start),
                },
            };
            let event_at = next(3_000);
            let subject = next(6) as usize;
            let holds = holds_for(event, event_at, one_change_at_a_time, &mut next);
            let mut traffic: Vec<(u64, Op)> = (0..6 + next(12))
                .map(|_| {
                    let delay = 20 + next(780);
                    (delay, random_op(&mut next))
                })
                .collect();
            let long_transfer = holds
                .iter()
                .any(|hold| hold.gate == GateName::Transfer && hold.millis > 50_000);
            let later = match event {
                Event::Kill => 28_000 + next(22_000),
                Event::Join if long_transfer => 55_000 + next(15_000),
                _ => 5_000 + next(35_000),
            };
            for index in 0..4 + next(10) {
                let delay = if index == 0 { later } else { 20 + next(780) };
                traffic.push((delay, random_op(&mut next)));
            }
            Episode {
                event,
                event_at,
                subject,
                holds,
                traffic,
                gap: next(20_000),
            }
        })
        .collect();
    Schedule {
        first_members,
        fresh_views,
        one_change_at_a_time,
        episodes,
    }
}

fn random_op(next: &mut dyn FnMut(u64) -> u64) -> Op {
    match next(12) {
        0..=3 => Op::Set(next(PLAIN_KEYS)),
        4 | 5 => Op::Delete(next(PLAIN_KEYS)),
        6 | 7 => Op::Incr(next(COUNTERS)),
        8 => Op::IncrStream(next(COUNTERS)),
        9 | 10 => Op::SetCleared(next(CLEARED_KEYS)),
        _ => Op::Clear,
    }
}

fn holds_for(
    event: Event,
    event_at: u64,
    within_fence: bool,
    next: &mut dyn FnMut(u64) -> u64,
) -> Vec<Hold> {
    let mut draws = Draws {
        next,
        event_at,
        holds: Vec::new(),
    };
    match event {
        Event::Join => {
            for source in 0..3 {
                let role = Role::Member(source);
                let mut transfer_end = None;
                if draws.chance(4) {
                    let at = draws.around(500, 1_000);
                    let millis = if draws.chance(3) {
                        draws.span(58_000..66_000)
                    } else {
                        draws.span(1_000..10_000)
                    };
                    transfer_end = Some(at + millis);
                    draws.push(role, GateName::Transfer, at, millis);
                }
                if draws.chance(3) {
                    let at = event_at + 3_000 + draws.next(9_000);
                    let millis = draws.span(300..1_900);
                    draws.push(role, GateName::Forward, at, millis);
                } else if draws.chance(4) {
                    let at = draws.around(500, 1_000);
                    let millis = match transfer_end {
                        Some(end) => end.saturating_sub(at) + draws.span(200..1_500),
                        None => draws.span(300..8_000),
                    };
                    draws.push(role, GateName::Forward, at, millis);
                }
                draws.maybe(3, role, GateName::CloseWindow, (500, 3_000), 200..3_000);
                draws.maybe(2, role, GateName::Heartbeat, (0, 4_000), 500..4_000);
                draws.maybe(2, role, GateName::Pass, (0, 4_000), 1_000..10_000);
            }
            draws.silence(Role::Subject);
        }
        Event::Leave => {
            let role = Role::Subject;
            draws.maybe(4, role, GateName::DrainSend, (0, 2_000), 500..10_000);
            draws.maybe(3, role, GateName::Leave, (0, 2_000), 500..8_000);
            draws.maybe(4, role, GateName::Forward, (500, 2_000), 300..8_000);
            draws.silence(role);
            draws.members((0, 3_000), 1_000..12_000);
        }
        Event::Kill | Event::Evict { .. } => {
            if matches!(event, Event::Evict { .. }) {
                draws.maybe(5, Role::Subject, GateName::Pass, (1_000, 0), 1_000..30_000);
            }
            let survivor = Role::Member(draws.next(6) as usize);
            draws.maybe(6, survivor, GateName::Pass, (500, 1_000), 20_000..50_000);
            if event == Event::Kill && draws.chance(5) {
                let at = event_at + 16_000 + draws.next(10_000);
                let millis = draws.span(SILENCE_THAT_EVICTS);
                draws.push(survivor, GateName::Heartbeat, at, millis);
            }
            draws.members((500, 1_000), 1_000..30_000);
        }
    }
    let mut holds = draws.holds;
    if within_fence {
        for hold in &mut holds {
            if matches!(hold.gate, GateName::Forward | GateName::CloseWindow) {
                hold.millis = hold.millis.min(FENCE_BOUND - 100);
            }
        }
        holds.retain(|hold| {
            event == Event::Kill
                || hold.gate != GateName::Heartbeat
                || hold.millis < SILENCE_THAT_EVICTS.start
        });
    }
    holds
}

struct Draws<'a> {
    next: &'a mut dyn FnMut(u64) -> u64,
    event_at: u64,
    holds: Vec<Hold>,
}

impl Draws<'_> {
    fn next(&mut self, bound: u64) -> u64 {
        (self.next)(bound)
    }

    fn chance(&mut self, tenths: u64) -> bool {
        self.next(10) < tenths
    }

    fn around(&mut self, before: u64, after: u64) -> u64 {
        (self.event_at + self.next(before + after)).saturating_sub(before)
    }

    fn span(&mut self, range: std::ops::Range<u64>) -> u64 {
        range.start + self.next(range.end - range.start)
    }

    fn push(&mut self, role: Role, gate: GateName, at: u64, millis: u64) {
        self.holds.push(Hold {
            role,
            gate,
            at,
            millis,
        });
    }

    fn maybe(
        &mut self,
        tenths: u64,
        role: Role,
        gate: GateName,
        (before, after): (u64, u64),
        millis: std::ops::Range<u64>,
    ) {
        if self.chance(tenths) {
            let at = self.around(before, after);
            let millis = self.span(millis);
            self.push(role, gate, at, millis);
        }
    }

    fn silence(&mut self, role: Role) {
        self.maybe(
            2,
            role,
            GateName::Heartbeat,
            (0, 3_000),
            SILENCE_THAT_EVICTS,
        );
    }

    fn members(&mut self, pass_window: (u64, u64), pass_millis: std::ops::Range<u64>) {
        for member in 0..3 {
            let role = Role::Member(member);
            self.maybe(3, role, GateName::Pass, pass_window, pass_millis.clone());
            self.maybe(2, role, GateName::Forward, (0, 3_000), 300..4_000);
        }
    }
}

struct Slot {
    name: &'static str,
    port: u16,
    node: Node,
    leaving: bool,
}

impl Slot {
    fn running(&self) -> bool {
        !self.node.handle.is_finished()
    }
}

struct Cluster {
    dport: u16,
    _discovery: JoinHandle<()>,
    slots: Vec<Slot>,
    spares: Vec<Port>,
    fences: Fences,
}

impl Cluster {
    async fn start(first_members: usize) -> Cluster {
        let mut dp = Port::reserve();
        let dport = dp.number;
        let discovery = start_discovery(&mut dp, Duration::from_secs(15));
        settle().await;
        let mut spares: Vec<Port> = (0..NAMES.len()).map(|_| Port::reserve()).collect();
        spares.reverse();
        let mut cluster = Cluster {
            dport,
            _discovery: discovery,
            slots: Vec::new(),
            spares,
            fences: Fences::default(),
        };
        for _ in 0..first_members {
            cluster.join(Arc::new(SimGates::default()));
            run_for(Duration::from_secs(25)).await;
        }
        run_until_members(dport, first_members).await;
        run_for(BOOT_SETTLE).await;
        cluster
    }

    fn members(&self) -> Vec<usize> {
        (0..self.slots.len())
            .filter(|&slot| self.slots[slot].running() && !self.slots[slot].leaving)
            .collect()
    }

    fn join(&mut self, gates: Arc<SimGates>) -> Option<usize> {
        let mut port = self.spares.pop()?;
        let name = NAMES[self.slots.len()];
        let node = start_node_gated(
            &mut port,
            &[self.dport],
            Some(name),
            gates,
            self.fences.observer(name),
        );
        self.slots.push(Slot {
            name,
            port: port.number,
            node,
            leaving: false,
        });
        Some(self.slots.len() - 1)
    }

    fn release_everything(&self) {
        for slot in &self.slots {
            for gate in GATES {
                gate.of(&slot.node.gates).release();
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fence {
    Join,
    Leave,
}

struct GaveUp {
    fence: Fence,
    node: &'static str,
    forward_held: bool,
}

#[derive(Clone, Default)]
struct Fences(Arc<Mutex<FenceLog>>);

#[derive(Default)]
struct FenceLog {
    gave_up: Vec<(Fence, &'static str, tokio::time::Instant)>,
    held: Vec<(tokio::time::Instant, tokio::time::Instant)>,
}

impl Fences {
    fn observer(&self, node: &'static str) -> Observer {
        let fences = self.clone();
        Observer {
            keys: Arc::from([]),
            sink: Some(Arc::new(move |observed| {
                let fence = match observed {
                    Observed::JoinFence("gave_up") => Fence::Join,
                    Observed::LeaveFence("gave_up") => Fence::Leave,
                    _ => return,
                };
                let at = tokio::time::Instant::now();
                fences.0.lock().unwrap().gave_up.push((fence, node, at));
            })),
        }
    }

    fn held(&self, from: tokio::time::Instant) {
        let until = tokio::time::Instant::now();
        self.0.lock().unwrap().held.push((from, until));
    }

    fn gave_up(&self) -> Vec<GaveUp> {
        let log = self.0.lock().unwrap();
        log.gave_up
            .iter()
            .map(|&(fence, node, at)| {
                let began = at - Duration::from_millis(FENCE_BOUND);
                let forward_held = log
                    .held
                    .iter()
                    .any(|&(from, until)| from <= at && until >= began);
                GaveUp {
                    fence,
                    node,
                    forward_held,
                }
            })
            .collect()
    }
}

#[derive(Default)]
struct Settling {
    leavers: Vec<usize>,
    joiners: Vec<&'static str>,
    until: Option<tokio::time::Instant>,
    loss: Option<String>,
    stale: Option<String>,
    joined_at: Option<tokio::time::Instant>,
    departed: bool,
}

impl Settling {
    async fn refresh(&mut self, cluster: &Cluster) {
        let before = self.leavers.len();
        self.leavers.retain(|&slot| cluster.slots[slot].running());
        if self.leavers.len() < before {
            self.extend(tokio::time::Instant::now() + AFTER_A_DEPARTURE);
        }
        if !self.joiners.is_empty() {
            let members = roster(cluster.dport).await;
            let before = self.joiners.len();
            self.joiners
                .retain(|joiner| !members.iter().any(|(name, _)| name == joiner));
            if self.joiners.len() < before {
                self.joined_at = Some(tokio::time::Instant::now());
            }
        }
    }

    fn extend(&mut self, until: tokio::time::Instant) {
        self.until = Some(self.until.map_or(until, |at| at.max(until)));
    }

    fn unsettled(&self) -> bool {
        !self.leavers.is_empty()
            || !self.joiners.is_empty()
            || self
                .until
                .is_some_and(|until| tokio::time::Instant::now() < until)
    }

    fn joined_recently(&self) -> bool {
        self.joined_at
            .is_some_and(|at| tokio::time::Instant::now() < at + RECLAIM_GRACE)
    }

    fn departure(&mut self, what: impl Fn() -> String) {
        self.departed = true;
        if self.unsettled() {
            self.allow_loss(&what);
        }
        if self.joined_recently() {
            self.allow_stale(&what);
        }
    }

    fn allow_loss(&mut self, what: impl FnOnce() -> String) {
        self.loss.get_or_insert_with(what);
    }

    fn allow_stale(&mut self, what: impl FnOnce() -> String) {
        self.stale.get_or_insert_with(what);
    }

    fn strict(&self) -> bool {
        self.loss.is_none() && self.stale.is_none()
    }
}

struct Views {
    dport: u16,
    fresh: bool,
    members: Vec<(String, u16)>,
    version: u64,
}

impl Views {
    fn new(dport: u16, fresh: bool) -> Views {
        Views {
            dport,
            fresh,
            members: Vec::new(),
            version: 0,
        }
    }

    async fn refresh(&mut self) {
        let members: Vec<(String, u16)> = roster(self.dport)
            .await
            .into_iter()
            .map(|(name, address)| {
                let port = address.rsplit(':').next().unwrap().parse().unwrap();
                (name, port)
            })
            .collect();
        if members != self.members {
            self.members = members;
            self.version += 1;
        }
    }

    async fn before_a_request(&mut self) {
        if self.fresh || self.members.is_empty() {
            self.refresh().await;
        }
    }

    async fn back_off(&mut self) {
        self.refresh().await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    fn owners(&self, key: &Key) -> Vec<(String, u16)> {
        let ring = HashRing::new(self.members.iter().map(|(name, _)| name.clone()).collect());
        ring.owners(key, REPLICATION)
            .into_iter()
            .map(|owner| {
                self.members
                    .iter()
                    .find(|(name, _)| name == owner)
                    .unwrap()
                    .clone()
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
struct Record {
    op: Op,
    value: Option<String>,
    acknowledged: bool,
    view: u64,
    replies: Vec<String>,
}

fn plain(key: u64) -> String {
    format!("key-{key}")
}

fn counter(key: u64) -> String {
    format!("counter-{key}")
}

fn cleared(key: u64) -> String {
    format!("cleared-{key}")
}

fn key_of(namespace: &str, name: &str) -> Key {
    Key::new(
        Bytes::from(namespace.to_string()),
        Bytes::from(name.to_string()),
    )
}

const ATTEMPTS: usize = 40;

impl Client {
    async fn try_request(&mut self, port: u16, request: &[u8]) -> Reply {
        let reused = self.conns.contains_key(&port);
        match self.attempt(port, request).await {
            Reply::Lost if reused => self.attempt(port, request).await,
            reply => reply,
        }
    }

    async fn line(&mut self, port: u16, request: &str) -> String {
        match self.try_request(port, request.as_bytes()).await {
            Reply::Line(line, _) => line,
            Reply::NotSent(_) => "not sent".to_string(),
            Reply::Lost => "lost".to_string(),
        }
    }

    async fn answer(&mut self, port: u16, namespace: &str, name: &str) -> Option<String> {
        let request = if namespace.is_empty() {
            format!("G {}\n{name}", name.len())
        } else {
            format!("g {} {}\n{namespace}{name}", namespace.len(), name.len())
        };
        match self.try_request(port, request.as_bytes()).await {
            Reply::Line(line, body) if line.starts_with('V') => {
                Some(String::from_utf8_lossy(&body).into_owned())
            }
            Reply::Line(..) => None,
            _ => panic!("{namespace}/{name}: no answer from {port}"),
        }
    }
}

fn set_request(namespace: &str, name: &str, value: &str) -> String {
    if namespace.is_empty() {
        format!("S {} {}\n{name}{value}", name.len(), value.len())
    } else {
        format!(
            "s {} {} {}\n{namespace}{name}{value}",
            namespace.len(),
            name.len(),
            value.len()
        )
    }
}

async fn write_owners(
    views: &mut Views,
    client: &mut Client,
    namespace: &str,
    name: &str,
    value: Option<&str>,
) -> (bool, Vec<String>) {
    let key = key_of(namespace, name);
    let request = match value {
        Some(value) => set_request(namespace, name, value),
        None => format!("D {}\n{name}", name.len()),
    };
    let mut replies = Vec::new();
    for _ in 0..ATTEMPTS {
        views.before_a_request().await;
        let owners = views.owners(&key);
        let mut refused = owners.is_empty();
        let mut answered = true;
        for (owner, port) in owners {
            let reply = client.line(port, &request).await;
            refused |= matches!(reply.as_str(), "W" | "not sent");
            answered &= matches!(reply.as_str(), "S" | "D" | "N");
            replies.push(format!("{owner}={reply}"));
        }
        if !refused {
            return (answered, replies);
        }
        views.back_off().await;
    }
    (false, replies)
}

async fn increment_primary(
    views: &mut Views,
    client: &mut Client,
    name: &str,
    replies: &mut Vec<String>,
) -> Option<(String, String)> {
    let key = key_of("", name);
    let request = format!("i 0 {} 1\n{name}", name.len());
    for _ in 0..ATTEMPTS {
        views.before_a_request().await;
        let owners = views.owners(&key);
        let Some((primary, port)) = owners.first() else {
            views.back_off().await;
            continue;
        };
        match client.try_request(*port, request.as_bytes()).await {
            Reply::Line(line, body) if line.starts_with("I ") => {
                let result = String::from_utf8_lossy(&body).into_owned();
                replies.push(format!("{primary}=I {result}"));
                return Some((primary.clone(), result));
            }
            Reply::Line(line, _) if line == "W" => replies.push(format!("{primary}=W")),
            Reply::NotSent(_) => replies.push(format!("{primary}=not sent")),
            Reply::Line(line, _) => {
                replies.push(format!("{primary}={line}"));
                return None;
            }
            Reply::Lost => {
                replies.push(format!("{primary}=lost"));
                return None;
            }
        }
        views.back_off().await;
    }
    None
}

async fn replicate(
    views: &mut Views,
    client: &mut Client,
    name: &str,
    (primary, result): (String, String),
    replies: &mut Vec<String>,
) -> bool {
    let key = key_of("", name);
    let request = set_request("", name, &result);
    let mut answered = true;
    let mut written = vec![primary];
    for _ in 0..ATTEMPTS {
        let mut refused = false;
        for (owner, port) in views.owners(&key) {
            if written.contains(&owner) {
                continue;
            }
            let reply = client.line(port, &request).await;
            replies.push(format!("{owner}={reply}"));
            match reply.as_str() {
                "S" => written.push(owner),
                "W" | "not sent" => refused = true,
                _ => answered = false,
            }
        }
        if !refused {
            return answered;
        }
        views.back_off().await;
    }
    false
}

async fn increment(
    views: &mut Views,
    client: &mut Client,
    name: &str,
    pipelined: usize,
) -> (bool, Vec<String>) {
    let mut replies = Vec::new();
    let mut answered = true;
    let mut outstanding = None;
    let view = views.version;
    for _ in 0..pipelined {
        let Some(result) = increment_primary(views, client, name, &mut replies).await else {
            return (false, replies);
        };
        if let Some(previous) = outstanding.replace(result) {
            tokio::time::sleep(STREAM_STEP).await;
            answered &= replicate(views, client, name, previous, &mut replies).await;
        }
        tokio::time::sleep(STREAM_STEP).await;
    }
    if let Some(last) = outstanding {
        answered &= replicate(views, client, name, last, &mut replies).await;
    }
    if pipelined > 1 && views.version != view {
        replies.push("node list changed mid-stream".to_string());
        answered = false;
    }
    (answered, replies)
}

async fn clear_everywhere(views: &mut Views, client: &mut Client) -> (bool, Vec<String>) {
    views.refresh().await;
    let request = format!("c {}\n{CLEARED_NAMESPACE}", CLEARED_NAMESPACE.len());
    let mut replies = Vec::new();
    let mut answered = true;
    for (member, port) in &views.members {
        let reply = client.line(*port, &request).await;
        answered &= reply == "C";
        replies.push(format!("{member}={reply}"));
    }
    (answered, replies)
}

async fn traffic(mut views: Views, ops: Vec<(u64, Op)>, first: usize) -> (Views, Vec<Record>) {
    let mut client = Client::new();
    let mut records = Vec::new();
    for (index, (delay, op)) in ops.into_iter().enumerate() {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        let value = format!("v{}", first + index);
        let (acknowledged, replies) = match op {
            Op::Set(key) => {
                write_owners(&mut views, &mut client, "", &plain(key), Some(&value)).await
            }
            Op::Delete(key) => write_owners(&mut views, &mut client, "", &plain(key), None).await,
            Op::Incr(key) => increment(&mut views, &mut client, &counter(key), 1).await,
            Op::IncrStream(key) => increment(&mut views, &mut client, &counter(key), STREAM).await,
            Op::SetCleared(key) => {
                write_owners(
                    &mut views,
                    &mut client,
                    CLEARED_NAMESPACE,
                    &cleared(key),
                    Some(&value),
                )
                .await
            }
            Op::Clear => clear_everywhere(&mut views, &mut client).await,
        };
        records.push(Record {
            op,
            value: matches!(op, Op::Set(_) | Op::SetCleared(_)).then_some(value),
            acknowledged,
            view: views.version,
            replies,
        });
    }
    (views, records)
}

struct Run {
    trace: Vec<String>,
    outcome: Vec<String>,
    violations: Vec<String>,
    relaxed: Option<String>,
    checked: Checked,
}

#[derive(Debug, Default)]
struct Checked {
    deleted: usize,
    values: usize,
    counters: usize,
    cleared: usize,
}

async fn run_episode(
    cluster: &mut Cluster,
    settling: &mut Settling,
    views: Views,
    episode: &Episode,
    number: usize,
    first_record: usize,
    trace: &mut Vec<String>,
) -> (Views, Vec<Record>) {
    let members = cluster.members();
    let joiner_gates = Arc::new(SimGates::default());
    let subject = match episode.event {
        Event::Join => None,
        _ if members.len() < 2 => {
            trace.push(format!("episode {number}: {:?} skipped", episode.event));
            None
        }
        _ => Some(members[episode.subject % members.len()]),
    };
    let gates_of = |role: Role| -> Option<Arc<SimGates>> {
        match role {
            Role::Subject if episode.event == Event::Join => Some(Arc::clone(&joiner_gates)),
            Role::Subject => subject.map(|slot| Arc::clone(&cluster.slots[slot].node.gates)),
            Role::Member(index) => members
                .get(index % members.len().max(1))
                .map(|&slot| Arc::clone(&cluster.slots[slot].node.gates)),
        }
    };
    let mut holders = Vec::new();
    let mut held = Vec::new();
    for hold in &episode.holds {
        let Some(gates) = gates_of(hold.role) else {
            continue;
        };
        if held.contains(&(Arc::as_ptr(&gates), hold.gate)) {
            continue;
        }
        held.push((Arc::as_ptr(&gates), hold.gate));
        if hold.gate == GateName::Heartbeat && hold.millis >= SILENCE_THAT_EVICTS.start {
            let what = || format!("a silence that evicts in episode {number}");
            settling.allow_loss(what);
            settling.departure(what);
            if members.len() <= REPLICATION || episode.event == Event::Join {
                settling.allow_stale(what);
            }
            settling.extend(
                tokio::time::Instant::now()
                    + Duration::from_millis(hold.at + hold.millis)
                    + AFTER_A_DEPARTURE,
            );
        }
        if matches!(hold.gate, GateName::Forward | GateName::CloseWindow)
            && hold.millis > FENCE_BOUND
        {
            settling.allow_stale(|| {
                format!(
                    "{:?} held {} ms in episode {number}",
                    hold.gate, hold.millis
                )
            });
        }
        let hold = *hold;
        let fences = cluster.fences.clone();
        holders.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(hold.at)).await;
            hold.gate.of(&gates).hold();
            let from = tokio::time::Instant::now();
            tokio::time::sleep(Duration::from_millis(hold.millis)).await;
            hold.gate.of(&gates).release();
            if hold.gate.delays_a_forward() {
                fences.held(from);
            }
        }));
    }
    trace.push(format!("episode {number}: {episode:?}"));
    let traffic = tokio::spawn(traffic(views, episode.traffic.clone(), first_record));
    let started = tokio::time::Instant::now();
    let busy_until = episode
        .holds
        .iter()
        .map(|hold| hold.at + hold.millis)
        .chain([episode.event_at])
        .max()
        .unwrap()
        + 2_000;
    let mut fired = false;
    loop {
        let elapsed = started.elapsed();
        if !fired && elapsed >= Duration::from_millis(episode.event_at) {
            fired = true;
            settling.refresh(cluster).await;
            let unsettled = settling.unsettled();
            match (episode.event, subject) {
                (Event::Join, _) => {
                    if members.len() < REPLICATION {
                        settling.allow_stale(|| format!("join into {} member(s)", members.len()));
                    }
                    if unsettled {
                        settling.allow_loss(|| format!("join in episode {number}"));
                        settling.allow_stale(|| format!("join in episode {number}"));
                    }
                    match cluster.join(Arc::clone(&joiner_gates)) {
                        Some(slot) => {
                            settling.joined_at = Some(tokio::time::Instant::now());
                            settling.joiners.push(cluster.slots[slot].name);
                            trace.push(format!("join {}", cluster.slots[slot].name));
                        }
                        None => trace.push("join skipped".to_string()),
                    }
                }
                (_, None) => {}
                (event, Some(slot)) => {
                    settling.departure(|| format!("{event:?} in episode {number}"));
                    let name = cluster.slots[slot].name;
                    match event {
                        Event::Leave => {
                            cluster.slots[slot].leaving = true;
                            cluster.slots[slot].node.leave.notify_one();
                            settling.leavers.push(slot);
                        }
                        Event::Kill => {
                            cluster.slots[slot].node.abort();
                            settling.extend(tokio::time::Instant::now() + AFTER_A_DEPARTURE);
                        }
                        Event::Evict { millis } => {
                            if members.len() <= REPLICATION {
                                settling.allow_stale(|| {
                                    format!(
                                        "{name} rejoins a ring of fewer than R in episode {number}"
                                    )
                                });
                            }
                            let gates = Arc::clone(&cluster.slots[slot].node.gates);
                            gates.heartbeat.hold();
                            holders.push(tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_millis(millis)).await;
                                gates.heartbeat.release();
                            }));
                            settling.extend(
                                tokio::time::Instant::now()
                                    + Duration::from_millis(millis)
                                    + AFTER_A_DEPARTURE,
                            );
                            settling.joiners.push(name);
                        }
                        Event::Join => unreachable!(),
                    }
                    trace.push(format!("{event:?} {name}"));
                }
            }
        }
        if fired
            && traffic.is_finished()
            && holders.iter().all(JoinHandle::is_finished)
            && elapsed >= Duration::from_millis(busy_until)
        {
            break;
        }
        assert!(
            elapsed < Duration::from_secs(600),
            "episode {number} never finished"
        );
        run_for(Duration::from_millis(250)).await;
    }
    traffic.await.unwrap()
}

async fn run_schedule(schedule: &Schedule) -> Run {
    let mut cluster = Cluster::start(schedule.first_members).await;
    let mut trace = Vec::new();
    let mut settling = Settling::default();
    let mut views = Views::new(cluster.dport, schedule.fresh_views);
    let mut records: Vec<Record> = Vec::new();
    let mut client = Client::new();
    for key in 0..COUNTERS {
        let (acknowledged, replies) =
            write_owners(&mut views, &mut client, "", &counter(key), Some("0")).await;
        assert!(acknowledged, "{}: {replies:?}", counter(key));
    }
    for (number, episode) in schedule.episodes.iter().enumerate() {
        if schedule.one_change_at_a_time {
            let started = tokio::time::Instant::now();
            let departs = episode.event != Event::Join;
            loop {
                settling.refresh(&cluster).await;
                if !settling.unsettled() && !(departs && settling.joined_recently()) {
                    break;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(600),
                    "the cluster never settled"
                );
                run_for(Duration::from_millis(250)).await;
            }
        } else {
            run_for(Duration::from_millis(episode.gap)).await;
        }
        let (returned, more) = run_episode(
            &mut cluster,
            &mut settling,
            views,
            episode,
            number,
            records.len(),
            &mut trace,
        )
        .await;
        views = returned;
        for record in &more {
            trace.push(format!(
                "  {:?} {:?} acknowledged={} view={} {:?}",
                record.op, record.value, record.acknowledged, record.view, record.replies
            ));
        }
        records.extend(more);
    }
    cluster.release_everything();
    run_for(QUIET_AT_THE_END).await;
    let mut unexplained = Vec::new();
    for gave_up in cluster.fences.gave_up() {
        let node = gave_up.node;
        if gave_up.forward_held {
            settling.allow_stale(|| format!("the write fence of {node} gave up"));
        } else if gave_up.fence == Fence::Join && schedule.one_change_at_a_time {
            unexplained.push(format!(
                "the join fence of {node} gave up with no forward held"
            ));
        }
    }
    let before_the_check = trace.len();
    let (mut violations, checked) = check(&cluster, &records, &settling, &mut trace).await;
    violations.extend(unexplained);
    let mut outcome = trace[before_the_check..].to_vec();
    outcome.extend(violations.iter().cloned());
    Run {
        trace,
        outcome,
        violations,
        relaxed: (!settling.strict())
            .then(|| format!("loss {:?}, stale {:?}", settling.loss, settling.stale)),
        checked,
    }
}

async fn answers(
    cluster: &Cluster,
    client: &mut Client,
    namespace: &str,
    name: &str,
) -> Vec<(&'static str, Option<String>)> {
    let mut answers = Vec::new();
    for slot in cluster.slots.iter().filter(|slot| slot.running()) {
        let answer = client.answer(slot.port, namespace, name).await;
        answers.push((slot.name, answer));
    }
    answers
}

fn answer_of<'a>(answers: &'a [(&str, Option<String>)], node: &str) -> Option<&'a String> {
    answers
        .iter()
        .find(|(name, _)| *name == node)
        .and_then(|(_, answer)| answer.as_ref())
}

fn expect_on_owners(
    views: &Views,
    namespace: &str,
    name: &str,
    answers: &[(&str, Option<String>)],
    value: &String,
    violations: &mut Vec<String>,
) {
    let label = if namespace.is_empty() {
        name.to_string()
    } else {
        format!("{namespace}/{name}")
    };
    for (owner, _) in views.owners(&key_of(namespace, name)) {
        let answer = answer_of(answers, &owner);
        if answer != Some(value) {
            violations.push(format!(
                "{label} on owner {owner}: {answer:?}, expected {value}"
            ));
        }
    }
}

async fn check(
    cluster: &Cluster,
    records: &[Record],
    settling: &Settling,
    trace: &mut Vec<String>,
) -> (Vec<String>, Checked) {
    let strict = settling.strict();
    let mut checked = Checked::default();
    let mut violations = Vec::new();
    let mut views = Views::new(cluster.dport, true);
    views.refresh().await;
    let mut members: Vec<&str> = views
        .members
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    members.sort_unstable();
    let mut staying: Vec<&str> = cluster
        .members()
        .into_iter()
        .map(|slot| cluster.slots[slot].name)
        .collect();
    staying.sort_unstable();
    if members != staying {
        violations.push(format!("roster {members:?}, staying {staying:?}"));
    }
    let mut client = Client::new();

    for key in 0..PLAIN_KEYS {
        let mine: Vec<&Record> = records
            .iter()
            .filter(|record| matches!(record.op, Op::Set(k) | Op::Delete(k) if k == key))
            .collect();
        let Some(last) = mine.last() else { continue };
        let name = plain(key);
        let answers = answers(cluster, &mut client, "", &name).await;
        trace.push(format!("{name}: {answers:?}"));
        if mine.iter().any(|record| !record.acknowledged) {
            continue;
        }
        match &last.value {
            None if settling.stale.is_some() => {}
            None => {
                checked.deleted += 1;
                for (node, answer) in &answers {
                    if answer.is_some() {
                        violations.push(format!("{name}, deleted, answered by {node}: {answer:?}"));
                    }
                }
            }
            Some(_) if mine.iter().any(|record| record.value.is_none()) => {}
            Some(value) if strict => {
                checked.values += 1;
                expect_on_owners(&views, "", &name, &answers, value, &mut violations);
            }
            Some(_) => {}
        }
    }

    for key in 0..COUNTERS {
        let mine: Vec<&Record> = records
            .iter()
            .filter(|record| matches!(record.op, Op::Incr(k) | Op::IncrStream(k) if k == key))
            .collect();
        if mine.is_empty() {
            continue;
        }
        let name = counter(key);
        let answers = answers(cluster, &mut client, "", &name).await;
        trace.push(format!("{name}: {answers:?}"));
        let streamed = mine
            .iter()
            .any(|record| matches!(record.op, Op::IncrStream(_)));
        if !strict
            || (settling.departed && streamed)
            || mine.iter().any(|record| !record.acknowledged)
        {
            continue;
        }
        checked.counters += 1;
        let expected = mine
            .iter()
            .map(|record| {
                if matches!(record.op, Op::IncrStream(_)) {
                    STREAM
                } else {
                    1
                }
            })
            .sum::<usize>()
            .to_string();
        let owners = views.owners(&key_of("", &name));
        let answer = answer_of(&answers, &owners[0].0);
        if answer != Some(&expected) {
            violations.push(format!(
                "{name} on its primary {}: {answer:?}, expected {expected}",
                owners[0].0
            ));
        }
    }

    let last_clear = records.iter().rposition(|record| record.op == Op::Clear);
    let mut survivors = Vec::new();
    for key in 0..CLEARED_KEYS {
        let positions: Vec<usize> = (0..records.len())
            .filter(|&index| records[index].op == Op::SetCleared(key))
            .collect();
        if positions.is_empty() {
            continue;
        }
        let name = cleared(key);
        let answers = answers(cluster, &mut client, CLEARED_NAMESPACE, &name).await;
        trace.push(format!("{CLEARED_NAMESPACE}/{name}: {answers:?}"));
        if positions.iter().any(|&index| !records[index].acknowledged) {
            continue;
        }
        let last = *positions.last().unwrap();
        match last_clear {
            Some(clear) if clear > last => {
                if !records[clear].acknowledged || records[clear].view != records[last].view {
                    continue;
                }
                checked.cleared += 1;
                if let Some((node, answer)) = answers.iter().find(|(_, answer)| answer.is_some()) {
                    survivors.push(format!("{name} on {node}: {answer:?}"));
                }
            }
            Some(_) => {}
            None if strict => {
                checked.values += 1;
                let value = records[last].value.as_ref().unwrap();
                expect_on_owners(
                    &views,
                    CLEARED_NAMESPACE,
                    &name,
                    &answers,
                    value,
                    &mut violations,
                );
            }
            None => {}
        }
    }
    if let Some(clear) = last_clear {
        let in_flight = records[clear].replies.len();
        if survivors.len() > in_flight {
            violations.push(format!(
                "{} keys survived a clear sent to {in_flight} members: {survivors:?}",
                survivors.len()
            ));
        }
    }
    (violations, checked)
}

fn run_seed(seed: u64) -> Run {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let _spin = spin();
        run_schedule(&schedule(seed)).await
    })
}

fn run_seeds(seeds: std::ops::Range<u64>) {
    let mut failed = Vec::new();
    for seed in seeds {
        let run = run_seed(seed);
        eprintln!(
            "seed {seed}: relaxed {:?}, {} violations, {:?}",
            run.relaxed,
            run.violations.len(),
            run.checked
        );
        if !run.violations.is_empty() {
            eprintln!("seed {seed}: {:?}", schedule(seed));
            for line in &run.trace {
                eprintln!("  {line}");
            }
            for violation in &run.violations {
                eprintln!("  VIOLATION {violation}");
            }
            failed.push(seed);
        }
    }
    assert!(
        failed.is_empty(),
        "seeds with violations: {failed:?}; replay one with SIM_SCHEDULE_SEED=<seed> SIM_SCHEDULES=1 \
         cargo test --bin nanocached-node -- sim::schedules::schedules_from_the_environment \
         --ignored --nocapture"
    );
}

macro_rules! schedules {
    ($($name:ident: $first:literal..$end:literal,)+) => {
        $(
            #[test]
            fn $name() {
                run_seeds($first..$end);
            }
        )+
    };
}

schedules! {
    schedules_1_to_4: 1..5,
    schedules_5_to_8: 5..9,
    schedules_9_to_12: 9..13,
    schedules_13_to_16: 13..17,
    schedules_17_to_20: 17..21,
    schedules_21_to_24: 21..25,
    schedules_25_to_28: 25..29,
    schedules_29_to_32: 29..33,
}

#[test]
fn a_schedule_replays_the_same_way() {
    assert_eq!(run_seed(11).outcome, run_seed(11).outcome);
}

#[test]
#[ignore]
fn schedules_from_the_environment() {
    let number = |name: &str| -> u64 {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} is not set"))
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    };
    let first = number("SIM_SCHEDULE_SEED");
    run_seeds(first..first + number("SIM_SCHEDULES"));
}
